use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use std::time::Duration;
use tokio::time;
use tracing::{debug, info};

use crate::types::*;
use crate::state::*;
use crate::utils::current_ms;

pub async fn request_vote_handler(
    State(st): State<SharedState>,
    Json(args): Json<RequestVoteArgs>,
) -> (StatusCode, Json<RequestVoteResponse>) {
    let mut s = st.lock().await;
    
    if args.term < s.current_term {
        debug!("Node {} rejected vote for candidate {} (stale term {} < {})", 
               s.id, args.candidate_id, args.term, s.current_term);
        return (
            StatusCode::OK,
            Json(RequestVoteResponse {
                term: s.current_term,
                vote_granted: false,
            }),
        );
    }
    
    if args.term > s.current_term {
        debug!("Node {} discovered higher term {} (was {}), stepping down to follower", 
               s.id, args.term, s.current_term);
        s.current_term = args.term;
        s.voted_for = None;
        s.role = Role::Follower;
    }
    
    let up_to_date = (args.last_log_term > s.last_log_term())
        || (args.last_log_term == s.last_log_term() && args.last_log_index >= s.last_log_index());
    
    let vote_granted = if (s.voted_for.is_none() || s.voted_for == Some(args.candidate_id))
        && up_to_date
    {
        s.voted_for = Some(args.candidate_id);
        s.last_heartbeat_ms = current_ms();
        info!("✓ Node {} VOTED for candidate {} in term {}", s.id, args.candidate_id, s.current_term);
        true
    } else {
        debug!("Node {} rejected vote for {} (already voted: {:?}, up_to_date: {})", 
               s.id, args.candidate_id, s.voted_for, up_to_date);
        false
    };
    
    (
        StatusCode::OK,
        Json(RequestVoteResponse {
            term: s.current_term,
            vote_granted,
        }),
    )
}

pub async fn append_entries_handler(
    State(st): State<SharedState>,
    Json(args): Json<AppendEntriesArgs>,
) -> (StatusCode, Json<AppendEntriesResponse>) {
    let mut s = st.lock().await;

    if args.term < s.current_term {
        debug!("Node {} rejected append from leader {} (stale term {} < {})", 
               s.id, args.leader_id, args.term, s.current_term);
        return (
            StatusCode::OK,
            Json(AppendEntriesResponse {
                term: s.current_term,
                success: false,
                conflict_index: None,
                conflict_term: None,
            }),
        );
    }

    if args.term >= s.current_term {
        let was_different_role = s.role != Role::Follower;
        s.current_term = args.term;
        s.role = Role::Follower;
        s.voted_for = None;
        
        if was_different_role {
            info!("Node {} recognized leader {} in term {}", s.id, args.leader_id, args.term);
        }
    }
    
    s.last_heartbeat_ms = current_ms();

    if args.prev_log_index > 0 {
        match s.log.iter().find(|e| e.index == args.prev_log_index) {
            Some(e) => {
                if e.term != args.prev_log_term {
                    let conflict_term = e.term;
                    let conflict_index = s
                        .log
                        .iter()
                        .find(|x| x.term == conflict_term)
                        .map(|x| x.index)
                        .unwrap_or(1);
                    
                    debug!("Node {} log conflict at index {} (term {} != {})", 
                           s.id, args.prev_log_index, e.term, args.prev_log_term);
                    
                    return (
                        StatusCode::OK,
                        Json(AppendEntriesResponse {
                            term: s.current_term,
                            success: false,
                            conflict_index: Some(conflict_index),
                            conflict_term: Some(conflict_term),
                        }),
                    );
                }
            }
            None => {
                debug!("Node {} missing log entry at index {}", s.id, args.prev_log_index);
                return (
                    StatusCode::OK,
                    Json(AppendEntriesResponse {
                        term: s.current_term,
                        success: false,
                        conflict_index: Some(s.last_log_index() + 1),
                        conflict_term: None,
                    }),
                );
            }
        }
    }

    if !args.entries.is_empty() {
        debug!("Node {} received {} entries from leader {}", 
               s.id, args.entries.len(), args.leader_id);
    }

    for entry in args.entries.iter() {
        if let Some(pos) = s.log.iter().position(|e| e.index == entry.index) {
            if s.log[pos].term != entry.term {
                s.log.truncate(pos);
                s.log.push(entry.clone());
            }
        } else {
            s.log.push(entry.clone());
        }
    }

    if args.leader_commit > s.commit_index {
        let old_commit = s.commit_index;
        s.commit_index = std::cmp::min(args.leader_commit, s.last_log_index());
        if s.commit_index > old_commit {
            debug!("Node {} updated commit_index from {} to {}", 
                   s.id, old_commit, s.commit_index);
        }
    }

    (
        StatusCode::OK,
        Json(AppendEntriesResponse {
            term: s.current_term,
            success: true,
            conflict_index: None,
            conflict_term: None,
        }),
    )
}

pub async fn client_set_handler(
    State(st): State<SharedState>,
    Json(req): Json<ClientSet>,
) -> (StatusCode, Json<ClientSetResp>) {
    {
        let s = st.lock().await;
        if s.role != Role::Leader {
            debug!("Node {} rejected client SET (not leader)", s.id);
            return (
                StatusCode::OK,
                Json(ClientSetResp {
                    status: "not_leader".into(),
                    index: None,
                }),
            );
        }
    }

    let (index, _term) = {
        let mut s = st.lock().await;
        let idx = s.last_log_index() + 1;
        let t = s.current_term;
        let entry = LogEntry {
            term: t,
            index: idx,
            key: req.key,
            value: req.value.clone(),
        };
        s.log.push(entry);
        info!("Leader {} appended entry at index {} (key={}, value={})", 
              s.id, idx, req.key, req.value);
        (idx, t)
    };

    for _ in 0..20 {
        time::sleep(Duration::from_millis(50)).await;
        
        let s = st.lock().await;
        if s.commit_index >= index {
            info!("✓ Leader {} committed entry at index {}", s.id, index);
            return (
                StatusCode::OK,
                Json(ClientSetResp {
                    status: "committed".into(),
                    index: Some(index),
                }),
            );
        }
    }

    debug!("⚠ Leader {} timed out waiting for commit at index {}", st.lock().await.id, index);
    (
        StatusCode::OK,
        Json(ClientSetResp {
            status: "timeout".into(),
            index: Some(index),
        }),
    )
}

pub async fn client_get_handler(
    State(st): State<SharedState>,
    Path(key): Path<i64>,
) -> (StatusCode, Json<ClientGetResp>) {
    let s = st.lock().await;
    let v = s.state_machine.get(&key).cloned();
    (
        StatusCode::OK,
        Json(ClientGetResp {
            found: v.is_some(),
            value: v,
        }),
    )
}

pub async fn status_handler(State(st): State<SharedState>) -> (StatusCode, Json<serde_json::Value>) {
    let s = st.lock().await;
    let report = serde_json::json!({
        "id": s.id,
        "role": format!("{:?}", s.role),
        "term": s.current_term,
        "voted_for": s.voted_for,
        "last_log_index": s.last_log_index(),
        "last_log_term": s.last_log_term(),
        "commit_index": s.commit_index,
        "last_applied": s.last_applied,
        "log_length": s.log.len(),
        "store": s.state_machine,
    });
    (StatusCode::OK, Json(report))
}