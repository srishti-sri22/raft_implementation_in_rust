use rand::Rng;
use reqwest::Client;
use std::time::Duration;
use tokio::{task, time};
use tracing::{info, debug};

use crate::types::*;
use crate::state::*;
use crate::utils::current_ms;

pub async fn election_loop(st: SharedState) {
    loop {
        let timeout_ms = rand::thread_rng().gen_range(150..300);
        time::sleep(Duration::from_millis(timeout_ms)).await;

        let should_start_election = {
            let s = st.lock().await;
            if s.role == Role::Leader {
                false
            } else {
                let elapsed = current_ms().saturating_sub(s.last_heartbeat_ms);
                elapsed >= 200
            }
        };

        if !should_start_election {
            continue;
        }

        let (term_at_start, last_idx, last_term, peers, id, client) = {
            let mut s = st.lock().await;
            s.role = Role::Candidate;
            s.current_term += 1;
            s.voted_for = Some(s.id);
            s.last_heartbeat_ms = current_ms();
            
            info!("⚡ Node {} starting ELECTION for term {}", s.id, s.current_term);
            
            (
                s.current_term,
                s.last_log_index(),
                s.last_log_term(),
                s.peers.clone(),
                s.id,
                s.client.clone(),
            )
        };

        let mut handles = vec![];
        for peer in peers.iter() {
            let url = format!("http://{}/raft/request_vote", peer.addr);
            let c = client.clone();
            let args = RequestVoteArgs {
                term: term_at_start,
                candidate_id: id,
                last_log_index: last_idx,
                last_log_term: last_term,
            };
            
            handles.push(task::spawn(async move {
                match c.post(&url).json(&args).send().await {
                    Ok(r) => match r.json::<RequestVoteResponse>().await {
                        Ok(rv) => Some(rv),
                        Err(_) => None,
                    },
                    Err(_) => None,
                }
            }));
        }

        let mut votes = 1usize;
        let mut higher_term_seen = None;
        
        for h in handles {
            if let Ok(Some(rv)) = h.await {
                if rv.term > term_at_start {
                    higher_term_seen = Some(rv.term);
                } else if rv.vote_granted {
                    votes += 1;
                }
            }
        }

        let mut s = st.lock().await;
        
        if let Some(ht) = higher_term_seen {
            if ht > s.current_term {
                info!("Node {} discovered higher term {}, stepping down", s.id, ht);
                s.current_term = ht;
                s.role = Role::Follower;
                s.voted_for = None;
            }
            continue;
        }

        if s.role == Role::Candidate && s.current_term == term_at_start {
            let majority = s.majority();
            if votes >= majority {
                s.role = Role::Leader;
                info!("👑 Node {} became LEADER for term {} with {}/{} votes", 
                      s.id, s.current_term, votes, peers.len() + 1);

                let next_idx = s.last_log_index() + 1;
                let peer_ids: Vec<usize> = s.peers.iter().map(|p| p.id).collect();
                
                for peer_id in peer_ids {
                    s.next_index.insert(peer_id, next_idx);
                    s.match_index.insert(peer_id, 0);
                }
            } else {
                debug!("Node {} failed election with {}/{} votes, returning to follower", 
                       s.id, votes, majority);
                s.role = Role::Follower;
            }
        }
    }
}

pub async fn leader_heartbeat_loop(st: SharedState) {
    loop {
        time::sleep(Duration::from_millis(50)).await;
        
        let is_leader = {
            let s = st.lock().await;
            s.role == Role::Leader
        };
        
        if !is_leader {
            continue;
        }
        
        let (term, leader_id, peers, client) = {
            let s = st.lock().await;
            (s.current_term, s.id, s.peers.clone(), s.client.clone())
        };
        
        for peer in peers {
            let st_clone = st.clone();
            let client_clone = client.clone();
            let peer_clone = peer.clone();
            
            task::spawn(async move {
                replicate_to_peer(st_clone, peer_clone, term, leader_id, client_clone).await;
            });
        }
    }
}

pub async fn replicate_to_peer(
    st: SharedState,
    peer: PeerInfo,
    term: u64,
    leader_id: usize,
    client: Client,
) {
    let (next_idx, prev_log_index, prev_log_term, entries, leader_commit) = {
        let s = st.lock().await;
        if s.role != Role::Leader || s.current_term != term {
            return;
        }
        
        let next_idx = *s.next_index.get(&peer.id).unwrap_or(&1);
        let prev_log_index = next_idx - 1;
        let prev_log_term = s.get_log_term(prev_log_index).unwrap_or(0);

        let entries: Vec<LogEntry> = s
            .log
            .iter()
            .filter(|e| e.index >= next_idx)
            .cloned()
            .collect();
        
        (next_idx, prev_log_index, prev_log_term, entries, s.commit_index)
    };
    
    let args = AppendEntriesArgs {
        term,
        leader_id,
        prev_log_index,
        prev_log_term,
        entries: entries.clone(),
        leader_commit,
    };
    
    let url = format!("http://{}/raft/append_entries", peer.addr);
    
    match client.post(&url).json(&args).send().await {
        Ok(resp) => match resp.json::<AppendEntriesResponse>().await {
            Ok(ae_resp) => {
                let mut s = st.lock().await;
                
                if ae_resp.term > s.current_term {
                    info!("Leader {} discovered higher term {} from peer {}, stepping down", 
                          s.id, ae_resp.term, peer.id);
                    s.current_term = ae_resp.term;
                    s.role = Role::Follower;
                    s.voted_for = None;
                    return;
                }
                
                if s.role != Role::Leader || s.current_term != term {
                    return;
                }
                
                if ae_resp.success {
                    if !entries.is_empty() {
                        let last_idx = entries.last().unwrap().index;
                        s.next_index.insert(peer.id, last_idx + 1);
                        s.match_index.insert(peer.id, last_idx);
                        debug!("Leader {} replicated {} entries to peer {} (match_index={})", 
                               s.id, entries.len(), peer.id, last_idx);
                    }
                    
                    update_commit_index(&mut s);
                } else {
                    if let Some(conflict_idx) = ae_resp.conflict_index {
                        debug!("Leader {} backing up next_index for peer {} to {}", 
                               s.id, peer.id, conflict_idx);
                        s.next_index.insert(peer.id, conflict_idx);
                    } else {
                        let new_next = next_idx.saturating_sub(1).max(1);
                        s.next_index.insert(peer.id, new_next);
                    }
                }
            }
            Err(e) => {
                debug!("Leader {} failed to parse response from peer {}: {}", leader_id, peer.id, e);
            }
        },
        Err(e) => {
            debug!("Leader {} failed to contact peer {}: {}", leader_id, peer.id, e);
        }
    }
}

pub fn update_commit_index(s: &mut RaftState) {
    if s.role != Role::Leader {
        return;
    }
    
    let mut indices: Vec<i64> = s.match_index.values().copied().collect();
    indices.push(s.last_log_index());
    indices.sort_by(|a, b| b.cmp(a));
    
    let majority_idx = (indices.len() - 1) / 2;
    let n = indices[majority_idx];

    if n > s.commit_index {
        if let Some(entry) = s.log.iter().find(|e| e.index == n) {
            if entry.term == s.current_term {
                let old_commit = s.commit_index;
                s.commit_index = n;
                info!("✓ Leader {} advanced commit_index from {} to {}", s.id, old_commit, n);
            }
        }
    }
}

pub async fn apply_committed_loop(st: SharedState) {
    loop {
        {
            let mut s = st.lock().await;
            while s.last_applied < s.commit_index {
                let next = s.last_applied + 1;
                if let Some(e) = s.log.iter().find(|e| e.index == next).cloned() {
                    s.state_machine.insert(e.key, e.value.clone());
                    s.last_applied = next;
                    info!("📝 Node {} applied entry at index {} (key={}, value={})", 
                          s.id, next, e.key, e.value);
                } else {
                    break;
                }
            }
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}