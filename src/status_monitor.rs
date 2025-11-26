use std::time::Duration;
use tokio::time;
use tracing::info;

use crate::state::*;
use crate::types::Role;

pub async fn status_monitor_loop(st: SharedState) {
    loop {
        time::sleep(Duration::from_secs(5)).await;
        
        let s = st.lock().await;
        
        let role_str = match s.role {
            Role::Leader => "👑 LEADER",
            Role::Candidate => "⚡ CANDIDATE",
            Role::Follower => "👥 FOLLOWER",
        };
        

        info!(
            "📊 Node {} Status: {} | Term: {} | Log: {} entries | Committed: {} | Applied: {}",
            s.id, role_str, s.current_term, s.log.len(), s.commit_index, s.last_applied
        );
        
        if s.role == Role::Leader {
            info!("   Peers: next_index={:?}, match_index={:?}", s.next_index, s.match_index);
        }
        
        if !s.state_machine.is_empty() {
            info!("   State Machine: {} keys stored", s.state_machine.len());
        }
        
    }
}