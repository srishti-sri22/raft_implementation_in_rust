use axum::{
    routing::{get, post}, Router,
};
use clap::Parser;
use std::{net::SocketAddr, sync::Arc};
use tokio::{task,};
use tokio::sync::Mutex;
use tracing::info;

mod types;
mod state;
mod handlers;
mod loops;
mod utils;
mod status_monitor;

use types::*;
use state::*;
use handlers::*;
use loops::*;
use status_monitor::*;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long)]
    id: usize,

    #[arg(long)]
    port: u16,

    #[arg(long, default_value_t = String::new())]
    peers: String,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let args = Args::parse();
    let peers: Vec<PeerInfo> = if args.peers.trim().is_empty() {
        vec![]
    } else {
        args.peers
            .split(',')
            .filter_map(|s| {
                let parts: Vec<&str> = s.split(':').collect();
                if parts.len() == 3 {
                    Some(PeerInfo {
                        id: parts[0].parse().ok()?,
                        addr: format!("{}:{}", parts[1], parts[2]),
                    })
                } else {
                    None
                }
            })
            .collect()
    };

    let state = Arc::new(Mutex::new(RaftState::new(args.id, peers.clone())));

    {
        let s = state.clone();
        task::spawn(async move {
            election_loop(s).await;
        });
    }
    {
        let s = state.clone();
        task::spawn(async move {
            apply_committed_loop(s).await;
        });
    }
    {
        let s = state.clone();
        task::spawn(async move {
            leader_heartbeat_loop(s).await;
        });
    }
    {
        let s = state.clone();
        task::spawn(async move {
            status_monitor_loop(s).await;
        });
    }

    let app_state = state.clone();
    let app = Router::new()
        .route("/raft/request_vote", post(request_vote_handler))
        .route("/raft/append_entries", post(append_entries_handler))
        .route("/client/set", post(client_set_handler))
        .route("/client/get/{key}", get(client_get_handler))
        .route("/status", get(status_handler))
        .with_state(app_state);

    let addr = SocketAddr::from(([0, 0, 0, 0], args.port));
    info!("Node {} listening on {}", args.id, addr);
    
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}