use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct LogEntry {
    pub term: u64,
    pub index: i64,
    pub key: i64,
    pub value: String,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct RequestVoteArgs {
    pub term: u64,
    pub candidate_id: usize,
    pub last_log_index: i64,
    pub last_log_term: u64,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct RequestVoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct AppendEntriesArgs {
    pub term: u64,
    pub leader_id: usize,
    pub prev_log_index: i64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: i64,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct AppendEntriesResponse {
    pub term: u64,
    pub success: bool,
    pub conflict_index: Option<i64>,
    pub conflict_term: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub struct ClientSet {
    pub key: i64,
    pub value: String,
}

#[derive(Serialize)]
pub struct ClientSetResp {
    pub status: String,
    pub index: Option<i64>,
}

#[derive(Serialize)]
pub struct ClientGetResp {
    pub found: bool,
    pub value: Option<String>,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug)]
pub struct PeerInfo {
    pub id: usize,
    pub addr: String,
}