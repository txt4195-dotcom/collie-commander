use crate::config::AgentConfig;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Send,
    Stop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InputMsg {
    pub id: String,
    pub action: Action,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputMsg {
    pub agent_id: String,
    pub data: String,
    pub timestamp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    Running,
    Stopped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentInfo {
    pub agent_id: String,
    pub command: String,
    pub args: Vec<String>,
    pub status: AgentStatus,
    pub started_at: String,
    pub pid: Option<u32>,
}

// --- Chat ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub sender: String,   // "human" | agent_id
    pub content: String,
    pub timestamp: String,
}

// --- Board ---

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum BoardStatus {
    Open,
    Testing,
    Debugging,
    Architecting,
    Coding,
    Done,
}

impl std::fmt::Display for BoardStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BoardStatus::Open => write!(f, "OPEN"),
            BoardStatus::Testing => write!(f, "TESTING"),
            BoardStatus::Debugging => write!(f, "DEBUGGING"),
            BoardStatus::Architecting => write!(f, "ARCHITECTING"),
            BoardStatus::Coding => write!(f, "CODING"),
            BoardStatus::Done => write!(f, "DONE"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoardItem {
    pub id: String,
    pub title: String,
    pub status: BoardStatus,
    pub created_by: String,  // "human" | agent_id
    pub created_at: String,  // RFC3339
    pub brief: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub test_result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_cause: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub implementation: Option<String>,
}

// --- Control plane messages ---

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMsg {
    SpawnAgent { config: AgentConfig },
    StopAgent { agent_id: String },
    ListAgents,
    AddRoute { from: String, to: String, filter: Option<String> },
    Shutdown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlResponse {
    Ok { message: String },
    Error { message: String },
    AgentList { agents: Vec<AgentInfo> },
}
