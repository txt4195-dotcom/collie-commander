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
