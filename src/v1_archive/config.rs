use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
pub struct CommanderConfig {
    pub commander: CommanderSettings,
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
}

#[derive(Debug, Deserialize)]
pub struct CommanderSettings {
    #[serde(default = "default_nats_url")]
    pub nats_url: String,
    pub id: Option<String>,
}

fn default_nats_url() -> String {
    "nats://127.0.0.1:4222".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AgentConfig {
    pub id: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub restart: RestartPolicy,
    #[serde(default = "default_max_restarts")]
    pub max_restarts: u32,
    pub idle_timeout_secs: Option<u64>,
    pub provision: Option<ProvisionConfig>,
    /// Board stage this agent handles. Lowercase status name:
    /// "open" | "testing" | "debugging" | "architecting" | "coding"
    pub handles_board_stage: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ProvisionConfig {
    #[serde(default)]
    pub mcp_servers: Vec<McpServerConfig>,
    #[serde(default)]
    pub hooks: Vec<HookConfig>,
    #[serde(default)]
    pub agents: Vec<AgentFileConfig>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    pub workdir: Option<String>,
    /// Scripts to run before agent spawn
    #[serde(default)]
    pub pre_run: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct McpServerConfig {
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HookConfig {
    pub event: String,
    pub pattern: Option<String>,
    pub command: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AgentFileConfig {
    pub name: String,
    pub file: String,
}

fn default_max_restarts() -> u32 {
    3
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartPolicy {
    Always,
    #[default]
    OnFailure,
    Never,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub from: String,
    pub to: String,
    pub filter: Option<String>,
}
