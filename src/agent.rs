/// PTY agent management — v2 (no NATS, uses Hub broadcast)
pub use crate::runner::{AgentHandle, AgentRunner};

use std::collections::HashMap;
use anyhow::Result;
use crate::hub::Hub;
use crate::proto::collie::{AgentConfig, AgentOutput};

pub struct AgentManager {
    agents: HashMap<String, AgentHandle>,
    hub: Hub,
    nats_url: String, // kept for compatibility during transition, will be removed
}

impl AgentManager {
    pub fn new(hub: Hub) -> Self {
        Self { agents: HashMap::new(), hub, nats_url: String::new() }
    }

    pub async fn spawn(&mut self, config: &AgentConfig) -> Result<()> {
        if self.agents.contains_key(&config.id) {
            anyhow::bail!("Agent '{}' already running", config.id);
        }
        let runner = AgentRunner {
            agent_id: config.id.clone(),
            command: config.command.clone(),
            args: config.args.clone(),
            hub: self.hub.clone(),
        };
        let handle = runner.spawn()?;
        self.agents.insert(config.id.clone(), handle);
        eprintln!("[agent] spawned '{}'", config.id);
        Ok(())
    }

    pub fn stop(&mut self, id: &str) -> Result<()> {
        if let Some(h) = self.agents.remove(id) {
            let _ = h.stop_tx.send(());
            eprintln!("[agent] stopped '{}'", id);
            Ok(())
        } else {
            anyhow::bail!("Agent '{}' not found", id)
        }
    }

    pub fn send_input(&self, id: &str, data: Vec<u8>) -> Result<()> {
        let handle = self.agents.get(id)
            .ok_or_else(|| anyhow::anyhow!("Agent '{}' not found", id))?;
        handle.stdin_tx.send(data)
            .map_err(|e| anyhow::anyhow!("stdin send failed: {}", e))?;
        Ok(())
    }

    pub fn list(&self) -> Vec<String> {
        self.agents.keys().cloned().collect()
    }
}
