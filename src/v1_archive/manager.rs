use std::collections::HashMap;
use std::sync::Arc;
use crate::protocol::BoardItem;

use anyhow::Result;
use bytes::Bytes;
use futures::StreamExt;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use crate::config::{AgentConfig, CommanderConfig, RestartPolicy, RouteConfig};
use crate::nats::NatsHub;
use crate::protocol::{Action, ChatMessage, ControlMsg, ControlResponse, AgentInfo, InputMsg, OutputMsg};
use crate::runner::{AgentHandle, AgentRunner};

pub struct MultiAgentManager {
    pub commander_id: String,
    pub nats_url: String,
    agents: HashMap<String, AgentHandle>,
    agent_configs: HashMap<String, AgentConfig>,
    route_handles: Vec<JoinHandle<()>>,
    chat_agent_ids: Arc<RwLock<Vec<String>>>,
    /// stage (lowercase) → agent_id. Built from config.
    stage_agents: HashMap<String, String>,
}

impl MultiAgentManager {
    pub fn new(commander_id: String, nats_url: String) -> Self {
        Self {
            commander_id,
            nats_url,
            agents: HashMap::new(),
            agent_configs: HashMap::new(),
            route_handles: Vec::new(),
            chat_agent_ids: Arc::new(RwLock::new(Vec::new())),
            stage_agents: HashMap::new(),
        }
    }

    /// Subscribe to hub.chat and forward every message to all running agents' stdinS.
    /// Format sent to agent: "[CHAT] sender: content\n"
    pub fn start_chat_broadcast(&mut self) {
        let nats_url = self.nats_url.clone();
        let agent_ids = Arc::clone(&self.chat_agent_ids);

        let h = tokio::spawn(async move {
            if let Err(e) = run_chat_broadcast(&nats_url, agent_ids).await {
                eprintln!("[manager] Chat broadcast error: {}", e);
            }
        });
        self.route_handles.push(h);
        eprintln!("[manager] Chat broadcast active on hub.chat");
    }

    pub fn load_config(&mut self, config: &CommanderConfig) {
        for ac in &config.agents {
            self.agent_configs.insert(ac.id.clone(), ac.clone());
            if let Some(stage) = &ac.handles_board_stage {
                self.stage_agents.insert(stage.to_lowercase(), ac.id.clone());
                eprintln!("[manager] {} handles board stage '{}'", ac.id, stage);
            }
        }
    }

    /// Watch board.updated.* and dispatch to the agent responsible for each stage.
    pub fn start_board_watcher(&mut self) {
        let stage_agents = self.stage_agents.clone();
        if stage_agents.is_empty() {
            return; // No agents configured for board stages
        }
        let nats_url = self.nats_url.clone();
        let h = tokio::spawn(async move {
            if let Err(e) = run_board_watcher(&nats_url, stage_agents).await {
                eprintln!("[manager] Board watcher error: {}", e);
            }
        });
        self.route_handles.push(h);
        eprintln!("[manager] Board watcher active");
    }

    pub async fn spawn_all_configured(&mut self) -> Result<()> {
        let configs: Vec<AgentConfig> = self.agent_configs.values().cloned().collect();
        for ac in configs {
            self.spawn_agent(&ac).await?;
        }
        Ok(())
    }

    pub async fn spawn_agent(&mut self, config: &AgentConfig) -> Result<()> {
        if self.agents.contains_key(&config.id) {
            anyhow::bail!("Agent '{}' already running", config.id);
        }

        let runner = AgentRunner {
            agent_id: config.id.clone(),
            command: config.command.clone(),
            args: config.args.clone(),
            nats_url: self.nats_url.clone(),
            provision: config.provision.clone(),
        };

        let handle = runner.spawn()?;
        self.agent_configs
            .entry(config.id.clone())
            .or_insert_with(|| config.clone());
        self.agents.insert(config.id.clone(), handle);
        self.chat_agent_ids.write().await.push(config.id.clone());
        eprintln!("[manager] Spawned agent '{}'", config.id);
        Ok(())
    }

    pub async fn stop_agent(&mut self, agent_id: &str) -> Result<()> {
        if let Some(handle) = self.agents.remove(agent_id) {
            let _ = handle.stop_tx.send(());
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                handle.join_handle,
            )
            .await;
            self.chat_agent_ids.write().await.retain(|id| id != agent_id);
            eprintln!("[manager] Stopped agent '{}'", agent_id);
        } else {
            anyhow::bail!("Agent '{}' not found", agent_id);
        }
        Ok(())
    }

    pub async fn shutdown_all(&mut self) {
        let ids: Vec<String> = self.agents.keys().cloned().collect();
        for id in ids {
            let _ = self.stop_agent(&id).await;
        }
        for h in self.route_handles.drain(..) {
            h.abort();
        }
        eprintln!("[manager] All agents stopped");
    }

    pub fn list_agents(&self) -> Vec<AgentInfo> {
        self.agents
            .iter()
            .map(|(id, _handle)| {
                let config = self.agent_configs.get(id);
                AgentInfo {
                    agent_id: id.clone(),
                    command: config.map(|c| c.command.clone()).unwrap_or_default(),
                    args: config.map(|c| c.args.clone()).unwrap_or_default(),
                    status: crate::protocol::AgentStatus::Running,
                    started_at: String::new(),
                    pid: None,
                }
            })
            .collect()
    }

    /// Check for dead agents and restart if policy allows.
    pub async fn monitor_check(&mut self) {
        let mut dead: Vec<String> = Vec::new();
        for (id, handle) in &self.agents {
            if handle.join_handle.is_finished() {
                dead.push(id.clone());
            }
        }

        for id in dead {
            let handle = self.agents.remove(&id).unwrap();
            let config = match self.agent_configs.get(&id) {
                Some(c) => c.clone(),
                None => continue,
            };

            let should_restart = match config.restart {
                RestartPolicy::Always => true,
                RestartPolicy::OnFailure => {
                    // Check if the task returned an error
                    match handle.join_handle.await {
                        Ok(Ok(())) => false,
                        _ => true,
                    }
                }
                RestartPolicy::Never => false,
            };

            if should_restart && handle.restart_count < config.max_restarts {
                eprintln!(
                    "[manager] Restarting '{}' (attempt {}/{})",
                    id,
                    handle.restart_count + 1,
                    config.max_restarts
                );
                let runner = AgentRunner {
                    agent_id: id.clone(),
                    command: config.command.clone(),
                    args: config.args.clone(),
                    nats_url: self.nats_url.clone(),
                    provision: config.provision.clone(),
                };
                if let Ok(mut new_handle) = runner.spawn() {
                    new_handle.restart_count = handle.restart_count + 1;
                    self.agents.insert(id, new_handle);
                }
            } else {
                eprintln!("[manager] Agent '{}' exited (no restart)", id);
            }
        }
    }

    pub fn add_route(&mut self, route: &RouteConfig) {
        let nats_url = self.nats_url.clone();
        let from = route.from.clone();
        let to = route.to.clone();
        let _filter = route.filter.clone();

        let h = tokio::spawn(async move {
            if let Err(e) = run_route(&nats_url, &from, &to).await {
                eprintln!("[manager] Route {}→{} error: {}", from, to, e);
            }
        });
        self.route_handles.push(h);
        eprintln!("[manager] Route {} → {} active", route.from, route.to);
    }

    /// Listen for control messages on `commander.{id}.control` (core NATS, not JetStream).
    pub async fn control_plane_loop(&mut self) -> Result<()> {
        let hub = NatsHub::connect(&self.nats_url).await?;
        let subject = format!("commander.{}.control", self.commander_id);
        let mut sub = hub.client.subscribe(subject.clone()).await?;
        eprintln!("[manager] Control plane listening on '{}'", subject);

        while let Some(msg) = sub.next().await {
            let reply = msg.reply.clone();
            let resp = match serde_json::from_slice::<ControlMsg>(&msg.payload) {
                Ok(ctrl) => self.handle_control(ctrl).await,
                Err(e) => ControlResponse::Error {
                    message: format!("Invalid control message: {}", e),
                },
            };

            if let Some(reply_to) = reply {
                let payload = serde_json::to_vec(&resp).unwrap_or_default();
                let _ = hub.client.publish(reply_to, Bytes::from(payload)).await;
            }
        }

        Ok(())
    }

    async fn handle_control(&mut self, msg: ControlMsg) -> ControlResponse {
        match msg {
            ControlMsg::SpawnAgent { config } => {
                match self.spawn_agent(&config).await {
                    Ok(()) => ControlResponse::Ok {
                        message: format!("Spawned '{}'", config.id),
                    },
                    Err(e) => ControlResponse::Error {
                        message: e.to_string(),
                    },
                }
            }
            ControlMsg::StopAgent { agent_id } => {
                match self.stop_agent(&agent_id).await {
                    Ok(()) => ControlResponse::Ok {
                        message: format!("Stopped '{}'", agent_id),
                    },
                    Err(e) => ControlResponse::Error {
                        message: e.to_string(),
                    },
                }
            }
            ControlMsg::ListAgents => {
                ControlResponse::AgentList {
                    agents: self.list_agents(),
                }
            }
            ControlMsg::AddRoute { from, to, filter } => {
                let route = RouteConfig { from: from.clone(), to: to.clone(), filter };
                self.add_route(&route);
                ControlResponse::Ok {
                    message: format!("Route {} → {} added", from, to),
                }
            }
            ControlMsg::Shutdown => {
                self.shutdown_all().await;
                ControlResponse::Ok {
                    message: "Shutdown complete".to_string(),
                }
            }
        }
    }
}

/// Watch board.updated.* and dispatch items to the agent configured for each stage.
async fn run_board_watcher(nats_url: &str, stage_agents: HashMap<String, String>) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;
    let mut sub = hub.client.subscribe("board.updated.*".to_string()).await?;

    while let Some(msg) = sub.next().await {
        let item = match serde_json::from_slice::<BoardItem>(&msg.payload) {
            Ok(i) => i,
            Err(_) => continue,
        };

        let stage_key = format!("{}", item.status).to_lowercase();
        let Some(agent_id) = stage_agents.get(&stage_key) else { continue };

        let text = format_board_task(&item);
        let input = InputMsg {
            id: uuid::Uuid::new_v4().to_string(),
            action: Action::Send,
            text: Some(text),
        };
        if let Ok(payload) = serde_json::to_vec(&input) {
            let _ = hub.js.publish(format!("hub.input.{}", agent_id), Bytes::from(payload)).await;
            eprintln!("[manager] Board item {} dispatched to '{}'", item.id, agent_id);
        }
    }
    Ok(())
}

fn format_board_task(item: &BoardItem) -> String {
    let status = format!("{}", item.status);
    let mut msg = format!(
        "[BOARD_TASK]\nid: {}\nstatus: {}\ntitle: {}\n\nbrief:\n{}\n",
        item.id, status, item.title, item.brief
    );

    if let Some(ref v) = item.test_result  { msg.push_str(&format!("\ntest_result:\n{}\n", v)); }
    if let Some(ref v) = item.root_cause   { msg.push_str(&format!("\nroot_cause:\n{}\n", v)); }
    if let Some(ref v) = item.decision     { msg.push_str(&format!("\ndecision:\n{}\n", v)); }
    if let Some(ref v) = item.implementation { msg.push_str(&format!("\nimplementation:\n{}\n", v)); }

    let next = match status.as_str() {
        "OPEN" => format!(
            "\nYour job: test this.\nWhen done:\n  collie-commander board update {} --status testing --test-result \"<findings>\"",
            item.id
        ),
        "TESTING" => format!(
            "\nYour job: find the root cause.\nWhen done:\n  collie-commander board update {} --status debugging --root-cause \"<analysis>\"",
            item.id
        ),
        "DEBUGGING" => format!(
            "\nYour job: decide structural changes.\nWhen done:\n  collie-commander board update {} --status architecting --decision \"<decision>\"",
            item.id
        ),
        "ARCHITECTING" => format!(
            "\nYour job: implement the changes.\nWhen done:\n  collie-commander board update {} --status coding --implementation \"<summary>\"",
            item.id
        ),
        "CODING" => format!(
            "\nYour job: verify and close.\nWhen done:\n  collie-commander board update {} --status done",
            item.id
        ),
        _ => String::new(),
    };
    msg.push_str(&next);
    msg.push('\n');
    msg
}

/// Subscribe to hub.chat and forward each message to all agent stdinS.
async fn run_chat_broadcast(nats_url: &str, agent_ids: Arc<RwLock<Vec<String>>>) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;
    let mut sub = hub.client.subscribe("hub.chat".to_string()).await?;

    while let Some(msg) = sub.next().await {
        let chat = match serde_json::from_slice::<ChatMessage>(&msg.payload) {
            Ok(c) => c,
            Err(_) => continue,
        };
        let text = format!("[CHAT] {}: {}\n", chat.sender, chat.content);
        let ids = agent_ids.read().await.clone();
        for agent_id in &ids {
            // Don't echo back to the sender
            if agent_id == &chat.sender { continue; }
            let input = InputMsg {
                id: uuid::Uuid::new_v4().to_string(),
                action: Action::Send,
                text: Some(text.clone()),
            };
            if let Ok(payload) = serde_json::to_vec(&input) {
                let subject = format!("hub.input.{}", agent_id);
                let _ = hub.js.publish(subject, Bytes::from(payload)).await;
            }
        }
    }
    Ok(())
}

/// Route output from one agent to another's input.
async fn run_route(nats_url: &str, from: &str, to: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;
    let subject = format!("hub.output.{}", from);

    let stream = hub.js.get_stream(crate::nats::STREAM_NAME).await?;
    let consumer_name = format!("route-{}-{}-{}", from, to, &uuid::Uuid::new_v4().to_string()[..8]);
    let consumer = stream
        .get_or_create_consumer(
            &consumer_name,
            async_nats::jetstream::consumer::pull::Config {
                filter_subject: subject,
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
                ..Default::default()
            },
        )
        .await?;

    let mut messages = consumer.messages().await?;
    while let Some(Ok(msg)) = messages.next().await {
        if let Ok(output) = serde_json::from_slice::<OutputMsg>(&msg.payload) {
            // Forward as input to the target agent
            let input = crate::protocol::InputMsg {
                id: uuid::Uuid::new_v4().to_string(),
                action: crate::protocol::Action::Send,
                text: Some(output.data),
            };
            if let Ok(payload) = serde_json::to_vec(&input) {
                let target_subject = format!("hub.input.{}", to);
                let _ = hub
                    .js
                    .publish(target_subject, Bytes::from(payload))
                    .await;
            }
        }
        let _ = msg.ack().await;
    }

    Ok(())
}
