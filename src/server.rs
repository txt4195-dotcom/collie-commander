use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::Mutex;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use tonic::{Request, Response, Status, transport::Server};

use crate::agent::AgentManager;
use crate::db::Db;
use crate::hub::Hub;
use crate::proto::collie::{
    collie_hub_server::{CollieHub, CollieHubServer},
    AgentConfig, AgentId, AgentInfo, AgentInput, AgentOutput, AgentStatus,
    AgentsResponse, BoardItem, BoardItems, BoardStatus, ChatMessage,
    CreateBoardRequest, ItemId, MediaFilter, MediaFrame, UpdateBoardRequest,
    AgentFilter,
};

type BoxStream<T> = Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send>>;

// ─── Service state ────────────────────────────────────────────────────────────

struct Collie {
    hub:          Hub,
    db:           Arc<Mutex<Db>>,
    agents:       Arc<Mutex<AgentManager>>,
    /// board stage (lowercase) → agent_id
    stage_agents: Arc<HashMap<String, String>>,
}

// ─── gRPC service implementation ──────────────────────────────────────────────

#[tonic::async_trait]
impl CollieHub for Collie {

    // ── Agents ────────────────────────────────────────────────────────────────

    async fn spawn_agent(&self, req: Request<AgentConfig>) -> Result<Response<AgentInfo>, Status> {
        let cfg = req.into_inner();
        let mut mgr = self.agents.lock().await;
        mgr.spawn(&cfg).await.map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(AgentInfo {
            id: cfg.id,
            command: cfg.command,
            status: AgentStatus::AgentRunning as i32,
            started: Some(now_ts()),
            pid: 0,
        }))
    }

    async fn stop_agent(&self, req: Request<AgentId>) -> Result<Response<()>, Status> {
        self.agents.lock().await
            .stop(&req.into_inner().id)
            .map_err(|e| Status::not_found(e.to_string()))?;
        Ok(Response::new(()))
    }

    async fn list_agents(&self, _: Request<()>) -> Result<Response<AgentsResponse>, Status> {
        let mgr = self.agents.lock().await;
        let agents = mgr.list().into_iter().map(|id| AgentInfo {
            id, command: String::new(),
            status: AgentStatus::AgentRunning as i32,
            started: None, pid: 0,
        }).collect();
        Ok(Response::new(AgentsResponse { agents }))
    }

    // ── Agent I/O ─────────────────────────────────────────────────────────────

    async fn send_to_agent(&self, req: Request<AgentInput>) -> Result<Response<()>, Status> {
        let inp = req.into_inner();
        self.agents.lock().await
            .send_input(&inp.agent_id, inp.data)
            .map_err(|e| Status::not_found(e.to_string()))?;
        Ok(Response::new(()))
    }

    type StreamOutputStream = BoxStream<AgentOutput>;
    async fn stream_output(&self, req: Request<AgentFilter>) -> Result<Response<Self::StreamOutputStream>, Status> {
        let ids = req.into_inner().agent_ids;
        let rx  = self.hub.output.subscribe();
        let s   = BroadcastStream::new(rx).filter_map(move |r| {
            r.ok().and_then(|o| {
                if ids.is_empty() || ids.contains(&o.agent_id) { Some(Ok(o)) } else { None }
            })
        });
        Ok(Response::new(Box::pin(s)))
    }

    // ── Chat ──────────────────────────────────────────────────────────────────

    async fn send_chat(&self, req: Request<ChatMessage>) -> Result<Response<()>, Status> {
        let msg  = req.into_inner();
        let text = format!("[CHAT] {}: {}\n", msg.sender, msg.content);
        let _    = self.hub.chat.send(msg.clone());
        // forward to all agents except the sender
        let mgr = self.agents.lock().await;
        for id in mgr.list() {
            if id != msg.sender {
                let _ = mgr.send_input(&id, text.as_bytes().to_vec());
            }
        }
        Ok(Response::new(()))
    }

    type StreamChatStream = BoxStream<ChatMessage>;
    async fn stream_chat(&self, _: Request<()>) -> Result<Response<Self::StreamChatStream>, Status> {
        let s = BroadcastStream::new(self.hub.chat.subscribe())
            .filter_map(|r| r.ok().map(Ok));
        Ok(Response::new(Box::pin(s)))
    }

    // ── Board ─────────────────────────────────────────────────────────────────

    async fn create_item(&self, req: Request<CreateBoardRequest>) -> Result<Response<BoardItem>, Status> {
        let r    = req.into_inner();
        let item = BoardItem {
            id:         short_id(),
            title:      r.title.clone(),
            status:     BoardStatus::Open as i32,
            created_by: r.created_by,
            created:    Some(now_ts()),
            brief:      if r.brief.is_empty() { r.title } else { r.brief },
            test_result: None, root_cause: None,
            decision: None, implementation: None,
        };
        self.db.lock().await.board_create(&item).map_err(internal)?;
        dispatch_board(&self.hub, &self.stage_agents, &self.agents, &item).await;
        let _ = self.hub.board.send(item.clone());
        Ok(Response::new(item))
    }

    async fn get_item(&self, req: Request<ItemId>) -> Result<Response<BoardItem>, Status> {
        let id = req.into_inner().id;
        self.db.lock().await.board_get(&id).map_err(internal)?
            .map(|i| Response::new(i))
            .ok_or_else(|| Status::not_found(&id))
    }

    async fn update_item(&self, req: Request<UpdateBoardRequest>) -> Result<Response<BoardItem>, Status> {
        let r  = req.into_inner();
        let db = self.db.lock().await;
        let mut item = db.board_get(&r.id).map_err(internal)?
            .ok_or_else(|| Status::not_found(&r.id))?;

        if let Some(s) = r.status        { item.status         = s; }
        if let Some(v) = r.test_result   { item.test_result     = Some(v); }
        if let Some(v) = r.root_cause    { item.root_cause      = Some(v); }
        if let Some(v) = r.decision      { item.decision        = Some(v); }
        if let Some(v) = r.implementation{ item.implementation  = Some(v); }

        db.board_update(&item).map_err(internal)?;
        drop(db);
        dispatch_board(&self.hub, &self.stage_agents, &self.agents, &item).await;
        let _ = self.hub.board.send(item.clone());
        Ok(Response::new(item))
    }

    async fn list_items(&self, _: Request<()>) -> Result<Response<BoardItems>, Status> {
        let items = self.db.lock().await.board_list().map_err(internal)?;
        Ok(Response::new(BoardItems { items }))
    }

    type WatchItemsStream = BoxStream<BoardItem>;
    async fn watch_items(&self, _: Request<()>) -> Result<Response<Self::WatchItemsStream>, Status> {
        let s = BroadcastStream::new(self.hub.board.subscribe())
            .filter_map(|r| r.ok().map(Ok));
        Ok(Response::new(Box::pin(s)))
    }

    // ── Media ─────────────────────────────────────────────────────────────────

    async fn send_media(&self, req: Request<tonic::Streaming<MediaFrame>>) -> Result<Response<()>, Status> {
        let mut stream = req.into_inner();
        let hub = self.hub.clone();
        tokio::spawn(async move {
            while let Ok(Some(frame)) = stream.message().await {
                let _ = hub.media.send(frame);
            }
        });
        Ok(Response::new(()))
    }

    type StreamMediaStream = BoxStream<MediaFrame>;
    async fn stream_media(&self, req: Request<MediaFilter>) -> Result<Response<Self::StreamMediaStream>, Status> {
        let f = req.into_inner();
        let s = BroadcastStream::new(self.hub.media.subscribe()).filter_map(move |r| {
            r.ok().and_then(|frame| {
                let src_ok  = f.sources.is_empty() || f.sources.contains(&frame.source);
                let type_ok = f.types.is_empty()   || f.types.contains(&frame.r#type);
                if src_ok && type_ok { Some(Ok(frame)) } else { None }
            })
        });
        Ok(Response::new(Box::pin(s)))
    }
}

// ─── Board pipeline dispatch ──────────────────────────────────────────────────

async fn dispatch_board(
    hub:          &Hub,
    stage_agents: &HashMap<String, String>,
    agents:       &Mutex<AgentManager>,
    item:         &BoardItem,
) {
    let stage = match BoardStatus::try_from(item.status) {
        Ok(s) => format!("{:?}", s).to_lowercase(),
        Err(_) => return,
    };
    let Some(agent_id) = stage_agents.get(&stage) else { return };
    let text = format_task(item);
    let mgr  = agents.lock().await;
    let _ = mgr.send_input(agent_id, text.into_bytes());
    eprintln!("[board] item {} → '{}'", item.id, agent_id);
}

fn format_task(item: &BoardItem) -> String {
    let stage = format!("{:?}", BoardStatus::try_from(item.status).unwrap_or(BoardStatus::Open));
    let mut s = format!(
        "[BOARD_TASK]\nid: {}\nstatus: {}\ntitle: {}\n\nbrief:\n{}\n",
        item.id, stage, item.title, item.brief
    );
    if let Some(v) = &item.test_result   { s.push_str(&format!("\ntest_result:\n{}\n", v)); }
    if let Some(v) = &item.root_cause    { s.push_str(&format!("\nroot_cause:\n{}\n", v)); }
    if let Some(v) = &item.decision      { s.push_str(&format!("\ndecision:\n{}\n", v)); }

    let next = match stage.as_str() {
        "open"         => format!("\nYour job: test this.\nWhen done:\n  collie-commander board update {} --status testing --test-result \"<findings>\"", item.id),
        "testing"      => format!("\nYour job: find root cause.\nWhen done:\n  collie-commander board update {} --status debugging --root-cause \"<analysis>\"", item.id),
        "debugging"    => format!("\nYour job: decide structural changes.\nWhen done:\n  collie-commander board update {} --status architecting --decision \"<decision>\"", item.id),
        "architecting" => format!("\nYour job: implement.\nWhen done:\n  collie-commander board update {} --status coding --implementation \"<summary>\"", item.id),
        "coding"       => format!("\nYour job: verify and close.\nWhen done:\n  collie-commander board update {} --status done", item.id),
        _ => String::new(),
    };
    s.push_str(&next);
    s.push('\n');
    s
}

// ─── Entry point ──────────────────────────────────────────────────────────────

pub async fn serve(addr: &str, config_path: &str) -> Result<()> {
    let hub    = Hub::new();
    let db     = Arc::new(Mutex::new(Db::open("collie.db")?));
    let agents = Arc::new(Mutex::new(AgentManager::new(hub.clone())));

    let (stage_agents, agent_configs) = load_config(config_path);
    eprintln!("[server] stage_agents: {:?}", stage_agents);

    // Auto-spawn agents defined in config
    {
        let mut mgr = agents.lock().await;
        for cfg in &agent_configs {
            match mgr.spawn(cfg).await {
                Ok(()) => eprintln!("[server] spawned '{}'", cfg.id),
                Err(e) => eprintln!("[server] spawn '{}' failed: {}", cfg.id, e),
            }
        }
    }

    let svc = Collie {
        hub, db, agents,
        stage_agents: Arc::new(stage_agents),
    };

    let addr_parsed = addr.parse()?;
    eprintln!("[server] gRPC listening on {}", addr);

    Server::builder()
        .add_service(CollieHubServer::new(svc))
        .serve(addr_parsed)
        .await?;

    Ok(())
}

/// Returns (stage_agents, agent_configs) parsed from collie.toml
fn load_config(path: &str) -> (HashMap<String, String>, Vec<AgentConfig>) {
    let Ok(content) = std::fs::read_to_string(path) else {
        eprintln!("[server] config not found: {}", path);
        return (HashMap::new(), vec![]);
    };
    let Ok(table) = content.parse::<toml::Value>() else {
        eprintln!("[server] config parse error");
        return (HashMap::new(), vec![]);
    };

    let mut stage_map = HashMap::new();
    let mut configs   = vec![];

    if let Some(agents) = table.get("agents").and_then(|a| a.as_array()) {
        for agent in agents {
            let id      = agent.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let command = agent.get("command").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let args: Vec<String> = agent.get("args").and_then(|v| v.as_array())
                .map(|arr| arr.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                .unwrap_or_default();
            let workdir = agent.get("workdir").and_then(|v| v.as_str())
                .or_else(|| agent.get("provision").and_then(|p| p.get("workdir")).and_then(|v| v.as_str()))
                .unwrap_or("").to_string();
            let stage   = agent.get("handles_board_stage").and_then(|v| v.as_str()).unwrap_or("").to_string();

            if id.is_empty() || command.is_empty() { continue; }

            if !stage.is_empty() {
                stage_map.insert(stage.to_lowercase(), id.clone());
            }

            configs.push(AgentConfig { id, command, args, workdir, handles_board_stage: stage, env: HashMap::new() });
        }
    }

    (stage_map, configs)
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

fn now_ts() -> prost_types::Timestamp {
    prost_types::Timestamp { seconds: chrono::Utc::now().timestamp(), nanos: 0 }
}

fn short_id() -> String {
    uuid::Uuid::new_v4().to_string()[..8].to_string()
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}
