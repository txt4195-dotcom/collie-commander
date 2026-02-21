use std::convert::Infallible;
use std::sync::Arc;

use anyhow::Result;
use axum::extract::{Path, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio_stream::StreamExt;
use tonic::transport::Channel;

use crate::proto::collie::{
    collie_hub_client::CollieHubClient,
    AgentFilter, BoardStatus, ChatMessage, CreateBoardRequest,
    ItemId, MediaFilter, UpdateBoardRequest,
};

static HTML: &str = include_str!("../dashboard/index.html");

// ─── App state ────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct AppState {
    grpc: CollieHubClient<Channel>,
}

// ─── SSE payload ─────────────────────────────────────────────────────────────

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SsePayload {
    AgentOutput { agent_id: String, data: String },
    Chat        { sender: String, content: String },
    BoardUpdate { item: BoardItemJson },
    Media       { source: String, media_type: i32, data_b64: String },
}

#[derive(Serialize, Deserialize, Clone)]
struct BoardItemJson {
    id: String, title: String, status: i32,
    created_by: String, brief: String,
    test_result: Option<String>, root_cause: Option<String>,
    decision: Option<String>, implementation: Option<String>,
}

impl From<crate::proto::collie::BoardItem> for BoardItemJson {
    fn from(i: crate::proto::collie::BoardItem) -> Self {
        Self {
            id: i.id, title: i.title, status: i.status,
            created_by: i.created_by, brief: i.brief,
            test_result: i.test_result, root_cause: i.root_cause,
            decision: i.decision, implementation: i.implementation,
        }
    }
}

// ─── Entry ────────────────────────────────────────────────────────────────────

pub async fn run(grpc_addr: &str, port: u16) -> Result<()> {
    let url  = format!("http://{}", grpc_addr);
    let chan = Channel::from_shared(url)?.connect().await?;
    let grpc = CollieHubClient::new(chan);

    let state = AppState { grpc };

    let app = Router::new()
        .route("/",               get(index))
        .route("/api/agents",     get(agents))
        .route("/api/board",      get(board_list).post(board_create))
        .route("/api/board/:id",  get(board_get).put(board_update))
        .route("/api/chat",       post(chat_send))
        .route("/api/stream",     get(sse_stream))
        .with_state(state);

    let addr = format!("0.0.0.0:{}", port);
    eprintln!("[dashboard] http://localhost:{}", port);
    axum::serve(tokio::net::TcpListener::bind(&addr).await?, app).await?;
    Ok(())
}

// ─── Handlers ─────────────────────────────────────────────────────────────────

async fn index() -> Html<&'static str> { Html(HTML) }

#[derive(Serialize)]
struct AgentJson { id: String, command: String, status: i32 }

async fn agents(State(s): State<AppState>) -> impl IntoResponse {
    match s.grpc.clone().list_agents(()).await {
        Ok(r) => {
            let agents: Vec<AgentJson> = r.into_inner().agents.into_iter()
                .map(|a| AgentJson { id: a.id, command: a.command, status: a.status })
                .collect();
            Json(agents).into_response()
        }
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn board_list(State(s): State<AppState>) -> impl IntoResponse {
    match s.grpc.clone().list_items(()).await {
        Ok(r) => {
            let items: Vec<BoardItemJson> = r.into_inner().items.into_iter().map(Into::into).collect();
            Json(items).into_response()
        }
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct CreateBody { title: String, #[serde(default)] brief: String }

async fn board_create(State(s): State<AppState>, Json(b): Json<CreateBody>) -> impl IntoResponse {
    let req = CreateBoardRequest {
        title: b.title.clone(),
        brief: if b.brief.is_empty() { b.title } else { b.brief },
        created_by: "human".into(),
    };
    match s.grpc.clone().create_item(req).await {
        Ok(r)  => Json(BoardItemJson::from(r.into_inner())).into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn board_get(State(s): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match s.grpc.clone().get_item(ItemId { id }).await {
        Ok(r)  => Json(BoardItemJson::from(r.into_inner())).into_response(),
        Err(e) => (axum::http::StatusCode::NOT_FOUND, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct UpdateBody {
    status: Option<String>,
    test_result: Option<String>, root_cause: Option<String>,
    decision: Option<String>, implementation: Option<String>,
}

async fn board_update(
    State(s): State<AppState>, Path(id): Path<String>, Json(b): Json<UpdateBody>,
) -> impl IntoResponse {
    let status = b.status.as_deref().and_then(|s| match s.to_lowercase().as_str() {
        "open"         => Some(BoardStatus::Open as i32),
        "testing"      => Some(BoardStatus::Testing as i32),
        "debugging"    => Some(BoardStatus::Debugging as i32),
        "architecting" => Some(BoardStatus::Architecting as i32),
        "coding"       => Some(BoardStatus::Coding as i32),
        "done"         => Some(BoardStatus::Done as i32),
        _ => None,
    });
    let req = UpdateBoardRequest {
        id, status,
        test_result:    b.test_result,
        root_cause:     b.root_cause,
        decision:       b.decision,
        implementation: b.implementation,
    };
    match s.grpc.clone().update_item(req).await {
        Ok(r)  => Json(BoardItemJson::from(r.into_inner())).into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct ChatBody { content: String, #[serde(default = "default_from")] from: String }
fn default_from() -> String { "human".into() }

async fn chat_send(State(s): State<AppState>, Json(b): Json<ChatBody>) -> impl IntoResponse {
    let req = ChatMessage {
        sender: b.from, content: b.content,
        ts: Some(prost_types::Timestamp { seconds: chrono::Utc::now().timestamp(), nanos: 0 }),
    };
    match s.grpc.clone().send_chat(req).await {
        Ok(_)  => axum::http::StatusCode::OK.into_response(),
        Err(e) => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

// ─── SSE: merge agent output + chat + board + media ──────────────────────────

async fn sse_stream(
    State(s): State<AppState>,
) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<SsePayload>(256);

    // agent output
    {
        let tx2 = tx.clone();
        let mut c = s.grpc.clone();
        tokio::spawn(async move {
            let Ok(res) = c.stream_output(AgentFilter { agent_ids: vec![] }).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(out)) = stream.message().await {
                let data = String::from_utf8_lossy(&out.data).to_string();
                let _ = tx2.send(SsePayload::AgentOutput { agent_id: out.agent_id, data }).await;
            }
        });
    }

    // chat
    {
        let tx2 = tx.clone();
        let mut c = s.grpc.clone();
        tokio::spawn(async move {
            let Ok(res) = c.stream_chat(()).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(msg)) = stream.message().await {
                let _ = tx2.send(SsePayload::Chat { sender: msg.sender, content: msg.content }).await;
            }
        });
    }

    // board updates
    {
        let tx2 = tx.clone();
        let mut c = s.grpc.clone();
        tokio::spawn(async move {
            let Ok(res) = c.watch_items(()).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(item)) = stream.message().await {
                let _ = tx2.send(SsePayload::BoardUpdate { item: item.into() }).await;
            }
        });
    }

    // media (screenshots etc)
    {
        let tx2 = tx.clone();
        let mut c = s.grpc.clone();
        tokio::spawn(async move {
            let Ok(res) = c.stream_media(MediaFilter { sources: vec![], types: vec![] }).await else { return };
            let mut stream = res.into_inner();
            while let Ok(Some(frame)) = stream.message().await {
                use base64::Engine;
                let b64 = base64::engine::general_purpose::STANDARD.encode(&frame.data);
                let _ = tx2.send(SsePayload::Media {
                    source: frame.source, media_type: frame.r#type, data_b64: b64,
                }).await;
            }
        });
    }

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx).map(|payload| {
        let data = serde_json::to_string(&payload).unwrap_or_default();
        Ok::<_, Infallible>(Event::default().data(data))
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}
