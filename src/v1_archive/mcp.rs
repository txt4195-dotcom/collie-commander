use std::io::{self, BufRead, Write};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::nats::NatsHub;
use crate::protocol::{InputMsg, Action};

// --- JSON-RPC 2.0 types ---

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
struct JsonRpcError {
    code: i32,
    message: String,
}

// --- MCP protocol types ---

#[derive(Debug, Serialize)]
struct McpToolInfo {
    name: String,
    description: String,
    #[serde(rename = "inputSchema")]
    input_schema: Value,
}

fn tool_definitions() -> Vec<McpToolInfo> {
    vec![
        McpToolInfo {
            name: "list_agents".into(),
            description: "List all running agents managed by collie-commander".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {},
                "required": []
            }),
        },
        McpToolInfo {
            name: "send_message".into(),
            description: "Send a text message to a specific agent's stdin".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "to": { "type": "string", "description": "Target agent ID" },
                    "text": { "type": "string", "description": "Message text to send" }
                },
                "required": ["to", "text"]
            }),
        },
        McpToolInfo {
            name: "get_output".into(),
            description: "Get recent output from an agent".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "agent_id": { "type": "string", "description": "Agent ID" },
                    "lines": { "type": "integer", "description": "Number of recent lines (default 50)" }
                },
                "required": ["agent_id"]
            }),
        },
        McpToolInfo {
            name: "provision_agent".into(),
            description: "Set up MCP servers, hooks, agent files, and env vars for an agent's workdir".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "workdir": { "type": "string", "description": "Working directory to provision" },
                    "mcp_servers": {
                        "type": "array",
                        "description": "MCP servers to add",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": { "type": "string" },
                                "command": { "type": "string" },
                                "args": { "type": "array", "items": { "type": "string" } }
                            },
                            "required": ["name", "command"]
                        }
                    },
                    "hooks": {
                        "type": "array",
                        "description": "Claude Code hooks to configure",
                        "items": {
                            "type": "object",
                            "properties": {
                                "event": { "type": "string" },
                                "pattern": { "type": "string" },
                                "command": { "type": "string" }
                            },
                            "required": ["event", "command"]
                        }
                    },
                    "env": {
                        "type": "object",
                        "description": "Environment variables to set",
                        "additionalProperties": { "type": "string" }
                    }
                },
                "required": ["workdir"]
            }),
        },
        McpToolInfo {
            name: "broadcast".into(),
            description: "Send a message to all running agents".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "text": { "type": "string", "description": "Message to broadcast" }
                },
                "required": ["text"]
            }),
        },
    ]
}

pub async fn run_mcp_server() -> Result<()> {
    let nats_url = std::env::var("COLLIE_NATS_URL")
        .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());

    let hub = NatsHub::connect(&nats_url).await?;

    let stdin = io::stdin();
    let mut stdout = io::stdout();

    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };

        if line.trim().is_empty() {
            continue;
        }

        let req: JsonRpcRequest = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(e) => {
                let resp = JsonRpcResponse {
                    jsonrpc: "2.0".into(),
                    id: Value::Null,
                    result: None,
                    error: Some(JsonRpcError {
                        code: -32700,
                        message: format!("Parse error: {}", e),
                    }),
                };
                write_response(&mut stdout, &resp)?;
                continue;
            }
        };

        let id = req.id.clone().unwrap_or(Value::Null);
        let resp = handle_request(&hub, &req).await;
        let response = match resp {
            Ok(result) => JsonRpcResponse {
                jsonrpc: "2.0".into(),
                id,
                result: Some(result),
                error: None,
            },
            Err(e) => JsonRpcResponse {
                jsonrpc: "2.0".into(),
                id,
                result: None,
                error: Some(JsonRpcError {
                    code: -32603,
                    message: e.to_string(),
                }),
            },
        };

        write_response(&mut stdout, &response)?;
    }

    Ok(())
}

async fn handle_request(hub: &NatsHub, req: &JsonRpcRequest) -> Result<Value> {
    match req.method.as_str() {
        "initialize" => {
            Ok(serde_json::json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "collie-commander",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }))
        }
        "notifications/initialized" => {
            Ok(Value::Null)
        }
        "tools/list" => {
            let tools = tool_definitions();
            Ok(serde_json::json!({ "tools": tools }))
        }
        "tools/call" => {
            let tool_name = req.params.get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let args = req.params.get("arguments")
                .cloned()
                .unwrap_or(Value::Object(Default::default()));

            call_tool(hub, tool_name, &args).await
        }
        _ => {
            anyhow::bail!("Unknown method: {}", req.method);
        }
    }
}

async fn call_tool(hub: &NatsHub, name: &str, args: &Value) -> Result<Value> {
    match name {
        "list_agents" => {
            let agents = hub.list_agents().await?;
            let text = if agents.is_empty() {
                "No running agents.".to_string()
            } else {
                agents
                    .iter()
                    .map(|a| format!("{} ({}) [pid: {}]", a.agent_id, a.command, a.pid.map(|p| p.to_string()).unwrap_or("-".into())))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            Ok(mcp_text_result(&text))
        }
        "send_message" => {
            let to = args.get("to").and_then(|v| v.as_str()).unwrap_or("");
            let text = args.get("text").and_then(|v| v.as_str()).unwrap_or("");
            if to.is_empty() || text.is_empty() {
                anyhow::bail!("'to' and 'text' are required");
            }

            let msg = InputMsg {
                id: uuid::Uuid::new_v4().to_string(),
                action: Action::Send,
                text: Some(text.to_string()),
            };
            let payload = serde_json::to_vec(&msg)?;
            hub.publish(&format!("hub.input.{}", to), &payload).await?;

            Ok(mcp_text_result(&format!("Sent to '{}'", to)))
        }
        "get_output" => {
            let agent_id = args.get("agent_id").and_then(|v| v.as_str()).unwrap_or("");
            let max_lines = args.get("lines").and_then(|v| v.as_u64()).unwrap_or(50) as usize;

            if agent_id.is_empty() {
                anyhow::bail!("'agent_id' is required");
            }

            // Read recent messages from JetStream
            let stream = hub.js.get_stream(crate::nats::STREAM_NAME).await?;
            let subject = format!("hub.output.{}", agent_id);
            let consumer_name = format!(
                "mcp-read-{}-{}",
                agent_id,
                &uuid::Uuid::new_v4().to_string()[..8]
            );
            let consumer = stream
                .get_or_create_consumer(
                    &consumer_name,
                    async_nats::jetstream::consumer::pull::Config {
                        filter_subject: subject,
                        deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::Last,
                        max_deliver: 1,
                        ..Default::default()
                    },
                )
                .await?;

            let mut messages = consumer.fetch().max_messages(max_lines).messages().await?;
            let mut output = String::new();
            use futures::StreamExt;
            while let Some(Ok(msg)) = messages.next().await {
                if let Ok(out) = serde_json::from_slice::<crate::protocol::OutputMsg>(&msg.payload) {
                    output.push_str(&out.data);
                }
                let _ = msg.ack().await;
            }

            // Clean up ephemeral consumer
            let _ = stream.delete_consumer(&consumer_name).await;

            if output.is_empty() {
                Ok(mcp_text_result(&format!("No recent output from '{}'", agent_id)))
            } else {
                Ok(mcp_text_result(&output))
            }
        }
        "provision_agent" => {
            let workdir = args.get("workdir").and_then(|v| v.as_str()).unwrap_or("");
            if workdir.is_empty() {
                anyhow::bail!("'workdir' is required");
            }
            let workdir_path = std::path::Path::new(workdir);

            let mut results = Vec::new();

            // MCP servers
            if let Some(servers) = args.get("mcp_servers").and_then(|v| v.as_array()) {
                for s in servers {
                    let name = s.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let command = s.get("command").and_then(|v| v.as_str()).unwrap_or("");
                    let mcp_args: Vec<String> = s.get("args")
                        .and_then(|v| v.as_array())
                        .map(|arr| arr.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                        .unwrap_or_default();

                    let mut cmd = tokio::process::Command::new("claude");
                    cmd.args(["mcp", "add", "--scope", "project", name, command]);
                    cmd.args(&mcp_args);
                    cmd.current_dir(workdir_path);
                    match cmd.status().await {
                        Ok(st) if st.success() => results.push(format!("MCP '{}': ok", name)),
                        _ => results.push(format!("MCP '{}': failed", name)),
                    }
                }
            }

            // Hooks
            if let Some(hooks) = args.get("hooks").and_then(|v| v.as_array()) {
                let hooks_dir = workdir_path.join(".claude");
                let _ = std::fs::create_dir_all(&hooks_dir);
                let hooks_path = hooks_dir.join("hooks.json");

                let mut hooks_map: serde_json::Map<String, serde_json::Value> =
                    if hooks_path.exists() {
                        let content = std::fs::read_to_string(&hooks_path).unwrap_or_default();
                        serde_json::from_str(&content).unwrap_or_default()
                    } else {
                        serde_json::Map::new()
                    };

                for h in hooks {
                    let event = h.get("event").and_then(|v| v.as_str()).unwrap_or("");
                    let command = h.get("command").and_then(|v| v.as_str()).unwrap_or("");
                    let pattern = h.get("pattern").and_then(|v| v.as_str());

                    let entry = hooks_map
                        .entry(event)
                        .or_insert_with(|| serde_json::json!([]));
                    if let Some(arr) = entry.as_array_mut() {
                        let mut hook_obj = serde_json::json!({ "command": command });
                        if let Some(p) = pattern {
                            hook_obj["pattern"] = serde_json::json!(p);
                        }
                        arr.push(hook_obj);
                    }
                }

                match std::fs::write(&hooks_path, serde_json::to_string_pretty(&hooks_map).unwrap_or_default()) {
                    Ok(_) => results.push("Hooks: ok".to_string()),
                    Err(e) => results.push(format!("Hooks: failed ({})", e)),
                }
            }

            if results.is_empty() {
                Ok(mcp_text_result("No provisioning actions specified"))
            } else {
                Ok(mcp_text_result(&results.join("\n")))
            }
        }
        "broadcast" => {
            let text = args.get("text").and_then(|v| v.as_str()).unwrap_or("");
            if text.is_empty() {
                anyhow::bail!("'text' is required");
            }

            let agents = hub.list_agents().await?;
            let mut sent = 0;
            for agent in &agents {
                let msg = InputMsg {
                    id: uuid::Uuid::new_v4().to_string(),
                    action: Action::Send,
                    text: Some(text.to_string()),
                };
                if let Ok(payload) = serde_json::to_vec(&msg) {
                    let _ = hub.publish(&format!("hub.input.{}", agent.agent_id), &payload).await;
                    sent += 1;
                }
            }

            Ok(mcp_text_result(&format!("Broadcast to {} agents", sent)))
        }
        _ => {
            anyhow::bail!("Unknown tool: {}", name);
        }
    }
}

fn mcp_text_result(text: &str) -> Value {
    serde_json::json!({
        "content": [{ "type": "text", "text": text }]
    })
}

fn write_response(stdout: &mut io::Stdout, resp: &JsonRpcResponse) -> Result<()> {
    let json = serde_json::to_string(resp)?;
    writeln!(stdout, "{}", json)?;
    stdout.flush()?;
    Ok(())
}
