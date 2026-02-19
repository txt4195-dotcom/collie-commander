mod config;
mod manager;
mod mcp;
mod nats;
mod protocol;
mod runner;
mod tui;

use anyhow::Result;
use clap::{Parser, Subcommand};
use futures::StreamExt;

use crate::config::CommanderConfig;
use crate::nats::NatsHub;
use crate::protocol::{Action, ControlMsg, ControlResponse, InputMsg, OutputMsg};
use crate::runner::AgentRunner;

const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";

#[derive(Parser)]
#[command(name = "collie-commander", about = "AI Agent Message Hub via NATS JetStream")]
struct Cli {
    /// NATS server URL
    #[arg(long, default_value = DEFAULT_NATS_URL, global = true)]
    nats_url: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    // --- Multi-agent orchestration ---

    /// Run as a daemon managing multiple agents from a config file
    Run {
        /// Path to collie.toml config file
        #[arg(long)]
        config: String,
    },

    /// TUI console — connect to a running daemon via NATS
    Console,

    /// CLI control — send commands to a running daemon
    Ctl {
        /// Commander ID to target (default: auto-detect)
        #[arg(long, default_value = "default")]
        commander: String,

        #[command(subcommand)]
        action: CtlAction,
    },

    /// Run MCP server over stdio (for Claude agent integration)
    McpServe,

    // --- Legacy single-agent commands (backward compatible) ---

    /// Start an agent in a PTY
    Start {
        /// Agent command (e.g. "claude", "codex")
        command: String,
        /// Custom agent ID (auto-generated if omitted)
        #[arg(long)]
        id: Option<String>,
        /// Arguments passed to the agent command
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Send text to an agent's stdin
    Send {
        /// Agent ID
        agent_id: String,
        /// Text to send
        text: String,
    },
    /// Watch an agent's stdout in real-time
    Watch {
        /// Agent ID
        agent_id: String,
    },
    /// List running agents
    Status,
    /// Stop an agent
    Stop {
        /// Agent ID
        agent_id: String,
    },
}

#[derive(Subcommand)]
enum CtlAction {
    /// List agents on the commander
    List,
    /// Spawn a new agent
    Spawn {
        /// Agent ID
        id: String,
        /// Command to run
        command: String,
        /// Arguments
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Kill an agent
    Kill {
        /// Agent ID
        agent_id: String,
    },
    /// Add a route between agents
    Route {
        /// Source agent ID
        from: String,
        /// Target agent ID
        to: String,
    },
    /// Shutdown the commander
    Shutdown,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        // Multi-agent
        Commands::Run { config } => cmd_run(&cli.nats_url, &config).await,
        Commands::Console => cmd_console(&cli.nats_url).await,
        Commands::Ctl { commander, action } => cmd_ctl(&cli.nats_url, &commander, action).await,
        Commands::McpServe => mcp::run_mcp_server().await,

        // Legacy single-agent
        Commands::Start { command, id, args } => {
            cmd_start(&cli.nats_url, &command, id, args).await
        }
        Commands::Send { agent_id, text } => {
            cmd_send(&cli.nats_url, &agent_id, &text).await
        }
        Commands::Watch { agent_id } => {
            cmd_watch(&cli.nats_url, &agent_id).await
        }
        Commands::Status => cmd_status(&cli.nats_url).await,
        Commands::Stop { agent_id } => {
            cmd_stop(&cli.nats_url, &agent_id).await
        }
    }
}

// --- Multi-agent commands ---

async fn cmd_run(nats_url: &str, config_path: &str) -> Result<()> {
    let config_str = std::fs::read_to_string(config_path)?;
    let config: CommanderConfig = toml::from_str(&config_str)?;

    let commander_id = config
        .commander
        .id
        .clone()
        .unwrap_or_else(|| {
            hostname::get()
                .ok()
                .and_then(|h| h.into_string().ok())
                .unwrap_or_else(|| "default".to_string())
        });

    let effective_nats_url = if nats_url != DEFAULT_NATS_URL {
        nats_url.to_string()
    } else {
        config.commander.nats_url.clone()
    };

    let mut mgr = manager::MultiAgentManager::new(commander_id.clone(), effective_nats_url.clone());
    mgr.load_config(&config);

    // Set up routes
    for route in &config.routes {
        mgr.add_route(route);
    }

    // Spawn configured agents
    mgr.spawn_all_configured().await?;

    eprintln!("[collie] Commander '{}' running. Ctrl+C to stop.", commander_id);

    // Monitor + control plane in parallel
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    // Ctrl+C handler
    let ctrl_c = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(());
    });

    // Control plane
    let control_nats = effective_nats_url.clone();
    let control_id = commander_id.clone();
    let (ctrl_tx, mut ctrl_rx) = tokio::sync::mpsc::channel::<ControlMsg>(32);

    // Control plane listener (forwards to main loop)
    let ctrl_tx_clone = ctrl_tx.clone();
    tokio::spawn(async move {
        let hub = match NatsHub::connect(&control_nats).await {
            Ok(h) => h,
            Err(e) => {
                eprintln!("[collie] Control plane error: {}", e);
                return;
            }
        };
        let subject = format!("commander.{}.control", control_id);
        let mut sub = match hub.client.subscribe(subject.clone()).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[collie] Subscribe error: {}", e);
                return;
            }
        };
        eprintln!("[collie] Control plane listening on '{}'", subject);

        while let Some(msg) = sub.next().await {
            if let Ok(ctrl) = serde_json::from_slice::<ControlMsg>(&msg.payload) {
                // For now, handle inline and reply
                let _ = ctrl_tx_clone.send(ctrl).await;
                // Reply handling is done in the main loop via request-reply
                // For simple approach, we reply directly here
                if let Some(reply_to) = msg.reply {
                    // We can't access mgr here, so we just ack
                    let resp = ControlResponse::Ok {
                        message: "Received".to_string(),
                    };
                    let payload = serde_json::to_vec(&resp).unwrap_or_default();
                    let _ = hub.client.publish(reply_to, bytes::Bytes::from(payload)).await;
                }
            }
        }
    });

    // Monitor loop
    let mut monitor_interval = tokio::time::interval(std::time::Duration::from_secs(5));

    loop {
        tokio::select! {
            _ = monitor_interval.tick() => {
                mgr.monitor_check().await;
            }
            Some(ctrl) = ctrl_rx.recv() => {
                match ctrl {
                    ControlMsg::Shutdown => {
                        mgr.shutdown_all().await;
                        break;
                    }
                    ControlMsg::SpawnAgent { config } => {
                        let _ = mgr.spawn_agent(&config).await;
                    }
                    ControlMsg::StopAgent { agent_id } => {
                        let _ = mgr.stop_agent(&agent_id).await;
                    }
                    _ => {}
                }
            }
            _ = &mut shutdown_rx => {
                eprintln!("\n[collie] Ctrl+C received, shutting down...");
                mgr.shutdown_all().await;
                break;
            }
        }
    }

    ctrl_c.abort();
    eprintln!("[collie] Commander stopped.");
    Ok(())
}

async fn cmd_console(nats_url: &str) -> Result<()> {
    tui::run_console(nats_url).await
}

async fn cmd_ctl(nats_url: &str, commander_id: &str, action: CtlAction) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;
    let subject = format!("commander.{}.control", commander_id);

    let msg = match action {
        CtlAction::List => ControlMsg::ListAgents,
        CtlAction::Spawn { id, command, args } => {
            ControlMsg::SpawnAgent {
                config: config::AgentConfig {
                    id,
                    command,
                    args,
                    restart: config::RestartPolicy::OnFailure,
                    max_restarts: 3,
                    idle_timeout_secs: None,
                },
            }
        }
        CtlAction::Kill { agent_id } => ControlMsg::StopAgent { agent_id },
        CtlAction::Route { from, to } => ControlMsg::AddRoute {
            from,
            to,
            filter: None,
        },
        CtlAction::Shutdown => ControlMsg::Shutdown,
    };

    let payload = serde_json::to_vec(&msg)?;

    // Use request-reply
    let resp = hub
        .client
        .request(subject, bytes::Bytes::from(payload))
        .await?;

    match serde_json::from_slice::<ControlResponse>(&resp.payload) {
        Ok(ControlResponse::Ok { message }) => println!("OK: {}", message),
        Ok(ControlResponse::Error { message }) => eprintln!("Error: {}", message),
        Ok(ControlResponse::AgentList { agents }) => {
            if agents.is_empty() {
                println!("No running agents.");
            } else {
                println!("{:<20} {:<12}", "AGENT_ID", "COMMAND");
                println!("{}", "-".repeat(35));
                for a in &agents {
                    println!("{:<20} {:<12}", a.agent_id, a.command);
                }
            }
        }
        Err(e) => eprintln!("Failed to parse response: {}", e),
    }

    Ok(())
}

// --- Legacy single-agent commands ---

async fn cmd_start(
    nats_url: &str,
    command: &str,
    id: Option<String>,
    args: Vec<String>,
) -> Result<()> {
    let agent_id = id.unwrap_or_else(|| {
        let short = &uuid::Uuid::new_v4().to_string()[..8];
        format!("{}-{}", command, short)
    });

    let runner = AgentRunner {
        agent_id,
        command: command.to_string(),
        args,
        nats_url: nats_url.to_string(),
    };

    runner.run().await
}

async fn cmd_send(nats_url: &str, agent_id: &str, text: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;

    let msg = InputMsg {
        id: uuid::Uuid::new_v4().to_string(),
        action: Action::Send,
        text: Some(text.to_string()),
    };
    let payload = serde_json::to_vec(&msg)?;
    hub.publish(&format!("hub.input.{}", agent_id), &payload)
        .await?;

    eprintln!("[collie] Sent to '{}'", agent_id);
    Ok(())
}

async fn cmd_watch(nats_url: &str, agent_id: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;

    let stream = hub.js.get_stream("HUB").await?;
    let subject = format!("hub.output.{}", agent_id);
    let consumer_name = format!(
        "watch-{}-{}",
        agent_id,
        &uuid::Uuid::new_v4().to_string()[..8]
    );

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

    eprintln!("[collie] Watching '{}'... (Ctrl+C to stop)", agent_id);

    let mut messages = consumer.messages().await?;
    while let Some(Ok(msg)) = messages.next().await {
        if let Ok(output) = serde_json::from_slice::<OutputMsg>(&msg.payload) {
            print!("{}", output.data);
        }
        let _ = msg.ack().await;
    }

    Ok(())
}

async fn cmd_status(nats_url: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;
    let agents = hub.list_agents().await?;

    if agents.is_empty() {
        println!("No running agents.");
        return Ok(());
    }

    println!(
        "{:<20} {:<12} {:<10} {}",
        "AGENT_ID", "COMMAND", "PID", "STARTED"
    );
    println!("{}", "-".repeat(60));
    for agent in &agents {
        println!(
            "{:<20} {:<12} {:<10} {}",
            agent.agent_id,
            agent.command,
            agent.pid.map(|p| p.to_string()).unwrap_or("-".into()),
            &agent.started_at[..19.min(agent.started_at.len())],
        );
    }

    Ok(())
}

async fn cmd_stop(nats_url: &str, agent_id: &str) -> Result<()> {
    let hub = NatsHub::connect(nats_url).await?;

    let msg = InputMsg {
        id: uuid::Uuid::new_v4().to_string(),
        action: Action::Stop,
        text: None,
    };
    let payload = serde_json::to_vec(&msg)?;
    hub.publish(&format!("hub.input.{}", agent_id), &payload)
        .await?;

    eprintln!("[collie] Stop signal sent to '{}'", agent_id);
    Ok(())
}
