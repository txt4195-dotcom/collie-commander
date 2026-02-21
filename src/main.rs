mod db;
mod hub;
mod runner;
mod agent;
mod server;
mod watcher;
mod tui;
mod dashboard;

pub mod proto {
    pub mod collie {
        tonic::include_proto!("collie");
    }
}

use anyhow::Result;
use clap::{Parser, Subcommand};

const DEFAULT_GRPC_ADDR: &str = "0.0.0.0:50051";

#[derive(Parser)]
#[command(name = "collie-commander", about = "AI Agent Hub — gRPC edition")]
struct Cli {
    #[arg(long, env = "COLLIE_GRPC_ADDR", default_value = DEFAULT_GRPC_ADDR)]
    grpc_addr: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start gRPC server + agent daemon
    Serve {
        #[arg(long, default_value = "collie.toml")]
        config: String,
    },
    /// TUI console
    Console,
    /// Web dashboard
    Dashboard {
        #[arg(long, default_value = "3001")]
        port: u16,
    },
    /// Board management
    Board {
        #[command(subcommand)]
        action: BoardCmd,
    },
    /// Send chat message
    Chat { message: String },
}

#[derive(Subcommand)]
enum BoardCmd {
    List,
    Create { title: String, #[arg(long)] brief: Option<String> },
    Show   { id: String },
    Update { id: String, #[arg(long)] status: Option<String> },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Serve { config } => server::serve(&cli.grpc_addr, &config).await,
        Commands::Console => tui::run_console(&cli.grpc_addr).await,
        Commands::Dashboard { port } => dashboard::run(&cli.grpc_addr, port).await,
        Commands::Board { action } => board_cmd(&cli.grpc_addr, action).await,
        Commands::Chat { message } => chat_cmd(&cli.grpc_addr, &message).await,
    }
}

async fn board_cmd(addr: &str, action: BoardCmd) -> Result<()> {
    use proto::collie::collie_hub_client::CollieHubClient;
    use proto::collie::*;
    let mut client = CollieHubClient::connect(format!("http://{}", addr)).await?;
    match action {
        BoardCmd::List => {
            let items = client.list_items(()).await?.into_inner().items;
            if items.is_empty() { println!("Board is empty."); return Ok(()); }
            println!("{:<14} {:<10} {}", "STATUS", "ID", "TITLE");
            println!("{}", "-".repeat(60));
            for item in &items {
                let status = BoardStatus::try_from(item.status).unwrap_or(BoardStatus::Open);
                println!("{:<14} {:<10} {}", format!("{:?}", status).to_uppercase(), &item.id[..8.min(item.id.len())], item.title);
            }
        }
        BoardCmd::Create { title, brief } => {
            let item = client.create_item(CreateBoardRequest {
                title: title.clone(), brief: brief.unwrap_or(title), created_by: "human".into(),
            }).await?.into_inner();
            println!("Created: {} — {}", item.id, item.title);
        }
        BoardCmd::Show { id } => {
            let item = client.get_item(ItemId { id }).await?.into_inner();
            println!("ID:    {}\nTitle: {}\nBrief: {}", item.id, item.title, item.brief);
        }
        BoardCmd::Update { id, status } => {
            let st = status.as_deref().and_then(|s| match s.to_lowercase().as_str() {
                "open"         => Some(BoardStatus::Open as i32),
                "testing"      => Some(BoardStatus::Testing as i32),
                "debugging"    => Some(BoardStatus::Debugging as i32),
                "architecting" => Some(BoardStatus::Architecting as i32),
                "coding"       => Some(BoardStatus::Coding as i32),
                "done"         => Some(BoardStatus::Done as i32),
                _ => None,
            });
            let item = client.update_item(UpdateBoardRequest { id, status: st, ..Default::default() }).await?.into_inner();
            println!("Updated: {}", item.id);
        }
    }
    Ok(())
}

async fn chat_cmd(addr: &str, message: &str) -> Result<()> {
    use proto::collie::collie_hub_client::CollieHubClient;
    use proto::collie::ChatMessage;
    let mut client = CollieHubClient::connect(format!("http://{}", addr)).await?;
    client.send_chat(ChatMessage {
        sender: "human".into(),
        content: message.into(),
        ts: Some(prost_types::Timestamp { seconds: chrono::Utc::now().timestamp(), nanos: 0 }),
    }).await?;
    println!("sent.");
    Ok(())
}
