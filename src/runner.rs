use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use futures::StreamExt;
use portable_pty::{CommandBuilder, NativePtySystem, PtySize, PtySystem};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::nats::NatsHub;
use crate::protocol::{Action, AgentInfo, AgentStatus, InputMsg, OutputMsg};

pub struct AgentRunner {
    pub agent_id: String,
    pub command: String,
    pub args: Vec<String>,
    pub nats_url: String,
}

pub struct AgentHandle {
    pub agent_id: String,
    pub stop_tx: oneshot::Sender<()>,
    pub join_handle: JoinHandle<Result<()>>,
    pub last_output: Arc<AtomicU64>,
    pub restart_count: u32,
}

impl AgentRunner {
    /// Non-blocking spawn — returns a handle to control the agent.
    pub fn spawn(self) -> Result<AgentHandle> {
        let (stop_tx, stop_rx) = oneshot::channel();
        let last_output = Arc::new(AtomicU64::new(now_epoch()));
        let lo = last_output.clone();
        let agent_id = self.agent_id.clone();

        let join_handle = tokio::spawn(async move {
            self.run_inner(stop_rx, lo).await
        });

        Ok(AgentHandle {
            agent_id,
            stop_tx,
            join_handle,
            last_output,
            restart_count: 0,
        })
    }

    /// Blocking run — backward compatible with existing `start` subcommand.
    pub async fn run(self) -> Result<()> {
        let (_stop_tx, stop_rx) = oneshot::channel();
        let last_output = Arc::new(AtomicU64::new(now_epoch()));
        self.run_inner(stop_rx, last_output).await
    }

    async fn run_inner(
        self,
        stop_rx: oneshot::Receiver<()>,
        last_output: Arc<AtomicU64>,
    ) -> Result<()> {
        let hub = NatsHub::connect(&self.nats_url).await?;

        // Spawn PTY
        let pty_system = NativePtySystem::default();
        let pair = pty_system.openpty(PtySize {
            rows: 40,
            cols: 120,
            pixel_width: 0,
            pixel_height: 0,
        })?;

        let mut cmd = CommandBuilder::new(&self.command);
        for arg in &self.args {
            cmd.arg(arg);
        }
        // Inject environment variables so child agents know their identity
        cmd.env("COLLIE_AGENT_ID", &self.agent_id);
        cmd.env("COLLIE_NATS_URL", &self.nats_url);

        let mut child = pair.slave.spawn_command(cmd)?;
        drop(pair.slave);

        let pid = child.process_id();
        let mut writer = pair.master.take_writer()?;
        let mut reader = pair.master.try_clone_reader()?;

        // Register agent in KV
        let info = AgentInfo {
            agent_id: self.agent_id.clone(),
            command: self.command.clone(),
            args: self.args.clone(),
            status: AgentStatus::Running,
            started_at: chrono::Utc::now().to_rfc3339(),
            pid,
        };
        hub.register_agent(&info).await?;
        eprintln!("[collie] Agent '{}' started (pid: {:?})", self.agent_id, pid);

        // Channel: PTY stdout → async publish
        let (stdout_tx, mut stdout_rx) = mpsc::channel::<Vec<u8>>(256);
        // Channel: async subscribe → PTY stdin
        let (stdin_tx, mut stdin_rx) = mpsc::channel::<Vec<u8>>(256);

        // Thread: PTY reader → channel
        let reader_handle = tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if stdout_tx.blocking_send(buf[..n].to_vec()).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        // Thread: channel → PTY writer
        tokio::task::spawn_blocking(move || {
            while let Some(data) = stdin_rx.blocking_recv() {
                if writer.write_all(&data).is_err() {
                    break;
                }
                let _ = writer.flush();
            }
        });

        // Task: stdout channel → NATS publish
        let agent_id_out = self.agent_id.clone();
        let js_out = NatsHub::connect(&self.nats_url).await?;
        let lo_pub = last_output.clone();
        let publish_handle = tokio::spawn(async move {
            while let Some(data) = stdout_rx.recv().await {
                lo_pub.store(now_epoch(), Ordering::Relaxed);
                let msg = OutputMsg {
                    agent_id: agent_id_out.clone(),
                    data: String::from_utf8_lossy(&data).to_string(),
                    timestamp: chrono::Utc::now().to_rfc3339(),
                };
                if let Ok(payload) = serde_json::to_vec(&msg) {
                    let subject = format!("hub.output.{}", agent_id_out);
                    let _ = js_out
                        .js
                        .publish(subject, Bytes::from(payload))
                        .await;
                }
            }
        });

        // Task: NATS subscribe → stdin channel
        let agent_id_in = self.agent_id.clone();
        let js_in = NatsHub::connect(&self.nats_url).await?;
        let input_subject = format!("hub.input.{}", agent_id_in);

        let stream = js_in
            .js
            .get_stream(crate::nats::STREAM_NAME)
            .await?;

        let consumer_name = format!("input-{}", agent_id_in);
        let consumer = stream
            .get_or_create_consumer(
                &consumer_name,
                async_nats::jetstream::consumer::pull::Config {
                    durable_name: Some(consumer_name.clone()),
                    filter_subject: input_subject,
                    ..Default::default()
                },
            )
            .await?;

        let mut messages = consumer.messages().await?;
        let nats_url_clone = self.nats_url.clone();
        let agent_id_stop = self.agent_id.clone();
        let subscribe_handle = tokio::spawn(async move {
            while let Some(Ok(msg)) = messages.next().await {
                if let Ok(input) = serde_json::from_slice::<InputMsg>(&msg.payload) {
                    match input.action {
                        Action::Send => {
                            if let Some(text) = input.text {
                                let data = if text.ends_with('\n') {
                                    text.into_bytes()
                                } else {
                                    format!("{}\n", text).into_bytes()
                                };
                                if stdin_tx.send(data).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Action::Stop => {
                            let _ = msg.ack().await;
                            break;
                        }
                    }
                }
                let _ = msg.ack().await;
            }

            // Cleanup: mark agent as stopped
            if let Ok(hub) = NatsHub::connect(&nats_url_clone).await {
                let _ = hub.unregister_agent(&agent_id_stop).await;
            }
        });

        // Wait for PTY process to exit, stop signal, or oneshot stop
        tokio::select! {
            _ = reader_handle => {
                eprintln!("[collie] Agent '{}' PTY closed", self.agent_id);
            }
            _ = subscribe_handle => {
                eprintln!("[collie] Agent '{}' received stop", self.agent_id);
                let _ = child.kill();
            }
            _ = stop_rx => {
                eprintln!("[collie] Agent '{}' stop requested via handle", self.agent_id);
                let _ = child.kill();
            }
        }

        publish_handle.abort();
        hub.unregister_agent(&self.agent_id).await?;
        eprintln!("[collie] Agent '{}' stopped", self.agent_id);
        Ok(())
    }
}

fn now_epoch() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
