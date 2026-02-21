use std::io::{Read, Write};
use anyhow::Result;
use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use tokio::sync::oneshot;

use crate::hub::Hub;
use crate::proto::collie::AgentOutput;

pub struct AgentHandle {
    pub stop_tx:  oneshot::Sender<()>,
    pub stdin_tx: std::sync::mpsc::SyncSender<Vec<u8>>,
    pub restart_count: u32,
}

pub struct AgentRunner {
    pub agent_id: String,
    pub command:  String,
    pub args:     Vec<String>,
    pub hub:      Hub,
}

impl AgentRunner {
    pub fn spawn(self) -> Result<AgentHandle> {
        let pty = native_pty_system();
        let pair = pty.openpty(PtySize {
            rows: 50, cols: 220, pixel_width: 0, pixel_height: 0,
        })?;

        let mut cmd = CommandBuilder::new(&self.command);
        for arg in &self.args { cmd.arg(arg); }
        let _child = pair.slave.spawn_command(cmd)?;

        let mut reader = pair.master.try_clone_reader()?;
        let mut writer = pair.master.take_writer()?;

        let (stop_tx, _stop_rx) = oneshot::channel::<()>();
        let (stdin_tx, stdin_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(64);

        let agent_id = self.agent_id.clone();
        let hub = self.hub.clone();

        // stdout → hub.output broadcast
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = hub.output.send(AgentOutput {
                            agent_id: agent_id.clone(),
                            data: buf[..n].to_vec(),
                            ts: Some(prost_types::Timestamp {
                                seconds: chrono::Utc::now().timestamp(),
                                nanos: 0,
                            }),
                        });
                    }
                }
            }
        });

        // stdin channel → PTY writer
        std::thread::spawn(move || {
            for data in stdin_rx {
                if writer.write_all(&data).is_err() { break; }
            }
        });

        Ok(AgentHandle { stop_tx, stdin_tx, restart_count: 0 })
    }
}
