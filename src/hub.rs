/// In-process broadcast channels — replace NATS pub/sub
use tokio::sync::broadcast;
use crate::proto::collie::{AgentOutput, BoardItem, ChatMessage, MediaFrame};

const CAP: usize = 512;

#[derive(Clone)]
pub struct Hub {
    pub output: broadcast::Sender<AgentOutput>,
    pub chat:   broadcast::Sender<ChatMessage>,
    pub board:  broadcast::Sender<BoardItem>,
    pub media:  broadcast::Sender<MediaFrame>,
}

impl Hub {
    pub fn new() -> Self {
        Self {
            output: broadcast::channel(CAP).0,
            chat:   broadcast::channel(CAP).0,
            board:  broadcast::channel(CAP).0,
            media:  broadcast::channel(CAP).0,
        }
    }
}
