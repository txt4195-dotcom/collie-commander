use anyhow::Result;
use async_nats::jetstream;
use async_nats::jetstream::kv;
use async_nats::jetstream::stream;
use bytes::Bytes;

use crate::protocol::{AgentInfo, BoardItem, ChatMessage};

pub const STREAM_NAME: &str = "HUB";
const KV_BUCKET: &str = "collie_agents";
const BOARD_BUCKET: &str = "collie_board";

pub struct NatsHub {
    pub client: async_nats::Client,
    pub js: jetstream::Context,
}

impl NatsHub {
    pub async fn connect(url: &str) -> Result<Self> {
        let client = async_nats::connect(url).await?;
        let js = jetstream::new(client.clone());
        let hub = Self { client, js };
        hub.ensure_stream().await?;
        Ok(hub)
    }

    async fn ensure_stream(&self) -> Result<()> {
        self.js
            .get_or_create_stream(stream::Config {
                name: STREAM_NAME.to_string(),
                subjects: vec!["hub.>".to_string()],
                retention: stream::RetentionPolicy::Limits,
                max_messages: 100_000,
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    pub async fn ensure_commander_stream(&self, commander_id: &str) -> Result<()> {
        let stream_name = format!("COMMANDER_{}", commander_id);
        self.js
            .get_or_create_stream(stream::Config {
                name: stream_name.clone(),
                subjects: vec![format!("commander.{}.>", commander_id)],
                retention: stream::RetentionPolicy::Limits,
                max_messages: 10_000,
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    pub async fn ensure_kv(&self) -> Result<kv::Store> {
        let store = self
            .js
            .create_key_value(kv::Config {
                bucket: KV_BUCKET.to_string(),
                ..Default::default()
            })
            .await?;
        Ok(store)
    }

    pub async fn publish(&self, subject: &str, payload: &[u8]) -> Result<()> {
        self.js
            .publish(subject.to_string(), Bytes::copy_from_slice(payload))
            .await?
            .await?;
        Ok(())
    }

    pub async fn register_agent(&self, info: &AgentInfo) -> Result<()> {
        let kv = self.ensure_kv().await?;
        let data = serde_json::to_vec(info)?;
        kv.put(&info.agent_id, data.into()).await?;
        Ok(())
    }

    pub async fn unregister_agent(&self, agent_id: &str) -> Result<()> {
        let kv = self.ensure_kv().await?;
        kv.delete(agent_id).await?;
        Ok(())
    }

    pub async fn chat_send(&self, sender: &str, content: &str) -> Result<()> {
        let msg = ChatMessage {
            sender: sender.to_string(),
            content: content.to_string(),
            timestamp: chrono::Utc::now().to_rfc3339(),
        };
        let payload = serde_json::to_vec(&msg)?;
        self.js.publish("hub.chat".to_string(), Bytes::copy_from_slice(&payload)).await?.await?;
        Ok(())
    }

    async fn ensure_board_kv(&self) -> Result<kv::Store> {
        let store = self.js.create_key_value(kv::Config {
            bucket: BOARD_BUCKET.to_string(),
            history: 10,
            ..Default::default()
        }).await?;
        Ok(store)
    }

    pub async fn board_put(&self, item: &BoardItem) -> Result<()> {
        let kv = self.ensure_board_kv().await?;
        let data = serde_json::to_vec(item)?;
        kv.put(&item.id, data.into()).await?;
        let _ = self.client.publish(
            format!("board.updated.{}", item.id),
            serde_json::to_vec(item)?.into(),
        ).await;
        Ok(())
    }

    pub async fn board_list(&self) -> Result<Vec<BoardItem>> {
        let kv = self.ensure_board_kv().await?;
        let mut items = Vec::new();
        use futures::StreamExt;
        let mut keys = kv.keys().await?;
        while let Some(key) = keys.next().await {
            let key = key?;
            if let Some(entry) = kv.get(&key).await? {
                if let Ok(item) = serde_json::from_slice::<BoardItem>(&entry) {
                    items.push(item);
                }
            }
        }
        items.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(items)
    }

    pub async fn board_get(&self, id: &str) -> Result<Option<BoardItem>> {
        let kv = self.ensure_board_kv().await?;
        if let Some(entry) = kv.get(id).await? {
            if let Ok(item) = serde_json::from_slice::<BoardItem>(&entry) {
                return Ok(Some(item));
            }
        }
        Ok(None)
    }

    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>> {
        let kv = self.ensure_kv().await?;
        let mut agents = Vec::new();

        use futures::StreamExt;
        let mut keys = kv.keys().await?;
        while let Some(key) = keys.next().await {
            let key = key?;
            if let Some(entry) = kv.get(&key).await? {
                if let Ok(info) = serde_json::from_slice::<AgentInfo>(&entry) {
                    agents.push(info);
                }
            }
        }
        Ok(agents)
    }
}
