use async_trait::async_trait;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewaySession {
    pub session_id: String,
    pub sequence: Option<i64>,
}

#[async_trait]
pub trait SessionStore: Send + Sync + std::fmt::Debug {
    async fn load(&self, shard: [i64; 2]) -> crate::Result<Option<GatewaySession>>;
    async fn save(&self, shard: [i64; 2], session: &GatewaySession) -> crate::Result<()>;
    async fn clear(&self, shard: [i64; 2]) -> crate::Result<()>;
}
