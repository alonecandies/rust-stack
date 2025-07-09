use async_trait::async_trait;

#[async_trait]
pub trait MessageQueue: Send + Sync {
    async fn produce(&self, topic: &str, payload: &str) -> Result<(), String>;
    async fn consume(&self, topic: &str) -> Result<Vec<String>, String>;
}
