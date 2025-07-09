use redis::aio::MultiplexedConnection as RedisConnectionManager;
use redis::Client as RedisClient;
use crate::application::CacheRepository;
use async_trait::async_trait;
use tokio::sync::Mutex;
use std::sync::Arc;

pub struct RedisCacheRepository {
    pub manager: Arc<Mutex<RedisConnectionManager>>,
}

impl RedisCacheRepository {
    pub fn new(manager: RedisConnectionManager) -> Self {
        Self { manager: Arc::new(Mutex::new(manager)) }
    }
}

pub async fn create_redis_manager(redis_url: &str) -> Result<RedisConnectionManager, redis::RedisError> {
    let client = RedisClient::open(redis_url)?;
    let conn = client.get_multiplexed_tokio_connection().await?;
    Ok(conn)
}

#[async_trait]
impl CacheRepository for RedisCacheRepository {
    async fn set(&self, key: &str, value: &str) -> Result<(), String> {
        use redis::AsyncCommands;
        let mut conn = self.manager.lock().await;
        conn.set(key, value).await.map_err(|e| e.to_string())
    }
    async fn get(&self, key: &str) -> Result<Option<String>, String> {
        use redis::AsyncCommands;
        let mut conn = self.manager.lock().await;
        conn.get(key).await.map_err(|e| e.to_string())
    }
}
