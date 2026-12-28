// Infrastructure layer: database, cache, message queue, etc.

pub mod mysql;
pub mod redis;
pub mod kafka;
pub mod jwt;
pub mod socket;

pub use mysql::{MySqlUserRepository, create_mysql_pool};
pub use redis::{RedisCacheRepository, create_redis_manager};
pub use kafka::{KafkaMessageQueue, create_kafka_producer, create_kafka_consumer};
pub use jwt::{encode_jwt, decode_jwt, JwtSecret};
pub use socket::start_socket_server;

pub fn init_tracing() {
    use tracing_subscriber::fmt;
    fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .init();
}
