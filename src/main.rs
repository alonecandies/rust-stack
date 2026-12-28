mod config;
mod domain;
mod application;
mod infrastructure;
mod interface;

use axum::{serve, Extension};
use std::sync::Arc;
use tokio::runtime::Runtime;
use infrastructure::{create_mysql_pool, create_redis_manager, MySqlUserRepository, RedisCacheRepository, create_kafka_producer, create_kafka_consumer, KafkaMessageQueue, start_socket_server, JwtSecret};
use interface::{user_routes, cache_routes, kafka_routes, auth_routes};

fn main() {
    // Initialize logging
    infrastructure::init_tracing();
    tracing::info!("Tracing initialized");

    // Load configuration
    let config = match config::AppConfig::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            tracing::error!("Failed to load config: {}", e);
            std::process::exit(1);
        }
    };
    tracing::info!("Configuration loaded");
    if config.dev_token_endpoint {
        tracing::warn!("DEV_TOKEN_ENDPOINT is on: /auth/token signs any claims for any caller. Never do this in production");
    }

    let rt = Runtime::new().unwrap();
    rt.block_on(async move {
        let pool = create_mysql_pool(&config.database_url).await.expect("DB connection failed");
        let user_repo = Arc::new(MySqlUserRepository::new(pool));
        let redis_manager = create_redis_manager(&config.redis_url).await.expect("Redis connection failed");
        let cache_repo = Arc::new(RedisCacheRepository::new(redis_manager));
        let kafka_producer = create_kafka_producer(&config.kafka_brokers);
        let kafka_consumer = create_kafka_consumer(&config.kafka_brokers, "rust-stack-group");
        let mq_repo = Arc::new(KafkaMessageQueue::new(kafka_producer, kafka_consumer));
        // Start socket server in background
        tokio::spawn(start_socket_server("0.0.0.0:4000"));
        let app = user_routes(user_repo.clone())
            .merge(cache_routes(cache_repo.clone()))
            .merge(kafka_routes(mq_repo.clone()))
            .merge(auth_routes(config.dev_token_endpoint))
            .layer(Extension(JwtSecret(config.jwt_secret)));
        tracing::info!("Starting server on 0.0.0.0:3000");
        let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
        serve(listener, app.into_make_service()).await.unwrap();
    });
}
