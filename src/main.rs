mod config;
mod domain;
mod application;
mod infrastructure;
mod interface;

use axum::{serve, Extension};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::signal::unix::{signal, SignalKind};
use infrastructure::{create_mysql_pool, MySqlUserRepository, RedisCacheRepository, create_kafka_producer, create_kafka_consumer, KafkaMessageQueue, start_socket_server, JwtSecret};
use interface::{user_routes, cache_routes, kafka_routes, auth_routes};

/// How long a stop waits for open requests, and after that for the connection to Kafka.
const STOP_TIMEOUT: Duration = Duration::from_secs(1);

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
        let cache_repo = Arc::new(RedisCacheRepository::connect(&config.redis_url).await.expect("Redis connection failed"));
        let kafka_producer = create_kafka_producer(&config.kafka_brokers);
        let kafka_consumer = create_kafka_consumer(&config.kafka_brokers, "rust-stack-group");
        let mq_repo = Arc::new(KafkaMessageQueue::new(kafka_producer, kafka_consumer));
        // Start socket server in background
        let socket_address = SocketAddr::new(config.bind_address, 4000);
        let socket_listener = TcpListener::bind(socket_address).await.expect("Failed to bind TCP socket");
        tracing::info!("Socket server listening on {}", socket_address);
        tokio::spawn(start_socket_server(socket_listener));
        let app = user_routes(user_repo.clone())
            .merge(cache_routes(cache_repo.clone()))
            .merge(kafka_routes(mq_repo.clone()))
            .merge(auth_routes(config.dev_token_endpoint))
            .layer(Extension(JwtSecret(config.jwt_secret)));
        let http_address = SocketAddr::new(config.bind_address, 3000);
        tracing::info!("Starting server on {}", http_address);
        let listener = TcpListener::bind(http_address).await.unwrap();
        let server = serve(listener, app.into_make_service()).with_graceful_shutdown(stop_signal());
        let server = tokio::spawn(server.into_future());
        let time_is_up = async {
            stop_signal().await;
            tracing::info!("Stopping");
            tokio::time::sleep(STOP_TIMEOUT).await;
        };
        tokio::select! {
            ended = server => ended.unwrap().unwrap(),
            () = time_is_up => tracing::warn!("Not everything has ended in time, stopping anyway"),
        }
        // Closing the consumer blocks for long when Kafka is away. On a thread of the runtime that would stop the timers too.
        tokio::task::spawn_blocking(move || drop(mq_repo));
    });
    // Drops the requests that are still open. The next `consume` gets the messages of one that was waiting.
    rt.shutdown_timeout(STOP_TIMEOUT);
}

/// Ctrl-C or the SIGTERM of `docker stop`, which process 1 of a container would ignore without this.
async fn stop_signal() {
    let mut terminate = signal(SignalKind::terminate()).unwrap();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}
