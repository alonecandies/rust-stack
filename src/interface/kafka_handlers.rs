use axum::{routing::{get, post}, Router, extract::{Path, Extension as AxumExtension}, Json, http::StatusCode};
use std::sync::Arc;
use crate::application::MessageQueue;

pub fn kafka_routes<M: MessageQueue + 'static>(mq: Arc<M>) -> Router {
    Router::new()
        .route("/kafka/produce/:topic", post(produce_message::<M>))
        .route("/kafka/consume/:topic", get(consume_messages::<M>))
        .layer(AxumExtension(mq))
}

async fn produce_message<M: MessageQueue>(
    AxumExtension(mq): AxumExtension<Arc<M>>,
    Path(topic): Path<String>,
    Json(payload): Json<String>,
) -> Result<StatusCode, String> {
    mq.produce(&topic, &payload).await?;
    Ok(StatusCode::CREATED)
}

async fn consume_messages<M: MessageQueue>(
    AxumExtension(mq): AxumExtension<Arc<M>>,
    Path(topic): Path<String>,
) -> Result<Json<Vec<String>>, String> {
    let messages = mq.consume(&topic).await?;
    Ok(Json(messages))
}
