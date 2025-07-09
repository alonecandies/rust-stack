use axum::{routing::{get, post}, Router, extract::{Path, Extension as AxumExtension}, Json, http::StatusCode};
use std::sync::Arc;
use crate::application::CacheRepository;

pub fn cache_routes<C: CacheRepository + 'static>(cache: Arc<C>) -> Router {
    Router::new()
        .route("/cache/:key", get(get_cache::<C>))
        .route("/cache/:key", post(set_cache::<C>))
        .layer(AxumExtension(cache))
}

async fn set_cache<C: CacheRepository>(
    AxumExtension(cache): AxumExtension<Arc<C>>,
    Path(key): Path<String>,
    Json(value): Json<String>,
) -> Result<StatusCode, String> {
    cache.set(&key, &value).await?;
    Ok(StatusCode::CREATED)
}

async fn get_cache<C: CacheRepository>(
    AxumExtension(cache): AxumExtension<Arc<C>>,
    Path(key): Path<String>,
) -> Result<Json<Option<String>>, String> {
    let value = cache.get(&key).await?;
    Ok(Json(value))
}
