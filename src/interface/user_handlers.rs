use axum::{routing::{get, post, put, delete}, Router, extract::{Path, Extension}, Json};
use std::sync::Arc;
use crate::application::{UserDTO, UserRepository};
use crate::domain::User;

pub fn user_routes<R: UserRepository + 'static>(repo: Arc<R>) -> Router {
    Router::new()
        .route("/users", post(create_user::<R>))
        .route("/users/:id", get(get_user::<R>))
        .route("/users/:id", put(update_user::<R>))
        .route("/users/:id", delete(delete_user::<R>))
        .layer(Extension(repo))
}

async fn create_user<R: UserRepository>(
    Extension(repo): Extension<Arc<R>>,
    Json(payload): Json<UserDTO>,
) -> Result<Json<UserDTO>, String> {
    let user = User {
        id: 0,
        username: payload.username,
        email: payload.email,
    };
    let created = repo.create_user(&user).await?;
    Ok(Json(UserDTO::from(created)))
}

async fn get_user<R: UserRepository>(
    Extension(repo): Extension<Arc<R>>,
    Path(id): Path<i64>,
) -> Result<Json<UserDTO>, String> {
    let user = repo.get_user_by_id(id).await?.ok_or("User not found")?;
    Ok(Json(UserDTO::from(user)))
}

async fn update_user<R: UserRepository>(
    Extension(repo): Extension<Arc<R>>,
    Path(id): Path<i64>,
    Json(payload): Json<UserDTO>,
) -> Result<(), String> {
    let user = User {
        id,
        username: payload.username,
        email: payload.email,
    };
    repo.update_user(&user).await
}

async fn delete_user<R: UserRepository>(
    Extension(repo): Extension<Arc<R>>,
    Path(id): Path<i64>,
) -> Result<(), String> {
    repo.delete_user(id).await
}
