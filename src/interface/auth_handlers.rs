use axum::{routing::{get, post}, Router, extract::Json, http::{StatusCode, request::Parts}};
use axum_extra::extract::TypedHeader;
use headers::{Authorization, authorization::Bearer};
use crate::domain::UserClaims;
use crate::infrastructure::{decode_jwt, encode_jwt};

pub struct AuthUser(pub UserClaims);

#[axum::async_trait]
impl<S> axum::extract::FromRequestParts<S> for AuthUser
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, String);
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let TypedHeader(Authorization(bearer)) = TypedHeader::<Authorization<Bearer>>::from_request_parts(parts, _state)
            .await
            .map_err(|_| (StatusCode::UNAUTHORIZED, "Missing auth header".to_string()))?;
        let secret = std::env::var("JWT_SECRET").unwrap_or_else(|_| "your_jwt_secret".to_string());
        let claims = decode_jwt(bearer.token(), &secret).map_err(|_| (StatusCode::UNAUTHORIZED, "Invalid token".to_string()))?;
        Ok(AuthUser(claims))
    }
}

pub fn auth_routes() -> Router {
    Router::new()
        .route("/auth/protected", get(protected_handler))
        .route("/auth/token", post(token_handler))
}

async fn protected_handler(AuthUser(user): AuthUser) -> Result<Json<UserClaims>, StatusCode> {
    Ok(Json(user))
}

async fn token_handler(Json(payload): Json<UserClaims>) -> Result<Json<String>, StatusCode> {
    let secret = std::env::var("JWT_SECRET").unwrap_or_else(|_| "your_jwt_secret".to_string());
    let token = encode_jwt(&payload, &secret).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(token))
}
