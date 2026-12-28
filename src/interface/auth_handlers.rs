use axum::{routing::{get, post}, Router, extract::{Extension, Json}, http::{StatusCode, request::Parts}};
use axum_extra::extract::TypedHeader;
use headers::{Authorization, authorization::Bearer};
use crate::domain::UserClaims;
use crate::infrastructure::{decode_jwt, encode_jwt, JwtSecret};
use super::internal_error;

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
        // Without a secret nothing can be checked, so nobody gets in.
        let Some(JwtSecret(secret)) = parts.extensions.get::<JwtSecret>() else {
            let status = internal_error("this route has no JwtSecret".to_string());
            return Err((status, String::new()));
        };
        let claims = decode_jwt(bearer.token(), secret).map_err(|_| (StatusCode::UNAUTHORIZED, "Invalid token".to_string()))?;
        Ok(AuthUser(claims))
    }
}

/// `dev_token_endpoint` adds `/auth/token`, which signs any claims for any caller: for development only.
pub fn auth_routes(dev_token_endpoint: bool) -> Router {
    let routes = Router::new().route("/auth/protected", get(protected_handler));
    if dev_token_endpoint {
        routes.route("/auth/token", post(token_handler))
    } else {
        routes
    }
}

async fn protected_handler(AuthUser(user): AuthUser) -> Result<Json<UserClaims>, StatusCode> {
    Ok(Json(user))
}

async fn token_handler(
    Extension(JwtSecret(secret)): Extension<JwtSecret>,
    Json(payload): Json<UserClaims>,
) -> Result<Json<String>, StatusCode> {
    let token = encode_jwt(&payload, &secret).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(token))
}
