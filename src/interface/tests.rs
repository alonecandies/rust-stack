//! The main routes and the rules for tokens, with everything in memory instead of MySQL, Redis and Kafka.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::{Extension, Router};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::{auth_routes, cache_routes, kafka_routes, user_routes};
use crate::application::{CacheRepository, MessageQueue, UserRepository};
use crate::domain::{User, UserClaims};
use crate::infrastructure::{encode_jwt, JwtSecret};

/// The kind of text a driver puts into its errors. No client may ever see it.
const DRIVER_ERROR: &str = "Access denied for user 'app'@'10.0.0.7'";

#[derive(Default)]
struct Memory {
    broken: bool,
    users: Mutex<Vec<User>>,
    cache: Mutex<HashMap<String, String>>,
    messages: Mutex<Vec<(String, String)>>,
}

impl Memory {
    fn broken() -> Arc<Self> {
        Arc::new(Memory {
            broken: true,
            ..Default::default()
        })
    }

    fn check(&self) -> Result<(), String> {
        if self.broken {
            Err(DRIVER_ERROR.to_string())
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl UserRepository for Memory {
    async fn create_user(&self, user: &User) -> Result<User, String> {
        self.check()?;
        let mut users = self.users.lock().unwrap();
        let created = User {
            id: users.len() as i64 + 1,
            ..user.clone()
        };
        users.push(created.clone());
        Ok(created)
    }

    async fn get_user_by_id(&self, id: i64) -> Result<Option<User>, String> {
        self.check()?;
        let users = self.users.lock().unwrap();
        Ok(users.iter().find(|u| u.id == id).cloned())
    }

    async fn update_user(&self, user: &User) -> Result<bool, String> {
        self.check()?;
        let mut users = self.users.lock().unwrap();
        let found = users.iter_mut().find(|u| u.id == user.id);
        Ok(found.map(|found| *found = user.clone()).is_some())
    }

    async fn delete_user(&self, id: i64) -> Result<bool, String> {
        self.check()?;
        let mut users = self.users.lock().unwrap();
        let before = users.len();
        users.retain(|u| u.id != id);
        Ok(users.len() < before)
    }
}

#[async_trait]
impl CacheRepository for Memory {
    async fn set(&self, key: &str, value: &str) -> Result<(), String> {
        self.check()?;
        let mut cache = self.cache.lock().unwrap();
        cache.insert(key.to_string(), value.to_string());
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<String>, String> {
        self.check()?;
        Ok(self.cache.lock().unwrap().get(key).cloned())
    }
}

#[async_trait]
impl MessageQueue for Memory {
    async fn produce(&self, topic: &str, payload: &str) -> Result<(), String> {
        self.check()?;
        let mut messages = self.messages.lock().unwrap();
        messages.push((topic.to_string(), payload.to_string()));
        Ok(())
    }

    async fn consume(&self, topic: &str) -> Result<Vec<String>, String> {
        self.check()?;
        let messages = self.messages.lock().unwrap();
        let of_topic = messages.iter().filter(|(t, _)| t == topic);
        Ok(of_topic.map(|(_, payload)| payload.clone()).collect())
    }
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, String) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(json) => request
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json.to_string())),
        None => request.body(Body::empty()),
    };
    let response = app.clone().oneshot(request.unwrap()).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

const SECRET: &str = "a-secret-of-32-bytes-for-tests-1";

fn auth_app(dev_token_endpoint: bool) -> Router {
    auth_routes(dev_token_endpoint).layer(Extension(JwtSecret(SECRET.to_string())))
}

fn token(secret: &str, expires_in: i64) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let claims = UserClaims {
        sub: "alice".to_string(),
        exp: (now.as_secs() as i64 + expires_in) as usize,
    };
    encode_jwt(&claims, secret).unwrap()
}

#[tokio::test]
async fn nobody_gets_a_token_by_default() {
    let claims = json!({"sub": "admin", "exp": 4102444800u64});
    let (status, body) = send(
        &auth_app(false),
        Method::POST,
        "/auth/token",
        None,
        Some(claims),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn development_endpoint_signs_a_token_that_works() {
    let app = auth_app(true);
    let claims = json!({"sub": "dev", "exp": 4102444800u64});
    let (status, body) = send(
        &app,
        Method::POST,
        "/auth/token",
        None,
        Some(claims.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let token: String = serde_json::from_str(&body).unwrap();
    let (status, body) = send(&app, Method::GET, "/auth/protected", Some(&token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), claims);
}

#[tokio::test]
async fn protected_route_accepts_only_our_own_valid_tokens() {
    let app = auth_app(false);
    let refused = [
        ("no token", None),
        ("not a token", Some("a.b.c".to_string())),
        ("expired", Some(token(SECRET, -3600))),
        // The secret that this template used to ship with: everybody knows it.
        ("old default secret", Some(token("your_jwt_secret", 3600))),
    ];
    for (name, token) in refused {
        let (status, body) =
            send(&app, Method::GET, "/auth/protected", token.as_deref(), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{name}: {body}");
    }

    let valid = token(SECRET, 3600);
    let (status, body) = send(&app, Method::GET, "/auth/protected", Some(&valid), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.contains(r#""sub":"alice""#), "{body}");
}

#[tokio::test]
async fn protected_route_lets_nobody_in_when_the_secret_is_missing() {
    let app = auth_routes(false); // without the layer that `main` adds
    for secret in ["", "your_jwt_secret", SECRET] {
        let token = token(secret, 3600);
        let (status, _) = send(&app, Method::GET, "/auth/protected", Some(&token), None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{secret:?}");
    }
}

#[tokio::test]
async fn user_crud() {
    let app = user_routes(Arc::new(Memory::default()));
    let alice = json!({"id": 0, "username": "alice", "email": "alice@example.com"});
    let (status, body) = send(&app, Method::POST, "/users", None, Some(alice)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let created = json!({"id": 1, "username": "alice", "email": "alice@example.com"});
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), created);

    let bob = json!({"id": 1, "username": "bob", "email": "bob@example.com"});
    let (status, body) = send(&app, Method::PUT, "/users/1", None, Some(bob.clone())).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(&app, Method::GET, "/users/1", None, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), bob);

    let (status, body) = send(&app, Method::DELETE, "/users/1", None, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for (method, body) in [
        (Method::GET, None),
        (Method::PUT, Some(bob)),
        (Method::DELETE, None),
    ] {
        let (status, body) = send(&app, method.clone(), "/users/1", None, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}: {body}");
    }
}

#[tokio::test]
async fn requests_need_no_user_id() {
    let app = user_routes(Arc::new(Memory::default()));
    let alice = json!({"username": "alice", "email": "alice@example.com"});
    for (method, uri) in [(Method::POST, "/users"), (Method::PUT, "/users/1")] {
        let (status, body) = send(&app, method.clone(), uri, None, Some(alice.clone())).await;
        assert_eq!(status, StatusCode::OK, "{method}: {body}");
    }
}

#[tokio::test]
async fn cache_returns_what_was_stored() {
    let app = cache_routes(Arc::new(Memory::default()));
    let (status, body) = send(&app, Method::GET, "/cache/color", None, None).await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "null"));
    let (status, _) = send(&app, Method::POST, "/cache/color", None, Some(json!("red"))).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, body) = send(&app, Method::GET, "/cache/color", None, None).await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, r#""red""#));
}

#[tokio::test]
async fn kafka_returns_the_messages_of_the_topic() {
    let app = kafka_routes(Arc::new(Memory::default()));
    for (topic, message) in [("a", "one"), ("b", "other"), ("a", "two")] {
        let uri = format!("/kafka/produce/{topic}");
        let (status, _) = send(&app, Method::POST, &uri, None, Some(json!(message))).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let (status, body) = send(&app, Method::GET, "/kafka/consume/a", None, None).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, r#"["one","two"]"#)
    );
}

#[tokio::test]
async fn failures_are_a_plain_500_without_internals() {
    let app = user_routes(Memory::broken())
        .merge(cache_routes(Memory::broken()))
        .merge(kafka_routes(Memory::broken()));
    let user = json!({"id": 1, "username": "alice", "email": "alice@example.com"});
    let requests = [
        (Method::POST, "/users", Some(user.clone())),
        (Method::GET, "/users/1", None),
        (Method::PUT, "/users/1", Some(user)),
        (Method::DELETE, "/users/1", None),
        (Method::POST, "/cache/color", Some(json!("red"))),
        (Method::GET, "/cache/color", None),
        (Method::POST, "/kafka/produce/a", Some(json!("one"))),
        (Method::GET, "/kafka/consume/a", None),
    ];
    for (method, uri, body) in requests {
        let (status, body) = send(&app, method.clone(), uri, None, body).await;
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method} {uri}: {body}"
        );
        assert!(!body.contains("10.0.0.7"), "{method} {uri}: {body}");
    }
}
