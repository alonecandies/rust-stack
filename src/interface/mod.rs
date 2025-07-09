// Interface layer: HTTP handlers, socket handlers, etc.

pub mod user_handlers;
pub mod cache_handlers;
pub mod kafka_handlers;
pub mod auth_handlers;

pub use user_handlers::user_routes;
pub use cache_handlers::cache_routes;
pub use kafka_handlers::kafka_routes;
pub use auth_handlers::auth_routes;
