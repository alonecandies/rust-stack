use crate::domain::User;
use async_trait::async_trait;

#[async_trait]
pub trait UserRepository: Send + Sync {
    async fn create_user(&self, user: &User) -> Result<User, String>;
    async fn get_user_by_id(&self, id: i64) -> Result<Option<User>, String>;
    async fn update_user(&self, user: &User) -> Result<(), String>;
    async fn delete_user(&self, id: i64) -> Result<(), String>;
}
