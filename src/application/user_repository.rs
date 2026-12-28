use crate::domain::User;
use async_trait::async_trait;

#[async_trait]
pub trait UserRepository: Send + Sync {
    async fn create_user(&self, user: &User) -> Result<User, String>;
    async fn get_user_by_id(&self, id: i64) -> Result<Option<User>, String>;
    /// `false` if there is no such user.
    async fn update_user(&self, user: &User) -> Result<bool, String>;
    /// `false` if there is no such user.
    async fn delete_user(&self, id: i64) -> Result<bool, String>;
}
