use sqlx::mysql::MySqlPool;
use crate::application::UserRepository;
use crate::domain::User;
use async_trait::async_trait;

pub struct MySqlUserRepository {
    pub pool: MySqlPool,
}

impl MySqlUserRepository {
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }
}

pub async fn create_mysql_pool(database_url: &str) -> Result<MySqlPool, sqlx::Error> {
    MySqlPool::connect(database_url).await
}

#[async_trait]
impl UserRepository for MySqlUserRepository {
    async fn create_user(&self, user: &User) -> Result<User, String> {
        let rec = sqlx::query!(
            "INSERT INTO users (username, email) VALUES (?, ?) RETURNING id, username, email",
            user.username,
            user.email
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(User {
            id: rec.id,
            username: rec.username,
            email: rec.email,
        })
    }

    async fn get_user_by_id(&self, id: i64) -> Result<Option<User>, String> {
        let rec = sqlx::query!(
            "SELECT id, username, email FROM users WHERE id = ?",
            id
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(rec.map(|r| User { id: r.id, username: r.username, email: r.email }))
    }

    async fn update_user(&self, user: &User) -> Result<(), String> {
        sqlx::query!(
            "UPDATE users SET username = ?, email = ? WHERE id = ?",
            user.username,
            user.email,
            user.id
        )
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn delete_user(&self, id: i64) -> Result<(), String> {
        sqlx::query!("DELETE FROM users WHERE id = ?", id)
            .execute(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}
