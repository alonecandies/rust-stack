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
        let result = sqlx::query!(
            "INSERT INTO users (username, email) VALUES (?, ?)",
            user.username,
            user.email
        )
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(User {
            id: result.last_insert_id() as i64,
            username: user.username.clone(),
            email: user.email.clone(),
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

    async fn update_user(&self, user: &User) -> Result<bool, String> {
        let result = sqlx::query!(
            "UPDATE users SET username = ?, email = ? WHERE id = ?",
            user.username,
            user.email,
            user.id
        )
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        // sqlx has MySQL count the rows that it finds, so an update that changes nothing counts as well.
        Ok(result.rows_affected() > 0)
    }

    async fn delete_user(&self, id: i64) -> Result<bool, String> {
        let result = sqlx::query!("DELETE FROM users WHERE id = ?", id)
            .execute(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        Ok(result.rows_affected() > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Uses `TEST_DATABASE_URL` only, never `DATABASE_URL` or `.env`, so that it cannot touch a real database by accident.
    #[tokio::test]
    #[ignore = "needs a MySQL 8 database in TEST_DATABASE_URL"]
    async fn user_crud_on_mysql() {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
        let pool = create_mysql_pool(&url).await.unwrap();
        let schema = include_str!("../../migrations/create_users.sql");
        sqlx::query(schema).execute(&pool).await.unwrap();
        let repo = MySqlUserRepository::new(pool);

        let alice = User {
            id: 0,
            username: "alice".to_string(),
            email: "alice@example.com".to_string(),
        };
        let created = repo.create_user(&alice).await.unwrap();
        assert!(created.id > 0);
        let id = created.id;
        assert_eq!(created, User { id, ..alice });
        assert_eq!(repo.get_user_by_id(id).await, Ok(Some(created.clone())));

        let bob = User {
            username: "bob".to_string(),
            ..created
        };
        assert_eq!(repo.update_user(&bob).await, Ok(true));
        assert_eq!(repo.update_user(&bob).await, Ok(true), "found, although nothing changes");
        assert_eq!(repo.get_user_by_id(id).await, Ok(Some(bob.clone())));

        assert_eq!(repo.delete_user(id).await, Ok(true));
        assert_eq!(repo.get_user_by_id(id).await, Ok(None));
        assert_eq!(repo.update_user(&bob).await, Ok(false));
        assert_eq!(repo.delete_user(id).await, Ok(false));
    }
}
