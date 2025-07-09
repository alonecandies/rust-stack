use serde::{Serialize, Deserialize};
use crate::domain::User;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UserDTO {
    pub id: i64,
    pub username: String,
    pub email: String,
}

impl From<User> for UserDTO {
    fn from(user: User) -> Self {
        UserDTO {
            id: user.id,
            username: user.username,
            email: user.email,
        }
    }
}
