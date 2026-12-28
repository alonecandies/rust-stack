use jsonwebtoken::{encode, decode, Header, Validation, EncodingKey, DecodingKey, errors::Error as JwtError};
use crate::domain::UserClaims;

/// The key that signs and checks tokens. `main` hands it to every route, so that `AuthUser` works on all of them.
#[derive(Clone)]
pub struct JwtSecret(pub String);

pub fn encode_jwt(claims: &UserClaims, secret: &str) -> Result<String, JwtError> {
    encode(&Header::default(), claims, &EncodingKey::from_secret(secret.as_ref()))
}

pub fn decode_jwt(token: &str, secret: &str) -> Result<UserClaims, JwtError> {
    let data = decode::<UserClaims>(token, &DecodingKey::from_secret(secret.as_ref()), &Validation::default())?;
    Ok(data.claims)
}
