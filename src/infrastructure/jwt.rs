use jsonwebtoken::{encode, decode, Header, Validation, EncodingKey, DecodingKey, errors::Error as JwtError};
use crate::domain::UserClaims;

pub fn encode_jwt(claims: &UserClaims, secret: &str) -> Result<String, JwtError> {
    encode(&Header::default(), claims, &EncodingKey::from_secret(secret.as_ref()))
}

pub fn decode_jwt(token: &str, secret: &str) -> Result<UserClaims, JwtError> {
    let data = decode::<UserClaims>(token, &DecodingKey::from_secret(secret.as_ref()), &Validation::default())?;
    Ok(data.claims)
}
