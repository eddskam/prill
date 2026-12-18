//! Password hashing with Argon2id. Hashing is deliberately slow (tens of
//! milliseconds), so it runs on the blocking thread pool, never on the async
//! runtime's worker threads.

use std::sync::OnceLock;

use argon2::Argon2;
use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher, PasswordVerifier};

use crate::error::{CatalogError, Result};

pub const MIN_CHARS: usize = 8;
pub const MAX_CHARS: usize = 128;

pub fn validate(password: &str) -> Result<()> {
    let n = password.chars().count();
    if n < MIN_CHARS {
        return Err(CatalogError::invalid(format!("password must be at least {MIN_CHARS} characters")));
    }
    if n > MAX_CHARS {
        return Err(CatalogError::invalid(format!("password must be at most {MAX_CHARS} characters")));
    }
    Ok(())
}

/// Hashes a password into a PHC string (`$argon2id$v=19$...`), salt included.
pub async fn hash(password: String) -> Result<String> {
    tokio::task::spawn_blocking(move || hash_blocking(&password))
        .await
        .map_err(|e| CatalogError::Internal(format!("hash task failed: {e}")))?
}

fn hash_blocking(password: &str) -> Result<String> {
    Argon2::default()
        .hash_password(password.as_bytes())
        .map(|h| h.to_string())
        .map_err(|e| CatalogError::Internal(format!("password hashing failed: {e}")))
}

/// Checks a password against a stored hash. When the user does not exist,
/// pass `None`: the check still runs against a dummy hash so that "unknown
/// email" and "wrong password" take the same time and can't be told apart.
pub async fn verify(password: String, stored: Option<String>) -> Result<bool> {
    tokio::task::spawn_blocking(move || {
        let user_exists = stored.is_some();
        let phc = stored.unwrap_or_else(|| dummy_hash().to_owned());
        let parsed = PasswordHash::new(&phc)
            .map_err(|e| CatalogError::Internal(format!("stored hash unreadable: {e}")))?;
        let ok = Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok();
        Ok(ok && user_exists)
    })
    .await
    .map_err(|e| CatalogError::Internal(format!("verify task failed: {e}")))?
}

fn dummy_hash() -> &'static str {
    static DUMMY: OnceLock<String> = OnceLock::new();
    DUMMY.get_or_init(|| hash_blocking("dummy-password-for-timing").expect("hashing works"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn hashes_verify_and_reject_wrong_passwords() {
        let h = hash("correct horse".into()).await.unwrap();
        assert!(h.starts_with("$argon2id$"));
        assert!(verify("correct horse".into(), Some(h.clone())).await.unwrap());
        assert!(!verify("wrong horse".into(), Some(h)).await.unwrap());
    }

    #[tokio::test]
    async fn unknown_user_never_verifies() {
        assert!(!verify("dummy-password-for-timing".into(), None).await.unwrap());
    }

    #[test]
    fn length_bounds() {
        assert!(validate("short").is_err());
        assert!(validate("long enough").is_ok());
        assert!(validate(&"x".repeat(129)).is_err());
    }
}
