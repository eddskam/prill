//! Session tokens and the extractors that enforce them.
//!
//! Browsers get the token in an httpOnly, SameSite=Strict cookie (scripts
//! can't read it, and other sites can't make the browser send it). API
//! clients and tests send the same token as `Authorization: Bearer`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use chrono::{DateTime, Utc};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use prill_proto::catalog::v1 as pb;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ApiError;
use crate::state::AppState;

pub const SESSION_COOKIE: &str = "prill_session";
const ISSUER: &str = "prill-bff";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Member,
    Admin,
}

impl Role {
    pub fn from_proto(v: i32) -> Option<Self> {
        match pb::Role::try_from(v).ok()? {
            pb::Role::Member => Some(Self::Member),
            pb::Role::Admin => Some(Self::Admin),
            pb::Role::Unspecified => None,
        }
    }

    pub fn to_proto(self) -> pb::Role {
        match self {
            Self::Member => pb::Role::Member,
            Self::Admin => pb::Role::Admin,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: Uuid,
    pub role: Role,
    pub iss: String,
    pub iat: u64,
    pub exp: u64,
    /// A guest's account ends when the token does, at `exp`.
    #[serde(default)]
    pub guest: bool,
}

#[derive(Clone)]
pub struct JwtKeys {
    encoding: EncodingKey,
    decoding: DecodingKey,
    ttl: Duration,
}

impl JwtKeys {
    pub fn new(secret: &str, ttl: Duration) -> anyhow::Result<Self> {
        anyhow::ensure!(secret.len() >= 32, "JWT_SECRET must be at least 32 bytes");
        Ok(Self {
            encoding: EncodingKey::from_secret(secret.as_bytes())?,
            decoding: DecodingKey::from_secret(secret.as_bytes())?,
            ttl,
        })
    }

    /// Signs a token and returns it with its lifetime. A guest has no way to
    /// sign in again, so their one token lasts until `guest_until`.
    pub fn issue(
        &self,
        user_id: Uuid,
        role: Role,
        guest_until: Option<DateTime<Utc>>,
    ) -> Result<(String, Duration), ApiError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock after 1970").as_secs();
        let exp = match guest_until {
            Some(t) => u64::try_from(t.timestamp()).unwrap_or(0),
            None => now + self.ttl.as_secs(),
        };
        let claims =
            Claims { sub: user_id, role, iss: ISSUER.into(), iat: now, exp, guest: guest_until.is_some() };
        let token =
            jsonwebtoken::encode(&Header::new(Algorithm::HS256), &claims, &self.encoding).map_err(|e| {
                tracing::error!(error = %e, "failed to sign token");
                ApiError::internal()
            })?;
        Ok((token, Duration::from_secs(exp.saturating_sub(now))))
    }

    pub fn verify(&self, token: &str) -> Result<Claims, ApiError> {
        let mut v = Validation::new(Algorithm::HS256);
        v.set_issuer(&[ISSUER]);
        v.leeway = 5;
        jsonwebtoken::decode::<Claims>(token, &self.decoding, &v)
            .map(|d| d.claims)
            .map_err(|_| ApiError::unauthenticated("session is invalid or expired"))
    }

    pub fn session_cookie(token: String, lifetime: Duration, secure: bool) -> Cookie<'static> {
        Cookie::build((SESSION_COOKIE, token))
            .http_only(true)
            .same_site(SameSite::Strict)
            .secure(secure)
            .path("/")
            .max_age(time::Duration::seconds(i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX)))
            .build()
    }

    pub fn clear_cookie(secure: bool) -> Cookie<'static> {
        Cookie::build((SESSION_COOKIE, ""))
            .http_only(true)
            .same_site(SameSite::Strict)
            .secure(secure)
            .path("/")
            .max_age(time::Duration::ZERO)
            .build()
    }
}

/// An authenticated user. Add it as a handler argument to require login.
#[derive(Debug, Clone, Copy)]
pub struct AuthUser {
    pub id: Uuid,
    pub role: Role,
    /// Guests only: when their account ends (Unix seconds).
    pub guest_until: Option<u64>,
}

impl AuthUser {
    /// The identity forwarded to internal services.
    pub fn caller(&self) -> Option<pb::Caller> {
        let expires_at_ms = self.guest_until.map_or(0, |s| i64::try_from(s * 1000).unwrap_or(i64::MAX));
        Some(pb::Caller { user_id: self.id.to_string(), role: self.role.to_proto() as i32, expires_at_ms })
    }
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let bearer = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::to_owned);
        let token = match bearer {
            Some(t) => t,
            None => CookieJar::from_headers(&parts.headers)
                .get(SESSION_COOKIE)
                .map(|c| c.value().to_owned())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| ApiError::unauthenticated("sign in required"))?,
        };
        let claims = state.jwt.verify(&token)?;
        let guest_until = claims.guest.then_some(claims.exp);
        Ok(Self { id: claims.sub, role: claims.role, guest_until })
    }
}

/// An authenticated admin; everyone else gets 403.
#[derive(Debug, Clone, Copy)]
pub struct AdminUser(pub AuthUser);

impl FromRequestParts<AppState> for AdminUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let user = AuthUser::from_request_parts(parts, state).await?;
        if user.role == Role::Admin {
            Ok(Self(user))
        } else {
            Err(ApiError::forbidden("admin role required"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn issues_and_verifies_tokens() {
        let keys = JwtKeys::new(SECRET, Duration::from_secs(60)).unwrap();
        let id = Uuid::now_v7();
        let claims = keys.verify(&keys.issue(id, Role::Admin, None).unwrap().0).unwrap();
        assert_eq!((claims.sub, claims.role, claims.guest), (id, Role::Admin, false));
    }

    #[test]
    fn rejects_tokens_signed_with_another_secret_or_tampered() {
        let keys = JwtKeys::new(SECRET, Duration::from_secs(60)).unwrap();
        let other = JwtKeys::new("another-secret-that-is-32-bytes!!", Duration::from_secs(60)).unwrap();
        let token = other.issue(Uuid::now_v7(), Role::Admin, None).unwrap().0;
        assert!(keys.verify(&token).is_err());

        let mut good = keys.issue(Uuid::now_v7(), Role::Member, None).unwrap().0;
        good.push('x');
        assert!(keys.verify(&good).is_err());
    }

    #[test]
    fn rejects_expired_tokens() {
        let keys = JwtKeys::new(SECRET, Duration::from_secs(60)).unwrap();
        let claims = Claims {
            sub: Uuid::now_v7(),
            role: Role::Member,
            iss: ISSUER.into(),
            iat: 1,
            exp: 2,
            guest: false,
        };
        let token = jsonwebtoken::encode(&Header::new(Algorithm::HS256), &claims, &keys.encoding).unwrap();
        assert!(keys.verify(&token).is_err());
    }

    #[test]
    fn a_guests_token_lasts_as_long_as_the_guest() {
        let keys = JwtKeys::new(SECRET, Duration::from_secs(60)).unwrap();
        let until = Utc::now() + Duration::from_secs(24 * 60 * 60);
        let (token, lifetime) = keys.issue(Uuid::now_v7(), Role::Member, Some(until)).unwrap();
        assert!(lifetime > Duration::from_secs(23 * 60 * 60), "{lifetime:?}");
        let claims = keys.verify(&token).unwrap();
        assert!(claims.guest);
        assert_eq!(claims.exp, until.timestamp() as u64);
    }

    #[test]
    fn short_secrets_are_refused() {
        assert!(JwtKeys::new("short", Duration::from_secs(60)).is_err());
    }

    #[test]
    fn session_cookie_is_locked_down() {
        let c = JwtKeys::session_cookie("t".into(), Duration::from_secs(3600), true).to_string();
        for attr in ["HttpOnly", "SameSite=Strict", "Secure", "Path=/", "Max-Age=3600"] {
            assert!(c.contains(attr), "{c} lacks {attr}");
        }
    }
}
