//! Rate limits per client address, for a server open to the public. Counts
//! live in Redis, so every BFF replica shares them; each is a fixed window
//! that starts with the client's first request.
//!
//! If Redis is unavailable requests are let through: these limits deter
//! abuse, and an outage shouldn't also lock everyone out.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use axum::extract::{ConnectInfo, FromRequestParts, Request, State};
use axum::http::Method;
use axum::http::request::Parts;
use axum::middleware::Next;
use axum::response::Response;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};

use crate::config::Config;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

const TIMEOUT: Duration = Duration::from_secs(1);

/// Counts a request; returns the count and the milliseconds left in the
/// window.
const COUNT: &str = r"
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return {n, redis.call('PTTL', KEYS[1])}
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Signing in or up: each costs a slow password hash, and may be a guess.
    SignIn,
    /// Opening a guest account, which starts runs.
    Guest,
    /// Any other request that changes something.
    Write,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Action::SignIn => "sign_in",
            Action::Guest => "guest",
            Action::Write => "write",
        }
    }

    fn window(self) -> Duration {
        match self {
            Action::SignIn | Action::Write => Duration::from_secs(60),
            Action::Guest => Duration::from_secs(60 * 60),
        }
    }
}

/// Requests allowed per client and window; 0 means no limit.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    pub sign_ins_per_minute: u32,
    pub guests_per_hour: u32,
    pub writes_per_minute: u32,
}

impl From<&Config> for Limits {
    fn from(c: &Config) -> Self {
        Limits {
            sign_ins_per_minute: c.sign_ins_per_minute,
            guests_per_hour: c.guests_per_hour,
            writes_per_minute: c.writes_per_minute,
        }
    }
}

#[derive(Clone)]
pub struct RateLimiter {
    redis: ConnectionManager,
    count: redis::Script,
    limits: Limits,
}

impl RateLimiter {
    /// Connects on first use. Must be called inside a Tokio runtime.
    pub fn new(client: redis::Client, limits: Limits) -> redis::RedisResult<Self> {
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(TIMEOUT))
            .set_response_timeout(Some(TIMEOUT))
            .set_number_of_retries(1);
        Ok(RateLimiter {
            redis: ConnectionManager::new_lazy_with_config(client, config)?,
            count: redis::Script::new(COUNT),
            limits,
        })
    }

    /// Counts one request, and refuses it with 429 if it's over the limit.
    pub async fn check(&self, action: Action, client: ClientAddr) -> ApiResult<()> {
        let limit = match action {
            Action::SignIn => self.limits.sign_ins_per_minute,
            Action::Guest => self.limits.guests_per_hour,
            Action::Write => self.limits.writes_per_minute,
        };
        if limit == 0 {
            return Ok(());
        }
        let window = u64::try_from(action.window().as_millis()).unwrap_or(u64::MAX);
        let script = self.count.key(format!("http_limit:{}:{}", action.name(), client.key()));
        let mut call = script;
        call.arg(window);
        let mut conn = self.redis.clone();
        let counted = tokio::time::timeout(TIMEOUT * 2, call.invoke_async::<(u64, i64)>(&mut conn)).await;
        let (n, left_ms) = match counted {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "redis unavailable; request not rate limited");
                return Ok(());
            }
            Err(_) => {
                tracing::warn!("redis timed out; request not rate limited");
                return Ok(());
            }
        };
        if n <= u64::from(limit) {
            return Ok(());
        }
        metrics::counter!("prill_http_rate_limited_total", "action" => action.name()).increment(1);
        Err(ApiError::too_many_requests(Duration::from_millis(u64::try_from(left_ms).unwrap_or(window))))
    }
}

/// Who a request came from, as far as rate limits care. Behind a proxy
/// (`BFF_TRUST_FORWARDED_FOR`) that is the last `X-Forwarded-For` entry, the
/// one the proxy itself added: earlier ones are whatever the client sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientAddr(Option<IpAddr>);

impl ClientAddr {
    fn from_parts(parts: &Parts, trust_forwarded: bool) -> Self {
        let forwarded = trust_forwarded
            .then(|| parts.headers.get_all("x-forwarded-for").iter().next_back())
            .flatten()
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit(',').next())
            .and_then(|v| v.trim().parse().ok());
        let peer = || parts.extensions.get::<ConnectInfo<SocketAddr>>().map(|c| c.0.ip());
        ClientAddr(forwarded.or_else(peer))
    }

    /// One IPv6 customer usually has a whole /64, so that counts as one
    /// client. Requests without an address share one count.
    fn key(self) -> String {
        match self.0.map(|ip| ip.to_canonical()) {
            Some(IpAddr::V4(ip)) => ip.to_string(),
            Some(IpAddr::V6(ip)) => {
                let s = ip.segments();
                format!("{}/64", Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
            }
            None => "unknown".into(),
        }
    }
}

impl FromRequestParts<AppState> for ClientAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        Ok(Self::from_parts(parts, state.settings.trust_forwarded_for))
    }
}

/// Middleware: limits every request that changes something.
pub async fn limit_writes(
    State(state): State<AppState>,
    client: ClientAddr,
    req: Request,
    next: Next,
) -> ApiResult<Response> {
    if !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS) {
        state.rate_limiter.check(Action::Write, client).await?;
    }
    Ok(next.run(req).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(forwarded: &[&str], peer: &str, trust: bool) -> ClientAddr {
        let mut req = axum::http::Request::builder();
        for f in forwarded {
            req = req.header("x-forwarded-for", *f);
        }
        let mut req = req.body(()).unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(peer.parse().unwrap(), 1)));
        ClientAddr::from_parts(&req.into_parts().0, trust)
    }

    #[test]
    fn a_client_cannot_choose_its_own_address() {
        let key = |f: &[&str], trust| addr(f, "10.0.0.2", trust).key();
        // The proxy appends the address it saw; what came before is a claim.
        assert_eq!(key(&["1.1.1.1, 203.0.113.7"], true), "203.0.113.7");
        assert_eq!(key(&["1.1.1.1", "203.0.113.7"], true), "203.0.113.7");
        // Without a proxy, the header is only a claim.
        assert_eq!(key(&["203.0.113.7"], false), "10.0.0.2");
        assert_eq!(key(&["not an address"], true), "10.0.0.2");
        assert_eq!(key(&[], true), "10.0.0.2");
    }

    #[test]
    fn an_ipv6_network_counts_as_one_client() {
        let key = |ip: &str| addr(&[], ip, false).key();
        assert_eq!(key("2001:db8:1:2:aaaa::1"), key("2001:db8:1:2:bbbb::2"));
        assert_ne!(key("2001:db8:1:2::1"), key("2001:db8:1:3::1"));
        assert_eq!(key("::ffff:203.0.113.7"), "203.0.113.7");
    }
}
