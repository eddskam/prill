//! Provider rate limits, shared by every Worker through Redis.
//!
//! Each provider model has two token buckets: one for requests (capacity
//! `rpm`) and one for tokens (capacity `tpm`), both refilling continuously
//! over a minute, the way providers meter their own limits. A Lua script
//! checks and takes from both in one atomic step, on Redis's clock, so N
//! Workers together never take more than one Worker would be allowed.
//!
//! Output tokens aren't known before the call, so a call reserves its input
//! estimate plus `max_tokens`, and gives back what it didn't use afterwards
//! ([`Limiter::settle`]). The limits are the Catalog's, mirrored into Redis;
//! the copy in the task is used only if that key is missing.
//!
//! If the provider answers 429 anyway (another client shares the key, or an
//! estimate was low), [`Limiter::pause`] stops every Worker calling that
//! model until `retry-after` has passed.
//!
//! A Worker configured without Redis doesn't limit (a single dev worker).
//! One configured with Redis waits for it when it's down rather than call a
//! provider without limits: a stall is cheaper than a bill or a ban.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use prill_common::flags::{self, Bucket};
use prill_proto::events::v1 as ev;
use tokio::time::Instant;

use crate::redis_conn::{SharedRedis, TIMEOUT};

const ACQUIRE: &str = r"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local paused = redis.call('PTTL', KEYS[4])
if paused > 0 then return {paused, 0} end

local rpm, tpm = tonumber(ARGV[1]), tonumber(ARGV[2])
local live = redis.call('GET', KEYS[1])
if live then
  local a, b = string.match(live, '^(%d+) (%d+)$')
  if a then rpm, tpm = tonumber(a), tonumber(b) end
end
local want, period = tonumber(ARGV[3]), tonumber(ARGV[4])

local function level(key, cap)
  local v = redis.call('HMGET', key, 'tokens', 'at_ms')
  local tokens, at = tonumber(v[1]), tonumber(v[2])
  if not tokens then return cap end
  local filled = tokens + (now - at) * cap / period
  if filled > cap then filled = cap end
  return filled
end

local wait, req, tok = 0, 0, 0
if rpm > 0 then
  req = level(KEYS[2], rpm)
  if req < 1 then wait = math.max(wait, math.ceil((1 - req) * period / rpm)) end
end
if tpm > 0 then
  if want > tpm then want = tpm end
  tok = level(KEYS[3], tpm)
  if tok < want then wait = math.max(wait, math.ceil((want - tok) * period / tpm)) end
else
  want = 0
end
if wait > 0 then return {wait, 0} end

-- An idle bucket is full again after one period, so it can expire then.
if rpm > 0 then
  redis.call('HSET', KEYS[2], 'tokens', req - 1, 'at_ms', now)
  redis.call('PEXPIRE', KEYS[2], period * 2)
end
if tpm > 0 then
  redis.call('HSET', KEYS[3], 'tokens', tok - want, 'at_ms', now)
  redis.call('PEXPIRE', KEYS[3], period * 2)
end
return {0, want}
";

/// Gives back unused tokens. The next acquire caps the bucket at its
/// capacity, and a bucket that already expired is full anyway.
const REFUND: &str = r"
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('HINCRBYFLOAT', KEYS[1], 'tokens', ARGV[1])
end
return 0
";

/// How long a task may keep its lease. The Worker renews the lease while a
/// task runs, but only within `max_hold` of the last sign of progress, so a
/// call stuck past every timeout lets the lease lapse. Waiting for rate-limit
/// tokens is progress: a queue for the provider is not a stuck call.
#[derive(Debug, Clone)]
pub struct Hold(Arc<Mutex<Instant>>);

impl Hold {
    pub fn new() -> Self {
        Hold(Arc::new(Mutex::new(Instant::now())))
    }

    pub fn renew(&self) {
        *self.0.lock().expect("hold lock") = Instant::now();
    }

    pub fn since(&self) -> Instant {
        *self.0.lock().expect("hold lock")
    }
}

impl Default for Hold {
    fn default() -> Self {
        Self::new()
    }
}

/// Tokens reserved by one call, settled once its usage is known.
#[derive(Debug)]
#[must_use]
pub struct Permit {
    provider_model_id: String,
    reserved: u64,
}

pub struct Limiter {
    redis: SharedRedis,
    acquire: redis::Script,
    refund: redis::Script,
    /// The limits' period: a minute, shorter only in tests.
    period: Duration,
}

impl Limiter {
    pub fn new(redis_url: Option<&str>, period: Duration) -> anyhow::Result<Self> {
        Ok(Limiter {
            redis: SharedRedis::new(
                redis_url,
                Duration::from_secs(1),
                "rate limits are in Redis; waiting for it before calling providers",
            )?,
            acquire: redis::Script::new(ACQUIRE),
            refund: redis::Script::new(REFUND),
            period,
        })
    }

    /// A limiter that never waits: no Redis configured.
    pub fn disabled() -> Self {
        Self::new(None, Duration::from_secs(60)).expect("no url to parse")
    }

    /// Waits until the model's buckets have room for one request and
    /// `tokens` tokens, and takes them. Renews `hold` while waiting.
    pub async fn acquire(&self, model: &ev::TargetModel, tokens: u64, hold: &Hold) -> Permit {
        let id = &model.provider_model_id;
        let mut none = Permit { provider_model_id: id.clone(), reserved: 0 };
        if !self.redis.configured() || id.is_empty() {
            return none;
        }
        let period_ms = u64::try_from(self.period.as_millis()).unwrap_or(u64::MAX);
        loop {
            hold.renew();
            let wait = match self.redis.connection().await {
                Some(mut conn) => {
                    let mut call = self.acquire.prepare_invoke();
                    call.key(flags::model_limits(id))
                        .key(flags::rate_bucket(id, Bucket::Requests))
                        .key(flags::rate_bucket(id, Bucket::Tokens))
                        .key(flags::rate_paused(id))
                        .arg(model.rpm_limit)
                        .arg(model.tpm_limit)
                        .arg(tokens)
                        .arg(period_ms);
                    match tokio::time::timeout(TIMEOUT, call.invoke_async::<(i64, i64)>(&mut conn)).await {
                        Ok(Ok((0, reserved))) => {
                            none.reserved = u64::try_from(reserved).unwrap_or(0);
                            return none;
                        }
                        Ok(Ok((wait_ms, _))) => Duration::from_millis(u64::try_from(wait_ms).unwrap_or(1)),
                        Ok(Err(e)) => {
                            self.redis.failed(&format!("redis error: {e}"));
                            Duration::from_secs(1)
                        }
                        Err(_) => {
                            self.redis.failed("redis timed out");
                            Duration::from_secs(1)
                        }
                    }
                }
                None => Duration::from_secs(1),
            };
            // A little jitter, so waiting Workers don't all retry at once.
            let wait = wait.min(Duration::from_secs(5)) + Duration::from_millis(fastrand::u64(0..=20));
            tracing::trace!(provider_model_id = %id, ?wait, "waiting for rate-limit tokens");
            tokio::time::sleep(wait).await;
        }
    }

    /// Gives back the tokens a call reserved but didn't use.
    pub async fn settle(&self, permit: Permit, used_tokens: u64) {
        let unused = permit.reserved.saturating_sub(used_tokens);
        if unused == 0 {
            return;
        }
        let Some(mut conn) = self.redis.connection().await else { return };
        let mut call = self.refund.prepare_invoke();
        call.key(flags::rate_bucket(&permit.provider_model_id, Bucket::Tokens)).arg(unused);
        if let Ok(Err(e)) = tokio::time::timeout(TIMEOUT, call.invoke_async::<i64>(&mut conn)).await {
            tracing::debug!(error = %e, "couldn't refund rate-limit tokens");
        }
    }

    /// Stops every Worker calling this model for `wait` (a 429's
    /// `retry-after`). A longer pause already in place is kept.
    pub async fn pause(&self, provider_model_id: &str, wait: Duration) {
        let Some(mut conn) = self.redis.connection().await else { return };
        let key = flags::rate_paused(provider_model_id);
        let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX).max(1);
        let mut pipe = redis::pipe();
        pipe.cmd("SET").arg(&key).arg(1).arg("PX").arg(ms).arg("NX").ignore();
        pipe.cmd("PEXPIRE").arg(&key).arg(ms).arg("GT").ignore();
        if let Ok(Err(e)) = tokio::time::timeout(TIMEOUT, pipe.query_async::<()>(&mut conn)).await {
            tracing::debug!(error = %e, "couldn't pause the model");
        }
        tracing::info!(%provider_model_id, ?wait, "provider rate-limited us; pausing the model for every worker");
    }
}

/// Roughly 4 characters per token for English text: a reservation, settled
/// against the provider's real count afterwards.
pub fn estimate_tokens(text: &str) -> u64 {
    (text.chars().count() as u64).div_ceil(4).max(1)
}
