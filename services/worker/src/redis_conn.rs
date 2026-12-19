//! A lazily connected Redis handle that steps aside for a while after a
//! failure, so an outage costs one timeout now and then, not one per task.

use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use redis::aio::ConnectionManager;
use tokio::sync::Mutex;

pub const TIMEOUT: Duration = Duration::from_secs(1);

pub struct SharedRedis {
    client: Option<redis::Client>,
    conn: Mutex<Option<ConnectionManager>>,
    failed_at: StdMutex<Option<Instant>>,
    /// How long to leave Redis alone after it failed.
    backoff: Duration,
    /// Logged (once per outage) when Redis fails: what the caller does then.
    on_failure: &'static str,
}

impl SharedRedis {
    /// `None` url: Redis isn't configured, and `connection` is always `None`.
    pub fn new(url: Option<&str>, backoff: Duration, on_failure: &'static str) -> anyhow::Result<Self> {
        Ok(SharedRedis {
            client: url.map(redis::Client::open).transpose()?,
            conn: Mutex::new(None),
            failed_at: StdMutex::new(None),
            backoff,
            on_failure,
        })
    }

    pub fn configured(&self) -> bool {
        self.client.is_some()
    }

    /// A connection, or `None` if Redis isn't configured or failed recently.
    pub async fn connection(&self) -> Option<ConnectionManager> {
        let client = self.client.as_ref()?;
        if self.failed_at.lock().expect("redis lock").is_some_and(|t| t.elapsed() < self.backoff) {
            return None;
        }
        let mut conn = self.conn.lock().await;
        if conn.is_none() {
            match tokio::time::timeout(TIMEOUT * 2, client.get_connection_manager()).await {
                Ok(Ok(c)) => *conn = Some(c),
                Ok(Err(e)) => {
                    self.failed(&format!("redis unavailable: {e}"));
                    return None;
                }
                Err(_) => {
                    self.failed("redis connection timed out");
                    return None;
                }
            }
        }
        conn.clone()
    }

    /// Records a failed call: Redis is left alone for `backoff`.
    pub fn failed(&self, why: &str) {
        let mut at = self.failed_at.lock().expect("redis lock");
        if at.is_none_or(|t| t.elapsed() >= self.backoff) {
            tracing::warn!(why, "{}", self.on_failure);
        }
        *at = Some(Instant::now());
    }
}
