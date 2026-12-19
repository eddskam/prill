//! The run-cancelled flag in Redis, which tells Workers to skip a cancelled
//! run's queued tasks instead of calling the model.
//!
//! Best effort: if Redis is down the tasks still run and their results are
//! ignored (the in-band marker on `eval.results` decides what counts), so a
//! failure here costs tokens, never correctness.

use std::time::Duration;

use redis::aio::ConnectionManager;
use tokio::sync::Mutex;
use uuid::Uuid;

pub struct CancelFlags {
    client: Option<redis::Client>,
    conn: Mutex<Option<ConnectionManager>>,
}

impl CancelFlags {
    pub fn new(redis_url: Option<&str>) -> anyhow::Result<Self> {
        let client = redis_url.map(redis::Client::open).transpose()?;
        Ok(CancelFlags { client, conn: Mutex::new(None) })
    }

    /// No Redis configured: flags are never set.
    pub fn disabled() -> Self {
        CancelFlags { client: None, conn: Mutex::new(None) }
    }

    pub async fn set_cancelled(&self, run_id: Uuid) {
        let Some(client) = &self.client else { return };
        let mut conn = self.conn.lock().await;
        if conn.is_none() {
            match tokio::time::timeout(Duration::from_secs(2), client.get_connection_manager()).await {
                Ok(Ok(c)) => *conn = Some(c),
                Ok(Err(e)) => {
                    return tracing::warn!(%run_id, error = %e, "redis unavailable; cancel flag not set");
                }
                Err(_) => return tracing::warn!(%run_id, "redis connection timed out; cancel flag not set"),
            }
        }
        let Some(c) = conn.as_mut() else { return };
        let mut cmd = redis::cmd("SET");
        cmd.arg(prill_common::flags::run_cancelled(run_id))
            .arg("1")
            .arg("EX")
            .arg(prill_common::flags::TTL_SECS);
        match tokio::time::timeout(Duration::from_secs(2), cmd.query_async::<()>(c)).await {
            Ok(Ok(())) => tracing::debug!(%run_id, "cancel flag set"),
            Ok(Err(e)) => tracing::warn!(%run_id, error = %e, "could not set cancel flag"),
            Err(_) => tracing::warn!(%run_id, "setting the cancel flag timed out"),
        }
    }
}
