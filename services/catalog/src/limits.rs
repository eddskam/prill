//! Mirrors each provider model's rate limits into Redis, where every
//! Worker's limiter reads them on each acquire. Postgres stays the source
//! of truth: a write that fails here is logged and fixed by the next
//! resync (at startup, then every minute). Workers fall back to the copy
//! in the task when Redis has no entry, so the mirror is never load-bearing
//! for correctness, only for how fast a limit change takes effect.

use std::time::Duration;

use redis::aio::ConnectionManager;
use sqlx::PgPool;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::repo::provider_models::{self, ProviderModelRow};

pub const RESYNC_EVERY: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct LimitMirror {
    client: Option<redis::Client>,
    conn: Mutex<Option<ConnectionManager>>,
}

impl std::fmt::Debug for LimitMirror {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LimitMirror").field("configured", &self.client.is_some()).finish()
    }
}

impl LimitMirror {
    /// `None`: no Redis, nothing mirrored (Workers use the task's copy).
    pub fn new(url: Option<&str>) -> redis::RedisResult<Self> {
        Ok(LimitMirror { client: url.map(redis::Client::open).transpose()?, conn: Mutex::default() })
    }

    pub fn configured(&self) -> bool {
        self.client.is_some()
    }

    /// Writes one model's limits. Never fails the caller: the admin's
    /// change is already saved, and the next resync retries.
    pub async fn write(&self, row: &ProviderModelRow) {
        if let Err(e) = self.set(&[row]).await {
            tracing::warn!(error = %e, model = %row.id, "couldn't mirror rate limits to Redis; the next resync will");
        }
    }

    /// Writes every model's limits.
    pub async fn resync(&self, pool: &PgPool) -> anyhow::Result<usize> {
        if !self.configured() {
            return Ok(0);
        }
        let rows = provider_models::list(pool, true).await?;
        self.set(&rows.iter().collect::<Vec<_>>()).await?;
        Ok(rows.len())
    }

    /// Resyncs now, then every [`RESYNC_EVERY`], for as long as the process runs.
    pub async fn run(self: std::sync::Arc<Self>, pool: PgPool) {
        if !self.configured() {
            return;
        }
        let mut tick = tokio::time::interval(RESYNC_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match self.resync(&pool).await {
                Ok(n) => tracing::debug!(models = n, "rate limits mirrored to Redis"),
                Err(e) => tracing::warn!(error = %e, "couldn't mirror rate limits to Redis"),
            }
        }
    }

    async fn set(&self, rows: &[&ProviderModelRow]) -> anyhow::Result<()> {
        let Some(client) = &self.client else { return Ok(()) };
        if rows.is_empty() {
            return Ok(());
        }
        let mut guard = self.conn.lock().await;
        let conn = match guard.as_mut() {
            Some(c) => c,
            None => {
                let c = tokio::time::timeout(TIMEOUT, ConnectionManager::new(client.clone())).await??;
                guard.insert(c)
            }
        };
        let mut cmd = redis::cmd("MSET");
        for row in rows {
            cmd.arg(key(row.id)).arg(value(row));
        }
        let result = tokio::time::timeout(TIMEOUT, cmd.query_async::<()>(conn)).await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.into()),
            Err(e) => {
                // A stuck connection: start afresh next time.
                *guard = None;
                Err(e.into())
            }
        }
    }
}

fn key(id: Uuid) -> String {
    prill_common::flags::model_limits(id.to_string())
}

/// What the Workers' Lua script parses: "rpm tpm".
fn value(row: &ProviderModelRow) -> String {
    format!("{} {}", row.rpm_limit.max(0), row.tpm_limit.max(0))
}
