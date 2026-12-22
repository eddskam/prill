//! Deletes guests' runs and their results. Each run carries the time its
//! guest's account ends, from its RunStarted event (ADR 16).

use std::time::Duration;

use chrono::Utc;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::repo;

/// How long after its expiry a run is deleted. Longer than the
/// Orchestrator's, which stops sending events about a run once it has deleted
/// it: a late event here would bring back an empty copy of the run.
pub const GRACE: Duration = Duration::from_secs(2 * 60 * 60);
const INTERVAL: Duration = Duration::from_secs(5 * 60);

pub async fn run(pool: PgPool, shutdown: CancellationToken) {
    let mut every = tokio::time::interval(INTERVAL);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = every.tick() => {}
        }
        match delete_expired(&pool, GRACE, &shutdown).await {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(deleted, "deleted expired guests' results"),
            Err(e) => tracing::warn!(error = %e, "could not delete expired results; retrying later"),
        }
    }
}

/// Deletes every run whose time is up, one transaction each.
pub async fn delete_expired(
    pool: &PgPool,
    grace: Duration,
    shutdown: &CancellationToken,
) -> sqlx::Result<usize> {
    let mut deleted = 0;
    let cutoff = Utc::now() - grace;
    while !shutdown.is_cancelled() && repo::delete_expired_run(pool, cutoff).await? {
        deleted += 1;
    }
    Ok(deleted)
}
