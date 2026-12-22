//! Ends and deletes guests' runs. Each run carries the time its guest's
//! account ends, so this needs nothing from the Catalog (ADR 16).

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::repo::{self, CancelRequest};

/// How long after its expiry a run is deleted: time for its cancellation to
/// go through, and for the last of its results to arrive and be ignored.
pub const GRACE: Duration = Duration::from_secs(60 * 60);
/// A run that still hasn't finished this long after its expiry is deleted
/// as it is.
pub const STUCK: Duration = Duration::from_secs(24 * 60 * 60);
const INTERVAL: Duration = Duration::from_secs(5 * 60);
const BATCH: i64 = 100;

pub async fn run(pool: PgPool, relay_wakeup: Arc<Notify>, shutdown: CancellationToken) {
    let mut every = tokio::time::interval(INTERVAL);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = every.tick() => {}
        }
        match cancel_expired(&pool).await {
            Ok(0) => {}
            Ok(cancelled) => {
                tracing::info!(cancelled, "cancelled expired guests' runs");
                relay_wakeup.notify_one();
            }
            Err(e) => tracing::warn!(error = %e, "could not cancel expired runs; retrying later"),
        }
        match delete_expired(&pool, GRACE, STUCK, &shutdown).await {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(deleted, "deleted expired guests' runs"),
            Err(e) => tracing::warn!(error = %e, "could not delete expired runs; retrying later"),
        }
    }
}

/// Cancels runs that outlived their guest, as if the guest had.
pub async fn cancel_expired(pool: &PgPool) -> sqlx::Result<usize> {
    let mut cancelled = 0;
    for id in repo::expired_unfinished_runs(pool, BATCH).await? {
        if let CancelRequest::Requested(_) = repo::request_cancel(pool, id, None).await? {
            cancelled += 1;
        }
    }
    Ok(cancelled)
}

/// Deletes every run whose time is up, one transaction each.
pub async fn delete_expired(
    pool: &PgPool,
    grace: Duration,
    stuck: Duration,
    shutdown: &CancellationToken,
) -> sqlx::Result<usize> {
    let mut deleted = 0;
    let now = Utc::now();
    while !shutdown.is_cancelled() && repo::delete_expired_run(pool, now - grace, now - stuck).await? {
        deleted += 1;
    }
    Ok(deleted)
}
