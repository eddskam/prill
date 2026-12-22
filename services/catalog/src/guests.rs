//! Deletes guests whose time is up, with their datasets, evals and files.
//!
//! The Orchestrator and the Results service delete the guest's runs and
//! results on their own: each run carries its expiry time (ADR 16). Nothing
//! here waits for them.

use std::time::Duration;

use chrono::Utc;
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::Result;
use crate::repo::users;
use crate::storage::DatasetStore;

/// How long after its expiry a guest is deleted. By then its session is long
/// over and the Orchestrator has cancelled its unfinished runs, which read
/// their samples from here.
pub const GRACE: Duration = Duration::from_secs(60 * 60);
const INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Guests deleted per pass; the rest wait for the next one.
const BATCH: i64 = 200;

pub async fn run(pool: PgPool, store: DatasetStore) {
    let mut every = tokio::time::interval(INTERVAL);
    loop {
        every.tick().await;
        if let Err(e) = delete_expired(&pool, &store, GRACE).await {
            tracing::warn!(error = %e, "could not list expired guests; retrying later");
        }
    }
}

/// One pass: returns how many guests were deleted. A guest that can't be
/// deleted (its files, say, while the store is down) is left for the next
/// pass and doesn't hold up the others.
pub async fn delete_expired(pool: &PgPool, store: &DatasetStore, grace: Duration) -> Result<usize> {
    let mut deleted = 0;
    for id in users::expired_guests(pool, Utc::now() - grace, BATCH).await? {
        match delete(pool, store, id).await {
            Ok(true) => deleted += 1,
            Ok(false) => {}
            Err(e) => tracing::warn!(user_id = %id, error = %e, "could not delete a guest; retrying later"),
        }
    }
    if deleted > 0 {
        tracing::info!(deleted, "deleted expired guests");
    }
    Ok(deleted)
}

/// Files first, then the rows that name them: if anything fails in between,
/// the rows are still there to try again from.
async fn delete(pool: &PgPool, store: &DatasetStore, id: Uuid) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let Some(files) = users::lock_guest_files(&mut tx, id).await? else { return Ok(false) };
    for key in &files {
        store.delete(key).await?;
    }
    users::delete_with_data(&mut tx, id).await?;
    tx.commit().await?;
    Ok(true)
}
