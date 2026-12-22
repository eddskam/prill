use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgExecutor};
use uuid::Uuid;

use crate::domain::dataset_file::NewSample;

#[derive(Debug, Clone)]
pub struct DatasetRow {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub name: String,
    pub description: String,
    pub latest_version: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct DatasetVersionRow {
    pub id: Uuid,
    pub dataset_id: Uuid,
    pub version: i32,
    pub blob_key: String,
    pub sha256: String,
    pub size_bytes: i64,
    pub sample_count: i32,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct SampleRow {
    pub id: Uuid,
    pub dataset_version_id: Uuid,
    pub ordinal: i32,
    pub input: String,
    pub expected: Option<String>,
    pub metadata: serde_json::Value,
}

pub struct NewVersion<'a> {
    pub id: Uuid,
    pub dataset_id: Uuid,
    pub blob_key: &'a str,
    pub sha256: &'a str,
    pub size_bytes: i64,
    pub sample_count: i32,
}

/// Samples are inserted in batches of this size: one round trip per batch,
/// and each batch stays well under Postgres' bind-parameter limits.
const SAMPLE_BATCH: usize = 5_000;

pub async fn insert_dataset(
    db: impl PgExecutor<'_>,
    id: Uuid,
    owner_id: Uuid,
    name: &str,
    description: &str,
) -> sqlx::Result<DatasetRow> {
    sqlx::query_as!(
        DatasetRow,
        r#"INSERT INTO datasets (id, owner_id, name, description, latest_version)
           VALUES ($1, $2, $3, $4, 1)
           RETURNING id, owner_id, name, description, latest_version, created_at, updated_at"#,
        id,
        owner_id,
        name,
        description
    )
    .fetch_one(db)
    .await
}

/// Claims the next version number. The UPDATE takes a row lock, so two
/// concurrent uploads to the same dataset get different numbers.
pub async fn bump_latest_version(db: &mut PgConnection, dataset_id: Uuid) -> sqlx::Result<i32> {
    sqlx::query_scalar!(
        r#"UPDATE datasets SET latest_version = latest_version + 1, updated_at = now()
           WHERE id = $1 RETURNING latest_version"#,
        dataset_id
    )
    .fetch_one(db)
    .await
}

pub async fn insert_version(
    db: impl PgExecutor<'_>,
    v: NewVersion<'_>,
    version: i32,
) -> sqlx::Result<DatasetVersionRow> {
    sqlx::query_as!(
        DatasetVersionRow,
        r#"INSERT INTO dataset_versions
             (id, dataset_id, version, blob_key, sha256, size_bytes, sample_count)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id, dataset_id, version, blob_key, sha256, size_bytes, sample_count, created_at"#,
        v.id,
        v.dataset_id,
        version,
        v.blob_key,
        v.sha256,
        v.size_bytes,
        v.sample_count
    )
    .fetch_one(db)
    .await
}

pub async fn insert_samples(
    db: &mut PgConnection,
    dataset_version_id: Uuid,
    samples: &[NewSample],
) -> sqlx::Result<()> {
    for batch in samples.chunks(SAMPLE_BATCH) {
        let ids: Vec<Uuid> = batch.iter().map(|_| prill_common::id::new_id()).collect();
        let ordinals: Vec<i32> = batch.iter().map(|s| s.ordinal).collect();
        let inputs: Vec<String> = batch.iter().map(|s| s.input.clone()).collect();
        let expected: Vec<Option<String>> = batch.iter().map(|s| s.expected.clone()).collect();
        let metadata: Vec<serde_json::Value> = batch.iter().map(|s| s.metadata.clone()).collect();
        sqlx::query!(
            r#"INSERT INTO samples (id, dataset_version_id, ordinal, input, expected, metadata)
               SELECT u.id, $2, u.ordinal, u.input, u.expected, u.metadata
               FROM UNNEST($1::uuid[], $3::int4[], $4::text[], $5::text[], $6::jsonb[])
                    AS u(id, ordinal, input, expected, metadata)"#,
            &ids,
            dataset_version_id,
            &ordinals,
            &inputs,
            &expected as &[Option<String>],
            &metadata
        )
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

/// `owner = None` means no owner restriction (admin access).
pub async fn get(db: impl PgExecutor<'_>, id: Uuid, owner: Option<Uuid>) -> sqlx::Result<Option<DatasetRow>> {
    sqlx::query_as!(
        DatasetRow,
        r#"SELECT id, owner_id, name, description, latest_version, created_at, updated_at
           FROM datasets WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2)"#,
        id,
        owner
    )
    .fetch_optional(db)
    .await
}

/// Bytes of dataset files a user stores, over every version.
pub async fn stored_bytes(db: impl PgExecutor<'_>, owner_id: Uuid) -> sqlx::Result<i64> {
    sqlx::query_scalar!(
        r#"SELECT coalesce(sum(v.size_bytes), 0)::int8 AS "n!"
           FROM dataset_versions v JOIN datasets d ON d.id = v.dataset_id WHERE d.owner_id = $1"#,
        owner_id
    )
    .fetch_one(db)
    .await
}

pub async fn name_taken(db: impl PgExecutor<'_>, owner_id: Uuid, name: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM datasets WHERE owner_id = $1 AND name = $2) AS "taken!""#,
        owner_id,
        name
    )
    .fetch_one(db)
    .await
}

/// Newest first. Fetches `limit + 1` rows so the caller can tell whether
/// another page exists without a COUNT query. Without an owner (an admin's
/// list), guests' datasets are left out: they would bury everyone else's.
pub async fn list(
    db: impl PgExecutor<'_>,
    owner: Option<Uuid>,
    after_id: Option<Uuid>,
    limit: i64,
) -> sqlx::Result<Vec<DatasetRow>> {
    sqlx::query_as!(
        DatasetRow,
        r#"SELECT id, owner_id, name, description, latest_version, created_at, updated_at
           FROM datasets
           WHERE (owner_id = $1 OR ($1::uuid IS NULL AND NOT EXISTS (
                   SELECT 1 FROM users u WHERE u.id = owner_id AND u.expires_at IS NOT NULL)))
             AND ($2::uuid IS NULL OR id < $2)
           ORDER BY id DESC
           LIMIT $3"#,
        owner,
        after_id,
        limit + 1
    )
    .fetch_all(db)
    .await
}

pub async fn list_versions(
    db: impl PgExecutor<'_>,
    dataset_id: Uuid,
) -> sqlx::Result<Vec<DatasetVersionRow>> {
    sqlx::query_as!(
        DatasetVersionRow,
        r#"SELECT id, dataset_id, version, blob_key, sha256, size_bytes, sample_count, created_at
           FROM dataset_versions WHERE dataset_id = $1 ORDER BY version DESC"#,
        dataset_id
    )
    .fetch_all(db)
    .await
}

/// A dataset version together with its dataset's owner and name, for
/// access checks and snapshots.
#[derive(Debug, Clone)]
pub struct OwnedVersion {
    pub version: DatasetVersionRow,
    pub owner_id: Uuid,
    pub dataset_name: String,
}

pub async fn get_version(
    db: impl PgExecutor<'_>,
    version_id: Uuid,
    owner: Option<Uuid>,
) -> sqlx::Result<Option<OwnedVersion>> {
    let row = sqlx::query!(
        r#"SELECT v.id, v.dataset_id, v.version, v.blob_key, v.sha256, v.size_bytes,
                  v.sample_count, v.created_at, d.owner_id, d.name AS dataset_name
           FROM dataset_versions v JOIN datasets d ON d.id = v.dataset_id
           WHERE v.id = $1 AND ($2::uuid IS NULL OR d.owner_id = $2)"#,
        version_id,
        owner
    )
    .fetch_optional(db)
    .await?;
    Ok(row.map(|r| OwnedVersion {
        version: DatasetVersionRow {
            id: r.id,
            dataset_id: r.dataset_id,
            version: r.version,
            blob_key: r.blob_key,
            sha256: r.sha256,
            size_bytes: r.size_bytes,
            sample_count: r.sample_count,
            created_at: r.created_at,
        },
        owner_id: r.owner_id,
        dataset_name: r.dataset_name,
    }))
}

/// Ordered by ordinal; fetches `limit + 1` rows (see [`list`]).
pub async fn list_samples(
    db: impl PgExecutor<'_>,
    dataset_version_id: Uuid,
    after_ordinal: Option<i32>,
    limit: i64,
) -> sqlx::Result<Vec<SampleRow>> {
    sqlx::query_as!(
        SampleRow,
        r#"SELECT id, dataset_version_id, ordinal, input, expected, metadata
           FROM samples
           WHERE dataset_version_id = $1 AND ($2::int4 IS NULL OR ordinal > $2)
           ORDER BY ordinal
           LIMIT $3"#,
        dataset_version_id,
        after_ordinal,
        limit + 1
    )
    .fetch_all(db)
    .await
}

pub async fn count_missing_expected(db: impl PgExecutor<'_>, dataset_version_id: Uuid) -> sqlx::Result<i64> {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM samples
           WHERE dataset_version_id = $1 AND expected IS NULL"#,
        dataset_version_id
    )
    .fetch_one(db)
    .await
}
