use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgExecutor};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct UserRow {
    pub id: Uuid,
    pub email: String,
    /// Guests have none, so they can't sign in with one.
    pub password_hash: Option<String>,
    pub role: String,
    pub created_at: DateTime<Utc>,
    /// Set on guests: when their account ends.
    pub expires_at: Option<DateTime<Utc>>,
}

pub async fn insert(
    db: impl PgExecutor<'_>,
    id: Uuid,
    email: &str,
    password_hash: &str,
    role: &str,
) -> sqlx::Result<UserRow> {
    sqlx::query_as!(
        UserRow,
        r#"INSERT INTO users (id, email, password_hash, role)
           VALUES ($1, $2, $3, $4)
           RETURNING id, email, password_hash, role, created_at, expires_at"#,
        id,
        email,
        password_hash,
        role
    )
    .fetch_one(db)
    .await
}

pub async fn find_by_email(db: impl PgExecutor<'_>, email: &str) -> sqlx::Result<Option<UserRow>> {
    sqlx::query_as!(
        UserRow,
        r#"SELECT id, email, password_hash, role, created_at, expires_at
           FROM users WHERE lower(email) = lower($1)"#,
        email
    )
    .fetch_optional(db)
    .await
}

pub async fn find_by_id(db: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Option<UserRow>> {
    sqlx::query_as!(
        UserRow,
        r#"SELECT id, email, password_hash, role, created_at, expires_at FROM users WHERE id = $1"#,
        id
    )
    .fetch_optional(db)
    .await
}

pub async fn insert_guest(
    db: impl PgExecutor<'_>,
    id: Uuid,
    email: &str,
    expires_at: DateTime<Utc>,
) -> sqlx::Result<UserRow> {
    sqlx::query_as!(
        UserRow,
        r#"INSERT INTO users (id, email, role, expires_at) VALUES ($1, $2, 'member', $3)
           RETURNING id, email, password_hash, role, created_at, expires_at"#,
        id,
        email,
        expires_at
    )
    .fetch_one(db)
    .await
}

/// Guests whose time isn't up yet.
pub async fn live_guests(db: impl PgExecutor<'_>) -> sqlx::Result<i64> {
    sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM users WHERE expires_at > now()"#).fetch_one(db).await
}

pub async fn is_guest(db: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM users WHERE id = $1 AND expires_at IS NOT NULL) AS "guest!""#,
        id
    )
    .fetch_one(db)
    .await
}

/// Locks the user's row, so what they store is added up one upload at a time.
pub async fn lock(db: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<()> {
    sqlx::query!("SELECT id FROM users WHERE id = $1 FOR UPDATE", id).fetch_optional(db).await.map(|_| ())
}

/// Guests that expired before `cutoff`, longest ago first.
pub async fn expired_guests(
    db: impl PgExecutor<'_>,
    cutoff: DateTime<Utc>,
    limit: i64,
) -> sqlx::Result<Vec<Uuid>> {
    sqlx::query_scalar!(
        "SELECT id FROM users WHERE expires_at < $1 ORDER BY expires_at LIMIT $2",
        cutoff,
        limit
    )
    .fetch_all(db)
    .await
}

/// Locks a guest for deletion and returns the keys of its dataset files, or
/// `None` if it's gone or another Catalog is deleting it.
pub async fn lock_guest_files(db: &mut PgConnection, id: Uuid) -> sqlx::Result<Option<Vec<String>>> {
    let locked = sqlx::query_scalar!(
        "SELECT id FROM users WHERE id = $1 AND expires_at IS NOT NULL FOR UPDATE SKIP LOCKED",
        id
    )
    .fetch_optional(&mut *db)
    .await?;
    if locked.is_none() {
        return Ok(None);
    }
    sqlx::query_scalar!(
        r#"SELECT v.blob_key FROM dataset_versions v JOIN datasets d ON d.id = v.dataset_id
           WHERE d.owner_id = $1"#,
        id
    )
    .fetch_all(db)
    .await
    .map(Some)
}

/// Deletes a user and every row it owns.
pub async fn delete_with_data(db: &mut PgConnection, id: Uuid) -> sqlx::Result<()> {
    sqlx::query!("DELETE FROM eval_versions WHERE eval_id IN (SELECT id FROM evals WHERE owner_id = $1)", id)
        .execute(&mut *db)
        .await?;
    sqlx::query!("DELETE FROM evals WHERE owner_id = $1", id).execute(&mut *db).await?;
    sqlx::query!(
        r#"DELETE FROM samples WHERE dataset_version_id IN (
             SELECT v.id FROM dataset_versions v JOIN datasets d ON d.id = v.dataset_id WHERE d.owner_id = $1)"#,
        id
    )
    .execute(&mut *db)
    .await?;
    sqlx::query!(
        "DELETE FROM dataset_versions WHERE dataset_id IN (SELECT id FROM datasets WHERE owner_id = $1)",
        id
    )
    .execute(&mut *db)
    .await?;
    sqlx::query!("DELETE FROM datasets WHERE owner_id = $1", id).execute(&mut *db).await?;
    sqlx::query!("DELETE FROM users WHERE id = $1", id).execute(&mut *db).await?;
    Ok(())
}
