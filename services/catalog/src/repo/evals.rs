use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgExecutor};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct EvalRow {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub name: String,
    pub description: String,
    pub latest_version: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct EvalVersionRow {
    pub id: Uuid,
    pub eval_id: Uuid,
    pub version: i32,
    pub dataset_version_id: Uuid,
    pub prompt_template: String,
    pub scorer_type: String,
    pub scorer_config: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

pub struct NewEvalVersion<'a> {
    pub id: Uuid,
    pub eval_id: Uuid,
    pub dataset_version_id: Uuid,
    pub prompt_template: &'a str,
    pub scorer_type: &'a str,
    pub scorer_config: &'a serde_json::Value,
}

pub async fn insert_eval(
    db: impl PgExecutor<'_>,
    id: Uuid,
    owner_id: Uuid,
    name: &str,
    description: &str,
) -> sqlx::Result<EvalRow> {
    sqlx::query_as!(
        EvalRow,
        r#"INSERT INTO evals (id, owner_id, name, description, latest_version)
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

/// Claims the next version number under a row lock; `None` if the eval does
/// not exist or isn't visible to `owner`.
pub async fn bump_latest_version(
    db: &mut PgConnection,
    eval_id: Uuid,
    owner: Option<Uuid>,
) -> sqlx::Result<Option<i32>> {
    sqlx::query_scalar!(
        r#"UPDATE evals SET latest_version = latest_version + 1, updated_at = now()
           WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2)
           RETURNING latest_version"#,
        eval_id,
        owner
    )
    .fetch_optional(db)
    .await
}

pub async fn insert_version(
    db: impl PgExecutor<'_>,
    v: NewEvalVersion<'_>,
    version: i32,
) -> sqlx::Result<EvalVersionRow> {
    sqlx::query_as!(
        EvalVersionRow,
        r#"INSERT INTO eval_versions
             (id, eval_id, version, dataset_version_id, prompt_template, scorer_type, scorer_config)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id, eval_id, version, dataset_version_id, prompt_template,
                     scorer_type, scorer_config, created_at"#,
        v.id,
        v.eval_id,
        version,
        v.dataset_version_id,
        v.prompt_template,
        v.scorer_type,
        v.scorer_config
    )
    .fetch_one(db)
    .await
}

pub async fn get(db: impl PgExecutor<'_>, id: Uuid, owner: Option<Uuid>) -> sqlx::Result<Option<EvalRow>> {
    sqlx::query_as!(
        EvalRow,
        r#"SELECT id, owner_id, name, description, latest_version, created_at, updated_at
           FROM evals WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2)"#,
        id,
        owner
    )
    .fetch_optional(db)
    .await
}

/// Newest first; fetches `limit + 1` rows so the caller can detect a next
/// page. Without an owner, guests' evals are left out, as in
/// [`super::datasets::list`].
pub async fn list(
    db: impl PgExecutor<'_>,
    owner: Option<Uuid>,
    after_id: Option<Uuid>,
    limit: i64,
) -> sqlx::Result<Vec<EvalRow>> {
    sqlx::query_as!(
        EvalRow,
        r#"SELECT id, owner_id, name, description, latest_version, created_at, updated_at
           FROM evals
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

pub async fn list_versions(db: impl PgExecutor<'_>, eval_id: Uuid) -> sqlx::Result<Vec<EvalVersionRow>> {
    sqlx::query_as!(
        EvalVersionRow,
        r#"SELECT id, eval_id, version, dataset_version_id, prompt_template,
                  scorer_type, scorer_config, created_at
           FROM eval_versions WHERE eval_id = $1 ORDER BY version DESC"#,
        eval_id
    )
    .fetch_all(db)
    .await
}

pub async fn get_version(
    db: impl PgExecutor<'_>,
    eval_id: Uuid,
    version: i32,
) -> sqlx::Result<Option<EvalVersionRow>> {
    sqlx::query_as!(
        EvalVersionRow,
        r#"SELECT id, eval_id, version, dataset_version_id, prompt_template,
                  scorer_type, scorer_config, created_at
           FROM eval_versions WHERE eval_id = $1 AND version = $2"#,
        eval_id,
        version
    )
    .fetch_optional(db)
    .await
}
