use chrono::{DateTime, Utc};
use sqlx::PgExecutor;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ProviderModelRow {
    pub id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub display_name: String,
    pub rpm_limit: i32,
    pub tpm_limit: i32,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub struct NewProviderModel<'a> {
    pub id: Uuid,
    pub provider: &'a str,
    pub model_name: &'a str,
    pub display_name: &'a str,
    pub rpm_limit: i32,
    pub tpm_limit: i32,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

/// Fields left as `None` keep their current value.
#[derive(Default)]
pub struct ProviderModelPatch {
    pub display_name: Option<String>,
    pub rpm_limit: Option<i32>,
    pub tpm_limit: Option<i32>,
    pub price_in_micros_per_mtok: Option<i64>,
    pub price_out_micros_per_mtok: Option<i64>,
    pub enabled: Option<bool>,
}

pub async fn insert(db: impl PgExecutor<'_>, m: NewProviderModel<'_>) -> sqlx::Result<ProviderModelRow> {
    sqlx::query_as!(
        ProviderModelRow,
        r#"INSERT INTO provider_models
             (id, provider, model_name, display_name, rpm_limit, tpm_limit,
              price_in_micros_per_mtok, price_out_micros_per_mtok)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           RETURNING id, provider, model_name, display_name, rpm_limit, tpm_limit,
                     price_in_micros_per_mtok, price_out_micros_per_mtok, enabled,
                     created_at, updated_at"#,
        m.id,
        m.provider,
        m.model_name,
        m.display_name,
        m.rpm_limit,
        m.tpm_limit,
        m.price_in_micros_per_mtok,
        m.price_out_micros_per_mtok
    )
    .fetch_one(db)
    .await
}

/// Inserts unless a model with the same provider and name exists.
pub async fn insert_if_absent(db: impl PgExecutor<'_>, m: NewProviderModel<'_>) -> sqlx::Result<bool> {
    let res = sqlx::query!(
        r#"INSERT INTO provider_models
             (id, provider, model_name, display_name, rpm_limit, tpm_limit,
              price_in_micros_per_mtok, price_out_micros_per_mtok)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           ON CONFLICT (provider, model_name) DO NOTHING"#,
        m.id,
        m.provider,
        m.model_name,
        m.display_name,
        m.rpm_limit,
        m.tpm_limit,
        m.price_in_micros_per_mtok,
        m.price_out_micros_per_mtok
    )
    .execute(db)
    .await?;
    Ok(res.rows_affected() == 1)
}

pub async fn update(
    db: impl PgExecutor<'_>,
    id: Uuid,
    p: ProviderModelPatch,
) -> sqlx::Result<Option<ProviderModelRow>> {
    sqlx::query_as!(
        ProviderModelRow,
        r#"UPDATE provider_models SET
             display_name              = COALESCE($2, display_name),
             rpm_limit                 = COALESCE($3, rpm_limit),
             tpm_limit                 = COALESCE($4, tpm_limit),
             price_in_micros_per_mtok  = COALESCE($5, price_in_micros_per_mtok),
             price_out_micros_per_mtok = COALESCE($6, price_out_micros_per_mtok),
             enabled                   = COALESCE($7, enabled),
             updated_at                = now()
           WHERE id = $1
           RETURNING id, provider, model_name, display_name, rpm_limit, tpm_limit,
                     price_in_micros_per_mtok, price_out_micros_per_mtok, enabled,
                     created_at, updated_at"#,
        id,
        p.display_name,
        p.rpm_limit,
        p.tpm_limit,
        p.price_in_micros_per_mtok,
        p.price_out_micros_per_mtok,
        p.enabled
    )
    .fetch_optional(db)
    .await
}

pub async fn get(db: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Option<ProviderModelRow>> {
    sqlx::query_as!(
        ProviderModelRow,
        r#"SELECT id, provider, model_name, display_name, rpm_limit, tpm_limit,
                  price_in_micros_per_mtok, price_out_micros_per_mtok, enabled,
                  created_at, updated_at
           FROM provider_models WHERE id = $1"#,
        id
    )
    .fetch_optional(db)
    .await
}

pub async fn list(db: impl PgExecutor<'_>, include_disabled: bool) -> sqlx::Result<Vec<ProviderModelRow>> {
    sqlx::query_as!(
        ProviderModelRow,
        r#"SELECT id, provider, model_name, display_name, rpm_limit, tpm_limit,
                  price_in_micros_per_mtok, price_out_micros_per_mtok, enabled,
                  created_at, updated_at
           FROM provider_models
           WHERE enabled OR $1
           ORDER BY provider, model_name"#,
        include_disabled
    )
    .fetch_all(db)
    .await
}
