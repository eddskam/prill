//! Idempotent startup data: the configured admin account and the Mock model.

use sqlx::PgPool;

use crate::config::SeedConfig;
use crate::domain::model::{Provider, Role};
use crate::domain::{password, text};
use crate::error::Result;
use crate::repo::{provider_models, users};

pub async fn run(pool: &PgPool, cfg: &SeedConfig) -> Result<()> {
    if let (Some(email), Some(pw)) = (&cfg.admin_email, &cfg.admin_password) {
        let email = text::email(email)?;
        password::validate(pw)?;
        match users::find_by_email(pool, &email).await? {
            Some(u) if u.role != Role::Admin.as_str() => {
                tracing::warn!(%email, "ADMIN_EMAIL belongs to a non-admin user; not promoting");
            }
            Some(_) => {}
            None => {
                let hash = password::hash(pw.clone()).await?;
                let id = crucible_common::id::new_id();
                users::insert(pool, id, &email, &hash, Role::Admin.as_str()).await?;
                tracing::info!(%email, "seeded admin user");
            }
        }
    }

    if cfg.mock_model {
        let inserted = provider_models::insert_if_absent(
            pool,
            provider_models::NewProviderModel {
                id: crucible_common::id::new_id(),
                provider: Provider::Mock.as_str(),
                model_name: "mock-echo",
                display_name: "Mock (echo)",
                rpm_limit: 600_000,
                tpm_limit: 100_000_000,
                price_in_micros_per_mtok: 0,
                price_out_micros_per_mtok: 0,
            },
        )
        .await?;
        if inserted {
            tracing::info!("seeded mock provider model");
        }
    }
    Ok(())
}
