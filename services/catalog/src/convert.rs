//! Database rows → protobuf messages. Kept apart from the gRPC handlers so
//! the handlers read as business flow, not field copying.

use chrono::{DateTime, Utc};
use prill_proto::catalog::v1 as pb;

use crate::domain::model::{Provider, Role, ScorerType};
use crate::error::Result;
use crate::repo::datasets::{DatasetRow, DatasetVersionRow, SampleRow};
use crate::repo::evals::{EvalRow, EvalVersionRow};
use crate::repo::provider_models::ProviderModelRow;
use crate::repo::users::UserRow;

pub fn ms(t: DateTime<Utc>) -> i64 {
    t.timestamp_millis()
}

/// Postgres integer columns are signed; CHECK constraints keep these
/// non-negative, so the conversion cannot fail for rows we wrote.
fn u32_of(v: i32) -> u32 {
    u32::try_from(v).unwrap_or_default()
}

fn u64_of(v: i64) -> u64 {
    u64::try_from(v).unwrap_or_default()
}

pub fn user(r: &UserRow) -> Result<pb::User> {
    Ok(pb::User {
        id: r.id.to_string(),
        email: r.email.clone(),
        role: Role::from_db(&r.role)?.to_proto() as i32,
        created_at_ms: ms(r.created_at),
        expires_at_ms: r.expires_at.map_or(0, ms),
    })
}

pub fn provider_model(r: &ProviderModelRow) -> Result<pb::ProviderModel> {
    Ok(pb::ProviderModel {
        id: r.id.to_string(),
        provider: Provider::from_db(&r.provider)?.to_proto() as i32,
        model_name: r.model_name.clone(),
        display_name: r.display_name.clone(),
        rpm_limit: u32_of(r.rpm_limit),
        tpm_limit: u32_of(r.tpm_limit),
        price_in_micros_per_mtok: u64_of(r.price_in_micros_per_mtok),
        price_out_micros_per_mtok: u64_of(r.price_out_micros_per_mtok),
        enabled: r.enabled,
        created_at_ms: ms(r.created_at),
        updated_at_ms: ms(r.updated_at),
    })
}

pub fn dataset(r: &DatasetRow) -> pb::Dataset {
    pb::Dataset {
        id: r.id.to_string(),
        owner_id: r.owner_id.to_string(),
        name: r.name.clone(),
        description: r.description.clone(),
        latest_version: u32_of(r.latest_version),
        created_at_ms: ms(r.created_at),
        updated_at_ms: ms(r.updated_at),
    }
}

pub fn dataset_version(r: &DatasetVersionRow) -> pb::DatasetVersion {
    pb::DatasetVersion {
        id: r.id.to_string(),
        dataset_id: r.dataset_id.to_string(),
        version: u32_of(r.version),
        sha256: r.sha256.clone(),
        size_bytes: u64_of(r.size_bytes),
        sample_count: u32_of(r.sample_count),
        created_at_ms: ms(r.created_at),
    }
}

pub fn sample(r: &SampleRow) -> pb::Sample {
    pb::Sample {
        id: r.id.to_string(),
        dataset_version_id: r.dataset_version_id.to_string(),
        ordinal: u32_of(r.ordinal),
        input: r.input.clone(),
        expected: r.expected.clone(),
        metadata_json: r.metadata.to_string(),
    }
}

pub fn eval(r: &EvalRow) -> pb::Eval {
    pb::Eval {
        id: r.id.to_string(),
        owner_id: r.owner_id.to_string(),
        name: r.name.clone(),
        description: r.description.clone(),
        latest_version: u32_of(r.latest_version),
        created_at_ms: ms(r.created_at),
        updated_at_ms: ms(r.updated_at),
    }
}

pub fn eval_version(r: &EvalVersionRow) -> Result<pb::EvalVersion> {
    Ok(pb::EvalVersion {
        id: r.id.to_string(),
        eval_id: r.eval_id.to_string(),
        version: u32_of(r.version),
        dataset_version_id: r.dataset_version_id.to_string(),
        prompt_template: r.prompt_template.clone(),
        scorer_type: ScorerType::from_db(&r.scorer_type)?.to_proto() as i32,
        scorer_config_json: r.scorer_config.to_string(),
        created_at_ms: ms(r.created_at),
    })
}
