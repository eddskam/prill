//! "Try the demo": a visitor gets an account of their own without signing
//! up, already holding a dataset, an eval and two runs in progress. It ends,
//! and everything in it is deleted, after a day (ADR 16).

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum_extra::extract::CookieJar;
use prill_proto::catalog::v1 as pb;
use prill_proto::orchestrator::v1 as opb;
use serde::Deserialize;

use crate::auth::Role;
use crate::dto::GuestSession;
use crate::error::{ApiError, ApiResult};
use crate::extract::JsonBody;
use crate::ratelimit::{Action, ClientAddr};
use crate::routes::auth::start_session;
use crate::state::AppState;

const SAMPLES: usize = 500;
const NAME: &str = "Arithmetic (sample)";
/// The eval's two versions: the question a comparison of the two runs
/// answers is whether the longer prompt helped.
const PROMPTS: [&str; 2] = ["{{input}}", "Answer with a number only. {{input}}"];

/// An empty JSON object. Asking for JSON means another site can't make a
/// visitor's browser send this without a CORS preflight, which it fails.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoOptions {}

/// `POST /auth/guest`
pub async fn create(
    State(state): State<AppState>,
    client: ClientAddr,
    jar: CookieJar,
    JsonBody(NoOptions {}): JsonBody<NoOptions>,
) -> ApiResult<(StatusCode, CookieJar, Json<GuestSession>)> {
    if !state.settings.guest_access {
        return Err(ApiError::forbidden("this server has no demo; sign in instead"));
    }
    state.rate_limiter.check(Action::Guest, client).await?;
    let guest = state.catalog.clone().create_guest(pb::CreateGuestRequest {}).await?.into_inner();
    let caller = pb::Caller {
        user_id: guest.id.clone(),
        role: Role::Member.to_proto() as i32,
        expires_at_ms: guest.expires_at_ms,
    };
    // An empty space still works, so a failure here doesn't turn them away.
    let run_id = match fill(&state, &caller).await {
        Ok(run_id) => run_id,
        Err(e) => {
            tracing::warn!(user_id = %guest.id, code = ?e.code(), error = e.message(), "guest has no sample runs");
            None
        }
    };
    metrics::counter!("prill_guests_created_total").increment(1);
    let (jar, Json(session)) = start_session(&state, jar, guest)?;
    Ok((StatusCode::CREATED, jar, Json(GuestSession { session, run_id })))
}

/// Creates the sample dataset and eval and starts a run of each version,
/// through the same calls a user's own requests make. Returns the newer run.
async fn fill(state: &AppState, caller: &pb::Caller) -> Result<Option<String>, tonic::Status> {
    let mut catalog = state.catalog.clone();
    let dataset = catalog.upload_dataset(tokio_stream::iter(upload(caller, samples()))).await?.into_inner();
    let spec = |prompt: &str| {
        Some(pb::EvalSpec {
            dataset_version_id: dataset.id.clone(),
            prompt_template: prompt.into(),
            scorer_type: pb::ScorerType::ExactMatch as i32,
            scorer_config_json: "{}".into(),
        })
    };
    let eval = catalog
        .create_eval(pb::CreateEvalRequest {
            caller: Some(caller.clone()),
            name: NAME.into(),
            description: "Does asking for a number only make the models more accurate?".into(),
            spec: spec(PROMPTS[0]),
        })
        .await?
        .into_inner();
    catalog
        .create_eval_version(pb::CreateEvalVersionRequest {
            caller: Some(caller.clone()),
            eval_id: eval.eval_id.clone(),
            spec: spec(PROMPTS[1]),
        })
        .await?;

    let models = catalog
        .list_provider_models(pb::ListProviderModelsRequest { include_disabled: false })
        .await?
        .into_inner()
        .models;
    let mocks: Vec<String> = models
        .into_iter()
        .filter(|m| m.provider == pb::Provider::Mock as i32)
        .map(|m| m.id)
        .take(2)
        .collect();
    if mocks.is_empty() {
        return Ok(None);
    }
    let mut newest = None;
    for eval_version in [1, 2] {
        let run = state
            .orchestrator
            .clone()
            .create_run(opb::CreateRunRequest {
                caller: Some(caller.clone()),
                eval_id: eval.eval_id.clone(),
                eval_version,
                provider_model_ids: mocks.clone(),
                max_output_tokens: 0,
            })
            .await?
            .into_inner();
        newest = Some(run.id);
    }
    Ok(newest)
}

fn upload(caller: &pb::Caller, file: Vec<u8>) -> Vec<pb::UploadDatasetRequest> {
    use pb::upload_dataset_request::Payload;
    let total_bytes = file.len() as u64;
    let header = pb::UploadHeader {
        caller: Some(caller.clone()),
        target: Some(pb::upload_header::Target::NewDatasetName(NAME.into())),
        description: "500 short sums with their answers, to try Prill with.".into(),
    };
    [Payload::Header(header), Payload::Chunk(file), Payload::Finish(pb::UploadFinish { total_bytes })]
        .into_iter()
        .map(|p| pb::UploadDatasetRequest { payload: Some(p) })
        .collect()
}

/// Sums, differences and products as JSONL, the same for every guest.
fn samples() -> Vec<u8> {
    let mut out = String::new();
    for i in 0..SAMPLES {
        // 101 shares no factor with 200, so each operation sees 200 different
        // pairs of numbers before one repeats, in a scattered order.
        let k = i / 3 * 101 % 200;
        let (a, b) = (21 + k % 20, 3 + k / 20);
        let (sign, answer) = match i % 3 {
            0 => ('+', a + b),
            1 => ('-', a - b),
            _ => ('×', a * b),
        };
        out.push_str(
            &serde_json::json!({ "input": format!("What is {a} {sign} {b}?"), "expected": answer.to_string() })
                .to_string(),
        );
        out.push('\n');
    }
    out.into_bytes()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn the_sample_questions_are_all_different_and_right() {
        let file = String::from_utf8(samples()).unwrap();
        let lines: HashSet<&str> = file.lines().collect();
        assert_eq!(lines.len(), SAMPLES);
        for line in lines {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            let q =
                v["input"].as_str().unwrap().trim_start_matches("What is ").trim_end_matches('?').to_owned();
            let parts: Vec<&str> = q.split(' ').collect();
            let (a, b): (i64, i64) = (parts[0].parse().unwrap(), parts[2].parse().unwrap());
            let answer = match parts[1] {
                "+" => a + b,
                "-" => a - b,
                _ => a * b,
            };
            assert_eq!(v["expected"], answer.to_string(), "{q}");
        }
    }
}
