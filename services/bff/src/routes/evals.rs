use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use crucible_proto::catalog::v1 as pb;
use serde::Deserialize;

use crate::auth::AuthUser;
use crate::dto::{
    CreateEval, Eval, EvalDetail, EvalSnapshot, EvalSpec, EvalVersion, Page, PageQuery, PreviewPrompt,
    PromptPreview, RenderedPrompt,
};
use crate::error::{ApiError, ApiResult};
use crate::extract::{JsonBody, QueryParams};
use crate::state::AppState;

pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    JsonBody(body): JsonBody<CreateEval>,
) -> ApiResult<(StatusCode, Json<EvalVersion>)> {
    let v = state.catalog.clone().create_eval(body.into_proto(user.caller())).await?.into_inner();
    Ok((StatusCode::CREATED, Json(v.try_into()?)))
}

pub async fn create_version(
    State(state): State<AppState>,
    user: AuthUser,
    Path(eval_id): Path<String>,
    JsonBody(body): JsonBody<EvalSpec>,
) -> ApiResult<(StatusCode, Json<EvalVersion>)> {
    let v = state
        .catalog
        .clone()
        .create_eval_version(pb::CreateEvalVersionRequest {
            caller: user.caller(),
            eval_id,
            spec: Some(body.into()),
        })
        .await?
        .into_inner();
    Ok((StatusCode::CREATED, Json(v.try_into()?)))
}

pub async fn list(
    State(state): State<AppState>,
    user: AuthUser,
    QueryParams(page): QueryParams<PageQuery>,
) -> ApiResult<Json<Page<Eval>>> {
    let res = state
        .catalog
        .clone()
        .list_evals(pb::ListEvalsRequest { caller: user.caller(), page: Some(page.into()) })
        .await?
        .into_inner();
    Ok(Json(Page::new(res.evals.into_iter().map(Into::into).collect(), res.next_cursor)))
}

pub async fn get(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<EvalDetail>> {
    let d =
        state.catalog.clone().get_eval(pb::GetEvalRequest { caller: user.caller(), id }).await?.into_inner();
    Ok(Json(d.try_into()?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotQuery {
    /// Omit for the latest version.
    version: Option<u32>,
}

pub async fn snapshot(
    State(state): State<AppState>,
    user: AuthUser,
    Path(eval_id): Path<String>,
    QueryParams(q): QueryParams<SnapshotQuery>,
) -> ApiResult<Json<EvalSnapshot>> {
    let s = state
        .catalog
        .clone()
        .get_eval_snapshot(pb::GetEvalSnapshotRequest {
            caller: user.caller(),
            eval_id,
            version: q.version.unwrap_or(0),
        })
        .await?
        .into_inner();
    Ok(Json(s.try_into()?))
}

/// `POST /evals/preview` — the template rendered against the dataset's first
/// samples with the same code the Orchestrator uses, so what the builder
/// shows is exactly what models will be sent. Template errors are 400s with
/// the same message creating the eval would give.
pub async fn preview(
    State(state): State<AppState>,
    user: AuthUser,
    JsonBody(body): JsonBody<PreviewPrompt>,
) -> ApiResult<Json<PromptPreview>> {
    crucible_evalkit::template::validate(&body.prompt_template).map_err(ApiError::bad_request)?;
    let limit = body.limit.unwrap_or(3).clamp(1, 10);
    let res = state
        .catalog
        .clone()
        .list_samples(pb::ListSamplesRequest {
            caller: user.caller(),
            dataset_version_id: body.dataset_version_id,
            page: Some(pb::PageRequest { limit, cursor: String::new() }),
        })
        .await?
        .into_inner();
    let items = res
        .samples
        .into_iter()
        .map(|s| {
            let metadata = match serde_json::from_str(&s.metadata_json) {
                Ok(serde_json::Value::Object(m)) => m,
                _ => serde_json::Map::new(),
            };
            let fields = crucible_evalkit::template::SampleFields {
                input: &s.input,
                expected: s.expected.as_deref(),
                metadata: &metadata,
            };
            RenderedPrompt {
                sample_ordinal: s.ordinal,
                prompt: crucible_evalkit::template::render(&body.prompt_template, &fields),
                expected: s.expected,
            }
        })
        .collect();
    Ok(Json(PromptPreview { items }))
}
