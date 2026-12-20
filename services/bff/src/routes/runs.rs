use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use prill_proto::catalog::v1 as pb;
use prill_proto::orchestrator::v1 as opb;
use prill_proto::results::v1 as rpb;
use prost::Message as _;
use serde::Deserialize;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::auth::AuthUser;
use crate::dto::{
    Change, ComparedSample, CreateRun, Outcome, Page, Run, RunComparison, RunDetail, RunProgress, RunSummary,
    TaskResult,
};
use crate::error::{ApiError, ApiResult};
use crate::extract::{JsonBody, QueryParams};
use crate::hub::Subscription;
use crate::state::AppState;

/// Starts a run. Returns at once with status `pending`; poll the run (or,
/// from Day 5, subscribe to its events) to follow progress.
pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    JsonBody(body): JsonBody<CreateRun>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    let run = state.orchestrator.clone().create_run(body.into_proto(user.caller())).await?.into_inner();
    Ok((StatusCode::CREATED, Json(run.try_into()?)))
}

/// Stops a run. Returns at once with status `cancelling`; the run becomes
/// `cancelled` a moment later. Cancelling twice is fine; a finished run
/// can't be cancelled (409).
pub async fn cancel(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
) -> ApiResult<Json<Run>> {
    run_uuid(&run_id)?;
    let run = state
        .orchestrator
        .clone()
        .cancel_run(opb::CancelRunRequest { caller: user.caller(), run_id })
        .await?
        .into_inner();
    Ok(Json(run.try_into()?))
}

/// Starts a new run of a finished run's errored tasks (errors, timeouts,
/// dead-lettered), with the same prompts, scorer and prices. 409 if the
/// run hasn't finished or has nothing to re-run.
pub async fn rerun_errors(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
) -> ApiResult<(StatusCode, Json<Run>)> {
    run_uuid(&run_id)?;
    let run = state
        .orchestrator
        .clone()
        .rerun_errors(opb::RerunErrorsRequest { caller: user.caller(), run_id })
        .await?
        .into_inner();
    Ok((StatusCode::CREATED, Json(run.try_into()?)))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RunsQuery {
    eval_id: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

pub async fn list(
    State(state): State<AppState>,
    user: AuthUser,
    QueryParams(q): QueryParams<RunsQuery>,
) -> ApiResult<Json<Page<Run>>> {
    let res = state
        .orchestrator
        .clone()
        .list_runs(opb::ListRunsRequest {
            caller: user.caller(),
            page: Some(pb::PageRequest { limit: q.limit.unwrap_or(0), cursor: q.cursor.unwrap_or_default() }),
            eval_id: q.eval_id.unwrap_or_default(),
        })
        .await?
        .into_inner();
    let runs = res.runs.into_iter().map(TryInto::try_into).collect::<Result<_, _>>()?;
    Ok(Json(Page::new(runs, res.next_cursor)))
}

pub async fn get(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
) -> ApiResult<Json<RunDetail>> {
    let d = state
        .orchestrator
        .clone()
        .get_run(opb::GetRunRequest { caller: user.caller(), run_id })
        .await?
        .into_inner();
    Ok(Json(d.try_into()?))
}

// ---------- results and live progress ----------

/// How long a live stream goes without an update before it re-reads the
/// snapshot itself, in case a Redis message was lost.
const RESYNC_AFTER: Duration = Duration::from_secs(5);
const KEEPALIVE: Duration = Duration::from_secs(15);

fn run_uuid(id: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(id).map_err(|_| ApiError::bad_request("run id must be a UUID"))
}

/// The Results service learns about a run a moment after it's created. A
/// `not_found` from it is checked against the Orchestrator, which knows
/// every run: if the caller may see the run, it simply has no results yet.
async fn pending_run(
    state: &AppState,
    caller: Option<pb::Caller>,
    run_id: &str,
    s: Status,
) -> ApiResult<opb::RunDetail> {
    if s.code() != Code::NotFound {
        return Err(s.into());
    }
    Ok(state
        .orchestrator
        .clone()
        .get_run(opb::GetRunRequest { caller, run_id: run_id.into() })
        .await?
        .into_inner())
}

async fn current_progress(
    state: &AppState,
    caller: Option<pb::Caller>,
    run_id: &str,
) -> ApiResult<RunProgress> {
    let req = rpb::GetRunProgressRequest { caller: caller.clone(), run_id: run_id.into() };
    match state.results.clone().get_run_progress(req).await {
        Ok(p) => Ok(p.into_inner().into()),
        Err(s) => Ok(RunProgress::pending(&pending_run(state, caller, run_id, s).await?)),
    }
}

/// Per-model aggregates: pass rate, mean score, p50/p95 latency, tokens, cost.
pub async fn summary(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
) -> ApiResult<Json<RunSummary>> {
    run_uuid(&run_id)?;
    let req = rpb::GetRunSummaryRequest { caller: user.caller(), run_id: run_id.clone() };
    let summary = match state.results.clone().get_run_summary(req).await {
        Ok(s) => s.into_inner().into(),
        Err(s) => RunSummary::pending(&pending_run(&state, user.caller(), &run_id, s).await?),
    };
    Ok(Json(summary))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ResultsQuery {
    model_id: Option<String>,
    outcome: Option<Outcome>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// Per-sample results in dataset order, filterable by model and outcome.
pub async fn results(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
    QueryParams(q): QueryParams<ResultsQuery>,
) -> ApiResult<Json<Page<TaskResult>>> {
    run_uuid(&run_id)?;
    let req = rpb::ListTaskResultsRequest {
        caller: user.caller(),
        run_id: run_id.clone(),
        page: Some(pb::PageRequest { limit: q.limit.unwrap_or(0), cursor: q.cursor.unwrap_or_default() }),
        provider_model_id: q.model_id.unwrap_or_default(),
        outcome: q.outcome.map_or(rpb::OutcomeFilter::All, Outcome::to_filter) as i32,
    };
    match state.results.clone().list_task_results(req).await {
        Ok(r) => {
            let r = r.into_inner();
            Ok(Json(Page::new(r.results.into_iter().map(Into::into).collect(), r.next_cursor)))
        }
        Err(s) => {
            pending_run(&state, user.caller(), &run_id, s).await?;
            Ok(Json(Page::new(Vec::new(), String::new())))
        }
    }
}

// ---------- comparing two runs ----------

/// Both runs, if the caller may see them and they can be compared: two
/// different runs of the same dataset version (samples are matched by id).
async fn comparable(
    state: &AppState,
    caller: Option<pb::Caller>,
    base: &str,
    candidate: &str,
) -> ApiResult<(Run, Run)> {
    run_uuid(base)?;
    run_uuid(candidate)?;
    if base == candidate {
        return Err(ApiError::bad_request("pick two different runs to compare"));
    }
    let get = |run_id: &str| {
        let mut orchestrator = state.orchestrator.clone();
        let req = opb::GetRunRequest { caller: caller.clone(), run_id: run_id.into() };
        async move { orchestrator.get_run(req).await }
    };
    let (b, c) = tokio::join!(get(base), get(candidate));
    let base: Run = b?.into_inner().run.ok_or_else(ApiError::internal)?.try_into()?;
    let candidate: Run = c?.into_inner().run.ok_or_else(ApiError::internal)?.try_into()?;
    if base.dataset_version_id != candidate.dataset_version_id {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "conflict",
            "these runs use different dataset versions; only runs of the same version can be compared, sample by sample",
        ));
    }
    Ok((base, candidate))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct CompareQuery {
    /// `base_model:candidate_model` pairs, comma-separated. Default: every
    /// model both runs share.
    pairs: Option<String>,
}

fn parse_pairs(s: Option<&str>) -> ApiResult<Vec<rpb::ModelPair>> {
    s.unwrap_or_default()
        .split(',')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (b, c) = p.split_once(':').ok_or_else(|| {
                ApiError::bad_request("pairs are base_model_id:candidate_model_id, comma-separated")
            })?;
            Ok(rpb::ModelPair { base_model_id: b.into(), candidate_model_id: c.into() })
        })
        .collect()
}

/// Two runs of the same dataset version, model by model: how many samples
/// regressed (passed, then failed), improved, errored or stayed the same.
pub async fn compare(
    State(state): State<AppState>,
    user: AuthUser,
    Path((base_id, candidate_id)): Path<(String, String)>,
    QueryParams(q): QueryParams<CompareQuery>,
) -> ApiResult<Json<RunComparison>> {
    let pairs = parse_pairs(q.pairs.as_deref())?;
    let (base, candidate) = comparable(&state, user.caller(), &base_id, &candidate_id).await?;
    let req = rpb::CompareRunsRequest {
        caller: user.caller(),
        base_run_id: base_id,
        candidate_run_id: candidate_id,
        pairs,
    };
    let comparison = match state.results.clone().compare_runs(req).await {
        Ok(c) => Some(c.into_inner()),
        // Both runs exist (the Orchestrator said so); the Results service
        // hasn't heard of one yet, so there's nothing to compare so far.
        Err(s) if s.code() == Code::NotFound => None,
        Err(s) => return Err(s.into()),
    };
    Ok(Json(RunComparison::new(base, candidate, comparison)))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ComparedSamplesQuery {
    base_model_id: String,
    candidate_model_id: String,
    change: Option<Change>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// The samples behind one pair's counts, biggest score change first.
pub async fn compared_samples(
    State(state): State<AppState>,
    user: AuthUser,
    Path((base_id, candidate_id)): Path<(String, String)>,
    QueryParams(q): QueryParams<ComparedSamplesQuery>,
) -> ApiResult<Json<Page<ComparedSample>>> {
    comparable(&state, user.caller(), &base_id, &candidate_id).await?;
    let req = rpb::ListComparedSamplesRequest {
        caller: user.caller(),
        base_run_id: base_id,
        candidate_run_id: candidate_id,
        base_model_id: q.base_model_id,
        candidate_model_id: q.candidate_model_id,
        change: q.change.map_or(rpb::Change::Unspecified, Change::to_proto) as i32,
        page: Some(pb::PageRequest { limit: q.limit.unwrap_or(0), cursor: q.cursor.unwrap_or_default() }),
    };
    match state.results.clone().list_compared_samples(req).await {
        Ok(r) => {
            let r = r.into_inner();
            let samples = r.samples.into_iter().map(TryInto::try_into).collect::<Result<_, _>>()?;
            Ok(Json(Page::new(samples, r.next_cursor)))
        }
        Err(s) if s.code() == Code::NotFound => Ok(Json(Page::new(Vec::new(), String::new()))),
        Err(s) => Err(s.into()),
    }
}

/// Live progress as Server-Sent Events: a `progress` event with the current
/// snapshot straight away, another whenever it changes, and a final `end`
/// event when the run is over, after which the stream closes. Browsers'
/// `EventSource` authenticates with the session cookie.
pub async fn events(
    State(state): State<AppState>,
    user: AuthUser,
    Path(run_id): Path<String>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let uuid = run_uuid(&run_id)?;
    // Join the fan-out before reading the snapshot, so nothing published
    // in between is missed.
    let subscription = state.progress.subscribe(prill_common::progress::channel(uuid)).await;
    let first = current_progress(&state, user.caller(), &run_id).await?;
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(follow(state, user.caller(), run_id, subscription, first, tx));
    Ok(Sse::new(ReceiverStream::new(rx).map(Ok)).keep_alive(KeepAlive::new().interval(KEEPALIVE)))
}

fn progress_event(p: &RunProgress) -> Event {
    Event::default().event("progress").json_data(p).unwrap_or_default()
}

/// Feeds one viewer until the run ends or the viewer goes away.
async fn follow(
    state: AppState,
    caller: Option<pb::Caller>,
    run_id: String,
    mut subscription: Option<Subscription>,
    mut seen: RunProgress,
    tx: mpsc::Sender<Event>,
) {
    if tx.send(progress_event(&seen)).await.is_err() {
        return;
    }
    while !seen.state.is_final() {
        let next = tokio::select! {
            () = tx.closed() => return,
            update = next_update(&mut subscription) => update,
            () = tokio::time::sleep(RESYNC_AFTER) => current_progress(&state, caller.clone(), &run_id).await.ok(),
        };
        if let Some(p) = next.filter(|p| p.supersedes(&seen)) {
            if tx.send(progress_event(&p)).await.is_err() {
                return;
            }
            seen = p;
        }
    }
    let end = Event::default().event("end").json_data(serde_json::json!({ "state": seen.state }));
    let _ = tx.send(end.unwrap_or_default()).await;
}

/// The next snapshot from Redis. Waits forever if there's no subscription
/// (the periodic resync still keeps the viewer current).
async fn next_update(subscription: &mut Option<Subscription>) -> Option<RunProgress> {
    let Some(sub) = subscription else { return std::future::pending().await };
    match sub.updates.recv().await {
        Ok(bytes) => rpb::RunProgress::decode(bytes).ok().map(Into::into),
        // Fell behind: the next message is newer anyway.
        Err(broadcast::error::RecvError::Lagged(_)) => None,
        Err(broadcast::error::RecvError::Closed) => std::future::pending().await,
    }
}
