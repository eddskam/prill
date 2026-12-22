//! gRPC handlers.

use std::collections::HashSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use prill_common::{cursor, id, telemetry};
use prill_evalkit::scorer;
use prill_proto::catalog::v1 as cat;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use prill_proto::orchestrator::v1 as pb;
use prill_proto::orchestrator::v1::orchestrator_service_server::OrchestratorService;
use sqlx::PgPool;
use tokio::sync::Notify;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::config::Limits;
use crate::error::{OrchError, Result};
use crate::model::{self, Caller, RunStatus};
use crate::repo::{self, NewRun, NewRunModel, RunModelRow, RunRow};

pub const MAX_MODELS_PER_RUN: usize = 10;
pub const DEFAULT_MAX_OUTPUT_TOKENS: u32 = 1024;
pub const MAX_OUTPUT_TOKENS: u32 = 32_768;

#[derive(Clone)]
pub struct OrchestratorGrpc {
    pool: PgPool,
    catalog: CatalogServiceClient<telemetry::TracedChannel>,
    /// Wakes the expander as soon as a run is recorded.
    expand_wakeup: Arc<Notify>,
    /// Wakes the outbox relay when there is something to send at once.
    relay_wakeup: Arc<Notify>,
    limits: Limits,
}

impl OrchestratorGrpc {
    pub fn new(
        pool: PgPool,
        catalog: CatalogServiceClient<telemetry::TracedChannel>,
        expand_wakeup: Arc<Notify>,
        relay_wakeup: Arc<Notify>,
    ) -> Self {
        Self { pool, catalog, expand_wakeup, relay_wakeup, limits: Limits::default() }
    }

    /// Caps what members may start (see [`Limits`]).
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Refuses a member's new run once they have started too many today, or
    /// while too many are unfinished. Soft caps: two runs started at the same
    /// instant may both get in.
    async fn check_run_count(&self, caller: Caller) -> Result<()> {
        if caller.role == model::Role::Admin {
            return Ok(());
        }
        if let Some(max) = self.limits.max_runs_per_user_per_day
            && repo::runs_in_last_day(&self.pool, caller.user_id).await? >= i64::from(max)
        {
            return Err(OrchError::FailedPrecondition(format!(
                "you have started {max} runs in the last 24 hours, the most this server allows"
            )));
        }
        let Some(max) = self.limits.max_active_runs_per_user else { return Ok(()) };
        let active = repo::unfinished_runs_of(&self.pool, caller.user_id).await?;
        if active >= i64::from(max) {
            return Err(OrchError::FailedPrecondition(format!(
                "you have {active} runs in progress, the most this server allows; \
                 wait for one to finish, or cancel one"
            )));
        }
        Ok(())
    }

    fn check_run_size(&self, caller: Caller, samples: u32, models: usize) -> Result<()> {
        let Some(max) = self.limits.max_tasks_per_run else { return Ok(()) };
        let tasks = u64::from(samples) * models as u64;
        if caller.role != model::Role::Admin && tasks > u64::from(max) {
            return Err(OrchError::invalid(format!(
                "this run would have {tasks} tasks ({samples} samples × {models} models); \
                 this server allows at most {max} per run"
            )));
        }
        Ok(())
    }

    async fn create_run(&self, r: pb::CreateRunRequest) -> Result<pb::Run> {
        let caller = Caller::from_proto(r.caller)?;
        let eval_id = id::parse_id("eval_id", &r.eval_id)?;
        let model_ids = parse_model_ids(&r.provider_model_ids)?;
        let max_output_tokens = match r.max_output_tokens {
            0 => DEFAULT_MAX_OUTPUT_TOKENS,
            n if n > MAX_OUTPUT_TOKENS => {
                return Err(OrchError::invalid(format!(
                    "max_output_tokens must be at most {MAX_OUTPUT_TOKENS}"
                )));
            }
            n => n,
        };

        self.check_run_count(caller).await?;

        // The Catalog checks the caller may read the eval (and its dataset).
        let snapshot = self
            .catalog
            .clone()
            .get_eval_snapshot(cat::GetEvalSnapshotRequest {
                caller: Some(caller.to_proto()),
                eval_id: eval_id.to_string(),
                version: r.eval_version,
            })
            .await
            .map_err(OrchError::Catalog)?
            .into_inner();
        let incomplete = || OrchError::Catalog(Status::internal("incomplete eval snapshot"));
        let eval = snapshot.eval.ok_or_else(incomplete)?;
        let version = snapshot.eval_version.ok_or_else(incomplete)?;
        let dataset = snapshot.dataset_version.ok_or_else(incomplete)?;
        self.check_run_size(caller, dataset.sample_count, model_ids.len())?;

        let scorer_type =
            cat::ScorerType::try_from(version.scorer_type).unwrap_or(cat::ScorerType::Unspecified);
        let (scorer_db, kind) = model::scorer_to_db(scorer_type).ok_or_else(incomplete)?;
        let scorer = scorer::Config::parse(kind, &version.scorer_config_json)
            .map_err(|e| OrchError::FailedPrecondition(format!("the eval's scorer config can't run: {e}")))?;
        // The judge is fixed now, like the models: name, limits and price.
        let judge = match &scorer {
            scorer::Config::LlmJudge(c) => {
                let judge =
                    self.runnable_model(caller, c.judge_provider_model_id).await.map_err(|e| match e {
                        OrchError::FailedPrecondition(m) => {
                            OrchError::FailedPrecondition(format!("judge: {m}"))
                        }
                        other => other,
                    })?;
                Some(serde_json::to_value(judge.into_judge()).expect("a judge serializes"))
            }
            _ => None,
        };
        let scorer_config = scorer.to_json();

        let mut models = Vec::with_capacity(model_ids.len());
        for model_id in &model_ids {
            models.push(self.runnable_model(caller, *model_id).await?);
        }

        // The relay publishes the tasks later; this is how they find this trace.
        let trace_parent = telemetry::traceparent();
        let row = repo::insert_run(
            &self.pool,
            &NewRun {
                id: id::new_id(),
                owner_id: caller.user_id,
                owner_role: caller.role.as_str(),
                eval_id,
                eval_name: &eval.name,
                eval_version: i32::try_from(version.version).map_err(|_| incomplete())?,
                eval_version_id: id::parse_id("eval_version.id", &version.id)?,
                dataset_version_id: id::parse_id("dataset_version.id", &dataset.id)?,
                dataset_name: &snapshot.dataset_name,
                prompt_template: &version.prompt_template,
                scorer_type: scorer_db,
                scorer_config: &scorer_config,
                max_output_tokens: max_output_tokens as i32,
                sample_count: i32::try_from(dataset.sample_count).map_err(|_| incomplete())?,
                judge: judge.as_ref(),
                trace_parent: trace_parent.as_deref(),
                expires_at: caller.expires_at,
            },
            &models,
        )
        .await?;
        tracing::info!(run_id = %row.id, eval_id = %eval_id, models = models.len(), "run created");
        self.expand_wakeup.notify_one();
        Ok(run_to_proto(&row))
    }

    /// Looks a model up in the Catalog and checks the caller can run it today.
    async fn runnable_model(&self, caller: Caller, model_id: Uuid) -> Result<NewRunModel> {
        let m = self
            .catalog
            .clone()
            .get_provider_model(cat::GetProviderModelRequest { id: model_id.to_string() })
            .await
            .map_err(OrchError::Catalog)?
            .into_inner();
        if !m.enabled {
            return Err(OrchError::FailedPrecondition(format!("model {} is disabled", m.display_name)));
        }
        let provider = cat::Provider::try_from(m.provider).unwrap_or(cat::Provider::Unspecified);
        let Some(provider) = model::provider_to_db(provider) else {
            return Err(OrchError::FailedPrecondition(format!("model {} has no provider", m.display_name)));
        };
        // Anyone can become a guest, so guests never spend real money, even
        // on a server that has provider keys.
        if caller.is_guest() && provider != "mock" {
            return Err(OrchError::FailedPrecondition(format!(
                "guests can only run the mock models, not {}",
                m.display_name
            )));
        }
        Ok(NewRunModel {
            provider_model_id: model_id,
            provider,
            model_name: m.model_name,
            display_name: m.display_name,
            rpm_limit: i32::try_from(m.rpm_limit).unwrap_or(i32::MAX),
            tpm_limit: i32::try_from(m.tpm_limit).unwrap_or(i32::MAX),
            price_in_micros_per_mtok: i64::try_from(m.price_in_micros_per_mtok).unwrap_or(i64::MAX),
            price_out_micros_per_mtok: i64::try_from(m.price_out_micros_per_mtok).unwrap_or(i64::MAX),
        })
    }

    async fn get_run(&self, r: pb::GetRunRequest) -> Result<pb::RunDetail> {
        let caller = Caller::from_proto(r.caller)?;
        let run_id = id::parse_id("run_id", &r.run_id)?;
        let row = repo::get_run(&self.pool, run_id, caller.owner_filter())
            .await?
            .ok_or(OrchError::NotFound("run"))?;
        let models = repo::run_models(&self.pool, run_id).await?;
        let per_model = if row.model_count > 0 { row.total_tasks / row.model_count } else { 0 };
        Ok(pb::RunDetail {
            run: Some(run_to_proto(&row)),
            models: models.iter().map(|m| run_model_to_proto(m, m.total.unwrap_or(per_model))).collect(),
        })
    }

    async fn cancel_run(&self, r: pb::CancelRunRequest) -> Result<pb::Run> {
        let caller = Caller::from_proto(r.caller)?;
        let run_id = id::parse_id("run_id", &r.run_id)?;
        match repo::request_cancel(&self.pool, run_id, caller.owner_filter()).await? {
            repo::CancelRequest::Requested(row) => {
                tracing::info!(%run_id, "cancellation requested");
                self.relay_wakeup.notify_one();
                Ok(run_to_proto(&row))
            }
            repo::CancelRequest::AlreadyCancelled(row) => Ok(run_to_proto(&row)),
            repo::CancelRequest::Finished(row) => Err(OrchError::FailedPrecondition(format!(
                "the run has already {}; only unfinished runs can be cancelled",
                row.status
            ))),
            repo::CancelRequest::NotFound => Err(OrchError::NotFound("run")),
        }
    }

    async fn rerun_errors(&self, r: pb::RerunErrorsRequest) -> Result<pb::Run> {
        let caller = Caller::from_proto(r.caller)?;
        let run_id = id::parse_id("run_id", &r.run_id)?;
        let original = repo::get_run(&self.pool, run_id, caller.owner_filter())
            .await?
            .ok_or(OrchError::NotFound("run"))?;
        if !RunStatus::parse(&original.status).is_final() {
            return Err(OrchError::FailedPrecondition(
                "the run hasn't finished yet; re-run its errors once it has".into(),
            ));
        }
        let errored = repo::errored_tasks(&self.pool, run_id).await?;
        if errored.is_empty() {
            return Err(OrchError::FailedPrecondition("the run has no errored tasks to re-run".into()));
        }
        self.check_run_count(caller).await?;
        // Models must still be enabled; the run keeps the original's prices.
        let mut checked = HashSet::new();
        for t in &errored {
            if checked.insert(t.provider_model_id) {
                self.runnable_model(caller, t.provider_model_id).await?;
            }
        }
        if let Some(judge) = repo::JudgeModel::from_row(&original) {
            self.runnable_model(caller, judge.provider_model_id).await?;
        }
        let trace_parent = telemetry::traceparent();
        let row = repo::insert_rerun(
            &self.pool,
            id::new_id(),
            caller.user_id,
            &original,
            &errored,
            trace_parent.as_deref(),
            caller.expires_at,
        )
        .await?;
        tracing::info!(run_id = %row.id, retry_of = %run_id, tasks = errored.len(), "re-run created");
        self.relay_wakeup.notify_one();
        Ok(run_to_proto(&row))
    }

    async fn list_runs(&self, r: pb::ListRunsRequest) -> Result<pb::ListRunsResponse> {
        let caller = Caller::from_proto(r.caller)?;
        let page = r.page.unwrap_or_default();
        let limit = cursor::page_limit(page.limit);
        let before = match page.cursor.as_str() {
            "" => None,
            c => Some(id::parse_id("cursor", &cursor::decode(c)?)?),
        };
        let eval_id = match r.eval_id.as_str() {
            "" => None,
            e => Some(id::parse_id("eval_id", e)?),
        };
        let mut rows =
            repo::list_runs(&self.pool, caller.owner_filter(), eval_id, before, i64::from(limit) + 1).await?;
        let next_cursor = if rows.len() > limit as usize {
            rows.truncate(limit as usize);
            rows.last().map(|r| cursor::encode(&r.id.to_string())).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(pb::ListRunsResponse { runs: rows.iter().map(run_to_proto).collect(), next_cursor })
    }
}

fn parse_model_ids(raw: &[String]) -> Result<Vec<Uuid>> {
    if raw.is_empty() || raw.len() > MAX_MODELS_PER_RUN {
        return Err(OrchError::invalid(format!(
            "provider_model_ids must list 1 to {MAX_MODELS_PER_RUN} models"
        )));
    }
    let mut seen = HashSet::new();
    raw.iter()
        .map(|s| {
            let id = id::parse_id("provider_model_ids", s)?;
            if !seen.insert(id) {
                return Err(OrchError::invalid("provider_model_ids must be distinct"));
            }
            Ok(id)
        })
        .collect()
}

fn ms(t: DateTime<Utc>) -> i64 {
    t.timestamp_millis()
}

fn count(n: i32) -> u32 {
    u32::try_from(n).unwrap_or(0)
}

pub fn run_to_proto(r: &RunRow) -> pb::Run {
    pb::Run {
        id: r.id.to_string(),
        owner_id: r.owner_id.to_string(),
        eval_id: r.eval_id.to_string(),
        eval_name: r.eval_name.clone(),
        eval_version: count(r.eval_version),
        dataset_version_id: r.dataset_version_id.to_string(),
        dataset_name: r.dataset_name.clone(),
        status: RunStatus::parse(&r.status).to_proto() as i32,
        sample_count: count(r.sample_count),
        model_count: count(r.model_count),
        total_tasks: count(r.total_tasks),
        succeeded: count(r.succeeded),
        failed: count(r.failed),
        failure_reason: r.failure_reason.clone().unwrap_or_default(),
        created_at_ms: ms(r.created_at),
        started_at_ms: r.started_at.map(ms).unwrap_or(0),
        finished_at_ms: r.finished_at.map(ms).unwrap_or(0),
        cancelled: count(r.cancelled),
        retry_of: r.retry_of.map(|id| id.to_string()).unwrap_or_default(),
    }
}

fn run_model_to_proto(m: &RunModelRow, total: i32) -> pb::RunModel {
    pb::RunModel {
        provider_model_id: m.provider_model_id.to_string(),
        provider: model::provider_from_db(&m.provider) as i32,
        model_name: m.model_name.clone(),
        display_name: m.display_name.clone(),
        total: count(total),
        succeeded: count(m.succeeded),
        failed: count(m.failed),
    }
}

#[tonic::async_trait]
impl OrchestratorService for OrchestratorGrpc {
    async fn create_run(
        &self,
        req: Request<pb::CreateRunRequest>,
    ) -> std::result::Result<Response<pb::Run>, Status> {
        Ok(Response::new(OrchestratorGrpc::create_run(self, req.into_inner()).await?))
    }

    async fn get_run(
        &self,
        req: Request<pb::GetRunRequest>,
    ) -> std::result::Result<Response<pb::RunDetail>, Status> {
        Ok(Response::new(OrchestratorGrpc::get_run(self, req.into_inner()).await?))
    }

    async fn list_runs(
        &self,
        req: Request<pb::ListRunsRequest>,
    ) -> std::result::Result<Response<pb::ListRunsResponse>, Status> {
        Ok(Response::new(OrchestratorGrpc::list_runs(self, req.into_inner()).await?))
    }

    async fn cancel_run(
        &self,
        req: Request<pb::CancelRunRequest>,
    ) -> std::result::Result<Response<pb::Run>, Status> {
        Ok(Response::new(OrchestratorGrpc::cancel_run(self, req.into_inner()).await?))
    }

    async fn rerun_errors(
        &self,
        req: Request<pb::RerunErrorsRequest>,
    ) -> std::result::Result<Response<pb::Run>, Status> {
        Ok(Response::new(OrchestratorGrpc::rerun_errors(self, req.into_inner()).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_ids_must_be_present_distinct_and_capped() {
        let a = Uuid::now_v7().to_string();
        let b = Uuid::now_v7().to_string();
        assert_eq!(parse_model_ids(&[a.clone(), b]).unwrap().len(), 2);
        assert!(parse_model_ids(&[]).is_err());
        assert!(parse_model_ids(&[a.clone(), a.clone()]).is_err());
        assert!(parse_model_ids(&["nope".into()]).is_err());
        let many: Vec<String> = (0..11).map(|_| Uuid::now_v7().to_string()).collect();
        assert!(parse_model_ids(&many).is_err());
    }
}
