//! The gRPC API: read-only views of what the consumer recorded.

use std::collections::HashMap;

use prill_common::{cursor, id};
use prill_proto::results::v1 as pb;
use prill_proto::results::v1::results_service_server::ResultsService;
use sqlx::PgPool;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::error::{Result, ResultsError};
use crate::model::{self, Caller};
use crate::progress;
use crate::repo::{self, ModelRow, ResultRow, RunRow};

#[derive(Clone)]
pub struct ResultsGrpc {
    pool: PgPool,
}

impl ResultsGrpc {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The run, if the caller may see it. Runs are private to their owner;
    /// admins see all.
    async fn visible_run(
        &self,
        caller: Option<prill_proto::catalog::v1::Caller>,
        run_id: &str,
    ) -> Result<RunRow> {
        let caller = Caller::from_proto(caller)?;
        let run_id = id::parse_id("run_id", run_id)?;
        repo::get_run(&self.pool, run_id, caller.owner_filter()).await?.ok_or(ResultsError::NotFound("run"))
    }

    async fn get_run_progress(&self, r: pb::GetRunProgressRequest) -> Result<pb::RunProgress> {
        let run = self.visible_run(r.caller, &r.run_id).await?;
        Ok(progress::snapshot(&self.pool, &run).await?)
    }

    async fn get_run_summary(&self, r: pb::GetRunSummaryRequest) -> Result<pb::RunSummary> {
        let run = self.visible_run(r.caller, &r.run_id).await?;
        let models = repo::run_models(&self.pool, run.id).await?;
        let throughput = repo::throughput(&self.pool, run.id).await?;
        let latencies: HashMap<Uuid, repo::LatencyRow> = repo::latency_percentiles(&self.pool, run.id)
            .await?
            .into_iter()
            .map(|l| (l.provider_model_id, l))
            .collect();
        let mut errors: HashMap<Uuid, Vec<pb::ErrorCount>> = HashMap::new();
        for e in repo::error_counts(&self.pool, run.id).await? {
            errors
                .entry(e.provider_model_id)
                .or_default()
                .push(pb::ErrorCount { kind: e.kind, count: u32::try_from(e.count).unwrap_or(u32::MAX) });
        }

        let judge = repo::run_judge(&self.pool, run.id).await?;
        let summaries: Vec<pb::ModelSummary> = models
            .iter()
            .map(|m| {
                summarise(
                    m,
                    latencies.get(&m.provider_model_id),
                    errors.remove(&m.provider_model_id),
                    judge.as_ref(),
                )
            })
            .collect();
        let judge_cost_micros: u64 = summaries.iter().map(|s| s.judge_cost_micros).sum();
        Ok(pb::RunSummary {
            progress: Some(progress::build(&run, &models, &throughput, chrono::Utc::now())),
            // Everything the run spent: its models' calls and its judge's.
            cost_micros: summaries
                .iter()
                .map(|s| s.cost_micros)
                .sum::<u64>()
                .saturating_add(judge_cost_micros),
            models: summaries,
            judge_cost_micros,
            judge_display_name: judge.and_then(|j| j.display_name).unwrap_or_default(),
        })
    }

    async fn list_task_results(&self, r: pb::ListTaskResultsRequest) -> Result<pb::ListTaskResultsResponse> {
        let run = self.visible_run(r.caller, &r.run_id).await?;
        let page = r.page.unwrap_or_default();
        let limit = cursor::page_limit(page.limit);
        let model = match r.provider_model_id.as_str() {
            "" => None,
            s => Some(id::parse_id("provider_model_id", s)?),
        };
        let outcome = match pb::OutcomeFilter::try_from(r.outcome) {
            Ok(pb::OutcomeFilter::All) => None,
            Ok(pb::OutcomeFilter::Passed) => Some("passed"),
            Ok(pb::OutcomeFilter::Failed) => Some("failed"),
            Ok(pb::OutcomeFilter::Errored) => Some("errored"),
            Err(_) => return Err(ResultsError::invalid("unknown outcome filter")),
        };
        let after = match page.cursor.as_str() {
            "" => None,
            c => Some(parse_key(&cursor::decode(c)?)?),
        };
        let mut rows =
            repo::list_results(&self.pool, run.id, model, outcome, after, i64::from(limit) + 1).await?;
        let next_cursor = if rows.len() > limit as usize {
            rows.truncate(limit as usize);
            rows.last().map(|l| cursor::encode(&format!("{}:{}", l.sample_ordinal, l.provider_model_id)))
        } else {
            None
        };
        Ok(pb::ListTaskResultsResponse {
            results: rows.into_iter().map(task_result).collect(),
            next_cursor: next_cursor.unwrap_or_default(),
        })
    }
}

fn parse_key(key: &str) -> Result<(i32, Uuid)> {
    let bad = || ResultsError::InvalidArgument("invalid pagination cursor".into());
    let (ordinal, model) = key.split_once(':').ok_or_else(bad)?;
    Ok((ordinal.parse().map_err(|_| bad())?, Uuid::parse_str(model).map_err(|_| bad())?))
}

/// Tokens times price per million tokens, in micro-USD (rounded down).
pub fn cost_micros(input_tokens: i64, output_tokens: i64, price_in: i64, price_out: i64) -> u64 {
    let part =
        |tokens: i64, price: i64| u128::try_from(tokens).unwrap_or(0) * u128::try_from(price).unwrap_or(0);
    u64::try_from((part(input_tokens, price_in) + part(output_tokens, price_out)) / 1_000_000)
        .unwrap_or(u64::MAX)
}

fn summarise(
    m: &ModelRow,
    latency: Option<&repo::LatencyRow>,
    errors: Option<Vec<pb::ErrorCount>>,
    judge: Option<&repo::JudgeRow>,
) -> pb::ModelSummary {
    let scored = m.passed + m.failed;
    let ms = |v: Option<i32>| v.and_then(|v| u32::try_from(v).ok());
    pb::ModelSummary {
        provider_model_id: m.provider_model_id.to_string(),
        provider: model::provider_from_db(m.provider.as_deref()) as i32,
        model_name: m.model_name.clone().unwrap_or_default(),
        display_name: progress::display_name(m),
        counts: Some(progress::counts(m.total.max(scored + m.errored), m.passed, m.failed, m.errored)),
        pass_rate: (scored > 0).then(|| f64::from(m.passed) / f64::from(scored)),
        mean_score: (scored > 0).then(|| m.score_sum / f64::from(scored)),
        latency_p50_ms: ms(latency.and_then(|l| l.p50)),
        latency_p95_ms: ms(latency.and_then(|l| l.p95)),
        input_tokens: u64::try_from(m.input_tokens).unwrap_or(0),
        output_tokens: u64::try_from(m.output_tokens).unwrap_or(0),
        cost_micros: cost_micros(
            m.input_tokens,
            m.output_tokens,
            m.price_in_micros_per_mtok,
            m.price_out_micros_per_mtok,
        ),
        errors: errors.unwrap_or_default(),
        // What judging this model's answers cost; not in `cost_micros`.
        judge_cost_micros: judge.map_or(0, |j| {
            cost_micros(
                m.judge_input_tokens,
                m.judge_output_tokens,
                j.price_in_micros_per_mtok,
                j.price_out_micros_per_mtok,
            )
        }),
    }
}

fn task_result(r: ResultRow) -> pb::TaskResult {
    let outcome = match r.outcome.as_str() {
        "passed" => pb::Outcome::Passed,
        "failed" => pb::Outcome::Failed,
        _ => pb::Outcome::Errored,
    };
    pb::TaskResult {
        task_id: r.task_id.to_string(),
        provider_model_id: r.provider_model_id.to_string(),
        sample_id: r.sample_id.to_string(),
        sample_ordinal: u32::try_from(r.sample_ordinal).unwrap_or(0),
        prompt: r.prompt,
        expected: r.expected,
        outcome: outcome as i32,
        output: r.output,
        score: r.score,
        score_detail: r.score_detail,
        latency_ms: r.latency_ms.and_then(|v| u32::try_from(v).ok()),
        input_tokens: u32::try_from(r.input_tokens).unwrap_or(0),
        output_tokens: u32::try_from(r.output_tokens).unwrap_or(0),
        error_kind: r.error_kind.unwrap_or_default(),
        error_message: r.error_message.unwrap_or_default(),
        attempt: u32::try_from(r.attempt).unwrap_or(1),
        worker_id: r.worker_id,
        finished_at_ms: r.finished_at.map_or(0, |t| t.timestamp_millis()),
    }
}

#[tonic::async_trait]
impl ResultsService for ResultsGrpc {
    async fn get_run_progress(
        &self,
        req: Request<pb::GetRunProgressRequest>,
    ) -> std::result::Result<Response<pb::RunProgress>, Status> {
        Ok(Response::new(self.get_run_progress(req.into_inner()).await?))
    }

    async fn get_run_summary(
        &self,
        req: Request<pb::GetRunSummaryRequest>,
    ) -> std::result::Result<Response<pb::RunSummary>, Status> {
        Ok(Response::new(self.get_run_summary(req.into_inner()).await?))
    }

    async fn list_task_results(
        &self,
        req: Request<pb::ListTaskResultsRequest>,
    ) -> std::result::Result<Response<pb::ListTaskResultsResponse>, Status> {
        Ok(Response::new(self.list_task_results(req.into_inner()).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cost_is_tokens_times_price_per_million() {
        // 1M input tokens at $3/MTok + 500k output tokens at $15/MTok = $10.50.
        assert_eq!(cost_micros(1_000_000, 500_000, 3_000_000, 15_000_000), 10_500_000);
        assert_eq!(cost_micros(123, 456, 0, 0), 0);
        // Rounds down to the micro-dollar.
        assert_eq!(cost_micros(1, 0, 999_999, 0), 0);
        // No overflow at absurd sizes.
        assert_eq!(
            cost_micros(i64::MAX, i64::MAX, 1, 1),
            u64::try_from((i64::MAX as u128 * 2) / 1_000_000).unwrap()
        );
    }

    #[test]
    fn cursor_keys_round_trip_and_reject_junk() {
        let id = Uuid::now_v7();
        assert_eq!(parse_key(&format!("7:{id}")).unwrap(), (7, id));
        assert!(parse_key("7").is_err());
        assert!(parse_key("x:y").is_err());
    }
}
