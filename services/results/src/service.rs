//! The gRPC API: read-only views of what the consumer recorded.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prill_common::{cursor, id};
use prill_proto::results::v1 as pb;
use prill_proto::results::v1::results_service_server::ResultsService;
use sqlx::PgPool;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::error::{Result, ResultsError};
use crate::model::{self, Caller};
use crate::progress;
use crate::repo::{self, ComparisonCounts, ModelRow, ResultRow, RunRow, Side};

#[derive(Clone)]
pub struct ResultsGrpc {
    pool: PgPool,
    /// The costly parts of finished runs' summaries, which can't change.
    settled: Arc<Mutex<HashMap<Uuid, Arc<Settled>>>>,
}

/// What a finished run's summary needs beyond its counters: computed once,
/// then kept. A run is settled once it completed with every result in, or
/// its cancellation marker was applied; nothing after that is counted.
struct Settled {
    throughput: repo::Throughput,
    latencies: HashMap<Uuid, repo::LatencyRow>,
    errors: HashMap<Uuid, Vec<pb::ErrorCount>>,
}

/// Settled runs kept in memory; past this the cache starts over.
const MAX_SETTLED: usize = 2_048;

impl ResultsGrpc {
    pub fn new(pool: PgPool) -> Self {
        Self { pool, settled: Arc::default() }
    }

    /// Throughput, latency percentiles and error counts: from the cache for
    /// a settled run, else from the database (and cached if now settled).
    async fn stats(&self, run: &RunRow, models: &[ModelRow]) -> Result<Arc<Settled>> {
        if let Some(s) = self.settled.lock().expect("settled cache poisoned").get(&run.id) {
            return Ok(Arc::clone(s));
        }
        let throughput = repo::throughput(&self.pool, run.id).await?;
        let latencies = repo::latency_percentiles(&self.pool, run.id)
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
        let stats = Arc::new(Settled { throughput, latencies, errors });
        let done: i32 = models.iter().map(|m| m.passed + m.failed + m.errored).sum();
        let settled =
            (run.state == "completed" && done >= run.total_tasks) || (run.state == "cancelled" && run.closed);
        if settled {
            let mut cache = self.settled.lock().expect("settled cache poisoned");
            if cache.len() >= MAX_SETTLED {
                cache.clear();
            }
            cache.insert(run.id, Arc::clone(&stats));
        }
        Ok(stats)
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
        let stats = self.stats(&run, &models).await?;

        let judge = repo::run_judge(&self.pool, run.id).await?;
        let summaries: Vec<pb::ModelSummary> = models
            .iter()
            .map(|m| {
                summarise(
                    m,
                    stats.latencies.get(&m.provider_model_id),
                    stats.errors.get(&m.provider_model_id).cloned(),
                    judge.as_ref(),
                )
            })
            .collect();
        let judge_cost_micros: u64 = summaries.iter().map(|s| s.judge_cost_micros).sum();
        Ok(pb::RunSummary {
            progress: Some(progress::build(&run, &models, &stats.throughput, chrono::Utc::now())),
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

/// At most this many model pairs in one comparison.
const MAX_PAIRS: usize = 16;

impl ResultsGrpc {
    /// Both runs, if the caller may see them, and not the same run.
    async fn visible_pair(
        &self,
        caller: Option<prill_proto::catalog::v1::Caller>,
        base: &str,
        candidate: &str,
    ) -> Result<(RunRow, RunRow)> {
        let base = self.visible_run(caller.clone(), base).await?;
        let candidate = self.visible_run(caller, candidate).await?;
        if base.id == candidate.id {
            return Err(ResultsError::invalid("can't compare a run with itself"));
        }
        Ok((base, candidate))
    }

    async fn compare_runs(&self, r: pb::CompareRunsRequest) -> Result<pb::RunComparison> {
        let (base, candidate) = self.visible_pair(r.caller, &r.base_run_id, &r.candidate_run_id).await?;
        let base_models = repo::run_models(&self.pool, base.id).await?;
        let candidate_models = repo::run_models(&self.pool, candidate.id).await?;
        let pairs = choose_pairs(&r.pairs, &base_models, &candidate_models)?;

        let mut compared = Vec::with_capacity(pairs.len());
        for (b, c) in pairs {
            let counts = repo::compare_counts(
                &self.pool,
                Side { run_id: base.id, model_id: b.provider_model_id },
                Side { run_id: candidate.id, model_id: c.provider_model_id },
            )
            .await?;
            compared.push(pair_comparison(b, c, &counts));
        }
        Ok(pb::RunComparison {
            base_run_id: base.id.to_string(),
            candidate_run_id: candidate.id.to_string(),
            base_models: base_models.iter().map(progress::model_progress).collect(),
            candidate_models: candidate_models.iter().map(progress::model_progress).collect(),
            pairs: compared,
        })
    }

    async fn list_compared_samples(
        &self,
        r: pb::ListComparedSamplesRequest,
    ) -> Result<pb::ListComparedSamplesResponse> {
        let (base, candidate) = self.visible_pair(r.caller, &r.base_run_id, &r.candidate_run_id).await?;
        let base = Side { run_id: base.id, model_id: id::parse_id("base_model_id", &r.base_model_id)? };
        let candidate = Side {
            run_id: candidate.id,
            model_id: id::parse_id("candidate_model_id", &r.candidate_model_id)?,
        };
        let change = match pb::Change::try_from(r.change) {
            Ok(pb::Change::Unspecified) => None,
            Ok(c) => Some(change_name(c)),
            Err(_) => return Err(ResultsError::invalid("unknown change filter")),
        };
        let page = r.page.unwrap_or_default();
        let limit = cursor::page_limit(page.limit);
        let after = match page.cursor.as_str() {
            "" => None,
            c => Some(parse_compare_key(&cursor::decode(c)?)?),
        };
        let mut rows =
            repo::compared_samples(&self.pool, base, candidate, change, after, i64::from(limit) + 1).await?;
        let next_cursor = if rows.len() > limit as usize {
            rows.truncate(limit as usize);
            rows.last().map(|l| cursor::encode(&format!("{}:{}", l.magnitude, l.sample_ordinal)))
        } else {
            None
        };

        let ids: Vec<Uuid> = rows.iter().map(|r| r.sample_id).collect();
        let mut base_results = by_sample(repo::results_for_samples(&self.pool, base, &ids).await?);
        let mut candidate_results = by_sample(repo::results_for_samples(&self.pool, candidate, &ids).await?);
        let samples = rows
            .into_iter()
            .map(|row| pb::ComparedSample {
                sample_id: row.sample_id.to_string(),
                sample_ordinal: u32::try_from(row.sample_ordinal).unwrap_or(0),
                change: change_from_name(&row.change) as i32,
                score_delta: row.score_delta,
                base: base_results.remove(&row.sample_id).map(task_result),
                candidate: candidate_results.remove(&row.sample_id).map(task_result),
            })
            .collect();
        Ok(pb::ListComparedSamplesResponse { samples, next_cursor: next_cursor.unwrap_or_default() })
    }
}

/// The pairs asked for, or else every model both runs share (in the base
/// run's order), each paired with itself.
fn choose_pairs<'a>(
    asked: &[pb::ModelPair],
    base: &'a [ModelRow],
    candidate: &'a [ModelRow],
) -> Result<Vec<(&'a ModelRow, &'a ModelRow)>> {
    let find = |models: &'a [ModelRow], field: &'static str, id: &str| -> Result<&'a ModelRow> {
        let id = id::parse_id(field, id)?;
        models
            .iter()
            .find(|m| m.provider_model_id == id)
            .ok_or_else(|| ResultsError::invalid(format!("{field} {id} isn't a model of that run")))
    };
    if asked.len() > MAX_PAIRS {
        return Err(ResultsError::invalid(format!("at most {MAX_PAIRS} model pairs")));
    }
    if asked.is_empty() {
        return Ok(base
            .iter()
            .filter_map(|b| {
                candidate.iter().find(|c| c.provider_model_id == b.provider_model_id).map(|c| (b, c))
            })
            .take(MAX_PAIRS)
            .collect());
    }
    asked
        .iter()
        .map(|p| {
            Ok((
                find(base, "base_model_id", &p.base_model_id)?,
                find(candidate, "candidate_model_id", &p.candidate_model_id)?,
            ))
        })
        .collect()
}

fn pair_comparison(b: &ModelRow, c: &ModelRow, n: &ComparisonCounts) -> pb::PairComparison {
    let count = |v: i64| u32::try_from(v).unwrap_or(u32::MAX);
    #[allow(clippy::cast_precision_loss)] // counts are far below 2^52
    let rate = |passed: i64, scored: i64| (scored > 0).then(|| passed as f64 / scored as f64);
    pb::PairComparison {
        base_model_id: b.provider_model_id.to_string(),
        base_display_name: progress::display_name(b),
        candidate_model_id: c.provider_model_id.to_string(),
        candidate_display_name: progress::display_name(c),
        compared: count(n.compared),
        regressed: count(n.regressed),
        improved: count(n.improved),
        errored: count(n.errored),
        unchanged: count(n.unchanged),
        only_in_base: count(n.only_in_base),
        only_in_candidate: count(n.only_in_candidate),
        base_pass_rate: rate(n.base_passed, n.base_scored),
        candidate_pass_rate: rate(n.candidate_passed, n.candidate_scored),
        mean_score_delta: n.mean_score_delta,
    }
}

fn change_name(c: pb::Change) -> &'static str {
    match c {
        pb::Change::Regressed => "regressed",
        pb::Change::Improved => "improved",
        pb::Change::Errored => "errored",
        pb::Change::Unchanged | pb::Change::Unspecified => "unchanged",
    }
}

fn change_from_name(s: &str) -> pb::Change {
    match s {
        "regressed" => pb::Change::Regressed,
        "improved" => pb::Change::Improved,
        "errored" => pb::Change::Errored,
        _ => pb::Change::Unchanged,
    }
}

fn by_sample(rows: Vec<ResultRow>) -> HashMap<Uuid, ResultRow> {
    rows.into_iter().map(|r| (r.sample_id, r)).collect()
}

fn parse_compare_key(key: &str) -> Result<(f64, i32)> {
    let bad = || ResultsError::InvalidArgument("invalid pagination cursor".into());
    let (magnitude, ordinal) = key.split_once(':').ok_or_else(bad)?;
    let magnitude: f64 = magnitude.parse().map_err(|_| bad())?;
    if !magnitude.is_finite() {
        return Err(bad());
    }
    Ok((magnitude, ordinal.parse().map_err(|_| bad())?))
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

    async fn compare_runs(
        &self,
        req: Request<pb::CompareRunsRequest>,
    ) -> std::result::Result<Response<pb::RunComparison>, Status> {
        Ok(Response::new(self.compare_runs(req.into_inner()).await?))
    }

    async fn list_compared_samples(
        &self,
        req: Request<pb::ListComparedSamplesRequest>,
    ) -> std::result::Result<Response<pb::ListComparedSamplesResponse>, Status> {
        Ok(Response::new(self.list_compared_samples(req.into_inner()).await?))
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
    fn comparison_cursor_keys_round_trip_exactly() {
        let magnitude = 0.1 + 0.2; // not exactly 0.3: the key must keep every bit
        assert_eq!(parse_compare_key(&format!("{magnitude}:12")).unwrap(), (magnitude, 12));
        assert_eq!(parse_compare_key("-1:3").unwrap(), (-1.0, 3));
        assert!(parse_compare_key("NaN:1").is_err());
        assert!(parse_compare_key("inf:1").is_err());
        assert!(parse_compare_key("0.5").is_err());
    }

    #[test]
    fn change_names_match_the_sql() {
        for c in [pb::Change::Regressed, pb::Change::Improved, pb::Change::Errored, pb::Change::Unchanged] {
            assert_eq!(change_from_name(change_name(c)), c);
        }
    }

    #[test]
    fn cursor_keys_round_trip_and_reject_junk() {
        let id = Uuid::now_v7();
        assert_eq!(parse_key(&format!("7:{id}")).unwrap(), (7, id));
        assert!(parse_key("7").is_err());
        assert!(parse_key("x:y").is_err());
    }
}
