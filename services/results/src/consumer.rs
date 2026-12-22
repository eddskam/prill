//! Consumes `eval.results` and `eval.runs` in the Results service's own
//! consumer group. The Orchestrator reads `eval.results` too, in its group:
//! Kafka delivers every result to both.
//!
//! `eval.results` also carries the Orchestrator's `RunControl` markers. A
//! cancellation marker sits at one point among the run's results, the same
//! point for both consumers, so both agree on exactly which results count.
//!
//! An offset is stored only after the message's effect is committed to
//! Postgres, so a crash replays messages rather than losing them; replays
//! are harmless because applying either kind of message is idempotent.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use prill_messaging::rdkafka::Message as _;
use prill_messaging::rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use prill_messaging::rdkafka::message::BorrowedMessage;
use prill_proto::catalog::v1 as cat;
use prill_proto::events::v1 as ev;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use crate::model;
use crate::progress::Dirty;
use crate::repo::{self, NewResult, StartedJudge, StartedModel, StartedRun};

const MAX_ERROR_CHARS: usize = 2_000;

pub struct ResultsConsumer {
    pub pool: PgPool,
    pub consumer: StreamConsumer,
    pub results_topic: String,
    pub runs_topic: String,
    pub dirty: Arc<Dirty>,
}

/// What a message turned into, once checked.
enum Change<'a> {
    Result(NewResult<'a>),
    Started(StartedRun<'a>),
    Finished { run_id: Uuid, state: &'static str, reason: Option<&'a str>, total: i32, at: DateTime<Utc> },
    Cancelled { run_id: Uuid, at: DateTime<Utc> },
}

/// A message, decoded; borrowed from by its [`Change`].
enum Decoded {
    Result(ev::EvalResult),
    Run(ev::RunEvent),
    Control(ev::RunControl),
    /// Unusable: logged and skipped.
    Skip,
}

impl ResultsConsumer {
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            let batch = tokio::select! {
                () = shutdown.cancelled() => break,
                b = prill_messaging::recv_batch(&self.consumer, prill_messaging::MAX_BATCH, prill_messaging::BATCH_LINGER) => b,
            };
            let done = self.handle_batch(&batch, &shutdown).await;
            for m in &batch[..done] {
                if let Err(e) = self.consumer.store_offset_from_message(m) {
                    tracing::warn!(error = %e, "could not store offset");
                }
            }
            if done < batch.len() {
                break; // shutting down mid-retry
            }
        }
        // Commit what was stored so a restart doesn't replay it.
        let _ = self.consumer.commit_consumer_state(CommitMode::Sync);
    }

    /// Applies a batch in stream order and returns how many of its messages
    /// are done with (applied, or skipped as unusable): all of them, unless
    /// shutdown interrupts a retry. Consecutive results are written in one
    /// transaction; anything else (a run event, a cancellation marker) is
    /// applied on its own, after the results before it, so a marker still
    /// splits a run's results at exactly its place in the stream.
    async fn handle_batch(&self, batch: &[BorrowedMessage<'_>], shutdown: &CancellationToken) -> usize {
        // Each message keeps its own consumer span (joining the producer's
        // trace) until it is applied.
        let spans: Vec<_> = batch.iter().map(|m| prill_messaging::consume_span(m, "record")).collect();
        let decoded: Vec<Decoded> = batch.iter().map(|m| self.decode(m)).collect();
        let changes: Vec<Option<Change<'_>>> = decoded.iter().map(to_change).collect();

        let mut i = 0;
        while i < changes.len() {
            if !matches!(changes[i], Some(Change::Result(_))) {
                if let Some(change) = &changes[i]
                    && !self.apply_with_retry(change, shutdown).instrument(spans[i].clone()).await
                {
                    return i;
                }
                i += 1;
                continue;
            }
            // The run of results (and skipped messages) up to the next
            // control message or run event.
            let end = (i..changes.len())
                .find(|&j| {
                    matches!(
                        changes[j],
                        Some(Change::Started(_) | Change::Finished { .. } | Change::Cancelled { .. })
                    )
                })
                .unwrap_or(changes.len());
            let results: Vec<&NewResult<'_>> = changes[i..end]
                .iter()
                .filter_map(|c| match c {
                    Some(Change::Result(r)) => Some(r),
                    _ => None,
                })
                .collect();
            let span = tracing::info_span!("record results", results = results.len());
            if !self.record_with_retry(&results, shutdown).instrument(span).await {
                return i;
            }
            i = end;
        }
        changes.len()
    }

    fn decode(&self, m: &BorrowedMessage<'_>) -> Decoded {
        let skip = |why: &str| {
            // Poison message: skip it (a dead-letter topic comes later).
            tracing::warn!(
                topic = m.topic(),
                partition = m.partition(),
                offset = m.offset(),
                why,
                "skipping message"
            );
            Decoded::Skip
        };
        if m.topic() == self.results_topic
            && prill_messaging::event_type(m).as_deref() == Some(prill_messaging::RUN_CONTROL_TYPE)
        {
            match prill_messaging::decode(m, prill_messaging::RUN_CONTROL_TYPE) {
                Ok(c) => Decoded::Control(c),
                Err(e) => skip(&e.to_string()),
            }
        } else if m.topic() == self.results_topic {
            match prill_messaging::decode(m, prill_messaging::EVAL_RESULT_TYPE) {
                Ok(r) => Decoded::Result(r),
                Err(e) => skip(&e.to_string()),
            }
        } else if m.topic() == self.runs_topic {
            match prill_messaging::decode(m, prill_messaging::RUN_EVENT_TYPE) {
                Ok(e) => Decoded::Run(e),
                Err(e) => skip(&e.to_string()),
            }
        } else {
            skip("unexpected topic")
        }
    }

    /// Database trouble is retried, never skipped: skipping loses data.
    /// `false` only when shutting down mid-retry.
    async fn record_with_retry(&self, results: &[&NewResult<'_>], shutdown: &CancellationToken) -> bool {
        let owned: Vec<NewResult<'_>> = results.iter().map(|r| (*r).clone()).collect();
        loop {
            match repo::record_results(&self.pool, &owned).await {
                Ok(recorded) => {
                    for (r, cost) in owned.iter().zip(recorded) {
                        self.count(r, cost);
                    }
                    return true;
                }
                Err(e) => {
                    tracing::error!(error = %e, results = owned.len(), "could not record results; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }

    fn count(&self, r: &NewResult<'_>, cost: Option<repo::RecordedCost>) {
        let Some(cost) = cost else {
            metrics::counter!("prill_results_ignored_total").increment(1);
            tracing::debug!(task_id = %r.task_id, "duplicate result, or its run was cancelled; ignored");
            return;
        };
        self.dirty.mark(r.run_id);
        metrics::counter!("prill_results_recorded_total", "outcome" => r.outcome.to_owned()).increment(1);
        if cost.cost_micros > 0 {
            metrics::counter!("prill_cost_micro_usd_total", "model" => cost.model, "role" => "model")
                .increment(cost.cost_micros);
        }
        if cost.judge_cost_micros > 0 {
            metrics::counter!("prill_cost_micro_usd_total", "model" => cost.judge, "role" => "judge")
                .increment(cost.judge_cost_micros);
        }
    }

    async fn apply_with_retry(&self, change: &Change<'_>, shutdown: &CancellationToken) -> bool {
        loop {
            match self.apply(change).await {
                Ok(()) => return true,
                Err(e) => {
                    tracing::error!(error = %e, "could not apply message; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }

    async fn apply(&self, change: &Change<'_>) -> sqlx::Result<()> {
        match change {
            Change::Result(r) => {
                let recorded = repo::record_results(&self.pool, std::slice::from_ref(r)).await?;
                self.count(r, recorded.into_iter().next().flatten());
            }
            Change::Started(s) => {
                repo::apply_run_started(&self.pool, s).await?;
                self.dirty.mark(s.run_id);
            }
            Change::Cancelled { run_id, at } => {
                repo::apply_run_cancelled(&self.pool, *run_id, *at).await?;
                tracing::info!(%run_id, "run cancelled");
                self.dirty.mark_urgent(*run_id);
            }
            Change::Finished { run_id, state, reason, total, at } => {
                repo::apply_run_finished(&self.pool, *run_id, state, *reason, *total, *at).await?;
                tracing::info!(%run_id, state, "run finished");
                self.dirty.mark_urgent(*run_id);
            }
        }
        Ok(())
    }
}

/// What a decoded message means; `None` for one that is unusable (logged).
fn to_change(d: &Decoded) -> Option<Change<'_>> {
    let checked = match d {
        Decoded::Result(r) => to_result(r).map(Change::Result),
        Decoded::Run(e) => to_run_change(e),
        Decoded::Control(c) => to_control(c),
        Decoded::Skip => return None,
    };
    match checked {
        Ok(c) => Some(c),
        Err(why) => {
            tracing::warn!(why, "skipping message");
            None
        }
    }
}

fn uuid(s: &str) -> Result<Uuid, &'static str> {
    Uuid::parse_str(s).map_err(|_| "malformed id")
}

fn time(ms: i64) -> Option<DateTime<Utc>> {
    (ms > 0).then(|| DateTime::from_timestamp_millis(ms)).flatten()
}

fn int(v: u32) -> i32 {
    i32::try_from(v).unwrap_or(i32::MAX)
}

fn to_result(r: &ev::EvalResult) -> Result<NewResult<'_>, &'static str> {
    let mut new = NewResult {
        task_id: uuid(&r.task_id)?,
        run_id: uuid(&r.run_id)?,
        provider_model_id: uuid(&r.provider_model_id)?,
        sample_id: uuid(&r.sample_id)?,
        sample_ordinal: int(r.sample_ordinal),
        attempt: int(r.attempt.max(1)),
        worker_id: &r.worker_id,
        prompt: &r.prompt,
        expected: r.expected.as_deref(),
        outcome: "errored",
        output: None,
        score: None,
        score_detail: "",
        latency_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        provider_calls: 0,
        judge_input_tokens: 0,
        judge_output_tokens: 0,
        error_kind: None,
        error_message: None,
        finished_at: time(r.finished_at_ms),
    };
    match &r.outcome {
        Some(ev::eval_result::Outcome::Success(s)) => {
            let score = s.score.as_ref().ok_or("success without a score")?;
            let usage = s.usage.unwrap_or_default();
            new.outcome = if score.passed { "passed" } else { "failed" };
            new.output = Some(&s.output);
            new.score = Some(score.value);
            new.score_detail = &score.detail;
            new.latency_ms = Some(int(s.latency_ms));
            new.input_tokens = int(usage.input_tokens);
            new.output_tokens = int(usage.output_tokens);
            new.provider_calls = int(s.provider_calls);
            let judge = s.judge_usage.unwrap_or_default();
            new.judge_input_tokens = int(judge.input_tokens);
            new.judge_output_tokens = int(judge.output_tokens);
        }
        Some(ev::eval_result::Outcome::Failure(f)) => {
            let kind = ev::FailureKind::try_from(f.kind).unwrap_or(ev::FailureKind::Unspecified);
            new.error_kind = Some(model::failure_kind(kind));
            new.error_message = Some(clip(&f.message));
            new.provider_calls = int(f.provider_calls);
        }
        None => return Err("result without an outcome"),
    }
    Ok(new)
}

fn to_run_change(e: &ev::RunEvent) -> Result<Change<'_>, &'static str> {
    let run_id = uuid(&e.run_id)?;
    match &e.event {
        Some(ev::run_event::Event::Started(s)) => {
            // Events from before per-model totals existed split evenly.
            let even = if s.models.is_empty() { 0 } else { int(s.total_tasks) / s.models.len() as i32 };
            Ok(Change::Started(StartedRun {
                run_id,
                owner_id: uuid(&s.owner_id)?,
                eval_id: uuid(&s.eval_id)?,
                eval_name: &s.eval_name,
                eval_version: int(s.eval_version),
                dataset_name: &s.dataset_name,
                total_tasks: int(s.total_tasks),
                created_at: time(s.created_at_ms).unwrap_or_else(Utc::now),
                models: s
                    .models
                    .iter()
                    .map(|m| {
                        Ok(StartedModel {
                            total: if m.total_tasks > 0 { int(m.total_tasks) } else { even },
                            provider_model_id: uuid(&m.provider_model_id)?,
                            provider: model::provider_to_db(
                                cat::Provider::try_from(m.provider).unwrap_or(cat::Provider::Unspecified),
                            ),
                            model_name: &m.model_name,
                            display_name: &m.display_name,
                            price_in_micros_per_mtok: i64::try_from(m.price_in_micros_per_mtok)
                                .unwrap_or(i64::MAX),
                            price_out_micros_per_mtok: i64::try_from(m.price_out_micros_per_mtok)
                                .unwrap_or(i64::MAX),
                        })
                    })
                    .collect::<Result<_, &'static str>>()?,
                judge: s.judge.as_ref().map(|j| StartedJudge {
                    display_name: &j.display_name,
                    price_in_micros_per_mtok: i64::try_from(j.price_in_micros_per_mtok).unwrap_or(i64::MAX),
                    price_out_micros_per_mtok: i64::try_from(j.price_out_micros_per_mtok).unwrap_or(i64::MAX),
                }),
                expires_at: time(s.expires_at_ms),
            }))
        }
        Some(ev::run_event::Event::Finished(f)) => {
            let state = match ev::RunOutcome::try_from(f.outcome) {
                Ok(ev::RunOutcome::Completed) => "completed",
                Ok(ev::RunOutcome::Failed) => "failed",
                Ok(ev::RunOutcome::Cancelled) => "cancelled",
                _ => return Err("run finished without an outcome"),
            };
            Ok(Change::Finished {
                run_id,
                state,
                reason: (!f.failure_reason.is_empty()).then_some(f.failure_reason.as_str()),
                total: int(f.total_tasks),
                at: time(e.occurred_at_ms).unwrap_or_else(Utc::now),
            })
        }
        None => Err("run event without a body"),
    }
}

fn to_control(c: &ev::RunControl) -> Result<Change<'static>, &'static str> {
    let run_id = uuid(&c.run_id)?;
    match &c.control {
        Some(ev::run_control::Control::Cancelled(_)) => {
            Ok(Change::Cancelled { run_id, at: time(c.occurred_at_ms).unwrap_or_else(Utc::now) })
        }
        None => Err("control message without a body"),
    }
}

/// Error messages are clipped; they are for people, not machines.
fn clip(s: &str) -> &str {
    match s.char_indices().nth(MAX_ERROR_CHARS) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}
