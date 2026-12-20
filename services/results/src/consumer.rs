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

impl ResultsConsumer {
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            let msg = tokio::select! {
                () = shutdown.cancelled() => break,
                msg = self.consumer.recv() => msg,
            };
            match msg {
                Ok(m) => {
                    let span = prill_messaging::consume_span(&m, "record");
                    if self.handle(&m, &shutdown).instrument(span).await
                        && let Err(e) = self.consumer.store_offset_from_message(&m)
                    {
                        tracing::warn!(error = %e, "could not store offset");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "kafka receive error");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
        // Commit what was stored so a restart doesn't replay it.
        let _ = self.consumer.commit_consumer_state(CommitMode::Sync);
    }

    /// Returns whether the message is done with (applied, or skipped as
    /// unusable). `false` only when shutting down mid-retry.
    async fn handle(&self, m: &BorrowedMessage<'_>, shutdown: &CancellationToken) -> bool {
        let skip = |why: &str| {
            // Poison message: skip it (a dead-letter topic comes later).
            tracing::warn!(
                topic = m.topic(),
                partition = m.partition(),
                offset = m.offset(),
                why,
                "skipping message"
            );
            true
        };
        let result: ev::EvalResult;
        let run_event: ev::RunEvent;
        let change = if m.topic() == self.results_topic
            && prill_messaging::event_type(m).as_deref() == Some(prill_messaging::RUN_CONTROL_TYPE)
        {
            let control: ev::RunControl = match prill_messaging::decode(m, prill_messaging::RUN_CONTROL_TYPE)
            {
                Ok(c) => c,
                Err(e) => return skip(&e.to_string()),
            };
            match to_control(&control) {
                Ok(c) => c,
                Err(why) => return skip(why),
            }
        } else if m.topic() == self.results_topic {
            result = match prill_messaging::decode(m, prill_messaging::EVAL_RESULT_TYPE) {
                Ok(r) => r,
                Err(e) => return skip(&e.to_string()),
            };
            match to_result(&result) {
                Ok(r) => Change::Result(r),
                Err(why) => return skip(why),
            }
        } else if m.topic() == self.runs_topic {
            run_event = match prill_messaging::decode(m, prill_messaging::RUN_EVENT_TYPE) {
                Ok(e) => e,
                Err(e) => return skip(&e.to_string()),
            };
            match to_run_change(&run_event) {
                Ok(c) => c,
                Err(why) => return skip(why),
            }
        } else {
            return skip("unexpected topic");
        };

        // Database trouble is retried, never skipped: skipping loses data.
        loop {
            match self.apply(&change).await {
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
            Change::Result(r) => match repo::record_result(&self.pool, r).await? {
                Some(cost) => {
                    self.dirty.mark(r.run_id);
                    metrics::counter!("prill_results_recorded_total", "outcome" => r.outcome.to_owned())
                        .increment(1);
                    if cost.cost_micros > 0 {
                        metrics::counter!("prill_cost_micro_usd_total", "model" => cost.model, "role" => "model")
                            .increment(cost.cost_micros);
                    }
                    if cost.judge_cost_micros > 0 {
                        metrics::counter!("prill_cost_micro_usd_total", "model" => cost.judge, "role" => "judge")
                            .increment(cost.judge_cost_micros);
                    }
                }
                None => {
                    metrics::counter!("prill_results_ignored_total").increment(1);
                    tracing::debug!(task_id = %r.task_id, "duplicate result, or its run was cancelled; ignored");
                }
            },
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
