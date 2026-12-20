//! Consumes `eval.results` and records each task's outcome, and the
//! `RunControl` markers that travel with them.
//!
//! An offset is stored only after the outcome is committed to Postgres, so
//! a crash replays results rather than losing them; replays are harmless
//! because recording an outcome is idempotent.
//!
//! The Results service reads the same partitions in the same order, so a
//! cancellation marker splits a run's results at the same point for both:
//! what came before it counts, what came after doesn't.

use std::sync::Arc;
use std::time::Duration;

use prill_messaging::rdkafka::Message as _;
use prill_messaging::rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use prill_messaging::rdkafka::message::BorrowedMessage;
use prill_proto::events::v1 as ev;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use crate::repo::{self, Recorded, TaskOutcome};

const MAX_ERROR_CHARS: usize = 2_000;

pub struct ResultsConsumer {
    pub pool: PgPool,
    pub consumer: StreamConsumer,
    /// A finished task opens a slot in its run's window: the relay refills.
    pub relay_wakeup: Arc<Notify>,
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
                    let span = prill_messaging::consume_span(&m, "advance task");
                    if self.handle(&m, &shutdown).instrument(span).await
                        && let Err(e) = self.consumer.store_offset_from_message(&m)
                    {
                        tracing::warn!(error = %e, "could not store result offset");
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

    /// Returns whether the message is done with (recorded, or skipped as
    /// unusable). `false` only when shutting down mid-retry: the offset is
    /// then not stored and the result is replayed after restart.
    async fn handle(&self, m: &BorrowedMessage<'_>, shutdown: &CancellationToken) -> bool {
        if prill_messaging::event_type(m).as_deref() == Some(prill_messaging::RUN_CONTROL_TYPE) {
            return self.handle_control(m, shutdown).await;
        }
        let result: ev::EvalResult = match prill_messaging::decode(m, prill_messaging::EVAL_RESULT_TYPE) {
            Ok(r) => r,
            Err(e) => {
                // Poison message: skip it (a dead-letter topic comes later).
                tracing::warn!(partition = m.partition(), offset = m.offset(), error = %e, "skipping unreadable result");
                return true;
            }
        };
        let Ok(task_id) = Uuid::parse_str(&result.task_id) else {
            tracing::warn!(task_id = %result.task_id, "skipping result with a malformed task id");
            return true;
        };
        let (succeeded, kind, message) = match &result.outcome {
            Some(ev::eval_result::Outcome::Success(_)) => (true, None, None),
            Some(ev::eval_result::Outcome::Failure(f)) => {
                let kind = ev::FailureKind::try_from(f.kind).unwrap_or(ev::FailureKind::Unspecified);
                (false, Some(failure_kind(kind)), Some(clip(&f.message)))
            }
            None => {
                tracing::warn!(%task_id, "skipping result without an outcome");
                return true;
            }
        };
        let outcome = TaskOutcome { task_id, succeeded, error_kind: kind, error_message: message.as_deref() };

        // Database trouble is retried, never skipped: skipping loses a result.
        loop {
            match repo::record_outcome(&self.pool, &outcome).await {
                Ok(Recorded::Applied { run_completed }) => {
                    self.relay_wakeup.notify_one();
                    if run_completed {
                        tracing::info!(run_id = %result.run_id, "run completed");
                    }
                    return true;
                }
                Ok(Recorded::Duplicate) => {
                    match repo::task_exists(&self.pool, task_id).await {
                        Ok(false) => tracing::warn!(%task_id, "result for an unknown task; skipping"),
                        _ => tracing::debug!(%task_id, "duplicate result ignored"),
                    }
                    return true;
                }
                Err(e) => {
                    tracing::error!(%task_id, error = %e, "could not record result; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }
}

impl ResultsConsumer {
    async fn handle_control(&self, m: &BorrowedMessage<'_>, shutdown: &CancellationToken) -> bool {
        let control: ev::RunControl = match prill_messaging::decode(m, prill_messaging::RUN_CONTROL_TYPE) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(partition = m.partition(), offset = m.offset(), error = %e, "skipping unreadable control message");
                return true;
            }
        };
        let Ok(run_id) = Uuid::parse_str(&control.run_id) else {
            tracing::warn!(run_id = %control.run_id, "skipping control message with a malformed run id");
            return true;
        };
        let Some(ev::run_control::Control::Cancelled(_)) = control.control else {
            tracing::warn!(%run_id, "skipping control message of an unknown kind");
            return true;
        };
        loop {
            match repo::apply_cancel(&self.pool, run_id).await {
                Ok(Some(cancelled)) => {
                    tracing::info!(%run_id, cancelled, "run cancelled");
                    return true;
                }
                Ok(None) => {
                    tracing::debug!(%run_id, "cancellation already applied");
                    return true;
                }
                Err(e) => {
                    tracing::error!(%run_id, error = %e, "could not apply cancellation; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }
}

fn failure_kind(k: ev::FailureKind) -> &'static str {
    match k {
        ev::FailureKind::ProviderError => "provider_error",
        ev::FailureKind::RateLimited => "rate_limited",
        ev::FailureKind::Timeout => "timeout",
        ev::FailureKind::InvalidRequest => "invalid_request",
        ev::FailureKind::ScorerError => "scorer_error",
        ev::FailureKind::DeadLettered => repo::DEAD_LETTERED,
        ev::FailureKind::Refused => "refused",
        ev::FailureKind::NoAnswer => "no_answer",
        ev::FailureKind::Unspecified => "unknown",
    }
}

fn clip(s: &str) -> String {
    s.chars().take(MAX_ERROR_CHARS).collect()
}
