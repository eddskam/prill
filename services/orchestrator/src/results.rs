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

/// A message, checked.
enum Item {
    Outcome {
        run_id: String,
        task_id: Uuid,
        succeeded: bool,
        kind: Option<&'static str>,
        message: Option<String>,
    },
    Cancel(Uuid),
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
                    tracing::warn!(error = %e, "could not store result offset");
                }
            }
            if done < batch.len() {
                break; // shutting down mid-retry
            }
        }
        // Commit what was stored so a restart doesn't replay it.
        let _ = self.consumer.commit_consumer_state(CommitMode::Sync);
    }

    /// Applies a batch in stream order; returns how many of its messages are
    /// done with (recorded, or skipped as unusable): all of them, unless
    /// shutdown interrupts a retry, in which case the rest is replayed after
    /// restart. Consecutive results are recorded in one transaction; a
    /// cancellation marker is applied on its own, after the results before
    /// it, so it still splits a run's results at exactly its place.
    async fn handle_batch(&self, batch: &[BorrowedMessage<'_>], shutdown: &CancellationToken) -> usize {
        let spans: Vec<_> = batch.iter().map(|m| prill_messaging::consume_span(m, "advance task")).collect();
        let items: Vec<Item> = batch.iter().map(check).collect();
        let mut i = 0;
        while i < items.len() {
            match &items[i] {
                Item::Skip => i += 1,
                Item::Cancel(run_id) => {
                    if !self.cancel(*run_id, shutdown).instrument(spans[i].clone()).await {
                        return i;
                    }
                    i += 1;
                }
                Item::Outcome { .. } => {
                    let end = (i..items.len())
                        .find(|&j| matches!(items[j], Item::Cancel(_)))
                        .unwrap_or(items.len());
                    let span = tracing::info_span!("record outcomes", results = end - i);
                    if !self.record(&items[i..end], shutdown).instrument(span).await {
                        return i;
                    }
                    i = end;
                }
            }
        }
        items.len()
    }

    /// Database trouble is retried, never skipped: skipping loses a result.
    /// `false` only when shutting down mid-retry.
    async fn record(&self, items: &[Item], shutdown: &CancellationToken) -> bool {
        let mut runs = Vec::new();
        let outcomes: Vec<TaskOutcome<'_>> = items
            .iter()
            .filter_map(|item| match item {
                Item::Outcome { run_id, task_id, succeeded, kind, message } => {
                    runs.push(run_id.as_str());
                    Some(TaskOutcome {
                        task_id: *task_id,
                        succeeded: *succeeded,
                        error_kind: *kind,
                        error_message: message.as_deref(),
                    })
                }
                _ => None,
            })
            .collect();
        loop {
            match repo::record_outcomes(&self.pool, &outcomes).await {
                Ok(recorded) => {
                    let mut applied = false;
                    for ((o, run_id), r) in outcomes.iter().zip(&runs).zip(recorded) {
                        match r {
                            Recorded::Applied { run_completed } => {
                                applied = true;
                                if run_completed {
                                    tracing::info!(%run_id, "run completed");
                                }
                            }
                            Recorded::Duplicate => match repo::task_exists(&self.pool, o.task_id).await {
                                Ok(false) => {
                                    tracing::warn!(task_id = %o.task_id, "result for an unknown task; skipping")
                                }
                                _ => tracing::debug!(task_id = %o.task_id, "duplicate result ignored"),
                            },
                        }
                    }
                    // Finished tasks open slots in their runs' windows: the relay refills.
                    if applied {
                        self.relay_wakeup.notify_one();
                    }
                    return true;
                }
                Err(e) => {
                    tracing::error!(results = outcomes.len(), error = %e, "could not record results; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }

    async fn cancel(&self, run_id: Uuid, shutdown: &CancellationToken) -> bool {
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

/// Decodes and checks a message; unusable ones are logged and skipped
/// (poison messages; a dead-letter topic comes later).
fn check(m: &BorrowedMessage<'_>) -> Item {
    if prill_messaging::event_type(m).as_deref() == Some(prill_messaging::RUN_CONTROL_TYPE) {
        let control: ev::RunControl = match prill_messaging::decode(m, prill_messaging::RUN_CONTROL_TYPE) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(partition = m.partition(), offset = m.offset(), error = %e, "skipping unreadable control message");
                return Item::Skip;
            }
        };
        let Ok(run_id) = Uuid::parse_str(&control.run_id) else {
            tracing::warn!(run_id = %control.run_id, "skipping control message with a malformed run id");
            return Item::Skip;
        };
        let Some(ev::run_control::Control::Cancelled(_)) = control.control else {
            tracing::warn!(%run_id, "skipping control message of an unknown kind");
            return Item::Skip;
        };
        return Item::Cancel(run_id);
    }
    let result: ev::EvalResult = match prill_messaging::decode(m, prill_messaging::EVAL_RESULT_TYPE) {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(partition = m.partition(), offset = m.offset(), error = %e, "skipping unreadable result");
            return Item::Skip;
        }
    };
    let Ok(task_id) = Uuid::parse_str(&result.task_id) else {
        tracing::warn!(task_id = %result.task_id, "skipping result with a malformed task id");
        return Item::Skip;
    };
    let (succeeded, kind, message) = match &result.outcome {
        Some(ev::eval_result::Outcome::Success(_)) => (true, None, None),
        Some(ev::eval_result::Outcome::Failure(f)) => {
            let kind = ev::FailureKind::try_from(f.kind).unwrap_or(ev::FailureKind::Unspecified);
            (false, Some(failure_kind(kind)), Some(clip(&f.message)))
        }
        None => {
            tracing::warn!(%task_id, "skipping result without an outcome");
            return Item::Skip;
        }
    };
    Item::Outcome { run_id: result.run_id, task_id, succeeded, kind, message }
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
