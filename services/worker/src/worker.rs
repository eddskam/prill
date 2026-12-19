//! The consume → claim → process → publish loop.
//!
//! Up to `concurrency` tasks run at once. A task's offset is stored only
//! after its result has been acknowledged by Kafka, and only up to the
//! oldest task still running (see `offsets`), so a crash at any point means
//! redelivery, never loss.
//!
//! Before running a task the worker claims it on `eval.leases`, and renews
//! the claim while it runs. Once claimed, the Orchestrator's lease sweeper
//! guarantees the task is retried if no result arrives. That is what lets
//! the worker move past a task without a result: one whose run was
//! cancelled (never claimed: the cancellation covers it), one delivered too
//! many times, or one that panicked.

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use futures::FutureExt as _;
use prill_common::telemetry;
use prill_messaging::rdkafka::Message as _;
use prill_messaging::rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use prill_messaging::rdkafka::producer::FutureProducer;
use prill_messaging::rdkafka::{Offset, TopicPartitionList};
use prill_messaging::{EVAL_RESULT_TYPE, TASK_CLAIM_TYPE};
use prill_proto::events::v1 as ev;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::config::Settings;
use crate::gate::{Decision, Gate};
use crate::limiter::{Hold, Limiter};
use crate::offsets::OffsetTracker;
use crate::pipeline::Pipeline;
use crate::provider::{Providers, RetryPolicy};

pub async fn run(settings: Settings, shutdown: CancellationToken) -> anyhow::Result<()> {
    let topics =
        [settings.topics.tasks.as_str(), settings.topics.results.as_str(), settings.topics.leases.as_str()];
    prill_messaging::ensure_topics(&settings.brokers, &topics, settings.partitions, Duration::from_secs(60))
        .await
        .context("creating Kafka topics")?;

    let retry = RetryPolicy { max_attempts: settings.provider_max_attempts, ..RetryPolicy::default() };
    let limiter = Arc::new(
        Limiter::new(settings.redis_url.as_deref(), settings.rate_period)
            .context("invalid WORKER_REDIS_URL")?,
    );
    let pipeline = Arc::new(Pipeline {
        providers: Providers::new(&settings.endpoints, settings.provider_timeout, retry, limiter)
            .context("building HTTP client")?,
        worker_id: settings.worker_id.clone(),
    });
    let consumer = Arc::new(prill_messaging::consumer(
        &settings.brokers,
        &settings.consumer_group,
        &settings.worker_id,
    )?);
    consumer.subscribe(&[&settings.topics.tasks]).context("subscribing to tasks")?;
    let producer = prill_messaging::producer(&settings.brokers, &settings.worker_id)?;
    let gate = Arc::new(
        Gate::new(settings.redis_url.as_deref(), settings.max_deliveries)
            .context("invalid WORKER_REDIS_URL")?,
    );
    let tracker = Arc::new(Mutex::new(OffsetTracker::default()));
    let slots = Arc::new(Semaphore::new(settings.concurrency));
    let mut running = JoinSet::new();
    tracing::info!(
        worker_id = %settings.worker_id,
        concurrency = settings.concurrency,
        providers = ?pipeline.providers,
        shared_rate_limits = settings.redis_url.is_some(),
        "worker started"
    );

    loop {
        // Wait for a free slot before reading, so Kafka holds the backlog.
        let permit = tokio::select! {
            () = shutdown.cancelled() => break,
            p = slots.clone().acquire_owned() => p.expect("semaphore is never closed"),
        };
        let msg = tokio::select! {
            () = shutdown.cancelled() => break,
            m = consumer.recv() => m,
        };
        let m = match msg {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = %e, "kafka receive error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let (topic, partition, offset) = (m.topic().to_owned(), m.partition(), m.offset());
        let task = prill_messaging::decode::<ev::EvalTask>(&m, prill_messaging::EVAL_TASK_TYPE);
        // The task joins the trace it was published in (its run's, mostly).
        let span = task_span(task.as_ref().ok(), prill_messaging::traceparent(&m).as_deref());
        drop(m);
        tracker.lock().expect("tracker lock").start(partition, offset);

        let ctx = TaskContext {
            pipeline: pipeline.clone(),
            producer: producer.clone(),
            gate: gate.clone(),
            results_topic: settings.topics.results.clone(),
            leases_topic: settings.topics.leases.clone(),
            worker_id: settings.worker_id.clone(),
            heartbeat_interval: settings.heartbeat_interval,
            max_hold: settings.max_hold,
            shutdown: shutdown.clone(),
        };
        let (consumer, tracker) = (consumer.clone(), tracker.clone());
        let task_future = async move {
            let _permit = permit;
            let done = match task {
                Ok(task) => ctx.handle(task).await,
                Err(e) => {
                    // Unreadable: there's no task ID to lease, retry or dead-letter, so skip it.
                    tracing::warn!(partition, offset, error = %e, "skipping unreadable task");
                    true
                }
            };
            if done {
                let commit = tracker.lock().expect("tracker lock").finish(partition, offset);
                if let Some(next) = commit {
                    store_offset(&consumer, &topic, partition, next);
                }
            }
        };
        let in_flight = metrics::gauge!("prill_worker_tasks_in_flight");
        in_flight.increment(1.0);
        running.spawn(async move {
            task_future.instrument(span).await;
            in_flight.decrement(1.0);
        });
        while let Some(r) = running.try_join_next() {
            if let Err(e) = r {
                tracing::error!(error = %e, "task panicked");
            }
        }
    }

    while running.try_join_next().is_some() {}
    tracing::info!(running = running.len(), "draining running tasks");
    if tokio::time::timeout(settings.drain_timeout, async { while running.join_next().await.is_some() {} })
        .await
        .is_err()
    {
        tracing::warn!(abandoned = running.len(), "drain timed out; abandoned tasks will be redelivered");
        running.abort_all();
    }
    let _ = consumer.commit_consumer_state(CommitMode::Sync);
    tracing::info!("worker stopped");
    Ok(())
}

struct TaskContext {
    pipeline: Arc<Pipeline>,
    producer: FutureProducer,
    gate: Arc<Gate>,
    results_topic: String,
    leases_topic: String,
    worker_id: String,
    heartbeat_interval: Duration,
    max_hold: Duration,
    shutdown: CancellationToken,
}

impl TaskContext {
    /// Claims the task, runs it and publishes its result. Returns `false` if
    /// shutdown interrupted publishing: the task's offset must then not be
    /// stored.
    async fn handle(&self, task: ev::EvalTask) -> bool {
        let decision = self.gate.check(&task).await;
        if decision == Decision::SkipCancelled {
            tracing::debug!(task_id = %task.task_id, run_id = %task.run_id, "run cancelled; skipping task");
            return true;
        }
        let claim = self.claim(&task, ev::ClaimKind::Started);
        if !self
            .publish_until_acked(&task.task_id, &self.leases_topic, &task.task_id, TASK_CLAIM_TYPE, &claim)
            .await
        {
            return false;
        }
        if let Decision::SkipOverDelivered(n) = decision {
            // Claimed but not run: the lease lapses and the Orchestrator
            // retries the task as its next attempt, or dead-letters it.
            tracing::warn!(task_id = %task.task_id, attempt = task.attempt, deliveries = n, "task delivered too many times; leaving it to the lease sweeper");
            return true;
        }
        let Some(result) = self.process_with_heartbeats(&task).await else {
            // It panicked. No result: the lease lapses and the task is retried.
            return true;
        };
        let outcome = outcome_label(&result);
        tracing::Span::current().record("prill.outcome", outcome);
        metrics::counter!("prill_worker_tasks_total", "outcome" => outcome).increment(1);
        self.publish_until_acked(
            &task.task_id,
            &self.results_topic,
            &result.run_id,
            EVAL_RESULT_TYPE,
            &result,
        )
        .await
    }

    /// Runs the task, renewing its lease every `heartbeat_interval` for up to
    /// `max_hold` past its last sign of progress (see [`Hold`]). `None` if
    /// the task panicked.
    async fn process_with_heartbeats(&self, task: &ev::EvalTask) -> Option<ev::EvalResult> {
        let hold = Hold::new();
        let work = AssertUnwindSafe(self.pipeline.process(task, &hold)).catch_unwind();
        tokio::pin!(work);
        let started = tokio::time::Instant::now();
        let mut beats = tokio::time::interval_at(started + self.heartbeat_interval, self.heartbeat_interval);
        loop {
            tokio::select! {
                done = &mut work => {
                    return match done {
                        Ok(result) => Some(result),
                        Err(panic) => {
                            let why = panic
                                .downcast_ref::<&str>()
                                .map(|s| (*s).to_owned())
                                .or_else(|| panic.downcast_ref::<String>().cloned())
                                .unwrap_or_default();
                            tracing::error!(task_id = %task.task_id, why, "task panicked; leaving it to the lease sweeper");
                            None
                        }
                    };
                }
                now = beats.tick() => {
                    if now.saturating_duration_since(hold.since()) < self.max_hold {
                        // Fire and forget: a lost heartbeat is covered by the next.
                        let beat = self.claim(task, ev::ClaimKind::Heartbeat);
                        let key = &task.task_id;
                        if let Err(e) = prill_messaging::publish(&self.producer, &self.leases_topic, key, TASK_CLAIM_TYPE, &beat) {
                            tracing::debug!(task_id = %task.task_id, error = %e, "heartbeat not sent");
                        }
                    }
                }
            }
        }
    }

    fn claim(&self, task: &ev::EvalTask, kind: ev::ClaimKind) -> ev::TaskClaim {
        ev::TaskClaim {
            task_id: task.task_id.clone(),
            run_id: task.run_id.clone(),
            attempt: task.attempt,
            worker_id: self.worker_id.clone(),
            kind: kind as i32,
            at_ms: now_ms(),
        }
    }

    /// Publishes, retrying with backoff until Kafka acknowledges. `false`
    /// only if shutdown came first. A claim is waited for too: only once
    /// Kafka has it is the task sure to be retried if this worker gives up.
    async fn publish_until_acked<M: prost::Message>(
        &self,
        task_id: &str,
        topic: &str,
        key: &str,
        kind: &'static str,
        message: &M,
    ) -> bool {
        let mut backoff = Duration::from_millis(200);
        loop {
            let outcome = match prill_messaging::publish(&self.producer, topic, key, kind, message) {
                Ok(delivery) => prill_messaging::delivered(delivery).await,
                Err(e) => Err(e),
            };
            match outcome {
                Ok(()) => return true,
                Err(e) => {
                    tracing::warn!(%task_id, topic, error = %e, "could not publish; retrying");
                    tokio::select! {
                        () = self.shutdown.cancelled() => return false,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        }
    }
}

/// The span one task runs in: a child of the span that published it.
fn task_span(task: Option<&ev::EvalTask>, parent: Option<&str>) -> tracing::Span {
    let span = tracing::info_span!(
        "eval task",
        otel.kind = "consumer",
        prill.run_id = tracing::field::Empty,
        prill.task_id = tracing::field::Empty,
        prill.attempt = tracing::field::Empty,
        prill.sample_ordinal = tracing::field::Empty,
        prill.outcome = tracing::field::Empty,
        trace_id = tracing::field::Empty,
    );
    if let Some(t) = task {
        span.record("prill.run_id", t.run_id.as_str());
        span.record("prill.task_id", t.task_id.as_str());
        span.record("prill.attempt", t.attempt);
        span.record("prill.sample_ordinal", t.sample_ordinal);
    }
    match parent {
        Some(tp) => telemetry::set_parent(&span, tp),
        None => telemetry::record_trace_id(&span),
    }
    span
}

/// `passed`, `failed` (scored, but wrong) or `errored` (never scored).
fn outcome_label(result: &ev::EvalResult) -> &'static str {
    match &result.outcome {
        Some(ev::eval_result::Outcome::Success(s)) if s.score.as_ref().is_some_and(|x| x.passed) => "passed",
        Some(ev::eval_result::Outcome::Success(_)) => "failed",
        _ => "errored",
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn store_offset(consumer: &StreamConsumer, topic: &str, partition: i32, next: i64) {
    let mut tpl = TopicPartitionList::new();
    if let Err(e) = tpl.add_partition_offset(topic, partition, Offset::Offset(next)) {
        tracing::warn!(error = %e, "bad offset");
        return;
    }
    // Fails harmlessly if a rebalance moved the partition elsewhere.
    if let Err(e) = consumer.store_offsets(&tpl) {
        tracing::debug!(partition, error = %e, "offset not stored");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(outcome: ev::eval_result::Outcome) -> ev::EvalResult {
        ev::EvalResult { outcome: Some(outcome), ..Default::default() }
    }

    #[test]
    fn outcomes_split_into_passed_failed_and_errored() {
        let scored = |passed| {
            result(ev::eval_result::Outcome::Success(ev::TaskSuccess {
                score: Some(ev::Score { passed, ..Default::default() }),
                ..Default::default()
            }))
        };
        assert_eq!(outcome_label(&scored(true)), "passed");
        assert_eq!(outcome_label(&scored(false)), "failed");
        assert_eq!(
            outcome_label(&result(ev::eval_result::Outcome::Failure(ev::TaskFailure::default()))),
            "errored"
        );
    }

    #[test]
    fn a_task_without_trace_context_still_gets_a_span_of_its_own() {
        // Untraced here (no subscriber): the span exists but is disabled.
        let span = task_span(None, None);
        assert!(telemetry::traceparent_of(&span).is_none());
    }
}
