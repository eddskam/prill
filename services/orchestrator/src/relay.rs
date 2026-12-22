//! Outbox relay: publishes pending tasks to Kafka and marks them queued once
//! the broker has acknowledged them. It also publishes run lifecycle events
//! (`eval.runs`) from the `run_events` outbox, ahead of each task batch, so a
//! run's `RunStarted` normally reaches consumers before its results do.
//!
//! Two kinds of row take a different route. A task the lease sweeper gave up
//! on goes to the dead-letter topic, together with a stand-in failure result
//! on `eval.results`. A `cancel` event becomes a `RunControl` marker on
//! `eval.results`, in the run's own partition, so that every consumer stops
//! counting the run's results at the same point.
//!
//! Tasks are taken fairly across runs: each run has at most `window` tasks
//! queued at a time, and a batch takes runs' oldest tasks in turn (see
//! [`repo::claim_pending_tasks`]). Finished tasks wake the relay to refill.
//!
//! Each task is published inside the trace of the request that created its
//! run, so one trace follows a run from `POST /runs` to its results. Only
//! the first [`TRACED_TASKS_PER_RUN`] or so join it; later tasks each start
//! a trace of their own with a link back, which keeps a 30,000-task run from
//! becoming one trace too large to open.
//!
//! A batch is claimed with `FOR UPDATE SKIP LOCKED` and stays locked while
//! it is published, so a second relay never sends the same batch. A crash
//! after Kafka acknowledged a task but before it was marked queued means the
//! task is published again later: delivery is at-least-once, and results
//! are recorded idempotently.

use std::sync::Arc;
use std::time::Duration;

use prill_common::telemetry;
use prill_messaging::rdkafka::producer::{DeliveryFuture, FutureProducer};
use prill_proto::events::v1 as ev;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use crate::flags::CancelFlags;
use crate::model;
use crate::repo::{self, JudgeModel, OutboxRow, RunEventRow};

/// `worker_id` on the results the Orchestrator writes itself.
pub const ORCHESTRATOR_WORKER_ID: &str = "orchestrator";

/// About how many of a run's tasks join the run's own trace: whole samples
/// (every model's task for them), counted from the first.
pub const TRACED_TASKS_PER_RUN: i64 = 200;

/// Whether the task for `sample_ordinal` sits inside its run's trace (as
/// opposed to a trace of its own that links to it).
pub fn joins_run_trace(sample_ordinal: i32, model_count: i32) -> bool {
    i64::from(sample_ordinal) * i64::from(model_count.max(1)) < TRACED_TASKS_PER_RUN
}

/// The span a task is published in: a child of its run's trace, or a new
/// trace linked to it.
fn publish_span(row: &OutboxRow, topic: &str) -> tracing::Span {
    let span = tracing::info_span!(
        "publish task",
        otel.name = %format!("{topic} publish"),
        otel.kind = "producer",
        messaging.system = "kafka",
        messaging.destination.name = %topic,
        prill.run_id = %row.run_id,
        prill.task_id = %row.id,
        prill.attempt = row.attempt,
        trace_id = tracing::field::Empty,
    );
    if let Some(tp) = &row.trace_parent {
        if joins_run_trace(row.sample_ordinal, row.model_count) {
            telemetry::set_parent(&span, tp);
        } else {
            telemetry::add_link(&span, tp);
        }
    }
    span
}

pub struct Relay {
    pub pool: PgPool,
    pub producer: FutureProducer,
    pub topic: String,
    pub runs_topic: String,
    pub results_topic: String,
    pub dlq_topic: String,
    pub flags: Arc<CancelFlags>,
    pub batch: i64,
    /// Most tasks one run may have queued (sent, unfinished) at once.
    pub window: i64,
    pub poll_interval: Duration,
    pub wakeup: Arc<Notify>,
}

impl Relay {
    pub async fn run(self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            if let Err(e) = self.publish_run_events().await {
                tracing::error!(error = %e, "run event relay failed; retrying");
            }
            match self.publish_batch().await {
                // A full batch suggests more are waiting: go again at once.
                Ok(n) if n as i64 >= self.batch => continue,
                Ok(_) => {}
                Err(e) => tracing::error!(error = %e, "outbox relay failed; retrying"),
            }
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = self.wakeup.notified() => {}
                () = tokio::time::sleep(self.poll_interval) => {}
            }
        }
    }

    /// Publishes one batch; returns how many tasks Kafka acknowledged.
    pub async fn publish_batch(&self) -> sqlx::Result<usize> {
        let mut tx = self.pool.begin().await?;
        let rows = repo::claim_pending_tasks(&mut tx, self.batch, self.window).await?;
        if rows.is_empty() {
            tx.commit().await?;
            return Ok(0);
        }

        let mut in_flight = Vec::with_capacity(rows.len());
        for row in &rows {
            // The messages carry this span's trace context to the Workers.
            let span = publish_span(row, &self.topic);
            match span.in_scope(|| self.send(row)) {
                Ok(deliveries) => in_flight.push((row.id, deliveries)),
                Err(e) => tracing::warn!(task_id = %row.id, error = %e, "could not enqueue task"),
            }
        }
        // A row counts as sent only once every message for it is acknowledged.
        let outcomes = futures::future::join_all(in_flight.into_iter().map(|(id, deliveries)| async move {
            let acks =
                futures::future::join_all(deliveries.into_iter().map(prill_messaging::delivered)).await;
            (id, acks.into_iter().collect::<Result<(), _>>())
        }))
        .await;

        let mut acked: Vec<Uuid> = Vec::with_capacity(outcomes.len());
        for (id, outcome) in outcomes {
            match outcome {
                Ok(()) => acked.push(id),
                Err(e) => tracing::warn!(task_id = %id, error = %e, "task not acknowledged; will retry"),
            }
        }
        repo::mark_queued(&mut tx, &acked).await?;
        tx.commit().await?;
        if !acked.is_empty() {
            tracing::debug!(published = acked.len(), "tasks queued");
            metrics::counter!("prill_tasks_published_total").increment(acked.len() as u64);
        }
        Ok(acked.len())
    }

    /// Enqueues the messages for one outbox row: the task itself, or, for a
    /// task given up on, its dead letter and a stand-in failure result.
    fn send(&self, row: &OutboxRow) -> prill_messaging::Result<Vec<DeliveryFuture>> {
        let task = to_event(row);
        let key = row.id.to_string();
        let Some(reason) = &row.dead_letter_reason else {
            let d = prill_messaging::publish(
                &self.producer,
                &self.topic,
                &key,
                prill_messaging::EVAL_TASK_TYPE,
                &task,
            )?;
            return Ok(vec![d]);
        };
        tracing::warn!(task_id = %row.id, run_id = %row.run_id, attempts = row.attempt, %reason, "dead-lettering task");
        metrics::counter!("prill_tasks_dead_lettered_total").increment(1);
        let attempts = row.attempt.to_string();
        let letter = prill_messaging::publish_with_headers(
            &self.producer,
            &self.dlq_topic,
            &key,
            prill_messaging::EVAL_TASK_TYPE,
            &task,
            &[
                (prill_messaging::DLQ_REASON_HEADER, reason),
                (prill_messaging::DLQ_ATTEMPTS_HEADER, &attempts),
            ],
        )?;
        let result = dead_letter_result(&task, reason);
        let stand_in = prill_messaging::publish(
            &self.producer,
            &self.results_topic,
            &task.run_id,
            prill_messaging::EVAL_RESULT_TYPE,
            &result,
        )?;
        Ok(vec![letter, stand_in])
    }
}

/// The failure result the Orchestrator writes for a task it gave up on.
/// It travels on `eval.results` like any other result, so it is counted
/// only if no real result got there first, by the Orchestrator and the
/// Results service alike.
pub fn dead_letter_result(task: &ev::EvalTask, reason: &str) -> ev::EvalResult {
    let now = chrono::Utc::now().timestamp_millis();
    ev::EvalResult {
        task_id: task.task_id.clone(),
        run_id: task.run_id.clone(),
        attempt: task.attempt,
        provider_model_id: task.model.as_ref().map(|m| m.provider_model_id.clone()).unwrap_or_default(),
        sample_id: task.sample_id.clone(),
        worker_id: ORCHESTRATOR_WORKER_ID.into(),
        started_at_ms: now,
        finished_at_ms: now,
        outcome: Some(ev::eval_result::Outcome::Failure(ev::TaskFailure {
            kind: ev::FailureKind::DeadLettered as i32,
            message: reason.to_owned(),
            provider_calls: 0,
        })),
        prompt: task.prompt.clone(),
        expected: task.expected.clone(),
        sample_ordinal: task.sample_ordinal,
    }
}

impl Relay {
    /// Publishes one batch of run events; returns how many Kafka acknowledged.
    pub async fn publish_run_events(&self) -> sqlx::Result<usize> {
        let mut tx = self.pool.begin().await?;
        let rows = repo::claim_run_events(&mut tx, self.batch).await?;
        if rows.is_empty() {
            tx.commit().await?;
            return Ok(0);
        }
        let mut in_flight = Vec::with_capacity(rows.len());
        for row in &rows {
            let Some((outgoing, trace_parent)) = run_event(&mut tx, row).await? else {
                tracing::warn!(run_id = %row.run_id, kind = %row.kind, "run event has nothing to describe; dropping");
                in_flight.push((row.id, None));
                continue;
            };
            let key = row.run_id.to_string();
            let span = tracing::info_span!(
                "publish run event",
                otel.kind = "producer",
                messaging.system = "kafka",
                prill.run_id = %row.run_id,
                prill.event = %row.kind,
            );
            if let Some(tp) = &trace_parent {
                telemetry::set_parent(&span, tp);
            }
            let _entered = span.enter();
            let sent = match &outgoing {
                Outgoing::Lifecycle(event) => prill_messaging::publish(
                    &self.producer,
                    &self.runs_topic,
                    &key,
                    prill_messaging::RUN_EVENT_TYPE,
                    event.as_ref(),
                ),
                Outgoing::Control(control) => {
                    // Workers stop picking up the run's tasks; the marker
                    // below is what actually closes the run.
                    self.flags.set_cancelled(row.run_id).instrument(span.clone()).await;
                    prill_messaging::publish(
                        &self.producer,
                        &self.results_topic,
                        &key,
                        prill_messaging::RUN_CONTROL_TYPE,
                        control,
                    )
                }
            };
            drop(_entered);
            match sent {
                Ok(delivery) => in_flight.push((row.id, Some(delivery))),
                Err(e) => tracing::warn!(run_id = %row.run_id, error = %e, "could not enqueue run event"),
            }
        }
        // Events are awaited in order so that, should one fail, no later
        // event for the same run is marked published ahead of it.
        let mut acked = Vec::with_capacity(in_flight.len());
        for (id, delivery) in in_flight {
            match delivery {
                None => acked.push(id),
                Some(d) => match prill_messaging::delivered(d).await {
                    Ok(()) => acked.push(id),
                    Err(e) => {
                        tracing::warn!(event_id = id, error = %e, "run event not acknowledged; will retry");
                        break;
                    }
                },
            }
        }
        repo::mark_run_events_published(&mut tx, &acked).await?;
        tx.commit().await?;
        Ok(acked.len())
    }
}

enum Outgoing {
    /// For `eval.runs`.
    Lifecycle(Box<ev::RunEvent>),
    /// For `eval.results`, in-band with the run's results.
    Control(ev::RunControl),
}

/// Builds a run event from the run's rows, with the run's trace context.
/// Everything read is fixed by the time the event exists (models and
/// prices at creation; outcome at the end).
async fn run_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &RunEventRow,
) -> sqlx::Result<Option<(Outgoing, Option<String>)>> {
    let Some(run) = repo::get_run(&mut **tx, row.run_id, None).await? else {
        return Ok(None);
    };
    let total_tasks = u32::try_from(run.total_tasks).unwrap_or(0);
    if row.kind == "cancel" {
        let control = Outgoing::Control(ev::RunControl {
            run_id: run.id.to_string(),
            occurred_at_ms: row.created_at.timestamp_millis(),
            control: Some(ev::run_control::Control::Cancelled(ev::RunCancelled {})),
        });
        return Ok(Some((control, run.trace_parent)));
    }
    let event = match row.kind.as_str() {
        "started" => {
            let models = repo::run_model_info(&mut **tx, run.id).await?;
            let per_model = if run.model_count > 0 { run.total_tasks / run.model_count } else { 0 };
            ev::run_event::Event::Started(ev::RunStarted {
                owner_id: run.owner_id.to_string(),
                eval_id: run.eval_id.to_string(),
                eval_name: run.eval_name.clone(),
                eval_version: u32::try_from(run.eval_version).unwrap_or(0),
                dataset_name: run.dataset_name.clone(),
                total_tasks,
                models: models
                    .into_iter()
                    .map(|m| ev::RunModelInfo {
                        provider_model_id: m.provider_model_id.to_string(),
                        provider: model::provider_from_db(&m.provider) as i32,
                        model_name: m.model_name,
                        display_name: m.display_name,
                        price_in_micros_per_mtok: u64::try_from(m.price_in_micros_per_mtok).unwrap_or(0),
                        price_out_micros_per_mtok: u64::try_from(m.price_out_micros_per_mtok).unwrap_or(0),
                        total_tasks: u32::try_from(m.total.unwrap_or(per_model)).unwrap_or(0),
                    })
                    .collect(),
                created_at_ms: run.created_at.timestamp_millis(),
                judge: JudgeModel::from_row(&run).map(|j| ev::RunModelInfo {
                    provider_model_id: j.provider_model_id.to_string(),
                    provider: model::provider_from_db(&j.provider) as i32,
                    model_name: j.model_name,
                    display_name: j.display_name,
                    price_in_micros_per_mtok: u64::try_from(j.price_in_micros_per_mtok).unwrap_or(0),
                    price_out_micros_per_mtok: u64::try_from(j.price_out_micros_per_mtok).unwrap_or(0),
                    total_tasks: 0,
                }),
                expires_at_ms: run.expires_at.map_or(0, |t| t.timestamp_millis()),
            })
        }
        "finished" => {
            let outcome = match run.status.as_str() {
                "completed" => ev::RunOutcome::Completed,
                "failed" => ev::RunOutcome::Failed,
                "cancelled" => ev::RunOutcome::Cancelled,
                _ => return Ok(None),
            };
            ev::run_event::Event::Finished(ev::RunFinished {
                outcome: outcome as i32,
                failure_reason: run.failure_reason.clone().unwrap_or_default(),
                total_tasks,
            })
        }
        _ => return Ok(None),
    };
    let lifecycle = Outgoing::Lifecycle(Box::new(ev::RunEvent {
        run_id: run.id.to_string(),
        occurred_at_ms: row.created_at.timestamp_millis(),
        event: Some(event),
    }));
    Ok(Some((lifecycle, run.trace_parent.clone())))
}

pub fn to_event(row: &OutboxRow) -> ev::EvalTask {
    ev::EvalTask {
        task_id: row.id.to_string(),
        run_id: row.run_id.to_string(),
        attempt: u32::try_from(row.attempt).unwrap_or(1),
        sample_id: row.sample_id.to_string(),
        sample_ordinal: u32::try_from(row.sample_ordinal).unwrap_or(0),
        model: Some(ev::TargetModel {
            provider_model_id: row.provider_model_id.to_string(),
            provider: model::provider_from_db(&row.provider) as i32,
            model_name: row.model_name.clone(),
            rpm_limit: limit(row.rpm_limit),
            tpm_limit: limit(row.tpm_limit),
        }),
        prompt: row.prompt.clone(),
        expected: row.expected.clone(),
        scorer: Some(ev::ScorerSpec {
            r#type: model::scorer_from_db(&row.scorer_type) as i32,
            config_json: row.scorer_config.to_string(),
            judge: row.judge.as_ref().and_then(|j| serde_json::from_value::<JudgeModel>(j.clone()).ok()).map(
                |j| ev::TargetModel {
                    provider_model_id: j.provider_model_id.to_string(),
                    provider: model::provider_from_db(&j.provider) as i32,
                    model_name: j.model_name,
                    rpm_limit: limit(j.rpm_limit),
                    tpm_limit: limit(j.tpm_limit),
                },
            ),
        }),
        max_output_tokens: u32::try_from(row.max_output_tokens).unwrap_or(1024),
        created_at_ms: row.created_at.timestamp_millis(),
    }
}

fn limit(n: i32) -> u32 {
    u32::try_from(n).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::joins_run_trace;

    #[test]
    fn only_a_runs_first_two_hundred_or_so_tasks_join_its_trace() {
        // One model: samples 0..199 join.
        assert!(joins_run_trace(0, 1));
        assert!(joins_run_trace(199, 1));
        assert!(!joins_run_trace(200, 1));
        // Four models: 50 whole samples, 200 tasks.
        assert!(joins_run_trace(49, 4));
        assert!(!joins_run_trace(50, 4));
        // A bad model count never divides by zero or joins everything.
        assert!(!joins_run_trace(500, 0));
    }
}
