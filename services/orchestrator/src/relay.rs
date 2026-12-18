//! Outbox relay: publishes pending tasks to Kafka and marks them queued once
//! the broker has acknowledged them. It also publishes run lifecycle events
//! (`eval.runs`) from the `run_events` outbox, ahead of each task batch, so a
//! run's `RunStarted` normally reaches consumers before its results do.
//!
//! A batch is claimed with `FOR UPDATE SKIP LOCKED` and stays locked while
//! it is published, so a second relay never sends the same batch. A crash
//! after Kafka acknowledged a task but before it was marked queued means the
//! task is published again later: delivery is at-least-once, and results
//! are recorded idempotently.

use std::sync::Arc;
use std::time::Duration;

use crucible_messaging::rdkafka::producer::FutureProducer;
use crucible_proto::events::v1 as ev;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::model;
use crate::repo::{self, OutboxRow, RunEventRow};

pub struct Relay {
    pub pool: PgPool,
    pub producer: FutureProducer,
    pub topic: String,
    pub runs_topic: String,
    pub batch: i64,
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
        let rows = repo::claim_pending_tasks(&mut tx, self.batch).await?;
        if rows.is_empty() {
            tx.commit().await?;
            return Ok(0);
        }

        let mut in_flight = Vec::with_capacity(rows.len());
        for row in &rows {
            let event = to_event(row);
            match crucible_messaging::publish(
                &self.producer,
                &self.topic,
                &row.id.to_string(),
                crucible_messaging::EVAL_TASK_TYPE,
                &event,
            ) {
                Ok(delivery) => in_flight.push((row.id, delivery)),
                Err(e) => tracing::warn!(task_id = %row.id, error = %e, "could not enqueue task"),
            }
        }
        let outcomes = futures::future::join_all(
            in_flight.into_iter().map(|(id, d)| async move { (id, crucible_messaging::delivered(d).await) }),
        )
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
        }
        Ok(acked.len())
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
            let Some(event) = run_event(&mut tx, row).await? else {
                tracing::warn!(run_id = %row.run_id, kind = %row.kind, "run event has nothing to describe; dropping");
                in_flight.push((row.id, None));
                continue;
            };
            match crucible_messaging::publish(
                &self.producer,
                &self.runs_topic,
                &row.run_id.to_string(),
                crucible_messaging::RUN_EVENT_TYPE,
                &event,
            ) {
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
                Some(d) => match crucible_messaging::delivered(d).await {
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

/// Builds a run event from the run's rows. Everything read is fixed by the
/// time the event exists (models and prices at creation; outcome at the end).
async fn run_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &RunEventRow,
) -> sqlx::Result<Option<ev::RunEvent>> {
    let Some(run) = repo::get_run(&mut **tx, row.run_id, None).await? else {
        return Ok(None);
    };
    let total_tasks = u32::try_from(run.total_tasks).unwrap_or(0);
    let event = match row.kind.as_str() {
        "started" => {
            let models = repo::run_model_info(&mut **tx, run.id).await?;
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
                    })
                    .collect(),
                created_at_ms: run.created_at.timestamp_millis(),
            })
        }
        "finished" => {
            let outcome = match run.status.as_str() {
                "completed" => ev::RunOutcome::Completed,
                "failed" => ev::RunOutcome::Failed,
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
    Ok(Some(ev::RunEvent {
        run_id: run.id.to_string(),
        occurred_at_ms: row.created_at.timestamp_millis(),
        event: Some(event),
    }))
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
        }),
        prompt: row.prompt.clone(),
        expected: row.expected.clone(),
        scorer: Some(ev::ScorerSpec {
            r#type: model::scorer_from_db(&row.scorer_type) as i32,
            config_json: row.scorer_config.to_string(),
        }),
        max_output_tokens: u32::try_from(row.max_output_tokens).unwrap_or(1024),
        created_at_ms: row.created_at.timestamp_millis(),
    }
}
