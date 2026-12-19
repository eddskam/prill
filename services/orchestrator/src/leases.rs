//! Worker leases, and taking back tasks whose worker stopped making progress.
//!
//! Kafka already redelivers a task whose worker crashed (its offset was
//! never committed). Leases cover what Kafka can't see: a worker that is
//! alive and still in the consumer group but no longer working on a task
//! (a stuck call, a task that panicked, a message it keeps refusing).
//!
//! A worker claims a task on `eval.leases` when it starts it and renews the
//! claim with heartbeats while it runs. A task's lease starts with that
//! claim, not when the task is published, so tasks waiting in a Kafka
//! backlog are never mistaken for stuck ones. The sweeper publishes a task
//! whose lease ran out again as the next attempt, and after the last
//! attempt sends it to the dead-letter topic (through the outbox relay).

use std::sync::Arc;
use std::time::Duration;

use prill_messaging::rdkafka::Message as _;
use prill_messaging::rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use prill_proto::events::v1 as ev;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::repo;

/// Records claims from `eval.leases`.
pub struct LeaseConsumer {
    pub pool: PgPool,
    pub consumer: StreamConsumer,
    pub lease: Duration,
}

impl LeaseConsumer {
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            let msg = tokio::select! {
                () = shutdown.cancelled() => break,
                msg = self.consumer.recv() => msg,
            };
            match msg {
                Ok(m) => {
                    if self.handle(&m, &shutdown).await
                        && let Err(e) = self.consumer.store_offset_from_message(&m)
                    {
                        tracing::warn!(error = %e, "could not store lease offset");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "kafka receive error");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
        let _ = self.consumer.commit_consumer_state(CommitMode::Sync);
    }

    async fn handle(
        &self,
        m: &prill_messaging::rdkafka::message::BorrowedMessage<'_>,
        shutdown: &CancellationToken,
    ) -> bool {
        let claim: ev::TaskClaim = match prill_messaging::decode(m, prill_messaging::TASK_CLAIM_TYPE) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(partition = m.partition(), offset = m.offset(), error = %e, "skipping unreadable claim");
                return true;
            }
        };
        let Ok(task_id) = Uuid::parse_str(&claim.task_id) else {
            tracing::warn!(task_id = %claim.task_id, "skipping claim with a malformed task id");
            return true;
        };
        let started = match ev::ClaimKind::try_from(claim.kind) {
            Ok(ev::ClaimKind::Started) => true,
            Ok(ev::ClaimKind::Heartbeat) => false,
            _ => {
                tracing::warn!(%task_id, kind = claim.kind, "skipping claim of unknown kind");
                return true;
            }
        };
        let attempt = i32::try_from(claim.attempt).unwrap_or(i32::MAX);
        loop {
            match repo::record_claim(&self.pool, task_id, attempt, &claim.worker_id, started, self.lease)
                .await
            {
                Ok(changed) => {
                    if !changed {
                        // An earlier attempt, a finished task, or a heartbeat
                        // from a worker that lost the task to a redelivery.
                        tracing::debug!(%task_id, attempt, worker = %claim.worker_id, started, "claim ignored");
                    }
                    return true;
                }
                Err(e) => {
                    tracing::error!(%task_id, error = %e, "could not record claim; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return false,
                        () = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }
}

/// Periodically takes back tasks whose lease ran out.
pub struct Sweeper {
    pub pool: PgPool,
    pub interval: Duration,
    pub max_attempts: u32,
    pub batch: i64,
    pub relay_wakeup: Arc<Notify>,
}

impl Sweeper {
    pub async fn run(self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            match self.sweep_once().await {
                // A full batch suggests more are waiting: go again at once.
                Ok(n) if n as i64 >= self.batch => continue,
                Ok(_) => {}
                Err(e) => tracing::error!(error = %e, "lease sweep failed; retrying"),
            }
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = tokio::time::sleep(self.interval) => {}
            }
        }
    }

    /// One pass; returns how many tasks were taken back.
    pub async fn sweep_once(&self) -> sqlx::Result<usize> {
        let max_attempts = i32::try_from(self.max_attempts).unwrap_or(i32::MAX);
        let swept = repo::sweep_expired_leases(&self.pool, max_attempts, self.batch).await?;
        for t in &swept {
            if t.dead_lettered {
                tracing::warn!(task_id = %t.id, run_id = %t.run_id, attempts = t.attempt, "lease expired on the last attempt; dead-lettering");
            } else {
                tracing::warn!(task_id = %t.id, run_id = %t.run_id, next_attempt = t.attempt, "lease expired; retrying task");
            }
            let outcome = if t.dead_lettered { "dead_lettered" } else { "retried" };
            metrics::counter!("prill_leases_expired_total", "outcome" => outcome).increment(1);
        }
        if !swept.is_empty() {
            self.relay_wakeup.notify_one();
        }
        Ok(swept.len())
    }
}
