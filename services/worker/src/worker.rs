//! The consume → process → publish loop.
//!
//! Up to `concurrency` tasks run at once. A task's offset is stored only
//! after its result has been acknowledged by Kafka, and only up to the
//! oldest task still running (see `offsets`), so a crash at any point means
//! redelivery, never loss.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use crucible_messaging::rdkafka::Message as _;
use crucible_messaging::rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use crucible_messaging::rdkafka::producer::FutureProducer;
use crucible_messaging::rdkafka::{Offset, TopicPartitionList};
use crucible_proto::events::v1 as ev;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::config::Settings;
use crate::offsets::OffsetTracker;
use crate::pipeline::Pipeline;
use crate::provider::{MessagesClient, Providers, RetryPolicy};

pub async fn run(settings: Settings, shutdown: CancellationToken) -> anyhow::Result<()> {
    let topics = [settings.topics.tasks.as_str(), settings.topics.results.as_str()];
    crucible_messaging::ensure_topics(
        &settings.brokers,
        &topics,
        settings.partitions,
        Duration::from_secs(60),
    )
    .await
    .context("creating Kafka topics")?;

    let retry = RetryPolicy { max_attempts: settings.provider_max_attempts, ..RetryPolicy::default() };
    let pipeline = Arc::new(Pipeline {
        providers: Providers {
            mock: MessagesClient::mock(&settings.mock_llm_url, settings.provider_timeout, retry)
                .context("building HTTP client")?,
        },
        worker_id: settings.worker_id.clone(),
    });
    let consumer = Arc::new(crucible_messaging::consumer(
        &settings.brokers,
        &settings.consumer_group,
        &settings.worker_id,
    )?);
    consumer.subscribe(&[&settings.topics.tasks]).context("subscribing to tasks")?;
    let producer = crucible_messaging::producer(&settings.brokers, &settings.worker_id)?;
    let tracker = Arc::new(Mutex::new(OffsetTracker::default()));
    let slots = Arc::new(Semaphore::new(settings.concurrency));
    let mut running = JoinSet::new();
    tracing::info!(worker_id = %settings.worker_id, concurrency = settings.concurrency, "worker started");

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
        let task = crucible_messaging::decode::<ev::EvalTask>(&m, crucible_messaging::EVAL_TASK_TYPE);
        drop(m);
        tracker.lock().expect("tracker lock").start(partition, offset);

        let ctx = TaskContext {
            pipeline: pipeline.clone(),
            producer: producer.clone(),
            results_topic: settings.topics.results.clone(),
            shutdown: shutdown.clone(),
        };
        let (consumer, tracker) = (consumer.clone(), tracker.clone());
        running.spawn(async move {
            let _permit = permit;
            let done = match task {
                Ok(task) => ctx.handle(task).await,
                Err(e) => {
                    // Poison message: skip it (a dead-letter topic comes later).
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
    results_topic: String,
    shutdown: CancellationToken,
}

impl TaskContext {
    /// Runs the task and publishes its result. Returns `false` if shutdown
    /// interrupted publishing: the task's offset must then not be stored.
    async fn handle(&self, task: ev::EvalTask) -> bool {
        let result = self.pipeline.process(&task).await;
        let mut backoff = Duration::from_millis(200);
        loop {
            let sent = crucible_messaging::publish(
                &self.producer,
                &self.results_topic,
                &result.run_id,
                crucible_messaging::EVAL_RESULT_TYPE,
                &result,
            );
            let outcome = match sent {
                Ok(delivery) => crucible_messaging::delivered(delivery).await,
                Err(e) => Err(e),
            };
            match outcome {
                Ok(()) => return true,
                Err(e) => {
                    tracing::warn!(task_id = %task.task_id, error = %e, "could not publish result; retrying");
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
