//! Kafka plumbing shared by the Orchestrator, Workers and Results service: client settings,
//! topic setup, and a small protobuf envelope (payload plus `ce-type` and
//! `ce-specversion` headers, after CloudEvents' binary mode).
//!
//! Every message also carries the W3C `traceparent` of the span it was
//! published in, so a consumer's work joins the producer's trace (see
//! [`traceparent`]).
//!
//! Delivery is at-least-once everywhere: producers wait for every in-sync
//! replica (`acks=all`, idempotent), and consumers store an offset only after
//! the message has been fully handled.

use std::time::Duration;

use rdkafka::Message as _;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::StreamConsumer;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Header, Headers, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord};

pub use rdkafka;

/// Topic carrying `EvalTask`s, keyed by task id.
pub const TASKS_TOPIC: &str = "eval.tasks";
/// Topic carrying `EvalResult`s, keyed by run id.
pub const RESULTS_TOPIC: &str = "eval.results";
/// Topic carrying `RunEvent`s (run lifecycle), keyed by run id.
pub const RUNS_TOPIC: &str = "eval.runs";
/// Topic carrying `TaskClaim`s (worker leases), keyed by task id.
pub const LEASES_TOPIC: &str = "eval.leases";
/// Dead-letter topic: `EvalTask`s the Orchestrator gave up on, keyed by task
/// id, with the reason in the `prill-dlq-reason` header.
pub const DLQ_TOPIC: &str = "eval.dlq";
/// Partitions per topic: the ceiling on how many workers share the load.
pub const DEFAULT_PARTITIONS: i32 = 12;

/// Most messages a consumer takes into one batch: one database transaction.
pub const MAX_BATCH: usize = 500;
/// How long a consumer waits for more messages after the first one before
/// handling what it has: the most batching adds to a result's latency.
pub const BATCH_LINGER: Duration = Duration::from_millis(10);

pub const EVAL_TASK_TYPE: &str = "prill.events.v1.EvalTask";
pub const EVAL_RESULT_TYPE: &str = "prill.events.v1.EvalResult";
pub const RUN_EVENT_TYPE: &str = "prill.events.v1.RunEvent";
pub const RUN_CONTROL_TYPE: &str = "prill.events.v1.RunControl";
pub const TASK_CLAIM_TYPE: &str = "prill.events.v1.TaskClaim";

/// Header on dead-lettered tasks: why the Orchestrator gave up.
pub const DLQ_REASON_HEADER: &str = "prill-dlq-reason";
/// Header on dead-lettered tasks: how many attempts were made.
pub const DLQ_ATTEMPTS_HEADER: &str = "prill-dlq-attempts";

/// Header carrying the publisher's trace context.
pub const TRACEPARENT_HEADER: &str = prill_common::telemetry::TRACEPARENT;

const TYPE_HEADER: &str = "ce-type";
const VERSION_HEADER: &str = "ce-specversion";
const SCHEMA_VERSION: &str = "1";

/// Topic names, overridable so tests (or tenants) can use their own.
#[derive(Debug, Clone)]
pub struct Topics {
    pub tasks: String,
    pub results: String,
    pub runs: String,
    pub leases: String,
    pub dlq: String,
}

impl Default for Topics {
    fn default() -> Self {
        Topics {
            tasks: TASKS_TOPIC.into(),
            results: RESULTS_TOPIC.into(),
            runs: RUNS_TOPIC.into(),
            leases: LEASES_TOPIC.into(),
            dlq: DLQ_TOPIC.into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Kafka(#[from] KafkaError),
    #[error("delivery was cancelled (producer shut down)")]
    Cancelled,
    #[error("message has type {found:?}, expected {expected:?}")]
    WrongType { expected: &'static str, found: Option<String> },
    #[error("unsupported schema version {0:?}")]
    WrongVersion(Option<String>),
    #[error("empty payload")]
    EmptyPayload,
    #[error("payload does not decode: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("topic setup failed for {topic}: {code}")]
    TopicSetup { topic: String, code: RDKafkaErrorCode },
}

pub type Result<T> = std::result::Result<T, Error>;

/// A producer that won't lose or duplicate within a session: idempotent,
/// waits for all in-sync replicas, and retries internally.
pub fn producer(brokers: &str, client_id: &str) -> Result<FutureProducer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("client.id", client_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("compression.type", "lz4")
        .set("linger.ms", "5")
        .set("message.timeout.ms", "30000")
        .create()?)
}

/// A consumer whose offsets advance only when the caller stores them
/// (`enable.auto.offset.store=false`); stored offsets are committed in the
/// background every second.
pub fn consumer(brokers: &str, group: &str, client_id: &str) -> Result<StreamConsumer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("client.id", client_id)
        .set("enable.auto.commit", "true")
        .set("auto.commit.interval.ms", "1000")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "10000")
        .set("partition.assignment.strategy", "cooperative-sticky")
        .create()?)
}

/// Creates the topics if they don't exist. Retries while the broker is still
/// starting, up to `wait`.
pub async fn ensure_topics(brokers: &str, topics: &[&str], partitions: i32, wait: Duration) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", brokers).create()?;
    let new: Vec<NewTopic<'_>> =
        topics.iter().map(|t| NewTopic::new(t, partitions, TopicReplication::Fixed(1))).collect();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match admin.create_topics(new.iter(), &opts).await {
            Ok(results) => {
                for r in results {
                    match r {
                        Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                        Err((topic, code)) => return Err(Error::TopicSetup { topic, code }),
                    }
                }
                return Ok(());
            }
            Err(e) if tokio::time::Instant::now() < deadline => {
                tracing::info!(error = %e, "kafka not ready yet; retrying topic setup");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Serialises `event` and enqueues it. The returned future resolves once
/// the broker has acknowledged it (or delivery definitively failed).
pub fn publish<M: prost::Message>(
    producer: &FutureProducer,
    topic: &str,
    key: &str,
    event_type: &'static str,
    event: &M,
) -> Result<DeliveryFuture> {
    publish_with_headers(producer, topic, key, event_type, event, &[])
}

/// [`publish`], with extra headers (e.g. a dead-letter reason). The current
/// span's trace context goes along as a `traceparent` header.
pub fn publish_with_headers<M: prost::Message>(
    producer: &FutureProducer,
    topic: &str,
    key: &str,
    event_type: &'static str,
    event: &M,
    extra: &[(&str, &str)],
) -> Result<DeliveryFuture> {
    let payload = event.encode_to_vec();
    let mut headers = OwnedHeaders::new()
        .insert(Header { key: TYPE_HEADER, value: Some(event_type) })
        .insert(Header { key: VERSION_HEADER, value: Some(SCHEMA_VERSION) });
    for (key, value) in extra {
        headers = headers.insert(Header { key, value: Some(*value) });
    }
    if let Some(tp) = prill_common::telemetry::traceparent() {
        headers = headers.insert(Header { key: TRACEPARENT_HEADER, value: Some(&tp) });
    }
    let record = FutureRecord::to(topic).key(key).payload(&payload).headers(headers);
    producer.send_result(record).map_err(|(e, _)| Error::Kafka(e))
}

/// Waits for a [`publish`] to be acknowledged.
pub async fn delivered(fut: DeliveryFuture) -> Result<()> {
    match fut.await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => Err(Error::Kafka(e)),
        Err(_) => Err(Error::Cancelled),
    }
}

/// A header's value, if the message has it.
pub fn header(msg: &BorrowedMessage<'_>, name: &str) -> Option<String> {
    msg.headers().and_then(|h| {
        h.iter()
            .find(|x| x.key == name)
            .and_then(|x| x.value)
            .map(|v| String::from_utf8_lossy(v).into_owned())
    })
}

/// The trace context the message was published in, if it was traced: pass
/// it to `prill_common::telemetry::set_parent` to continue that trace.
pub fn traceparent(msg: &BorrowedMessage<'_>) -> Option<String> {
    header(msg, TRACEPARENT_HEADER)
}

/// The span for handling `msg`, as a child of the span it was published
/// in. Consumers continue traces but never start them: a message published
/// outside any trace gets no span.
pub fn consume_span(msg: &BorrowedMessage<'_>, operation: &str) -> tracing::Span {
    let Some(tp) = traceparent(msg) else {
        return tracing::Span::none();
    };
    let span = tracing::info_span!(
        "consume",
        otel.name = %format!("{} {operation}", msg.topic()),
        otel.kind = "consumer",
        messaging.system = "kafka",
        messaging.destination.name = %msg.topic(),
        messaging.kafka.partition = msg.partition(),
        messaging.kafka.offset = msg.offset(),
        trace_id = tracing::field::Empty,
    );
    prill_common::telemetry::set_parent(&span, &tp);
    span
}

/// The message's `ce-type`, for topics that carry more than one type.
pub fn event_type(msg: &BorrowedMessage<'_>) -> Option<String> {
    header(msg, TYPE_HEADER)
}

/// Decodes a message, checking its type and schema version headers first.
pub fn decode<M: prost::Message + Default>(msg: &BorrowedMessage<'_>, expected: &'static str) -> Result<M> {
    let header = |name: &str| header(msg, name);
    let found = header(TYPE_HEADER);
    if found.as_deref() != Some(expected) {
        return Err(Error::WrongType { expected, found });
    }
    let version = header(VERSION_HEADER);
    if version.as_deref() != Some(SCHEMA_VERSION) {
        return Err(Error::WrongVersion(version));
    }
    let payload = msg.payload().ok_or(Error::EmptyPayload)?;
    Ok(M::decode(payload)?)
}

/// Receives a batch: waits for one message, then takes whatever else arrives
/// within `linger`, up to `max` messages, in delivery order (so each
/// partition's messages stay in order). Empty after a receive error, which is
/// logged; the caller just asks again.
pub async fn recv_batch(consumer: &StreamConsumer, max: usize, linger: Duration) -> Vec<BorrowedMessage<'_>> {
    let first = match consumer.recv().await {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(error = %e, "kafka receive error");
            tokio::time::sleep(Duration::from_millis(500)).await;
            return Vec::new();
        }
    };
    let mut batch = vec![first];
    let deadline = tokio::time::Instant::now() + linger;
    while batch.len() < max {
        match tokio::time::timeout_at(deadline, consumer.recv()).await {
            Ok(Ok(m)) => batch.push(m),
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "kafka receive error");
                break;
            }
            Err(_) => break,
        }
    }
    batch
}
