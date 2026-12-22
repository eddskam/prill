//! Assembly of the gRPC server and the background loops, shared by `main`
//! and the integration tests.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use prill_messaging::rdkafka::consumer::Consumer;
use prill_proto::results::v1::results_service_server::ResultsServiceServer;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;

use crate::config::Settings;
use crate::consumer::ResultsConsumer;
use crate::guests;
use crate::progress::{Dirty, Publisher};
use crate::service::ResultsGrpc;

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

pub async fn connect(database_url: &str, max_connections: u32) -> sqlx::Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect(database_url)
        .await
}

/// Runs the Results service until `shutdown` is cancelled: the gRPC API,
/// the Kafka consumer, the progress publisher and the clean-up of guests'
/// runs. If any of them fails or
/// stops on its own, `shutdown` is cancelled and the rest stop too.
pub async fn run(
    listener: TcpListener,
    pool: PgPool,
    settings: Settings,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    // Charts as zero, not "no data", until the first duplicate arrives.
    metrics::counter!("prill_results_ignored_total").absolute(0);
    let topics = [settings.topics.results.as_str(), settings.topics.runs.as_str()];
    prill_messaging::ensure_topics(&settings.brokers, &topics, settings.partitions, Duration::from_secs(60))
        .await
        .context("creating Kafka topics")?;
    let consumer = prill_messaging::consumer(&settings.brokers, &settings.consumer_group, "results")
        .context("creating Kafka consumer")?;
    consumer.subscribe(&topics).context("subscribing to topics")?;
    // Opening a client only parses the URL; the publisher connects (and
    // reconnects) on its own, so Redis being down doesn't stop the service.
    let redis = redis::Client::open(settings.redis_url.as_str()).context("invalid REDIS_URL")?;

    let dirty = Arc::new(Dirty::default());
    let consumer = ResultsConsumer {
        pool: pool.clone(),
        consumer,
        results_topic: settings.topics.results.clone(),
        runs_topic: settings.topics.runs.clone(),
        dirty: dirty.clone(),
    };
    let publisher = Publisher { pool: pool.clone(), redis, dirty, interval: settings.publish_interval };

    let mut tasks: JoinSet<anyhow::Result<()>> = JoinSet::new();
    let token = shutdown.clone();
    tasks.spawn(async move {
        consumer.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    tasks.spawn(async move {
        publisher.run(token).await;
        Ok(())
    });

    let (token, guest_pool) = (shutdown.clone(), pool.clone());
    tasks.spawn(async move {
        guests::run(guest_pool, token).await;
        Ok(())
    });

    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter.set_serving::<ResultsServiceServer<ResultsGrpc>>().await;
    let serve = tonic::transport::Server::builder()
        .trace_fn(prill_common::telemetry::grpc_server_span)
        .layer(prill_common::telemetry::GrpcMetricsLayer)
        .add_service(health_service)
        .add_service(ResultsServiceServer::new(ResultsGrpc::new(pool)))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown.clone().cancelled_owned());
    tasks.spawn(async move { serve.await.context("gRPC server") });

    let mut first_error = None;
    while let Some(joined) = tasks.join_next().await {
        let error = match joined {
            Ok(Ok(())) if shutdown.is_cancelled() => None,
            Ok(Ok(())) => Some(anyhow::anyhow!("a component stopped unexpectedly")),
            Ok(Err(e)) => Some(e),
            Err(e) => Some(anyhow::Error::new(e).context("a component panicked")),
        };
        if let Some(e) = error {
            tracing::error!(error = format!("{e:#}"), "stopping the results service");
            shutdown.cancel();
            first_error.get_or_insert(e);
        }
    }
    first_error.map_or(Ok(()), Err)
}
