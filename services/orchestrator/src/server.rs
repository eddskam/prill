//! Assembly of the gRPC server and the background loops, shared by `main`
//! and the integration tests.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use prill_messaging::rdkafka::consumer::Consumer;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use prill_proto::orchestrator::v1::orchestrator_service_server::OrchestratorServiceServer;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

use crate::config::Settings;
use crate::expander::Expander;
use crate::flags::CancelFlags;
use crate::guests;
use crate::leases::{LeaseConsumer, Sweeper};
use crate::relay::Relay;
use crate::results::ResultsConsumer;
use crate::service::OrchestratorGrpc;

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

pub async fn connect(database_url: &str, max_connections: u32) -> sqlx::Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect(database_url)
        .await
}

/// Every 5 s, publishes how much work is waiting, for the dashboard:
/// `prill_outbox_pending_tasks` (written, not yet sent to Kafka),
/// `prill_tasks_queued` (sent, no result yet) and `prill_runs_active`.
async fn report_backlog(pool: PgPool, shutdown: CancellationToken) {
    // Counters that may stay at zero for days still chart as zero, not "no data".
    metrics::counter!("prill_tasks_dead_lettered_total").absolute(0);
    for outcome in ["retried", "dead_lettered"] {
        metrics::counter!("prill_leases_expired_total", "outcome" => outcome).absolute(0);
    }
    let mut every = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = every.tick() => {}
        }
        match crate::repo::backlog(&pool).await {
            Ok(b) => {
                metrics::gauge!("prill_outbox_pending_tasks").set(b.pending as f64);
                metrics::gauge!("prill_tasks_queued").set(b.queued as f64);
                metrics::gauge!("prill_runs_active").set(b.active_runs as f64);
            }
            Err(e) => tracing::debug!(error = %e, "could not read the backlog"),
        }
    }
}

/// Runs the Orchestrator until `shutdown` is cancelled: the gRPC API, the
/// expander, the outbox relay, the results and lease consumers, the lease
/// sweeper, and the clean-up of guests' runs. If any of them fails or stops on its own, `shutdown` is cancelled
/// and the rest stop too.
pub async fn run(
    listener: TcpListener,
    pool: PgPool,
    settings: Settings,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let limits = settings.limits;
    let t = &settings.topics;
    let topics = [t.tasks.as_str(), t.results.as_str(), t.runs.as_str(), t.leases.as_str(), t.dlq.as_str()];
    prill_messaging::ensure_topics(&settings.brokers, &topics, settings.partitions, Duration::from_secs(60))
        .await
        .context("creating Kafka topics")?;

    let catalog = CatalogServiceClient::new(prill_common::telemetry::traced(
        Channel::from_shared(settings.catalog_url.clone()).context("invalid CATALOG_URL")?.connect_lazy(),
    ));
    let producer = prill_messaging::producer(&settings.brokers, "orchestrator")?;
    let consumer = prill_messaging::consumer(&settings.brokers, &settings.consumer_group, "orchestrator")?;
    consumer.subscribe(&[&settings.topics.results]).context("subscribing to results")?;
    let lease_group = format!("{}-leases", settings.consumer_group);
    let lease_consumer = prill_messaging::consumer(&settings.brokers, &lease_group, "orchestrator")?;
    lease_consumer.subscribe(&[&settings.topics.leases]).context("subscribing to leases")?;
    let flags = Arc::new(CancelFlags::new(settings.redis_url.as_deref()).context("invalid ORCH_REDIS_URL")?);

    let expand_wakeup = Arc::new(Notify::new());
    let relay_wakeup = Arc::new(Notify::new());

    // Every component runs in one set; the first to fail stops the rest.
    let mut tasks: JoinSet<anyhow::Result<()>> = JoinSet::new();
    let expander = Expander {
        pool: pool.clone(),
        catalog: catalog.clone(),
        page_size: settings.expand_page,
        poll_interval: settings.poll_interval,
        wakeup: expand_wakeup.clone(),
        relay_wakeup: relay_wakeup.clone(),
        max_pages: None,
    };
    let relay = Relay {
        pool: pool.clone(),
        producer,
        topic: settings.topics.tasks.clone(),
        runs_topic: settings.topics.runs.clone(),
        results_topic: settings.topics.results.clone(),
        dlq_topic: settings.topics.dlq.clone(),
        flags,
        batch: settings.relay_batch,
        window: settings.run_window,
        poll_interval: settings.poll_interval,
        wakeup: relay_wakeup.clone(),
    };
    let results = ResultsConsumer { pool: pool.clone(), consumer, relay_wakeup: relay_wakeup.clone() };
    let leases = LeaseConsumer { pool: pool.clone(), consumer: lease_consumer, lease: settings.lease };
    let sweeper = Sweeper {
        pool: pool.clone(),
        interval: settings.sweep_interval,
        max_attempts: settings.max_attempts,
        batch: settings.relay_batch,
        relay_wakeup: relay_wakeup.clone(),
    };
    let token = shutdown.clone();
    tasks.spawn(async move {
        expander.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    tasks.spawn(async move {
        relay.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    tasks.spawn(async move {
        results.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    tasks.spawn(async move {
        leases.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    tasks.spawn(async move {
        sweeper.run(token).await;
        Ok(())
    });
    let token = shutdown.clone();
    let (guest_pool, wakeup) = (pool.clone(), relay_wakeup.clone());
    tasks.spawn(async move {
        guests::run(guest_pool, wakeup, token).await;
        Ok(())
    });
    let token = shutdown.clone();
    let gauge_pool = pool.clone();
    tasks.spawn(async move {
        report_backlog(gauge_pool, token).await;
        Ok(())
    });

    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter.set_serving::<OrchestratorServiceServer<OrchestratorGrpc>>().await;
    let service = OrchestratorGrpc::new(pool, catalog, expand_wakeup, relay_wakeup).with_limits(limits);
    let serve = tonic::transport::Server::builder()
        .trace_fn(prill_common::telemetry::grpc_server_span)
        .layer(prill_common::telemetry::GrpcMetricsLayer)
        .add_service(health_service)
        .add_service(OrchestratorServiceServer::new(service))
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
            tracing::error!(error = format!("{e:#}"), "stopping the orchestrator");
            shutdown.cancel();
            first_error.get_or_insert(e);
        }
    }
    first_error.map_or(Ok(()), Err)
}
