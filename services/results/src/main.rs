use anyhow::Context;
use clap::Parser;
use results::config::{Config, Settings};
use results::server;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _telemetry = prill_common::telemetry::init("results");
    let cfg = Config::parse();
    prill_common::telemetry::serve_metrics("results", cfg.metrics_addr);

    let pool =
        server::connect(&cfg.database_url, cfg.db_max_connections).await.context("connecting to Postgres")?;
    if cfg.run_migrations {
        server::MIGRATOR.run(&pool).await.context("running migrations")?;
    }
    let listener = tokio::net::TcpListener::bind(cfg.grpc_addr)
        .await
        .with_context(|| format!("binding {}", cfg.grpc_addr))?;

    let shutdown = CancellationToken::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            prill_common::shutdown::signal().await;
            shutdown.cancel();
        }
    });
    tracing::info!(addr = %cfg.grpc_addr, brokers = %cfg.kafka_brokers, "results listening");
    server::run(listener, pool, Settings::from(&cfg), shutdown).await?;
    tracing::info!("results stopped");
    Ok(())
}
