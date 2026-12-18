use anyhow::Context;
use clap::Parser;
use orchestrator::config::{Config, Settings};
use orchestrator::server;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    crucible_common::telemetry::init("orchestrator");
    let cfg = Config::parse();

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
            crucible_common::shutdown::signal().await;
            shutdown.cancel();
        }
    });
    tracing::info!(addr = %cfg.grpc_addr, brokers = %cfg.kafka_brokers, "orchestrator listening");
    server::run(listener, pool, Settings::from(&cfg), shutdown).await?;
    tracing::info!("orchestrator stopped");
    Ok(())
}
