use std::sync::Arc;

use anyhow::Context;
use catalog::config::Config;
use catalog::limits::LimitMirror;
use catalog::server;
use catalog::service::CatalogGrpc;
use catalog::storage::DatasetStore;
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _telemetry = prill_common::telemetry::init("catalog");
    let cfg = Config::parse();
    prill_common::telemetry::serve_metrics("catalog", cfg.metrics_addr);

    let pool =
        server::connect(&cfg.database_url, cfg.db_max_connections).await.context("connecting to Postgres")?;
    if cfg.run_migrations {
        server::MIGRATOR.run(&pool).await.context("running migrations")?;
    }
    catalog::seed::run(&pool, &cfg.seed).await.context("seeding")?;

    let store = DatasetStore::s3(&cfg.s3).context("configuring object store")?;
    let limits = Arc::new(LimitMirror::new(cfg.redis_url.as_deref()).context("invalid CATALOG_REDIS_URL")?);
    if !limits.configured() {
        tracing::warn!("CATALOG_REDIS_URL is unset: limit changes reach Workers only with new runs");
    }
    tokio::spawn(limits.clone().run(pool.clone()));
    tokio::spawn(catalog::guests::run(pool.clone(), store.clone()));
    let service = CatalogGrpc::new(pool, store, cfg.max_upload_bytes)
        .with_limit_mirror(limits)
        .with_limits((&cfg).into());

    let listener = tokio::net::TcpListener::bind(cfg.grpc_addr)
        .await
        .with_context(|| format!("binding {}", cfg.grpc_addr))?;
    tracing::info!(addr = %cfg.grpc_addr, "catalog listening");
    server::serve(listener, service, prill_common::shutdown::signal()).await?;
    tracing::info!("catalog stopped");
    Ok(())
}
