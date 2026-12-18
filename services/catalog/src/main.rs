use anyhow::Context;
use catalog::config::Config;
use catalog::server;
use catalog::service::CatalogGrpc;
use catalog::storage::DatasetStore;
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    crucible_common::telemetry::init("catalog");
    let cfg = Config::parse();

    let pool =
        server::connect(&cfg.database_url, cfg.db_max_connections).await.context("connecting to Postgres")?;
    if cfg.run_migrations {
        server::MIGRATOR.run(&pool).await.context("running migrations")?;
    }
    catalog::seed::run(&pool, &cfg.seed).await.context("seeding")?;

    let store = DatasetStore::s3(&cfg.s3).context("configuring object store")?;
    let service = CatalogGrpc::new(pool, store, cfg.max_upload_bytes);

    let listener = tokio::net::TcpListener::bind(cfg.grpc_addr)
        .await
        .with_context(|| format!("binding {}", cfg.grpc_addr))?;
    tracing::info!(addr = %cfg.grpc_addr, "catalog listening");
    server::serve(listener, service, crucible_common::shutdown::signal()).await?;
    tracing::info!("catalog stopped");
    Ok(())
}
