use std::time::Duration;

use anyhow::Context;
use bff::config::Config;
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _telemetry = prill_common::telemetry::init("bff");
    let cfg = Config::parse();
    prill_common::telemetry::serve_metrics("bff", cfg.metrics_addr);

    let state = bff::app::state(&cfg)?;
    let app = bff::app::router(state, Duration::from_secs(cfg.request_timeout_secs), cfg.web_dir.as_deref());

    let listener = tokio::net::TcpListener::bind(cfg.http_addr)
        .await
        .with_context(|| format!("binding {}", cfg.http_addr))?;
    tracing::info!(addr = %cfg.http_addr, catalog = %cfg.catalog_url, "bff listening");
    // With the peer's address, for the rate limits.
    let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    axum::serve(listener, app).with_graceful_shutdown(prill_common::shutdown::signal()).await?;
    tracing::info!("bff stopped");
    Ok(())
}
