use clap::Parser;
use tokio_util::sync::CancellationToken;
use worker::config::{Config, Settings};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _telemetry = prill_common::telemetry::init("worker");
    let cfg = Config::parse();
    prill_common::telemetry::serve_metrics("worker", cfg.metrics_addr);
    let shutdown = CancellationToken::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            prill_common::shutdown::signal().await;
            shutdown.cancel();
        }
    });
    worker::worker::run(Settings::from(&cfg), shutdown).await
}
