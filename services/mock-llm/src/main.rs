use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use mock_llm::Behaviour;

/// Mock LLM provider (Anthropic Messages API shape) for local runs and tests.
#[derive(Debug, Parser)]
#[command(name = "mock-llm")]
struct Config {
    #[arg(long, env = "MOCK_LLM_ADDR", default_value = "127.0.0.1:8090")]
    addr: SocketAddr,
    /// Fraction of prompts answered correctly (0.0..=1.0).
    #[arg(long, env = "MOCK_ACCURACY", default_value_t = 0.8)]
    accuracy: f64,
    /// Accuracy of particular models, in place of the one above.
    #[arg(long, env = "MOCK_MODEL_ACCURACY", default_value = "mock-sloppy=0.6", value_delimiter = ',', value_parser = model_accuracy)]
    model_accuracy: Vec<(String, f64)>,
    #[arg(long, env = "MOCK_MIN_LATENCY_MS", default_value_t = 50)]
    min_latency_ms: u64,
    #[arg(long, env = "MOCK_MAX_LATENCY_MS", default_value_t = 400)]
    max_latency_ms: u64,
    /// Fraction of requests answered with 429/500/529 (0.0..=1.0).
    #[arg(long, env = "MOCK_ERROR_RATE", default_value_t = 0.0)]
    error_rate: f64,
    /// Prompts containing this text are never answered. Empty to disable.
    #[arg(long, env = "MOCK_HANG_MARKER", default_value = mock_llm::DEFAULT_HANG_MARKER)]
    hang_marker: String,
}

/// `model=accuracy`, e.g. `mock-sloppy=0.6`.
fn model_accuracy(s: &str) -> Result<(String, f64), String> {
    let (model, accuracy) = s.split_once('=').ok_or("expected model=accuracy")?;
    let accuracy: f64 = accuracy.trim().parse().map_err(|_| "accuracy must be a number")?;
    if (0.0..=1.0).contains(&accuracy) {
        Ok((model.trim().to_owned(), accuracy))
    } else {
        Err("accuracy must be between 0 and 1".into())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _telemetry = prill_common::telemetry::init("mock-llm");
    let cfg = Config::parse();
    let behaviour = Behaviour {
        accuracy: cfg.accuracy.clamp(0.0, 1.0),
        model_accuracy: cfg.model_accuracy.into_iter().collect(),
        min_latency: Duration::from_millis(cfg.min_latency_ms),
        max_latency: Duration::from_millis(cfg.max_latency_ms),
        error_rate: cfg.error_rate.clamp(0.0, 1.0),
        hang_marker: (!cfg.hang_marker.is_empty()).then_some(cfg.hang_marker),
    };
    let listener =
        tokio::net::TcpListener::bind(cfg.addr).await.with_context(|| format!("binding {}", cfg.addr))?;
    tracing::info!(addr = %cfg.addr, ?behaviour, "mock-llm listening");
    axum::serve(listener, mock_llm::router(behaviour))
        .with_graceful_shutdown(prill_common::shutdown::signal())
        .await?;
    tracing::info!("mock-llm stopped");
    Ok(())
}
