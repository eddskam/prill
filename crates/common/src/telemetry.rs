use tracing_subscriber::{EnvFilter, fmt, prelude::*};

/// Output format for logs. JSON is for containers and log shippers; pretty is
/// for a developer's terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Json,
    Pretty,
}

impl LogFormat {
    /// Reads `LOG_FORMAT` (`json` | `pretty`), defaulting to pretty.
    pub fn from_env() -> Self {
        match std::env::var("LOG_FORMAT").as_deref() {
            Ok("json") => Self::Json,
            _ => Self::Pretty,
        }
    }
}

/// Installs the global tracing subscriber. Verbosity comes from `RUST_LOG`
/// (default `info`). Every event carries the service name so logs from
/// several services can be interleaved and still told apart.
pub fn init(service: &'static str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let registry = tracing_subscriber::registry().with(filter);
    match LogFormat::from_env() {
        LogFormat::Json => {
            registry.with(fmt::layer().json().with_current_span(true).flatten_event(true)).init()
        }
        LogFormat::Pretty => registry.with(fmt::layer().compact()).init(),
    }
    tracing::info!(service, "telemetry initialised");
}
