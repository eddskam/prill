use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use prill_messaging::Topics;

/// Results service configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "results", about = "Prill Results service (gRPC)")]
pub struct Config {
    /// Where to serve Prometheus metrics (`/metrics`). Unset: none.
    #[arg(long, env = "RESULTS_METRICS_ADDR")]
    pub metrics_addr: Option<SocketAddr>,

    #[arg(long, env = "RESULTS_GRPC_ADDR", default_value = "127.0.0.1:51053")]
    pub grpc_addr: SocketAddr,

    #[arg(long, env = "RESULTS_DATABASE_URL")]
    pub database_url: String,

    #[arg(long, env = "RESULTS_DB_MAX_CONNECTIONS", default_value_t = 10)]
    pub db_max_connections: u32,

    /// Apply pending migrations on startup.
    #[arg(long, env = "RESULTS_RUN_MIGRATIONS", default_value_t = true, action = clap::ArgAction::Set)]
    pub run_migrations: bool,

    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:29092")]
    pub kafka_brokers: String,

    #[arg(long, env = "REDIS_URL", default_value = "redis://127.0.0.1:16379")]
    pub redis_url: String,

    /// How often progress snapshots go out, at most, per run.
    #[arg(long, env = "RESULTS_PUBLISH_INTERVAL_MS", default_value_t = 250)]
    pub publish_interval_ms: u64,
}

/// Runtime knobs, separate from `Config` so tests can build them directly.
#[derive(Debug, Clone)]
pub struct Settings {
    pub brokers: String,
    pub topics: Topics,
    pub partitions: i32,
    pub consumer_group: String,
    pub redis_url: String,
    pub publish_interval: Duration,
}

impl Settings {
    pub fn new(brokers: impl Into<String>, redis_url: impl Into<String>) -> Self {
        Settings {
            brokers: brokers.into(),
            topics: Topics::default(),
            partitions: prill_messaging::DEFAULT_PARTITIONS,
            consumer_group: "results".into(),
            redis_url: redis_url.into(),
            publish_interval: Duration::from_millis(250),
        }
    }
}

impl From<&Config> for Settings {
    fn from(c: &Config) -> Self {
        let mut s = Settings::new(&c.kafka_brokers, &c.redis_url);
        s.publish_interval = Duration::from_millis(c.publish_interval_ms.max(10));
        s
    }
}
