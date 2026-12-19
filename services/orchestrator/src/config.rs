use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use prill_messaging::Topics;

/// Orchestrator configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "orchestrator", about = "Prill Orchestrator service (gRPC)")]
pub struct Config {
    /// Where to serve Prometheus metrics (`/metrics`). Unset: none.
    #[arg(long, env = "ORCH_METRICS_ADDR")]
    pub metrics_addr: Option<SocketAddr>,

    #[arg(long, env = "ORCH_GRPC_ADDR", default_value = "127.0.0.1:51052")]
    pub grpc_addr: SocketAddr,

    #[arg(long, env = "ORCH_DATABASE_URL")]
    pub database_url: String,

    #[arg(long, env = "ORCH_DB_MAX_CONNECTIONS", default_value_t = 10)]
    pub db_max_connections: u32,

    /// Apply pending migrations on startup.
    #[arg(long, env = "ORCH_RUN_MIGRATIONS", default_value_t = true, action = clap::ArgAction::Set)]
    pub run_migrations: bool,

    #[arg(long, env = "CATALOG_URL", default_value = "http://127.0.0.1:51051")]
    pub catalog_url: String,

    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:29092")]
    pub kafka_brokers: String,

    /// Tasks published per outbox batch.
    #[arg(long, env = "ORCH_RELAY_BATCH", default_value_t = 500)]
    pub relay_batch: u32,

    /// Most tasks one run may have queued (sent to workers, unfinished) at
    /// once, so a big run can't crowd out the runs started after it.
    #[arg(long, env = "ORCH_RUN_WINDOW", default_value_t = 500)]
    pub run_window: u32,

    /// Samples read from the Catalog per expansion page (max 100).
    #[arg(long, env = "ORCH_EXPAND_PAGE", default_value_t = 100)]
    pub expand_page: u32,

    /// Redis, for the cancellation flags workers check. Optional: without it
    /// a cancelled run's queued tasks still run, but their results are ignored.
    #[arg(long, env = "ORCH_REDIS_URL", default_value = "redis://127.0.0.1:16379")]
    pub redis_url: String,

    /// How long a worker's claim on a task lasts without a heartbeat.
    #[arg(long, env = "ORCH_LEASE_SECS", default_value_t = 60)]
    pub lease_secs: u64,

    /// Attempts per task before it is dead-lettered.
    #[arg(long, env = "ORCH_MAX_ATTEMPTS", default_value_t = 3)]
    pub max_attempts: u32,
}

/// Runtime knobs, separate from `Config` so tests can build them directly.
#[derive(Debug, Clone)]
pub struct Settings {
    pub catalog_url: String,
    pub brokers: String,
    pub topics: Topics,
    pub partitions: i32,
    pub consumer_group: String,
    pub relay_batch: i64,
    /// Most tasks one run may have queued at once.
    pub run_window: i64,
    pub expand_page: u32,
    /// How often background loops look for work when nobody woke them.
    pub poll_interval: Duration,
    pub redis_url: Option<String>,
    /// How long a claim lasts without a heartbeat.
    pub lease: Duration,
    /// How often the sweeper looks for expired leases.
    pub sweep_interval: Duration,
    /// Attempts per task before it is dead-lettered.
    pub max_attempts: u32,
}

impl Settings {
    pub fn new(catalog_url: impl Into<String>, brokers: impl Into<String>) -> Self {
        Settings {
            catalog_url: catalog_url.into(),
            brokers: brokers.into(),
            topics: Topics::default(),
            partitions: prill_messaging::DEFAULT_PARTITIONS,
            consumer_group: "orchestrator".into(),
            relay_batch: 500,
            run_window: 500,
            expand_page: 100,
            poll_interval: Duration::from_secs(1),
            redis_url: None,
            lease: Duration::from_secs(60),
            sweep_interval: Duration::from_secs(5),
            max_attempts: 3,
        }
    }
}

impl From<&Config> for Settings {
    fn from(c: &Config) -> Self {
        Settings {
            relay_batch: i64::from(c.relay_batch.max(1)),
            run_window: i64::from(c.run_window.max(1)),
            expand_page: c.expand_page.clamp(1, 100),
            redis_url: (!c.redis_url.is_empty()).then(|| c.redis_url.clone()),
            lease: Duration::from_secs(c.lease_secs.max(1)),
            max_attempts: c.max_attempts.max(1),
            ..Settings::new(&c.catalog_url, &c.kafka_brokers)
        }
    }
}
