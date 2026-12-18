use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use crucible_messaging::Topics;

/// Orchestrator configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "orchestrator", about = "Crucible Orchestrator service (gRPC)")]
pub struct Config {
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

    /// Samples read from the Catalog per expansion page (max 100).
    #[arg(long, env = "ORCH_EXPAND_PAGE", default_value_t = 100)]
    pub expand_page: u32,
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
    pub expand_page: u32,
    /// How often background loops look for work when nobody woke them.
    pub poll_interval: Duration,
}

impl Settings {
    pub fn new(catalog_url: impl Into<String>, brokers: impl Into<String>) -> Self {
        Settings {
            catalog_url: catalog_url.into(),
            brokers: brokers.into(),
            topics: Topics::default(),
            partitions: crucible_messaging::DEFAULT_PARTITIONS,
            consumer_group: "orchestrator".into(),
            relay_batch: 500,
            expand_page: 100,
            poll_interval: Duration::from_secs(1),
        }
    }
}

impl From<&Config> for Settings {
    fn from(c: &Config) -> Self {
        Settings {
            relay_batch: i64::from(c.relay_batch.max(1)),
            expand_page: c.expand_page.clamp(1, 100),
            ..Settings::new(&c.catalog_url, &c.kafka_brokers)
        }
    }
}
