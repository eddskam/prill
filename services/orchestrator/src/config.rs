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

    /// Most tasks (samples × models) a member's run may have; admins are
    /// exempt. 0: no limit. For a public demo, so one visitor can't queue
    /// hours of work.
    #[arg(long, env = "ORCH_MAX_TASKS_PER_RUN", default_value_t = 0)]
    pub max_tasks_per_run: u32,

    /// Most unfinished runs a member may have at once; admins are exempt.
    /// 0: no limit.
    #[arg(long, env = "ORCH_MAX_ACTIVE_RUNS_PER_USER", default_value_t = 0)]
    pub max_active_runs_per_user: u32,

    /// Most runs a member may start in 24 hours; admins are exempt.
    /// 0: no limit.
    #[arg(long, env = "ORCH_MAX_RUNS_PER_USER_PER_DAY", default_value_t = 0)]
    pub max_runs_per_user_per_day: u32,
}

/// Caps on what members may start, for a server open to the public. Admins
/// are never limited. `None` means no limit.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    pub max_tasks_per_run: Option<u32>,
    pub max_active_runs_per_user: Option<u32>,
    pub max_runs_per_user_per_day: Option<u32>,
}

impl From<&Config> for Limits {
    fn from(c: &Config) -> Self {
        let cap = |n: u32| (n > 0).then_some(n);
        Limits {
            max_tasks_per_run: cap(c.max_tasks_per_run),
            max_active_runs_per_user: cap(c.max_active_runs_per_user),
            max_runs_per_user_per_day: cap(c.max_runs_per_user_per_day),
        }
    }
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
    /// Caps on what members may start.
    pub limits: Limits,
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
            limits: Limits::default(),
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
            limits: Limits::from(c),
            ..Settings::new(&c.catalog_url, &c.kafka_brokers)
        }
    }
}
