use std::time::Duration;

use clap::Parser;
use crucible_messaging::Topics;

/// Worker configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "worker", about = "Crucible Worker: runs eval tasks from Kafka")]
pub struct Config {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:29092")]
    pub kafka_brokers: String,

    /// Unique per process; defaults to a random id.
    #[arg(long, env = "WORKER_ID")]
    pub worker_id: Option<String>,

    /// Tasks run at the same time by this worker.
    #[arg(long, env = "WORKER_CONCURRENCY", default_value_t = 32)]
    pub concurrency: usize,

    #[arg(long, env = "MOCK_LLM_URL", default_value = "http://127.0.0.1:8090")]
    pub mock_llm_url: String,

    /// Per-call timeout for model requests.
    #[arg(long, env = "PROVIDER_TIMEOUT_SECS", default_value_t = 60)]
    pub provider_timeout_secs: u64,

    /// Calls per task before giving up on a retryable error (429, 5xx, timeouts).
    #[arg(long, env = "PROVIDER_MAX_ATTEMPTS", default_value_t = 3)]
    pub provider_max_attempts: u32,
}

/// Runtime knobs, separate from `Config` so tests can build them directly.
#[derive(Debug, Clone)]
pub struct Settings {
    pub brokers: String,
    pub topics: Topics,
    pub partitions: i32,
    pub consumer_group: String,
    pub worker_id: String,
    pub concurrency: usize,
    pub mock_llm_url: String,
    pub provider_timeout: Duration,
    pub provider_max_attempts: u32,
    /// How long shutdown waits for running tasks before abandoning them
    /// (abandoned tasks are redelivered, since their offsets weren't stored).
    pub drain_timeout: Duration,
}

impl Settings {
    pub fn new(brokers: impl Into<String>, mock_llm_url: impl Into<String>) -> Self {
        Settings {
            brokers: brokers.into(),
            topics: Topics::default(),
            partitions: crucible_messaging::DEFAULT_PARTITIONS,
            consumer_group: "workers".into(),
            worker_id: format!("worker-{}", &uuid::Uuid::now_v7().simple().to_string()[20..]),
            concurrency: 32,
            mock_llm_url: mock_llm_url.into(),
            provider_timeout: Duration::from_secs(60),
            provider_max_attempts: 3,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

impl From<&Config> for Settings {
    fn from(c: &Config) -> Self {
        let mut s = Settings::new(&c.kafka_brokers, &c.mock_llm_url);
        if let Some(id) = &c.worker_id {
            s.worker_id = id.clone();
        }
        s.concurrency = c.concurrency.max(1);
        s.provider_timeout = Duration::from_secs(c.provider_timeout_secs.max(1));
        s.provider_max_attempts = c.provider_max_attempts.max(1);
        s
    }
}
