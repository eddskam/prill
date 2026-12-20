use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use prill_messaging::Topics;

use crate::provider::Endpoints;

/// Worker configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "worker", about = "Prill Worker: runs eval tasks from Kafka")]
pub struct Config {
    /// Where to serve Prometheus metrics (`/metrics`). Unset: none.
    #[arg(long, env = "WORKER_METRICS_ADDR")]
    pub metrics_addr: Option<SocketAddr>,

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

    /// Redis, for cancel flags and delivery counts. Empty to run without.
    #[arg(long, env = "WORKER_REDIS_URL", default_value = "redis://127.0.0.1:16379")]
    pub redis_url: String,

    /// How often a running task's lease is renewed. Keep it well under the
    /// Orchestrator's lease (ORCH_LEASE_SECS, 60 by default).
    #[arg(long, env = "WORKER_HEARTBEAT_SECS", default_value_t = 20)]
    pub heartbeat_secs: u64,

    /// Deliveries of one attempt before the worker refuses it.
    #[arg(long, env = "WORKER_MAX_DELIVERIES", default_value_t = 3)]
    pub max_deliveries: u32,

    /// Anthropic models run only on workers with a key.
    #[arg(long, env = "ANTHROPIC_API_KEY", hide_env_values = true)]
    pub anthropic_api_key: Option<String>,

    #[arg(long, env = "ANTHROPIC_BASE_URL", default_value = "https://api.anthropic.com")]
    pub anthropic_base_url: String,

    /// OpenAI models run only on workers with a key.
    #[arg(long, env = "OPENAI_API_KEY", hide_env_values = true)]
    pub openai_api_key: Option<String>,

    #[arg(long, env = "OPENAI_BASE_URL", default_value = "https://api.openai.com")]
    pub openai_base_url: String,

    /// An Ollama server (e.g. http://127.0.0.1:11434); Ollama models run
    /// only on workers that have one.
    #[arg(long, env = "OLLAMA_URL")]
    pub ollama_url: Option<String>,

    /// The period the per-minute rate limits refill over. Only tests change it.
    #[arg(long, env = "WORKER_RATE_PERIOD_MS", default_value_t = 60_000, hide = true)]
    pub rate_period_ms: u64,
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
    pub endpoints: Endpoints,
    pub provider_timeout: Duration,
    pub provider_max_attempts: u32,
    /// How long shutdown waits for running tasks before abandoning them
    /// (abandoned tasks are redelivered, since their offsets weren't stored).
    pub drain_timeout: Duration,
    pub redis_url: Option<String>,
    pub heartbeat_interval: Duration,
    /// How long a worker keeps renewing a task's lease. Past this the task
    /// can't be running normally (every provider call has timed out by
    /// then), so the worker lets the lease lapse and the Orchestrator retries.
    pub max_hold: Duration,
    pub max_deliveries: u32,
    /// What "per minute" means for rate limits: a minute, except in tests.
    pub rate_period: Duration,
}

impl Settings {
    pub fn new(brokers: impl Into<String>, mock_llm_url: impl Into<String>) -> Self {
        Settings {
            brokers: brokers.into(),
            topics: Topics::default(),
            partitions: prill_messaging::DEFAULT_PARTITIONS,
            consumer_group: "workers".into(),
            worker_id: format!("worker-{}", &uuid::Uuid::now_v7().simple().to_string()[20..]),
            concurrency: 32,
            endpoints: Endpoints::mock_only(mock_llm_url),
            provider_timeout: Duration::from_secs(60),
            provider_max_attempts: 3,
            drain_timeout: Duration::from_secs(30),
            redis_url: None,
            heartbeat_interval: Duration::from_secs(20),
            max_hold: max_hold(Duration::from_secs(60), 3),
            max_deliveries: 3,
            rate_period: Duration::from_secs(60),
        }
    }
}

/// Every attempt of one call timing out, plus backoff and scoring to spare.
/// The hold restarts with each call (and while a call waits for rate-limit
/// tokens), so a judged task's second call gets the same allowance.
pub fn max_hold(provider_timeout: Duration, attempts: u32) -> Duration {
    provider_timeout * attempts + Duration::from_secs(30)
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
        s.redis_url = (!c.redis_url.is_empty()).then(|| c.redis_url.clone());
        s.heartbeat_interval = Duration::from_secs(c.heartbeat_secs.max(1));
        s.max_hold = max_hold(s.provider_timeout, s.provider_max_attempts);
        s.max_deliveries = c.max_deliveries.max(1);
        let key = |k: &Option<String>| k.as_ref().map(|k| k.trim().to_owned()).filter(|k| !k.is_empty());
        s.endpoints.anthropic_url = c.anthropic_base_url.clone();
        s.endpoints.anthropic_key = key(&c.anthropic_api_key);
        s.endpoints.openai_url = c.openai_base_url.clone();
        s.endpoints.openai_key = key(&c.openai_api_key);
        s.endpoints.ollama_url = key(&c.ollama_url);
        s.rate_period = Duration::from_millis(c.rate_period_ms.max(1));
        s
    }
}
