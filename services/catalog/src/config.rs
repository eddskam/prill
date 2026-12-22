use std::net::SocketAddr;
use std::time::Duration;

use clap::{Args, Parser};

/// Catalog service configuration, from flags or environment variables.
#[derive(Debug, Clone, Parser)]
#[command(name = "catalog", about = "Prill Catalog service (gRPC)")]
pub struct Config {
    /// Where to serve Prometheus metrics (`/metrics`). Unset: none.
    #[arg(long, env = "CATALOG_METRICS_ADDR")]
    pub metrics_addr: Option<SocketAddr>,

    #[arg(long, env = "CATALOG_GRPC_ADDR", default_value = "127.0.0.1:51051")]
    pub grpc_addr: SocketAddr,

    #[arg(long, env = "CATALOG_DATABASE_URL")]
    pub database_url: String,

    #[arg(long, env = "CATALOG_DB_MAX_CONNECTIONS", default_value_t = 10)]
    pub db_max_connections: u32,

    /// Apply pending migrations on startup.
    #[arg(long, env = "CATALOG_RUN_MIGRATIONS", default_value_t = true, action = clap::ArgAction::Set)]
    pub run_migrations: bool,

    /// Largest dataset upload accepted, in bytes (default 50 MiB).
    #[arg(long, env = "CATALOG_MAX_UPLOAD_BYTES", default_value_t = 50 * 1024 * 1024)]
    pub max_upload_bytes: usize,

    /// Most bytes of dataset files a member may store, over all versions;
    /// admins are exempt. 0: no limit. For a server open to the public.
    #[arg(long, env = "CATALOG_MAX_STORAGE_BYTES_PER_USER", default_value_t = 0)]
    pub max_storage_bytes_per_user: u64,

    /// How long a guest's account lasts, in seconds (default a day). The BFF
    /// decides whether there are guests at all (`BFF_GUEST_ACCESS`).
    #[arg(long, env = "CATALOG_GUEST_TTL_SECS", default_value_t = 24 * 60 * 60)]
    pub guest_ttl_secs: u32,

    /// Most guests at once, which bounds what they can store between them.
    /// 0: no limit.
    #[arg(long, env = "CATALOG_MAX_GUESTS", default_value_t = 0)]
    pub max_guests: u32,

    /// Redis to mirror each model's rate limits into, for the Workers'
    /// shared limiter. Unset: Workers use the copy in each task.
    #[arg(long, env = "CATALOG_REDIS_URL")]
    pub redis_url: Option<String>,

    #[command(flatten)]
    pub s3: S3Config,

    #[command(flatten)]
    pub seed: SeedConfig,
}

/// Rules for members and guests on a server open to the public. `None`
/// means no limit; admins are never limited.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub storage_bytes_per_user: Option<u64>,
    pub guest_ttl: Duration,
    pub max_guests: Option<u32>,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            storage_bytes_per_user: None,
            guest_ttl: Duration::from_secs(24 * 60 * 60),
            max_guests: None,
        }
    }
}

impl From<&Config> for Limits {
    fn from(c: &Config) -> Self {
        Limits {
            storage_bytes_per_user: (c.max_storage_bytes_per_user > 0)
                .then_some(c.max_storage_bytes_per_user),
            guest_ttl: Duration::from_secs(u64::from(c.guest_ttl_secs.max(60))),
            max_guests: (c.max_guests > 0).then_some(c.max_guests),
        }
    }
}

#[derive(Debug, Clone, Args)]
pub struct S3Config {
    #[arg(long = "s3-endpoint", env = "S3_ENDPOINT", default_value = "http://localhost:8333")]
    pub endpoint: String,
    #[arg(long = "s3-bucket", env = "S3_BUCKET", default_value = "prill-datasets")]
    pub bucket: String,
    #[arg(long = "s3-region", env = "S3_REGION", default_value = "us-east-1")]
    pub region: String,
    #[arg(long = "s3-access-key", env = "S3_ACCESS_KEY")]
    pub access_key: String,
    #[arg(long = "s3-secret-key", env = "S3_SECRET_KEY", hide_env_values = true)]
    pub secret_key: String,
}

#[derive(Debug, Clone, Args)]
pub struct SeedConfig {
    /// Creates this admin on startup if no user with the email exists.
    #[arg(long, env = "ADMIN_EMAIL")]
    pub admin_email: Option<String>,
    #[arg(long, env = "ADMIN_PASSWORD", hide_env_values = true)]
    pub admin_password: Option<String>,
    /// Registers the built-in Mock provider models so evals can run without API keys.
    #[arg(long, env = "SEED_MOCK_MODEL", default_value_t = true, action = clap::ArgAction::Set)]
    pub mock_model: bool,
}
