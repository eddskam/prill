use std::net::SocketAddr;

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

    /// Redis to mirror each model's rate limits into, for the Workers'
    /// shared limiter. Unset: Workers use the copy in each task.
    #[arg(long, env = "CATALOG_REDIS_URL")]
    pub redis_url: Option<String>,

    #[command(flatten)]
    pub s3: S3Config,

    #[command(flatten)]
    pub seed: SeedConfig,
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
    /// Registers the built-in Mock provider model so evals can run without API keys.
    #[arg(long, env = "SEED_MOCK_MODEL", default_value_t = true, action = clap::ArgAction::Set)]
    pub mock_model: bool,
}
