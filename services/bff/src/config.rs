use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(name = "bff", about = "Prill API gateway / backend-for-frontend (REST)")]
pub struct Config {
    /// Where to serve Prometheus metrics (`/metrics`). Unset: none.
    #[arg(long, env = "BFF_METRICS_ADDR")]
    pub metrics_addr: Option<SocketAddr>,

    #[arg(long, env = "BFF_HTTP_ADDR", default_value = "127.0.0.1:8000")]
    pub http_addr: SocketAddr,

    #[arg(long, env = "CATALOG_URL", default_value = "http://127.0.0.1:51051")]
    pub catalog_url: String,

    #[arg(long, env = "ORCHESTRATOR_URL", default_value = "http://127.0.0.1:51052")]
    pub orchestrator_url: String,

    #[arg(long, env = "RESULTS_URL", default_value = "http://127.0.0.1:51053")]
    pub results_url: String,

    /// Live progress arrives over Redis pub/sub.
    #[arg(long, env = "REDIS_URL", default_value = "redis://127.0.0.1:16379")]
    pub redis_url: String,

    /// HMAC secret for signing session tokens. At least 32 bytes.
    #[arg(long, env = "JWT_SECRET", hide_env_values = true)]
    pub jwt_secret: String,

    #[arg(long, env = "JWT_TTL_SECS", default_value_t = 3600)]
    pub jwt_ttl_secs: u64,

    /// Mark the session cookie `Secure` (HTTPS only). Off for local HTTP dev.
    #[arg(long, env = "COOKIE_SECURE", default_value_t = false, action = clap::ArgAction::Set)]
    pub cookie_secure: bool,

    /// Largest dataset upload accepted, in bytes (default 50 MiB).
    #[arg(long, env = "BFF_MAX_UPLOAD_BYTES", default_value_t = 50 * 1024 * 1024)]
    pub max_upload_bytes: usize,

    /// The built web app (`web/dist`) to serve at `/`. Unset in development,
    /// where the Vite dev server serves it and forwards `/api` here.
    #[arg(long, env = "BFF_WEB_DIR")]
    pub web_dir: Option<PathBuf>,

    /// Upper bound for any single request, uploads included.
    #[arg(long, env = "BFF_REQUEST_TIMEOUT_SECS", default_value_t = 60)]
    pub request_timeout_secs: u64,

    /// Other origins allowed to call the API: the desktop app's (Tauri
    /// serves it from `tauri://localhost` on macOS, `http://tauri.localhost`
    /// on Windows). They authenticate with a bearer token; cookies are never
    /// accepted cross-origin. Empty: same origin only.
    #[arg(
        long,
        env = "BFF_CORS_ORIGINS",
        value_delimiter = ',',
        default_value = "tauri://localhost,http://tauri.localhost,https://tauri.localhost"
    )]
    pub cors_origins: Vec<String>,

    /// Whether anyone may create an account. Off: only the admin and
    /// accounts that already exist can sign in.
    #[arg(long, env = "BFF_SIGNUP", default_value_t = true, action = clap::ArgAction::Set)]
    pub signup: bool,

    /// Whether visitors may try the server as a guest, without an account.
    #[arg(long, env = "BFF_GUEST_ACCESS", default_value_t = false, action = clap::ArgAction::Set)]
    pub guest_access: bool,

    /// Take a client's address from `X-Forwarded-For`. Only for a BFF that
    /// clients can reach solely through a proxy that sets it.
    #[arg(long, env = "BFF_TRUST_FORWARDED_FOR", default_value_t = false, action = clap::ArgAction::Set)]
    pub trust_forwarded_for: bool,

    /// Sign-ins and sign-ups allowed per client address and minute. 0: no
    /// limit, here and below.
    #[arg(long, env = "BFF_SIGN_INS_PER_MINUTE", default_value_t = 0)]
    pub sign_ins_per_minute: u32,

    /// Guest accounts allowed per client address and hour.
    #[arg(long, env = "BFF_GUESTS_PER_HOUR", default_value_t = 0)]
    pub guests_per_hour: u32,

    /// Other requests that change something, per client address and minute.
    #[arg(long, env = "BFF_WRITES_PER_MINUTE", default_value_t = 0)]
    pub writes_per_minute: u32,
}
