use std::sync::Arc;

use prill_common::telemetry::TracedChannel;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use prill_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use prill_proto::results::v1::results_service_client::ResultsServiceClient;
use tonic::transport::Channel;

use crate::auth::JwtKeys;
use crate::hub::ProgressHub;
use crate::ratelimit::RateLimiter;

/// Shared by every handler. Cloning is cheap: each gRPC client multiplexes
/// all requests over one HTTP/2 connection. The clients send the caller's
/// trace context along; the bare channels are for health checks.
#[derive(Clone)]
pub struct AppState {
    pub catalog: CatalogServiceClient<TracedChannel>,
    pub catalog_channel: Channel,
    pub orchestrator: OrchestratorServiceClient<TracedChannel>,
    pub orchestrator_channel: Channel,
    pub results: ResultsServiceClient<TracedChannel>,
    pub results_channel: Channel,
    /// Live progress fan-out (one Redis connection per BFF).
    pub progress: ProgressHub,
    pub jwt: JwtKeys,
    pub rate_limiter: RateLimiter,
    pub settings: Arc<Settings>,
}

#[derive(Debug)]
pub struct Settings {
    pub cookie_secure: bool,
    pub max_upload_bytes: usize,
    /// Origins allowed to call the API cross-origin (the desktop app).
    pub cors_origins: Vec<axum::http::HeaderValue>,
    pub signup: bool,
    pub guest_access: bool,
    pub trust_forwarded_for: bool,
}
