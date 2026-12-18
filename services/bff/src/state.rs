use std::sync::Arc;

use crucible_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use crucible_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use crucible_proto::results::v1::results_service_client::ResultsServiceClient;
use tonic::transport::Channel;

use crate::auth::JwtKeys;
use crate::hub::ProgressHub;

/// Shared by every handler. Cloning is cheap: each gRPC client multiplexes
/// all requests over one HTTP/2 connection.
#[derive(Clone)]
pub struct AppState {
    pub catalog: CatalogServiceClient<Channel>,
    pub catalog_channel: Channel,
    pub orchestrator: OrchestratorServiceClient<Channel>,
    pub orchestrator_channel: Channel,
    pub results: ResultsServiceClient<Channel>,
    pub results_channel: Channel,
    /// Live progress fan-out (one Redis connection per BFF).
    pub progress: ProgressHub,
    pub jwt: JwtKeys,
    pub settings: Arc<Settings>,
}

#[derive(Debug)]
pub struct Settings {
    pub cookie_secure: bool,
    pub max_upload_bytes: usize,
}
