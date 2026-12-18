use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde_json::{Value, json};
use tonic::transport::Channel;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

use crate::state::AppState;

/// Liveness: the process is up.
pub async fn live() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

/// Readiness: dependencies answer. A load balancer stops routing here while
/// a backend is unreachable instead of serving errors.
pub async fn ready(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let (catalog, orchestrator, results) = tokio::join!(
        serving(state.catalog_channel.clone()),
        serving(state.orchestrator_channel.clone()),
        serving(state.results_channel.clone()),
    );
    let ok = catalog && orchestrator && results;
    let status = if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    let body = json!({
        "status": if ok { "ok" } else { "degraded" },
        "catalog": catalog,
        "orchestrator": orchestrator,
        "results": results,
    });
    (status, Json(body))
}

async fn serving(channel: Channel) -> bool {
    matches!(
        HealthClient::new(channel).check(HealthCheckRequest { service: String::new() }).await,
        Ok(r) if r.get_ref().status == ServingStatus::Serving as i32
    )
}
