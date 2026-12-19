//! Router and middleware assembly, shared by `main` and the tests.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use prill_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use prill_proto::results::v1::results_service_client::ResultsServiceClient;
use tonic::transport::{Channel, Endpoint};
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use crate::auth::JwtKeys;
use crate::config::Config;
use crate::error::ApiError;
use crate::hub::ProgressHub;
use crate::routes::{auth, datasets, evals, health, provider_models, runs};
use crate::state::{AppState, Settings};

const REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Builds state with lazily-connected channels: the BFF starts even if a
/// backend is down, and `/readyz` reports it until it comes up. Must be
/// called inside a Tokio runtime (the progress hub runs as a task).
pub fn state(cfg: &Config) -> anyhow::Result<AppState> {
    let channel = |url: &str| -> anyhow::Result<Channel> {
        Ok(Endpoint::from_shared(url.to_owned())?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(cfg.request_timeout_secs))
            .connect_lazy())
    };
    let catalog = channel(&cfg.catalog_url)?;
    let orchestrator = channel(&cfg.orchestrator_url)?;
    let results = channel(&cfg.results_url)?;
    let redis = redis::Client::open(cfg.redis_url.as_str())?;
    Ok(AppState {
        catalog: CatalogServiceClient::new(catalog.clone()),
        catalog_channel: catalog,
        orchestrator: OrchestratorServiceClient::new(orchestrator.clone()),
        orchestrator_channel: orchestrator,
        results: ResultsServiceClient::new(results.clone()),
        results_channel: results,
        progress: ProgressHub::start(redis),
        jwt: JwtKeys::new(&cfg.jwt_secret, Duration::from_secs(cfg.jwt_ttl_secs))?,
        settings: Arc::new(Settings {
            cookie_secure: cfg.cookie_secure,
            max_upload_bytes: cfg.max_upload_bytes,
        }),
    })
}

/// Serves the built single-page app: real files as they are, and
/// `index.html` for any other path, so client-side routes like `/runs/42`
/// survive a reload.
fn web_app(dir: &Path) -> ServeDir<ServeFile> {
    ServeDir::new(dir).fallback(ServeFile::new(dir.join("index.html"))).append_index_html_on_directories(true)
}

/// Vite puts a content hash in every asset's file name, so assets can be
/// cached forever; `index.html` (which names them) must always be revalidated.
async fn cache_headers(req: Request, next: Next) -> Response {
    let immutable = req.uri().path().starts_with("/assets/");
    let mut res = next.run(req).await;
    let html = res
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/html"));
    let value = if immutable && res.status().is_success() && !html {
        Some("public, max-age=31536000, immutable")
    } else if html {
        Some("no-cache")
    } else {
        None
    };
    if let Some(v) = value {
        res.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static(v));
    }
    res
}

/// The whole app. `web_dir`, when set, is the built web app to serve at `/`.
pub fn router(state: AppState, request_timeout: Duration, web_dir: Option<&Path>) -> Router {
    // Multipart framing adds a little on top of the file itself.
    let upload_limit = DefaultBodyLimit::max(state.settings.max_upload_bytes + 64 * 1024);

    let api = Router::new()
        .route("/auth/register", post(auth::register))
        .route("/auth/login", post(auth::login))
        .route("/auth/logout", post(auth::logout))
        .route("/auth/me", get(auth::me))
        .route("/provider-models", get(provider_models::list).post(provider_models::create))
        .route("/provider-models/{id}", get(provider_models::get).patch(provider_models::update))
        .route("/datasets", get(datasets::list).post(datasets::create).layer(upload_limit))
        .route("/datasets/{id}", get(datasets::get))
        .route("/datasets/{id}/versions", post(datasets::create_version).layer(upload_limit))
        .route("/dataset-versions/{id}/samples", get(datasets::samples))
        .route("/evals", get(evals::list).post(evals::create))
        .route("/evals/preview", post(evals::preview))
        .route("/evals/{id}", get(evals::get))
        .route("/evals/{id}/versions", post(evals::create_version))
        .route("/evals/{id}/snapshot", get(evals::snapshot))
        .route("/runs", get(runs::list).post(runs::create))
        .route("/runs/{id}", get(runs::get))
        .route("/runs/{id}/cancel", post(runs::cancel))
        .route("/runs/{id}/rerun-errors", post(runs::rerun_errors))
        .route("/runs/{id}/summary", get(runs::summary))
        .route("/runs/{id}/results", get(runs::results))
        .route("/runs/{id}/events", get(runs::events))
        // Unknown API paths are JSON 404s, never the web app's index page.
        .fallback(|| async { ApiError::new(StatusCode::NOT_FOUND, "not_found", "no such endpoint") });

    let app = Router::new()
        .nest("/api/v1", api)
        .route("/healthz", get(health::live))
        .route("/readyz", get(health::ready))
        .with_state(state);
    let app = match web_dir {
        Some(dir) => app
            // A missing asset is a 404, not the index page.
            .nest_service("/assets", ServeDir::new(dir.join("assets")))
            .fallback_service(web_app(dir))
            .layer(middleware::from_fn(cache_headers)),
        None => app,
    };
    app
        // Outermost first: assign an ID, log with it, echo it back.
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, request_timeout))
        .layer(PropagateRequestIdLayer::new(REQUEST_ID))
        .layer(TraceLayer::new_for_http().make_span_with(|req: &axum::http::Request<_>| {
            let id = req.headers().get(&REQUEST_ID).and_then(|v| v.to_str().ok()).unwrap_or("-");
            tracing::info_span!("http", method = %req.method(), path = %req.uri().path(), request_id = %id)
        }))
        .layer(SetRequestIdLayer::new(REQUEST_ID, MakeRequestUuid))
}
