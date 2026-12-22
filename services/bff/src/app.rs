//! Router and middleware assembly, shared by `main` and the tests.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{DefaultBodyLimit, MatchedPath, Request};
use axum::http::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use prill_common::telemetry::{self, traced};
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use prill_proto::orchestrator::v1::orchestrator_service_client::OrchestratorServiceClient;
use prill_proto::results::v1::results_service_client::ResultsServiceClient;
use tonic::transport::{Channel, Endpoint};
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use tracing::Span;

use crate::auth::JwtKeys;
use crate::config::Config;
use crate::error::ApiError;
use crate::hub::ProgressHub;
use crate::ratelimit::{RateLimiter, limit_writes};
use crate::routes::{auth, datasets, evals, guest, health, provider_models, runs};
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
    let cors_origins = cfg
        .cors_origins
        .iter()
        .map(|o| o.trim())
        .filter(|o| !o.is_empty())
        .map(|o| {
            HeaderValue::from_str(o).map_err(|_| anyhow::anyhow!("invalid BFF_CORS_ORIGINS entry {o:?}"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(AppState {
        catalog: CatalogServiceClient::new(traced(catalog.clone())),
        catalog_channel: catalog,
        orchestrator: OrchestratorServiceClient::new(traced(orchestrator.clone())),
        orchestrator_channel: orchestrator,
        results: ResultsServiceClient::new(traced(results.clone())),
        results_channel: results,
        rate_limiter: RateLimiter::new(redis.clone(), cfg.into())?,
        progress: ProgressHub::start(redis),
        jwt: JwtKeys::new(&cfg.jwt_secret, Duration::from_secs(cfg.jwt_ttl_secs))?,
        settings: Arc::new(Settings {
            cookie_secure: cfg.cookie_secure,
            max_upload_bytes: cfg.max_upload_bytes,
            cors_origins,
            signup: cfg.signup,
            guest_access: cfg.guest_access,
            trust_forwarded_for: cfg.trust_forwarded_for,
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

/// The span for one API request: a child of the caller's span if it sent
/// a `traceparent`. Health checks and the web app's files get none.
fn request_span(req: &axum::http::Request<axum::body::Body>) -> Span {
    let path = req.uri().path();
    if !path.starts_with("/api/") {
        return Span::none();
    }
    let id = req.headers().get(&REQUEST_ID).and_then(|v| v.to_str().ok()).unwrap_or("-");
    let span = tracing::info_span!(
        "http request",
        otel.name = %format!("{} {path}", req.method()),
        otel.kind = "server",
        http.request.method = %req.method(),
        url.path = %path,
        http.route = tracing::field::Empty,
        http.response.status_code = tracing::field::Empty,
        request_id = %id,
        trace_id = tracing::field::Empty,
    );
    match req.headers().get(telemetry::TRACEPARENT).and_then(|v| v.to_str().ok()) {
        Some(tp) => telemetry::set_parent(&span, tp),
        None => telemetry::record_trace_id(&span),
    }
    span
}

/// Names the request's span after its route (`GET /api/v1/runs/{id}`, not
/// the run's id), and records `http_server_requests_total` and
/// `http_server_duration_seconds` by route. For an event stream the
/// duration is the time to its first byte.
async fn observe(matched: MatchedPath, req: Request, next: Next) -> Response {
    let method = req.method().to_string();
    let route = matched.as_str().to_owned();
    Span::current().record("otel.name", format!("{method} {route}")).record("http.route", route.as_str());
    let started = Instant::now();
    let res = next.run(req).await;
    let status = res.status().as_u16().to_string();
    metrics::counter!(
        "http_server_requests_total",
        "method" => method.clone(),
        "route" => route.clone(),
        "status" => status,
    )
    .increment(1);
    metrics::histogram!("http_server_duration_seconds", "method" => method, "route" => route)
        .record(started.elapsed().as_secs_f64());
    res
}

/// Lets the desktop app call the API from its own origin. Only bearer
/// tokens work cross-origin: credentials (cookies) are not allowed, so a
/// listed origin gains nothing a token wouldn't already give it.
fn cors(origins: &[HeaderValue]) -> Option<CorsLayer> {
    (!origins.is_empty()).then(|| {
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins.iter().cloned()))
            .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::DELETE])
            .allow_headers([
                AUTHORIZATION,
                CONTENT_TYPE,
                ACCEPT,
                HeaderName::from_static(telemetry::TRACEPARENT),
            ])
            .expose_headers([REQUEST_ID])
            .max_age(Duration::from_secs(600))
    })
}

/// The whole app. `web_dir`, when set, is the built web app to serve at `/`.
pub fn router(state: AppState, request_timeout: Duration, web_dir: Option<&Path>) -> Router {
    // Multipart framing adds a little on top of the file itself.
    let upload_limit = DefaultBodyLimit::max(state.settings.max_upload_bytes + 64 * 1024);
    let cors = cors(&state.settings.cors_origins);

    let api = Router::new()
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
        .route("/runs/{base}/compare/{candidate}", get(runs::compare))
        .route("/runs/{base}/compare/{candidate}/samples", get(runs::compared_samples))
        .route_layer(middleware::from_fn_with_state(state.clone(), limit_writes))
        // Added after that layer: signing in has limits of its own, and
        // signing out none.
        .route("/version", get(health::version))
        .route("/auth/options", get(auth::options))
        .route("/auth/register", post(auth::register))
        .route("/auth/login", post(auth::login))
        .route("/auth/guest", post(guest::create))
        .route("/auth/logout", post(auth::logout))
        .route("/auth/me", get(auth::me))
        // Every matched route is counted and timed, and names its span.
        .route_layer(middleware::from_fn(observe))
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
    // Preflights are answered before routing, so they never reach a handler.
    let app = match cors {
        Some(cors) => app.layer(cors),
        None => app,
    };
    app
        // Outermost first: assign an ID, log with it, echo it back.
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, request_timeout))
        .layer(PropagateRequestIdLayer::new(REQUEST_ID))
        .layer(TraceLayer::new_for_http().make_span_with(request_span).on_response(
            |res: &Response, _latency: Duration, span: &Span| {
                span.record("http.response.status_code", res.status().as_u16());
            },
        ))
        .layer(SetRequestIdLayer::new(REQUEST_ID, MakeRequestUuid))
}
