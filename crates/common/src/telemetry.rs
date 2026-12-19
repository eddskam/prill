//! Logs, traces and metrics for every service.
//!
//! * **Logs** go to stdout, pretty or JSON (`LOG_FORMAT`), filtered by
//!   `RUST_LOG`.
//! * **Traces** are exported over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is
//!   set (Jaeger in development), and not at all otherwise, so tests and
//!   CI need no collector. Sampling follows the standard
//!   `OTEL_TRACES_SAMPLER` variables; the default keeps every trace.
//! * **Metrics** are served for Prometheus to scrape, on the address each
//!   service's config names (see [`serve_metrics`]).
//!
//! Trace context crosses service boundaries as a W3C `traceparent`: in gRPC
//! metadata ([`PropagateTrace`], [`grpc_server_span`]), in Kafka headers
//! (see `prill-messaging`), and in the Orchestrator's runs table, so the
//! tasks its outbox relay publishes later still belong to the request that
//! created the run.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use std::time::Instant;

use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use opentelemetry::propagation::TextMapPropagator as _;
use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{EnvFilter, fmt, prelude::*};

/// The header (and gRPC metadata key) that carries trace context.
pub const TRACEPARENT: &str = "traceparent";

/// Output format for logs. JSON is for containers and log shippers; pretty is
/// for a developer's terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Json,
    Pretty,
}

impl LogFormat {
    /// Reads `LOG_FORMAT` (`json` | `pretty`), defaulting to pretty.
    pub fn from_env() -> Self {
        match std::env::var("LOG_FORMAT").as_deref() {
            Ok("json") => Self::Json,
            _ => Self::Pretty,
        }
    }
}

/// Keeps the trace exporter alive. Dropping it flushes the spans still
/// buffered, so hold it until `main` returns.
#[must_use = "dropping the guard stops trace export"]
pub struct Telemetry {
    provider: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// Whether traces are being exported.
    pub fn exporting(&self) -> bool {
        self.provider.is_some()
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take()
            && let Err(e) = provider.shutdown()
        {
            eprintln!("trace export did not shut down cleanly: {e}");
        }
    }
}

/// Installs the global tracing subscriber. Verbosity comes from `RUST_LOG`
/// (default `info`). Every log line carries the service name so logs from
/// several services can be interleaved and still told apart, and, in JSON,
/// the fields of the spans it is in (`trace_id` among them).
pub fn init(service: &'static str) -> Telemetry {
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    let provider = match std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT") {
        Ok(endpoint) if !endpoint.trim().is_empty() => match tracer_provider(service) {
            Ok(p) => Some(p),
            Err(e) => {
                eprintln!("traces won't be exported: {e}");
                None
            }
        },
        _ => None,
    };
    let otel = provider.as_ref().map(|p| {
        tracing_opentelemetry::layer()
            .with_tracer(p.tracer(service))
            .with_location(false)
            .with_threads(false)
            .with_error_events_to_status(true)
    });

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let registry = tracing_subscriber::registry().with(filter).with(otel);
    match LogFormat::from_env() {
        LogFormat::Json => {
            registry.with(fmt::layer().json().with_current_span(true).flatten_event(true)).init()
        }
        LogFormat::Pretty => registry.with(fmt::layer().compact()).init(),
    }
    tracing::info!(service, exporting_traces = provider.is_some(), "telemetry initialised");
    Telemetry { provider }
}

fn tracer_provider(
    service: &'static str,
) -> Result<SdkTracerProvider, opentelemetry_otlp::ExporterBuildError> {
    // The endpoint, timeout and headers come from the standard OTEL_EXPORTER_OTLP_* variables.
    let exporter = opentelemetry_otlp::SpanExporter::builder().with_tonic().build()?;
    let resource = opentelemetry_sdk::Resource::builder().with_service_name(service).build();
    Ok(SdkTracerProvider::builder().with_batch_exporter(exporter).with_resource(resource).build())
}

// ---------- trace context ----------

/// The `traceparent` of the current span, if it is being traced.
pub fn traceparent() -> Option<String> {
    traceparent_of(&Span::current())
}

/// The `traceparent` of `span`, if it is being traced.
pub fn traceparent_of(span: &Span) -> Option<String> {
    let cx = span.context();
    if !cx.span().span_context().is_valid() {
        return None;
    }
    let mut carrier = HashMap::new();
    TraceContextPropagator::new().inject_context(&cx, &mut carrier);
    carrier.remove(TRACEPARENT)
}

/// The trace id of `span`, in the hex form Jaeger shows, if it is traced.
pub fn trace_id_of(span: &Span) -> Option<String> {
    let cx = span.context();
    let sc = cx.span().span_context().clone();
    sc.is_valid().then(|| sc.trace_id().to_string())
}

fn remote_context(traceparent: &str) -> opentelemetry::Context {
    let carrier = HashMap::from([(TRACEPARENT.to_owned(), traceparent.to_owned())]);
    TraceContextPropagator::new().extract(&carrier)
}

/// Makes `span` a child of the remote span `traceparent` names. Call it
/// before the span is first entered. Does nothing for a malformed value
/// or when traces aren't exported.
pub fn set_parent(span: &Span, traceparent: &str) {
    let cx = remote_context(traceparent);
    if cx.span().span_context().is_valid() {
        let _ = span.set_parent(cx);
    }
    record_trace_id(span);
}

/// Links `span` to the remote span `traceparent` names, without making it a
/// child: for work caused by a trace but too large to sit inside it.
pub fn add_link(span: &Span, traceparent: &str) {
    let cx = remote_context(traceparent);
    span.add_link(cx.span().span_context().clone());
    record_trace_id(span);
}

/// Fills in the span's `trace_id` field (if it declares one), so JSON logs
/// written inside it can be matched to the trace.
pub fn record_trace_id(span: &Span) {
    if let Some(id) = trace_id_of(span) {
        span.record("trace_id", id);
    }
}

// ---------- gRPC ----------

/// A gRPC client interceptor that sends the caller's trace context along.
#[derive(Debug, Clone, Copy, Default)]
pub struct PropagateTrace;

impl tonic::service::Interceptor for PropagateTrace {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(value) = traceparent().and_then(|tp| tp.parse().ok()) {
            req.metadata_mut().insert(TRACEPARENT, value);
        }
        Ok(req)
    }
}

/// A channel whose calls carry the caller's trace context.
pub type TracedChannel =
    tonic::service::interceptor::InterceptedService<tonic::transport::Channel, PropagateTrace>;

/// Wraps `channel` so its calls carry the caller's trace context.
pub fn traced(channel: tonic::transport::Channel) -> TracedChannel {
    tonic::service::interceptor::InterceptedService::new(channel, PropagateTrace)
}

/// The span for one incoming gRPC call, as a child of the caller's span.
/// For `tonic::transport::Server::trace_fn`. Health checks get none.
pub fn grpc_server_span<B>(req: &http::Request<B>) -> Span {
    let path = req.uri().path();
    if path.starts_with("/grpc.health.") {
        return Span::none();
    }
    let (service, method) = split_grpc_path(path);
    let span = tracing::info_span!(
        "grpc request",
        otel.name = %path.trim_start_matches('/'),
        otel.kind = "server",
        rpc.system = "grpc",
        rpc.service = %service,
        rpc.method = %method,
        trace_id = tracing::field::Empty,
    );
    match req.headers().get(TRACEPARENT).and_then(|v| v.to_str().ok()) {
        Some(tp) => set_parent(&span, tp),
        None => record_trace_id(&span),
    }
    span
}

/// `/prill.catalog.v1.CatalogService/GetEval` → (`prill.catalog.v1.CatalogService`, `GetEval`).
fn split_grpc_path(path: &str) -> (&str, &str) {
    path.trim_start_matches('/').split_once('/').unwrap_or((path, ""))
}

// ---------- metrics ----------

/// Histogram buckets for every `*_seconds` metric: from a fast database
/// call to a slow model answer.
const SECONDS_BUCKETS: &[f64] =
    &[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0];

/// Serves `/metrics` for Prometheus on `addr` and installs the global
/// metrics recorder. Every series carries a `service` label. Without an
/// address, metrics are recorded nowhere. A port that is already taken
/// (a second Worker on one machine, say) costs that process its metrics,
/// not its life. Call it inside the Tokio runtime.
pub fn serve_metrics(service: &'static str, addr: Option<SocketAddr>) {
    let Some(addr) = addr else { return };
    let built = PrometheusBuilder::new()
        .with_http_listener(addr)
        .add_global_label("service", service)
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), SECONDS_BUCKETS)
        .and_then(PrometheusBuilder::build);
    let (recorder, exporter) = match built {
        Ok(parts) => parts,
        Err(e) => {
            tracing::warn!(%addr, error = %e, "metrics won't be served");
            return;
        }
    };
    if metrics::set_global_recorder(recorder).is_err() {
        tracing::warn!("a metrics recorder was already installed");
        return;
    }
    tokio::spawn(async move {
        if let Err(e) = exporter.await {
            tracing::warn!(error = ?e, "metrics endpoint stopped");
        }
    });
    tracing::info!(%addr, "serving metrics at /metrics");
}

/// A tower layer for gRPC servers that records each call's count, status and
/// duration: `rpc_server_requests_total` and `rpc_server_duration_seconds`.
///
/// The status comes from the response headers. A failed call carries it
/// there; a successful unary call only sends it in the trailers, after the
/// body, so a response without one counts as `OK`.
#[derive(Debug, Clone, Copy, Default)]
pub struct GrpcMetricsLayer;

impl<S> tower::Layer<S> for GrpcMetricsLayer {
    type Service = GrpcMetrics<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcMetrics { inner }
    }
}

#[derive(Debug, Clone)]
pub struct GrpcMetrics<S> {
    inner: S,
}

impl<S, B, RB> tower::Service<http::Request<B>> for GrpcMetrics<S>
where
    S: tower::Service<http::Request<B>, Response = http::Response<RB>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let path = req.uri().path().to_owned();
        let started = Instant::now();
        let fut = self.inner.call(req);
        Box::pin(async move {
            let res = fut.await;
            if !path.starts_with("/grpc.health.") {
                let code = match &res {
                    Ok(r) => r
                        .headers()
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<i32>().ok())
                        .map_or("OK", grpc_code_name),
                    Err(_) => "UNAVAILABLE",
                };
                let (service, method) = split_grpc_path(&path);
                let (service, method) = (service.to_owned(), method.to_owned());
                metrics::counter!(
                    "rpc_server_requests_total",
                    "rpc_service" => service.clone(),
                    "rpc_method" => method.clone(),
                    "grpc_code" => code,
                )
                .increment(1);
                metrics::histogram!(
                    "rpc_server_duration_seconds",
                    "rpc_service" => service,
                    "rpc_method" => method,
                )
                .record(started.elapsed().as_secs_f64());
            }
            res
        })
    }
}

/// The canonical name of a gRPC status code.
pub fn grpc_code_name(code: i32) -> &'static str {
    match code {
        0 => "OK",
        1 => "CANCELLED",
        2 => "UNKNOWN",
        3 => "INVALID_ARGUMENT",
        4 => "DEADLINE_EXCEEDED",
        5 => "NOT_FOUND",
        6 => "ALREADY_EXISTS",
        7 => "PERMISSION_DENIED",
        8 => "RESOURCE_EXHAUSTED",
        9 => "FAILED_PRECONDITION",
        10 => "ABORTED",
        11 => "OUT_OF_RANGE",
        12 => "UNIMPLEMENTED",
        13 => "INTERNAL",
        14 => "UNAVAILABLE",
        15 => "DATA_LOSS",
        16 => "UNAUTHENTICATED",
        _ => "UNKNOWN",
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use tracing::Instrument as _;

    use super::*;

    const REMOTE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const REMOTE_TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    /// A subscriber that exports spans to memory.
    fn subscriber() -> (impl tracing::Subscriber + Send + Sync, InMemorySpanExporter, SdkTracerProvider) {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        (subscriber, exporter, provider)
    }

    #[test]
    fn a_child_of_a_remote_span_keeps_its_trace() {
        let (subscriber, _, _provider) = subscriber();
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("child", trace_id = tracing::field::Empty);
            set_parent(&span, REMOTE);
            let tp = traceparent_of(&span).expect("traced");
            assert!(tp.starts_with(&format!("00-{REMOTE_TRACE}-")), "{tp}");
            assert!(!tp.contains("00f067aa0ba902b7"), "it is a new span in the same trace: {tp}");
            assert_eq!(trace_id_of(&span).as_deref(), Some(REMOTE_TRACE));
        });
    }

    #[test]
    fn a_linked_span_starts_its_own_trace() {
        let (subscriber, exporter, provider) = subscriber();
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("linked");
            add_link(&span, REMOTE);
            let tp = traceparent_of(&span).expect("traced");
            assert!(!tp.contains(REMOTE_TRACE), "{tp}");
        });
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].links.len(), 1);
        assert_eq!(spans[0].links[0].span_context.trace_id().to_string(), REMOTE_TRACE);
    }

    #[test]
    fn nothing_is_propagated_without_tracing() {
        let span = tracing::info_span!("untraced");
        set_parent(&span, REMOTE);
        assert_eq!(traceparent_of(&span), None);
    }

    #[test]
    fn a_malformed_traceparent_is_ignored() {
        let (subscriber, _, _provider) = subscriber();
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("child");
            set_parent(&span, "not-a-traceparent");
            let tp = traceparent_of(&span).expect("still traced, as a new trace");
            assert!(!tp.contains(REMOTE_TRACE));
        });
    }

    #[tokio::test]
    async fn trace_context_crosses_a_grpc_call() {
        use tonic::service::Interceptor as _;
        let (subscriber, _, _provider) = subscriber();
        let _guard = tracing::subscriber::set_default(subscriber);

        let span = tracing::info_span!("caller");
        set_parent(&span, REMOTE);
        let req = async { PropagateTrace.call(tonic::Request::new(())).unwrap() }.instrument(span).await;
        let sent = req.metadata().get(TRACEPARENT).expect("traceparent sent").to_str().unwrap().to_owned();
        assert!(sent.starts_with(&format!("00-{REMOTE_TRACE}-")), "{sent}");

        // And the server side picks it up.
        let incoming = http::Request::builder()
            .uri("/prill.catalog.v1.CatalogService/GetEval")
            .header(TRACEPARENT, sent)
            .body(())
            .unwrap();
        let server = grpc_server_span(&incoming);
        assert_eq!(trace_id_of(&server).as_deref(), Some(REMOTE_TRACE));
    }

    #[test]
    fn health_checks_get_no_span() {
        let req = http::Request::builder().uri("/grpc.health.v1.Health/Check").body(()).unwrap();
        assert!(grpc_server_span(&req).is_none());
    }

    #[test]
    fn grpc_paths_split_into_service_and_method() {
        assert_eq!(
            split_grpc_path("/prill.catalog.v1.CatalogService/GetEval"),
            ("prill.catalog.v1.CatalogService", "GetEval")
        );
        assert_eq!(grpc_code_name(5), "NOT_FOUND");
        assert_eq!(grpc_code_name(99), "UNKNOWN");
    }
}
