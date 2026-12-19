# 11. Traces, metrics and dashboards

**Status:** Accepted (Day 12)

## Context
A run crosses six processes and two Kafka hops: the BFF calls the
Orchestrator, which reads the Catalog, writes tasks to an outbox, and relays
them to `eval.tasks`; Workers call model providers and publish to
`eval.results`; the Results service records each result and the Orchestrator
advances the task. When a run is slow or a task fails, the question is
always "where?", and until Day 12 the only answer was grepping six logs for
a run id.

Two kinds of question need two tools:

- **What happened to this run (or this request)?** That's a trace: one tree
  of timed spans across every service it touched.
- **How is the system doing?** Throughput, error rates, latency percentiles,
  backlog, spend: numbers over time, aggregated across all runs. That's
  metrics.

## Decisions

### OpenTelemetry traces, exported over OTLP straight to Jaeger
Every service builds its spans with `tracing` (as it already logged) and
`tracing-opentelemetry` turns them into OpenTelemetry spans, exported in
batches over OTLP/gRPC. `prill_common::telemetry::init` sets this up for all
six services the same way.

- **Jaeger v2** (one container, in-memory storage) receives them and serves
  the UI at http://localhost:16686. Its OTLP port is published on host port
  14317, not 4317, like Prill's other uncommon ports.
- **No OpenTelemetry Collector.** The services talk OTLP, so a Collector can
  be put in between later without touching them: point
  `OTEL_EXPORTER_OTLP_ENDPOINT` at it instead. At 100× today's scale it would
  earn its place: tail-based sampling (keep every trace with an error, a
  fraction of the rest), batching away from the services, and fanning out to
  a hosted backend.
- **Off unless configured.** Without `OTEL_EXPORTER_OTLP_ENDPOINT` nothing is
  exported (tests and CI's unit jobs don't need a Jaeger). Sampling follows
  the standard `OTEL_TRACES_SAMPLER` settings; the default keeps every trace.
- Logs carry the `trace_id`, so a log line leads to its trace and back.

### Context crosses gRPC and Kafka as W3C `traceparent`
- **gRPC:** clients are wrapped in an interceptor (`TracedChannel`) that adds
  the current span's `traceparent` to every call; servers start each
  request's span from it (`grpc_server_span`). Health checks get no span.
- **Kafka:** `publish_with_headers` adds a `traceparent` header from the
  current span to every message; consumers start a span from it
  (`consume_span`). A message without the header gets no span, so a consumer
  never starts a trace of its own.
- **The outbox:** the relay that sends tasks runs long after the request that
  created them, so the request's context is stored with the run
  (`runs.trace_parent`, set by CreateRun and RerunErrors) and restored when
  its tasks are sent.

### A run's trace holds its first ~200 tasks; later tasks link back
A run of 10,000 samples against three models is 30,000 tasks, each with
about seven spans: over 200,000 spans in one trace. Jaeger's UI can't draw
that, and nobody reads it. So a task joins the run's trace only while
`sample_ordinal × model_count < 200` (`joins_run_trace`); every later task
starts a trace of its own with a **span link** to the run's. A small run is
one complete trace; a large one is a readable trace of its start plus one
short trace per remaining task, each a click away from the run.

### Span names and attributes follow OpenTelemetry's conventions
HTTP server spans are named `{method} {route}` with the matched route
(`/api/v1/runs/{id}`), never the raw path. gRPC spans use the full method
name; Kafka spans are `{topic} {operation}`. Model calls follow the GenAI
conventions: span `chat {model}` with `gen_ai.provider.name`,
`gen_ai.request.model`, `gen_ai.usage.input_tokens` and so on, so Jaeger
recognizes them (it counts "GenAI calls" per trace). Errors set
`otel.status_code = ERROR` and `error.type`.

### Prometheus metrics from every service; Grafana on top
Each service serves `/metrics` on its own port (`*_METRICS_ADDR`, 9101–9105;
a second Worker on one machine uses 9115, a third 9125) through the
`metrics` crate's Prometheus exporter. Prometheus scrapes them every 5 s
(and Redpanda's own metrics), keeping 7 days.

- **RED for every service:** `http_server_requests_total` and
  `http_server_duration_seconds` by method, route and status in the BFF;
  `rpc_server_requests_total` and `rpc_server_duration_seconds` by service,
  method and gRPC code in the gRPC services (a tower layer, so no handler
  changes).
- **The pipeline:** tasks published and dead-lettered; leases expired (and
  whether the task was retried); the outbox, queued and active-run gauges
  (the Orchestrator samples them every 5 s, helped by a partial index on
  queued tasks); results recorded and ignored; spend by model and role.
- **Providers:** requests by outcome, request duration, tokens in and out,
  and how long calls waited for the shared rate limiter.
- **Consumer lag** comes from Redpanda, computed in the dashboard as each
  partition's high watermark minus the group's committed offset. (Redpanda
  v24.2 has no per-group lag metric of its own.)
- **No run or task ids in labels.** Every distinct label value is a separate
  time series, and Prometheus keeps them all in memory; a label per run
  grows without bound. Per-run numbers come from the Results service (the
  run page), and per-run detail from traces.

One provisioned Grafana dashboard, **Prill overview**
(http://localhost:13000, anonymous read-only), has three rows: Services
(RED), Pipeline (outbox → Kafka → Workers → results, with lag and retries),
and Providers (latency, tokens, spend, rate limiting). Its JSON lives in
`deploy/grafana/dashboards`; Prometheus and Jaeger are provisioned as data
sources.

### The stack starts with `make up`
Jaeger, Prometheus and Grafana are in the same Compose file as the rest of
the infrastructure, so `make up` starts them and `make dev` exports to them
with the settings in `.env.example`. `make smoke` checks that the smoke run
is one trace across the BFF, Orchestrator, Catalog, Worker and Results, and
that every service serves its metrics.

## Consequences
- The local stack has three more containers (about 300 MB of memory between
  them).
- Jaeger keeps traces in memory, so they're gone when it restarts. Fine for
  development; production would use Jaeger with a real store or a hosted
  tracing service, behind a Collector.
- Prometheus scrapes services running on the host through
  `host.docker.internal`, which Docker Desktop provides and Linux gets
  through `extra_hosts: host-gateway`.
- Adding a label to a metric is a decision about memory: anything unbounded
  (ids, user emails, prompts) belongs in a trace or a log, not a label.
