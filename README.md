# Prill

[![CI](https://github.com/eddskam/prill/actions/workflows/ci.yml/badge.svg)](https://github.com/eddskam/prill/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Feddskam%2Fprill%2Fbadges%2Fcoverage.json)](https://github.com/eddskam/prill/actions/workflows/ci.yml?query=branch%3Amaster)
[![Release](https://img.shields.io/github/v/release/eddskam/prill?include_prereleases&sort=semver)](https://github.com/eddskam/prill/releases)
[![License: MIT](https://img.shields.io/github/license/eddskam/prill)](LICENSE)

**A distributed LLM evaluation platform in Rust.** Upload a dataset of
prompts, define an eval (a prompt template and a scorer), and run it against
several models at once. The work spreads over a pool of Workers that share
each provider's rate limits, survive crashes, and stream progress live.
Then compare two runs side by side, sample by sample.

![Prill: upload a dataset, build an eval, run it on two models live, and compare the runs](docs/media/demo.gif)

**[Download](https://github.com/eddskam/prill/releases)** the desktop app
(macOS, Windows) or the self-hosting bundle ·
**[Self-host](docs/self-hosting.md)** with one `docker compose up` ·
**[Run it locally](#quick-start)** in three commands

*A prill is the bead of precious metal left after a fire assay: what
survives the test, and what gets weighed.*

## What it does

- **Datasets and evals, versioned.** Datasets are JSONL, uploaded as a
  stream and immutable once written. Evals pair a prompt template with a
  scorer: exact match, regex, JSON schema, or an LLM judge. Every run pins
  the versions it used.
- **Runs on many models at once.** Anthropic, OpenAI, Ollama, or the
  built-in mock. Each model's requests and tokens per minute are enforced
  across every Worker combined.
- **Live progress.** Pass rate, errors, throughput and time left, per
  model, updated over SSE within about a tenth of a second.
- **Results you can dig into.** Per-model pass rate, mean score, p50/p95
  latency, tokens and cost; every sample's prompt, answer and score.
- **Comparisons.** Which samples regressed, improved or errored between two
  runs, for any pair of models.
- **Failure handling.** Leases, retries, a dead-letter topic,
  cancellation and re-running errors.
- **Observability.** One trace per run in Jaeger, and Grafana dashboards.

## Architecture

```mermaid
flowchart LR
  UI["Web app · desktop app"] -->|REST + SSE| BFF["BFF<br/>axum · JWT · SSE"]
  BFF -->|gRPC| CAT["Catalog"]
  BFF -->|gRPC| ORC["Orchestrator"]
  BFF -->|gRPC| RES["Results"]
  ORC -->|outbox relay: eval.tasks| K[("Kafka<br/>(Redpanda)")]
  K -->|eval.tasks| W["Workers ×N"]
  W -->|eval.results| K
  K -->|eval.results| ORC
  K -->|eval.results| RES
  W -->|calls| P["Anthropic · OpenAI · Ollama · mock"]
  W <-->|shared rate limits| R[("Redis")]
  RES -->|progress| R -->|pub/sub| BFF
  CAT --- DB1[("Postgres")]
  ORC --- DB2[("Postgres")]
  RES --- DB3[("Postgres")]
```

Six Rust services, each owning its own database. The Orchestrator expands a
run into one task per sample per model and publishes them through a
transactional outbox. Stateless Workers call the models and publish
results. The Orchestrator and the Results service each consume those
results, in their own consumer groups and in batches, and record every
task exactly once. [docs/architecture.md](docs/architecture.md) has the
full diagram (Caddy, observability, all five topics), the run sequence and
each service's schema. [ADR 15](docs/adr/0015-services-not-a-modular-monolith.md)
explains why these are services and not one binary.

## Guarantees

Each guarantee comes with the test that proves it. The design behind each
one is in [docs/design.md](docs/design.md).

| Guarantee | How | Proof |
|---|---|---|
| **Nothing lost, nothing counted twice**, however many times a task is delivered or which processes crash | At-least-once delivery, an outbox, and recording where the first result wins | `make chaos`: 5,000 tasks, 2 of 3 Workers `SIGKILL`ed halfway. All 5,000 counted once; both services agree |
| **A stuck task is retried; a run always finishes** | Leases with heartbeats; 3 attempts, then a dead letter | A hanging call retried as attempt 2, 3, then dead-lettered; the run completes |
| **Provider limits hold across all Workers** | Token buckets in Redis, taken atomically; a 429 pauses the model everywhere | Random concurrent callers never exceed the bucket; 3 Worker processes stay within one limit |
| **Small runs aren't starved by big ones** | A window of 500 tasks per run, filled in turns | A small run behind a big one starts within one relay batch |
| **Cancelling stops spending, and both services agree on what counted** | A Redis flag Workers check, and a marker in the ordered result stream | Results after the marker count nowhere |
| **An eval measures the model it names** | No fallback models; refusals and failed judges are errors, never fails | Worker tests against fake Anthropic and OpenAI servers |

## Benchmarks

Prill's own machinery, measured with the mock provider answering instantly,
on an Apple M1 laptop (8 cores, 16 GB) running everything:

| | |
|---|---|
| Pipeline throughput | **3,224 tasks/s** with 1 Worker, **4,363** with 2 (50,000-task runs) |
| Live progress, how far behind | **p50 46–84 ms**, p95 under 200 ms |
| Read API, 32 connections, 857k results stored | **p99 ≤ 58 ms** (run, results page, summary) |
| Chaos: 2 of 3 Workers killed mid-run | **0 lost, 0 double-counted**; 62 duplicates absorbed |

The first run of this benchmark found the pipeline capped at about 450
tasks/s, and slower with more Workers. Batching result writes fixed it
(7–16× faster). [docs/benchmarks.md](docs/benchmarks.md) has the method,
the full tables, the numbers from before the fix, and how to run them:
`make bench`.

## Quick start

Needs Rust (pinned by `rust-toolchain.toml`), Docker and Node 24.

```bash
make setup    # .env, the Cargo tools, the web app's packages
make up       # Postgres, Redpanda, Redis, SeaweedFS, Jaeger, Prometheus, Grafana
make dev      # all six services and the web app; Ctrl-C stops them all
```

Open **http://localhost:5173**, create an account, upload
`examples/datasets/arithmetic.jsonl`, build an eval from it, and run it on
the mock models. Traces are at http://localhost:16686 and dashboards at
http://localhost:13000. [docs/development.md](docs/development.md) covers
real models, ports, single services and the web app's internals.

## Documentation

| | |
|---|---|
| [Architecture](docs/architecture.md) | Services, topics, how a run flows, each service's schema |
| [Design questions](docs/design.md) | Eight hard questions for a system like this, and how Prill answers each |
| [Benchmarks](docs/benchmarks.md) | Throughput, progress lag, read latency, chaos recovery |
| [REST API](docs/api.md) | Every endpoint, SSE, statuses and error kinds |
| [Development](docs/development.md) | Running locally, real models, traces and dashboards, the web app |
| [Testing](docs/testing.md) | What each test suite proves; CI |
| [Self-hosting](docs/self-hosting.md) | One server behind Caddy; deploys, rollbacks and releases |
| [Desktop app](docs/desktop.md) | Installing and building the Tauri app |
| [Decision records](docs/adr/) | Why things are the way they are (below) |

<details>
<summary><b>Architecture decision records</b></summary>

1. [One Postgres server, one database per service](docs/adr/0001-database-per-service.md)
2. [Catalog owns users; the BFF issues stateless JWT sessions](docs/adr/0002-identity-and-sessions.md)
3. [Streamed dataset uploads and append-only versions](docs/adr/0003-dataset-uploads-and-versioning.md)
4. [Build and infrastructure tooling](docs/adr/0004-tooling.md)
5. [Runs: a transactional outbox, Kafka, and idempotent results](docs/adr/0005-runs-outbox-and-kafka.md)
6. [Results, aggregates and live progress](docs/adr/0006-results-and-live-progress.md), and batched recording
7. [The web app](docs/adr/0007-web-app.md)
8. [Failure handling: leases, dead letters, cancellation and re-runs](docs/adr/0008-failure-handling.md)
9. [Rate limits, real providers, fair publishing and the LLM judge](docs/adr/0009-rate-limits-providers-judge.md)
10. [CI, coverage and dependency checks](docs/adr/0010-ci-and-coverage.md)
11. [Traces, metrics and dashboards](docs/adr/0011-observability.md)
12. [Comparing two runs](docs/adr/0012-run-comparison.md)
13. [Images and deployment](docs/adr/0013-images-and-deployment.md)
14. [The desktop app](docs/adr/0014-desktop-app.md)
15. [Services, not a modular monolith](docs/adr/0015-services-not-a-modular-monolith.md)
16. [Guests, and a server open to the public](docs/adr/0016-guests-and-public-demo.md)

</details>

## What I'd change at 100× scale

Prill runs on one machine today, and was built to stay correct as it
grows. These are the changes I'd make, roughly in the order the load would
demand them.

- **Results storage.**
  - Partition `task_results` by time, and move model outputs to object
    storage with only a pointer in Postgres.
  - Compute percentiles from mergeable sketches (t-digest or HDR
    histograms), kept per run and model, instead of exact sorts.
  - For analytics across runs, stream results into a columnar store such as
    ClickHouse.
- **Counter rows.** Batching made each counter row one update per batch.
  At 100×, I'd split each run's counters into shards (say, one per
  partition), summed on read, so no single row is hot.
- **The outbox.**
  - The tasks table doubles as the outbox, and polling it gets expensive
    as it grows. I'd partition tasks by run and drop finished runs'
    partitions after a retention period.
  - Then I'd replace polling with change data capture (Debezium or logical
    replication).
- **Topics per provider.** All tasks share one topic. With many
  providers, a slow or rate-limited provider would hold up partitions that
  others could use. I'd use a topic (or a consumer group) per provider,
  and autoscale Workers on each one's consumer lag.
- **Rate limiting.**
  - Workers would take tokens from Redis in blocks and spend them locally,
    to cut the round trips per call.
  - I'd run Redis Cluster with one hash slot per model.
  - Per-tenant quotas and spend budgets would sit on top of per-model
    limits.
- **Cheaper runs.**
  - Use providers' batch APIs for runs nobody is watching. Anthropic's
    Message Batches cost half as much.
  - Cache identical (prompt, model, parameters) calls across runs, so a
    re-run of an unchanged eval costs nothing.
- **Schema safety.** Run `buf breaking` against the last release in CI, and
  move event schemas to a registry, so "additive only" is checked rather
  than reviewed ([design question 8](docs/design.md#8-evolving-an-event-schema)).
- **High availability.**
  - The Orchestrator already needs no leader, so I'd run replicas in two
    zones, with managed Postgres and read replicas for the Results reads.
  - I'd add a chaos test that kills an Orchestrator replica, not just
    Workers.
- **Observability.** Use tail-based trace sampling, which keeps every slow
  or failed task's trace and a sample of the rest. Today a run's trace
  holds only its first ~200 tasks; later ones get traces of their own,
  linked to it.

## Tech

Rust 1.99 · tokio · axum · tonic/prost (gRPC) · rdkafka on Redpanda ·
sqlx on Postgres 16 · Redis · S3 (SeaweedFS locally) · OpenTelemetry,
Jaeger, Prometheus, Grafana · React 19, TypeScript, Vite, TanStack Query,
Tailwind, shadcn/ui, Recharts · Tauri 2 · Docker, Caddy, GitHub Actions,
GHCR. Tests: nextest, testcontainers, proptest, criterion, Vitest, MSW,
Playwright.

<details>
<summary><b>How it was built: a two-week plan</b></summary>

| Days | Milestone | |
|---|---|---|
| 1–2 | Workspace, infrastructure, proto contracts, Catalog, BFF, auth, migrations | ✅ |
| 3–4 | Orchestrator and Worker with the mock provider; tasks flow through Kafka | ✅ |
| 5 | Results service, aggregates, Redis pub/sub, SSE | ✅ |
| 6–7 | React UI: datasets, eval builder, run launcher, live progress | ✅ |
| 8–9 | Leases, retries, DLQ, idempotency, cancellation, chaos test | ✅ |
| 10 | Distributed rate limiting, real provider adapters, LLM-as-judge | ✅ |
| 11 | CI pipeline, coverage | ✅ |
| 12 | OpenTelemetry tracing, Grafana, run comparison | ✅ |
| 13 | Deployment, multi-arch images, Tauri desktop builds | ✅ |
| 14 | Benchmarks (and the bottleneck they found), docs, demo, v0.1.0 | ✅ |

Every change since Day 11 went through a pull request and CI.

</details>

## License

[MIT](LICENSE)
