# Prill

[![CI](https://github.com/eddskam/prill/actions/workflows/ci.yml/badge.svg)](https://github.com/eddskam/prill/actions/workflows/ci.yml)

*A prill is the bead of precious metal left after a fire assay: what
survives the test, and what gets weighed.*

A distributed LLM evaluation platform in Rust. Upload a dataset of prompts,
define an eval (a prompt template plus a scorer), run it against several
models at once across a pool of workers that respects provider rate limits
and survives crashes, and compare runs side by side.

> **Status: Days 1–11 of a 2-week build.** Done: the infrastructure, the
> Catalog, the BFF REST API, runs end to end (the Orchestrator fans a run
> out into tasks over Kafka; Workers call the model and score the answers),
> the Results service (per-model aggregates, per-sample results, live
> progress over SSE), the React web app, failure handling (task leases,
> retries, a dead-letter topic, cancellation, re-running errors and a chaos
> test that kills Workers mid-run), and real providers: Anthropic, OpenAI
> and Ollama behind a rate limiter shared by every Worker, fair scheduling
> between runs, and LLM-as-judge scoring. Every change now goes through a
> pull request and CI (lint, tests with coverage, a browser test on the full
> stack, dependency checks). Next: tracing, dashboards and run comparison
> (Day 12).

## Architecture

```mermaid
flowchart TB
  UI["React web app<br/>Vite · TanStack Query · EventSource"] -->|REST + SSE| BFF["BFF / API gateway<br/>axum · JWT · streaming uploads"]
  BFF -->|gRPC| CAT["Catalog Svc<br/>users · models · datasets · evals"]
  BFF -->|gRPC| ORC["Orchestrator<br/>runs · expansion · outbox relay"]
  BFF -->|gRPC| RES["Results Svc<br/>per-sample results · aggregates"]
  CAT --- PG[("Postgres: catalog DB")]
  CAT --- S3[("S3 store: dataset files")]
  ORC -->|gRPC: snapshot, samples| CAT
  ORC --- OPG[("Postgres: orchestrator DB")]
  ORC -->|eval.tasks, eval.runs| K[("Redpanda / Kafka")]
  K -->|eval.tasks| W["Workers ×N<br/>provider call · scoring"]
  W -->|eval.results| K
  K -->|eval.results| ORC
  K -->|eval.results, eval.runs| RES
  RES --- RPG[("Postgres: results DB")]
  RES -->|PUBLISH run progress| R[("Redis")]
  R -->|one subscription per BFF| BFF
  W -->|Messages API| M["mock-llm"]
  W -->|Messages / Chat Completions| P["Anthropic · OpenAI · Ollama"]
  W <-->|shared rate limits| R
  CAT -->|model limits| R
```

| Service | Role | Interface | Data |
|---|---|---|---|
| `web` | The React app: datasets, eval builder with live prompt preview, run launcher, live progress, results | `:5173` in development; served by the BFF in production | none |
| `services/bff` | Auth, validation, REST for the UI, streams uploads to the Catalog, serves the built web app | REST `:8000` | none (stateless) |
| `services/catalog` | Users, provider models, versioned datasets and evals, eval snapshots | gRPC `:51051` | `catalog` database, `prill-datasets` bucket |
| `services/orchestrator` | Creates runs, expands them into one task per sample per model, publishes tasks, records results | gRPC `:51052`, Kafka | `orchestrator` database |
| `services/results` | Records every result, keeps per-model aggregates, publishes live progress snapshots | gRPC `:51053`, Kafka, Redis | `results` database |
| `services/worker` | Consumes tasks, waits for the model's shared rate limit, calls the model (with retries), scores the output (asking a judge model for `llm_judge`), publishes results | Kafka, Redis | none (stateless; scale out freely) |
| `services/mock-llm` | Stand-in model provider speaking the Anthropic Messages API shape; tunable accuracy, latency and error rate | HTTP `:8090` | none |
| `crates/proto` | gRPC and event contracts shared by all services | | |
| `crates/evalkit` | Template rendering and scorers, shared by the Catalog (validation) and Workers (scoring) | | |
| `crates/messaging` | Kafka topics, producer/consumer settings, event envelopes | | |
| `crates/common` | Telemetry, shutdown, IDs, pagination cursors | | |
| `crates/testkit` | Test fixtures: Postgres, Redpanda and Redis containers, an in-process Catalog | | |

### How a run flows

1. `POST /runs` → the Orchestrator pins the eval version (and through it
   the dataset version), checks the models, and saves the run as `pending`.
2. The **expander** pages through the dataset's samples and writes one
   task row per sample × model, rendering each prompt once. Its cursor is
   saved with each page, so a crash resumes where it stopped.
3. The **relay** publishes task rows to `eval.tasks` (the tasks table is a
   transactional outbox) and marks them `queued` once Kafka acknowledges.
   It takes runs in turns, and keeps at most 500 unfinished tasks per run
   in Kafka, so a big run can't hold up the runs started after it.
4. **Workers** take a request and its tokens from the model's rate-limit
   buckets in Redis (shared by every Worker), call the model, score the
   answer (an LLM judge is a second call) and publish to `eval.results`. A
   task's offset is committed only after its result is published, so a
   crashed Worker's tasks are redelivered.
5. The Orchestrator's **results consumer** records each result once (a
   redelivered duplicate changes nothing) and completes the run when every
   task is done.
6. The **Results service** reads the same results in its own consumer
   group, along with run events (`RunStarted` with each model's price fixed
   at creation, `RunFinished`) from `eval.runs`. It stores outputs and
   scores, keeps per-model counters, and publishes a progress snapshot to
   Redis at most every 250 ms per run.
7. The **BFF** holds one Redis subscription per run being watched, however
   many browsers are watching, and streams the snapshots over SSE.

Delivery is at least once end to end, and recording is idempotent, which
together give exactly-once counts. See [ADR 5](docs/adr/0005-runs-outbox-and-kafka.md).
[ADR 6](docs/adr/0006-results-and-live-progress.md) covers results and live progress,
[ADR 7](docs/adr/0007-web-app.md) the web app,
[ADR 8](docs/adr/0008-failure-handling.md) failure handling, and
[ADR 9](docs/adr/0009-rate-limits-providers-judge.md) rate limits, providers,
fair scheduling and the judge,
[ADR 10](docs/adr/0010-ci-and-coverage.md) CI, coverage and dependency checks,
[ADR 11](docs/adr/0011-observability.md) traces, metrics and dashboards,
[ADR 12](docs/adr/0012-run-comparison.md) comparing runs,
[ADR 13](docs/adr/0013-images-and-deployment.md) images and deployment, and
[ADR 14](docs/adr/0014-desktop-app.md) the desktop app.

### Guarantees

- **Nothing is lost, nothing is counted twice.** Every task ends with
  exactly one counted outcome (`succeeded`, `failed`, `dead` or
  `cancelled`), however many times it was delivered or which processes
  crashed. A redelivered or late result changes nothing.
- **A stuck task is retried.** A Worker claims a task before calling the
  model (`eval.leases`) and renews the claim every 20 s. If the claim lapses
  for 60 s (the Worker died, hung or panicked), the Orchestrator re-queues
  the task as its next attempt.
- **A run always finishes.** After 3 lost attempts a task goes to the
  `eval.dlq` topic and counts as an error ("gave up after 3 attempts"),
  so one poison task can't hold a run open or keep crashing Workers.
- **Cancelling stops spending.** Workers skip a cancelled run's queued
  tasks without calling the model. Results recorded before the
  cancellation are kept, and both services agree on exactly which ones,
  because the cancellation is a marker in the same ordered stream as the
  results.
- **Provider limits hold across Workers.** However many Workers run, a
  model never gets more requests or tokens per minute than its limits allow.
  Every Worker draws from the same buckets in Redis, and an admin's limit
  change applies at once, to runs already going too. A provider's 429
  pauses that model for every Worker.
- **Runs share the Workers fairly.** A small run started behind a huge one
  gets its first tasks to Workers within one relay batch.
- **An eval measures the model it names.** No fallback to another model. A
  refusal is an error of its own (`refused`), left out of the pass rate like
  every error. A judge that fails or gives no verdict makes the task an
  error, never a fail.
- **Checked under fire:** `make chaos` runs 5,000 tasks on 3 Worker
  processes, kills 2 of them with `SIGKILL` halfway, and checks every
  count in both services and both databases.

Design decisions are in [`docs/adr/`](docs/adr/).

## Quick start

Prerequisites: Rust (pinned by `rust-toolchain.toml`), Docker, Node 24
(pinned by `web/.nvmrc`), `jq` for the smoke test.

```bash
make setup        # .env, the Cargo tools (sqlx-cli, nextest, llvm-cov, deny), the web app's npm packages
make up           # Postgres, Redpanda (+ console on :18080), Redis, SeaweedFS, Jaeger, Prometheus, Grafana
make dev          # all six services plus the web app; Ctrl-C stops them all
```

Open **http://localhost:5173**, create an account, upload
`examples/datasets/arithmetic.jsonl`, build an eval from it and run it
against the mock models. To add or price models, sign in as the seeded admin
(`ADMIN_EMAIL` / `ADMIN_PASSWORD` in `.env`).

Prill's containers publish uncommon host ports (Postgres 15432, Redis
16379, Kafka 29092, Redpanda Console 18080, SeaweedFS 8333, Jaeger 16686 and
OTLP 14317, Prometheus 19090, Grafana 13000; gRPC services on 51051–51053,
metrics on 9101–9105), so it runs alongside other projects using the defaults. If
something else holds one of them anyway, `make dev` says what and stops.

### Real models

Workers call real providers only with keys in their environment (`.env`):

```bash
ANTHROPIC_API_KEY=...          # Anthropic models
OPENAI_API_KEY=...             # OpenAI models
OLLAMA_URL=http://127.0.0.1:11434   # a local Ollama server
```

Then, as the admin, add the model on the Models page with its name, its
per-minute request and token limits, and its prices. Keys stay in the
Workers' environment and are never stored in a database or sent through
Kafka. Real calls cost money; the mock needs no key.

To exercise the API without the browser, in a **second** terminal tab:

```bash
make smoke        # exercises the API end to end: a two-model run, a comparison, traces and metrics
```

`make run-catalog`, `run-orchestrator`, `run-worker`, `run-results`,
`run-mock-llm` and `run-bff` start one service each, if you'd rather watch them in separate
tabs. Start `make run-worker` in several tabs to watch Workers share the
load. Watch the topics in the Redpanda Console at http://localhost:18080.

`make help` lists every command.

### Traces and dashboards

With `make up` and the settings from `.env.example`, every service sends
traces to Jaeger and serves Prometheus metrics ([ADR 11](docs/adr/0011-observability.md)):

- **http://localhost:16686** (Jaeger): pick service `bff` and operation
  `POST /api/v1/runs` to see a run as one trace, from the API call through
  the Orchestrator, the Catalog, Kafka, the Workers' model calls and the
  Results service. Runs bigger than ~200 tasks keep their first tasks in the
  run's trace; later tasks get their own traces, linked to it.
- **http://localhost:13000** (Grafana, no login needed to view): the
  **Prill overview** dashboard: request rates, errors and latency for every
  service; the task pipeline (outbox, Kafka lag, Workers, retries, dead
  letters); and providers (latency, tokens, spend, rate-limit waits).
- **http://localhost:19090** (Prometheus) to query the metrics directly.

If your `.env` predates these settings, `make dev` lists the ones it's
missing; copy them from `.env.example`.

## Self-host

Every service is published as a multi-arch image (amd64 and arm64) on
GHCR: `ghcr.io/eddskam/prill-{bff,catalog,orchestrator,results,worker,mock-llm}`,
tagged by release (`0.1.0`, `latest`) and `edge` for master
([ADR 13](docs/adr/0013-images-and-deployment.md)).
[`deploy/prod`](deploy/prod) runs all of Prill on one machine behind Caddy,
which gets an HTTPS certificate by itself. A 4 vCPU / 8 GB server is
plenty; idle, the whole stack uses under 1 GB.

On a server with Docker and ports 80 and 443 open, from a clone of this
repository:

```bash
scripts/prod-init.sh prill.example.com    # once: deploy/prod/.env with fresh secrets
cd deploy/prod && docker compose up -d --wait
```

No domain? Use the server's IP with [sslip.io](https://sslip.io), such as
`203-0-113-7.sslip.io`. The admin login is `ADMIN_EMAIL` /
`ADMIN_PASSWORD` in `deploy/prod/.env`.

- **Only Caddy is public.** The app is at `/` and read-only dashboards are
  at `/grafana`. Jaeger and Prometheus listen on the server's loopback:
  `ssh -L 16686:localhost:16686 -L 19090:localhost:19090 <server>`.
- **Limits for a public demo:** members may start runs of up to 5,000
  tasks, and 3 at a time (`ORCH_MAX_TASKS_PER_RUN`,
  `ORCH_MAX_ACTIVE_RUNS_PER_USER`); admins aren't limited. With no provider
  keys in `.env`, only the mock models run.
- **Updating** is `scripts/deploy.sh <user@server> <version>` from your
  machine: it copies the production files, pulls the images, restarts what
  changed and waits for `/readyz`. The `deploy` workflow does the same from
  GitHub Actions once a `production` environment has the SSH secrets (see
  [deploy.yml](.github/workflows/deploy.yml)). A rollback is a deploy of the
  previous version.

To try it on your own machine, use `localhost` as the domain and
`HTTP_PORT=18080`, `HTTPS_PORT=18443` in `deploy/prod/.env` (stop `make up`
first: Jaeger and Prometheus use the same ports). `make images` builds the
images on your machine, tagged `dev`: set `PRILL_VERSION=dev` to run them.

## Desktop app

[`desktop/`](desktop) wraps the web app in a native window with Tauri 2:
a universal `.dmg` for macOS 11+ and an `.msi` for Windows, attached to
each [release](https://github.com/eddskam/prill/releases)
([ADR 14](docs/adr/0014-desktop-app.md)). On first launch it asks for a
server: a hosted Prill, or `http://localhost:8000` for `make dev` on the
same machine. It signs in with a bearer token kept in the macOS Keychain
or Windows Credential Manager.

The installers aren't signed with a paid certificate, so the first launch
needs one extra step. On macOS, open the app, then **System Settings →
Privacy & Security → Open Anyway**. On Windows, SmartScreen's **More info
→ Run anyway**.

To build it yourself (Rust, Node 24, and on Windows the WebView2 runtime,
which Windows 11 includes):

```bash
cd desktop && npm ci && npm run dev     # with `make dev` running: connect to http://localhost:5173
cd desktop && npm run build             # the installer for this machine, in src-tauri/target/release/bundle
```

## Releases

Pushing a tag `v1.2.3` runs the [release workflow](.github/workflows/release.yml):
multi-arch images tagged `1.2.3`, `1.2` and `latest`; the desktop
installers; a GitHub Release with them, a self-hosting bundle and
`SHA256SUMS`; then a deploy to production, if one is configured. A tag
like `v1.2.3-rc.1` makes a pre-release, which isn't deployed.

## Web app

`web/` is React 19 + TypeScript (strict) built with Vite, styled with
Tailwind and shadcn/ui components, with charts in Recharts.

- **One origin.** In development Vite forwards `/api` (SSE included) to the
  BFF; in production the BFF serves the built app (`make web-build`, then
  `BFF_WEB_DIR=web/dist`), with `index.html` for client routes and
  long-lived caching for hashed assets. The httpOnly session cookie just
  works, and there is no CORS to configure.
- **Types generated from Rust.** `web/src/api/generated` is written by
  [ts-rs](https://github.com/Aleph-Alpha/ts-rs) from the BFF's JSON types; a
  test fails if the committed copy is stale (`make web-types` regenerates it).
- **Server state in TanStack Query.** No other global store. Lists page with
  the API's cursors.
- **Live progress.** The run page opens one `EventSource`; each snapshot is
  written into the query cache, and the stream is closed on `end` (left
  open, `EventSource` would reconnect forever). The runs list polls every
  3 s only while a run is active: browsers allow 6 HTTP/1.1 connections per
  site, so a stream per row would starve every other request.
- **Comparing runs.** Tick two runs on the runs list (or press "Compare
  with…" on a run) to see, per model, which samples regressed (passed, then
  failed), improved, errored or stayed the same, with both answers side by
  side. Only runs of the same dataset version can be compared
  ([ADR 12](docs/adr/0012-run-comparison.md)).
- **Prompt preview from the server.** The eval builder shows the template
  rendered against real samples by `POST /evals/preview`, which uses the
  Orchestrator's own template code, so the preview can't disagree with what
  models are sent.

## REST API (v1)

All endpoints are under `/api/v1`. Errors always look like
`{"error": {"code": "not_found", "message": "dataset not found"}}`.
Lists use cursor pagination: `?limit=25&cursor=<next_cursor>`.

| Method | Path | Notes |
|---|---|---|
| POST | `/auth/register`, `/auth/login` | Sets an httpOnly session cookie and returns a bearer token |
| POST | `/auth/logout` | Clears the cookie |
| GET | `/auth/me` | |
| GET | `/provider-models[/{id}]` | `?include_disabled=true` |
| POST, PATCH | `/provider-models[/{id}]` | Admin only |
| POST | `/datasets` | Multipart: `name`, `description`, then `file` (JSONL) |
| POST | `/datasets/{id}/versions` | Multipart: `file` |
| GET | `/datasets`, `/datasets/{id}` | |
| GET | `/dataset-versions/{id}/samples` | Paged |
| POST | `/evals`, `/evals/{id}/versions` | Template plus scorer (`exact_match`, `regex`, `json_schema`, `llm_judge`) |
| GET | `/evals`, `/evals/{id}`, `/evals/{id}/snapshot?version=N` | |
| POST | `/evals/preview` | `{"dataset_version_id", "prompt_template", "limit"?}`: the template rendered against the first samples (default 3, at most 10) |
| POST | `/runs` | `{"eval_id", "eval_version"?, "model_ids": [...], "max_output_tokens"?}`; returns `201` with status `pending` |
| GET | `/runs`, `/runs/{id}` | `?eval_id=` filter; the detail has per-model `succeeded`/`failed` counts |
| POST | `/runs/{id}/cancel` | Returns the run as `cancelling`; it becomes `cancelled` once in-flight results are settled. `409` if already finished |
| POST | `/runs/{id}/rerun-errors` | A finished run's errored tasks as a new run (`retry_of` links back); `201`, or `409` if there are no errors |
| GET | `/runs/{id}/events` | **Server-Sent Events**: a `progress` snapshot at once, another on each change, then `end`; the stream then closes |
| GET | `/runs/{id}/summary` | Per model: pass rate, mean score, p50/p95 latency, tokens, cost, errors by kind |
| GET | `/runs/{id}/results` | Per-sample prompt, expected, output, score; `?model_id=`, `?outcome=passed\|failed\|errored`, paged |
| GET | `/runs/{base}/compare/{candidate}` | Two runs of one dataset version: per model pair, how many samples regressed, improved, errored or stayed the same. `?pairs=base_model:candidate_model,...` (default: the models both used); `409` for different dataset versions |
| GET | `/runs/{base}/compare/{candidate}/samples` | Both sides of each sample, biggest score change first; `?base_model_id=&candidate_model_id=` (required), `?change=regressed\|improved\|errored\|unchanged`, paged |
| GET | `/version` | `{"name": "prill", "version", "api": 1}`; the desktop app checks `api` before connecting |
| GET | `/healthz`, `/readyz` | Liveness; readiness checks the Catalog, Orchestrator and Results services |

Watch a run from a terminal (the browser's `EventSource` uses the session
cookie the same way):

```bash
curl -N -b cookies.txt http://127.0.0.1:8000/api/v1/runs/<run-id>/events
```

Counts in progress and summaries: `passed + failed` were scored;
`errored` never got an answer to score (provider errors, timeouts,
refusals, or a judge that gave no verdict). The pass rate is
`passed / (passed + failed)`. A summary's `cost_usd` is everything the run
spent; for an `llm_judge` run, `judge.cost_usd` is the judge's share, and
each model's `judge_cost_usd` is what grading its answers cost (not in its
own `cost_usd`).

Run statuses: `pending` → `expanding` → `running` → `completed` (or
`failed`), or `cancelling` → `cancelled`. An error's kind is one of
`timeout`, `rate_limited`, `provider_error`, `invalid_request`,
`scorer_error`, `refused` (the model declined), `no_answer` (it ran out of
`max_output_tokens` before writing any text), or `dead_lettered` when every
attempt was lost.

Dataset format, one JSON object per line:

```json
{"input": "What is 7 * 8?", "expected": "56", "metadata": {"topic": "multiplication"}}
```

## Testing

```bash
make test        # Rust unit and integration tests (Docker required) and the web app's tests
make lint        # clippy (warnings as errors); the web app's tsc, ESLint and Prettier
make coverage    # the same tests with coverage; HTML in target/llvm-cov/html and web/coverage
make sqlx-check  # the committed query caches still match the migrations (needs `make up`)
make deny        # security advisories, licences and crate sources
make e2e         # the browser test, against a running `make dev`
make chaos       # kill Workers mid-run (stop `make dev` first; it starts its own services)
```

**CI** ([`ci.yml`](.github/workflows/ci.yml)) runs on every pull request and
every push to `master`, as four parallel jobs: `lint` (rustfmt, clippy, the
query-cache check, `cargo deny`), `test` (every Rust test, with coverage, in
one run), `web` (lint, Vitest with coverage, build) and `e2e` (the whole
stack, then the smoke script and Playwright). Coverage totals and a
per-crate table appear in each run's summary. Rust line coverage may not
drop below 85% (87.3% at Day 11). A test that only passes on retry is
reported as FLAKY. The chaos test is a separate workflow, run by hand
before merging changes to delivery, leases or the relay. Dependabot opens
weekly update PRs. `master` is protected: changes land only through pull
requests whose four CI jobs pass. See [ADR 10](docs/adr/0010-ci-and-coverage.md).

- **Unit tests:** JSONL parsing, template and scorer validation, password
  hashing, JWT handling, error mapping.
- **Catalog integration tests:** a real Postgres per test via testcontainers,
  the real gRPC server on an ephemeral port. They cover chunked uploads,
  truncated and oversized uploads committing nothing, 8 concurrent uploads
  getting distinct versions, ownership isolation and pagination.
- **BFF end-to-end tests:** HTTP → BFF → gRPC → Catalog → Postgres, covering
  cookie and bearer auth, admin-only routes, streamed multipart uploads and
  error mapping.
- **Orchestrator integration tests:** Postgres, a real Catalog and a real
  Redpanda. Tasks are published exactly once per sample × model;
  duplicate and conflicting redelivered results count once; a crash
  mid-expansion resumes without duplicates; unrunnable runs are refused
  and leave nothing behind; tasks carry their model's limits and the
  judge fixed at creation; two runs share the queue in turns, each within
  its window, and a finished task opens exactly one slot.
- **Failure-handling tests:** with a 1.5 s lease, a task whose call hangs
  is retried as attempt 2, then 3, then dead-lettered, and the run
  finishes in both services; a cancelled run stops at its marker (results
  after it are ignored, unstarted tasks are skipped through the Redis
  flag) and its errors re-run as a linked new run; Workers claim,
  heartbeat, skip cancelled runs and give up on over-delivered tasks.
- **Chaos test** (`make chaos`): real processes. 5,000 tasks, 3 Workers,
  2 killed with `SIGKILL` halfway. Passes only if the run completes with
  5,000 distinct results and both services agree on every count.
- **Worker tests:**
  - Against the mock LLM: retries, timeouts and non-retryable errors.
  - Against fake Anthropic and OpenAI servers: request shapes and auth,
    thinking blocks skipped, refusals, content filters, cut-off answers,
    529s and `retry-after-ms`.
  - On Redpanda: every scorer including a judged task, a provider without
    a key, a junk message, and offsets committed only after results are
    published.
  - A property test checks the offset tracker never commits past
    unfinished work.
- **Rate-limit tests** against a real Redis: concurrent callers in random
  shapes never exceed the token-bucket bound, unused tokens come back, the
  Catalog's live limits win over the task's copy, waiting renews the lease
  hold, and a 429 pauses the model for another Worker. Three Worker
  processes on one Kafka group stay within one shared limit.
- **Results integration tests:** Postgres, Redpanda and Redis. Results
  arriving before their run's `RunStarted` are kept; redelivered results
  (even with a different outcome) count once; p50/p95, pass rate, mean
  score and cost are exact, the judge's cost included; 200 results produce a handful of coalesced
  snapshots whose last one is exact.
- **Whole-system test:** all six services in one process, two Workers in
  one group. Twenty SSE viewers share a single Redis subscription, each sees
  only newer snapshots and a final `end`; a late viewer gets the final
  state at once; strangers get 404; summaries and per-sample results match.
- **BFF:** the prompt preview renders exactly like the Orchestrator and
  enforces ownership; the built web app is served with client routes,
  cache headers, JSON 404s for unknown API paths; the web app's TypeScript
  types match the Rust types.
- **Web component tests** (Vitest, Testing Library, MSW): signing in and
  being sent back; safe redirects; members kept off admin pages; the run
  page following a scripted SSE stream (stale snapshots ignored,
  reconnecting shown, stream closed on `end`, final numbers refetched);
  result filters kept in the URL; the eval builder's server preview and
  template errors; dollar prices converted to exact micro-dollars.
- **Browser test** (Playwright, `make e2e`): a new user signs up, uploads
  the example dataset, builds an eval, runs it on two mock models, watches
  it complete live and filters the results.

## Build plan

| Days | Milestone | |
|---|---|---|
| 1–2 | Workspace, infrastructure, proto contracts, Catalog, BFF, auth, migrations | ✅ |
| 3–4 | Orchestrator and Worker with the Mock provider; tasks flow through Kafka | ✅ |
| 5 | Results service, aggregates, Redis pub/sub, SSE | ✅ |
| 6–7 | React UI: datasets, eval builder, run launcher, live progress | ✅ |
| 8–9 | Leases, retries, DLQ, idempotency, cancellation, chaos test | ✅ |
| 10 | Distributed rate limiting, real provider adapters, LLM-as-judge | ✅ |
| 11 | CI pipeline, coverage | ✅ |
| 12 | OpenTelemetry tracing, Grafana, run comparison | ✅ |
| 13 | Deployment, multi-arch images, Tauri desktop builds | ✅ |
| 14 | Docs, benchmarks, demo | |
