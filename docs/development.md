# Development

Running Prill on your machine, calling real models, and finding your way around traces, dashboards and the web app.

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

Build output in `target/` starts at about 5 GB with the tests, and grows
as toolchains, dependencies and settings change, since Cargo never deletes
what it no longer uses. `make clean` clears it; the next build then takes a few
minutes.

## Real models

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

## Traces and dashboards

With `make up` and the settings from `.env.example`, every service sends
traces to Jaeger and serves Prometheus metrics ([ADR 11](adr/0011-observability.md)):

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
  ([ADR 12](adr/0012-run-comparison.md)).
- **Prompt preview from the server.** The eval builder shows the template
  rendered against real samples by `POST /evals/preview`, which uses the
  Orchestrator's own template code, so the preview can't disagree with what
  models are sent.
