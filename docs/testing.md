# Testing

```bash
make test        # Rust unit and integration tests (Docker required) and the web app's tests
make lint        # clippy (warnings as errors); the web app's tsc, ESLint and Prettier
make coverage    # the same tests with coverage; HTML in target/llvm-cov/html and web/coverage
make sqlx-check  # the committed query caches still match the migrations (needs `make up`)
make deny        # security advisories, licences and crate sources
make e2e         # the browser test, against a running `make dev`
make chaos       # kill Workers mid-run (stop `make dev` first; it starts its own services)
make bench       # throughput, live-progress lag and read latency on release builds (stop `make dev` first)
make bench-micro # criterion: prompt rendering and scorers
```

**CI** ([`ci.yml`](../.github/workflows/ci.yml)) runs on every pull request and
every push to `master`, as four parallel jobs: `lint` (rustfmt, clippy, the
query-cache check, `cargo deny`), `test` (every Rust test, with coverage, in
one run), `web` (lint, Vitest with coverage, build) and `e2e` (the whole
stack, then the smoke script and Playwright). Coverage totals and a
per-crate table appear in each run's summary. Rust line coverage may not
drop below 85% (87.3% at Day 11). A test that only passes on retry is
reported as FLAKY. The chaos test is a separate workflow, run by hand
before merging changes to delivery, leases or the relay. Dependabot opens
weekly update PRs. `master` is protected: changes land only through pull
requests whose four CI jobs pass. See [ADR 10](adr/0010-ci-and-coverage.md).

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
  its window, and a finished task opens exactly one slot. Outcomes
  recorded in one batch keep the first per task, and the batch holding a
  run's last task completes it exactly once.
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
  score and cost are exact, the judge's cost included; a batch records
  each task once and ignores a closed run's results; 200 results produce a handful of coalesced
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

Measured numbers (throughput, live-progress lag, read latency, chaos recovery) are in [benchmarks.md](benchmarks.md).
