# 5. Runs: a transactional outbox, Kafka, and idempotent results

**Status:** Accepted (Day 3–4). Since Day 14 results are recorded in batches; see [ADR 6](0006-results-and-live-progress.md#update-day-14-results-are-recorded-in-batches).

## Context
A run is a fan-out: S samples × M models tasks, each calling a slow,
rate-limited, sometimes failing model. Tasks must be spread across a pool
of Workers, survive crashes of any process, and be counted exactly once.

## Decisions

**Self-contained task messages.** Each `EvalTask` carries the rendered
prompt, the expected answer, the scorer config and the model to call.
Workers need no database and no Catalog access, so they scale freely and a
task is fully described by its message. The price is larger messages
(a prompt per task), which is fine at our sizes.

**The tasks table is the outbox.** The Orchestrator never writes to the
database and to Kafka in one step. The expander writes task rows; a
separate relay reads `pending` rows (`FOR UPDATE SKIP LOCKED`, so several
Orchestrator replicas can relay without overlap), publishes them, and marks
them `queued` once Kafka acknowledges. If the process dies between publish
and mark, the task is published again on restart. That's a duplicate, not
a loss.

**Expansion runs in the background, in pages.** `CreateRun` only saves the
run, so it returns at once for any dataset size. The expander saves its
dataset cursor with each page (an optimistic check on `expanded_samples`
stops two expanders from both writing a page), and the unique key
`(run_id, sample_id, provider_model_id)` makes a replayed page a no-op.

**Keys and partitions.** `eval.tasks` is keyed by task ID, spreading one
run's tasks over all 12 partitions and so over all Workers. `eval.results`
is keyed by run ID, which keeps one run's results in order on one
partition. Twelve partitions allow up to 12 active consumers per group.

**Workers commit only what's done.** A Worker runs up to 32 tasks at
once. Since tasks finish out of order, it tracks offsets per partition and
stores (for the periodic auto-commit) only the offset below the oldest
unfinished task, and only after that task's result is published. A crash
re-delivers whatever was running. Shutdown drains running tasks, then
commits synchronously.

**Results are recorded once.** The results consumer applies a result only
if the task is still pending or queued, in one transaction that also bumps
the run and per-model counters and completes the run when the last task
lands. A redelivered result, even with a different outcome, changes
nothing. Its offset is stored only after the database write.

Together: at-least-once delivery everywhere, idempotent recording, so
counts are exactly once.

**Envelope.** Protobuf payloads with CloudEvents-style headers
(`ce-type`, `ce-specversion`). A consumer skips a message of the wrong
type instead of retrying it forever.

**Retries live in the Worker for now.** Up to 3 attempts per provider call,
with exponential backoff and jitter, honouring `retry-after`. 4xx errors
other than 408/429 aren't retried. Day 8 adds leases (a task stuck in
`queued` is re-published) and a dead-letter topic.

## A mock provider, not a fake client
`services/mock-llm` is a separate HTTP service in the Anthropic Messages
API shape, and the Worker talks to it through the same HTTP client the real
adapters will use (Day 10). Timeouts, 429s with `retry-after`, 5xx and 529
overloads, latency and accuracy are all tunable, so the retry path and
load behaviour are exercised for real. To produce gradeable answers it
receives the expected answer in an `x-mock-expected-b64` header, which only
the mock client sends; answers are deterministic per (model, prompt).

## Shared eval logic
Template rendering and scoring live in `crates/evalkit`. The Catalog uses
it to validate evals when they're created (including compiling regexes and
JSON Schemas), and Workers use it to score. A spec the Catalog accepts is
therefore one a Worker can run.

## Alternatives rejected
- **Publish from `CreateRun` directly:** loses tasks if the process dies
  mid-loop, and blocks the request for large datasets.
- **Workers fetch samples from the Catalog:** puts the Catalog on the hot
  path of every task and couples Workers to its schema.
- **Kafka transactions / exactly-once semantics:** heavier, and the
  database is the source of truth anyway; idempotent recording is simpler.
- **One partition per run:** caps a run's parallelism at one Worker.
