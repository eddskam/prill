# 15. Services, not a modular monolith

**Status:** Accepted (Day 14, recording a decision made on Day 1)

## Context

Prill is six services, three Postgres databases, Kafka and Redis. One
person built it, and one machine runs it in production. The obvious
question is why it isn't one binary with modules, one database and an
in-process queue. That would be less to deploy, less to operate, and
faster to change. This ADR records why it was split anyway, what that
costs, and when the answer would be different.

## Decision

**Split along the lines where the work is different**, not along every
noun.

**Workers are a different kind of process.** A Worker spends nearly all of
its time waiting on model calls that take seconds to minutes. It holds no
state, scales by adding copies, and its only inputs are Kafka and Redis.
The API answers in milliseconds and must stay responsive while a 100,000-task
run is in flight. In one process, the two compete for the same runtime,
connection pools and memory, and scaling for runs means scaling the API
too. Workers are also the processes most likely to die: a provider SDK
panics, a response is huge, a host is preempted. `make chaos` kills them
with `SIGKILL` mid-run, and nothing else notices.

**Recording results is a separate consumer of the same log.** The
Orchestrator owns task state (leases, retries, dead letters, completion).
The Results service owns what users read: outputs, aggregates, progress,
comparisons. Both read `eval.results`, in separate consumer groups. The
Results service can fall behind, be redeployed or be rebuilt from the
topic without the Orchestrator waiting on it, and the Orchestrator's hot
tables stay small. A results-heavy read load (summaries, per-sample pages,
comparisons) doesn't touch the database that schedules work.

**The Catalog is the system of record for user-authored things.** Datasets
and evals are versioned and immutable. A run copies what it needs from a
snapshot when it is created, so the Catalog can be edited or briefly down
without affecting runs in flight.

**The BFF keeps HTTP concerns out of the services.** Cookies, JWTs, CORS,
SSE fan-out and the web app's JSON shapes live in one place. The services
speak gRPC with typed contracts, and none of them knows a browser exists.

**Each service owns its database.** Nothing reads another service's
tables, so a schema can change without a coordinated deploy. Three
databases on one Postgres server cost almost nothing; the boundary is the
point, not the hardware.

## What it costs

- **More moving parts.** Six binaries, six images, a compose file with a
  dozen containers. `make dev` hides this locally, and one compose file
  runs it in production, but it's still more to understand.
- **Consistency is eventual between services.** The Orchestrator and the
  Results service agree on every count, but only once each has read the
  same messages. That took deliberate design: idempotent recording,
  cancellation markers in the stream, and a "pending" snapshot for a run
  that the Results service hasn't heard of yet.
- **Cross-service changes are slower.** A new field on a result touches the
  proto crate, the Worker, both consumers and the BFF. A shared `proto`
  crate keeps the contracts in one place, and the integration tests run
  real services against each other.
- **Debugging spans processes.** That is why every service sends traces
  ([ADR 11](0011-observability.md)): one run is one trace in Jaeger, from
  `POST /runs` to the last result write.
- **Throughput depends on the seams.** The Day 14 benchmark found the
  pipeline capped at about 450 tasks/s by per-message transactions in the
  two consumers. In a monolith that cap would have been a function call.
  Batching fixed it ([ADR 6](0006-results-and-live-progress.md#update-day-14-results-are-recorded-in-batches)),
  but the seam is where the cost showed up.

## When a monolith would be right

For a team that never runs more than a few hundred tasks at once, has no
need to scale Workers apart from the API, and values deploy simplicity
over fault isolation, a single binary would be the better choice. It would
use the same crates (`evalkit`, `proto`), an in-process channel instead of
Kafka, and SQLite or one Postgres database. Prill's crates are split so
that this stays possible: the scoring, template and contract code has no
idea which process it runs in.

## Alternatives rejected

- **One binary with modules and one database:** simplest to run. But
  Workers couldn't scale or crash on their own, and the API would share a
  runtime with long model calls.
- **One binary, Workers separate:** the strongest alternative. It keeps
  the main win (Workers apart) with two binaries instead of six. Rejected
  because results recording and scheduling then share a database and a
  process, and the Results read load lands on the scheduler's tables.
- **More services** (a separate scheduler, a separate progress service, a
  service per provider): more boundaries than there are different kinds of
  work. Each would add a deploy and a network hop without isolating
  anything that fails or scales differently.
