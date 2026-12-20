# Design questions, answered

The project started from a design brief that posed eight hard questions
for a distributed eval platform. Here is how Prill answers each, where the
code is, and which test proves it. The full reasoning is in the
[ADRs](adr/).

1. [Exactly one counted result under at-least-once delivery](#1-exactly-one-counted-result)
2. [Tasks published if and only if the run commits](#2-the-dual-write-problem)
3. [A dead Worker or a slow one?](#3-a-dead-worker-or-a-slow-one)
4. [One rate limit across N Workers](#4-one-rate-limit-across-n-workers)
5. [Partition keys, fairness and ordering](#5-partition-keys-fairness-and-ordering)
6. [Cancelling a run whose tasks are already in Kafka](#6-cancelling-a-run-whose-tasks-are-already-in-kafka)
7. [Two Orchestrators without split-brain](#7-two-orchestrators-without-split-brain)
8. [Evolving an event schema](#8-evolving-an-event-schema)

## 1. Exactly one counted result

*Delivery is at-least-once. How does a redelivered task produce exactly
one counted result?*

**The first result for a task wins, and recording it is idempotent.**
Every message is delivered at least once: producers wait for all in-sync
replicas, and consumers store an offset only after the message is fully
handled. Then each consumer makes a duplicate harmless:

- The **Orchestrator** applies an outcome only while the task is still
  `pending` or `queued` (`UPDATE ... WHERE status IN ('pending','queued')`),
  in the same transaction that bumps the run's counters and completes it.
- The **Results service** inserts with `task_id` as the primary key,
  `ON CONFLICT DO NOTHING`, and updates its counters only for rows that
  were actually inserted.

A redelivered result, a late one from an attempt whose lease expired, or
one with a *different* outcome all change nothing. Both consumers work in
batches of up to 500 messages, one transaction each; the same rule holds
within a batch and across batches.

- Code: `record_outcomes` in [`services/orchestrator/src/repo.rs`](../services/orchestrator/src/repo.rs),
  `record_results` in [`services/results/src/repo.rs`](../services/results/src/repo.rs).
- Proof: integration tests send duplicate and conflicting results, within
  and across batches; `make chaos` kills 2 of 3 Workers mid-run and checks
  5,000 tasks, 5,000 results and matching counts in both services (the
  latest run absorbed 62 duplicates).
- [ADR 5](adr/0005-runs-outbox-and-kafka.md), [ADR 6](adr/0006-results-and-live-progress.md#update-day-14-results-are-recorded-in-batches).

## 2. The dual-write problem

*How are tasks published if and only if the run row commits?*

**A transactional outbox: the tasks table is the outbox.** The
Orchestrator never writes to Postgres and Kafka in one step. Creating a
run writes the run, its models and a `started` row in `run_events` in one
transaction. The expander writes task rows as `pending`. A separate relay
reads pending rows, publishes them, and marks them `queued` once Kafka
acknowledges. If the process dies between publishing and marking, the
rows are published again on restart: a duplicate, which question 1 makes
harmless, never a loss. Run lifecycle events (`started`, `finished`,
`cancel`) go through the same outbox in `run_events`.

- Code: [`services/orchestrator/src/relay.rs`](../services/orchestrator/src/relay.rs).
- Proof: an integration test kills expansion halfway and checks that the
  resumed run publishes each sample × model exactly once.
- [ADR 5](adr/0005-runs-outbox-and-kafka.md).

## 3. A dead Worker or a slow one?

*Model calls can take a minute. How do you tell a dead Worker from a slow
one, and when is the Kafka offset committed?*

**Leases with heartbeats, and offsets committed only after the result is
published.**

- Before calling the model, a Worker publishes a claim to `eval.leases`
  and heartbeats every 20 s while the call runs. The Orchestrator records
  a 60 s lease. A slow call keeps its lease; a dead Worker stops
  heartbeating, and the sweeper re-queues the task as its next attempt.
- A stuck call can't hold a task forever: heartbeats stop after the
  longest the task could legitimately take (provider timeout × attempts +
  30 s).
- A task that isn't claimed yet has no lease: it's waiting in Kafka, and a
  backlog isn't a failure.
- After 3 lost attempts the task goes to `eval.dlq` and counts as an
  error, so one poison task can't hold a run open.
- A Worker runs up to 32 tasks at once (by default) and stores, per partition, only the
  offset below its oldest unfinished task, after that task's result is
  published. A crash redelivers whatever was running.

- Code: [`services/worker/src/offsets.rs`](../services/worker/src/offsets.rs),
  [`services/orchestrator/src/leases.rs`](../services/orchestrator/src/leases.rs).
- Proof: with a 1.5 s lease, a hanging call is retried as attempt 2, then 3,
  then dead-lettered, and the run still finishes in both services. A
  property test checks the offset tracker never commits past unfinished
  work.
- [ADR 8](adr/0008-failure-handling.md).

## 4. One rate limit across N Workers

*How is one global rate limit enforced across N Workers, adapting when the
provider returns 429 anyway?*

**Token buckets in Redis, taken atomically by a Lua script.**

- Each model has a request bucket and a token bucket. They refill
  continuously and use Redis's clock, so Workers' clocks don't matter.
- Output length isn't known up front, so a Worker reserves the prompt's
  estimate plus `max_output_tokens`, and refunds what the provider says
  it didn't use.
- The Catalog owns the limits and keeps a live copy in Redis. An admin's
  change applies at once, even to running runs.
- A 429 means the provider disagrees with our bucket. The Worker pauses
  the model for every Worker for `retry-after`.
- If Redis is down, Workers wait rather than pacing alone, which would
  multiply the rate by the number of Workers.

- Code: [`services/worker/src/limiter.rs`](../services/worker/src/limiter.rs).
- Proof: concurrent callers in random shapes never exceed the bucket's
  bound (against a real Redis); three Worker processes on one Kafka group
  stay within one shared limit.
- [ADR 9](adr/0009-rate-limits-providers-judge.md).

## 5. Partition keys, fairness and ordering

*What's the partition key, and how does it affect fairness and ordering?*

**Two topics, two keys, and fairness done before Kafka.**

- `eval.tasks` is keyed by **task ID**. One run's tasks spread over all
  12 partitions, so every Worker helps with every run. Tasks need no
  ordering.
- `eval.results` is keyed by **run ID**. One run's results stay in order
  on one partition. That's what makes cancellation markers work
  (question 6).
- **Fairness isn't left to partitions.** Keying tasks by run would pin a
  big run to a few Workers, and a FIFO topic would make a small run wait
  behind a big one. Instead the relay gives each active run a window of
  at most 500 unfinished tasks in Kafka, and fills windows in turns: the
  oldest pending task of every run, then the second oldest of every run,
  and so on.

A 50-task run started behind a 100,000-task run gets its first tasks to
Workers within one relay batch.

- Proof: an integration test runs a big and a small run together and
  checks the turns, the windows, and that a finished task opens exactly
  one slot.
- [ADR 5](adr/0005-runs-outbox-and-kafka.md), [ADR 9](adr/0009-rate-limits-providers-judge.md).

## 6. Cancelling a run whose tasks are already in Kafka

*How do you cancel a run whose tasks are already in Kafka?*

**Two things: a flag so tasks are skipped, and a marker so both services
agree on what counted.**

1. **A flag in Redis.** The relay sets `run:{id}:cancelled`, and Workers
   check it before claiming a task. Queued tasks are acknowledged without
   a provider call, so cancelling stops spending at once.
2. **A marker in the result stream.** The relay publishes a
   `RunControl{cancelled}` message to `eval.results`, keyed by run ID, so
   it lands in order among the run's results.
   - Both the Orchestrator and the Results service close the run when they
     reach the marker.
   - Results before it count in both; results after it count in neither.
   - The two services agree exactly, with no coordination between them,
     because each cuts the same ordered stream at the same place.

Batched recording keeps this: a batch is split at every marker, which is
applied after the results ahead of it.

- Proof: an integration test cancels between results and checks that a
  result after the marker counts nowhere, and that a replayed marker
  changes nothing.
- [ADR 8](adr/0008-failure-handling.md).

## 7. Two Orchestrators without split-brain

*How do two Orchestrator replicas run without split-brain?*

**There is no leader to split.** Every piece of Orchestrator work is
either partitioned by Kafka or claimed through row locks in Postgres:

- **Consumers** (results, leases) share partitions through Kafka consumer
  groups.
- **Background loops** claim rows with `FOR UPDATE SKIP LOCKED`, so two
  replicas never take the same row. These are the relay, which publishes
  pending tasks and outbox events, and the lease sweeper.
- **The expander** saves its cursor with an optimistic check on
  `expanded_samples`, so two replicas can't both write the same page. A
  unique key on (run, sample, model) makes a replayed page a no-op.
- **Migrations** run at startup under a Postgres advisory lock.

A replica dying mid-step leaves its locks to Postgres, which releases them
with the connection, and its uncommitted work to be redone. That is
question 1 again. Compared with a leader lease, there is no failover pause
and no fencing token to get wrong. The cost is that each loop must be safe
to run twice at once, which every one already had to be, for restarts.

What isn't done yet: a test that runs two Orchestrator processes side by
side under chaos. Today's tests cover each mechanism separately. See
[ADR 5](adr/0005-runs-outbox-and-kafka.md), [ADR 8](adr/0008-failure-handling.md)
and [ADR 13](adr/0013-images-and-deployment.md).

## 8. Evolving an event schema

*How do you change an event's schema without breaking consumers that
haven't been redeployed?*

**Protobuf's rules for additive change, and a version header for the rest.**

- Every message is a Protobuf payload with CloudEvents-style headers:
  `ce-type` (which message) and `ce-specversion` (the schema version,
  now `1`). All the contracts live in one crate, `crates/proto`, shared by
  every service.
- **Within a version, changes are additive.** New fields get new field
  numbers, which are never reused. An old consumer ignores fields it
  doesn't know, and a new consumer reads a missing field as its default.
  So producers and consumers can be deployed in any order. Defaults are
  chosen to mean "not set": a model's `total_tasks` of 0 means it wasn't
  sent, and the Results service falls back to an even share of the run's
  total.
- **A breaking change is a new version.** A consumer skips (and logs) a
  message whose type or version it doesn't know, rather than crashing or
  retrying it forever. The rollout is: deploy consumers that read both
  versions, then switch producers.

What isn't done yet: CI doesn't run `buf breaking` against the last
release, so "additive only" is a review rule today, not a check. And a
consumer that skips a version it doesn't know drops that message; a v2
rollout would need to publish both versions during the switch.

- Code: [`crates/messaging/src/lib.rs`](../crates/messaging/src/lib.rs) (`decode`),
  [`crates/proto/proto`](../crates/proto/proto).
- Proof: a Worker test publishes a message of the wrong type to
  `eval.tasks`; it is skipped and committed, not retried, and the real
  tasks around it still run.
