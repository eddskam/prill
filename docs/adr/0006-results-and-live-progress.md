# 6. Results, aggregates and live progress

**Status:** Accepted (Day 5); results recorded in batches since Day 14 (below)

## Context
Users need two views of a run: live progress while it runs (done, failed,
time left, per model) and, afterwards, per-model aggregates and every
sample's output. Results arrive on Kafka at up to thousands per second;
any number of browsers may watch one run.

## Decisions

**A separate Results service with its own consumer group.** It reads
`eval.results` alongside the Orchestrator, which reads it in its own group;
Kafka delivers every result to both. The Orchestrator owns run state; the
Results service owns outputs, scores and aggregates. Neither calls the
other.

**Run events carry what Results needs.** The Orchestrator publishes
`RunStarted` (owner, total tasks, models in order, and each model's price
as it was when the run was created) and `RunFinished` on a new `eval.runs`
topic, through a second outbox table (`run_events`) relayed ahead of each
task batch. The relay builds each event from the run's rows when it
publishes, so the migration could queue events for runs that already
existed. Pinning prices means editing a model's price later doesn't change
what an existing run cost.

Kafka doesn't order messages across topics, so a run's results can arrive
before its `RunStarted`. Results upserts: such a run is recorded with
unknown details (visible to admins only) and filled in when the event
lands. Cost is computed when read, from tokens and the pinned prices.

The same lack of ordering means `RunFinished` can arrive before the last
of the run's results (Results may be catching up after a restart). A run
is therefore shown as completed only once every one of its results is
recorded; until then it stays running, so no viewer is told a run is over
while its numbers are still partial. A failed run ends at once. (Found by
the coalescing test, which publishes the end of a run right behind 200
results.)

**Results carry their prompt.** Workers copy the rendered prompt and the
expected answer into each `EvalResult`, so the per-sample view shows exactly
what the model was sent without reading the dataset. Messages grow, which
is fine at our sizes.

**First result per task wins**, the same rule as the Orchestrator, so the
two services' counts always agree. A redelivery, or a later attempt, is
ignored.

**Aggregates: counters plus exact percentiles on read.** Each result bumps
per-model counters (passed, failed, errored, score sum, tokens) in the same
transaction that stores it, so progress is a cheap read. p50/p95 latency
are computed exactly on read with `percentile_disc`, over an index; that's
milliseconds for runs of 100k tasks. Much larger runs would move to
per-run latency sketches (HDR histogram or t-digest).

**Progress over Redis pub/sub, as full snapshots.** Pub/sub is
fire-and-forget: a subscriber that is reconnecting misses messages. Every
message is therefore a complete snapshot of the run's counters (the same
protobuf `GetRunProgress` returns), never a delta, so the next message
repairs any loss. Snapshots are coalesced: a run that changes is marked
dirty and published at most every 250 ms, and immediately when it
finishes.

**One Redis subscription per BFF, fanned out in memory.** The BFF's hub
subscribes to a run's channel when its first viewer arrives and
unsubscribes when the last leaves, handing messages to viewers through
Tokio broadcast channels. Redis connections stay constant however many
people watch; a slow viewer skips ahead to the newest snapshot. The hub
reconnects (and resubscribes) on its own; Redis being down never stops the
BFF.

**SSE with a snapshot on connect.** A viewer joins the fan-out first, then
reads the current snapshot over gRPC, so nothing published in between is
lost. Snapshots can then arrive out of order, so each viewer only gets one
that is newer than the last it saw (counts never go down). If a stream
hears nothing for 5 s it re-reads the snapshot itself, which covers
messages lost while Redis was unreachable. The stream sends a final `end`
event and closes when the run is over; keep-alive comments go out every
15 s. Browsers' `EventSource` sends the session cookie (ADR 2).

For a run created a moment ago that Results hasn't heard of yet, the BFF
checks the Orchestrator: if the caller may see the run, it returns an
empty summary or a pending snapshot instead of 404.

## Alternatives rejected
- **Results calls the Orchestrator for run details:** a synchronous
  dependency in the consumer path.
- **Redis Streams with `Last-Event-ID` replay:** needs trimming and adds
  little when every message is a full snapshot.
- **BFF consumes Kafka directly:** every BFF replica would read every
  result of every run.
- **One Redis subscription per browser:** connections grow with viewers.
- **Approximate percentiles from day one:** not needed at our sizes, and
  exact numbers are easier to trust when comparing models.

## Update (Day 14): results are recorded in batches

**What the benchmark found.** `make bench` (20,000-task runs on the
instant mock, Apple M1) showed the pipeline topping out at about 450
tasks/s, and getting *slower* with more Workers: 453 tasks/s with one,
320 with four. Live progress fell 7–11 s behind. Both result consumers
(the Orchestrator's and this service's) handled one message per database
transaction, and every one of those transactions updated the same two
counter rows for the run, so they serialised on those rows, and more
Workers only added contention. Results queued in Kafka behind them.

**Decision.** Each consumer takes a batch: one message, then whatever else
arrives within 10 ms, up to 500 (`prill_messaging::recv_batch`). In one
transaction it then:
- inserts the results with a single multi-row `INSERT ... SELECT unnest(...)
  ON CONFLICT DO NOTHING` (the Orchestrator: one `UPDATE ... FROM unnest`
  on the tasks still pending or queued); a task's first result wins, within
  the batch as before across batches;
- updates the counters once per run and model, adding up the batch;
- locks rows in id order, so two writers can't deadlock.

Offsets are stored only after the commit, so a crash replays the batch,
which is harmless for the same reasons a single replayed result is.

**Ordering is kept.** A batch is applied in stream order and split at every
message that isn't a result: a run event, or a cancellation marker, which
is applied on its own after the results ahead of it. The marker still cuts
a run's results at exactly its place for both consumers.

**Settled runs' summaries are cached.** A run that completed with every
result in, or whose cancellation marker was applied, can't change; its
latency percentiles, error counts and throughput are computed once and
kept in memory. A finished run now reports its average throughput (first
result to last) instead of the rate over the last 30 s, which fell to zero
half a minute after it ended.

**Result.** Same benchmark: 3,263 tasks/s with one Worker and 5,102 with
four (7–16×), live progress p50 44–78 ms, and the run summary's p50 from
107 ms to 19 ms. `make chaos` passes unchanged. Batching adds at most 10 ms
to a result's latency at low load.

**Alternatives rejected.**
- **Process partitions concurrently, one message at a time:** more
  connections, and a run's results share a partition, so its counter rows
  would still serialise.
- **Counters only in Redis:** fast, but two sources of truth, and the
  exactly-once guarantee would need its own design.
- **Derive counts with `count(*)` on read:** moves the cost to every
  progress snapshot, which is published four times a second per active run.

