# 8. Failure handling: leases, dead letters, cancellation and re-runs

**Status:** Accepted (Day 8–9)

## Context
ADR 5 gives at-least-once delivery and exactly-once counts as long as
every task eventually produces a result. Three cases break that:

- **A Worker hangs or dies holding a task that Kafka won't redeliver.**
  A hung provider call, a deadlock, or a panic in a task keeps the
  Worker's consumer alive, so its partitions never rebalance and the task
  is never retried. The run never finishes.
- **A task can never succeed.** A "poison" task that crashes every
  Worker that takes it would be redelivered forever, taking a Worker down
  each time.
- **A user wants a run stopped.** Every queued task still costs a
  provider call.

## Decisions

**Leases start at the claim.** Before calling the model, a Worker
publishes a `TaskClaim` (`STARTED`) to `eval.leases`, keyed by task ID,
and waits for Kafka's ack. While the task runs it publishes a `HEARTBEAT`
every 20 s. The Orchestrator's lease consumer records each claim as
`lease_owner` and `lease_expires_at = now() + 60 s`, but only for a
`queued` task at the same attempt; a heartbeat must also come from the
current owner. A task that is queued but not yet claimed has no lease:
it's still in Kafka, waiting its turn, and a backlog must not look like a
failure. Leases go through Kafka, not a gRPC call, so Workers still need
nothing but Kafka (and, optionally, Redis).

**A sweeper takes back expired leases.** Every 5 s each Orchestrator
selects `queued` tasks whose lease has run out (`FOR UPDATE SKIP LOCKED`,
so replicas never take the same task) and puts them back to `pending` as
the next attempt. The relay then publishes them again. A late result
from the earlier attempt is still accepted, since the first result wins
and anything later is a duplicate. A live Worker keeps its lease by
heartbeating, but only for as long as the task could legitimately take
(`provider timeout × attempts + 30 s`). A call stuck past that stops
renewing, and the sweeper takes the task back.

**After 3 attempts, a dead letter.** When a lease expires on the last
attempt, the sweeper sets `dead_letter_reason` instead. The relay
publishes the task, with its reason and attempt count as headers, to
`eval.dlq` for inspection or replay. In the same step it publishes a
stand-in failure result (`DEAD_LETTERED`, worker `orchestrator`) to
`eval.results`. Both the Orchestrator and the Results service read that
result like any other: the task becomes `dead`, counts as failed (an
error, not a wrong answer), and the run can finish. A real result that
arrives first wins, as always.

**A Worker counts its deliveries.** Before running a task, a Worker
increments `task:{id}:{attempt}:deliveries` in Redis. A task delivered
more than 3 times at the same attempt is acknowledged and skipped without
running. Its lease then runs out, and the next attempt, or a dead letter,
follows. A panic inside a task is caught and treated the same way. Both
cases go through the one path, the lease. The Worker doesn't publish
failures for crashes, which keeps a single source of truth for retries.

**Cancellation is a marker in the result stream.** `POST /runs/{id}/cancel`
sets the run to `cancelling` and queues a `cancel` event in the outbox,
in one transaction. The relay then:

1. sets `run:{id}:cancelled` in Redis, which Workers check before
   claiming a task, so queued tasks are skipped without a provider call;
2. publishes a `RunControl{cancelled}` marker to `eval.results`, keyed by
   run ID, so it lands on the same partition as the run's results, in
   order.

When the Orchestrator's results consumer reaches the marker, it marks the
run's pending and queued tasks `cancelled` and finishes the run as
`cancelled`. When the Results service reaches it, it closes the run.
Results before the marker are counted in both services; results after it
are ignored in both. The services agree on the counts because each one
cuts the same ordered stream at the same place, with no coordination
between them. The relay also stops publishing a cancelled run's pending
tasks. Cancelling twice is a no-op; cancelling a finished run is `409`.

**Re-running errors makes a new run.** `POST /runs/{id}/rerun-errors`
copies the failed and dead tasks of a finished run, with their prompts,
scorers and prices, into a new run with `retry_of` set. The original run
and its numbers stay as they were. The UI links the two.

## Guarantees
- Every task of a run ends with exactly one counted outcome, whatever
  crashes: succeeded, failed, dead (failed after 3 lost attempts) or
  cancelled.
- The Orchestrator and the Results service agree on every count, cancelled
  runs included.
- A run always finishes: a task is retried at most 3 times, then
  dead-lettered.
- `make chaos` checks this with real processes: 3 Workers, 5,000 tasks,
  2 Workers killed with `SIGKILL` halfway. A killed Worker's tasks come
  back through Kafka: its partitions move to a survivor, which claims the
  tasks again before their leases run out, and about 1–2% of results
  arrive twice and are absorbed. Leases are the path for Workers that hang
  or panic while staying in the consumer group. The in-process tests cover
  those, with a short lease.

## Consequences
- A crashed task waits up to one lease (60 s) plus a sweep before its
  retry. A shorter lease means more heartbeats and more false expiries
  under GC or network pauses; 60 s with 20 s heartbeats tolerates two lost
  heartbeats.
- A Worker without Redis fails open: it runs every task, so a cancelled
  run's queued tasks still cost provider calls, but their results are
  ignored. Delivery counting stops too, and the lease and attempt limit
  still bound retries.
- `eval.results` now carries two message types. Consumers tell them apart
  by the `ce-type` header, as ADR 5's envelope intended.

## Alternatives rejected
- **Lease from publish time:** a long Kafka backlog would expire leases on
  tasks that no Worker has picked up yet, and re-publishing them would only
  grow the backlog.
- **Heartbeats over gRPC to the Orchestrator:** puts the Orchestrator on
  every Worker's hot path and adds a second channel that can fail
  separately from Kafka.
- **Cancellation by database status alone:** the two services would see
  the status change at different points in the stream and disagree on
  which results count.
- **Retrying errors in place:** rewrites a finished run's numbers after
  people have read them; a linked new run keeps the record honest.
