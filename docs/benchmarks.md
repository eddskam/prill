# Benchmarks

How fast Prill's own machinery is, with the model taken out of the picture:
the mock provider answers instantly, so every millisecond measured is spent
in Prill (Kafka, the services, Postgres, Redis).

Measured on 2026-12-19 on an **Apple M1 (8 cores, 16 GB)**, macOS 26.
Services are release builds running natively; Postgres 16, Redpanda and
Redis run in Docker Desktop. Everything shares the one machine.

## Pipeline throughput and live-progress lag

`make bench`. Each row is the median of 3 runs of **50,000 tasks** (one
model, exact-match scoring), after an uncounted warm-up run. A run is timed
from `POST /runs` until its status reads `completed`. Each Worker runs 64
tasks at a time.

*Progress lag* is how stale the live view is: an event-stream client
follows each run, and for every progress event showing N tasks done, the
lag is the time from the Worker finishing the task that made it N to the
client receiving the event. It includes the Results service's 250 ms
publish coalescing.

| Workers | Tasks in flight | Run time | Tasks/s | Progress lag p50 | p95 | max |
|---|---|---|---|---|---|---|
| 1 | 64 | 15.5 s | **3,224** | 46 ms | 90 ms | 192 ms |
| 2 | 128 | 11.5 s | **4,363** | 70 ms | 184 ms | 271 ms |
| 4 | 256 | 11.6 s | **4,314** | 84 ms | 157 ms | 369 ms |

Past two Workers, throughput levels off at about 4,300 tasks/s: all six
services, Postgres, Redpanda and Redis are competing for the same 8 cores.
The blueprint's targets were at least 300 tasks/s and progress in under 1 s.

### Before batching

The first run of this benchmark (20,000-task runs, same machine) found a
bottleneck: both result consumers wrote one result per transaction, each
updating the run's counter rows, so they serialised on those rows. More
Workers made it *slower*:

| Workers | Tasks/s | Progress lag p50 | p95 |
|---|---|---|---|
| 1 | 453 | 7.2 s | 11.6 s |
| 2 | 376 | 8.4 s | 15.9 s |
| 4 | 320 | 10.6 s | 17.4 s |

Recording results in batches (one transaction per batch, counters summed
per run and model) fixed it: 7–16× the throughput, and the lag from
seconds to tens of milliseconds. The design and its guarantees are in
[ADR 6](adr/0006-results-and-live-progress.md#update-day-14-results-are-recorded-in-batches).

## Read API latency

`make bench`, after the runs above: [oha](https://github.com/hatoo/oha) with
32 connections for 15 s per endpoint, through the BFF (auth, gRPC to the
service, Postgres), with **857,026 results** stored. All requests returned
200.

| Request | Requests/s | p50 | p99 |
|---|---|---|---|
| `GET /runs/{id}` | 2,057 | 13.6 ms | 42.6 ms |
| `GET /runs/{id}/results?limit=50` | 1,615 | 17.1 ms | 58.3 ms |
| `GET /runs/{id}/summary` | 1,691 | 17.0 ms | 42.5 ms |

Before batching, the summary managed 248 requests/s at p50 107 ms and p99
556 ms: it recomputed latency percentiles and error counts over all of a
run's results on every request. A finished run's are now computed once.

## Fault tolerance

`make chaos`: a 5,000-task run on the mock at 100–300 ms per call, with 3
Worker processes, 2 of which are killed with `SIGKILL` halfway through.

| | |
|---|---|
| Tasks, each with exactly one counted outcome | 5,000 / 5,000 |
| Results published to Kafka | 5,062 |
| Duplicates absorbed (first result wins) | 62 |
| Orchestrator and Results service agree | on every count |

## Per-task work besides the model call

`make bench-micro` ([criterion](https://github.com/bheisler/criterion.rs)),
in `crates/evalkit/benches/`.

| Operation | Time |
|---|---|
| Render a prompt template (3 placeholders) | 0.84 µs |
| Score: exact match | 0.08 µs |
| Score: JSON schema | 4.9 µs |
| Score: regex | 66 µs |

The regex and JSON-schema scorers compile their pattern or schema for every
task. Caching them per run would make the regex scorer about 500× faster,
but at 66 µs it is still a rounding error next to a model call of hundreds
of milliseconds, so it stays simple.

## Running them yourself

```bash
make up                 # the infrastructure; stop `make dev` first
cargo install oha       # once
make bench              # about 5 minutes; writes target/bench/<date>.md
make bench-micro
make chaos
```

Knobs: `BENCH_TASKS`, `BENCH_RUNS`, `BENCH_WORKERS` (e.g. `"1 2 4"`),
`BENCH_CONCURRENCY`, `BENCH_OHA_SECS`, `BENCH_OHA_CONNECTIONS`.
