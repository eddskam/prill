# results

Records every task result, keeps per-model aggregates (pass rate, mean
score, p50/p95 latency, tokens, cost), and publishes live progress to Redis.
gRPC on `:51053`; its own `results` database. See ADR 6 in `docs/adr/`.
