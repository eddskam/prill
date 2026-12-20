# Architecture

Six services, three databases, one Kafka-compatible log. This page has the
full picture: the services, how a run flows through them, and what each
one stores. Why these choices were made is in the [ADRs](adr/), and
[design.md](design.md) answers the hard questions one by one.

```mermaid
flowchart TB
  subgraph clients [Clients]
    UI["React web app<br/>Vite · TanStack Query · EventSource"]
    DESK["Desktop app<br/>Tauri 2 · .dmg / .msi"]
  end
  CADDY["Caddy<br/>HTTPS (production)"]
  UI -->|REST + SSE| CADDY
  DESK -->|REST + SSE, bearer token| CADDY
  CADDY --> BFF["BFF / API gateway<br/>axum · JWT · streaming uploads · serves the web app"]
  BFF -->|gRPC| CAT["Catalog<br/>users · models · datasets · evals"]
  BFF -->|gRPC| ORC["Orchestrator<br/>runs · expansion · outbox relay · leases"]
  BFF -->|gRPC| RES["Results<br/>per-sample results · aggregates · comparisons"]
  CAT --- PG[("Postgres: catalog")]
  CAT --- S3[("S3 store: dataset files")]
  ORC -->|gRPC: snapshot, samples| CAT
  ORC --- OPG[("Postgres: orchestrator")]
  ORC -->|eval.tasks, eval.runs, eval.dlq| K[("Redpanda / Kafka")]
  K -->|eval.tasks| W["Workers ×N<br/>provider call · scoring"]
  W -->|eval.results, eval.leases| K
  K -->|eval.results, eval.leases| ORC
  K -->|eval.results, eval.runs| RES
  RES --- RPG[("Postgres: results")]
  RES -->|PUBLISH run progress| R[("Redis")]
  R -->|one subscription per BFF| BFF
  W -->|Messages API| M["mock-llm"]
  W -->|Messages / Chat Completions| P["Anthropic · OpenAI · Ollama"]
  W <-->|shared rate limits, cancel flags| R
  CAT -->|model limits| R
  subgraph obs [Observability]
    J["Jaeger<br/>traces (OTLP)"]
    PR["Prometheus"] --> G["Grafana"]
  end
  BFF & CAT & ORC & RES & W -.->|OTLP| J
  PR -.->|scrape /metrics| BFF & CAT & ORC & RES & W
```

Locally, `make up` runs the infrastructure and `make dev` the services, with
Vite in front of the BFF instead of Caddy. In production everything runs
from [`deploy/prod`](../deploy/prod) on one machine ([self-hosting.md](self-hosting.md)).

## Services

| Service | Role | Interface | Data |
|---|---|---|---|
| `web` | The React app: datasets, eval builder with live prompt preview, run launcher, live progress, results, comparisons | `:5173` in development; served by the BFF in production | none |
| `services/bff` | Auth, validation, REST for the UI, streams uploads to the Catalog, serves the built web app | REST `:8000` | none (stateless) |
| `services/catalog` | Users, provider models, versioned datasets and evals, eval snapshots | gRPC `:51051` | `catalog` database, `prill-datasets` bucket |
| `services/orchestrator` | Creates runs, expands them into one task per sample per model, publishes tasks, tracks leases, records outcomes, cancels | gRPC `:51052`, Kafka | `orchestrator` database |
| `services/results` | Records every result, keeps per-model aggregates, publishes live progress, compares runs | gRPC `:51053`, Kafka, Redis | `results` database |
| `services/worker` | Consumes tasks, waits for the model's shared rate limit, calls the model (with retries), scores the output (asking a judge model for `llm_judge`), publishes results | Kafka, Redis | none (stateless; scale out freely) |
| `services/mock-llm` | Stand-in provider speaking the Anthropic Messages API; tunable accuracy, latency and error rate | HTTP `:8090` | none |
| `desktop` | The web app in a native window, signing in with a token kept in the OS keychain | Tauri 2 | none |
| `crates/proto` | gRPC and event contracts shared by all services | | |
| `crates/evalkit` | Template rendering and scorers, shared by the Catalog (validation), the BFF (preview) and Workers (scoring) | | |
| `crates/messaging` | Kafka topics, producer and consumer settings, the event envelope, batch receive | | |
| `crates/common` | Telemetry, shutdown, IDs, pagination cursors | | |
| `crates/testkit` | Test fixtures: Postgres, Redpanda and Redis containers, an in-process Catalog | | |

Why six services and not one binary: [ADR 15](adr/0015-services-not-a-modular-monolith.md).

## Topics

| Topic | Key | Producer → consumers | Carries |
|---|---|---|---|
| `eval.tasks` | task ID | Orchestrator → Workers | Self-contained tasks: rendered prompt, expected answer, scorer, model, limits |
| `eval.results` | run ID | Workers (and the Orchestrator, for dead letters and cancellation markers) → Orchestrator, Results | Each task's outcome, in order per run |
| `eval.leases` | task ID | Workers → Orchestrator | Claims and heartbeats |
| `eval.runs` | run ID | Orchestrator → Results | `RunStarted` (models, prices, totals) and `RunFinished` |
| `eval.dlq` | task ID | Orchestrator → (people) | Tasks that lost every attempt, with the reason |

Twelve partitions each. Keys are explained in [design.md](design.md#5-partition-keys-fairness-and-ordering).

## How a run flows

```mermaid
sequenceDiagram
  autonumber
  participant UI as Web app
  participant BFF
  participant ORC as Orchestrator
  participant CAT as Catalog
  participant K as Kafka
  participant W as Worker
  participant R as Redis
  participant P as Provider
  participant RES as Results
  UI->>BFF: POST /runs {eval_id, model_ids}
  BFF->>ORC: CreateRun (gRPC)
  ORC->>CAT: GetEvalSnapshot
  CAT-->>ORC: pinned eval and dataset versions, model prices and limits
  ORC->>ORC: save run (pending) and a "started" outbox row, one transaction
  ORC-->>BFF: run (pending)
  BFF-->>UI: 201
  loop expander, a page of samples at a time
    ORC->>CAT: ListSamples(cursor)
    ORC->>ORC: insert tasks (pending) and save the cursor
  end
  ORC->>K: relay: RunStarted → eval.runs
  ORC->>K: relay: pending tasks → eval.tasks, then mark them queued
  K->>W: task
  W->>K: claim (eval.leases), heartbeat every 20 s
  W->>R: take a request and tokens from the model's buckets
  W->>P: completion request
  P-->>W: output and token usage
  W->>W: score (a second call for llm_judge)
  W->>K: result → eval.results, then store the offset
  K->>RES: results, in batches: record each task once
  RES->>R: progress snapshot (at most every 250 ms per run)
  R-->>BFF: one subscription per BFF
  BFF-->>UI: SSE "progress"
  K->>ORC: results, in batches: settle tasks, complete the run
  ORC->>K: relay: RunFinished → eval.runs
  BFF-->>UI: SSE "end"
```

1. **`POST /runs`.** The Orchestrator pins the eval version (and through it
   the dataset version), checks the models, and saves the run as `pending`.
2. **Expansion.** The expander pages through the dataset's samples and
   writes one task row per sample × model, rendering each prompt once. Its
   cursor is saved with each page, so a crash resumes where it stopped.
3. **The outbox relay.** The tasks table is a transactional outbox: the
   relay publishes task rows to `eval.tasks` and marks them `queued` once
   Kafka acknowledges. It takes runs in turns and keeps at most 500
   unfinished tasks per run in Kafka, so a big run can't hold up the runs
   started after it.
4. **Workers** claim a task (`eval.leases`), take a request and its tokens
   from the model's rate-limit buckets in Redis (shared by every Worker),
   call the model, score the answer and publish to `eval.results`. A
   task's offset is committed only after its result is published, so a
   crashed Worker's tasks are redelivered.
5. **The Orchestrator's results consumer** records each task's first
   outcome (a redelivered duplicate changes nothing) and completes the run
   when every task is done. It works in batches of up to 500 messages, one
   transaction each.
6. **The Results service** reads the same results in its own consumer
   group, along with run events from `eval.runs`. It stores outputs and
   scores, keeps per-model counters, and publishes a progress snapshot to
   Redis at most every 250 ms per run.
7. **The BFF** holds one Redis subscription per run being watched, however
   many browsers are watching, and streams the snapshots over SSE.

Failure paths (leases, retries, dead letters, cancellation) are in
[ADR 8](adr/0008-failure-handling.md) and [design.md](design.md).

## Data

Each service owns its database; nothing reads another service's tables.
Cross-service references are IDs only, and what a service needs from
another is copied into its own rows when a run is created: the
Orchestrator keeps each run's prompt template, scorer and prices; the
Results service keeps model names and prices from `RunStarted`. That's what
lets a run be re-derived from its own records, whatever is edited later.

**Catalog**

```mermaid
erDiagram
  users ||--o{ datasets : owns
  users ||--o{ evals : owns
  datasets ||--|{ dataset_versions : "immutable versions"
  dataset_versions ||--o{ samples : contains
  evals ||--|{ eval_versions : "immutable versions"
  dataset_versions ||--o{ eval_versions : "pinned by"
  users {
    uuid id PK
    text email
    text password_hash
    text role
  }
  provider_models {
    uuid id PK
    text provider
    text model_name
    int rpm_limit
    int tpm_limit
    bigint price_in_micros_per_mtok
    bigint price_out_micros_per_mtok
    bool enabled
  }
  datasets {
    uuid id PK
    uuid owner_id FK
    text name
    int latest_version
  }
  dataset_versions {
    uuid id PK
    uuid dataset_id FK
    int version
    text blob_key
    int sample_count
  }
  samples {
    uuid id PK
    uuid dataset_version_id FK
    int ordinal
    text input
    text expected
    jsonb metadata
  }
  evals {
    uuid id PK
    uuid owner_id FK
    text name
    int latest_version
  }
  eval_versions {
    uuid id PK
    uuid eval_id FK
    int version
    uuid dataset_version_id FK
    text prompt_template
    text scorer_type
    jsonb scorer_config
  }
```

**Orchestrator**

```mermaid
erDiagram
  runs ||--|{ run_models : targets
  runs ||--o{ tasks : "expands into"
  run_models ||--o{ tasks : "one per sample"
  runs ||--o{ run_events : "outbox"
  runs |o--o| runs : "retry_of"
  runs {
    uuid id PK
    uuid owner_id
    uuid eval_version_id
    uuid dataset_version_id
    text prompt_template
    text scorer_type
    jsonb judge
    text status
    int total_tasks
    int expanded_samples
    int succeeded
    int failed
    uuid retry_of FK
  }
  run_models {
    uuid run_id FK
    uuid provider_model_id
    int rpm_limit
    int tpm_limit
    bigint price_in_micros_per_mtok
    int succeeded
    int failed
  }
  tasks {
    uuid id PK
    uuid run_id FK
    uuid provider_model_id FK
    uuid sample_id
    text prompt
    text status
    int attempt
    text lease_owner
    timestamptz lease_expires_at
    text dead_letter_reason
  }
  run_events {
    bigint id PK
    uuid run_id FK
    text kind
    timestamptz published_at
  }
```

**Results**

```mermaid
erDiagram
  runs ||--|{ run_models : "aggregates per model"
  runs ||--o{ task_results : "one per task"
  runs {
    uuid id PK
    uuid owner_id
    int total_tasks
    text state
    bool closed
    text judge_display_name
  }
  run_models {
    uuid run_id FK
    uuid provider_model_id
    bigint price_in_micros_per_mtok
    int passed
    int failed
    int errored
    float score_sum
    bigint input_tokens
    bigint output_tokens
  }
  task_results {
    uuid task_id PK
    uuid run_id FK
    uuid provider_model_id
    int sample_ordinal
    int attempt
    text outcome
    text output
    float score
    int latency_ms
    text error_kind
    timestamptz recorded_at
  }
```

`task_results.task_id` is the primary key, which is what makes "first result
wins" a plain `ON CONFLICT DO NOTHING`. Prices are integer micro-dollars per
million tokens, so costs add up exactly.
