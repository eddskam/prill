-- Results schema. Everything here is learned from Kafka: run events
-- (`eval.runs`) and task results (`eval.results`). The two topics aren't
-- ordered relative to each other, so a run's results can arrive before its
-- RunStarted: rows are upserted, and the run's details stay NULL until the
-- event arrives.

CREATE TABLE runs (
    id             uuid PRIMARY KEY,
    -- NULL until RunStarted arrives; such a run is visible to admins only.
    owner_id       uuid,
    eval_id        uuid,
    eval_name      text,
    eval_version   integer,
    dataset_name   text,
    total_tasks    integer NOT NULL DEFAULT 0 CHECK (total_tasks >= 0),
    state          text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'completed', 'failed')),
    failure_reason text,
    created_at     timestamptz,
    finished_at    timestamptz,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- Per-model counters, bumped with each result, so progress is a cheap read.
CREATE TABLE run_models (
    run_id                    uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    provider_model_id         uuid NOT NULL,
    -- From RunStarted; NULL (and last in order) until it arrives.
    position                  smallint,
    provider                  text,
    model_name                text,
    display_name              text,
    price_in_micros_per_mtok  bigint NOT NULL DEFAULT 0,
    price_out_micros_per_mtok bigint NOT NULL DEFAULT 0,
    total                     integer NOT NULL DEFAULT 0,
    passed                    integer NOT NULL DEFAULT 0,
    failed                    integer NOT NULL DEFAULT 0,
    errored                   integer NOT NULL DEFAULT 0,
    score_sum                 double precision NOT NULL DEFAULT 0,
    input_tokens              bigint NOT NULL DEFAULT 0,
    output_tokens             bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, provider_model_id)
);

-- One row per task: the first result recorded wins, the same rule the
-- Orchestrator applies, so both services always count the same.
CREATE TABLE task_results (
    task_id           uuid PRIMARY KEY,
    run_id            uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    provider_model_id uuid NOT NULL,
    sample_id         uuid NOT NULL,
    sample_ordinal    integer NOT NULL,
    attempt           integer NOT NULL,
    worker_id         text NOT NULL,
    prompt            text NOT NULL,
    expected          text,
    outcome           text NOT NULL CHECK (outcome IN ('passed', 'failed', 'errored')),
    output            text,
    score             double precision,
    score_detail      text NOT NULL DEFAULT '',
    latency_ms        integer,
    input_tokens      integer NOT NULL DEFAULT 0,
    output_tokens     integer NOT NULL DEFAULT 0,
    provider_calls    integer NOT NULL DEFAULT 0,
    error_kind        text,
    error_message     text,
    finished_at       timestamptz,
    recorded_at       timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (run_id, provider_model_id) REFERENCES run_models (run_id, provider_model_id)
);

-- Per-sample listing, in dataset order.
CREATE INDEX task_results_listing_idx ON task_results (run_id, sample_ordinal, provider_model_id);
-- Latency percentiles per model, over tasks that got an answer.
CREATE INDEX task_results_latency_idx ON task_results (run_id, provider_model_id, latency_ms)
    WHERE outcome <> 'errored';
-- Recent throughput, for the ETA.
CREATE INDEX task_results_recorded_idx ON task_results (run_id, recorded_at);
