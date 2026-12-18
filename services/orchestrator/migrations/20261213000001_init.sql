-- Orchestrator schema: runs, the models each run targets, and one task per
-- (sample, model). The tasks table doubles as the transactional outbox:
-- a task is written as 'pending' in the same transaction that creates it,
-- and a relay publishes pending tasks to Kafka, marking them 'queued' only
-- after the broker acknowledges them.

CREATE TABLE runs (
    id                 uuid PRIMARY KEY,
    owner_id           uuid NOT NULL,
    -- The creator's role, so background expansion reads samples with the same
    -- access the creator had.
    owner_role         text NOT NULL CHECK (owner_role IN ('member', 'admin')),
    eval_id            uuid NOT NULL,
    eval_name          text NOT NULL,
    eval_version       integer NOT NULL CHECK (eval_version > 0),
    eval_version_id    uuid NOT NULL,
    dataset_version_id uuid NOT NULL,
    dataset_name       text NOT NULL,
    -- Pinned copies of the eval version, so a run never changes under us.
    prompt_template    text NOT NULL,
    scorer_type        text NOT NULL
        CHECK (scorer_type IN ('exact_match', 'regex', 'json_schema', 'llm_judge')),
    scorer_config      jsonb NOT NULL,
    max_output_tokens  integer NOT NULL CHECK (max_output_tokens > 0),
    status             text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'expanding', 'running', 'completed', 'failed')),
    sample_count       integer NOT NULL CHECK (sample_count >= 0),
    model_count        integer NOT NULL CHECK (model_count > 0),
    total_tasks        integer NOT NULL CHECK (total_tasks >= 0),
    -- Expansion progress, so a crash mid-way resumes where it stopped.
    expanded_samples   integer NOT NULL DEFAULT 0,
    expansion_cursor   text,
    succeeded          integer NOT NULL DEFAULT 0,
    failed             integer NOT NULL DEFAULT 0,
    failure_reason     text,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    started_at         timestamptz,
    finished_at        timestamptz
);

-- UUIDv7 ids sort by creation time, so "newest first" is "id DESC".
CREATE INDEX runs_owner_idx ON runs (owner_id, id DESC);
CREATE INDEX runs_eval_idx ON runs (eval_id, id DESC);
CREATE INDEX runs_to_expand_idx ON runs (id) WHERE status IN ('pending', 'expanding');

CREATE TABLE run_models (
    run_id            uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    provider_model_id uuid NOT NULL,
    position          smallint NOT NULL,
    provider          text NOT NULL CHECK (provider IN ('anthropic', 'openai', 'ollama', 'mock')),
    model_name        text NOT NULL,
    display_name      text NOT NULL,
    succeeded         integer NOT NULL DEFAULT 0,
    failed            integer NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, provider_model_id)
);

CREATE TABLE tasks (
    id                uuid PRIMARY KEY,
    run_id            uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    provider_model_id uuid NOT NULL,
    sample_id         uuid NOT NULL,
    sample_ordinal    integer NOT NULL,
    prompt            text NOT NULL,
    expected          text,
    status            text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'queued', 'succeeded', 'failed')),
    attempt           integer NOT NULL DEFAULT 1 CHECK (attempt > 0),
    error_kind        text,
    error_message     text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    queued_at         timestamptz,
    finished_at       timestamptz,
    -- Filled in by leases and retries (Days 8-9).
    lease_owner       text,
    lease_expires_at  timestamptz,
    -- Re-running an interrupted expansion can't create duplicates.
    UNIQUE (run_id, sample_id, provider_model_id),
    FOREIGN KEY (run_id, provider_model_id) REFERENCES run_models (run_id, provider_model_id)
);

-- The outbox scan: oldest pending tasks first.
CREATE INDEX tasks_outbox_idx ON tasks (id) WHERE status = 'pending';
