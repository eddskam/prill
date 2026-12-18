-- Catalog schema: users, provider models, datasets and evals.
-- Datasets and evals are split into a mutable "head" row (name, description,
-- latest_version) and immutable, append-only version rows.

CREATE TABLE users (
    id            uuid PRIMARY KEY,
    email         text        NOT NULL,
    password_hash text        NOT NULL,
    role          text        NOT NULL CHECK (role IN ('member', 'admin')),
    created_at    timestamptz NOT NULL DEFAULT now()
);
-- Emails are compared case-insensitively.
CREATE UNIQUE INDEX users_email_key ON users (lower(email));

CREATE TABLE provider_models (
    id                        uuid PRIMARY KEY,
    provider                  text        NOT NULL CHECK (provider IN ('anthropic', 'openai', 'ollama', 'mock')),
    model_name                text        NOT NULL,
    display_name              text        NOT NULL,
    rpm_limit                 integer     NOT NULL CHECK (rpm_limit > 0),
    tpm_limit                 integer     NOT NULL CHECK (tpm_limit > 0),
    -- Integer micro-USD per million tokens: money is never a float.
    price_in_micros_per_mtok  bigint      NOT NULL CHECK (price_in_micros_per_mtok >= 0),
    price_out_micros_per_mtok bigint      NOT NULL CHECK (price_out_micros_per_mtok >= 0),
    enabled                   boolean     NOT NULL DEFAULT true,
    created_at                timestamptz NOT NULL DEFAULT now(),
    updated_at                timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, model_name)
);

CREATE TABLE datasets (
    id             uuid PRIMARY KEY,
    owner_id       uuid        NOT NULL REFERENCES users (id),
    name           text        NOT NULL,
    description    text        NOT NULL DEFAULT '',
    latest_version integer     NOT NULL CHECK (latest_version >= 1),
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, name)
);

CREATE TABLE dataset_versions (
    id           uuid PRIMARY KEY,
    dataset_id   uuid        NOT NULL REFERENCES datasets (id),
    version      integer     NOT NULL CHECK (version >= 1),
    blob_key     text        NOT NULL,
    sha256       text        NOT NULL,
    size_bytes   bigint      NOT NULL CHECK (size_bytes > 0),
    sample_count integer     NOT NULL CHECK (sample_count > 0),
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, version)
);

CREATE TABLE samples (
    id                 uuid PRIMARY KEY,
    dataset_version_id uuid    NOT NULL REFERENCES dataset_versions (id),
    ordinal            integer NOT NULL CHECK (ordinal >= 0),
    input              text    NOT NULL,
    expected           text,
    metadata           jsonb   NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (dataset_version_id, ordinal)
);

CREATE TABLE evals (
    id             uuid PRIMARY KEY,
    owner_id       uuid        NOT NULL REFERENCES users (id),
    name           text        NOT NULL,
    description    text        NOT NULL DEFAULT '',
    latest_version integer     NOT NULL CHECK (latest_version >= 1),
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, name)
);

CREATE TABLE eval_versions (
    id                 uuid PRIMARY KEY,
    eval_id            uuid        NOT NULL REFERENCES evals (id),
    version            integer     NOT NULL CHECK (version >= 1),
    dataset_version_id uuid        NOT NULL REFERENCES dataset_versions (id),
    prompt_template    text        NOT NULL,
    scorer_type        text        NOT NULL CHECK (scorer_type IN ('exact_match', 'regex', 'json_schema', 'llm_judge')),
    scorer_config      jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (eval_id, version)
);
CREATE INDEX eval_versions_dataset_version_idx ON eval_versions (dataset_version_id);
