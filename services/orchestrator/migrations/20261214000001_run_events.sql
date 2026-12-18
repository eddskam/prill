-- Day 5: run lifecycle events for other services (the Results service).
--
-- Prices are copied from the Catalog when a run is created, so editing a
-- model's price later doesn't change what an existing run cost.
ALTER TABLE run_models
    ADD COLUMN price_in_micros_per_mtok  bigint NOT NULL DEFAULT 0 CHECK (price_in_micros_per_mtok >= 0),
    ADD COLUMN price_out_micros_per_mtok bigint NOT NULL DEFAULT 0 CHECK (price_out_micros_per_mtok >= 0);

-- A second outbox, for run events. A row is written in the same transaction
-- as the state change it announces; the relay builds the event from the
-- run's current rows when it publishes (everything it reads is fixed by
-- then), and stamps published_at once Kafka acknowledges.
CREATE TABLE run_events (
    id           bigserial PRIMARY KEY,
    run_id       uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    kind         text NOT NULL CHECK (kind IN ('started', 'finished')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX run_events_outbox_idx ON run_events (id) WHERE published_at IS NULL;

-- Announce runs that existed before this migration, so the Results service
-- learns about them too.
INSERT INTO run_events (run_id, kind) SELECT id, 'started' FROM runs ORDER BY id;
INSERT INTO run_events (run_id, kind)
    SELECT id, 'finished' FROM runs WHERE status IN ('completed', 'failed') ORDER BY id;
