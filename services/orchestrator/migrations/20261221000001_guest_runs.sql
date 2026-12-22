-- A guest's runs end with the guest (ADR 16): they are cancelled if still
-- unfinished at this time, and deleted some time after it. NULL: kept.
ALTER TABLE runs ADD COLUMN expires_at timestamptz;
CREATE INDEX runs_expires_idx ON runs (expires_at) WHERE expires_at IS NOT NULL;
