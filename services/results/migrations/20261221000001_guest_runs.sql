-- When a guest's run expires (from RunStarted); its results are deleted some
-- time after it (ADR 16). NULL: kept.
ALTER TABLE runs ADD COLUMN expires_at timestamptz;
CREATE INDEX runs_expires_idx ON runs (expires_at) WHERE expires_at IS NOT NULL;
