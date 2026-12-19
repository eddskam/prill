-- Day 10: rate limits, the LLM judge, and fair publishing.

-- Each model's limits as the Catalog had them when the run was created.
-- They travel in every task as a fallback; Workers prefer the live values
-- the Catalog mirrors into Redis. 0 means no limit.
ALTER TABLE run_models
    ADD COLUMN rpm_limit integer NOT NULL DEFAULT 0 CHECK (rpm_limit >= 0),
    ADD COLUMN tpm_limit integer NOT NULL DEFAULT 0 CHECK (tpm_limit >= 0);

-- The judge model of an llm_judge run, fixed at creation like the run's
-- models (name, limits, prices). NULL for other scorers.
ALTER TABLE runs ADD COLUMN judge jsonb;

-- The relay takes each active run's oldest pending tasks, a few per run.
CREATE INDEX tasks_pending_by_run_idx ON tasks (run_id, id) WHERE status = 'pending';
