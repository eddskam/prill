-- Days 8-9: leases, retries, dead-lettering, cancellation and re-runs.

-- Runs can be cancelled. 'cancelling' lasts until the cancellation has
-- passed through the results stream (see ADR 8).
ALTER TABLE runs DROP CONSTRAINT runs_status_check;
ALTER TABLE runs ADD CONSTRAINT runs_status_check
    CHECK (status IN ('pending', 'expanding', 'running', 'cancelling', 'completed', 'failed', 'cancelled'));
ALTER TABLE runs
    -- Tasks that never ran: succeeded + failed + cancelled = total_tasks.
    ADD COLUMN cancelled integer NOT NULL DEFAULT 0,
    -- A run made by "re-run errors" points at the run it re-ran.
    ADD COLUMN retry_of uuid REFERENCES runs (id) ON DELETE SET NULL;

-- A re-run covers only some (sample, model) pairs, so models can have
-- different task counts. NULL means total_tasks / model_count.
ALTER TABLE run_models ADD COLUMN total integer CHECK (total >= 0);

-- 'dead': the Orchestrator gave up after the last attempt (counted as failed).
-- 'cancelled': the run was cancelled before the task got a result.
ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_status_check
    CHECK (status IN ('pending', 'queued', 'succeeded', 'failed', 'dead', 'cancelled'));

-- Set when the lease sweeper gives up on a task. The task goes back to
-- 'pending', and the outbox relay then sends it to the dead-letter topic
-- together with a stand-in failure result, instead of to the workers.
ALTER TABLE tasks ADD COLUMN dead_letter_reason text;

-- The lease sweeper's scan: claimed tasks whose lease has run out. Tasks
-- still waiting in Kafka have no lease and are never swept.
CREATE INDEX tasks_lease_idx ON tasks (lease_expires_at)
    WHERE status = 'queued' AND lease_expires_at IS NOT NULL;

-- Re-run lookups: a run's errored tasks.
CREATE INDEX tasks_run_status_idx ON tasks (run_id, status);

-- 'cancel' events go to eval.results as a RunControl message, not eval.runs.
ALTER TABLE run_events DROP CONSTRAINT run_events_kind_check;
ALTER TABLE run_events ADD CONSTRAINT run_events_kind_check
    CHECK (kind IN ('started', 'finished', 'cancel'));
