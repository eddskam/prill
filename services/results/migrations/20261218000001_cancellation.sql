-- Days 8-9: cancelled runs.
--
-- A run is closed by the cancellation marker on `eval.results`, which sits
-- among the run's results at the same point for every consumer: results
-- before it count, results after it don't. `closed` records that the
-- marker was applied. The RunFinished(cancelled) event on `eval.runs` may
-- arrive earlier (another topic, so no ordering), and only sets `state`.
ALTER TABLE runs DROP CONSTRAINT runs_state_check;
ALTER TABLE runs ADD CONSTRAINT runs_state_check
    CHECK (state IN ('running', 'completed', 'failed', 'cancelled'));
ALTER TABLE runs ADD COLUMN closed boolean NOT NULL DEFAULT false;
