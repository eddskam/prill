-- The W3C traceparent of the request that created the run, when it was
-- traced. Tasks are published later, by the outbox relay, and join (or
-- link to) this trace through it.
ALTER TABLE runs ADD COLUMN trace_parent text;

-- Keeps the backlog metrics (tasks sent to Workers without a result yet)
-- an index-only count, however many finished tasks the table holds.
CREATE INDEX tasks_queued_idx ON tasks (id) WHERE status = 'queued';
