-- no-transaction
-- The agent-deadline sweep (fail_overdue_agent_tasks) reads this index on
-- every pass: the `type: agent` tasks parked on a deadline. Partial, of
-- running rows alone, led by `status` as 101-105 are (the SQLite twin has the
-- same text). CONCURRENTLY in its own single-statement migration, so building
-- it never blocks a claim; an interrupted build leaves an INVALID index that
-- the engine warns of at start (REINDEX INDEX CONCURRENTLY rebuilds it).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_runs_agent_deadline
    ON task_runs (status, agent_deadline_at)
    WHERE status = 'running' AND agent_deadline_at IS NOT NULL;
