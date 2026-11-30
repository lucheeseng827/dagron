-- no-transaction
-- The reap's slice (`db::postgres::reap_slice`, DAGRON_CI_PLAN 10.10): each
-- pass reads the next running runs after its cursor, in id order, LIMIT 256.
-- With no index of running runs by id it read workflow_runs' primary key
-- from the cursor on and filtered out every finished run it met, so a pass
-- grew with the runs kept, not with those running. Partial on the slice's
-- predicate, word for word, so the planner may take it, and so it holds only
-- the running runs: a run leaves it as it ends or starts to stop. SQLite has
-- its twin, idx_workflow_runs_reapable (migrations/079), whose predicate adds
-- the admission clause SQLite's slice carries.
-- Same care as 047 and 108: CONCURRENTLY, in its own single-statement
-- migration; an interrupted build leaves an INVALID index the engine warns
-- of at start, and REINDEX INDEX CONCURRENTLY rebuilds it.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_runs_reap_slice
    ON workflow_runs (id)
    WHERE status = 'running' AND stopping_as IS NULL;
