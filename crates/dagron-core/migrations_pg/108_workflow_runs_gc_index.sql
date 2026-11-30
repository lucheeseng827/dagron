-- no-transaction
-- Retention GC's reads (SCALE_ROADMAP 0.1): `db::gc_old_runs`' three deletes
-- and `db::archivable_runs`' batches, oldest first, look among the finished
-- runs for those that finished before the cutoff. With no index of
-- `finished_at`, each sweep read every row of workflow_runs, once for each
-- delete; with this one it reads the runs past the cutoff. Partial on the
-- predicate those reads carry, word for word, so the planner may take it,
-- and so it holds no run that has yet to finish, whose `finished_at` the
-- next write would move. The enterprise build's migrations_pg_ee/900 has
-- (status, finished_at), for its failed-runs view; this one is every build's,
-- and ordered by `finished_at` alone, as the archive batch's ORDER BY … LIMIT
-- is.
-- Postgres alone: SQLite plans without statistics, and migrations/078 says
-- what a new index of workflow_runs costs the one-node build's reads there.
-- Same care as 047: CONCURRENTLY, in its own single-statement migration.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_runs_gc
    ON workflow_runs (finished_at)
    WHERE status IN ('succeeded','failed','cancelled') AND finished_at IS NOT NULL;
