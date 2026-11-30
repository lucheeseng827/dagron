-- The isolation envelope a task was dispatched under, after every floor (the
-- operator's, the one for runs that are not trusted, an agent's), in its
-- canonical spelling, and the fence of the claim it went out under: what a
-- run's attestation digests (`isolation_digest`). Read only while the fence is
-- the task's own (`dispatched_fence = version`), so an envelope an earlier
-- attempt went out under is never taken for a later one's.
--
-- Written by the engine at dispatch, and by dagron-api for a remote runner's
-- job, for a task with an envelope; NULL for a task with none.
-- Nullable columns with no default: adding them rewrites no row.
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS dispatched_isolation TEXT;
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS dispatched_fence BIGINT;
