-- R2, the poison-task cap: how many times a task's worker was lost (its lease,
-- or its runner's session, lapsed while it ran). The lease sweep fails the
-- task at DAGRON_LOST_WORKER_LIMIT instead of handing it out for ever.
-- Mirrors migrations/093_task_lost_workers.sql.
ALTER TABLE task_runs ADD COLUMN lost_workers INTEGER NOT NULL DEFAULT 0;
