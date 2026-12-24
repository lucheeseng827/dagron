-- When a task's latest attempt began: the time a worker claimed it. Every
-- claim writes it with the lease, and every reset that clears `finished_at`
-- clears it too, so the two bracket the latest attempt. Mirrors
-- migrations/094_task_started_at.sql. NULL on every existing row.
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS started_at TEXT;
