-- A `type: agent` task waits for its answer until a deadline, not for ever.
-- The engine writes it as it parks the task on its conversation: its
-- `timeout_secs`, or 15 minutes where it names none, under
-- DAGRON_MAX_TASK_TIMEOUT_SECS. The `agent_deadlines` sweep fails a task
-- still parked past it (db::fail_overdue_agent_tasks); the answer, a rerun
-- and a reset clear it, as they clear `agent_conversation`. A task parked
-- before this has none, and waits as it did.
-- Mirrors migrations/095_task_agent_deadline.sql. Nullable, no default:
-- adding it rewrites no row. Its index is built in 125, concurrently.
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS agent_deadline_at TEXT;
