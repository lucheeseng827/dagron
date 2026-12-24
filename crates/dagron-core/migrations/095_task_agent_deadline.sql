-- Mirrors migrations_pg/124_task_agent_deadline.sql and its index, 125: the
-- deadline a parked `type: agent` task waits for its answer until. Led by
-- `status`, as 076's are, so the sweep's read takes it.
ALTER TABLE task_runs ADD COLUMN agent_deadline_at TEXT;
CREATE INDEX IF NOT EXISTS idx_task_runs_agent_deadline
    ON task_runs (status, agent_deadline_at)
    WHERE status = 'running' AND agent_deadline_at IS NOT NULL;
