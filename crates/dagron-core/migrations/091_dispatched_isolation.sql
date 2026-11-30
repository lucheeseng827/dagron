-- Mirrors migrations_pg/119_dispatched_isolation.sql: the envelope a task was
-- dispatched under, and the fence it went out under.
ALTER TABLE task_runs ADD COLUMN dispatched_isolation TEXT;
ALTER TABLE task_runs ADD COLUMN dispatched_fence INTEGER;
