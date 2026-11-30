-- Mirrors migrations_pg/118_task_finishes_claimed.sql: a queued end is
-- claimed, and dropped once counted.
ALTER TABLE task_finishes ADD COLUMN taken_by TEXT;
ALTER TABLE task_finishes ADD COLUMN taken_at TEXT;
