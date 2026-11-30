-- Mirrors migrations_pg/117_task_finishes.sql: a task's end the engine did
-- not see happen, queued to be counted.
CREATE TABLE IF NOT EXISTS task_finishes (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT NOT NULL,
    succeeded  BOOLEAN NOT NULL,
    created_at TEXT NOT NULL
);
