-- A task's end that the engine did not see happen, queued to be counted
-- (dagron-core's `db::take_finishes`). A task is counted where it ends: the
-- scheduler's counters and the meter seam, once, by the engine that marked
-- it. Some ends are written outside an engine's own completion: an agent's
-- answer (`complete_activation`, in dagron-api), an approval a person
-- resolves, a job dagron-api refuses a remote runner. Each such end writes
-- a row here, in the transaction that writes the end where it can, and an
-- engine's `finishes` sweep takes the rows and counts each once.
--
-- One row a finish, not a task: a task resolved again after a rerun is
-- counted again, as an engine counts it.
CREATE TABLE IF NOT EXISTS task_finishes (
    id         BIGSERIAL PRIMARY KEY,
    task_id    TEXT NOT NULL,
    succeeded  BOOLEAN NOT NULL,
    created_at TEXT NOT NULL
);
