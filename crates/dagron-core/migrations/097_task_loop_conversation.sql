-- Mirrors migrations_pg/128_task_loop_conversation.sql: the conversation a
-- `repeat:` loop over a `type: workflow` task is kept as (A2). The engine
-- writes it as it parks the loop's first turn, and it is kept through the
-- loop's turns, a retry and a rerun: the loop is one conversation for the
-- task's life (`agent` 'loop', keyed `run:<run>/<task>`), each turn a journal
-- step. NULL on a task that is not such a loop, and on every row before this.
ALTER TABLE task_runs ADD COLUMN loop_conversation TEXT;
