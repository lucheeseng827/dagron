-- Mirrors migrations_pg/130_action_execute.sql's mark on a run: the action
-- intent a compiled action run belongs to. A SQLite datastore makes no
-- action run (actions are Postgres's), so it is NULL on every run here, and
-- this engine dispatches no task that names an action class's
-- ServiceAccount (`dagron-action-*`).
ALTER TABLE workflow_runs ADD COLUMN action_intent_id TEXT;
