-- Mirrors migrations_pg/112_runner_sessions_agents.sql: the agents whose
-- conversations a runner session takes, comma-separated as `labels` is here.
-- Empty: it is given no conversations.
ALTER TABLE runner_sessions ADD COLUMN agents TEXT NOT NULL DEFAULT '';
