-- The agents whose conversations a runner session takes (`OpenSession.agents`):
-- each one the runner holds the label `agent-<name>` for. Empty, as every
-- session opened before this column and every older runner's: it is given no
-- conversations. A constant default, so adding the column rewrites no row.
ALTER TABLE runner_sessions ADD COLUMN IF NOT EXISTS agents TEXT[] NOT NULL DEFAULT '{}';
