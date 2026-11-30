-- Mirrors migrations_pg/113_agents.sql and 114_run_triggers_conversation_step.sql:
-- the agents registry, and one run per conversation step.
CREATE TABLE IF NOT EXISTS agents (
    name        TEXT PRIMARY KEY,
    description TEXT NOT NULL DEFAULT '',
    version     INTEGER NOT NULL DEFAULT 1,
    created_by  TEXT,
    created_at  TEXT NOT NULL,
    updated_by  TEXT,
    updated_at  TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_run_triggers_conversation_step
    ON run_triggers (source) WHERE kind = 'conversation';
