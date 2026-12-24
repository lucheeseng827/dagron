-- Runners and their join tokens on one node: see
-- migrations_pg/091_runner_sessions.sql. A one-node dagron-api gives a
-- runner session conversations alone (a worker serving agents); the engine
-- on the file runs every task. So the runner, its credential and its join
-- token are kept here as on Postgres, and `labels` (here, as on
-- `runner_sessions`, and `runner_sessions.agents`) holds the JSON text of a
-- list where Postgres has an array; `agents` written before this, empty,
-- reads as no agents.
CREATE TABLE IF NOT EXISTS runner_join_tokens (
    id          TEXT PRIMARY KEY,
    prefix      TEXT NOT NULL,
    token_hash  TEXT NOT NULL,
    labels      TEXT NOT NULL,
    max_uses    INTEGER NOT NULL,
    uses        INTEGER NOT NULL DEFAULT 0,
    created_by  TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    expires_at  TEXT NOT NULL,
    revoked_at  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_runner_join_tokens_prefix
    ON runner_join_tokens (prefix);

CREATE TABLE IF NOT EXISTS runners (
    id                 TEXT PRIMARY KEY,
    name               TEXT NOT NULL,
    prefix             TEXT NOT NULL,
    token_hash         TEXT NOT NULL,
    labels             TEXT NOT NULL,
    os                 TEXT,
    arch               TEXT,
    capacity           INTEGER NOT NULL,
    version            TEXT,
    join_token_id      TEXT,
    created_at         TEXT NOT NULL,
    last_seen_at       TEXT,
    revoked_at         TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_runners_prefix ON runners (prefix);
CREATE INDEX IF NOT EXISTS idx_runner_sessions_runner ON runner_sessions (runner_id);
