-- Mirrors migrations_pg/111_conversations.sql: conversations, their inbox and
-- their step journal (dagron-core's `conversation` module). The same columns, so the
-- binding code is the same on both backends.
CREATE TABLE IF NOT EXISTS conversations (
    id               TEXT PRIMARY KEY,
    agent            TEXT NOT NULL,
    conversation_key TEXT,
    status           TEXT NOT NULL DEFAULT 'open',
    state            TEXT NOT NULL DEFAULT '{}',
    event_seq        INTEGER NOT NULL DEFAULT 0,
    read_seq         INTEGER NOT NULL DEFAULT 0,
    seen_seq         INTEGER NOT NULL DEFAULT 0,
    wake_at          TEXT,
    ready_at         TEXT,
    claimed_by       TEXT,
    lease_expires_at TEXT,
    version          INTEGER NOT NULL DEFAULT 0,
    session_id       TEXT,
    created_by       TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_conversations_agent_key
    ON conversations (agent, conversation_key)
    WHERE conversation_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_conversations_open_agent
    ON conversations (agent, ready_at)
    WHERE status = 'open';

CREATE INDEX IF NOT EXISTS idx_conversations_claimed_by
    ON conversations (claimed_by, lease_expires_at)
    WHERE claimed_by IS NOT NULL;

CREATE TABLE IF NOT EXISTS conversation_events (
    conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    seq             INTEGER NOT NULL,
    kind            TEXT NOT NULL,
    payload         TEXT NOT NULL,
    idempotency_key TEXT,
    sender          TEXT,
    created_at      TEXT NOT NULL,
    PRIMARY KEY (conversation_id, seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_conversation_events_idempotency
    ON conversation_events (conversation_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS conversation_journal (
    conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    seq             INTEGER NOT NULL,
    step_key        TEXT NOT NULL,
    turn            INTEGER NOT NULL,
    kind            TEXT NOT NULL,
    status          TEXT NOT NULL,
    input_hash      TEXT,
    output          TEXT,
    error           TEXT,
    fence           INTEGER NOT NULL,
    started_at      TEXT NOT NULL,
    ended_at        TEXT,
    PRIMARY KEY (conversation_id, seq),
    UNIQUE (conversation_id, step_key)
);

CREATE INDEX IF NOT EXISTS idx_conversation_journal_turn
    ON conversation_journal (conversation_id, turn);
