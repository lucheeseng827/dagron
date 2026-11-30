-- Conversations, their inbox and their step journal
-- (dagron-core's `conversation` module has the contract).
--
-- A conversation is claimed as a task is: `claimed_by`, `lease_expires_at`
-- and `version` are the claim, its lease and its fence, and every write a
-- holder makes is refused once they are no longer its own. It is claimable
-- while open and while an event has arrived that no activation has seen
-- (`event_seq > seen_seq`), or its timer has passed (`wake_at`); a lapsed
-- lease is taken over by the next claim.
--
-- New tables, so their indexes are made here, in the same transaction: there
-- is nothing to build them over yet.
CREATE TABLE IF NOT EXISTS conversations (
    id               TEXT PRIMARY KEY,
    agent            TEXT NOT NULL,
    conversation_key TEXT,
    status           TEXT NOT NULL DEFAULT 'open',
    state            TEXT NOT NULL DEFAULT '{}',
    event_seq        BIGINT NOT NULL DEFAULT 0,
    read_seq         BIGINT NOT NULL DEFAULT 0,
    seen_seq         BIGINT NOT NULL DEFAULT 0,
    wake_at          TEXT,
    ready_at         TEXT,
    claimed_by       TEXT,
    lease_expires_at TEXT,
    version          BIGINT NOT NULL DEFAULT 0,
    session_id       TEXT,
    created_by       TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

-- Get-or-create by the caller's own key, per agent.
CREATE UNIQUE INDEX IF NOT EXISTS idx_conversations_agent_key
    ON conversations (agent, conversation_key)
    WHERE conversation_key IS NOT NULL;

-- The claim's read: the open conversations of the agents a worker serves.
CREATE INDEX IF NOT EXISTS idx_conversations_open_agent
    ON conversations (agent, ready_at)
    WHERE status = 'open';

-- What a runner session holds on a live lease: the claim counts it against
-- the session's capacity on each pass (`held_activations`).
CREATE INDEX IF NOT EXISTS idx_conversations_claimed_by
    ON conversations (claimed_by, lease_expires_at)
    WHERE claimed_by IS NOT NULL;

-- The inbox. `seq` is given out with the conversation's `event_seq`, in the
-- same transaction.
CREATE TABLE IF NOT EXISTS conversation_events (
    conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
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

-- The step journal: a step's key is unique in its conversation, and the first
-- write of it wins.
CREATE TABLE IF NOT EXISTS conversation_journal (
    conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    seq             BIGINT NOT NULL,
    step_key        TEXT NOT NULL,
    turn            BIGINT NOT NULL,
    kind            TEXT NOT NULL,
    status          TEXT NOT NULL,
    input_hash      TEXT,
    output          TEXT,
    error           TEXT,
    fence           BIGINT NOT NULL,
    started_at      TEXT NOT NULL,
    ended_at        TEXT,
    PRIMARY KEY (conversation_id, seq),
    UNIQUE (conversation_id, step_key)
);

-- An activation reads the journal of the turns it is handed.
CREATE INDEX IF NOT EXISTS idx_conversation_journal_turn
    ON conversation_journal (conversation_id, turn);
