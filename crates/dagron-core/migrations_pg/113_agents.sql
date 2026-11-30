-- The agents registry (dagron-core's `agent` module has the contract).
--
-- An agent is registered by an admin. Registration is the grant that lets
-- the agent's conversations start runs; a conversation of an agent that is
-- not registered keeps its inbox, its journal and its claim, and starts
-- none. `version` is 1 at registration and goes up by one on every change.
--
-- The name is a conversation's `agent` and the runner label
-- `agent-<name>`: `[a-z0-9_-]`, at most 58 bytes.
CREATE TABLE IF NOT EXISTS agents (
    name        TEXT PRIMARY KEY,
    description TEXT NOT NULL DEFAULT '',
    version     BIGINT NOT NULL DEFAULT 1,
    created_by  TEXT,
    created_at  TEXT NOT NULL,
    updated_by  TEXT,
    updated_at  TEXT NOT NULL
);
