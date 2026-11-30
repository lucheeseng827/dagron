-- Mirrors migrations_pg/120_run_attestations.sql: signed records of what each
-- run executed, chained per key.
CREATE TABLE IF NOT EXISTS run_attestations (
    key_id     TEXT    NOT NULL,
    seq        INTEGER NOT NULL,
    run_id     TEXT    NOT NULL,
    end_id     TEXT    NOT NULL UNIQUE,
    digest     TEXT    NOT NULL,
    prev       TEXT,
    bytes      TEXT    NOT NULL,
    signature  TEXT    NOT NULL,
    created_at TEXT    NOT NULL,
    PRIMARY KEY (key_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_run_attestations_run ON run_attestations (run_id);

CREATE TABLE IF NOT EXISTS attestation_heads (
    key_id TEXT    PRIMARY KEY NOT NULL,
    seq    INTEGER NOT NULL,
    digest TEXT
);
