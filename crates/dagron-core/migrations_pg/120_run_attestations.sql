-- Signed records of what each run executed (`dagron_crypto::attest`,
-- `dagron.attestation.v1`), one per run end, written by an engine's
-- `engine.attest` end-of-run part where it is given a signing key
-- (`DAGRON_ATTEST_SIGNING_KEY`).
--
-- run_attestations: each record, the exact bytes that were signed (compact
-- JSON and a newline) and its signature (base64), numbered within its key's
-- chain. `prev` is the digest of the record before it in that chain, so a
-- record deleted from the middle breaks every link after it. `end_id` is the
-- run end it attests (the outbox event), so an end is attested once whoever
-- attests it.
--
-- attestation_heads: each key's last record, locked by every append, so two
-- engines attesting at once append in turn and never fork a chain.
CREATE TABLE IF NOT EXISTS run_attestations (
    key_id     TEXT   NOT NULL,
    seq        BIGINT NOT NULL,
    run_id     TEXT   NOT NULL,
    end_id     TEXT   NOT NULL UNIQUE,
    digest     TEXT   NOT NULL,
    prev       TEXT,
    bytes      TEXT   NOT NULL,
    signature  TEXT   NOT NULL,
    created_at TEXT   NOT NULL,
    PRIMARY KEY (key_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_run_attestations_run ON run_attestations (run_id);

CREATE TABLE IF NOT EXISTS attestation_heads (
    key_id TEXT   PRIMARY KEY NOT NULL,
    seq    BIGINT NOT NULL,
    digest TEXT
);
