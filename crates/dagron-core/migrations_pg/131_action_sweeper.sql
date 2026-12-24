-- The action sweeper (docs/AGENT-ACTUATOR.md §8.4, A4.3a): what it needs
-- of the intents. The quarantine table and the recovery and rollback
-- columns are A4.3b's (132).

-- `plan_run_ended_seen_at`: the first time the sweeper saw the intent's
-- plan run ended with no `finished_at` it could read (RFC 3339, UTC, `Z`):
-- the read grace's anchor for such a run, written once and never moved, so
-- the grace ends whoever reads it and however often. `NULL` while it has
-- not been seen so, or where the run has its own end time.
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS plan_run_ended_seen_at TEXT;
-- `apply_run_ended_seen_at`: the same, for the apply run, whose record
-- (`record/action.json`) is waited for in the same grace.
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS apply_run_ended_seen_at TEXT;
-- `verdict`: JSON, what the apply run said of itself as the sweeper moved
-- the intent on it (`action_intent::ApplySettled`): its status, the
-- record's outcome and whether it asked for quarantine, and why the intent
-- moved where it did. Written with the move that ends the apply's part.
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS verdict TEXT;
-- `settle_tried_at` (migration 129) is no longer read or written: a read
-- settles nothing now. It stays until a later migration drops it.

-- `recovering`: an apply run that ended without saying what it did (cancelled,
-- past its deadline, its record missing or uncertain). The intent holds its
-- target until it is recovered (A4.3b) or a human ends it.
ALTER TABLE action_intents DROP CONSTRAINT IF EXISTS action_intents_state_known;
ALTER TABLE action_intents ADD CONSTRAINT action_intents_state_known CHECK (state IN ('proposed', 'planned', 'denied', 'awaiting_execute', 'awaiting_approval', 'rejected', 'approval_timeout', 'applying', 'verifying', 'recovering', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn'));

-- `swept_at`: when the sweeper last tried the intent and left it waiting,
-- or failed on it (RFC 3339, UTC, `Z`; at most once a minute): what it reads by, the least lately tried first
-- (never tried first of all), so a batch that keeps failing does not hold
-- a newer intent off. Written by the sweeper alone; never shown.
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS swept_at TEXT;

-- What the sweeper reads, by state, the least lately tried first.
CREATE INDEX IF NOT EXISTS idx_action_intents_state
    ON action_intents (state, swept_at NULLS FIRST, created_at);
-- The decisions whose plan's bytes are still kept: what the plan retention
-- (`DAGRON_ACTIONS_PLAN_RETENTION_DAYS`) reads, and no more once it has
-- dropped them.
CREATE INDEX IF NOT EXISTS idx_action_decisions_plan_kept
    ON action_decisions (intent_id) WHERE plan IS NOT NULL;
-- The final intents by when they became final (`updated_at`, in the one
-- form the intents write, which sorts as it reads): what the retention
-- reads, a range of them, without scanning every intent. Its states are
-- `db::final_states_sql`'s, in that order (a test holds them together).
CREATE INDEX IF NOT EXISTS idx_action_intents_final_updated
    ON action_intents (updated_at)
    WHERE state IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn');

-- One intent per caller's `Idempotency-Key`: a replay is read from the
-- intent, so it holds as long as the intent is kept, whatever the plan
-- run's retention does to `run_idempotency`. Before this, a key whose run
-- was purged could be used again for a second intent; of any such, the
-- newest keeps the key (it is the one its `run_idempotency` row names, so
-- the one a replay answered with), and the older ones' key is cleared:
-- each is still kept, and read by its id.
--
-- No index serves this one pass but the principal's
-- (`idx_action_intents_principal`): a scan of the intents with a key, once,
-- which is small at the volumes actions have. The intents cleared are named
-- in a NOTICE, which the migrator's log keeps.
DO $$
DECLARE
    cleared TEXT;
BEGIN
    WITH c AS (
        UPDATE action_intents i SET idempotency_key = NULL
         WHERE i.idempotency_key IS NOT NULL
           AND EXISTS (SELECT 1 FROM action_intents n
                        WHERE n.principal = i.principal
                          AND n.idempotency_key = i.idempotency_key
                          AND (n.created_at, n.id) > (i.created_at, i.id))
        RETURNING i.id
    )
    SELECT string_agg(id, ', ') INTO cleared FROM c;
    IF cleared IS NOT NULL THEN
        RAISE NOTICE 'action intents whose Idempotency-Key was cleared (an older intent under a key a newer one holds): %', cleared;
    END IF;
END
$$;
CREATE UNIQUE INDEX IF NOT EXISTS idx_action_intents_key
    ON action_intents (principal, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- A run an action intent not final yet still needs (its plan run, its apply
-- run) is never deleted, whoever asks: dagron's own deleters skip it
-- (`purge`), and this holds any other (an older dagron-api's archive, a hand
-- DELETE) to it, the delete failing with SQLSTATE DG001. Once the intent is
-- final the run goes as any. One lookup a column, each on its unique key
-- (`action_intents_plan_run`, `action_intents_apply_run`). The final states
-- are `db::final_states_sql`'s (a test holds the two together). A teardown
-- on purpose lets such deletes through in one transaction with
-- `SET LOCAL dagron.allow_open_intent_run_delete = 'on'`, which any role that
-- may delete runs can set: a guard against accidents, not against a role
-- that may delete runs. dagron itself never sets it.
CREATE OR REPLACE FUNCTION dagron_keep_runs_of_open_intents() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('dagron.allow_open_intent_run_delete', true) = 'on' THEN
        RETURN OLD;
    END IF;
    IF EXISTS (SELECT 1 FROM action_intents
                WHERE plan_run_id = OLD.id
                  AND state NOT IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn'))
       OR EXISTS (SELECT 1 FROM action_intents
                WHERE apply_run_id = OLD.id
                  AND state NOT IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn')) THEN
        RAISE EXCEPTION 'run % is the plan or apply run of an action intent not final yet: it is kept until the intent ends', OLD.id
            USING ERRCODE = 'DG001';
    END IF;
    RETURN OLD;
END
$$;
DROP TRIGGER IF EXISTS workflow_runs_keep_runs_of_open_intents ON workflow_runs;
CREATE TRIGGER workflow_runs_keep_runs_of_open_intents
    BEFORE DELETE ON workflow_runs
    FOR EACH ROW EXECUTE FUNCTION dagron_keep_runs_of_open_intents();
