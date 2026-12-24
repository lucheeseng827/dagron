-- Recovery, quarantine and rollback intents (docs/AGENT-ACTUATOR.md §8.4,
-- A4.3b).

-- `action_quarantine`: a target a human must look at before any action
-- touches it again. One row a target: written when an intent ends
-- `rollback_failed` (an apply run's undo, or a recovery, that could not
-- leave the target known), or rolled back with what its run cannot vouch
-- for (a drain's evictions not known); a row with no `cleared_at` holds the
-- target, and a proposal or an execute on it is refused
-- `target_quarantined`. Cleared by an admin alone (`cleared_by`, `cleared_at`,
-- `clear_reason`): a cleared row is kept as the record, and is replaced by
-- the next quarantine of that target.
--
-- - `reason`: JSON, what quarantined it (`{code, message, detail?}`).
-- - `quarantined_at`, `cleared_at`: RFC 3339, UTC, `Z`.
-- - `revision`: 1 when written, and one more each time another intent says
--   the target it holds is not known (the row kept, the first intent's), or
--   it is written again after a clear. A clear names the revision it
--   reviewed, and is refused on another.
CREATE TABLE IF NOT EXISTS action_quarantine (
    target         TEXT PRIMARY KEY NOT NULL,
    intent_id      TEXT NOT NULL,
    reason         TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    cleared_by     TEXT,
    cleared_at     TEXT,
    clear_reason   TEXT,
    revision       BIGINT NOT NULL DEFAULT 1
);

-- The rollback columns, and the recovery run:
--
-- - `kind`: `change`, an intent of its inputs' change, or `rollback`, one
--   that plans its target back to the before of the intent it rolls back
--   (`rolls_back`, that intent's id).
-- - `recover_run_id`: the recovery run (`action-recover`) the sweeper made
--   for an intent `recovering`; like the plan and apply runs, no foreign
--   key (a run's retention may delete it), and marked as the intent's
--   (`workflow_runs.action_intent_id`).
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'change';
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS rolls_back TEXT;
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS recover_run_id TEXT;
ALTER TABLE action_intents DROP CONSTRAINT IF EXISTS action_intents_kind_known;
ALTER TABLE action_intents ADD CONSTRAINT action_intents_kind_known CHECK (kind IN ('change', 'rollback'));
CREATE UNIQUE INDEX IF NOT EXISTS idx_action_intents_recover_run
    ON action_intents (recover_run_id) WHERE recover_run_id IS NOT NULL;
-- The rollback intents of one intent: what a second rollback asks (one
-- open at a time, `rollback_open`; the proposal's check, under the target's
-- lock).
CREATE INDEX IF NOT EXISTS idx_action_intents_rolls_back
    ON action_intents (rolls_back) WHERE rolls_back IS NOT NULL;

-- The database keeps a recovery run too (migration 131's trigger, its
-- function now with the third column): a run an intent not final yet needs
-- as its plan, apply or recovery run is never deleted, SQLSTATE DG001. The
-- recovery run's lookup is on `idx_action_intents_recover_run`.
CREATE OR REPLACE FUNCTION dagron_keep_runs_of_open_intents() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- The override of migration 131, kept: a guard against accidents, not
    -- against a role that may delete runs.
    IF current_setting('dagron.allow_open_intent_run_delete', true) = 'on' THEN
        RETURN OLD;
    END IF;
    IF EXISTS (SELECT 1 FROM action_intents
                WHERE plan_run_id = OLD.id
                  AND state NOT IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn'))
       OR EXISTS (SELECT 1 FROM action_intents
                WHERE apply_run_id = OLD.id
                  AND state NOT IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn'))
       OR EXISTS (SELECT 1 FROM action_intents
                WHERE recover_run_id = OLD.id
                  AND state NOT IN ('denied', 'rejected', 'approval_timeout', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn')) THEN
        RAISE EXCEPTION 'run % is the plan, apply or recovery run of an action intent not final yet: it is kept until the intent ends', OLD.id
            USING ERRCODE = 'DG001';
    END IF;
    RETURN OLD;
END
$$;

-- A runner's word that it could not see a task's process go
-- (`Report::end_unconfirmed`), apart from `retryable`: the engine marks
-- such a failure's output so (a recovery waits on it). A word kept before
-- this column, or said by a runner that does not say it, reads false. A
-- constant default, so adding the column rewrites no row.
ALTER TABLE runner_results ADD COLUMN IF NOT EXISTS end_unconfirmed BOOLEAN NOT NULL DEFAULT FALSE;
