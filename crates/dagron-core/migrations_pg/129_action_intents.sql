-- Action intents (docs/AGENT-ACTUATOR.md §8.4, A4.1): one caller's request
-- to run an action workflow on one target, and the decision its plan was
-- given. Postgres only: only the Postgres build saves an action workflow
-- (its gate binds the plan, which a one-node SQLite install cannot check),
-- so a SQLite datastore has no intents and no mirror of this.
--
-- `action_intents`: written with the plan run it starts, in the run's own
-- transaction (`db::create_run_for_intent`), so an intent never names a run
-- that is not there and no plan run of an intent is made without it. Never
-- changed after but for `state` (forward only, `action_intent::IntentState`),
-- `refusal`, `plan_digest`, `apply_run_id`, `settle_tried_at` and `updated_at`.
--
-- - `workflow_id`: no foreign key. A deleted or renamed action workflow
--   keeps its intents' record; `workflow_name`, `workflow_version` and
--   `spec_sha256` say which definition the runs were compiled from.
-- - `inputs`: JSON, every input's value as its runs are given it.
-- - `approval`: JSON, the action's `approval:` (approvers, timeout) as the
--   runs were compiled with it: what a decision that asks a human gives the
--   gate, whatever the workflow says by the time the plan is decided.
-- - `principal`, `idempotency_key`: the caller's subject and key, as
--   `run_idempotency` holds them; the key resolves to `plan_run_id` there.
-- - `refusal`: JSON `{code, message, detail?}`, where the intent was refused.
-- - `plan_expires_at`: until when the plan may be executed, counted from the
--   proposal (`DAGRON_ACTION_PLAN_TTL_SECS`).
-- - `input_types`: JSON, each input's declared type, by which a retry's
--   values are read to tell whether it asks for the same.
-- - `given_inputs`: JSON, the inputs the caller gave (as their text), with
--   no default filled in: what a retry under the same key must give again.
-- - `settle_tried_at`: when a read last tried to settle the intent from
--   what its ended plan run left; one sooner than a few seconds after is
--   answered without trying again.
-- - `plan_run_id`, `apply_run_id`: no foreign key either. A run's retention
--   may delete it; the intent is the record that it was.
CREATE TABLE IF NOT EXISTS action_intents (
    id               TEXT PRIMARY KEY NOT NULL,
    workflow_id      TEXT NOT NULL,
    workflow_name    TEXT NOT NULL,
    workflow_version BIGINT NOT NULL,
    spec_sha256      TEXT NOT NULL,
    class            TEXT NOT NULL,
    target           TEXT NOT NULL,
    inputs           TEXT NOT NULL,
    input_types      TEXT NOT NULL,
    given_inputs     TEXT NOT NULL,
    approval         TEXT NOT NULL,
    reason           TEXT NOT NULL,
    incident         TEXT,
    principal        TEXT NOT NULL,
    proposed_by      TEXT NOT NULL,
    idempotency_key  TEXT,
    state            TEXT NOT NULL,
    refusal          TEXT,
    plan_run_id      TEXT NOT NULL,
    plan_digest      TEXT,
    plan_expires_at  TEXT NOT NULL,
    apply_run_id     TEXT,
    settle_tried_at  TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    CONSTRAINT action_intents_state_known CHECK (state IN ('proposed', 'planned', 'denied', 'awaiting_execute', 'awaiting_approval', 'rejected', 'approval_timeout', 'applying', 'verifying', 'succeeded', 'rolled_back', 'rollback_failed', 'refused', 'withdrawn')),
    CONSTRAINT action_intents_plan_run UNIQUE (plan_run_id),
    CONSTRAINT action_intents_apply_run UNIQUE (apply_run_id)
);

-- The intents on one target, by state: what a lock or a quarantine asks.
CREATE INDEX IF NOT EXISTS idx_action_intents_target ON action_intents (target, state);
-- The intents of one proposer, by state: what the cap on its open intents
-- counts.
CREATE INDEX IF NOT EXISTS idx_action_intents_principal ON action_intents (principal, state);
-- By when each was made, for a list in either order.
CREATE INDEX IF NOT EXISTS idx_action_intents_created ON action_intents (created_at);

-- `action_decisions`: the policy's answer for one plan of an intent, with
-- every reason and the digest of the policy that gave it. One per plan.
CREATE TABLE IF NOT EXISTS action_decisions (
    id                    TEXT PRIMARY KEY NOT NULL,
    intent_id             TEXT NOT NULL REFERENCES action_intents (id) ON DELETE CASCADE,
    plan_digest           TEXT NOT NULL,
    decision              TEXT NOT NULL,
    reasons               TEXT NOT NULL,
    approvers             TEXT NOT NULL,
    approval_timeout_secs BIGINT,
    policy                TEXT NOT NULL,
    policy_digest         TEXT NOT NULL,
    decided_at            TEXT NOT NULL,
    -- The plan's bytes (JSON text) as they were decided on: what an apply
    -- is bound to and what was shown, kept whatever becomes of the
    -- artifact (an overwrite, a delete, its retention). At most 1 MiB
    -- (`DECISION_PLAN_MAX_BYTES`): a plan past it is refused, not decided.
    -- Written with every decision. Nullable for future work: A4.3's
    -- retention sweep (`DAGRON_ACTIONS_PLAN_RETENTION_DAYS`, not built yet)
    -- is to set it NULL for intents final for longer than that, keeping
    -- `plan_digest` to say what the bytes were.
    plan                  TEXT,
    CONSTRAINT action_decisions_decision_known CHECK (decision IN ('allow', 'approve', 'deny')),
    CONSTRAINT action_decisions_one_per_plan UNIQUE (intent_id, plan_digest)
);

-- `dagron_try_timestamptz`: a TEXT time cast to timestamptz, or NULL where it
-- does not read (`not a time`, or a calendar date that is none, as
-- `2026-02-30T00:00:00Z`), never an error. The intents' time columns are
-- TEXT, and one row's time that does not read must not fail every
-- statement that compares them (the open-intent caps, the settle turn):
-- each caller says what NULL means there. STABLE, not IMMUTABLE: a time
-- with no offset is read in the session's TimeZone.
--
-- No exception block (each would open a subtransaction, per row, inside the
-- caps' locked transaction): the text is checked before it is cast, so the
-- cast cannot fail. Its shape, every field in range (the year from 1000,
-- the month 01 to 12, the hour 00 to 23, the minute and second 00 to 59, an
-- offset optional, its hours 00 to 15 as Postgres takes them), then its day
-- within its month (`make_date` of a month
-- the shape holds to 01..12 cannot fail either).
CREATE OR REPLACE FUNCTION dagron_try_timestamptz(t TEXT) RETURNS timestamptz
LANGUAGE plpgsql STABLE AS $$
BEGIN
    IF t IS NULL OR t !~ ('^[1-9][0-9]{3}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])[Tt ]'
                          '([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]+)?'
                          '([Zz]|[+-](0[0-9]|1[0-5]):[0-5][0-9])?$') THEN
        RETURN NULL;
    END IF;
    IF substr(t, 9, 2)::int > extract(day FROM make_date(substr(t, 1, 4)::int,
                                                         substr(t, 6, 2)::int, 1)
                                                + interval '1 month' - interval '1 day') THEN
        RETURN NULL;
    END IF;
    RETURN t::timestamptz;
END
$$;
