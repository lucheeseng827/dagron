-- Executing an action intent (docs/AGENT-ACTUATOR.md §8.4, A4.2).
--
-- `workflow_runs.action_intent_id`: the provenance mark. The intent a
-- compiled action run belongs to, written only where the intent path makes
-- the run (`db::create_run_for_intent`, the plan run, and
-- `db::create_apply_run_for_intent`, the apply run), in the run's own
-- transaction; no other write of a run names it. The engine dispatches a
-- task that names an action class's ServiceAccount (`dagron-action-*`) only
-- for a run that carries it, and only where the intent it names has this
-- run as its plan or apply run (`db::action_run_intent`). NULL on every
-- other run.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS action_intent_id TEXT;

-- The plan runs A4.1 made before the mark was: each is its intent's
-- `plan_run_id`, so the mark is theirs, and they run on after the upgrade.
UPDATE workflow_runs r
   SET action_intent_id = i.id
  FROM action_intents i
 WHERE i.plan_run_id = r.id AND r.action_intent_id IS NULL;

-- Who executed the intent (a subject, and that caller's email where the
-- session had one) and when (RFC 3339, UTC, `Z`), as the apply run was
-- made: written with `apply_run_id`, never changed after. The email is what
-- keeps who executed an intent from answering its gate under another
-- subject (a token beside a session), as approvers are named by email.
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS executed_by TEXT;
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS executed_at TEXT;
ALTER TABLE action_intents ADD COLUMN IF NOT EXISTS executed_by_email TEXT;
