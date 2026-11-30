-- no-transaction
-- One run per conversation step.
--
-- A conversation's handler starts a run under its step's key; the run's
-- trigger record is `kind = 'conversation'` with
-- `source = 'conversation:<id>/<step key>'`. A second submit of one step (a
-- worker killed between the submit and its journal write, and replayed)
-- fails here, in the transaction that would have made the run, and is
-- answered with the first run. Partial: no other kind's source is unique.
--
-- CONCURRENTLY in its own single-statement migration, like 081, so building
-- it never blocks a run's creation. An interrupted build can leave an INVALID
-- index that IF NOT EXISTS skips; drop it and re-run migrations to rebuild.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_run_triggers_conversation_step
    ON run_triggers (source) WHERE kind = 'conversation';
