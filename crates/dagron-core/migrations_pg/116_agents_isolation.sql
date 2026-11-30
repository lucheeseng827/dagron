-- An agent's isolation floor (dagron-core's `agent` module): every task of a
-- run its conversations start, and of the runs those start, is raised to it
-- at dispatch, after the operator's floors, by the same rule (the stronger of
-- each field). Stored in its canonical spelling, the floor's
-- (`DAGRON_TASK_ISOLATION_FLOOR`'s); NULL for none.
--
-- A nullable column with no default: adding it rewrites no row.
ALTER TABLE agents ADD COLUMN IF NOT EXISTS isolation TEXT;
