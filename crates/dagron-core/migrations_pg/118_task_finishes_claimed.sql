-- A queued end (117_task_finishes.sql) is claimed by the engine that counts
-- it, and dropped once counted (dagron-core's `db::claim_finishes`,
-- `db::drop_finishes`). A claim whose engine died is claimed again after a
-- lease, and the end told again with the same key (`finish:<id>`), which a
-- meter keeping a ledger keeps once. Before, a take deleted the end before it
-- was counted, so an engine killed between the two lost it.
--
-- Nullable columns with no default: adding them rewrites no row.
ALTER TABLE task_finishes ADD COLUMN IF NOT EXISTS taken_by TEXT;
ALTER TABLE task_finishes ADD COLUMN IF NOT EXISTS taken_at TEXT;
