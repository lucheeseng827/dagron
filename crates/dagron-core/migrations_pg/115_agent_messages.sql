-- A workflow's message to an agent (`type: agent`; dagron-core's `agent`
-- module has the contract).
--
-- The engine appends the message to the agent's conversation with
-- `reply_to` naming the task, and parks the task on the conversation
-- (`agent_conversation`, as `sub_run_id` parks a sub-workflow trigger), in
-- one transaction. The handler's turn for that message answers it: the
-- completion that finishes the turn writes `answer` (or `answer_error`) and
-- `answered_at` on the event, and resolves the task waiting, in its own one.
--
-- Nullable columns with no default: adding them rewrites no row.
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS agent_conversation TEXT;
ALTER TABLE conversation_events ADD COLUMN IF NOT EXISTS reply_to TEXT;
ALTER TABLE conversation_events ADD COLUMN IF NOT EXISTS answer TEXT;
ALTER TABLE conversation_events ADD COLUMN IF NOT EXISTS answer_error TEXT;
ALTER TABLE conversation_events ADD COLUMN IF NOT EXISTS answered_at TEXT;
