-- Mirrors migrations_pg/115_agent_messages.sql: a workflow's message to an
-- agent (`type: agent`), the task parked on its conversation, and the answer
-- written on the event.
ALTER TABLE task_runs ADD COLUMN agent_conversation TEXT;
ALTER TABLE conversation_events ADD COLUMN reply_to TEXT;
ALTER TABLE conversation_events ADD COLUMN answer TEXT;
ALTER TABLE conversation_events ADD COLUMN answer_error TEXT;
ALTER TABLE conversation_events ADD COLUMN answered_at TEXT;
