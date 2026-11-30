-- Whether a runner's failed task may be tried again (`Report::retryable`):
-- false where the runner could not see the task's process go, so that a
-- retry does not run beside it. A word kept before this column, or said by a
-- runner that does not say it, reads true: tried again as before. A constant
-- default, so adding the column rewrites no row.
ALTER TABLE runner_results ADD COLUMN IF NOT EXISTS retryable BOOLEAN NOT NULL DEFAULT TRUE;
