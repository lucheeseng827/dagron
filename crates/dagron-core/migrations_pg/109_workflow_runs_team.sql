-- The team a run is counted against for admission (SCALE_ROADMAP 1.5): the
-- workflow's `team:`, or 'default' where it names none, written as the run is
-- made. A constant default, so adding the column rewrites no row. No index:
-- a team's runs in flight are counted among the running runs, which 063 and
-- 048 already read by `status`.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS team TEXT NOT NULL DEFAULT 'default';
