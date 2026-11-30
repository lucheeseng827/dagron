-- The team a run is counted against for admission (SCALE_ROADMAP 1.5): the
-- workflow's `team:`, or 'default' where it names none, written as the run is
-- made. No index: a team's runs in flight are counted among the running runs,
-- which 080's idx_workflow_runs_in_flight reads by `status`, and a new index
-- of workflow_runs moves the plans 078 and 080 hold.
ALTER TABLE workflow_runs ADD COLUMN team TEXT NOT NULL DEFAULT 'default';
