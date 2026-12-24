-- The runner classes a runner or an autoscaler asked GET /runner/v1/queue
-- about, and when it last did. A scale-from-zero pool (dagron-runner scale,
-- the enterprise VM pools) boots its runners with no session open, so while
-- it asks, its classes count as served for DAGRON_UNSERVED_SECS. One row a
-- class; the asks are limited to labels a runner is registered for, so the
-- table stays as small as the runners' labels. Written on the database's
-- clock, as engine_presence (126) and sweep_slots (106) are. No twin on
-- SQLite: SQLite has no runners.
CREATE TABLE IF NOT EXISTS runner_class_asks (
    runner_class TEXT PRIMARY KEY,
    asked_at     TEXT NOT NULL
);
