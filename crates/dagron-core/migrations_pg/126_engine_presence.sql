-- The engines that are up, each as it says it is: what dagron-api reads to
-- refuse, at submit, a run that is not trusted where engines are up and none
-- of them runs such work (DAGRON_UNTRUSTED_ISOLATION_FLOOR unset on each).
--
-- An engine writes its row on its reconcile tick, every 15 s, live until
-- `expires_at` (60 s, longer where its POLL_INTERVAL_MS is long), and
-- lapses it as it stops. A row past `expires_at` is an engine that is gone;
-- each heartbeat deletes those gone for more than an hour. Until then a
-- lapsed row with `confines` keeps such runs taken: the engine with the
-- floor may be restarting. Both times are
-- the database's clock, written as sweep_slots writes them (106), so no
-- host's clock decides. An engine from before this writes none: with no row
-- live, dagron-api takes the run as it always did.
--
-- `runner_classes` is the engine's RUNNER_CLASSES, empty for every class,
-- so that what serves a ready task can be read here too. `executor` is
-- EXECUTOR as the engine took it.
--
-- No twin on SQLite: SQLite is one engine, and has no runners.
CREATE TABLE IF NOT EXISTS engine_presence (
    holder          TEXT PRIMARY KEY,
    executor        TEXT NOT NULL,
    confines        BOOLEAN NOT NULL,
    runner_classes  TEXT[] NOT NULL,
    version         TEXT NOT NULL,
    started_at      TEXT NOT NULL,
    seen_at         TEXT NOT NULL,
    expires_at      TEXT NOT NULL
);
