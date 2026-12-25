//! Automatic backfill & self-healing reconciler (QW3 auto-catchup).
//!
//! The QW3 backfill is *operator-driven*: a human calls
//! `POST /api/schedules/:id/backfill` with an explicit window. This loop makes
//! backfill **autonomous** — the engine detects and heals the gaps a long-running
//! scheduler accumulates, and republishes that state as metrics so an alerting
//! rule can *trigger* downstream eventing. Three cases, escalating in blast radius
//! and so in caution:
//!
//! 1. **Missed schedule fires → catch-up.** For each `catchup`-opted schedule the
//!    loop enumerates the cron fire-times between its lower bound — the later of
//!    `last_fired_at` and `now - window`, so a long gap never replays unbounded
//!    history — and `now`, materializing each through the `schedule_backfills`
//!    dedup ledger so a re-sweep (or the manual endpoint) never double-runs a slot.
//!    This heals the gap since the last recorded fire: an **outage**, a schedule
//!    **paused then re-enabled** (its `last_fired_at` is frozen at the pause, a
//!    classic catch-up foot-gun), and a **catchup-only** deployment
//!    (`DB_SCHEDULES` off) where this loop is the sole firing path. The schedule
//!    loop resumes from the present and leaves `last_fired_at` alone while there
//!    is a gap (`schedule.rs`); this one moves it once every missed slot is run,
//!    so that an engine stopped half way goes on where it was. A slot the
//!    schedule's `when:` gate skips is passed over here as well. While the
//!    admission gate is closed nothing is caught up, and a slot the schedule
//!    loop refuses then is skipped for good, as it is without this one. Those
//!    that were missed wait until the gate is open.
//! 2. **Failed runs → auto-rerun.** A terminally-`failed` run is re-armed from its
//!    failure frontier (the existing [`db::rerun_from_failed`]), bounded by a
//!    per-run attempt cap + cooldown (the `run_reruns` ledger) so a
//!    deterministically-failing DAG is not re-armed forever.
//! 3. **Stalled runs → surface.** A run still `running` past the stall SLA is
//!    *counted* into the `scheduler_incomplete_runs` gauge — a signal, not an
//!    auto-action: force-restarting a maybe-still-progressing run is unsafe, so
//!    QW3-catchup leaves the decision to an alert/operator.
//!
//! **Singleton-gated.** Like [cron](crate::cron) / [GC](crate::gc) /
//! [schedule](crate::schedule), only the [leadership](crate::leadership) holder
//! sweeps — the dedup ledger + attempt cap make a double-sweep *safe*, but gating
//! keeps the work on one node. Every action lands a row in the transactional
//! `event_outbox`, so catch-up and auto-rerun are observable by the same drain
//! worker that ships `run.completed`.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use cron::Schedule;
use serde_json::json;
use tracing::{debug, info, warn};

use crate::dag::DagGraph;
use crate::db;
use crate::metrics::Metrics;
use crate::pressure::AdmissionGate;
use crate::schedule_time::{gate_context, parse_tz_or_utc, passes_when, window_start};

/// Absolute ceiling on runs one catch-up sweep materializes for a single
/// schedule, regardless of the per-schedule or env cap — the backstop that stops
/// a months-wide gap (or a misconfigured 1-second cron) from stampeding the
/// cluster in one tick. Mirrors the API backfill's `BACKFILL_HARD_CAP`.
const CATCHUP_HARD_CAP: usize = 1000;

/// Cap on failed runs re-armed per sweep, so a flood of failures is healed over
/// several ticks rather than all at once (each rerun re-enqueues a whole DAG).
const RERUN_BATCH: i64 = 100;

/// How old a slot is before the sweep takes it as missed: one that is just due
/// is the schedule loop's, which wakes every second.
const JUST_DUE: TimeDelta = TimeDelta::seconds(5);

/// How long a slot taken for a run that is not there yet holds the schedule
/// where it is: the submission may fail, and leave the slot to the sweep. One
/// that is older was left by a process that stopped at it. Whether its run was
/// made is not known, so it is not run again.
const SUBMITTING: TimeDelta = TimeDelta::minutes(10);

/// Tunables for the auto-backfill loop, read from the environment once at start.
/// Returns `None` (loop disabled) unless `AUTO_BACKFILL` is truthy.
#[derive(Debug, Clone)]
pub struct Config {
    /// How often the loop sweeps.
    pub interval: Duration,
    /// Default catch-up look-back when a schedule sets no `catchup_window_secs`.
    pub default_window_secs: i64,
    /// Default per-sweep run cap when a schedule sets no `catchup_max_runs`.
    pub default_max_runs: i64,
    /// Whether to auto-rerun terminally-failed runs (case 2).
    pub rerun_failed: bool,
    /// Per-run cap on automatic reruns before a run is left for an operator.
    pub rerun_max_attempts: i64,
    /// Minimum gap between automatic reruns of the same run.
    pub rerun_cooldown_secs: i64,
    /// Age past `created_at` after which a still-`running` run counts as stalled.
    pub stall_secs: i64,
}

impl Config {
    /// Build from env, or `None` when `AUTO_BACKFILL` is unset/false. Numeric
    /// knobs fall back to safe defaults; non-positive values are floored so a
    /// fat-fingered `0` cannot wedge the loop or disable a bound.
    pub fn from_env() -> Option<Self> {
        let on = std::env::var("AUTO_BACKFILL")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        if !on {
            return None;
        }
        let env_i64 = |k: &str, default: i64| -> i64 {
            std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
        };
        Some(Self {
            interval: Duration::from_secs(env_i64("AUTO_BACKFILL_INTERVAL_SECS", 60).max(1) as u64),
            default_window_secs: env_i64("CATCHUP_DEFAULT_WINDOW_SECS", 86_400).max(0),
            default_max_runs: env_i64("CATCHUP_DEFAULT_MAX_RUNS", 50).clamp(1, CATCHUP_HARD_CAP as i64),
            rerun_failed: std::env::var("AUTO_RERUN_FAILED")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            rerun_max_attempts: env_i64("AUTO_RERUN_MAX_ATTEMPTS", 3).max(1),
            rerun_cooldown_secs: env_i64("AUTO_RERUN_COOLDOWN_SECS", 300).max(1),
            stall_secs: env_i64("RUN_STALL_SECS", 3600).max(1),
        })
    }
}

/// Drive the auto-backfill loop until the process exits. Sweeps only while
/// `is_leader` is set; a follower idles (the dedup ledger makes a stray double
/// sweep safe, but gating keeps the work on one node).
pub async fn run(
    pool: db::Pool,
    cfg: Config,
    is_leader: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
    admission: AdmissionGate,
) {
    info!(
        interval_secs = cfg.interval.as_secs(),
        catchup_window_secs = cfg.default_window_secs,
        rerun_failed = cfg.rerun_failed,
        "auto-backfill loop running"
    );
    loop {
        tokio::time::sleep(cfg.interval).await;
        if !is_leader.load(Ordering::SeqCst) {
            continue;
        }
        let now = Utc::now();

        // Case 1: catch up missed schedule fires; the sweep also yields the
        // current overdue-count + max-lag for the state gauges.
        let (overdue, max_lag) = match sweep_catchup(&pool, &cfg, now, &metrics, &admission).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "catch-up sweep failed");
                (0, 0)
            }
        };

        // Case 2: auto-rerun terminally-failed runs (opt-in).
        if cfg.rerun_failed {
            if let Err(e) = sweep_reruns(&pool, &cfg, now, &metrics).await {
                warn!(error = %e, "auto-rerun sweep failed");
            }
        }

        // Case 3: surface stalled (still-running past SLA) runs as a gauge.
        let stall_cutoff = (now - TimeDelta::seconds(cfg.stall_secs)).to_rfc3339();
        let incomplete = match db::count_incomplete_runs(&pool, &stall_cutoff).await {
            Ok(n) => n,
            Err(e) => {
                warn!(error = %e, "stall count failed");
                0
            }
        };
        if incomplete > 0 {
            warn!(
                incomplete,
                stall_secs = cfg.stall_secs,
                "runs running past stall SLA — see scheduler_incomplete_runs gauge"
            );
        }

        // Republish the state gauges (single writer → cheap scrapes downstream).
        metrics.set_backfill_state(
            overdue as u64,
            max_lag.max(0) as u64,
            incomplete.max(0) as u64,
        );
    }
}

/// Catch up every catch-up schedule's missed fires. Returns
/// `(overdue_schedules, max_lag_secs)` for the state gauges: a schedule is
/// *overdue* when at least one fire-time fell between its lower bound and `now`,
/// and the lag is `now - oldest_missed_fire`.
async fn sweep_catchup(
    pool: &db::Pool,
    cfg: &Config,
    now: DateTime<Utc>,
    metrics: &Metrics,
    admission: &AdmissionGate,
) -> anyhow::Result<(i64, i64)> {
    let schedules = db::list_catchup_schedules(pool).await?;
    let now_s = now.to_rfc3339();
    let mut overdue = 0i64;
    let mut max_lag = 0i64;

    for s in schedules {
        let cap = s
            .catchup_max_runs
            .unwrap_or(cfg.default_max_runs)
            .clamp(1, CATCHUP_HARD_CAP as i64) as usize;

        // Lower bound: the later of `last_fired_at` and `now - window`, so a long
        // outage is still clamped to the window (no unbounded historical replay)
        // and a schedule that fired recently only fills the true gap.
        let window_start = window_start(now, s.catchup_window_secs.unwrap_or(cfg.default_window_secs));
        // A window of a few seconds is not all taken up by what is just due.
        let until = now - JUST_DUE.min((now - window_start) / 2);
        let lower = s
            .last_fired_at
            .as_deref()
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.with_timezone(&Utc))
            .filter(|t| *t > window_start)
            .unwrap_or(window_start);

        let sched = match Schedule::from_str(&s.cron_expr) {
            Ok(sch) => sch,
            Err(e) => {
                warn!(schedule = %s.id, cron = %s.cron_expr, error = %e, "catch-up: cron no longer parses");
                continue;
            }
        };
        // Enumerate in the schedule's timezone (default UTC) so a missed fire
        // lands on the correct wall-clock instant across DST. The row was
        // tz-validated at write time; a bad value degrades to UTC.
        let tz = parse_tz_or_utc(&s.timezone);

        // Enumerate the fire-times in (lower, now]. CATCHUP_HARD_CAP bounds the
        // iterator so a wildly-misconfigured schedule cannot iterate millions of
        // past fires in one tick. The per-sweep cap is applied AFTER the dedup
        // check so successive sweeps advance past already-claimed slots instead of
        // repeatedly selecting the same capped page and stalling.
        let all_fires: Vec<DateTime<Utc>> = sched
            .after(&lower.with_timezone(&tz))
            .map(|d| d.with_timezone(&Utc))
            .take_while(|d| *d <= now)
            .take(CATCHUP_HARD_CAP)
            .collect();
        if all_fires.is_empty() {
            continue;
        }
        let lag = (now - all_fires[0]).num_seconds();
        if all_fires[0] <= until {
            overdue += 1;
            max_lag = max_lag.max(lag);
        }
        debug!(schedule = %s.id, candidates = all_fires.len(), lag_secs = lag, "catch-up: sweeping missed fires");

        let mut claimed_this_sweep = 0usize;
        let mut all_run = true;
        // How many of them are past, once all are run.
        let mut passed = all_fires.len();
        for (n, fire) in all_fires.iter().enumerate() {
            if claimed_this_sweep >= cap {
                all_run = false;
                break;
            }
            // The schedule's own gate, as its loop reads it: one that cannot be
            // evaluated lets the slot run.
            if let Some(when) = &s.when_expr {
                if !passes_when(when, &gate_context(*fire, tz)).unwrap_or(true) {
                    continue;
                }
            }
            let logical = fire.to_rfc3339();
            // Dedup gate: already-claimed slots are skipped without counting
            // against the sweep cap so the next sweep can keep marching forward.
            if let Some((run_id, taken_at)) = db::backfill_slot(pool, &s.id, &logical).await? {
                let recent = DateTime::parse_from_rfc3339(&taken_at).is_ok_and(|t| now - t.with_timezone(&Utc) < SUBMITTING);
                if run_id.is_none() && recent {
                    all_run = false;
                }
                continue;
            }
            // Just due, and the schedule loop's to run. One it has run beside
            // missed slots is in the ledger, and passed above: left out, it
            // would be a gap to the loop's next fire, and so on for ever.
            if *fire > until {
                passed = n;
                break;
            }
            if admission.is_closed() {
                all_run = false;
                break;
            }
            claimed_this_sweep += 1;
            // Re-validate the spec per fire (a bad edit since load must not panic
            // the loop), then create the run on its own transaction. The missed
            // fire's logical date is injected as `{{ scheduled_time }}` so a
            // backfilled run processes *its* interval, not "now".
            let mut params = std::collections::BTreeMap::new();
            crate::schedule_time::insert_logical_date(&mut params, &logical);
            let parsed = match crate::environments::template_params(pool, &s.spec).await {
                Ok(extra) => {
                    params.extend(extra);
                    DagGraph::from_yaml_with_params(&s.spec, &params)
                }
                Err(e) => Err(e),
            };
            let dag = match parsed {
                Ok(d) => d,
                Err(e) => {
                    warn!(schedule = %s.id, error = %e, "catch-up: spec no longer parses");
                    all_run = false;
                    break;
                }
            };
            // A fire the schedule missed, caught up: the schedule, and the
            // date it was due.
            let trigger = crate::models::RunTrigger::engine(
                crate::models::trigger_kind::BACKFILL,
                format!("schedule:{}", s.id),
            )
            .of_event(logical.clone());
            let slot = db::MissedSlot {
                id: &s.id,
                logical_date: &logical,
                last_fired_at: s.last_fired_at.as_deref(),
                now: &now_s,
            };
            match db::create_missed_run(pool, &dag, &s.spec, &trigger, &slot).await {
                // Taken since, or the schedule has fired: the next sweep's.
                Ok(None) => all_run = false,
                Ok(Some(run_id)) => {
                    metrics.inc_runs_created();
                    metrics.inc_catchup_runs();
                    let payload = json!({
                        "run_id": run_id,
                        "schedule_id": s.id,
                        "logical_date": logical,
                        "reason": "catchup",
                    })
                    .to_string();
                    // Best-effort: a missing event must not fail the heal.
                    if let Err(e) = db::enqueue_outbox_event(pool, &run_id, "backfill.catchup", &payload).await {
                        warn!(%run_id, error = %e, "catch-up: outbox enqueue failed");
                    }
                    info!(schedule = %s.id, %run_id, logical_date = %logical, "catch-up: backfilled missed run");
                }
                Err(e) => {
                    // The slot was not taken either, and is the next sweep's.
                    // The later ones are left to it too: what refused this run
                    // (the workflow's `max_active_runs`) refuses theirs. Not so
                    // where the runs have a key, which may be another for each.
                    warn!(schedule = %s.id, logical_date = %logical, error = %e, "catch-up: create_run failed; left to the next sweep");
                    all_run = false;
                    if dag.spec.concurrency_key.is_some() && e.is::<dagron_core::models::MaxActiveRunsReached>() {
                        continue;
                    }
                    break;
                }
            }
        }
        if let Some(last) = all_fires[..passed].last().filter(|_| all_run) {
            db::schedule_caught_up(pool, &s.id, s.last_fired_at.as_deref(), &last.to_rfc3339()).await?;
        }
    }

    Ok((overdue, max_lag))
}

/// Auto-rerun terminally-failed runs from their failure frontier, bounded by the
/// per-run attempt cap + cooldown (the `run_reruns` ledger).
async fn sweep_reruns(
    pool: &db::Pool,
    cfg: &Config,
    now: DateTime<Utc>,
    metrics: &Metrics,
) -> anyhow::Result<()> {
    let cooldown_cutoff = (now - TimeDelta::seconds(cfg.rerun_cooldown_secs)).to_rfc3339();
    let now_s = now.to_rfc3339();
    let candidates =
        db::list_failed_runs_for_rerun(pool, cfg.rerun_max_attempts, &cooldown_cutoff, RERUN_BATCH)
            .await?;

    for run_id in candidates {
        // The rerun writes its `run.auto_rerun` event in its own transaction
        // (`RunAgain::AutoRerun`), so the event exists iff the run was re-armed.
        // A lost race (another node re-armed it) yields `None` and we skip.
        let rerun = db::rerun_from_failed_as(pool, &run_id, dagron_core::models::RunAgain::AutoRerun).await;
        match rerun {
            Ok(Some(reset)) => {
                db::bump_rerun_attempt(pool, &run_id, &now_s).await?;
                metrics.inc_auto_reruns();
                info!(%run_id, reset_tasks = reset, "auto-rerun: re-armed failed run from frontier");
            }
            Ok(None) => debug!(%run_id, "auto-rerun: run no longer rerunnable (race or already re-armed)"),
            // Its concurrency key is full: a rerun waits for it as a new run
            // would, and this sweep comes round again. No attempt is spent.
            Err(e) if e.downcast_ref::<dagron_core::models::MaxActiveRunsReached>().is_some() => {
                debug!(%run_id, "auto-rerun: the run's concurrency key is full; left for a later sweep")
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::schedule_time::next_fire_after;

    const YAML: &str = "name: hourly\ntasks:\n  - name: t\n    command: [\"true\"]\n";

    fn cfg() -> Config {
        Config {
            interval: Duration::from_secs(60),
            default_window_secs: 86_400,
            default_max_runs: 50,
            rerun_failed: false,
            rerun_max_attempts: 1,
            rerun_cooldown_secs: 1,
            stall_secs: 3600,
        }
    }

    async fn pool() -> db::Pool {
        let path = std::env::temp_dir().join(format!("dagron-catchup-{}.db", uuid::Uuid::new_v4()));
        db::init_pool(path.to_str().unwrap()).await.unwrap()
    }

    /// An hourly schedule with catch-up on, whose engine stopped after the slot
    /// `hours` before the newest one. Returns the newest slot.
    async fn stopped_for(pool: &db::Pool, hours: i64, when: Option<&str>) -> DateTime<Utc> {
        let now = Utc::now();
        let newest = next_fire_after("0 0 * * * *", "UTC", now - TimeDelta::hours(1)).unwrap().unwrap();
        let last = newest - TimeDelta::hours(hours);
        sqlx::query(
            "INSERT INTO workflows (id, name, spec, version, created_at, updated_at) VALUES ('w', 'hourly', ?, 1, ?, ?)",
        )
        .bind(YAML)
        .bind(now.to_rfc3339())
        .bind(now.to_rfc3339())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO schedules (id, workflow_id, cron_expr, enabled, catchup, when_expr, next_fire_at,
                                    last_fired_at, created_at, updated_at)
             VALUES ('s', 'w', '0 0 * * * *', 1, 1, ?, ?, ?, ?, ?)",
        )
        .bind(when)
        .bind((last + TimeDelta::hours(1)).to_rfc3339())
        .bind((last + TimeDelta::milliseconds(400)).to_rfc3339())
        .bind(last.to_rfc3339())
        .bind(last.to_rfc3339())
        .execute(pool)
        .await
        .unwrap();
        newest
    }

    /// The schedule loop, for as long as it takes to fire what is due.
    async fn loop_wakes(pool: &db::Pool, catch_up: Option<i64>) {
        loop_wakes_at(pool, catch_up, AdmissionGate::default(), 1700).await;
    }

    async fn loop_wakes_at(pool: &db::Pool, catch_up: Option<i64>, gate: AdmissionGate, ms: u64) {
        let run = crate::schedule::run(
            pool.clone(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(Metrics::default()),
            gate,
            catch_up,
        );
        let _ = tokio::time::timeout(Duration::from_millis(ms), run).await;
    }

    /// The slots that have run, in order, one line for each run.
    async fn slots(pool: &db::Pool) -> Vec<String> {
        sqlx::query_scalar("SELECT event_id FROM run_triggers ORDER BY event_id")
            .fetch_all(pool)
            .await
            .unwrap()
    }

    fn hours_to(newest: DateTime<Utc>, hours: i64) -> Vec<String> {
        (0..hours).rev().map(|h| (newest - TimeDelta::hours(h)).to_rfc3339()).collect()
    }

    /// The loop fires the slot that was due when the engine stopped; the ones
    /// after it are run too, each once, whichever of the two comes first.
    #[tokio::test]
    async fn an_outage_is_caught_up_each_slot_once() {
        for sweep_first in [false, true] {
            let pool = pool().await;
            let newest = stopped_for(&pool, 3, None).await;
            let metrics = Metrics::default();
            let now = newest + TimeDelta::minutes(1);
            if sweep_first {
                sweep_catchup(&pool, &cfg(), now, &metrics, &AdmissionGate::default()).await.unwrap();
            }
            loop_wakes(&pool, Some(86_400)).await;
            sweep_catchup(&pool, &cfg(), now, &metrics, &AdmissionGate::default()).await.unwrap();
            assert_eq!(slots(&pool).await, hours_to(newest, 3), "sweep first: {sweep_first}");
            // Nothing is left, and nothing is overdue.
            assert_eq!(sweep_catchup(&pool, &cfg(), now, &metrics, &AdmissionGate::default()).await.unwrap(), (0, 0));
        }
    }

    /// More were missed than one sweep runs, and the engine is started again
    /// half way: the rest are still run.
    #[tokio::test]
    async fn a_long_outage_is_caught_up_over_several_sweeps() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 5, None).await;
        let two = Config { default_max_runs: 2, ..cfg() };
        for _ in 0..3 {
            loop_wakes(&pool, Some(86_400)).await;
            sweep_catchup(&pool, &two, newest + TimeDelta::minutes(1), &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        }
        assert_eq!(slots(&pool).await, hours_to(newest, 5));
    }

    /// A slot the schedule's own gate skips is not run by the sweep either.
    #[tokio::test]
    async fn a_missed_slot_is_held_to_the_gate() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 4, None).await;
        let skipped = newest - TimeDelta::hours(1);
        sqlx::query("UPDATE schedules SET when_expr = ?")
            .bind(format!("{{{{ hour }}}} != {}", chrono::Timelike::hour(&skipped)))
            .execute(&pool)
            .await
            .unwrap();
        loop_wakes(&pool, Some(86_400)).await;
        let now = newest + TimeDelta::minutes(1);
        sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        let mut expected = hours_to(newest, 4);
        expected.retain(|slot| *slot != skipped.to_rfc3339());
        assert_eq!(slots(&pool).await, expected);
        assert_eq!(sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap(), (0, 0));
    }

    /// One slot was due when the engine stopped, and the sweep comes first: the
    /// loop does not run it again, and goes on.
    #[tokio::test]
    async fn one_missed_slot_is_run_once() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 1, None).await;
        let now = newest + TimeDelta::minutes(1);
        sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        loop_wakes(&pool, Some(86_400)).await;
        assert_eq!(slots(&pool).await, hours_to(newest, 1));
        let next: String = sqlx::query_scalar("SELECT next_fire_at FROM schedules").fetch_one(&pool).await.unwrap();
        assert!(next > newest.to_rfc3339(), "{next}");
    }

    /// A slot that ran when it was due is no backfill's: one asked for later
    /// may run it again. A sweep that read the schedule before the loop fired
    /// takes nothing of it.
    #[tokio::test]
    async fn a_slot_run_on_time_is_left_out_of_the_ledger() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 1, None).await.to_rfc3339();
        let read = db::list_catchup_schedules(&pool).await.unwrap().remove(0);
        loop_wakes(&pool, Some(86_400)).await;
        assert_eq!(slots(&pool).await, [newest.clone()]);
        let slot = db::MissedSlot {
            id: "s",
            logical_date: &newest,
            last_fired_at: read.last_fired_at.as_deref(),
            now: &newest,
        };
        let trigger = crate::models::RunTrigger::engine(crate::models::trigger_kind::BACKFILL, "schedule:s");
        let dag = DagGraph::from_yaml(YAML).unwrap();
        assert!(db::create_missed_run(&pool, &dag, YAML, &trigger, &slot).await.unwrap().is_none());
        assert!(db::claim_backfill_slot(&pool, "s", &newest, &newest).await.unwrap());
    }

    /// A window no date can hold stops neither loop.
    #[tokio::test]
    async fn a_window_past_what_a_date_holds_is_a_long_one() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        for window in [86_400_000_000_000, i64::MAX] {
            sqlx::query("UPDATE schedules SET catchup_window_secs = ?").bind(window).execute(&pool).await.unwrap();
            loop_wakes(&pool, Some(86_400)).await;
            sweep_catchup(&pool, &cfg(), newest + TimeDelta::minutes(1), &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        }
        assert_eq!(slots(&pool).await, hours_to(newest, 3));
    }

    /// Behind, and its runs slower than its schedule: a slot the cap skips
    /// stays skipped, and the backlog only shrinks.
    #[tokio::test]
    async fn a_slot_the_cap_skips_does_not_join_the_backlog() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        sqlx::query("UPDATE workflows SET spec = ?")
            .bind(YAML.replace("tasks:", "max_active_runs: 1\ntasks:"))
            .execute(&pool)
            .await
            .unwrap();
        let now = newest + TimeDelta::minutes(1);
        // The oldest slot runs; the loop's own is refused beside it.
        sqlx::query("UPDATE schedules SET next_fire_at = ?").bind(newest.to_rfc3339()).execute(&pool).await.unwrap();
        sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        loop_wakes(&pool, Some(86_400)).await;
        assert_eq!(slots(&pool).await, hours_to(newest, 3)[..1]);
        for _ in 0..3 {
            sqlx::query("UPDATE workflow_runs SET status = 'succeeded'").execute(&pool).await.unwrap();
            sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        }
        assert_eq!(slots(&pool).await, hours_to(newest, 3)[..2]);
        // It never ran, so a backfill somebody asks for still may. One whose
        // submission fails leaves it skipped, and to be asked for again.
        sqlx::query("UPDATE workflow_runs SET status = 'succeeded'").execute(&pool).await.unwrap();
        let slot = newest.to_rfc3339();
        for _ in 0..2 {
            assert!(db::claim_backfill_slot(&pool, "s", &slot, &now.to_rfc3339()).await.unwrap());
            db::release_backfill_slot(&pool, "s", &slot).await.unwrap();
            let last = (newest - TimeDelta::hours(1)).to_rfc3339();
            sqlx::query("UPDATE schedules SET last_fired_at = ?").bind(last).execute(&pool).await.unwrap();
            sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
            assert_eq!(slots(&pool).await, hours_to(newest, 3)[..2]);
        }
        assert_eq!(sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap(), (0, 0));
    }

    /// Where a new run stops the one going, the newest is what is wanted: the
    /// slots missed before the loop's fire do not come after it and stop it.
    #[tokio::test]
    async fn a_missed_slot_does_not_supersede_a_later_run() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        sqlx::query("UPDATE workflows SET spec = ?")
            .bind(YAML.replace("tasks:", "max_active_runs: 1\nwhen_full: supersede\ntasks:"))
            .execute(&pool)
            .await
            .unwrap();
        loop_wakes(&pool, Some(86_400)).await;
        sweep_catchup(&pool, &cfg(), newest + TimeDelta::minutes(1), &Metrics::default(), &AdmissionGate::default()).await.unwrap();
        assert_eq!(slots(&pool).await, hours_to(newest, 3)[..1]);
    }

    /// Without the sweep, the loop resumes from the present, as it did.
    #[tokio::test]
    async fn without_the_sweep_the_loop_resumes_from_the_present() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        loop_wakes(&pool, None).await;
        assert_eq!(slots(&pool).await, hours_to(newest, 3)[..1]);
        let last: String = sqlx::query_scalar("SELECT last_fired_at FROM schedules").fetch_one(&pool).await.unwrap();
        assert!(last > newest.to_rfc3339(), "{last}");
    }

    /// While the admission gate is closed nothing is caught up. What was missed
    /// before runs once it is open, and what came due while the loop watched
    /// does not.
    #[tokio::test]
    async fn a_slot_refused_at_the_gate_is_not_run_later() {
        let file = std::env::temp_dir().join(format!("dagron-gate-{}", uuid::Uuid::new_v4()));
        let gate = AdmissionGate::new(Some(file.clone()));
        let metrics = Metrics::default();

        // The engine comes back with the gate closed: missed, not refused.
        let missed = pool().await;
        let newest = stopped_for(&missed, 3, None).await;
        let now = newest + TimeDelta::minutes(1);
        std::fs::write(&file, "").unwrap();
        loop_wakes_at(&missed, Some(86_400), gate.clone(), 1700).await;
        assert_eq!(sweep_catchup(&missed, &cfg(), now, &metrics, &gate).await.unwrap().0, 1);
        assert!(slots(&missed).await.is_empty());

        // The newest comes due while the loop looks, with none missed.
        let refused = pool().await;
        stopped_for(&refused, 1, None).await;
        let due = Utc::now() + TimeDelta::milliseconds(2500);
        sqlx::query("UPDATE schedules SET cron_expr = ?, next_fire_at = ?, last_fired_at = ?")
            .bind(format!("{} * * * * *", chrono::Timelike::second(&due)))
            .bind(due.to_rfc3339())
            .bind((due - TimeDelta::seconds(2)).to_rfc3339())
            .execute(&refused)
            .await
            .unwrap();
        loop_wakes_at(&refused, Some(86_400), gate.clone(), 4700).await;
        let row = db::backfill_slot(&refused, "s", &due.to_rfc3339()).await.unwrap();
        assert_eq!(row.unwrap().0.as_deref(), Some("skipped"));

        std::fs::remove_file(&file).unwrap();
        sweep_catchup(&missed, &cfg(), now, &metrics, &gate).await.unwrap();
        assert_eq!(slots(&missed).await, hours_to(newest, 3));
    }

    /// Slots skipped are not behind: with nothing else to run, a closed gate
    /// does not have the schedule read as overdue.
    #[tokio::test]
    async fn skipped_slots_are_passed_while_the_gate_is_closed() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 2, None).await;
        let now = newest + TimeDelta::minutes(1);
        for slot in hours_to(newest, 2) {
            db::skip_missed_slot(&pool, "s", &slot, &slot).await.unwrap();
        }
        let file = std::env::temp_dir().join(format!("dagron-gate-{}", uuid::Uuid::new_v4()));
        std::fs::write(&file, "").unwrap();
        let gate = AdmissionGate::new(Some(file.clone()));
        sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &gate).await.unwrap();
        assert_eq!(sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &gate).await.unwrap(), (0, 0));
        std::fs::remove_file(&file).unwrap();
    }

    /// The sweep comes just after the loop's fire: a slot the loop has run is
    /// passed, or its next fire would see a gap again, and one it has yet to run
    /// is left to it.
    #[tokio::test]
    async fn a_slot_just_run_by_the_loop_is_passed() {
        for fired in [true, false] {
            let pool = pool().await;
            let newest = stopped_for(&pool, 3, None).await;
            if fired {
                sqlx::query("UPDATE schedules SET next_fire_at = ?").bind(newest.to_rfc3339()).execute(&pool).await.unwrap();
                loop_wakes(&pool, Some(86_400)).await;
            }
            let now = newest + TimeDelta::seconds(2);
            sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap();
            let last: String = sqlx::query_scalar("SELECT last_fired_at FROM schedules").fetch_one(&pool).await.unwrap();
            let (ran, to) = if fired { (3, newest) } else { (2, newest - TimeDelta::hours(1)) };
            assert_eq!((slots(&pool).await, last), (hours_to(newest, 3)[..ran].to_vec(), to.to_rfc3339()));
        }
    }

    /// A slot that a backfill somebody asked for is submitting stays the
    /// sweep's, should that fail. One left by a process that stopped does not
    /// hold the schedule back for ever.
    #[tokio::test]
    async fn a_slot_being_submitted_is_not_passed_over() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        let now = newest + TimeDelta::minutes(1);
        let sweep = |now| {
            let pool = pool.clone();
            async move { sweep_catchup(&pool, &cfg(), now, &Metrics::default(), &AdmissionGate::default()).await.unwrap() }
        };
        let slot = (newest - TimeDelta::hours(1)).to_rfc3339();
        assert!(db::claim_backfill_slot(&pool, "s", &slot, &now.to_rfc3339()).await.unwrap());
        sweep(now).await;
        assert_eq!(slots(&pool).await.len(), 2);
        db::release_backfill_slot(&pool, "s", &slot).await.unwrap();
        sweep(now).await;
        assert_eq!(slots(&pool).await, hours_to(newest, 3));

        let last = (newest - TimeDelta::hours(2)).to_rfc3339();
        sqlx::query("UPDATE schedules SET last_fired_at = ?").bind(last).execute(&pool).await.unwrap();
        sqlx::query("UPDATE schedule_backfills SET run_id = NULL").execute(&pool).await.unwrap();
        assert_ne!(sweep(now).await, (0, 0));
        assert_ne!(sweep(now + SUBMITTING).await, (0, 0), "held until now");
        assert_eq!(sweep(now + SUBMITTING).await, (0, 0));
        assert_eq!(slots(&pool).await.len(), 3);
    }

    /// A window no longer than what is just due still has slots in it.
    #[tokio::test]
    async fn a_window_of_a_few_seconds_is_swept() {
        let pool = pool().await;
        let newest = stopped_for(&pool, 3, None).await;
        sqlx::query("UPDATE schedules SET cron_expr = '* * * * * *', catchup_window_secs = 4")
            .execute(&pool)
            .await
            .unwrap();
        sweep_catchup(&pool, &cfg(), newest + TimeDelta::minutes(1), &Metrics::default(), &AdmissionGate::default())
            .await
            .unwrap();
        assert_eq!(slots(&pool).await.len(), 2);
    }
}
