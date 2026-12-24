//! The action sweeper (docs/AGENT-ACTUATOR.md §8.4, A4.3a): what settles
//! every intent, whether anyone reads it or not. A task started at boot, on
//! the Postgres build alone.
//!
//! - **One at a time.** Each pass opens a transaction and asks
//!   `pg_try_advisory_xact_lock` of the sweeper's key: the replica that gets
//!   it sweeps, the others skip the pass. The lock is the transaction's, so
//!   it holds through PgBouncer's transaction mode, and a replica that dies
//!   mid-pass frees it with its connection. A `SELECT 1` on that
//!   transaction between every two units of the pass keeps it active, so it
//!   is idle for one unit at most: its reads ([`READ_PHASE`]) and its write
//!   ([`WRITE_WAIT`] at most). The write pool needs
//!   [`min_pool_for_sweeper`] connections (5 where the live-events listener
//!   shares it, 4 where it listens apart, two of them kept for requests);
//!   with fewer, or with no artifact store, the sweeper is not started, said
//!   at error where proposing is on and at warn otherwise (the API runs).
//! - **Correctness does not rest on the lock.** Every write is under the
//!   intent's row lock, from the state it was read in, holding the run as it
//!   was read (`db::settle_plan`, `db::move_executed`): two sweepers at once,
//!   or a sweeper beside a request, write each move once, and the loser
//!   writes nothing.
//! - **A pass** settles, the least lately tried first (`swept_at`, stamped
//!   on an intent a pass left waiting or failed on, at most every
//!   [`STAMP_EVERY`]; then the oldest) and at most [`PASS_LIMIT`] of each:
//!   the `proposed` intents whose plan run ended or is gone or whose plan's
//!   time passed ([`dagron_core::action_intent::settle_plan_run`]); the
//!   executed ones whose apply run moved on
//!   ([`dagron_core::action_intent::settle_apply_run`]); the `recovering`
//!   ones, their recovery run made or settled from
//!   ([`dagron_core::action_intent::settle_recover_run`]); the decided ones
//!   never executed whose plan's time passed (refused `plan_expired`);
//!   cancels again the runs of intents done with them (a cancel that failed
//!   at a withdraw, or a plan run still going when its plan's time passed;
//!   a `pending` one is deferred, and said at error past
//!   [`PENDING_LOUD_AFTER`]), read in turn; and, at most
//!   once an hour ([`RETENTION_EVERY`]), drops the plans of intents final
//!   past the retention, [`RETENTION_BATCH`] at most. Each intent in its own
//!   transaction; each unit's reads given [`READ_PHASE`], its write
//!   bounded in the database ([`WRITE_BOUND`] a statement), never cut while
//!   the server is answering (one that stops answering is given up on after
//!   [`WRITE_WAIT`], and its outcome re-read next pass); its intents
//!   [`PASS_BUDGET`] all told and its calling off [`CALL_OFF_BUDGET`], the
//!   rest left to the next pass.
//! - **Failure.** An error on one intent is logged and counted, and the pass
//!   goes on; the next pass tries again. A pass runs in a task of its own: a
//!   panic is a failed pass, and the next runs. A pass that fails backs off (each
//!   failure doubles the wait, to [`MAX_BACKOFF_SECS`]). Passes do not
//!   overlap: the next waits its interval from the end of the last.
//! - **Metrics** ([`metrics`]), in `GET /api/metrics`'s `actions`.
//!
//! Every change it makes says it was the sweeper's (`settled_by`, the
//! audit line's who: [`SWEEPER`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use dagron_artifact::ArtifactKey;
use dagron_core::action_intent::{
    self as intents, ApplySettled, ApplyStep, Found, Indexed, IntentRow, IntentState, PlanRunFound,
    PlanSettled, PlanStep, SWEEPER,
};
use dagron_core::db::IntentRun;
use serde::Serialize;

use crate::db::min_pool_for_sweeper;
use crate::routes::artifacts::{self, ReadError};
use crate::state::AppState;

/// The most intents of each kind one pass looks at.
pub const PASS_LIMIT: i64 = 100;
/// The most decisions one pass drops the plan of.
pub const RETENTION_BATCH: i64 = 500;
/// The longest a failing sweeper waits between two passes.
pub const MAX_BACKOFF_SECS: u64 = 300;
/// After how many failed cancels of one run it is said at error, and
/// counted as failing (`dagron_action_runs_cancel_failing`), its errors then
/// left out of whether a pass succeeded.
pub const CANCEL_TRIES_LOUD: u32 = 3;
/// The sweeper's advisory lock, in the two-key form (`pg_try_advisory_xact_lock(int4,
/// int4)`): the class "dgas", dagron's action sweeper's own (dagron's other
/// two-key classes are "dagr", run admission, and "dgai", the open-intent
/// caps), and the key 1. A two-key lock never meets a one-key one (Postgres
/// keeps them apart), nor one of another class.
pub(crate) const SWEEPER_LOCK: (i32, i32) = (0x6467_6173, 1);

/// `DAGRON_ACTIONS_SWEEP_SECS` and `DAGRON_ACTIONS_PLAN_RETENTION_DAYS`,
/// read at start: a value that does not read stops the start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /// Seconds between passes; `0`, the sweeper off.
    pub secs: u64,
    /// Days a final intent's decided plan is kept; `0`, for good.
    pub retention_days: u32,
}

impl Settings {
    pub fn from_env() -> anyhow::Result<Self> {
        let env = crate::auth::env_setting;
        Ok(Settings {
            secs: intents::sweep_secs(env("DAGRON_ACTIONS_SWEEP_SECS")?.as_deref())?,
            retention_days: intents::plan_retention_days(
                env("DAGRON_ACTIONS_PLAN_RETENTION_DAYS")?.as_deref(),
            )?,
        })
    }
}

/// The sweeper's counters, for this replica since it started.
#[derive(Debug, Default)]
pub struct Metrics {
    /// Passes this replica swept (held the lock).
    pub passes: AtomicU64,
    /// Passes it skipped: another replica held the lock.
    pub skipped: AtomicU64,
    /// Errors: a pass that failed, and an intent or a run one could not
    /// settle or call off.
    pub errors: AtomicU64,
    /// When it last finished a pass it swept with no error, and not cut
    /// short by [`PASS_BUDGET`] (unix seconds; 0, never).
    pub last_success: AtomicU64,
    /// When it last finished a pass it swept, whatever came of it (unix
    /// seconds; 0, never).
    pub last_pass: AtomicU64,
    /// Reads of the artifact store (and of a plan's index record) the
    /// sweeper made that failed or took past [`STORE_READ_TIMEOUT`] (not
    /// one that found nothing).
    pub store_read_failures: AtomicU64,
    /// Runs to call off found `pending` past [`PENDING_LOUD_AFTER`] by the
    /// last pass (of the batch it read).
    pub runs_pending_stuck: AtomicU64,
    /// Intents that have failed [`UNSETTLEABLE_AFTER`] passes running, as
    /// the last pass left them.
    pub intents_unsettleable: AtomicU64,
    /// Runs to call off whose cancel has failed [`CANCEL_TRIES_LOUD`]
    /// passes running, as the last pass left them.
    pub runs_cancel_failing: AtomicU64,
    /// Intents `recovering`, as the last pass read them.
    pub intents_recovering: AtomicU64,
    /// Targets with more than one open intent, as the last pass read them.
    pub targets_shared: AtomicU64,
    /// Seconds the oldest of them has been `recovering`, as the last pass
    /// read it; [`NONE_RECOVERING`] where none is (or none read yet).
    pub recovering_oldest_secs: AtomicU64,
    /// Plans the cross-run plan route served from the store, and from the
    /// decision's own copy (the store did not have them).
    pub plan_served_store: AtomicU64,
    pub plan_served_decision: AtomicU64,
}

static METRICS: Metrics = Metrics {
    passes: AtomicU64::new(0),
    skipped: AtomicU64::new(0),
    errors: AtomicU64::new(0),
    last_success: AtomicU64::new(0),
    last_pass: AtomicU64::new(0),
    store_read_failures: AtomicU64::new(0),
    runs_pending_stuck: AtomicU64::new(0),
    intents_unsettleable: AtomicU64::new(0),
    runs_cancel_failing: AtomicU64::new(0),
    intents_recovering: AtomicU64::new(0),
    targets_shared: AtomicU64::new(0),
    recovering_oldest_secs: AtomicU64::new(NONE_RECOVERING),
    plan_served_store: AtomicU64::new(0),
    plan_served_decision: AtomicU64::new(0),
};

/// This replica's counters.
pub fn metrics() -> &'static Metrics {
    &METRICS
}

/// `actions` in `GET /api/metrics`: the series named as a Prometheus
/// exporter would name them (dagron-api serves no Prometheus endpoint).
/// Each replica's own; the last success is the one to alert on, as the
/// largest over the replicas (only the one that holds the lock sweeps).
#[derive(Debug, Serialize, PartialEq)]
pub struct ActionMetrics {
    pub dagron_action_sweep_passes_total: u64,
    pub dagron_action_sweep_skipped_total: u64,
    pub dagron_action_sweep_errors_total: u64,
    /// Unix seconds of the last pass with no error and not cut short;
    /// `null` until one here. What to alert on going stale.
    pub dagron_action_sweep_last_success: Option<u64>,
    /// Unix seconds of the last pass that ended, errors or not; `null`
    /// until one here.
    pub dagron_action_sweep_last_pass: Option<u64>,
    /// The sweeper's reads of the artifact store that failed or took past
    /// their time: rising, an outage of the store, which holds targets.
    pub dagron_action_store_read_failures_total: u64,
    /// Runs to call off `pending` past 15 minutes, as the last pass here
    /// found them: above 0, a run no engine has started.
    pub dagron_action_runs_pending_stuck: u64,
    /// Intents the sweeper has failed to settle five passes running (each
    /// said at error with its last error): above 0, an intent a human must
    /// look at.
    pub dagron_action_intents_unsettleable: u64,
    /// Runs to call off whose cancel has failed three passes running (each
    /// said at error): above 0, a run a human must stop.
    pub dagron_action_runs_cancel_failing: u64,
    /// Intents `recovering`, as the last pass here read them.
    pub dagron_action_intents_recovering: u64,
    /// Targets with more than one open intent (left from a cap above one
    /// before the upgrade), as the last pass here read them: above 0, their
    /// recovery and their execute wait for a human.
    pub dagron_action_targets_shared: u64,
    /// Seconds the oldest `recovering` intent has been so; `null` where
    /// none is, or no pass has read it here.
    pub dagron_action_intents_recovering_oldest_secs: Option<u64>,
    /// Whether this replica's sweeper runs (started, and not off).
    pub dagron_action_sweeper_running: bool,
    /// Why not, where it does not: `not_started`, `off`,
    /// `pool_too_small`, `no_artifact_store`; `null` where it runs.
    pub dagron_action_sweeper_not_running: Option<&'static str>,
    pub dagron_action_plan_served_total: PlanServed,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct PlanServed {
    pub store: u64,
    pub decision: u64,
}

pub fn action_metrics() -> ActionMetrics {
    let m = metrics();
    let last = m.last_success.load(Ordering::Relaxed);
    let last_pass = m.last_pass.load(Ordering::Relaxed);
    ActionMetrics {
        dagron_action_sweep_passes_total: m.passes.load(Ordering::Relaxed),
        dagron_action_sweep_skipped_total: m.skipped.load(Ordering::Relaxed),
        dagron_action_sweep_errors_total: m.errors.load(Ordering::Relaxed),
        dagron_action_sweep_last_success: (last > 0).then_some(last),
        dagron_action_sweep_last_pass: (last_pass > 0).then_some(last_pass),
        dagron_action_store_read_failures_total: m.store_read_failures.load(Ordering::Relaxed),
        dagron_action_runs_pending_stuck: m.runs_pending_stuck.load(Ordering::Relaxed),
        dagron_action_intents_unsettleable: m.intents_unsettleable.load(Ordering::Relaxed),
        dagron_action_runs_cancel_failing: m.runs_cancel_failing.load(Ordering::Relaxed),
        dagron_action_intents_recovering: m.intents_recovering.load(Ordering::Relaxed),
        dagron_action_targets_shared: m.targets_shared.load(Ordering::Relaxed),
        dagron_action_intents_recovering_oldest_secs: Some(
            m.recovering_oldest_secs.load(Ordering::Relaxed),
        )
        .filter(|s| *s != NONE_RECOVERING),
        dagron_action_sweeper_running: sweeper_running().is_ok(),
        dagron_action_sweeper_not_running: sweeper_running().err().map(NotRunning::as_str),
        dagron_action_plan_served_total: PlanServed {
            store: m.plan_served_store.load(Ordering::Relaxed),
            decision: m.plan_served_decision.load(Ordering::Relaxed),
        },
    }
}

fn count_error() {
    METRICS.errors.fetch_add(1, Ordering::Relaxed);
}

/// How long a pass's intents may take, all told: past it, the pass stops
/// settling them, says so, and leaves the rest to the next pass (which
/// reads them first: the least lately tried). The runs to call off and the
/// retention still have their turn.
pub const PASS_BUDGET: Duration = Duration::from_secs(5 * 60);

/// How long a pass's calling runs off may take, all told: past it, the
/// rest are the next pass's, which reads on from where this one stopped.
pub const CALL_OFF_BUDGET: Duration = Duration::from_secs(2 * 60);

/// The longest a unit's reads may take, all told (an intent's run, its
/// plan and witnesses, a record): past it, the unit fails before it writes
/// anything, an error, and the pass goes on. It holds, with margin, the
/// most store reads a unit makes ([`UNIT_STORE_READS`], each given
/// [`STORE_READ_TIMEOUT`]) and its reads of the database
/// ([`UNIT_DB_READS`]).
pub const READ_PHASE: Duration = Duration::from_secs(60);

/// The most reads of the artifact store (or of a plan's index record) one
/// unit makes, each given [`STORE_READ_TIMEOUT`]: a `proposed` intent's
/// plan, its index record and its step digest (a failed plan run's
/// preconditions' answers are read instead of them, one read); an executed
/// intent's record, one; a recovering one's verdict, one; an expired
/// unexecuted intent's, none.
pub const UNIT_STORE_READS: u64 = 3;

/// What a unit's reads of the database (the intent's row, its run's
/// status, a workflow's spec, the room to admit a run) are allowed of
/// [`READ_PHASE`] beside its store reads.
pub const UNIT_DB_READS: Duration = Duration::from_secs(10);
const _: () = assert!(
    READ_PHASE.as_secs()
        > UNIT_STORE_READS * STORE_READ_TIMEOUT.as_secs() + UNIT_DB_READS.as_secs()
);

/// The bound on each statement of a unit's write (its move and its audit
/// row, a cancel), set in the write's own transaction
/// (`SET LOCAL statement_timeout` and `lock_timeout`): a statement that
/// would take longer fails in the database, the write rolled back whole. A
/// write is never cut while the server is answering; a server that stops
/// answering is given up on after [`WRITE_WAIT`], and its outcome re-read.
pub const WRITE_BOUND: Duration = Duration::from_secs(10);

/// The most statements one of the sweeper's writes runs, each bounded to
/// [`WRITE_BOUND`]: the longest, a cancel of an action's plan or apply run,
/// runs 14 (`BEGIN`, two `SET LOCAL`, the run's stop, its tasks' four and
/// its loops', the run's end and its event, the notify, the audit row,
/// `COMMIT`); a settle or a move, 12 at most.
pub const WRITE_STATEMENTS: u32 = 16;

/// The longest the sweeper waits for a connection for one write.
pub const WRITE_ACQUIRE: Duration = Duration::from_secs(10);

/// The longest the sweeper waits on one write as a whole, from asking for
/// its connection to the answer to its `COMMIT`: past the worst a server
/// that answers can take ([`WRITE_STATEMENTS`] statements of
/// [`WRITE_BOUND`], and [`WRITE_ACQUIRE`]). Past it the server has stopped
/// answering: the write's outcome is unknown (a `COMMIT` may have been
/// applied and its answer lost), so it is logged and counted as an error,
/// its connection closed rather than given back to the pool, no move
/// counted and no audit forwarded. That is safe: the next pass reads the
/// intent's state again from the database, and every move is made under the
/// intent's row lock from the state it was read in, so one that did commit
/// is not made twice. Its audit row, in the write's transaction, stands or
/// falls with it.
pub const WRITE_WAIT: Duration =
    Duration::from_secs(WRITE_STATEMENTS as u64 * WRITE_BOUND.as_secs() + WRITE_ACQUIRE.as_secs());
const _: () = assert!(
    WRITE_WAIT.as_secs()
        >= WRITE_STATEMENTS as u64 * WRITE_BOUND.as_secs() + WRITE_ACQUIRE.as_secs()
);

/// The bound on the plan retention's one write (a batch of
/// [`RETENTION_BATCH`] plans dropped), set as [`WRITE_BOUND`] is.
pub const RETENTION_BOUND: Duration = Duration::from_secs(30);

/// The statements of the retention's write (`BEGIN`, two `SET LOCAL`, its
/// one update, `COMMIT`), with one to spare.
pub const RETENTION_STATEMENTS: u32 = 6;

/// [`WRITE_WAIT`] for the retention's write.
pub const RETENTION_WAIT: Duration = Duration::from_secs(
    RETENTION_STATEMENTS as u64 * RETENTION_BOUND.as_secs() + WRITE_ACQUIRE.as_secs(),
);
const _: () = assert!(
    RETENTION_WAIT.as_secs()
        >= RETENTION_STATEMENTS as u64 * RETENTION_BOUND.as_secs() + WRITE_ACQUIRE.as_secs()
);

/// The statements of the longest write the sweeper makes, a recovery run's
/// (the run made with its intent's start of recovery, in one transaction),
/// each bounded to [`WRITE_BOUND`]: about 25 (`BEGIN`, two `SET LOCAL`, the
/// intent's hold and its recovery's start, the admission lock and count,
/// the team cap, the installation's room, the run with its parameters and
/// trigger, its tasks and edges, its mark, the audit row, the notify,
/// `COMMIT`), with margin.
pub const RECOVERY_STATEMENTS: u32 = 30;

/// [`WRITE_WAIT`] for a recovery run's write.
pub const RECOVERY_WAIT: Duration = Duration::from_secs(
    RECOVERY_STATEMENTS as u64 * WRITE_BOUND.as_secs() + WRITE_ACQUIRE.as_secs(),
);
const _: () = assert!(
    RECOVERY_WAIT.as_secs()
        >= RECOVERY_STATEMENTS as u64 * WRITE_BOUND.as_secs() + WRITE_ACQUIRE.as_secs()
);

/// The longest one read of the artifact store may take (a plan, its
/// digest, the preconditions' answers, an apply run's record): past it, the
/// read failed (`Found::Failed`), which is tried again at the next pass.
pub const STORE_READ_TIMEOUT: Duration = Duration::from_secs(12);

/// How often an intent that keeps waiting (or failing) is stamped as tried
/// (`swept_at`) at most: a quiet wait does not write the intent each pass.
pub const STAMP_EVERY: Duration = Duration::from_secs(60);

/// An `idle_in_transaction_session_timeout` under this is warned of at the
/// start. The lock's transaction is kept active between every two units,
/// so the longest it is idle is the worst of one unit, its reads
/// ([`READ_PHASE`]) and its write ([`WRITE_WAIT`], or a recovery run's
/// [`RECOVERY_WAIT`]), or of the retention's write ([`RETENTION_WAIT`]);
/// with [`IDLE_MARGIN`] past that.
pub const IDLE_TIMEOUT_WARN_UNDER: Duration = Duration::from_secs(
    max_secs(
        READ_PHASE.as_secs() + max_secs(WRITE_WAIT.as_secs(), RECOVERY_WAIT.as_secs()),
        RETENTION_WAIT.as_secs(),
    ) + IDLE_MARGIN.as_secs(),
);

/// The margin [`IDLE_TIMEOUT_WARN_UNDER`] keeps past the worst case (the
/// keepalives, a slow network).
pub const IDLE_MARGIN: Duration = Duration::from_secs(30);

const fn max_secs(a: u64, b: u64) -> u64 {
    if a > b {
        a
    } else {
        b
    }
}

/// Why this replica's sweeper is not running, where it is not: `GET
/// /api/metrics`'s `actions.dagron_action_sweeper_not_running`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum NotRunning {
    /// Not started yet (the start has not reached it).
    NotStarted = 1,
    /// `DAGRON_ACTIONS_SWEEP_SECS` is `0`.
    Off = 2,
    /// The write pool is under [`min_pool_for_sweeper`].
    PoolTooSmall = 3,
    /// This replica keeps no artifact store.
    NoArtifactStore = 4,
}

impl NotRunning {
    pub fn as_str(self) -> &'static str {
        match self {
            NotRunning::NotStarted => "not_started",
            NotRunning::Off => "off",
            NotRunning::PoolTooSmall => "pool_too_small",
            NotRunning::NoArtifactStore => "no_artifact_store",
        }
    }

    fn from_u8(v: u8) -> Option<Self> {
        [
            NotRunning::NotStarted,
            NotRunning::Off,
            NotRunning::PoolTooSmall,
            NotRunning::NoArtifactStore,
        ]
        .into_iter()
        .find(|r| *r as u8 == v)
    }
}

/// `0`, running; else the [`NotRunning`] it is not.
static SWEEPER_STATE: AtomicU8 = AtomicU8::new(NotRunning::NotStarted as u8);

/// Whether this replica's sweeper runs, and why not where it does not.
pub fn sweeper_running() -> Result<(), NotRunning> {
    match NotRunning::from_u8(SWEEPER_STATE.load(Ordering::Relaxed)) {
        None => Ok(()),
        Some(why) => Err(why),
    }
}

fn not_running(why: NotRunning) {
    SWEEPER_STATE.store(why as u8, Ordering::Relaxed);
}

/// `SHOW idle_in_transaction_session_timeout`'s value in milliseconds
/// (Postgres's units: `ms`, `s`, `min`, `h`, `d`; a bare number is
/// milliseconds); `None` where it does not read.
pub fn idle_timeout(shown: &str) -> Option<Duration> {
    let shown = shown.trim();
    let split = shown
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(shown.len());
    let (n, unit) = shown.split_at(split);
    let n: u64 = n.parse().ok()?;
    let ms = match unit.trim() {
        "" | "ms" => n,
        "s" => n.checked_mul(1000)?,
        "min" => n.checked_mul(60_000)?,
        "h" => n.checked_mul(3_600_000)?,
        "d" => n.checked_mul(86_400_000)?,
        _ => return None,
    };
    Some(Duration::from_millis(ms))
}

/// One write of the sweeper's, on a connection it holds for it: `|c| body`
/// runs the write on `c` (`&mut PgConnection`). The whole of it, the
/// connection's acquire and every statement to the answer to its `COMMIT`,
/// is given `wait` ([`WRITE_WAIT`], [`RETENTION_WAIT`]). No connection in
/// time: an error, nothing written. No answer in time: the outcome is
/// unknown, so it is said at error and answered as an error (the caller
/// counts it; nothing is counted as moved, no audit forwarded), and the
/// connection is detached from the pool and closed, never given back to be
/// reused. The next pass reads the state again (see [`WRITE_WAIT`]).
macro_rules! write_within {
    ($pool:expr, $wait:expr, $what:expr, |$c:ident| $body:expr) => {{
        let wait: Duration = $wait;
        let what: &str = $what;
        let deadline = tokio::time::Instant::now() + wait;
        match tokio::time::timeout_at(deadline, $pool.acquire()).await {
            Err(_) => Err(anyhow::anyhow!(
                "{what}: no connection within {}s; nothing was written",
                wait.as_secs()
            )),
            Ok(Err(e)) => Err(anyhow::Error::from(e).context(format!("{what}: no connection"))),
            Ok(Ok(mut conn)) => {
                let answer = {
                    let $c: &mut sqlx::PgConnection = &mut conn;
                    tokio::time::timeout_at(deadline, $body).await
                };
                match answer {
                    Ok(answer) => answer,
                    Err(_) => {
                        // Out of the pool, and closed as it drops: a
                        // connection mid-statement is never reused.
                        drop(conn.detach());
                        tracing::error!(
                            what,
                            wait_secs = wait.as_secs(),
                            "the database did not answer a write of the action sweeper in time: \
                             its outcome is unknown, its connection closed, and the next pass \
                             reads the state again"
                        );
                        Err(anyhow::anyhow!(
                            "{what}: no answer within {}s; its outcome is unknown, read again \
                             next pass",
                            wait.as_secs()
                        ))
                    }
                }
            }
        }
    }};
}

/// How long the start's read of `idle_in_transaction_session_timeout` may
/// take: past it, said at warn, and the sweeper starts all the same.
pub const IDLE_TIMEOUT_READ: Duration = Duration::from_secs(5);

/// Warn where the server's `idle_in_transaction_session_timeout` is set
/// and under [`IDLE_TIMEOUT_WARN_UNDER`]. PgBouncer's own is not seen here.
/// The read is given [`IDLE_TIMEOUT_READ`]; one that fails or takes longer
/// is said at warn, and the sweeper starts all the same.
async fn check_idle_timeout(state: &AppState) {
    let read = tokio::time::timeout(
        IDLE_TIMEOUT_READ,
        sqlx::query_scalar::<_, String>("SHOW idle_in_transaction_session_timeout")
            .fetch_one(&state.write_pool),
    )
    .await;
    let shown = match read {
        Ok(shown) => shown,
        Err(_) => {
            tracing::warn!(
                "idle_in_transaction_session_timeout was not read in {}s: the action sweeper \
                 starts without checking it",
                IDLE_TIMEOUT_READ.as_secs()
            );
            return;
        }
    };
    match shown.as_deref().map(idle_timeout) {
        Ok(Some(t)) if !t.is_zero() && t < IDLE_TIMEOUT_WARN_UNDER => {
            tracing::warn!(
                idle_in_transaction_session_timeout = ?t,
                "the server's idle_in_transaction_session_timeout is under {}s: a unit of an \
                 action sweep may leave the sweeper's lock transaction idle for its reads ({}s) \
                 and its write ({}s at most), and the timeout then ends the pass (logged as \
                 failed); raise it",
                IDLE_TIMEOUT_WARN_UNDER.as_secs(),
                READ_PHASE.as_secs(),
                RECOVERY_WAIT.as_secs().max(WRITE_WAIT.as_secs())
            );
        }
        Ok(_) => {}
        Err(e) => {
            tracing::warn!(error = %e, "idle_in_transaction_session_timeout could not be read: the action sweeper starts without checking it");
        }
    }
}

/// A run whose cancel failed is forgotten (its count of failed tries) once
/// not seen failing for this long: its intent moved on, or it was cancelled
/// elsewhere.
pub const CANCEL_TRIES_FORGET: Duration = Duration::from_secs(30 * 60);

/// The most runs whose failed cancels are counted at once: past it, the
/// one least lately seen failing is forgotten.
pub const CANCEL_TRIES_CAP: usize = 10_000;

/// How often the plan retention runs: at most once an hour, at the first
/// pass after the hour is up (and at the first pass after start).
pub const RETENTION_EVERY: Duration = Duration::from_secs(3600);

/// A unit's reads, given [`READ_PHASE`]: past it, an error, nothing written.
/// A write is not in it: each is bounded in the database, and waited on for
/// [`WRITE_WAIT`] at most (`write_within!`).
async fn read_phase<T>(
    f: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(READ_PHASE, f).await.map_err(|_| {
        anyhow::anyhow!(
            "its reads took past {}s: nothing was written",
            READ_PHASE.as_secs()
        )
    })?
}

/// How long a run an intent is done with may stay `pending` (which a
/// cancel does not stop) before it is said at error; before, each pass
/// defers it, at debug.
pub const PENDING_LOUD_AFTER: Duration = Duration::from_secs(15 * 60);

/// Start the sweeper, unless `settings.secs` is `0`, which is said as a
/// warning: nothing then settles an intent, ends an apply's part, or drops
/// a plan. Nor, said at error where proposing is on and at warn otherwise
/// (the API runs all the same), where the write
/// pool has fewer than [`min_pool_for_sweeper`] connections (a pass would
/// wait on itself for a connection), or where this replica keeps no
/// artifact store (it could read no plan, and would only wait on each until
/// its time passed: another replica, with the store, is to sweep).
pub fn spawn(state: AppState, settings: Settings) {
    // Proposing on here: another replica must sweep where this one cannot,
    // which the logs below say, at error.
    let proposing = state.action_proposers != crate::auth::ActionProposers::Off;
    let elsewhere = if proposing {
        " DAGRON_ACTIONS_PROPOSE is on: another replica must sweep (one reporting \
         dagron_action_sweeper_running in GET /api/metrics), or no intent is settled."
    } else {
        ""
    };
    if settings.secs == 0 {
        not_running(NotRunning::Off);
        if proposing {
            tracing::error!(
                "DAGRON_ACTIONS_SWEEP_SECS is 0: the action sweeper is off on this \
                 replica.{elsewhere}"
            );
        } else {
            tracing::warn!(
                "DAGRON_ACTIONS_SWEEP_SECS is 0: the action sweeper is off, and no intent is \
                 settled, moved on its apply run, or has its plan dropped by retention on this \
                 replica"
            );
        }
        return;
    }
    let size = state.write_pool.options().get_max_connections();
    // The one reading of DATABASE_LISTEN_URL the pool was sized by.
    let listens_apart = crate::db::listen_url().is_some();
    let least = min_pool_for_sweeper(listens_apart);
    // Said at error where proposing is on (another replica must sweep), at
    // warn otherwise, as the interval's 0 is.
    let say = |why: &str| {
        if proposing {
            tracing::error!("{why}{elsewhere}");
        } else {
            tracing::warn!("{why}");
        }
    };
    if state.artifact_store.is_none() {
        say(
            "this replica keeps no artifact store (DAGRON_ARTIFACT_URL or DAGRON_ARTIFACT_DIR): \
             the action sweeper, which reads plans and records from it, is not started here; \
             a replica with the store sweeps.",
        );
        not_running(NotRunning::NoArtifactStore);
        return;
    }
    if size < least {
        say(&format!(
            "the action sweeper needs a write pool of at least {least} connections, and it \
             has {size} (a pass holds one for its lock and works on another, two are kept for \
             requests, and a listener sharing the pool holds one more; listening apart: \
             {listens_apart}): it is not started, and no intent is settled on this replica."
        ));
        not_running(NotRunning::PoolTooSmall);
        return;
    }
    tokio::spawn(async move {
        check_idle_timeout(&state).await;
        // Running from here: its loop is entered.
        SWEEPER_STATE.store(0, Ordering::Relaxed);
        let mut failures: u32 = 0;
        let mut retained: Option<std::time::Instant> = None;
        loop {
            tokio::time::sleep(wait(settings.secs, failures)).await;
            let retain = retained.is_none_or(|at| at.elapsed() >= RETENTION_EVERY);
            // Each pass in a task of its own: one that panics is a failed
            // pass, said at error, and the next pass runs all the same.
            let one = {
                let state = state.clone();
                tokio::spawn(async move { pass(&state, settings, retain).await })
            };
            match one.await {
                Ok(Ok(Some(swept))) => {
                    failures = 0;
                    if retain {
                        retained = Some(std::time::Instant::now());
                    }
                    if swept.changed() {
                        tracing::info!(?swept, "action sweep");
                    } else if swept.deferred > 0 {
                        tracing::debug!(?swept, "action sweep");
                    }
                }
                Ok(Ok(None)) => failures = 0,
                Err(e) => {
                    failures = failures.saturating_add(1);
                    count_error();
                    tracing::error!(error = %e, failures, "an action sweep panicked or was stopped: the next pass runs");
                }
                Ok(Err(e)) => {
                    failures = failures.saturating_add(1);
                    count_error();
                    tracing::error!(error = %format!("{e:#}"), failures, "an action sweep failed");
                }
            }
        }
    });
}

/// How long to wait before the next pass, after `failures` in a row.
pub fn wait(secs: u64, failures: u32) -> Duration {
    let backed = secs.saturating_mul(1u64 << failures.min(16));
    Duration::from_secs(backed.min(MAX_BACKOFF_SECS.max(secs)))
}

/// What a pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Swept {
    /// Intents settled from their plan run.
    pub settled: u64,
    /// Executed intents moved on their apply run.
    pub moved: u64,
    /// Runs called off.
    pub called_off: u64,
    /// Runs to call off that are `pending`, which a cancel does not stop:
    /// asked again next pass (at error once pending past
    /// [`PENDING_LOUD_AFTER`], and then counted in `errors` instead).
    pub deferred: u64,
    /// Plans dropped by retention.
    pub dropped: u64,
    /// Runs to call off `pending` past [`PENDING_LOUD_AFTER`] (logged at
    /// error, and counted here rather than in `errors`).
    pub stuck: u64,
    /// Recovery runs made.
    pub recoveries: u64,
    /// Intents and runs it could not settle or call off (logged).
    pub errors: u64,
    /// Of `errors`, those of intents that have failed
    /// [`UNSETTLEABLE_AFTER`] passes running: counted, said, and left out of
    /// whether the pass succeeded, so one poison row does not hide an outage
    /// behind a `last_success` stale for good.
    pub unsettleable: u64,
    /// Of `errors`, those of runs whose cancel has failed
    /// [`CANCEL_TRIES_LOUD`] passes running: left out of whether the pass
    /// succeeded, as the unsettleable intents are.
    pub cancel_stuck: u64,
    /// Intents it read that waited, quietly (nothing to settle yet, and no
    /// error).
    pub quiet: u64,
    /// Runs to call off that had ended meanwhile.
    pub ended: u64,
    /// Whether it stopped short of what it read, its budget spent
    /// ([`PASS_BUDGET`], [`CALL_OFF_BUDGET`]): the rest is the next pass's.
    pub cut_short: bool,
}

impl Swept {
    /// A success, for `last_success`: all it read done, and no error, or
    /// errors all of intents counted unsettleable and of runs whose cancel
    /// keeps failing while at least one unit of the same pass did not err
    /// (a settle, a move, a recovery run made, a quiet wait, a run called off,
    /// ended, deferred or stuck). So one poison row does not hold
    /// `last_success` back, but a pass where every unit failed (an outage,
    /// which fails the poison rows with the rest) is no success whatever they
    /// are. A pass with nothing to do and no error is one.
    pub fn succeeded(&self) -> bool {
        if self.cut_short {
            return false;
        }
        if self.errors == 0 {
            return true;
        }
        self.errors <= self.unsettleable + self.cancel_stuck && self.units_without_error() > 0
    }

    /// The units of the pass that did not err.
    fn units_without_error(&self) -> u64 {
        self.settled
            + self.moved
            + self.recoveries
            + self.quiet
            + self.called_off
            + self.ended
            + self.deferred
            + self.stuck
    }

    /// Whether the pass did anything worth an info line: runs it deferred
    /// (still `pending`), intents that waited and runs that had ended alone
    /// are not, or each pass would say them.
    fn changed(&self) -> bool {
        *self
            != Swept {
                deferred: self.deferred,
                quiet: self.quiet,
                ended: self.ended,
                ..Swept::default()
            }
    }
}

/// Read how many targets have more than one open intent into the gauge:
/// once a pass, one read; said at error while any does. One that fails is
/// said, and the gauge keeps its last reading.
async fn note_targets_shared(state: &AppState, workflow: Option<&str>) {
    match unit(
        "reading the targets with more than one open intent",
        dagron_core::db::targets_shared(&state.write_pool, workflow),
    )
    .await
    {
        Ok(shared) => {
            METRICS
                .targets_shared
                .store(shared.len() as u64, Ordering::Relaxed);
            if !shared.is_empty() {
                tracing::error!(?shared, "targets with more than one open action intent (from a cap above one before the upgrade): their recovery and their execute wait until each has one; withdraw the others, or let them finish (docs/UPGRADING.md)");
            }
        }
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "the targets with more than one open intent could not be read");
        }
    }
}

/// Read how many intents are `recovering`, and how long the oldest has
/// been, into the gauges: once a pass, one read. One that fails is said,
/// and the gauges keep their last reading.
async fn note_recovering(state: &AppState, workflow: Option<&str>) {
    match unit(
        "reading the recovering intents' count",
        dagron_core::db::recovering_now(&state.write_pool, workflow),
    )
    .await
    {
        Ok((count, oldest)) => {
            let secs = recovering_secs(oldest.as_deref(), chrono::Utc::now());
            METRICS
                .intents_recovering
                .store(u64::try_from(count).unwrap_or(0), Ordering::Relaxed);
            METRICS
                .recovering_oldest_secs
                .store(secs.unwrap_or(NONE_RECOVERING), Ordering::Relaxed);
        }
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "the recovering intents could not be counted: the gauges keep their last reading");
        }
    }
}

/// `recovering_oldest_secs` where none is recovering (shown `null`).
const NONE_RECOVERING: u64 = u64::MAX;

/// The age shown for a `recovering` intent whose time does not read: ten
/// years, in seconds, so it alerts, and stays exact in a JSON number (well
/// under 2^53).
pub const UNREADABLE_AGE_SECS: u64 = 10 * 365 * 24 * 3600;
const _: () = assert!(UNREADABLE_AGE_SECS < (1 << 53));

/// How long, in seconds, since `oldest` (an intent's `updated_at`) at
/// `now`: `None` where there is none; a time ahead of `now` is `0`, and
/// one that does not read is [`UNREADABLE_AGE_SECS`].
pub fn recovering_secs(oldest: Option<&str>, now: chrono::DateTime<chrono::Utc>) -> Option<u64> {
    let oldest = oldest?;
    Some(match chrono::DateTime::parse_from_rfc3339(oldest) {
        Ok(t) => u64::try_from((now - t.with_timezone(&chrono::Utc)).num_seconds()).unwrap_or(0),
        Err(_) => UNREADABLE_AGE_SECS,
    })
}

/// One pass: `None` where another replica holds the sweeper's lock, and
/// this one skips. With `retain`, the plan retention runs in it too.
pub async fn pass(
    state: &AppState,
    settings: Settings,
    retain: bool,
) -> anyhow::Result<Option<Swept>> {
    pass_of(state, settings, retain, None).await
}

/// [`pass`], over the intents of `workflow` alone where given (a live
/// test's own: [`sweep`]).
pub async fn pass_of(
    state: &AppState,
    settings: Settings,
    retain: bool,
    workflow: Option<&str>,
) -> anyhow::Result<Option<Swept>> {
    let mut lock = LockConn::begin(state).await?;
    let held = match lock.try_lock().await {
        Ok(held) => held,
        Err(e) => {
            lock.end().await;
            return Err(e);
        }
    };
    if !held {
        lock.end().await;
        METRICS.skipped.fetch_add(1, Ordering::Relaxed);
        return Ok(None);
    }
    let retention_days = if retain { settings.retention_days } else { 0 };
    let swept = sweep_held(state, retention_days, workflow, lock.conn(), Limits::PASS).await;
    // The lock is let go with the transaction, whatever the pass came to
    // (a rollback that fails or hangs is said, and its connection closed:
    // the session's end lets the lock go all the same); the pass's work
    // stands.
    lock.end().await;
    // A pass that held the lock has passed, whatever it came to.
    let now = chrono::Utc::now().timestamp().max(1) as u64;
    METRICS.last_pass.store(now, Ordering::Relaxed);
    let swept = swept?;
    note_recovering(state, workflow).await;
    note_targets_shared(state, workflow).await;
    METRICS
        .runs_pending_stuck
        .store(swept.stuck, Ordering::Relaxed);
    METRICS
        .intents_unsettleable
        .store(unsettleable_now(), Ordering::Relaxed);
    METRICS
        .runs_cancel_failing
        .store(cancel_failing_now(), Ordering::Relaxed);
    METRICS.passes.fetch_add(1, Ordering::Relaxed);
    // A success is a pass with no error that did all it read: one where
    // every intent failed, or that ran out of its budget, is not.
    if swept.succeeded() {
        METRICS.last_success.store(now, Ordering::Relaxed);
    }
    Ok(Some(swept))
}

/// The pass's work, without its lock: what a test runs twice at once to
/// show the lock is not what keeps it right. An `Err` where a list of what
/// to look at could not be read. The retention runs where `retention_days`
/// is not `0`. The tests' alone: a pass is [`pass`].
#[cfg(test)]
pub async fn sweep(
    state: &AppState,
    retention_days: u32,
    workflow: Option<&str>,
) -> anyhow::Result<Swept> {
    sweep_held(state, retention_days, workflow, None, Limits::PASS).await
}

/// [`sweep`], with the intents' budget `budget`: what a test needs to show
/// that a pass stops once it is spent, and leaves the rest to the next.
#[cfg(test)]
pub async fn sweep_within(
    state: &AppState,
    workflow: Option<&str>,
    budget: Duration,
) -> anyhow::Result<Swept> {
    let limits = Limits {
        intents_budget: budget,
        ..Limits::PASS
    };
    sweep_held(state, 0, workflow, None, limits).await
}

/// [`sweep`], calling off at most `limit` runs a pass: what a test needs
/// to show that runs which stay stuck do not hold off one behind them.
#[cfg(test)]
pub async fn sweep_calling_off(
    state: &AppState,
    workflow: Option<&str>,
    limit: i64,
) -> anyhow::Result<Swept> {
    let limits = Limits {
        call_off: limit,
        ..Limits::PASS
    };
    sweep_held(state, 0, workflow, None, limits).await
}

/// [`sweep`], settling at most `units` intents: what a test needs to show
/// that each kind has its turn.
#[cfg(test)]
pub async fn sweep_units(
    state: &AppState,
    workflow: Option<&str>,
    units: usize,
) -> anyhow::Result<Swept> {
    let limits = Limits {
        units,
        ..Limits::PASS
    };
    sweep_held(state, 0, workflow, None, limits).await
}

/// The intent ids of each kind, one of each in turn (the first of every
/// kind, then the second, …), each kind in its own order.
pub fn interleave<const N: usize>(kinds: [Vec<String>; N]) -> Vec<String> {
    let mut iters: Vec<_> = kinds.into_iter().map(Vec::into_iter).collect();
    let mut out = Vec::new();
    loop {
        let before = out.len();
        for it in &mut iters {
            out.extend(it.next());
        }
        if out.len() == before {
            return out;
        }
    }
}

/// How much one pass takes on.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// The most runs it reads to call off.
    call_off: i64,
    /// How long its intents may take, all told.
    intents_budget: Duration,
    /// The most intents it settles (a test's lever; a pass's is its reads).
    units: usize,
}

impl Limits {
    const PASS: Limits = Limits {
        call_off: PASS_LIMIT,
        intents_budget: PASS_BUDGET,
        units: usize::MAX,
    };
}

/// Where the next pass reads the runs to call off from, by the workflow it
/// sweeps (`None`, every one, as the sweeper does; a live test sweeps its
/// own): after the last run the pass before read, where it read a full
/// batch; from the start otherwise. So runs whose cancel keeps failing, or
/// that stay `pending`, take their turn and do not hold off the ones
/// behind them, and each is tried again once the reading comes round.
static CALL_OFF_FROM: Mutex<Option<HashMap<Option<String>, String>>> = Mutex::new(None);

fn call_off_from(workflow: Option<&str>) -> Option<String> {
    let from = CALL_OFF_FROM.lock().unwrap_or_else(|e| e.into_inner());
    from.as_ref()?.get(&workflow.map(str::to_string)).cloned()
}

fn set_call_off_from(workflow: Option<&str>, next: Option<String>) {
    let mut from = CALL_OFF_FROM.lock().unwrap_or_else(|e| e.into_inner());
    let from = from.get_or_insert_with(HashMap::new);
    let key = workflow.map(str::to_string);
    match next {
        Some(next) => from.insert(key, next),
        None => from.remove(&key),
    };
}

/// `SELECT 1` on the lock's transaction, between two units of a pass: it
/// keeps the transaction active, so an `idle_in_transaction_session_timeout`
/// above one unit (its reads and its bounded write) never ends it, and the
/// lock with it, mid-pass. A
/// keepalive that fails ends the pass: the lock may be gone.
async fn keepalive(lock: &mut Option<&mut sqlx::PgConnection>) -> anyhow::Result<()> {
    if let Some(conn) = lock.as_deref_mut() {
        tokio::time::timeout(LOCK_IO_TIMEOUT, sqlx::query("SELECT 1").execute(conn))
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "the sweeper's lock connection did not answer in {}s: the pass ends",
                    LOCK_IO_TIMEOUT.as_secs()
                )
            })??;
    }
    Ok(())
}

/// The longest any statement on the lock's connection may take (its
/// `BEGIN`, the lock's ask, a keepalive, the `ROLLBACK`): past it, the
/// pass ends, and the connection is closed, never handed back to the pool.
pub const LOCK_IO_TIMEOUT: Duration = Duration::from_secs(10);

/// The connection a pass holds its lock on, in a transaction of its own
/// (`BEGIN` here, never sqlx's, so it can be closed rather than handed
/// back where its `ROLLBACK` does not answer). Closed on drop unless
/// [`LockConn::end`] rolled it back: a pass that panics never hands the
/// pool a connection inside a transaction, or holding the lock.
struct LockConn {
    conn: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
}

impl LockConn {
    async fn begin(state: &AppState) -> anyhow::Result<LockConn> {
        let conn = tokio::time::timeout(LOCK_IO_TIMEOUT, state.write_pool.acquire())
            .await
            .map_err(|_| anyhow::anyhow!("no connection for the sweeper's lock in time"))??;
        let mut lock = LockConn { conn: Some(conn) };
        // Read committed, whatever the session's default: the lock is all
        // this transaction is for.
        let began = lock
            .io(sqlx::query("BEGIN ISOLATION LEVEL READ COMMITTED"))
            .await;
        if let Err(e) = began {
            lock.end().await;
            return Err(e);
        }
        Ok(lock)
    }

    /// `pg_try_advisory_xact_lock` of the sweeper's key, within
    /// [`LOCK_IO_TIMEOUT`].
    async fn try_lock(&mut self) -> anyhow::Result<bool> {
        let conn = self.conn.as_deref_mut().expect("held until end");
        let asked = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1::int4, $2::int4)")
            .bind(SWEEPER_LOCK.0)
            .bind(SWEEPER_LOCK.1)
            .fetch_one(conn);
        Ok(tokio::time::timeout(LOCK_IO_TIMEOUT, asked)
            .await
            .map_err(|_| anyhow::anyhow!("the sweeper's lock was not answered in time"))??)
    }

    async fn io(
        &mut self,
        q: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> anyhow::Result<()> {
        let conn = self.conn.as_deref_mut().expect("held until end");
        tokio::time::timeout(LOCK_IO_TIMEOUT, q.execute(conn))
            .await
            .map_err(|_| {
                anyhow::anyhow!("the sweeper's lock connection did not answer in time")
            })??;
        Ok(())
    }

    fn conn(&mut self) -> Option<&mut sqlx::PgConnection> {
        self.conn.as_deref_mut()
    }

    /// Roll the transaction back, the lock with it, and hand the connection
    /// back; where that fails or does not answer in [`LOCK_IO_TIMEOUT`],
    /// said, and the connection closed instead (the session's end lets the
    /// lock go).
    async fn end(mut self) {
        if let Err(e) = self.io(sqlx::query("ROLLBACK")).await {
            tracing::warn!(error = %format!("{e:#}"), "the action sweeper's lock transaction could not be rolled back: its connection is closed");
            return; // dropped: closed (Drop), never handed back
        }
        // Rolled back: handed back to the pool.
        drop(self.conn.take());
    }
}

impl Drop for LockConn {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            // Not rolled back: closed, never handed back to the pool.
            drop(conn.detach());
        }
    }
}

/// The read `f` (a list of what to look at, a count), given
/// [`READ_PHASE`]: one that takes longer is an error. Never a write.
async fn unit<T>(
    what: &str,
    f: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(READ_PHASE, f)
        .await
        .map_err(|_| anyhow::anyhow!("{what} took past {}s", READ_PHASE.as_secs()))?
}

async fn sweep_held(
    state: &AppState,
    retention_days: u32,
    workflow: Option<&str>,
    mut lock: Option<&mut sqlx::PgConnection>,
    limits: Limits,
) -> anyhow::Result<Swept> {
    let pool = &state.write_pool;
    let mut swept = Swept::default();
    let started = Instant::now();
    let now = intents::stamp(chrono::Utc::now());
    let proposed = unit(
        "reading the intents to settle",
        dagron_core::db::intents_to_settle(pool, &now, PASS_LIMIT, workflow),
    )
    .await?;
    keepalive(&mut lock).await?;
    let executed = unit(
        "reading the executed intents",
        dagron_core::db::executed_to_settle(pool, PASS_LIMIT, workflow),
    )
    .await?;
    keepalive(&mut lock).await?;
    let unexecuted = unit(
        "reading the expired intents never executed",
        dagron_core::db::expired_unexecuted(pool, &now, PASS_LIMIT, workflow),
    )
    .await?;
    keepalive(&mut lock).await?;
    let recovering = unit(
        "reading the recovering intents",
        dagron_core::db::recovering_to_settle(pool, PASS_LIMIT, workflow),
    )
    .await?;
    // Each kind in turn, one of each a round, so a slow backlog of one
    // kind never holds the others off past the budget.
    let kinds = [proposed, executed, unexecuted, recovering];
    // Every kind that has an intent gets one unit each pass, whatever the
    // budget: the first round of the interleaving.
    let first_round = kinds.iter().filter(|k| !k.is_empty()).count();
    let order = interleave(kinds);
    let read = order.len();
    for (n, id) in order.iter().enumerate() {
        // The pass's budget for its intents spent (past the first round): the
        // rest is the next pass's, which reads them first (the least lately
        // tried, and these were not tried).
        let spent = n >= first_round && started.elapsed() >= limits.intents_budget;
        if spent || n >= limits.units {
            swept.cut_short = true;
            tracing::warn!(
                left = read - n,
                budget_secs = limits.intents_budget.as_secs(),
                "an action sweep spent its budget for intents: the rest are the next pass's"
            );
            break;
        }
        keepalive(&mut lock).await?;
        let mut owed = None;
        // No timer of the sweeper's over the unit as a whole: its reads are
        // timed inside it, its write bounded in the database and waited on
        // for WRITE_WAIT at most (settle_owing).
        let mut errored = false;
        let waits = match settle_owing(state, id).await {
            Ok((Settled::Plan, o)) => {
                swept.settled += 1;
                owed = o;
                false
            }
            Ok((Settled::Moved, o)) => {
                swept.moved += 1;
                owed = o;
                false
            }
            Ok((Settled::Recovery, o)) => {
                swept.recoveries += 1;
                owed = o;
                false
            }
            Ok((Settled::Nothing, _)) => {
                swept.quiet += 1;
                true
            }
            Err(e) => {
                swept.errors += 1;
                count_error();
                errored = true;
                let error = format!("{e:#}");
                let failed = if e.is::<NeedsHuman>() {
                    intent_needs_human(id)
                } else {
                    intent_failed(id, true)
                };
                if failed >= UNSETTLEABLE_AFTER {
                    swept.unsettleable += 1;
                    tracing::error!(intent = %id, passes = failed, error, "an action intent cannot be settled: it has failed every pass for {failed} passes running, and is counted in dagron_action_intents_unsettleable");
                } else {
                    tracing::error!(intent = %id, error, "an action intent could not be swept");
                }
                true
            }
        };
        // Settled, or waiting: not a failure, so its run of failures ends.
        if !errored {
            intent_failed(id, false);
        }
        // A change committed: its audit row is in its transaction; the copy
        // to the central sink (enterprise) goes after, best effort.
        forward(owed);
        // One that waits, failed or took past its time is stamped as tried
        // (at most every STAMP_EVERY): the next pass reads the least lately
        // tried first, so one that keeps failing does not hold a newer one
        // off. One settled has moved on, and needs no stamp.
        if waits {
            keepalive(&mut lock).await?;
            let since =
                chrono::Utc::now() - chrono::TimeDelta::from_std(STAMP_EVERY).unwrap_or_default();
            // A write: bounded in the database, waited on for WRITE_WAIT.
            if let Err(e) = write_within!(pool, WRITE_WAIT, "stamping an intent as tried", |c| {
                dagron_core::db::note_swept(c, id, &intents::stamp(since), Some(WRITE_BOUND))
            }) {
                tracing::warn!(intent = %id, error = %format!("{e:#}"), "an action intent could not be stamped as tried");
            }
        }
    }
    keepalive(&mut lock).await?;
    // Read in turn: from where the last pass stopped, round to the start.
    let from = call_off_from(workflow);
    let mut runs = unit(
        "reading the runs to call off",
        dagron_core::db::runs_to_call_off(pool, limits.call_off, workflow, from.as_deref()),
    )
    .await?;
    if runs.is_empty() && from.is_some() {
        keepalive(&mut lock).await?;
        runs = unit(
            "reading the runs to call off",
            dagron_core::db::runs_to_call_off(pool, limits.call_off, workflow, None),
        )
        .await?;
    }
    let full = i64::try_from(runs.len()).unwrap_or(i64::MAX) >= limits.call_off;
    // Where the next pass reads from: after the last run this one reads
    // to, where it read a full batch or stopped short; the start otherwise.
    let mut next_from = runs.last().filter(|_| full).map(|r| r.run_id.clone());
    // The call-off's own budget, whatever the intents took: it always has
    // its turn.
    let calling = Instant::now();
    let mut last_tried: Option<String> = None;
    for run in runs {
        if calling.elapsed() >= CALL_OFF_BUDGET {
            swept.cut_short = true;
            next_from = last_tried.clone();
            tracing::warn!(
                budget_secs = CALL_OFF_BUDGET.as_secs(),
                "an action sweep spent its budget for calling runs off: the rest are the next \
                 pass's"
            );
            break;
        }
        // The lock gone mid-loop: the pass ends, and the next reads on
        // after the last run this one tried.
        if let Err(e) = keepalive(&mut lock).await {
            if let Some(tried) = &last_tried {
                set_call_off_from(workflow, Some(tried.clone()));
            }
            return Err(e);
        }
        last_tried = Some(run.run_id.clone());
        // The cancel: bounded in the database, waited on for WRITE_WAIT.
        let called = call_off(state, &run).await;
        match called {
            CallOff::Cancelled { first } => {
                swept.called_off += 1;
                // Its audit row was in the cancel's transaction, where this
                // call asked the stop: then its forward, once.
                if first {
                    forward(Some(Owed {
                        method: "CANCEL",
                        path: cancel_path(&run),
                    }));
                }
            }
            CallOff::Ended => swept.ended += 1,
            CallOff::Deferred => swept.deferred += 1,
            CallOff::Stuck => swept.stuck += 1,
            CallOff::Failed { tries } => {
                swept.errors += 1;
                if tries >= CANCEL_TRIES_LOUD {
                    swept.cancel_stuck += 1;
                }
            }
        }
    }
    set_call_off_from(workflow, next_from);
    if retention_days > 0 {
        keepalive(&mut lock).await?;
        let cutoff =
            intents::stamp(chrono::Utc::now() - chrono::TimeDelta::days(i64::from(retention_days)));
        // A write: bounded in the database, waited on for RETENTION_WAIT.
        match write_within!(pool, RETENTION_WAIT, "the plan retention", |c| {
            dagron_core::db::drop_retained_plans(
                c,
                &cutoff,
                RETENTION_BATCH,
                workflow,
                Some(RETENTION_BOUND),
            )
        }) {
            Ok(dropped) => swept.dropped = dropped,
            Err(e) => {
                swept.errors += 1;
                count_error();
                tracing::error!(error = %format!("{e:#}"), "the plan retention failed: the next hour's pass tries again");
            }
        }
        if swept.dropped > 0 {
            tracing::info!(
                dropped = swept.dropped,
                retention_days,
                "the plans of action intents final past their retention were dropped (their \
                 digests kept)"
            );
        }
    }
    Ok(swept)
}

/// What [`settle_intent`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// Settled from its plan run (planned and decided, or refused), or
    /// refused for its plan's time, decided and never executed.
    Plan,
    /// Moved on its apply run, or its recovery run.
    Moved,
    /// Its recovery run made.
    Recovery,
    /// Nothing: it waits, it moved on meanwhile, or it is in no state the
    /// sweeper settles.
    Nothing,
}

/// Settle the intent `id`, as a pass does: from its plan run where it is
/// `proposed`, from its apply run where it is at its gate, applying or
/// verifying; refused `plan_expired` where it was decided and never
/// executed and its plan's time passed; nothing otherwise.
/// The tests' alone: a pass settles by [`settle_owing`], its audit row
/// written outside the intent's unit.
#[cfg(test)]
pub async fn settle_intent(state: &AppState, id: &str) -> anyhow::Result<Settled> {
    let (settled, owed) = settle_owing(state, id).await?;
    forward(owed);
    Ok(settled)
}

/// The audit of a change the sweeper committed. Its `audit_log` row (the
/// enterprise build's) is written in the change's own transaction
/// ([`audit_row`]), so every committed move is audited and none rolled back
/// is, whatever becomes of the pass; this is what is left after the commit:
/// the copy to the central audit sink, best effort (a failed one is logged
/// there, and not sent again: the local row is the record).
#[derive(Debug)]
struct Owed {
    method: &'static str,
    path: String,
}

impl Owed {
    /// `SETTLE` on the intent.
    fn settle(row: &IntentRow) -> Owed {
        Owed {
            method: "SETTLE",
            path: format!("/api/actions/intents/{}", row.id),
        }
    }
}

/// What settling an intent did, and the audit it owes the central sink.
type Owing = (Settled, Option<Owed>);

/// Send the audit of a committed change to the central sink (enterprise),
/// where one is.
fn forward(owed: Option<Owed>) {
    #[cfg(feature = "enterprise")]
    {
        if let Some(owed) = owed {
            crate::routes::audit::forward_audit(SWEEPER, owed.method, &owed.path, 200);
        }
    }
    #[cfg(not(feature = "enterprise"))]
    let _ = owed;
}

/// The `audit_log` row of the sweeper's `method` on `path`, for the
/// change's own transaction: the enterprise build's; none in the build that
/// keeps no audit trail (its audit is the `tracing` line, after the commit).
fn audit_row(method: &str, path: &str) -> Option<dagron_core::db::AuditRow> {
    #[cfg(feature = "enterprise")]
    return Some(crate::routes::audit::audit_row_of(
        SWEEPER, method, path, 200,
    ));
    #[cfg(not(feature = "enterprise"))]
    {
        let _ = (method, path);
        None
    }
}

/// The path a cancel of `run` is audited on.
fn cancel_path(run: &dagron_core::db::RunToCallOff) -> String {
    format!(
        "/api/actions/intents/{}/{}/{}",
        run.intent_id, run.which, run.run_id
    )
}

/// [`settle_intent`], the forward of its audit to the central sink owed
/// rather than sent (its audit row is in its move's transaction).
///
/// A unit in two parts. Every read (the intent's row, its run, the store,
/// a record) in one phase, given [`READ_PHASE`]: past it, an error, and
/// nothing written. Then the decision, and the write: bounded in the
/// database ([`WRITE_BOUND`], each statement and lock wait), and waited on
/// for [`WRITE_WAIT`] as a whole, past the worst a server that answers can
/// take. So a write is never cut while the server is answering, and a move
/// that commits is counted and forwarded; a server that stops answering is
/// given up on after [`WRITE_WAIT`], its outcome unknown, and the next
/// pass reads the intent again (every move is made under its row lock from
/// the state it was read in, so one that did commit is not made twice).
async fn settle_owing(state: &AppState, id: &str) -> anyhow::Result<Owing> {
    let now = chrono::Utc::now();
    let gathered = read_phase(gather(state, id, now)).await?;
    match gathered {
        Gathered::Nothing => Ok((Settled::Nothing, None)),
        Gathered::Proposed(row, run) => settle_proposed(state, &row, run, now).await,
        Gathered::Executed(row, run) => settle_executed(state, &row, run, now).await,
        Gathered::ExecutedCorrupt(row) => settle_corrupt(state, &row).await,
        Gathered::Unexecuted(row, st) => settle_unexecuted(state, &row, st).await,
        Gathered::Recovering(row, read) => settle_recovering(state, &row, read, now).await,
    }
}

/// What a unit read of an intent, for its decision.
enum Gathered {
    /// Gone, or in no state the sweeper settles.
    Nothing,
    /// `proposed`, and what its plan run left (`None`: the run is gone).
    Proposed(IntentRow, Option<PlanRunFound>),
    /// At its gate, applying or verifying, and what its apply run left.
    Executed(IntentRow, Option<intents::ApplyRunFound>),
    /// Decided and never executed.
    Unexecuted(IntentRow, IntentState),
    /// At its gate, applying or verifying with no apply run: a record that
    /// cannot be, ended `recovering` rather than failing every pass.
    ExecutedCorrupt(IntentRow),
    /// `recovering`, and what its recovery needs ([`gather_recovering`]).
    Recovering(IntentRow, RecoverRead),
}

/// What a `recovering` intent's unit read, for its decision.
enum RecoverRead {
    /// Its recovery run made: what it left (`None`: the run is gone).
    Run(Option<intents::RecoverRunFound>),
    /// No recovery run can be made, ever (the action workflow it was
    /// proposed under is gone, or no longer valid; or its run does not
    /// build): its apply run as it was read, and why.
    Uncompilable(Option<intents::ApplyRunFound>, String),
    /// A recovery run to make: compiled, and admitted now.
    Make(Box<(dagron_core::action::CompiledRun, dagron_core::dag::DagGraph)>),
    /// One this dagron's caps refuse now ([`recovery_refusal_passes`]): the
    /// next pass tries again.
    NotNow,
    /// The apply run's tasks not all confirmed stopped (a stop its engine
    /// could not confirm, or a task still held): its work may still be
    /// writing, so no recovery run is made yet. When the run ended, and the
    /// tasks.
    NotStopped(Option<String>, dagron_core::db::RunStopped),
    /// A human's, never a quarantine: one the datastore, or a service, has
    /// refused for [`RECOVERY_WAIT_LOUD`] passes running (a 500 or 503 each),
    /// or whose action workflow this dagron's checks refuse now (a setting
    /// changed since it was proposed), whose run's admission is refused
    /// other than for a cap or an outage (a 403, 404 or 409), or whose
    /// target has another open intent. Why.
    RefusedTooLong(String),
    /// A human's too: the recovery run's admission refused for
    /// [`RECOVERY_WAIT_LOUD`] passes running (a 500 or 503 each), its streak
    /// kept. Why.
    RefusedAtAdmission(String),
    /// Nothing to recover from (no apply run or plan, a record that cannot
    /// be; or inputs that do not read): ended `rollback_failed`, its target
    /// quarantined, failing closed; an admin's clear is the way out. Why.
    Corrupt(String),
}

/// After how many passes running a recovery run refused by the datastore or
/// a service (a 500 or a 503; a cap's 429 waits on) is a human's to look
/// at ([`NeedsHuman`]).
pub const RECOVERY_WAIT_LOUD: u32 = 10;

/// How long after its apply run ended an intent waits for that run's stop
/// to be confirmed before it is a human's to look at ([`NeedsHuman`]); it is
/// never recovered while the stop is not confirmed.
pub const STOP_UNCONFIRMED_LOUD: Duration = Duration::from_secs(10 * 60);

/// Whether a refusal of a recovery run's admission
/// (`control::build_compiled_admitted`) passes, so the next pass tries
/// again: the in-flight caps on runs and tasks, a team's cap, the expansion
/// past the room they leave (all `429`), and a count of what is in flight
/// that could not be made (`500`, the datastore's) or a service away
/// (`503`). A licence's cap and `max_active_runs` (the target's key) are
/// asked by the write that makes the run, and wait there. Any other refusal
/// (a parameter its rules refuse, `400`) is for good.
fn recovery_refusal_passes(code: axum::http::StatusCode) -> bool {
    use axum::http::StatusCode;
    matches!(
        code,
        StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::SERVICE_UNAVAILABLE
    )
}

/// Every read of a `recovering` intent's unit: its recovery run and its
/// verdict where it has one; else the workflow it was proposed under, the
/// recovery run compiled from it and admitted (or the apply run, where none
/// can be compiled).
async fn gather_recovering(state: &AppState, row: &IntentRow) -> anyhow::Result<RecoverRead> {
    let pool = &state.write_pool;
    if let Some(run_id) = row.recover_run_id.as_deref() {
        let status = dagron_core::db::apply_run_status(pool, run_id).await?;
        return Ok(RecoverRead::Run(match status {
            Some(s) => {
                let verdict = if intents::run_ended(&s.status).is_some() {
                    let at = ArtifactKey::new(
                        run_id.to_string(),
                        intents::RECOVER_TASK.to_string(),
                        intents::RECOVER_FILE.to_string(),
                    );
                    Some(read_store(state, &at, intents::RECORD_MAX_BYTES, &row.id).await)
                } else {
                    None
                };
                Some(intents::RecoverRunFound {
                    status: s.status,
                    finished_at: s.finished_at,
                    tasks: s.tasks,
                    verdict,
                })
            }
            None => None,
        }));
    }
    let (Some(apply), Some(digest)) = (row.apply_run_id.as_deref(), row.plan_digest.as_deref())
    else {
        return Ok(RecoverRead::Corrupt(
            "intent_corrupt: no apply run or plan to recover from".to_string(),
        ));
    };
    // No recovery run while its target has another open intent (left from a
    // cap above one): that intent's run could write it beside this one. A
    // human's, never a quarantine; the rest of the sweep goes on.
    let open = dagron_core::db::open_intents_on(pool, &row.target).await?;
    if open.len() > 1 {
        return Ok(RecoverRead::RefusedTooLong(format!(
            "target {} has more than one open intent ({open:?}): no recovery run is made until \
             the others end (withdraw them where they may be, or let them finish)",
            row.target
        )));
    }
    // No recovery while the apply run's work may still be going: every task
    // of it confirmed stopped first (none its engine's stop left unconfirmed,
    // none still held).
    let stopped = dagron_core::db::apply_run_stopped(pool, apply).await?;
    if !stopped.all_stopped() {
        let ended = dagron_core::db::apply_run_status(pool, apply)
            .await?
            .and_then(|r| r.finished_at);
        return Ok(RecoverRead::NotStopped(ended, stopped));
    }
    let wf = match workflow_as_proposed(state, row).await? {
        AsProposed::Workflow(wf) => wf,
        // There, as proposed, and refused by this dagron's checks now (its
        // allowed service accounts changed, say): a setting to put right,
        // not a target to quarantine. A human's; recovered once it passes.
        AsProposed::Refused(why) => {
            return Ok(RecoverRead::RefusedTooLong(format!(
                "the action workflow it was proposed under no longer passes this dagron's \
                 checks, so no recovery run is compiled until it does (put the setting right, \
                 or save the workflow again): {why}"
            )))
        }
        AsProposed::Gone => {
            let run = dagron_core::db::apply_run_status(pool, apply).await?;
            return Ok(RecoverRead::Uncompilable(
                run,
                "no recovery run could be compiled: the action workflow the intent was \
                 proposed under is gone (its version, or that version's spec as proposed)"
                    .to_string(),
            ));
        }
    };
    let compiled = match wf.recover_run() {
        Ok(c) => c,
        Err(e) => {
            let run = dagron_core::db::apply_run_status(pool, apply).await?;
            return Ok(RecoverRead::Uncompilable(
                run,
                format!("no recovery run could be compiled from the action workflow: {e:#}"),
            ));
        }
    };
    let Ok(mut params) =
        serde_json::from_str::<std::collections::BTreeMap<String, String>>(&row.inputs)
    else {
        return Ok(RecoverRead::Corrupt(
            "intent_corrupt: its inputs do not read".to_string(),
        ));
    };
    let a = |k: &str, v: &str| (k.to_string(), v.to_string());
    params.extend([
        a(dagron_core::action::INTENT_PARAM, &row.id),
        a(dagron_core::action::PLAN_RUN_PARAM, &row.plan_run_id),
        a(dagron_core::action::PLAN_DIGEST_PARAM, digest),
        a(dagron_core::action::APPLY_RUN_PARAM, apply),
    ]);
    // Built once with no room asked of it: one that does not build (a
    // parameter its rules refuse, a graph that does not hold) never will,
    // so a refusal of the admission below is one of a cap, and passes.
    if let Err(e) =
        dagron_core::dag::DagGraph::from_compiled_yaml_with_params_within(&compiled, &params, None)
    {
        let run = dagron_core::db::apply_run_status(pool, apply).await?;
        return Ok(RecoverRead::Uncompilable(
            run,
            format!("the recovery run was refused for good: {e:#}"),
        ));
    }
    Ok(
        match admit_recovery(state, &row.id, &compiled, &params).await {
            Ok(dag) => {
                recovery_waited(&row.id, false);
                recovery_refused_5xx(&row.id, false);
                RecoverRead::Make(Box::new((compiled, dag)))
            }
            Err((code, why)) if recovery_refusal_passes(code) => {
                // Said at warn the first time an intent waits so, then at
                // debug each pass it still does; a datastore or a service
                // that keeps refusing is a human's after RECOVERY_WAIT_LOUD.
                let waited = recovery_waited(&row.id, true);
                // A streak of the datastore's or a service's refusals alone:
                // a cap's (429) ends it, so waits on a cap never count toward it.
                let refused = recovery_refused_5xx(
                    &row.id,
                    code != axum::http::StatusCode::TOO_MANY_REQUESTS,
                );
                if refused >= RECOVERY_WAIT_LOUD {
                    return Ok(RecoverRead::RefusedAtAdmission(format!(
                        "its recovery run has been refused {refused} passes running ({code}): {why}"
                    )));
                }
                if waited == 1 {
                    tracing::warn!(intent = %row.id, %code, why, "an intent's recovery run could not be made now: the next pass tries again");
                } else {
                    tracing::debug!(intent = %row.id, %code, why, "an intent's recovery run still waits for room");
                }
                RecoverRead::NotNow
            }
            // Any other refusal of its admission (a 403 of a policy, a 404,
            // a 409: a setting changed since it was proposed) is a human's,
            // never a quarantine: the intent stays `recovering`, and is
            // recovered once the setting is put right. Only a run that does
            // not build (above) is refused for good.
            Err((code, why)) => RecoverRead::RefusedTooLong(format!(
                "the recovery run's admission was refused ({code}): {why}; put the setting right"
            )),
        },
    )
}

/// The admission of an intent's recovery run (`id`'s), as any compiled
/// run's ([`crate::routes::control::build_compiled_admitted`]); in tests,
/// a refusal set for it ([`refuse_recovery_admission`]) first.
async fn admit_recovery(
    state: &AppState,
    id: &str,
    compiled: &dagron_core::action::CompiledRun,
    params: &std::collections::BTreeMap<String, String>,
) -> Result<dagron_core::dag::DagGraph, (axum::http::StatusCode, String)> {
    #[cfg(test)]
    {
        let refused = ADMISSION_REFUSED
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find(|(i, _)| i == id)
            .map(|(_, code)| *code);
        if let Some(code) = refused {
            return Err((code, "refused by a test".to_string()));
        }
    }
    #[cfg(not(test))]
    let _ = id;
    crate::routes::control::build_compiled_admitted(state, compiled, params).await
}

/// Recovery runs whose admission a test refuses, by intent.
#[cfg(test)]
static ADMISSION_REFUSED: Mutex<Vec<(String, axum::http::StatusCode)>> = Mutex::new(Vec::new());

/// Refuse the admission of the intent `id`'s recovery run with `code`.
#[cfg(test)]
pub(crate) fn refuse_recovery_admission(id: &str, code: axum::http::StatusCode) {
    ADMISSION_REFUSED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((id.to_string(), code));
}

/// Every read of the unit of the intent `id` (its row, then what its run
/// left, of the store too), at `now`.
async fn gather(
    state: &AppState,
    id: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Gathered> {
    let Some(row) = dagron_core::db::action_intent(&state.write_pool, id).await? else {
        return Ok(Gathered::Nothing);
    };
    Ok(match IntentState::parse(&row.state) {
        Some(IntentState::Proposed) => {
            let run = gather_proposed(state, &row, now).await?;
            Gathered::Proposed(row, run)
        }
        Some(IntentState::AwaitingApproval | IntentState::Applying | IntentState::Verifying)
            if row.apply_run_id.is_none() =>
        {
            Gathered::ExecutedCorrupt(row)
        }
        Some(IntentState::AwaitingApproval | IntentState::Applying | IntentState::Verifying) => {
            let run = gather_executed(state, &row).await?;
            Gathered::Executed(row, run)
        }
        Some(st @ (IntentState::Planned | IntentState::AwaitingExecute)) => {
            Gathered::Unexecuted(row, st)
        }
        Some(IntentState::Recovering) => {
            let read = gather_recovering(state, &row).await;
            // A pass that did not reach the recovery run's admission (made
            // already, waiting on a stop, refused before it: a shared target,
            // a workflow the checks refuse) is no refusal of it: the 5xx
            // streak ends there.
            if !matches!(
                read,
                Ok(RecoverRead::NotNow | RecoverRead::RefusedAtAdmission(_))
            ) {
                recovery_refused_5xx(&row.id, false);
            }
            let read = read?;
            Gathered::Recovering(row, read)
        }
        _ => Gathered::Nothing,
    })
}

/// The intent `row`, decided (`st`: `planned` or `awaiting_execute`) and
/// never executed: refused `plan_expired` once its plan's time
/// has passed (one that does not read has), under its row lock from the
/// state it was read in, with its `action.refused` event and audit line;
/// nothing otherwise. So it ends, and its plan run and plan are let go;
/// its plan run, where it still goes, is called off as a final intent's is.
async fn settle_unexecuted(
    state: &AppState,
    row: &IntentRow,
    st: IntentState,
) -> anyhow::Result<Owing> {
    if !intents::plan_expired(&row.plan_expires_at, chrono::Utc::now()) {
        return Ok((Settled::Nothing, None));
    }
    let r = intents::plan_expired_refusal(&row.plan_expires_at);
    let owed = Owed::settle(row);
    let audit = audit_row(owed.method, &owed.path);
    if !write_within!(state.write_pool, WRITE_WAIT, "refusing an intent", |c| {
        dagron_core::db::refuse_intent_audited(
            c,
            &row.id,
            st,
            &r,
            SWEEPER,
            audit.as_ref(),
            Some(WRITE_BOUND),
        )
    })? {
        return Ok((Settled::Nothing, None));
    }
    tracing::info!(
        target: "dagron::audit",
        intent = %row.id,
        settled_by = SWEEPER,
        outcome = r.code.as_str(),
        was = st.as_str(),
        "an action intent decided and never executed was refused: its plan's time passed"
    );
    Ok((Settled::Plan, Some(owed)))
}

/// What a store read found.
fn found(read: Result<Option<Vec<u8>>, ReadError>) -> Found {
    match read {
        Ok(Some(bytes)) => Found::Bytes(bytes),
        Ok(None) => Found::Absent,
        Err(ReadError::NoStore) => Found::NoStore,
        Err(ReadError::TooLarge) => Found::TooLarge,
        Err(ReadError::Failed) => Found::Failed,
    }
}

/// The `proposed` intent `row`, settled from its plan run where that has
/// ended, is gone, or its plan's time passed. Past its time nothing is read
/// from the store: it is refused `plan_expired` at once, its
/// `detail.waiting_for` only what the run's row tells.
/// What the plan run of the `proposed` intent `row` left, at `now` (its
/// reads, in the unit's read phase).
async fn gather_proposed(
    state: &AppState,
    row: &IntentRow,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Option<PlanRunFound>> {
    let expired = intents::plan_expired(&row.plan_expires_at, now);
    Ok(
        match dagron_core::db::plan_run_status(&state.write_pool, &row.plan_run_id).await? {
            Some(status) => Some(read_plan_run(state, row, status, expired).await),
            None => None,
        },
    )
}

/// The decision on, and the write of, a `proposed` intent from what
/// [`gather_proposed`] read.
async fn settle_proposed(
    state: &AppState,
    row: &IntentRow,
    run: Option<PlanRunFound>,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Owing> {
    let pool = &state.write_pool;
    let step = intents::settle_plan_run(row, run.as_ref(), now);
    let settled = match step {
        PlanStep::Wait(what) => {
            if let Some(run) = &run {
                if intents::notes_ended(
                    &run.status,
                    run.finished_at.as_deref(),
                    row.plan_run_ended_seen_at.as_deref(),
                ) {
                    write_within!(pool, WRITE_WAIT, "noting a run's end", |c| {
                        dagron_core::db::note_run_ended_seen(
                            c,
                            &row.id,
                            IntentRun::Plan,
                            IntentState::Proposed,
                            &intents::stamp(now),
                            Some(WRITE_BOUND),
                        )
                    })?;
                }
            }
            tracing::debug!(intent = %row.id, waiting_for = what, "an action intent waits");
            return Ok((Settled::Nothing, None));
        }
        PlanStep::Settle(settled) => settled,
    };
    let held = run
        .as_ref()
        .map(|r| (r.status.as_str(), r.finished_at.as_deref()));
    let owed = Owed::settle(row);
    let audit = audit_row(owed.method, &owed.path);
    let wrote = write_within!(pool, WRITE_WAIT, "settling an intent", |c| {
        dagron_core::db::settle_plan_audited(
            c,
            row,
            held,
            &settled,
            SWEEPER,
            audit.as_ref(),
            Some(WRITE_BOUND),
        )
    })?;
    let Some(wrote) = wrote else {
        return Ok((Settled::Nothing, None));
    };
    let outcome = match &wrote {
        PlanSettled::Planned { .. } => "decided",
        PlanSettled::Refused(r) => r.code.as_str(),
    };
    tracing::info!(
        target: "dagron::audit",
        intent = %row.id,
        settled_by = SWEEPER,
        outcome,
        "an action intent was settled"
    );
    Ok((Settled::Plan, Some(owed)))
}

/// What the plan run `status` of `row` left, read where it is to be. Past
/// the plan's time (`expired`) the plan is not read, for it is refused
/// `plan_expired` whatever it is; a failed precondition's answers still
/// are (one small read), so that refusal names the precondition.
async fn read_plan_run(
    state: &AppState,
    row: &IntentRow,
    status: dagron_core::db::PlanRunStatus,
    expired: bool,
) -> PlanRunFound {
    let mut reads = intents::plan_run_reads(&status.status, &status.failed);
    reads.plan &= !expired;
    let key = |task: &str, name: &str| {
        ArtifactKey::new(row.plan_run_id.clone(), task.to_string(), name.to_string())
    };
    let mut run = PlanRunFound {
        status: status.status,
        finished_at: status.finished_at,
        failed: status.failed,
        plan_task: status.plan_task,
        ..PlanRunFound::default()
    };
    if reads.checks {
        let at = key(intents::CHECKS_TASK, intents::CHECKS_FILE);
        run.checks = Some(read_store(state, &at, 1024 * 1024, &row.id).await);
    }
    if reads.plan {
        let plan = key(intents::PLAN_TASK, intents::PLAN_FILE);
        let read = read_store(state, &plan, intents::PLAN_MAX_BYTES, &row.id).await;
        // No bytes (not there, past its size, a read that failed, no
        // store): its witnesses are not read, for nothing is held to them,
        // and the plan's own answer is not lost to a stalled read of them.
        let bytes = matches!(read, Found::Bytes(_));
        run.plan = Some(read);
        if bytes {
            let indexed =
                tokio::time::timeout(STORE_READ_TIMEOUT, artifacts::indexed_sha256(state, &plan))
                    .await;
            run.indexed = Some(match indexed {
                Ok(Ok(Some(Some(sha)))) => Indexed::Digest(sha),
                Ok(Ok(Some(None))) => Indexed::Writing,
                Ok(Ok(None)) => Indexed::Absent,
                // Failed, or past its time: waited for, counted as a store
                // read that failed.
                Ok(Err(e)) => {
                    tracing::warn!(intent = %row.id, error = %e, "a plan's index record could not be read");
                    METRICS.store_read_failures.fetch_add(1, Ordering::Relaxed);
                    Indexed::Failed
                }
                Err(_) => {
                    tracing::warn!(intent = %row.id, "a plan's index record took past {}s to read: tried again next pass", STORE_READ_TIMEOUT.as_secs());
                    METRICS.store_read_failures.fetch_add(1, Ordering::Relaxed);
                    Indexed::Failed
                }
            });
            let line = key(intents::PLAN_TASK, intents::PLAN_SHA256_FILE);
            run.step_digest = Some(read_store(state, &line, 1024, &row.id).await);
        }
    }
    run
}

/// A read of the store at `at`, of `cap` bytes at most, given
/// [`STORE_READ_TIMEOUT`]: past it, `Found::Failed` (tried again next
/// pass), said as a warning naming `intent`.
async fn read_store(state: &AppState, at: &ArtifactKey, cap: usize, intent: &str) -> Found {
    let read = match tokio::time::timeout(
        STORE_READ_TIMEOUT,
        artifacts::read_capped(state, at, cap),
    )
    .await
    {
        Ok(read) => found(read),
        Err(_) => {
            tracing::warn!(intent, artifact = ?at, "a read of the artifact store took past {}s: tried again next pass", STORE_READ_TIMEOUT.as_secs());
            Found::Failed
        }
    };
    // A read that failed or took past its time (not one that found
    // nothing): counted, the alert of a store outage holding targets.
    if matches!(read, Found::Failed) {
        METRICS.store_read_failures.fetch_add(1, Ordering::Relaxed);
    }
    read
}

/// An executed intent with no apply run (a record that cannot be): moved
/// to `recovering` under its row lock, its verdict `intent_corrupt`, its
/// event and its audit as any move, rather than failing every pass. Its
/// target stays held, for a human.
async fn settle_corrupt(state: &AppState, row: &IntentRow) -> anyhow::Result<Owing> {
    let reason = format!(
        "intent_corrupt: the intent is {} and has no apply run, so what was applied is not known",
        row.state
    );
    let owed = Owed::settle(row);
    let audit = audit_row(owed.method, &owed.path);
    if !write_within!(
        state.write_pool,
        WRITE_WAIT,
        "moving a corrupt intent to recovering",
        |c| dagron_core::db::recover_corrupt_intent(
            c,
            row,
            &reason,
            SWEEPER,
            audit.as_ref(),
            Some(WRITE_BOUND),
        )
    )? {
        return Ok((Settled::Nothing, None));
    }
    tracing::error!(
        target: "dagron::audit",
        intent = %row.id,
        target_key = %row.target,
        settled_by = SWEEPER,
        reason,
        "an executed action intent with no apply run is recovering: its target is held"
    );
    Ok((Settled::Moved, Some(owed)))
}

/// What the apply run of the executed intent `row` left (its reads, in the
/// unit's read phase).
async fn gather_executed(
    state: &AppState,
    row: &IntentRow,
) -> anyhow::Result<Option<intents::ApplyRunFound>> {
    let Some(run_id) = row.apply_run_id.as_deref() else {
        anyhow::bail!("intent '{}' is {} with no apply run", row.id, row.state);
    };
    let mut run = dagron_core::db::apply_run_status(&state.write_pool, run_id).await?;
    if let Some(run) = &mut run {
        if intents::apply_run_reads_record(&run.status, &run.tasks) {
            let at = ArtifactKey::new(
                run_id.to_string(),
                intents::RECORD_TASK.to_string(),
                intents::RECORD_FILE.to_string(),
            );
            run.record = Some(read_store(state, &at, intents::RECORD_MAX_BYTES, &row.id).await);
        }
    }
    Ok(run)
}

/// The executed intent `row`, moved on what its apply run says (as
/// [`gather_executed`] read it).
async fn settle_executed(
    state: &AppState,
    row: &IntentRow,
    run: Option<intents::ApplyRunFound>,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Owing> {
    let pool = &state.write_pool;
    let Some(run_id) = row.apply_run_id.as_deref() else {
        anyhow::bail!("intent '{}' is {} with no apply run", row.id, row.state);
    };
    let settled = match intents::settle_apply_run(row, run.as_ref(), now) {
        ApplyStep::Wait(what) => {
            let state_now = IntentState::parse(&row.state);
            if let (Some(run), Some(st @ (IntentState::Applying | IntentState::Verifying))) =
                (&run, state_now)
            {
                if intents::notes_ended(
                    &run.status,
                    run.finished_at.as_deref(),
                    row.apply_run_ended_seen_at.as_deref(),
                ) {
                    write_within!(pool, WRITE_WAIT, "noting a run's end", |c| {
                        dagron_core::db::note_run_ended_seen(
                            c,
                            &row.id,
                            IntentRun::Apply,
                            st,
                            &intents::stamp(now),
                            Some(WRITE_BOUND),
                        )
                    })?;
                }
            }
            tracing::debug!(intent = %row.id, waiting_for = what, "an executed action intent waits");
            return Ok((Settled::Nothing, None));
        }
        ApplyStep::Move(settled) => settled,
    };
    let held = run
        .as_ref()
        .map(|r| (r.status.as_str(), r.finished_at.as_deref()));
    let audit = audit_row("SETTLE", &moved_path(row, run_id, &settled));
    if !write_within!(pool, WRITE_WAIT, "moving an executed intent", |c| {
        dagron_core::db::move_executed_audited(
            c,
            row,
            held,
            &settled,
            SWEEPER,
            audit.as_ref(),
            Some(WRITE_BOUND),
        )
    })? {
        return Ok((Settled::Nothing, None));
    }
    Ok((Settled::Moved, Some(moved_audit(row, run_id, &settled))))
}

/// The intent `recovering` `row`: its recovery run made, where it has none;
/// moved on what that run says, once it ended.
async fn settle_recovering(
    state: &AppState,
    row: &IntentRow,
    read: RecoverRead,
    now: chrono::DateTime<chrono::Utc>,
) -> anyhow::Result<Owing> {
    let pool = &state.write_pool;
    let run = match read {
        RecoverRead::Run(run) => run,
        start => return start_recovery(state, row, start).await,
    };
    let Some(run_id) = row.recover_run_id.as_deref() else {
        anyhow::bail!("intent '{}' read with a recovery run it has not", row.id);
    };
    let settled = match intents::settle_recover_run(row, run.as_ref(), now) {
        ApplyStep::Wait(what) => {
            tracing::debug!(intent = %row.id, waiting_for = what, "a recovering action intent waits");
            return Ok((Settled::Nothing, None));
        }
        ApplyStep::Move(settled) => settled,
    };
    let held = run
        .as_ref()
        .map(|r| (r.status.as_str(), r.finished_at.as_deref()));
    let audit = audit_row("SETTLE", &moved_path(row, run_id, &settled));
    if !write_within!(
        pool,
        WRITE_WAIT,
        "moving a recovering intent on its recovery run",
        |c| {
            dagron_core::db::move_executed_audited(
                c,
                row,
                held,
                &settled,
                SWEEPER,
                audit.as_ref(),
                Some(WRITE_BOUND),
            )
        }
    )? {
        return Ok((Settled::Nothing, None));
    }
    Ok((Settled::Moved, Some(moved_audit(row, run_id, &settled))))
}

/// The action workflow an intent was proposed under, as
/// [`workflow_as_proposed`] finds it.
enum AsProposed {
    /// There, as proposed, and passing this dagron's checks.
    Workflow(Box<dagron_core::action::ActionWorkflow>),
    /// There, as proposed, and refused by this dagron's checks now (its
    /// settings changed since): why.
    Refused(String),
    /// Gone: its version, or that version's spec as proposed (its sha256 not
    /// the intent's).
    Gone,
}

/// The action workflow the intent `row` was proposed under, as it was (its
/// version's spec, held to the intent's `spec_sha256`), whatever its state
/// now: a paused or retired workflow's intent is recovered all the same.
async fn workflow_as_proposed(state: &AppState, row: &IntentRow) -> anyhow::Result<AsProposed> {
    let versioned: Option<String> = sqlx::query_scalar(
        "SELECT spec FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(&row.workflow_id)
    .bind(row.workflow_version)
    .fetch_optional(&state.write_pool)
    .await?;
    let current: Option<String> =
        sqlx::query_scalar("SELECT spec FROM workflows WHERE id = $1 AND version = $2")
            .bind(&row.workflow_id)
            .bind(row.workflow_version)
            .fetch_optional(&state.write_pool)
            .await?;
    // Each held to the intent's sha256 before one is chosen: a version row
    // that is not the spec proposed does not hide a current one that is.
    let is_proposed =
        |s: &String| dagron_crypto::bundle::sha256_hex(s.as_bytes()) == row.spec_sha256;
    let Some(spec) = versioned
        .filter(is_proposed)
        .or(current.filter(is_proposed))
    else {
        return Ok(AsProposed::Gone);
    };
    let allowed = dagron_core::action::allowed_service_accounts_from_env();
    Ok(
        match dagron_core::action::check_yaml(&spec, allowed.as_deref()) {
            Ok(Some(wf)) => AsProposed::Workflow(Box::new(wf)),
            Ok(None) => AsProposed::Refused("its spec is no action workflow".to_string()),
            Err(e) => AsProposed::Refused(format!("{e:#}")),
        },
    )
}

/// Make the recovery run of the intent `recovering` `row` (A4.3b): compiled
/// from its action workflow as it was proposed, given its plan run, its
/// plan's digest and its apply run, marked as the intent's, in the one
/// transaction that gives the intent its `recover_run_id`. A run that
/// cannot be compiled (the workflow's version gone, or no longer valid)
/// ends the intent `rollback_failed`, its target quarantined: nothing else
/// can tell what the target is. One that this dagron's caps refuse now is
/// made at a later pass.
async fn start_recovery(
    state: &AppState,
    row: &IntentRow,
    read: RecoverRead,
) -> anyhow::Result<Owing> {
    let pool = &state.write_pool;
    // Nothing to recover from: ended rollback_failed, quarantined.
    let read = match read {
        RecoverRead::Corrupt(reason) => return fail_unrecoverable(state, row, &reason).await,
        read => read,
    };
    let Some(apply) = row.apply_run_id.as_deref() else {
        return fail_unrecoverable(state, row, "intent_corrupt: no apply run to recover from")
            .await;
    };
    let (compiled, dag) = match read {
        RecoverRead::Make(made) => *made,
        RecoverRead::NotStopped(ended, stopped) => {
            // From the run's end; where it wrote none, from when the sweeper
            // first saw it ended (as A4.3a's reads count), stamped now where
            // nothing has been yet: never a wait with nothing to count from.
            let ended = ended.or_else(|| row.apply_run_ended_seen_at.clone());
            if ended.is_none() {
                write_within!(state.write_pool, WRITE_WAIT, "noting a run's end", |c| {
                    dagron_core::db::note_run_ended_seen(
                        c,
                        &row.id,
                        IntentRun::Apply,
                        IntentState::Recovering,
                        &intents::stamp(chrono::Utc::now()),
                        Some(WRITE_BOUND),
                    )
                })?;
            }
            let past = ended
                .as_deref()
                .and_then(|e| chrono::DateTime::parse_from_rfc3339(e).ok())
                .map(|e| chrono::Utc::now().signed_duration_since(e))
                .and_then(|d| d.to_std().ok())
                .is_some_and(|d| d >= STOP_UNCONFIRMED_LOUD);
            if past {
                return Err(anyhow::Error::new(NeedsHuman(format!(
                    "its apply run's stop is not confirmed {} minutes after it ended (not \
                     confirmed: {:?}; still held: {:?}): no recovery run is made while its work \
                     may still be writing; look at the target, and at the run's tasks",
                    STOP_UNCONFIRMED_LOUD.as_secs() / 60,
                    stopped.unconfirmed,
                    stopped.live
                ))));
            }
            tracing::debug!(intent = %row.id, unconfirmed = ?stopped.unconfirmed, live = ?stopped.live, "a recovering action intent waits for its apply run's stop to be confirmed");
            return Ok((Settled::Nothing, None));
        }
        RecoverRead::RefusedTooLong(why) | RecoverRead::RefusedAtAdmission(why) => {
            return Err(anyhow::Error::new(NeedsHuman(why)));
        }
        RecoverRead::NotNow | RecoverRead::Run(_) | RecoverRead::Corrupt(_) => {
            return Ok((Settled::Nothing, None))
        }
        RecoverRead::Uncompilable(run, reason) => {
            // Ended on the apply run, as it was read.
            let settled = ApplySettled {
                to: IntentState::RollbackFailed,
                refusal: None,
                verdict: Some(serde_json::json!({
                    "run_status": run.as_ref().map(|r| r.status.clone()),
                    "outcome": null,
                    "quarantine": true,
                    "reason": reason,
                    "recovered": false,
                })),
                quarantine: true,
            };
            let held = run
                .as_ref()
                .map(|r| (r.status.as_str(), r.finished_at.as_deref()));
            let audit = audit_row("SETTLE", &moved_path(row, apply, &settled));
            if !write_within!(pool, WRITE_WAIT, "moving an executed intent", |c| {
                dagron_core::db::move_executed_audited(
                    c,
                    row,
                    held,
                    &settled,
                    SWEEPER,
                    audit.as_ref(),
                    Some(WRITE_BOUND),
                )
            })? {
                return Ok((Settled::Nothing, None));
            }
            return Ok((Settled::Moved, Some(moved_audit(row, apply, &settled))));
        }
    };
    let trigger = crate::routes::control::manual_trigger(SWEEPER)
        .from_source(format!("action-intent:{}", row.id));
    // The recovery's audit_log row (the enterprise build's), made from the
    // new run's id and written in its transaction.
    #[cfg(feature = "enterprise")]
    let maker = |run: &str| {
        crate::routes::audit::audit_row_of(SWEEPER, "RECOVER", &recover_path(row, run), 200)
    };
    #[cfg(feature = "enterprise")]
    let audit: Option<&dagron_core::db::RecoverAudit<'_>> = Some(&maker);
    #[cfg(not(feature = "enterprise"))]
    let audit: Option<&dagron_core::db::RecoverAudit<'_>> = None;
    // A write: bounded in the database, waited on for RECOVERY_WAIT.
    let made = write_within!(pool, RECOVERY_WAIT, "making a recovery run", |c| {
        dagron_core::db::create_recover_run_for_intent(
            pool,
            c,
            &dag,
            compiled.yaml(),
            SWEEPER,
            &trigger,
            &row.id,
            audit,
            Some(WRITE_BOUND),
        )
    });
    let run = match made {
        Ok(Some(run)) => run,
        Ok(None) => return Ok((Settled::Nothing, None)),
        // A cap the write holds it to (the target's key, a team's runs in
        // flight): a wait, never a failure.
        Err(e)
            if e.is::<dagron_core::models::MaxActiveRunsReached>()
                || e.is::<dagron_core::inflight::Refused>() =>
        {
            tracing::warn!(intent = %row.id, error = %format!("{e:#}"), "an intent's recovery run waits for a cap: the next pass tries again");
            return Ok((Settled::Nothing, None));
        }
        Err(e) => return Err(e),
    };
    tracing::warn!(
        target: "dagron::audit",
        intent = %row.id,
        recover_run = %run,
        apply_run = %apply,
        target_key = %row.target,
        settled_by = SWEEPER,
        "an action intent's recovery run was made"
    );
    Ok((
        Settled::Recovery,
        Some(Owed {
            method: "RECOVER",
            path: recover_path(row, &run),
        }),
    ))
}

/// End the `recovering` intent `row`, which no recovery run can be made for,
/// `rollback_failed` with its target quarantined (`reason`, an
/// `intent_corrupt` one): failing closed, under its row lock, bounded and
/// audited as any move.
async fn fail_unrecoverable(
    state: &AppState,
    row: &IntentRow,
    reason: &str,
) -> anyhow::Result<Owing> {
    let run = row.apply_run_id.as_deref().unwrap_or(&row.plan_run_id);
    let settled = ApplySettled {
        to: IntentState::RollbackFailed,
        refusal: None,
        verdict: Some(serde_json::json!({ "quarantine": true, "reason": reason })),
        quarantine: true,
    };
    let audit = audit_row("SETTLE", &moved_path(row, run, &settled));
    if !write_within!(
        state.write_pool,
        WRITE_WAIT,
        "ending an unrecoverable intent",
        |c| {
            dagron_core::db::fail_unrecoverable_intent(
                c,
                row,
                reason,
                SWEEPER,
                audit.as_ref(),
                Some(WRITE_BOUND),
            )
        }
    )? {
        return Ok((Settled::Nothing, None));
    }
    Ok((Settled::Moved, Some(moved_audit(row, run, &settled))))
}

/// The path a recovery run `run` of `row` is audited on.
fn recover_path(row: &IntentRow, run: &str) -> String {
    format!("/api/actions/intents/{}/recover_run/{run}", row.id)
}

/// The audit line of an executed intent the sweeper moved: a `tracing` line
/// at info (at warn for `recovering`, whose recovery run is made next, and
/// at error for a target quarantined), target `dagron::audit`, and in the
/// build that keeps an audit trail its `audit_log` row, method `SETTLE` on
/// `/api/actions/intents/{id}/apply_run/{run}/{state}` (`recover_run` for a
/// move on the recovery run).
fn moved_audit(row: &IntentRow, run: &str, settled: &ApplySettled) -> Owed {
    let to = settled.to.as_str();
    let reason = settled
        .verdict
        .as_ref()
        .and_then(|v| v.get("reason"))
        .and_then(|r| r.as_str())
        .unwrap_or_default();
    let on_recovery = moved_on(row) == "recover_run";
    if settled.quarantine {
        tracing::error!(
            target: "dagron::audit",
            intent = %row.id,
            run = %run,
            run_is = moved_on(row),
            target_key = %row.target,
            settled_by = SWEEPER,
            to,
            reason,
            "an action intent ended with its target quarantined: an admin clears it, having \
             looked at it"
        );
    } else if settled.to == IntentState::Recovering {
        tracing::warn!(
            target: "dagron::audit",
            intent = %row.id,
            apply_run = %run,
            target_key = %row.target,
            settled_by = SWEEPER,
            reason,
            "an action intent is recovering: its recovery run is made next"
        );
    } else if on_recovery {
        tracing::info!(
            target: "dagron::audit",
            intent = %row.id,
            recover_run = %run,
            settled_by = SWEEPER,
            to,
            reason,
            "a recovering action intent was moved on its recovery run"
        );
    } else {
        tracing::info!(
            target: "dagron::audit",
            intent = %row.id,
            apply_run = %run,
            settled_by = SWEEPER,
            to,
            reason,
            "an executed action intent was moved on its apply run"
        );
    }
    Owed {
        method: "SETTLE",
        path: moved_path(row, run, settled),
    }
}

/// Which run a move of `row` is made on: its recovery run (`recover_run`)
/// where it is `recovering` and has one; else its apply run; and its plan
/// run where it has no apply run (a recovering intent that could not be,
/// ended so: [`fail_unrecoverable`]).
fn moved_on(row: &IntentRow) -> &'static str {
    if row.state == IntentState::Recovering.as_str() && row.recover_run_id.is_some() {
        "recover_run"
    } else if row.apply_run_id.is_none() {
        "plan_run"
    } else {
        "apply_run"
    }
}

/// The path a move of `row` on its run `run` is audited on.
fn moved_path(row: &IntentRow, run: &str, settled: &ApplySettled) -> String {
    // A move on its recovery run is audited on that run.
    let which = moved_on(row);
    format!(
        "/api/actions/intents/{}/{which}/{run}/{}",
        row.id,
        settled.to.as_str()
    )
}

/// Failed cancels by run, while they fail, and when each last failed: said
/// at error from the [`CANCEL_TRIES_LOUD`]th on. Bounded: a run not seen
/// failing for [`CANCEL_TRIES_FORGET`] is forgotten, and past
/// [`CANCEL_TRIES_CAP`] runs the one least lately seen is; a run still
/// being tried each pass keeps its count.
type Tries = HashMap<String, (u32, Instant)>;
static CANCEL_TRIES: Mutex<Option<Tries>> = Mutex::new(None);

/// How many passes running an intent may fail before it is counted
/// unsettleable (`dagron_action_intents_unsettleable`), its errors then
/// left out of whether a pass succeeded.
pub const UNSETTLEABLE_AFTER: u32 = 5;

/// Passes by intent its recovery run waited for room on, while it waits:
/// bounded as the failed cancels are ([`CANCEL_TRIES_FORGET`],
/// [`CANCEL_TRIES_CAP`]), so the wait is said at warn once.
static RECOVERY_WAITS: Mutex<Option<Tries>> = Mutex::new(None);

/// Passes running by intent its recovery run was refused a 500 or a 503 on,
/// a cap's 429 ending the streak; bounded as [`RECOVERY_WAITS`].
static RECOVERY_REFUSED_5XX: Mutex<Option<Tries>> = Mutex::new(None);

/// Note a pass on which the recovery run of the intent `id` was refused a
/// 500 or a 503, or was not (which ends the streak). The streak's length.
fn recovery_refused_5xx(id: &str, refused: bool) -> u32 {
    let mut streaks = RECOVERY_REFUSED_5XX
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    count_try(
        streaks.get_or_insert_with(HashMap::new),
        id,
        refused,
        Instant::now(),
    )
}

/// Note a pass on which the recovery run of the intent `id` waited, or did
/// not (which forgets it). How many passes running it has waited.
fn recovery_waited(id: &str, waited: bool) -> u32 {
    let mut waits = RECOVERY_WAITS.lock().unwrap_or_else(|e| e.into_inner());
    count_try(
        waits.get_or_insert_with(HashMap::new),
        id,
        waited,
        Instant::now(),
    )
}

/// A unit that waits on what the sweeper will not settle alone (an apply
/// run whose stop was never confirmed, a recovery run the datastore or a
/// service keeps refusing): an error, said at error and counted unsettleable
/// at once (`dagron_action_intents_unsettleable`), never a quarantine on a
/// wait alone; the next pass asks again.
#[derive(Debug)]
pub struct NeedsHuman(pub String);

impl std::fmt::Display for NeedsHuman {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NeedsHuman {}

/// Note the intent `id` as one a human must look at: its count of failed
/// passes at least [`UNSETTLEABLE_AFTER`]. Its count.
fn intent_needs_human(id: &str) -> u32 {
    let mut failures = INTENT_FAILURES.lock().unwrap_or_else(|e| e.into_inner());
    let failures = failures.get_or_insert_with(HashMap::new);
    let n = count_try(failures, id, true, Instant::now()).max(UNSETTLEABLE_AFTER);
    if let Some(entry) = failures.get_mut(id) {
        entry.0 = n;
    }
    n
}

/// Failed passes by intent, while they fail: bounded as the failed cancels
/// are ([`CANCEL_TRIES_FORGET`], [`CANCEL_TRIES_CAP`]).
static INTENT_FAILURES: Mutex<Option<Tries>> = Mutex::new(None);

/// Note a pass's unit of the intent `id`: failed, or not (which forgets
/// it). How many passes running it has failed.
fn intent_failed(id: &str, failed: bool) -> u32 {
    let mut failures = INTENT_FAILURES.lock().unwrap_or_else(|e| e.into_inner());
    count_try(
        failures.get_or_insert_with(HashMap::new),
        id,
        failed,
        Instant::now(),
    )
}

/// How many intents have failed [`UNSETTLEABLE_AFTER`] passes running now.
fn unsettleable_now() -> u64 {
    let failures = INTENT_FAILURES.lock().unwrap_or_else(|e| e.into_inner());
    failing(failures.as_ref(), UNSETTLEABLE_AFTER)
}

/// How many runs' cancels have failed [`CANCEL_TRIES_LOUD`] passes running
/// now.
fn cancel_failing_now() -> u64 {
    let tries = CANCEL_TRIES.lock().unwrap_or_else(|e| e.into_inner());
    failing(tries.as_ref(), CANCEL_TRIES_LOUD)
}

/// Of `tries`, those failed `at_least` times running and not forgotten.
fn failing(tries: Option<&Tries>, at_least: u32) -> u64 {
    tries.map_or(0, |t| {
        t.values()
            .filter(|(n, seen)| *n >= at_least && seen.elapsed() < CANCEL_TRIES_FORGET)
            .count() as u64
    })
}

fn tried(run: &str, failed: bool) -> u32 {
    // A panic while it was held leaves the counts as they were: go on.
    let mut tries = CANCEL_TRIES.lock().unwrap_or_else(|e| e.into_inner());
    count_try(
        tries.get_or_insert_with(HashMap::new),
        run,
        failed,
        Instant::now(),
    )
}

fn count_try(tries: &mut Tries, run: &str, failed: bool, now: Instant) -> u32 {
    if !failed {
        tries.remove(run);
        return 0;
    }
    tries.retain(|_, (_, seen)| now.saturating_duration_since(*seen) < CANCEL_TRIES_FORGET);
    if !tries.contains_key(run) && tries.len() >= CANCEL_TRIES_CAP {
        let oldest = tries
            .iter()
            .min_by_key(|(_, (_, seen))| *seen)
            .map(|(k, _)| k.clone());
        if let Some(oldest) = oldest {
            tries.remove(&oldest);
        }
    }
    let entry = tries.entry(run.to_string()).or_insert((0, now));
    entry.0 += 1;
    entry.1 = now;
    entry.0
}

/// What [`call_off`] came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallOff {
    /// Called off now; `first`, where this call is the one that asked it
    /// to stop (and so wrote its audit row), not one that found it already
    /// stopping.
    Cancelled { first: bool },
    /// It had ended meanwhile.
    Ended,
    /// `pending`, which a cancel does not stop (it stops a `running` run,
    /// queued or not), for less than [`PENDING_LOUD_AFTER`]: asked again
    /// next pass, at debug.
    Deferred,
    /// `pending` past [`PENDING_LOUD_AFTER`]: said at error, counted in
    /// `runs_pending_stuck` (not as an error), and asked again next pass.
    Stuck,
    /// The cancel failed (or took past its time), its `tries`th failure in
    /// a row: logged (at error from the [`CANCEL_TRIES_LOUD`]th, and from
    /// then counted in `runs_cancel_failing` and left out of whether the
    /// pass succeeded), counted as an error, and asked again next pass. A
    /// run pending past [`PENDING_LOUD_AFTER`] is [`CallOff::Stuck`].
    Failed { tries: u32 },
}

/// Cancel `run`, which its intent is done with.
async fn call_off(state: &AppState, run: &dagron_core::db::RunToCallOff) -> CallOff {
    // Bounded in the database (WRITE_BOUND), and waited on for WRITE_WAIT:
    // never cut while the server answers, so a cancel that commits is
    // answered as one. Past it, an error, its outcome unknown: the run is
    // read again next pass, and a cancel of a run already stopping changes
    // nothing.
    let cancel = write_within!(state.write_pool, WRITE_WAIT, "cancelling a run", |c| {
        dagron_core::db::cancel_run_audited(
            c,
            &run.run_id,
            audit_row("CANCEL", &cancel_path(run)).as_ref(),
            Some(WRITE_BOUND),
        )
    });
    let cancelled = match cancel {
        Ok(None) => {
            // A read: given READ_PHASE.
            let row: anyhow::Result<Option<(String, String)>> = read_phase(async {
                Ok(
                    sqlx::query_as("SELECT status, created_at FROM workflow_runs WHERE id = $1")
                        .bind(&run.run_id)
                        .fetch_optional(&state.write_pool)
                        .await?,
                )
            })
            .await;
            match row {
                Ok(Some((status, created))) if intents::run_ended(&status).is_none() => {
                    let since = chrono::DateTime::parse_from_rfc3339(&created)
                        .ok()
                        // A time ahead of this clock (skew) is now.
                        .map(|t| {
                            (chrono::Utc::now() - t.with_timezone(&chrono::Utc))
                                .to_std()
                                .unwrap_or_default()
                        });
                    // A time that does not read is as long ago.
                    if since.is_some_and(|s| s < PENDING_LOUD_AFTER) {
                        tracing::debug!(intent = %run.intent_id, run = %run.run_id, %status, "a run its action intent is done with is not running yet: its cancel is deferred");
                        return CallOff::Deferred;
                    }
                    // Stuck: said at error and counted on its own, not as
                    // a pass's error (which would hold `last_success`).
                    tracing::error!(intent = %run.intent_id, run = %run.run_id, %status, since = %created, "a run its action intent is done with has been {status} past {} minutes, and a cancel stops a running run alone", PENDING_LOUD_AFTER.as_secs() / 60);
                    return CallOff::Stuck;
                }
                Ok(_) => Ok(None),
                Err(e) => Err(e),
            }
        }
        other => other,
    };
    match cancelled {
        Ok(cancelled) => {
            tried(&run.run_id, false);
            let Some((_, first)) = cancelled else {
                return CallOff::Ended;
            };
            if !first {
                // Already stopping (another replica asked): answered as
                // called off, audited by the call that asked.
                return CallOff::Cancelled { first };
            }
            tracing::info!(
                target: "dagron::audit",
                intent = %run.intent_id,
                run = %run.run_id,
                which = %run.which,
                cancelled_by = SWEEPER,
                "a run its action intent is done with was cancelled"
            );
            CallOff::Cancelled { first }
        }
        Err(e) => {
            count_error();
            let tries = tried(&run.run_id, true);
            let error = format!("{e:#}");
            if tries >= CANCEL_TRIES_LOUD {
                tracing::error!(intent = %run.intent_id, run = %run.run_id, tries, error, "a run its action intent is done with still cannot be cancelled, and is counted in dagron_action_runs_cancel_failing");
            } else {
                tracing::warn!(intent = %run.intent_id, run = %run.run_id, tries, error, "a run its action intent is done with could not be cancelled");
            }
            CallOff::Failed { tries }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failing_sweeper_backs_off_to_a_cap() {
        assert_eq!(wait(10, 0), Duration::from_secs(10));
        assert_eq!(wait(10, 1), Duration::from_secs(20));
        assert_eq!(wait(10, 3), Duration::from_secs(80));
        assert_eq!(wait(10, 6), Duration::from_secs(MAX_BACKOFF_SECS));
        assert_eq!(wait(10, u32::MAX), Duration::from_secs(MAX_BACKOFF_SECS));
        // An interval past the cap is never shortened by it.
        assert_eq!(wait(600, 2), Duration::from_secs(600));
    }

    #[test]
    fn a_cancel_that_keeps_failing_is_counted_until_it_goes_through() {
        let run = "sweep-test-run";
        assert_eq!(tried(run, true), 1);
        assert_eq!(tried(run, true), 2);
        assert_eq!(tried(run, true), CANCEL_TRIES_LOUD);
        assert_eq!(tried(run, false), 0);
        assert_eq!(tried(run, true), 1);
        tried(run, false);
    }

    /// The failed-cancel counts are bounded: one not seen failing for
    /// CANCEL_TRIES_FORGET goes, and past the cap the least lately seen
    /// does; one still tried keeps its count.
    #[test]
    fn the_failed_cancel_counts_are_bounded() {
        let start = Instant::now();
        let mut tries = Tries::new();
        assert_eq!(count_try(&mut tries, "a", true, start), 1);
        assert_eq!(count_try(&mut tries, "b", true, start), 1);
        // "a" is tried again each pass; "b" is not seen again.
        let later = start + CANCEL_TRIES_FORGET / 2;
        assert_eq!(count_try(&mut tries, "a", true, later), 2);
        let past = start + CANCEL_TRIES_FORGET + Duration::from_secs(1);
        assert_eq!(
            count_try(&mut tries, "a", true, past),
            3,
            "still tried: kept"
        );
        assert!(
            !tries.contains_key("b"),
            "not seen for the while: forgotten"
        );
        // The cap: the least lately seen goes for a new one.
        let mut full = Tries::new();
        for i in 0..CANCEL_TRIES_CAP {
            full.insert(format!("r{i}"), (1, past));
        }
        full.insert("r0".into(), (1, start + CANCEL_TRIES_FORGET));
        assert_eq!(count_try(&mut full, "new", true, past), 1);
        assert_eq!(full.len(), CANCEL_TRIES_CAP);
        assert!(!full.contains_key("r0"));
        // A run already counted is never evicted for itself at the cap.
        assert_eq!(count_try(&mut full, "r1", true, past), 2);
        assert_eq!(full.len(), CANCEL_TRIES_CAP);
    }

    /// A pass with an error, or cut short, is no success.
    #[test]
    fn only_a_whole_pass_with_no_error_succeeds() {
        assert!(Swept::default().succeeded());
        let failed = Swept {
            errors: 3,
            ..Swept::default()
        };
        assert!(!failed.succeeded());
        let short = Swept {
            settled: 4,
            cut_short: true,
            ..Swept::default()
        };
        assert!(!short.succeeded());
        // Errors all of intents counted unsettleable, beside a unit that did
        // not err: a success all the same; one error more is not.
        let poison = Swept {
            quiet: 1,
            errors: 2,
            unsettleable: 2,
            ..Swept::default()
        };
        assert!(poison.succeeded());
        let more = Swept {
            quiet: 1,
            errors: 3,
            unsettleable: 2,
            ..Swept::default()
        };
        assert!(!more.succeeded());
        // So are those of runs whose cancel keeps failing, with them.
        let cancels = Swept {
            called_off: 1,
            errors: 3,
            unsettleable: 1,
            cancel_stuck: 2,
            ..Swept::default()
        };
        assert!(cancels.succeeded());
        let fresh = Swept {
            called_off: 1,
            errors: 3,
            cancel_stuck: 2,
            ..Swept::default()
        };
        assert!(!fresh.succeeded());
    }

    /// The waits the docs give (CONFIG.md, AGENT-ACTUATOR.md): a write's
    /// 170 s, a recovery run's 310 s, the retention's 190 s, and the idle
    /// warning's 400 s, past the worst a unit leaves the lock's transaction
    /// idle.
    #[test]
    fn the_write_waits_are_the_documented_ones() {
        assert_eq!(WRITE_WAIT, Duration::from_secs(170));
        assert_eq!(RECOVERY_WAIT, Duration::from_secs(310));
        assert_eq!(RETENTION_WAIT, Duration::from_secs(190));
        assert_eq!(IDLE_TIMEOUT_WARN_UNDER, Duration::from_secs(400));
        assert!(IDLE_TIMEOUT_WARN_UNDER > READ_PHASE + WRITE_WAIT);
        assert!(IDLE_TIMEOUT_WARN_UNDER > READ_PHASE + RECOVERY_WAIT);
        assert!(IDLE_TIMEOUT_WARN_UNDER > RETENTION_WAIT);
    }

    /// A write the server does not answer in time is given up on as of
    /// unknown outcome, and its connection is closed, never given back to
    /// the pool; one answered in time is answered.
    #[tokio::test]
    async fn a_write_with_no_answer_in_time_is_given_up_and_its_connection_closed() {
        let Some(state) = crate::routes::ops::redrive_tests::test_state("action-write-wait").await
        else {
            return;
        };
        let pool = &state.write_pool;
        let answered: anyhow::Result<i32> = write_within!(
            pool,
            Duration::from_secs(10),
            "a test write",
            |c| async move { Ok(sqlx::query_scalar("SELECT 1").fetch_one(c).await?) }
        );
        assert_eq!(answered.unwrap(), 1);
        let slot = Mutex::new(0i32);
        let slot = &slot;
        let started = Instant::now();
        let silent: anyhow::Result<()> = write_within!(
            pool,
            Duration::from_millis(500),
            "a test write",
            |c| async move {
                let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                    .fetch_one(&mut *c)
                    .await?;
                *slot.lock().unwrap() = pid;
                sqlx::query("SELECT pg_sleep(5)").execute(&mut *c).await?;
                Ok(())
            }
        );
        let e = silent.expect_err("no answer in time");
        assert!(format!("{e:#}").contains("outcome is unknown"), "{e:#}");
        assert!(started.elapsed() < Duration::from_secs(3));
        let gone = *slot.lock().unwrap();
        assert_ne!(gone, 0);
        // Every connection the pool has left is another backend.
        let mut held = Vec::new();
        for _ in 0..pool.size() {
            let mut conn = pool.acquire().await.unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            assert_ne!(pid, gone, "the silent connection was given back");
            held.push(conn);
        }
    }

    /// Every unit of a pass failed: no success, even with every error one
    /// of a poison intent or a run whose cancel keeps failing (an outage
    /// fails them with the rest). Any unit that did not err (each kind of
    /// one) makes it one again.
    #[test]
    fn a_pass_where_every_unit_failed_is_no_success() {
        let all_failed = Swept {
            errors: 3,
            unsettleable: 2,
            cancel_stuck: 1,
            ..Swept::default()
        };
        assert!(!all_failed.succeeded());
        let ok = |s: Swept| {
            Swept {
                errors: 3,
                unsettleable: 2,
                cancel_stuck: 1,
                ..s
            }
            .succeeded()
        };
        let one = Swept::default;
        assert!(ok(Swept {
            settled: 1,
            ..one()
        }));
        assert!(ok(Swept { moved: 1, ..one() }));
        assert!(ok(Swept { quiet: 1, ..one() }));
        assert!(ok(Swept {
            called_off: 1,
            ..one()
        }));
        assert!(ok(Swept { ended: 1, ..one() }));
        assert!(ok(Swept {
            deferred: 1,
            ..one()
        }));
        assert!(ok(Swept { stuck: 1, ..one() }));
        // A dropped plan is no unit: retention alone does not make it one.
        assert!(!ok(Swept {
            dropped: 5,
            ..one()
        }));
        // An empty pass with no error is healthy.
        assert!(Swept::default().succeeded());
        // Quiet waits and ended runs alone are no change worth a line.
        assert!(!Swept {
            quiet: 3,
            ended: 2,
            ..one()
        }
        .changed());
    }

    /// The oldest recovering intent's age: none, now or ahead (0), in the
    /// past, and a time that does not read (as old as can be told).
    #[test]
    fn the_recovering_gauge_reads_its_oldest() {
        let now = chrono::Utc::now();
        assert_eq!(recovering_secs(None, now), None);
        let ago = (now - chrono::TimeDelta::seconds(90)).to_rfc3339();
        assert_eq!(recovering_secs(Some(&ago), now), Some(90));
        let ahead = (now + chrono::TimeDelta::seconds(5)).to_rfc3339();
        assert_eq!(recovering_secs(Some(&ahead), now), Some(0));
        assert_eq!(
            recovering_secs(Some("never"), now),
            Some(UNREADABLE_AGE_SECS)
        );
    }

    /// Each kind has its turn: one of each a round, a kind run out skipped.
    #[test]
    fn the_kinds_take_turns() {
        let v = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(
            interleave([v(&["p1", "p2", "p3"]), v(&["e1"]), v(&["u1", "u2"])]),
            v(&["p1", "e1", "u1", "p2", "u2", "p3"])
        );
        assert!(interleave([Vec::<String>::new(), Vec::new()]).is_empty());
    }

    /// An intent that fails every pass is counted, and once it has failed
    /// UNSETTLEABLE_AFTER passes running, unsettleable; one pass of it that
    /// does not fail forgets it.
    #[test]
    fn an_intent_failing_every_pass_is_counted_unsettleable() {
        let id = "sweep-test-poison";
        for n in 1..=UNSETTLEABLE_AFTER {
            assert_eq!(intent_failed(id, true), n);
        }
        assert!(unsettleable_now() >= 1);
        assert_eq!(intent_failed(id, false), 0);
    }

    /// A run whose cancel fails CANCEL_TRIES_LOUD passes running is counted
    /// failing (and its pass's error kept out of `last_success`); one
    /// cancel that does not fail forgets it.
    #[test]
    fn a_run_whose_cancel_keeps_failing_is_counted() {
        let run = "sweep-test-cancel-failing";
        for n in 1..=CANCEL_TRIES_LOUD {
            assert_eq!(tried(run, true), n);
        }
        assert!(cancel_failing_now() >= 1);
        // Counted from the LOUDth failure on, not before: read on a map of
        // its own, as other tests share the live one.
        let start = Instant::now();
        let mut t = Tries::new();
        t.insert("old".into(), (CANCEL_TRIES_LOUD, start));
        t.insert("young".into(), (CANCEL_TRIES_LOUD - 1, start));
        assert_eq!(failing(Some(&t), CANCEL_TRIES_LOUD), 1);
        assert_eq!(failing(None, CANCEL_TRIES_LOUD), 0);
        assert_eq!(tried(run, false), 0);
    }

    /// A recovery run's wait for room is counted (said at warn on the first
    /// pass alone), and forgotten once it is made.
    #[test]
    fn a_recovery_s_wait_is_said_once() {
        let id = "sweep-test-recovery-wait";
        assert_eq!(recovery_waited(id, true), 1);
        assert_eq!(recovery_waited(id, true), 2);
        assert_eq!(recovery_waited(id, false), 0);
        assert_eq!(recovery_waited(id, true), 1);
        recovery_waited(id, false);
        // The 5xx streak, apart: a cap's 429 between ends it.
        assert_eq!(recovery_refused_5xx(id, true), 1);
        assert_eq!(recovery_refused_5xx(id, true), 2);
        assert_eq!(recovery_refused_5xx(id, false), 0);
        assert_eq!(recovery_refused_5xx(id, true), 1);
        recovery_refused_5xx(id, false);
    }

    /// Runs deferred alone are no change worth an info line each pass.
    #[test]
    fn deferred_runs_alone_are_no_change() {
        let only_deferred = Swept {
            deferred: 2,
            ..Swept::default()
        };
        assert!(!only_deferred.changed());
        assert!(!Swept::default().changed());
        let called = Swept {
            called_off: 1,
            deferred: 2,
            ..Swept::default()
        };
        assert!(called.changed());
    }

    #[test]
    fn why_the_sweeper_does_not_run_is_said() {
        for why in [
            NotRunning::NotStarted,
            NotRunning::Off,
            NotRunning::PoolTooSmall,
            NotRunning::NoArtifactStore,
        ] {
            assert_eq!(NotRunning::from_u8(why as u8), Some(why));
        }
        assert_eq!(NotRunning::from_u8(0), None, "0 is running");
        assert_eq!(NotRunning::PoolTooSmall.as_str(), "pool_too_small");
    }

    #[test]
    fn the_idle_timeout_reads_in_postgres_units() {
        assert_eq!(idle_timeout("0"), Some(Duration::ZERO));
        assert_eq!(idle_timeout("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(idle_timeout("30s"), Some(Duration::from_secs(30)));
        assert_eq!(idle_timeout("1min"), Some(Duration::from_secs(60)));
        assert_eq!(idle_timeout("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(idle_timeout("1d"), Some(Duration::from_secs(86_400)));
        assert_eq!(idle_timeout("90000"), Some(Duration::from_secs(90)));
        assert_eq!(idle_timeout("soon"), None);
        assert_eq!(idle_timeout("5 fortnights"), None);
    }
}
