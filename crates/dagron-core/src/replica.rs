//! A read replica (SCALE_ROADMAP 1.2, 1.3): history read from a replica of
//! the datastore where one is named (`DATABASE_REPLICA_URL`), so that a team
//! reading a lot of it does not take the primary's connections from
//! scheduling.
//!
//! What may be read from the replica is chosen read by read, never by pool.
//! A read is history where what it reads has stopped changing: the counts of
//! finished runs, a trend over days, the archive, a list of runs that were
//! all made before the horizon. Every other read stays on the primary, as
//! before a replica could be named: a read of what its caller has just
//! written, a gate, a view of what is running now. A replica is behind its
//! primary by however long it takes to replay what the primary wrote, and
//! those reads would see the past where their caller has just changed it.
//!
//! [`Reads::history`] is the pool for a read that is history whatever it
//! finds. [`Reads::made_by`] is the pool for a list of runs, which is history
//! where every run it can hold was made before the horizon
//! (`DAGRON_REPLICA_HORIZON_SECS`, five minutes unless set): 1.3's rule, that
//! what is old enough is cold. A run made before the horizon may still be
//! running, and is listed as the replica last saw it, at most the replica's
//! lag behind.
//!
//! The replica is read only while it is known to be within the horizon of its
//! primary. Its lag is sampled every few seconds ([`Reads::spawn_lag_check`]),
//! as a streaming standby reports it: none where it has replayed all it has
//! received, else the age of the last transaction it replayed. Until a sample
//! has been read, while one cannot be (a sample not answered within
//! [`LAG_CHECK_TIMEOUT`] cannot), and while the lag is past the horizon,
//! history is read from the primary. A server that is not a standby (a
//! logical replica, or the primary itself) is taken as caught up, and a
//! standby cut off from its primary looks caught up to this: the replication
//! itself is watched for that.
//!
//! The replica's sessions are read-only (`default_transaction_read_only`), so
//! that a replica's URL pointed at a primary by mistake writes nothing, and the
//! pool is opened lazily, so that a replica that is down stops no service from
//! starting. The setting goes as a startup option rather than a `SET`, which a
//! transaction pooler would leave on its server sessions for other clients: a
//! pooler in front of the replica has to accept the `options` parameter
//! (PgBouncer drops it where `ignore_startup_parameters` names it), or no
//! session opens and history stays on the primary. The one-node SQLite build has no replica, and refuses to start
//! with one named.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use crate::db::Pool;

/// Where a replica is named: a Postgres connection string, as
/// `DATABASE_URL` is. Unset, or empty, is none.
pub const REPLICA_URL_KNOB: &str = "DATABASE_REPLICA_URL";

/// How old a run must be for a list of runs made before it to be read from
/// the replica, and how far behind its primary the replica may be before
/// history is read from the primary again. Whole seconds.
pub const HORIZON_KNOB: &str = "DAGRON_REPLICA_HORIZON_SECS";

/// The horizon where [`HORIZON_KNOB`] is unset or unreadable.
pub const DEFAULT_HORIZON: Duration = Duration::from_secs(300);

/// How often the replica's lag is sampled.
pub const LAG_CHECK_EVERY: Duration = Duration::from_secs(5);

/// How long one sample may take before the replica counts as unreadable.
/// The pool's acquire timeout bounds getting a session, and not a query on
/// one already open, which a replica cut off without a reset would leave
/// waiting on TCP for minutes, its last sample kept and read from meanwhile.
pub const LAG_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// The lag before any has been sampled, and after a sample failed.
const UNKNOWN: u64 = u64::MAX;

/// What was last said of the replica: nothing yet, or which of these.
const SAID_NOTHING: u8 = 0;
const SAID_SERVING: u8 = 1;
const SAID_BEHIND: u8 = 2;
const SAID_UNREADABLE: u8 = 3;

/// The pools reads are made from: the primary, and a replica where one is
/// named. Cheap to clone; clones share the replica's sampled lag.
#[derive(Clone)]
pub struct Reads {
    primary: Pool,
    replica: Option<Arc<Replica>>,
}

impl std::fmt::Debug for Reads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reads")
            .field("replica", &self.named())
            .field("lag", &self.lag())
            .field("serving_history", &self.serving_history())
            .finish()
    }
}

struct Replica {
    pool: Pool,
    horizon: Duration,
    /// The lag last sampled, in milliseconds, or [`UNKNOWN`].
    lag_ms: AtomicU64,
    /// What was last said of it (`SAID_*`), so that each change is said once.
    said: AtomicU8,
}

impl Replica {
    fn lag(&self) -> Option<Duration> {
        match self.lag_ms.load(Ordering::Relaxed) {
            UNKNOWN => None,
            ms => Some(Duration::from_millis(ms)),
        }
    }

    /// Whether history may be read from it now: its lag is known, and within
    /// the horizon.
    fn fresh(&self) -> bool {
        self.lag().is_some_and(|lag| lag <= self.horizon)
    }
}

impl Reads {
    /// Every read from `primary`: no replica is named.
    pub fn primary(primary: Pool) -> Reads {
        Reads {
            primary,
            replica: None,
        }
    }

    /// History from `replica` while it is within `horizon` of `primary`. Its
    /// lag is unknown until one is observed ([`Self::observe`]), as the lag
    /// check does every [`LAG_CHECK_EVERY`], so until then every read is
    /// the primary's.
    pub fn with_replica(primary: Pool, replica: Pool, horizon: Duration) -> Reads {
        Reads {
            primary,
            replica: Some(Arc::new(Replica {
                pool: replica,
                horizon,
                lag_ms: AtomicU64::new(UNKNOWN),
                said: AtomicU8::new(SAID_NOTHING),
            })),
        }
    }

    /// The pool for a read that is history whatever it finds: the replica's
    /// while it is within the horizon, else the primary's.
    pub fn history(&self) -> &Pool {
        match &self.replica {
            Some(replica) if replica.fresh() => &replica.pool,
            _ => &self.primary,
        }
    }

    /// The pool for a list of runs made no later than `newest`: history's
    /// where `newest` is at least the horizon before `now`, the primary's
    /// where it is later, or where the list is not bounded (`None`) and so
    /// holds the runs being made now.
    pub fn made_by(&self, newest: Option<DateTime<Utc>>, now: DateTime<Utc>) -> &Pool {
        let Some(replica) = &self.replica else {
            return &self.primary;
        };
        let horizon = TimeDelta::from_std(replica.horizon).unwrap_or(TimeDelta::MAX);
        let cold = newest.is_some_and(|newest| {
            now.checked_sub_signed(horizon)
                .is_some_and(|edge| newest <= edge)
        });
        if cold {
            self.history()
        } else {
            &self.primary
        }
    }

    /// Whether a replica is named.
    pub fn named(&self) -> bool {
        self.replica.is_some()
    }

    /// The replica's lag as last sampled: `None` where none is named, before
    /// a sample has been read, and after one failed.
    pub fn lag(&self) -> Option<Duration> {
        self.replica.as_ref().and_then(|replica| replica.lag())
    }

    /// Whether history is being read from the replica now.
    pub fn serving_history(&self) -> bool {
        self.replica.as_ref().is_some_and(|replica| replica.fresh())
    }

    /// Keep a sample of the replica's lag, or why one could not be read, and
    /// say so where that is not what was said last: the first sample, and
    /// each change between history read from the replica, the replica too
    /// far behind, and its lag unreadable. A replica that never answers is
    /// said once, as is its coming back.
    pub fn observe(&self, sample: Result<Duration, String>) {
        let Some(replica) = &self.replica else {
            return;
        };
        let ms = match &sample {
            Ok(lag) => u64::try_from(lag.as_millis()).unwrap_or(UNKNOWN - 1),
            Err(_) => UNKNOWN,
        };
        replica.lag_ms.store(ms, Ordering::Relaxed);
        let now = match &sample {
            Ok(_) if replica.fresh() => SAID_SERVING,
            Ok(_) => SAID_BEHIND,
            Err(_) => SAID_UNREADABLE,
        };
        if replica.said.swap(now, Ordering::Relaxed) == now {
            return;
        }
        let horizon_secs = replica.horizon.as_secs();
        match &sample {
            Ok(lag) if now == SAID_SERVING => tracing::info!(
                lag_secs = lag.as_secs_f64(),
                horizon_secs,
                "history is read from the read replica"
            ),
            Ok(lag) => tracing::warn!(
                lag_secs = lag.as_secs_f64(),
                horizon_secs,
                "the read replica is behind its primary by more than the horizon: \
                 history is read from the primary until it is back"
            ),
            Err(why) => tracing::warn!(
                error = %why,
                "the read replica's lag could not be read: history is read from the \
                 primary until it can be"
            ),
        }
    }

    /// Sample the replica's lag now and every [`LAG_CHECK_EVERY`] after, for
    /// as long as the process runs. Nothing where no replica is named.
    pub fn spawn_lag_check(&self) {
        if self.replica.is_none() {
            return;
        }
        let reads = self.clone();
        tokio::spawn(async move {
            loop {
                let sample = match &reads.replica {
                    Some(replica) => bounded(lag_of(&replica.pool), LAG_CHECK_TIMEOUT).await,
                    None => return,
                };
                reads.observe(sample);
                tokio::time::sleep(LAG_CHECK_EVERY).await;
            }
        });
    }
}

/// `sample`, or unreadable where it has not answered within `limit`.
async fn bounded(
    sample: impl std::future::Future<Output = Result<Duration, String>>,
    limit: Duration,
) -> Result<Duration, String> {
    tokio::time::timeout(limit, sample)
        .await
        .unwrap_or_else(|_| {
            Err(format!(
                "the replica did not answer for its lag within {}s",
                limit.as_secs_f64()
            ))
        })
}

/// The horizon, as [`HORIZON_KNOB`] sets it: [`DEFAULT_HORIZON`] where it is
/// unset, unreadable, or zero, as a horizon of none would take no list for
/// history and allow the replica no lag at all.
pub fn horizon_from(raw: Option<String>) -> Duration {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_HORIZON)
}

/// [`Reads`] over `primary`, with the replica `lookup` names
/// ([`REPLICA_URL_KNOB`], [`HORIZON_KNOB`]): its pool as large as the
/// primary's, opened lazily. `Err` where the URL cannot be read, and on the
/// one-node SQLite build where one is named at all. The lag check is not
/// started: [`Reads::spawn_lag_check`].
pub fn from_lookup(
    lookup: impl Fn(&str) -> Option<String>,
    primary: Pool,
) -> anyhow::Result<Reads> {
    let Some(url) = lookup(REPLICA_URL_KNOB).filter(|v| !v.trim().is_empty()) else {
        return Ok(Reads::primary(primary));
    };
    let horizon = horizon_from(lookup(HORIZON_KNOB));
    let replica = connect_lazy(&url, primary.options().get_max_connections())?;
    tracing::info!(
        horizon_secs = horizon.as_secs(),
        "a read replica is named: history is read from it while it is within the horizon"
    );
    Ok(Reads::with_replica(primary, replica, horizon))
}

/// [`from_lookup`] from the process's environment.
pub fn from_env(primary: Pool) -> anyhow::Result<Reads> {
    from_lookup(|key| std::env::var(key).ok(), primary)
}

#[cfg(feature = "postgres")]
fn connect_lazy(url: &str, max_connections: u32) -> anyhow::Result<Pool> {
    use anyhow::Context;
    use std::str::FromStr;
    // The URL is not said: it may hold a password.
    let options = sqlx::postgres::PgConnectOptions::from_str(url)
        .with_context(|| format!("{REPLICA_URL_KNOB} is not a Postgres connection string"))?
        .options([("default_transaction_read_only", "on")]);
    Ok(sqlx::postgres::PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect_lazy_with(options))
}

#[cfg(feature = "sqlite")]
fn connect_lazy(_url: &str, _max_connections: u32) -> anyhow::Result<Pool> {
    anyhow::bail!(
        "{REPLICA_URL_KNOB} names a Postgres read replica, and this build's datastore is a \
         SQLite file, which has none: unset it"
    )
}

/// How far the replica is behind its primary, as a streaming standby says:
/// none where it has replayed all it has received, or where it is not a
/// standby at all; else the age of the last transaction it replayed.
#[cfg(feature = "postgres")]
async fn lag_of(pool: &Pool) -> Result<Duration, String> {
    let secs: Option<f64> = sqlx::query_scalar(
        "SELECT (CASE
                   WHEN NOT pg_is_in_recovery() THEN 0
                   WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
                   ELSE EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp())
                 END)::float8",
    )
    .fetch_one(pool)
    .await
    .map_err(|e| e.to_string())?;
    match secs {
        // A standby's clock a little ahead of its primary's reads as a lag
        // below none.
        Some(secs) if secs.is_finite() => Ok(Duration::from_secs_f64(secs.max(0.0))),
        _ => Err("the replica does not say how far behind its primary it is".to_string()),
    }
}

#[cfg(feature = "sqlite")]
async fn lag_of(_pool: &Pool) -> Result<Duration, String> {
    Err("a SQLite datastore has no replica".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "sqlite")]
    async fn pool() -> Pool {
        sqlx::sqlite::SqlitePoolOptions::new()
            .connect("sqlite::memory:")
            .await
            .unwrap()
    }

    #[cfg(feature = "postgres")]
    async fn pool() -> Pool {
        let url = std::env::var("TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:5432/postgres".to_string());
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_lazy(&url)
            .unwrap()
    }

    /// Which pool a read is made from, by what it reads and how far behind
    /// the replica is.
    #[tokio::test]
    async fn history_is_the_replica_s_only_while_it_is_within_the_horizon() {
        let (primary, replica) = (pool().await, pool().await);
        let reads = Reads::with_replica(primary.clone(), replica.clone(), Duration::from_secs(300));
        let is_replica =
            |p: &Pool| std::ptr::eq(p, reads.replica.as_ref().map(|r| &r.pool).unwrap());

        assert!(
            !is_replica(reads.history()),
            "no lag sampled yet: the primary"
        );
        reads.observe(Ok(Duration::from_secs(2)));
        assert!(is_replica(reads.history()) && reads.serving_history());
        reads.observe(Ok(Duration::from_secs(301)));
        assert!(
            !is_replica(reads.history()),
            "past the horizon: the primary"
        );
        reads.observe(Ok(Duration::from_secs(300)));
        assert!(is_replica(reads.history()), "at the horizon is within it");
        reads.observe(Err("down".to_string()));
        assert!(
            !is_replica(reads.history()) && reads.lag().is_none(),
            "unreadable: the primary"
        );

        reads.observe(Ok(Duration::ZERO));
        let now = Utc::now();
        let ago = |secs: i64| Some(now - TimeDelta::seconds(secs));
        assert!(
            is_replica(reads.made_by(ago(301), now)),
            "all made before the horizon"
        );
        assert!(is_replica(reads.made_by(ago(300), now)));
        assert!(
            !is_replica(reads.made_by(ago(299), now)),
            "may hold a run made since"
        );
        assert!(
            !is_replica(reads.made_by(None, now)),
            "unbounded holds the runs made now"
        );
        reads.observe(Ok(Duration::from_secs(400)));
        assert!(
            !is_replica(reads.made_by(ago(3600), now)),
            "cold, but the replica is too far behind"
        );

        let alone = Reads::primary(primary);
        assert!(!alone.named() && alone.lag().is_none() && !alone.serving_history());
        alone.observe(Ok(Duration::ZERO));
        assert!(
            std::ptr::eq(alone.history(), &alone.primary),
            "nothing to read but the primary"
        );
    }

    /// Each change of where history is read from is said once: the first
    /// sample's too, so that a replica that never answers is said, and a
    /// replica unreadable for an hour is not said every 5 s.
    #[tokio::test]
    async fn each_change_is_said_once() {
        let reads = Reads::with_replica(pool().await, pool().await, Duration::from_secs(300));
        let said = || reads.replica.as_ref().unwrap().said.load(Ordering::Relaxed);
        let swaps = |sample: Result<Duration, String>| {
            let before = said();
            reads.observe(sample);
            before != said()
        };
        assert_eq!(said(), SAID_NOTHING);
        assert!(
            swaps(Err("password authentication failed".into())),
            "never answered: said"
        );
        assert!(
            !swaps(Err("password authentication failed".into())),
            "still not: not said again"
        );
        assert!(swaps(Ok(Duration::from_secs(1))), "back: said");
        assert!(!swaps(Ok(Duration::from_secs(2))));
        assert!(swaps(Ok(Duration::from_secs(900))), "behind: said");
        assert_eq!(said(), SAID_BEHIND);
        assert!(swaps(Err("timed out".into())), "unreadable: said");
    }

    /// A sample that does not answer is unreadable once its time is up, so
    /// that history goes back to the primary rather than waiting on it.
    #[tokio::test]
    async fn a_sample_that_never_answers_is_unreadable() {
        let hung = bounded(std::future::pending(), Duration::from_millis(20)).await;
        assert!(hung.unwrap_err().contains("did not answer"));
        let answered = bounded(async { Ok(Duration::from_secs(1)) }, Duration::from_secs(5)).await;
        assert_eq!(answered, Ok(Duration::from_secs(1)));

        let reads = Reads::with_replica(pool().await, pool().await, Duration::from_secs(300));
        reads.observe(Ok(Duration::from_secs(1)));
        assert!(reads.serving_history());
        reads.observe(bounded(std::future::pending(), Duration::from_millis(20)).await);
        assert!(
            !reads.serving_history(),
            "the last good sample is not kept past it"
        );
    }

    #[test]
    fn the_horizon_is_whole_seconds_and_never_none() {
        assert_eq!(horizon_from(None), DEFAULT_HORIZON);
        assert_eq!(horizon_from(Some(" 60 ".into())), Duration::from_secs(60));
        for unreadable in ["0", "-5", "soon", ""] {
            assert_eq!(
                horizon_from(Some(unreadable.into())),
                DEFAULT_HORIZON,
                "{unreadable}"
            );
        }
    }

    /// No replica named is every read from the primary; one named on the
    /// SQLite build is refused rather than ignored.
    #[tokio::test]
    async fn a_replica_is_named_or_not() {
        let none = from_lookup(|_| None, pool().await).unwrap();
        assert!(!none.named());
        let blank = from_lookup(|_| Some("  ".into()), pool().await).unwrap();
        assert!(!blank.named(), "an empty URL names none");
        let named = from_lookup(
            |key| (key == REPLICA_URL_KNOB).then(|| "postgres://reader@replica:5432/dagron".into()),
            pool().await,
        );
        #[cfg(feature = "sqlite")]
        assert!(named.unwrap_err().to_string().contains("SQLite"));
        #[cfg(feature = "postgres")]
        assert!(
            named.unwrap().named(),
            "opened lazily: no replica need be there to start"
        );
    }

    /// The lag of a server that is not a standby is none, and the replica's
    /// sessions write nothing.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn a_primary_named_as_the_replica_is_caught_up_and_read_only() {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("skipped: TEST_DATABASE_URL is not set");
            return;
        };
        let replica = connect_lazy(&url, 2).unwrap();
        assert_eq!(lag_of(&replica).await, Ok(Duration::ZERO));
        let refused = sqlx::query("CREATE TABLE replica_probe (x int)")
            .execute(&replica)
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("read-only"), "{refused}");
    }
}
