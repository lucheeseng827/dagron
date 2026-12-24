//! Unserved-class failure (`DAGRON_UNSERVED_SECS`).
//!
//! A task whose `runner_class` nothing serves waits `ready` with no error:
//! every engine with `RUNNER_CLASSES` set passes it by, and so does every
//! runner. The stale-ready alert ([`crate::stale_ready`]) warns of it; this
//! loop fails it. Once a class has had no engine, runner session or scaler's
//! queue ask serving it for the bound ([`dagron_core::unserved`]), each of
//! its tasks that has itself been ready that long is failed, as `config` and
//! not retried, with an output that names the class and what to do. The run
//! then fails as on any other failure.
//!
//! It runs on the leader of a resident daemon only, as the stale-ready alert
//! does, and never in a one-shot engine run.
//!
//! Busy is not unserved: a class something serves is never failed, however
//! long its tasks wait.
//!
//! The clock that measures how long a class has gone unserved is this
//! engine's, in memory. It is dropped when this engine is not the leader,
//! when a read fails, while this engine's own presence row is not live, and
//! for a class whose tasks the write found served after all, so a new
//! leader starts counting from nothing: every doubt errs toward waiting.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dagron_core::fault::FaultClass;
use dagron_core::metrics::Metrics;
use dagron_core::unserved::{self, Clocks};
use tracing::{info, warn};

use crate::db;

/// What the check is run with.
pub struct Config {
    /// `DAGRON_UNSERVED_SECS`: how long a class may go unserved, and how long
    /// a task of it must have been ready, before the task fails. 0 is off.
    pub bound_secs: u64,
    /// This engine's presence holder (its worker id), to find its own row.
    pub holder: String,
    /// This engine's `RUNNER_CLASSES`, empty for every class: what it serves
    /// on SQLite, where there is no presence table.
    pub own_classes: Vec<String>,
}

/// The loop, until the process exits. Returns at once when the bound is 0.
pub async fn run(pool: db::Pool, cfg: Config, is_leader: Arc<AtomicBool>, metrics: Arc<Metrics>) {
    if cfg.bound_secs == 0 {
        return;
    }
    let every = unserved::check_interval(cfg.bound_secs);
    info!(
        bound_secs = cfg.bound_secs,
        interval_secs = every.as_secs(),
        "unserved-class check running"
    );
    let mut clocks = Clocks::default();
    loop {
        tokio::time::sleep(every).await;
        if !is_leader.load(Ordering::SeqCst) {
            clocks.reset();
            continue;
        }
        if let Err(e) = pass(&pool, &cfg, &mut clocks, Instant::now(), &metrics, &is_leader).await {
            warn!(error = %e, "unserved-class check failed: its clocks start again");
            clocks.reset();
        }
    }
}

/// One check at `now`. Returns `(class, task_id)` of each task it failed.
///
/// A due class's tasks are failed a batch at a time, and the next batch is
/// read only while the last was whole, failed something, and this engine is
/// still the leader. A whole batch that failed nothing was refused by the
/// write's own check: the class came to be served after the read (a runner
/// session opened, a scaler asked). Reading it again would find the same
/// rows and refuse them again, for as long as that lasts, and then fail them
/// all the moment it lapsed, with no new bound waited. So the class's clock
/// is dropped instead, and it must be seen unserved for the whole bound
/// again.
pub(crate) async fn pass(
    pool: &db::Pool,
    cfg: &Config,
    clocks: &mut Clocks,
    now: Instant,
    metrics: &Metrics,
    is_leader: &AtomicBool,
) -> anyhow::Result<Vec<(String, String)>> {
    let backlog = db::ready_backlog_by_class(pool).await?;
    if backlog.is_empty() {
        clocks.reset();
        return Ok(vec![]);
    }
    let waiting: Vec<String> = backlog.into_iter().map(|b| b.runner_class).collect();

    // The ask window is the bound: a scaler that asked within it serves.
    let inputs = db::served_inputs(pool, &cfg.holder, &cfg.own_classes, cfg.bound_secs).await?;
    if !inputs.own_live {
        // Before the first heartbeat, or with this engine's row lapsed: what
        // is live cannot be trusted to include this engine.
        warn!("this engine's own engine_presence row is not live: the unserved check waits");
        clocks.reset();
        return Ok(vec![]);
    }
    let served = unserved::served(&inputs);
    let bound = Duration::from_secs(cfg.bound_secs);
    let due = clocks.observe(now, &waiting, &served, bound);

    let mut failed = Vec::new();
    for class in due {
        // A task's own ready age is on the wall clock, as `scheduled_at` is.
        let cutoff = (chrono::Utc::now() - chrono::TimeDelta::seconds(cfg.bound_secs as i64))
            .to_rfc3339();
        let why = unserved::reason(&class, cfg.bound_secs);
        loop {
            let pass = db::fail_unserved_ready(pool, &class, &cutoff, &why, cfg.bound_secs).await?;
            let progressed = !pass.done.is_empty();
            for task_id in pass.done {
                warn!(
                    %task_id,
                    runner_class = %class,
                    unserved_secs = cfg.bound_secs,
                    "a ready task's runner class has had no engine or runner serving it for \
                     DAGRON_UNSERVED_SECS — failed (not retried)"
                );
                metrics.inc_unserved_failure(&class);
                metrics.inc_fault(FaultClass::Config);
                failed.push((class.clone(), task_id));
            }
            if !pass.full {
                break;
            }
            if !progressed {
                info!(
                    runner_class = %class,
                    "a whole batch of an unserved class's tasks was served at the write: \
                     its clock starts again"
                );
                clocks.forget(&class);
                break;
            }
            if !is_leader.load(Ordering::SeqCst) {
                return Ok(failed);
            }
        }
    }
    Ok(failed)
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use dagron_core::dag::DagGraph;
    use dagron_core::models::MetricsSnapshot;
    use dagron_core::unserved::REASON_MARK;

    const LONG_AGO: &str = "2000-01-01T00:00:00+00:00";
    static LEADER: AtomicBool = AtomicBool::new(true);

    struct Fixture(std::path::PathBuf, db::Pool);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    async fn fresh() -> Fixture {
        let path =
            std::env::temp_dir().join(format!("module54_unserved_engine_{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        Fixture(path, pool)
    }

    /// A run whose first task, of `class`, is ready, with a dependent; the
    /// first task's id.
    async fn ready_task(pool: &db::Pool, class: &str) -> String {
        let yaml = format!(
            "name: orphan\ntasks:\n  - name: a\n    runner_class: {class}\n    command: [\"true\"]\n  \
             - name: b\n    command: [\"true\"]\n    depends_on: [a]\n"
        );
        let run = db::create_run(pool, &DagGraph::from_yaml(&yaml).unwrap(), &yaml).await.unwrap();
        db::advance_ready_tasks(pool).await.unwrap();
        sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = ? AND name = 'a'")
            .bind(run)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn backdate(pool: &db::Pool, id: &str, at: &str) {
        sqlx::query("UPDATE task_runs SET scheduled_at = ? WHERE id = ?")
            .bind(at)
            .bind(id)
            .execute(pool)
            .await
            .unwrap();
    }

    async fn status_and_output(pool: &db::Pool, id: &str) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, output FROM task_runs WHERE id = ?")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn config(bound_secs: u64, own: &[&str]) -> Config {
        Config {
            bound_secs,
            holder: "engine".into(),
            own_classes: own.iter().map(|c| c.to_string()).collect(),
        }
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// A class this engine does not serve fails once it has been unserved
    /// for the bound: the task failed, its end queued, both counters moved.
    #[tokio::test]
    async fn an_orphan_class_fails_after_the_bound() {
        let fx = fresh().await;
        let pool = &fx.1;
        let id = ready_task(pool, "cpu").await;
        backdate(pool, &id, LONG_AGO).await;
        let (cfg, metrics, mut clocks, t0) = (config(2, &["gpu"]), Metrics::new(), Clocks::default(), Instant::now());

        assert!(pass(pool, &cfg, &mut clocks, t0, &metrics, &LEADER).await.unwrap().is_empty(), "the clock starts");
        assert!(clocks.since("cpu").is_some());
        let failed = pass(pool, &cfg, &mut clocks, t0 + secs(3), &metrics, &LEADER).await.unwrap();
        assert_eq!(failed, [("cpu".to_string(), id.clone())]);

        let (status, output) = status_and_output(pool, &id).await;
        assert_eq!(status, "failed");
        let output = output.unwrap();
        assert!(output.contains(REASON_MARK) && output.contains("cpu"), "{output}");

        let text = metrics.render(&MetricsSnapshot::default(), None);
        assert!(text.contains("scheduler_unserved_failures_total{runner_class=\"cpu\"} 1"), "{text}");
        assert!(
            text.lines().any(|l| l.starts_with("scheduler_task_faults_total{class=\"config\"")
                && l.ends_with(" 1")),
            "{text}"
        );

        let ends: Vec<(String, bool)> = db::claim_finishes(pool, "test", 10)
            .await
            .unwrap()
            .into_iter()
            .map(|f| (f.task_id, f.succeeded))
            .collect();
        assert_eq!(ends, [(id, false)], "the run fails as on any failure");
    }

    /// Busy is not unserved: a class this engine serves waits however long.
    #[tokio::test]
    async fn a_served_but_busy_class_never_fails() {
        let fx = fresh().await;
        let pool = &fx.1;
        let id = ready_task(pool, "gpu").await;
        backdate(pool, &id, LONG_AGO).await;
        let (cfg, metrics, mut clocks, t0) = (config(2, &["gpu"]), Metrics::new(), Clocks::default(), Instant::now());
        for t in [t0, t0 + secs(10 * 3600)] {
            assert!(pass(pool, &cfg, &mut clocks, t, &metrics, &LEADER).await.unwrap().is_empty());
        }
        assert!(clocks.since("gpu").is_none());
        assert_eq!(status_and_output(pool, &id).await.0, "ready");
    }

    /// An engine with no RUNNER_CLASSES claims every class.
    #[tokio::test]
    async fn an_engine_with_no_classes_serves_every_class() {
        let fx = fresh().await;
        let pool = &fx.1;
        let id = ready_task(pool, "cpu").await;
        backdate(pool, &id, LONG_AGO).await;
        let (cfg, metrics, mut clocks, t0) = (config(2, &[]), Metrics::new(), Clocks::default(), Instant::now());
        for t in [t0, t0 + secs(3), t0 + secs(3600)] {
            assert!(pass(pool, &cfg, &mut clocks, t, &metrics, &LEADER).await.unwrap().is_empty());
        }
        assert_eq!(status_and_output(pool, &id).await.0, "ready");
    }

    /// The class's clock is not the task's: a task ready for less than the
    /// bound waits out its own time, then fails.
    #[tokio::test]
    async fn a_task_ready_less_than_the_bound_waits_out_its_own_time() {
        let fx = fresh().await;
        let pool = &fx.1;
        let id = ready_task(pool, "cpu").await;
        backdate(pool, &id, &chrono::Utc::now().to_rfc3339()).await;
        let (cfg, metrics, mut clocks, t0) = (config(2, &["gpu"]), Metrics::new(), Clocks::default(), Instant::now());
        assert!(pass(pool, &cfg, &mut clocks, t0, &metrics, &LEADER).await.unwrap().is_empty());
        assert!(
            pass(pool, &cfg, &mut clocks, t0 + secs(3600), &metrics, &LEADER).await.unwrap().is_empty(),
            "the class is due, the task is not"
        );
        assert_eq!(status_and_output(pool, &id).await.0, "ready");
        backdate(pool, &id, LONG_AGO).await;
        let failed = pass(pool, &cfg, &mut clocks, t0 + secs(3601), &metrics, &LEADER).await.unwrap();
        assert_eq!(failed, [("cpu".to_string(), id)]);
    }

    /// A reset clock (as on a leader change) counts the bound again from
    /// the next check.
    #[tokio::test]
    async fn a_reset_clock_waits_again() {
        let fx = fresh().await;
        let pool = &fx.1;
        let id = ready_task(pool, "cpu").await;
        backdate(pool, &id, LONG_AGO).await;
        let (cfg, metrics, mut clocks, t0) = (config(2, &["gpu"]), Metrics::new(), Clocks::default(), Instant::now());
        // Due by the clock, observed without failing (as the loop's own
        // observation would be before a leadership loss).
        let served = unserved::served(&db::served_inputs(pool, "engine", &cfg.own_classes, 2).await.unwrap());
        clocks.observe(t0, &["cpu".to_string()], &served, secs(2));
        assert_eq!(clocks.observe(t0 + secs(3), &["cpu".to_string()], &served, secs(2)), ["cpu"]);

        clocks.reset();
        let t = t0 + secs(3);
        assert!(pass(pool, &cfg, &mut clocks, t, &metrics, &LEADER).await.unwrap().is_empty(), "the clock starts again");
        assert_eq!(status_and_output(pool, &id).await.0, "ready");
        let failed = pass(pool, &cfg, &mut clocks, t + secs(2), &metrics, &LEADER).await.unwrap();
        assert_eq!(failed, [("cpu".to_string(), id)]);
    }
}

#[cfg(all(test, feature = "postgres"))]
mod pg_tests {
    use super::*;
    use dagron_core::dag::DagGraph;
    use dagron_core::presence::Advert;
    use sqlx::{Connection, PgConnection};

    /// A database of its own on `TEST_DATABASE_URL`'s server, dropped after.
    struct OwnDatabase {
        admin_url: String,
        name: String,
        url: String,
    }

    impl OwnDatabase {
        async fn new() -> Option<Self> {
            let admin_url = std::env::var("TEST_DATABASE_URL").ok().filter(|u| !u.trim().is_empty())?;
            let name = format!("unserved_engine_{}", uuid::Uuid::new_v4().simple());
            let mut admin = PgConnection::connect(&admin_url).await.unwrap();
            sqlx::query(&format!("CREATE DATABASE {name}")).execute(&mut admin).await.unwrap();
            let _ = admin.close().await;
            let (head, query) = admin_url.split_once('?').unwrap_or((admin_url.as_str(), ""));
            let (server, _) = head.rsplit_once('/').unwrap();
            let url = if query.is_empty() { format!("{server}/{name}") } else { format!("{server}/{name}?{query}") };
            Some(Self { admin_url, name, url })
        }
    }

    impl Drop for OwnDatabase {
        fn drop(&mut self) {
            let (admin_url, name) = (self.admin_url.clone(), self.name.clone());
            let _ = std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                    if let Ok(mut admin) = PgConnection::connect(&admin_url).await {
                        let _ = sqlx::query(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                            .execute(&mut admin)
                            .await;
                    }
                })
            })
            .join();
        }
    }

    /// A whole batch of a due class that comes to be served between the
    /// leader's read and the write is refused at the write. The check must
    /// not read it again and again while the class stays served (and then
    /// fail it all at once when serving lapses): it returns, and the class's
    /// clock starts again.
    #[tokio::test]
    async fn a_whole_batch_served_at_the_write_ends_the_pass() {
        let Some(own) = OwnDatabase::new().await else {
            eprintln!("TEST_DATABASE_URL unset - skipping a live-datastore test");
            return;
        };
        let pool = db::init_pool(&own.url).await.unwrap();
        let n = db::SWEEP_BATCH as usize + 1;
        let mut yaml = String::from("name: orphans\ntasks:\n");
        for i in 0..n {
            yaml.push_str(&format!("  - name: t{i:03}\n    runner_class: tpu\n    command: [\"true\"]\n"));
        }
        db::create_run(&pool, &DagGraph::from_yaml(&yaml).unwrap(), &yaml).await.unwrap();
        db::advance_ready_tasks(&pool).await.unwrap();
        sqlx::query("UPDATE task_runs SET scheduled_at = '2000-01-01T00:00:00+00:00'")
            .execute(&pool)
            .await
            .unwrap();
        // The first row the check will write, ready longest.
        let first: String = sqlx::query_scalar("SELECT id FROM task_runs ORDER BY id LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE task_runs SET scheduled_at = '1999-01-01T00:00:00+00:00' WHERE id = $1")
            .bind(&first)
            .execute(&pool)
            .await
            .unwrap();
        let advert = Advert {
            holder: "engine".into(),
            executor: "docker".into(),
            confines: false,
            runner_classes: vec!["gpu".into()],
            version: "0.13.0".into(),
        };
        db::heartbeat_engine_presence(&pool, &advert, 600).await.unwrap();

        let cfg = Config { bound_secs: 60, holder: "engine".into(), own_classes: vec![] };
        let (metrics, mut clocks, t0) = (Metrics::new(), Clocks::default(), Instant::now());
        let leader = AtomicBool::new(true);
        assert!(pass(&pool, &cfg, &mut clocks, t0, &metrics, &leader).await.unwrap().is_empty());
        assert_eq!(clocks.since("tpu"), Some(t0), "unserved: its clock starts");

        // Hold the first row, so the check's first write waits on it; a
        // scaler asks for `tpu` meanwhile, then the row is let go.
        let mut hold = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM task_runs WHERE id = $1 FOR UPDATE")
            .bind(&first)
            .execute(&mut *hold)
            .await
            .unwrap();
        let check = {
            let pool = pool.clone();
            tokio::spawn(async move {
                let leader = AtomicBool::new(true);
                let failed = pass(&pool, &cfg, &mut clocks, t0 + Duration::from_secs(60), &metrics, &leader).await;
                (failed, clocks)
            })
        };
        tokio::time::sleep(Duration::from_millis(500)).await;
        db::stamp_class_asks(&pool, &["tpu".to_string()]).await.unwrap();
        hold.commit().await.unwrap();

        let (failed, clocks) = tokio::time::timeout(Duration::from_secs(60), check)
            .await
            .expect("the pass returns")
            .unwrap();
        // The first write may have begun before the ask, and fail its task;
        // every write after it sees the ask.
        let failed = failed.unwrap();
        assert!(failed.len() <= 1, "{} failed", failed.len());
        let ready: i64 = sqlx::query_scalar("SELECT count(*) FROM task_runs WHERE status = 'ready'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(ready as usize, n - failed.len());
        assert_eq!(clocks.since("tpu"), None, "its clock starts again");
        pool.close().await;
    }
}
