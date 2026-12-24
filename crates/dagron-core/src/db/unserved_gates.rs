//! Ready tasks of a runner class nothing serves ([`crate::unserved`]), the
//! store's half, on either backend: this file is included by both, as
//! `attest_gates.rs` is. SQLite runs each on a file of its own; Postgres on a
//! database of its own (`TEST_DATABASE_URL`, skipped without it).

use super::*;
use crate::dag::DagGraph;
use crate::unserved::REASON_MARK;

#[cfg(feature = "sqlite")]
struct Fixture(std::path::PathBuf);
#[cfg(feature = "sqlite")]
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(feature = "sqlite")]
async fn fresh() -> Option<(Fixture, Pool)> {
    let path = std::env::temp_dir().join(format!("module54_unserved_{}.db", uuid::Uuid::new_v4()));
    let pool = crate::db::init_pool(path.to_str().unwrap()).await.unwrap();
    Some((Fixture(path), pool))
}

#[cfg(feature = "postgres")]
async fn fresh() -> Option<(super::migration_lock_tests::OwnDatabase, Pool)> {
    let db = super::migration_lock_tests::OwnDatabase::new().await?;
    let pool = crate::db::init_pool(&db.url).await.unwrap();
    Some((db, pool))
}

const YAML: &str = "name: orphan\ntasks:\n  - name: a\n    runner_class: tpu\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n    depends_on: [a]\n";

const LONG_AGO: &str = "2000-01-01T00:00:00+00:00";
const BOUND: u64 = 900;

/// A run of the orphan workflow with `a` ready, and the ids of `a` and `b`.
async fn orphan(pool: &Pool) -> (String, String) {
    let run = create_run(pool, &DagGraph::from_yaml(YAML).unwrap(), YAML).await.unwrap();
    advance_ready_tasks(pool).await.unwrap();
    let id = |name: &'static str| {
        let run = run.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT id FROM task_runs WHERE run_id = $1 AND name = $2")
                .bind(run)
                .bind(name)
                .fetch_one(pool)
                .await
                .unwrap()
        }
    };
    (id("a").await, id("b").await)
}

async fn backdate(pool: &Pool, id: &str, at: &str) {
    sqlx::query("UPDATE task_runs SET scheduled_at = $1 WHERE id = $2")
        .bind(at)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

fn cutoff() -> String {
    (chrono::Utc::now() - chrono::TimeDelta::seconds(BOUND as i64)).to_rfc3339()
}

async fn fail(pool: &Pool, class: &str) -> Vec<String> {
    let why = crate::unserved::reason(class, BOUND);
    fail_unserved_ready(pool, class, &cutoff(), &why, BOUND).await.unwrap().done
}

async fn status(pool: &Pool, id: &str) -> String {
    sqlx::query_scalar("SELECT status FROM task_runs WHERE id = $1").bind(id).fetch_one(pool).await.unwrap()
}

#[tokio::test]
async fn an_unserved_ready_task_fails_naming_its_class_and_its_run_fails() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, b) = orphan(&pool).await;
    assert_eq!(status(&pool, &a).await, "ready");
    backdate(&pool, &a, LONG_AGO).await;
    assert_eq!(fail(&pool, "tpu").await, [a.clone()]);

    type Row = (String, Option<String>, Option<String>, Option<String>, Option<String>);
    let (st, output, fault, confidence, finished): Row = sqlx::query_as(
        "SELECT status, output, fault_class, fault_confidence, finished_at FROM task_runs WHERE id = $1",
    )
    .bind(&a)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(st, "failed");
    let output = output.unwrap();
    assert!(output.contains(REASON_MARK) && output.contains("tpu"), "{output}");
    assert_eq!((fault.as_deref(), confidence.as_deref()), (Some("config"), Some("high")));
    assert!(finished.is_some());

    let deps: i64 = sqlx::query_scalar("SELECT remaining_deps FROM task_runs WHERE id = $1")
        .bind(&b)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(deps, 0, "its dependent is released");
    advance_ready_tasks(&pool).await.unwrap();
    assert_eq!(status(&pool, &b).await, "skipped");
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), [(a, false)], "its end is counted, once");
}

#[tokio::test]
async fn a_task_ready_less_than_the_bound_waits() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, &chrono::Utc::now().to_rfc3339()).await;
    assert!(fail(&pool, "tpu").await.is_empty());
    assert_eq!(status(&pool, &a).await, "ready");
}

#[tokio::test]
async fn a_task_in_backoff_is_not_waiting() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, &(chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339()).await;
    assert!(fail(&pool, "tpu").await.is_empty());
    assert_eq!(status(&pool, &a).await, "ready");
}

#[tokio::test]
async fn a_task_of_another_class_is_left() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, LONG_AGO).await;
    assert!(fail(&pool, "gpu").await.is_empty());
    assert_eq!(status(&pool, &a).await, "ready");
}

#[tokio::test]
async fn a_claimed_task_is_left() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, LONG_AGO).await;
    let claimed = claim_ready_classes(&pool, "e", 10, &["tpu".to_string()], &Default::default()).await.unwrap();
    assert_eq!(claimed.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(), [a.as_str()]);
    assert!(fail(&pool, "tpu").await.is_empty());
    assert_eq!(status(&pool, &a).await, "running");
    assert!(take_finishes(&pool, 10).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_second_pass_fails_nothing_again() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, LONG_AGO).await;
    assert_eq!(fail(&pool, "tpu").await, [a.clone()]);
    assert!(fail(&pool, "tpu").await.is_empty());
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), [(a, false)]);
}

/// The write is guarded on the version the task was read at: a claim given
/// back since (the version moved, the task ready again) leaves it to the
/// next pass.
#[tokio::test]
async fn a_version_moved_since_the_read_is_left() {
    let Some((_db, pool)) = fresh().await else { return };
    let (a, _) = orphan(&pool).await;
    backdate(&pool, &a, LONG_AGO).await;
    let read: i64 = sqlx::query_scalar("SELECT version FROM task_runs WHERE id = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE task_runs SET status = 'running', claimed_by = 'e', version = version + 1 WHERE id = $1")
        .bind(&a)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE task_runs SET status = 'ready', claimed_by = NULL, version = version + 1 WHERE id = $1")
        .bind(&a)
        .execute(&pool)
        .await
        .unwrap();
    let why = crate::unserved::reason("tpu", BOUND);
    assert!(!fail_unserved_task(&pool, &a, read, "tpu", &cutoff(), &why, BOUND).await.unwrap());
    assert_eq!(status(&pool, &a).await, "ready");
    assert!(take_finishes(&pool, 10).await.unwrap().is_empty());
    assert_eq!(fail(&pool, "tpu").await, [a], "read again, it is failed");
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_serves_its_own_classes() {
    let Some((_db, pool)) = fresh().await else { return };
    let got = served_inputs(&pool, "e", &["gpu".to_string()], BOUND).await.unwrap();
    assert_eq!(got.engines, [vec!["gpu".to_string()]]);
    assert!(got.own_live);
    assert!(got.session_labels.is_empty() && got.asked.is_empty());
    stamp_class_asks(&pool, &["tpu".to_string()]).await.unwrap();
    assert!(served_inputs(&pool, "e", &[], BOUND).await.unwrap().asked.is_empty(), "nothing is kept");
}

#[cfg(feature = "postgres")]
mod live {
    use super::*;
    use crate::presence::Advert;

    fn advert(holder: &str, classes: &[&str]) -> Advert {
        Advert {
            holder: holder.into(),
            executor: "docker".into(),
            confines: false,
            runner_classes: classes.iter().map(|c| c.to_string()).collect(),
            version: "0.13.0".into(),
        }
    }

    fn classes(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// A runner, revoked where `revoked`, with a session labelled `labels`
    /// whose lease runs `lease_secs` from now (back, where negative),
    /// draining where `draining`.
    async fn session(pool: &Pool, id: &str, labels: &[&str], lease_secs: i64, draining: bool, revoked: bool) {
        let now = chrono::Utc::now();
        sqlx::query(
            "INSERT INTO runners (id, name, prefix, token_hash, labels, capacity, created_at, revoked_at)
             VALUES ($1, $1, $1, 'h', $2, 1, $3, $4)",
        )
        .bind(id)
        .bind(classes(labels))
        .bind(now.to_rfc3339())
        .bind(revoked.then(|| now.to_rfc3339()))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO runner_sessions
                 (id, runner_id, holder, labels, capacity, protocol, secrets, lease_expires_at, started_at, draining_at)
             VALUES ($1, $2, $3, $4, 1, 1, 'server', $5, $6, $7)",
        )
        .bind(format!("s-{id}"))
        .bind(id)
        .bind(format!("runner:{id}/s-{id}"))
        .bind(classes(labels))
        .bind((now + chrono::TimeDelta::seconds(lease_secs)).to_rfc3339())
        .bind(now.to_rfc3339())
        .bind(draining.then(|| now.to_rfc3339()))
        .execute(pool)
        .await
        .unwrap();
    }

    async fn asked_at(pool: &Pool, class: &str) -> Option<String> {
        sqlx::query_scalar("SELECT asked_at FROM runner_class_asks WHERE runner_class = $1")
            .bind(class)
            .fetch_optional(pool)
            .await
            .unwrap()
    }

    /// A claim that holds the row when the write comes wins: the write waits
    /// on its lock, then finds the task running and leaves it.
    #[tokio::test]
    async fn a_claim_that_holds_the_row_wins_the_race() {
        let Some((_db, pool)) = fresh().await else { return };
        let (a, _) = orphan(&pool).await;
        backdate(&pool, &a, LONG_AGO).await;
        let mut claim = pool.begin().await.unwrap();
        sqlx::query("UPDATE task_runs SET status = 'running', claimed_by = 'e', version = version + 1 WHERE id = $1")
            .bind(&a)
            .execute(&mut *claim)
            .await
            .unwrap();
        let racer = {
            let pool = pool.clone();
            tokio::spawn(async move { fail(&pool, "tpu").await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        claim.commit().await.unwrap();
        assert!(racer.await.unwrap().is_empty());
        let (st, by): (String, Option<String>) =
            sqlx::query_as("SELECT status, claimed_by FROM task_runs WHERE id = $1")
                .bind(&a)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((st.as_str(), by.as_deref()), ("running", Some("e")));
        assert!(take_finishes(&pool, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn served_inputs_read_the_live_engines_sessions_and_asks() {
        let Some((_db, pool)) = fresh().await else { return };
        let empty = served_inputs(&pool, "leader", &[], BOUND).await.unwrap();
        assert_eq!(empty, crate::unserved::ServedInputs::default(), "nothing live");

        heartbeat_engine_presence(&pool, &advert("leader", &["gpu"]), 60).await.unwrap();
        heartbeat_engine_presence(&pool, &advert("gone", &[]), 60).await.unwrap();
        sqlx::query("UPDATE engine_presence SET expires_at = $1 WHERE holder = 'gone'")
            .bind(LONG_AGO)
            .execute(&pool)
            .await
            .unwrap();
        // `own_classes` is SQLite's: here the engine's own row says.
        let got = served_inputs(&pool, "leader", &classes(&["arm"]), BOUND).await.unwrap();
        assert_eq!(got.engines, [classes(&["gpu"])], "a lapsed row is not counted");
        assert!(got.own_live);
        assert!(!served_inputs(&pool, "other", &[], BOUND).await.unwrap().own_live);
        assert!(!served_inputs(&pool, "gone", &[], BOUND).await.unwrap().own_live, "lapsed");

        session(&pool, "live", &["tpu", "arm"], 90, false, false).await;
        session(&pool, "draining", &["drain"], 90, true, false).await;
        session(&pool, "lapsed", &["lapse"], -5, false, false).await;
        session(&pool, "revoked", &["revoke"], 90, false, true).await;
        let got = served_inputs(&pool, "leader", &[], BOUND).await.unwrap();
        assert_eq!(got.session_labels, classes(&["arm", "tpu"]));

        stamp_class_asks(&pool, &classes(&["tpu"])).await.unwrap();
        assert_eq!(served_inputs(&pool, "leader", &[], BOUND).await.unwrap().asked, classes(&["tpu"]));
        sqlx::query("UPDATE runner_class_asks SET asked_at = $1").bind(LONG_AGO).execute(&pool).await.unwrap();
        assert!(served_inputs(&pool, "leader", &[], BOUND).await.unwrap().asked.is_empty(), "asked too long ago");
    }

    #[tokio::test]
    async fn a_repeated_ask_within_five_seconds_writes_nothing() {
        let Some((_db, pool)) = fresh().await else { return };
        stamp_class_asks(&pool, &[]).await.unwrap();
        stamp_class_asks(&pool, &classes(&["tpu"])).await.unwrap();
        let first = asked_at(&pool, "tpu").await.expect("stamped");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let xmax = || async {
            sqlx::query_scalar::<_, String>("SELECT xmax::text FROM runner_class_asks WHERE runner_class = 'tpu'")
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        let locked_by = xmax().await;
        stamp_class_asks(&pool, &classes(&["tpu", "gpu"])).await.unwrap();
        assert_eq!(asked_at(&pool, "tpu").await, Some(first.clone()), "within 5 s: not written");
        assert_eq!(xmax().await, locked_by, "within 5 s: not even locked");
        assert!(asked_at(&pool, "gpu").await.is_some(), "a class not asked for before is");
        let old = (chrono::DateTime::parse_from_rfc3339(&first).unwrap() - chrono::TimeDelta::seconds(10)).to_rfc3339();
        sqlx::query("UPDATE runner_class_asks SET asked_at = $1 WHERE runner_class = 'tpu'")
            .bind(&old)
            .execute(&pool)
            .await
            .unwrap();
        stamp_class_asks(&pool, &classes(&["tpu"])).await.unwrap();
        assert!(asked_at(&pool, "tpu").await.unwrap() > old, "older than 5 s: written");
    }

    /// The served set is checked again in the write: what comes up between
    /// the leader's read and the write wins. Each alone keeps the task.
    #[tokio::test]
    async fn a_class_served_at_the_write_is_left() {
        type Setup = fn(Pool) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
        let cases: [(&str, Setup); 4] = [
            ("a live session labelled with it", |pool| Box::pin(async move { session(&pool, "r", &["tpu"], 90, false, false).await })),
            ("an engine with no classes", |pool| {
                Box::pin(async move { heartbeat_engine_presence(&pool, &advert("e", &[]), 60).await.unwrap() })
            }),
            ("an engine listing it", |pool| {
                Box::pin(async move { heartbeat_engine_presence(&pool, &advert("e", &["gpu", "tpu"]), 60).await.unwrap() })
            }),
            ("an ask for it now", |pool| Box::pin(async move { stamp_class_asks(&pool, &classes(&["tpu"])).await.unwrap() })),
        ];
        for (what, setup) in cases {
            let Some((_db, pool)) = fresh().await else { return };
            let (a, _) = orphan(&pool).await;
            backdate(&pool, &a, LONG_AGO).await;
            setup(pool.clone()).await;
            assert!(fail(&pool, "tpu").await.is_empty(), "{what}");
            assert_eq!(status(&pool, &a).await, "ready", "{what}");
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn an_engine_row_for_other_classes_does_not_serve() {
        let Some((_db, pool)) = fresh().await else { return };
        let (a, _) = orphan(&pool).await;
        backdate(&pool, &a, LONG_AGO).await;
        heartbeat_engine_presence(&pool, &advert("e", &["gpu"]), 60).await.unwrap();
        session(&pool, "r", &["gpu"], 90, false, false).await;
        assert_eq!(fail(&pool, "tpu").await, [a]);
    }

    /// What no longer serves does not keep the task: a draining session, a
    /// lapsed one, a revoked runner's, a lapsed engine with no classes, and an
    /// ask older than the window.
    #[tokio::test]
    async fn what_no_longer_serves_does_not_keep_the_task() {
        let Some((_db, pool)) = fresh().await else { return };
        let (a, _) = orphan(&pool).await;
        backdate(&pool, &a, LONG_AGO).await;
        session(&pool, "draining", &["tpu"], 90, true, false).await;
        session(&pool, "lapsed", &["tpu"], -5, false, false).await;
        session(&pool, "revoked", &["tpu"], 90, false, true).await;
        heartbeat_engine_presence(&pool, &advert("gone", &[]), 60).await.unwrap();
        sqlx::query("UPDATE engine_presence SET expires_at = $1").bind(LONG_AGO).execute(&pool).await.unwrap();
        stamp_class_asks(&pool, &classes(&["tpu"])).await.unwrap();
        sqlx::query("UPDATE runner_class_asks SET asked_at = $1").bind(LONG_AGO).execute(&pool).await.unwrap();
        assert_eq!(fail(&pool, "tpu").await, [a]);
    }
}
