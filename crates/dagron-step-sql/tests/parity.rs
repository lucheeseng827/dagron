//! `dagron-step-sql parity` against a live Postgres: the checksum shown to catch a
//! dropped, a duplicated and a changed row, and to pass what a copy leaves equal.
//!
//! Needs a server: `TEST_DATABASE_URL` (what `scripts/ci-test.sh` starts in CI)
//! or `DAGRON_STEP_SQL_PG_URL`, e.g. `postgresql://postgres@127.0.0.1:5432/postgres`.
//! A password in the URL is passed as `SQL_PASSWORD` / `PARITY_*_PASSWORD`, as a task
//! would pass it.
//! Without one each test says so and passes, like the gateway's live tests. Every
//! test works in two schemas of its own and drops them. Never point it at a
//! database you care about: it writes.
//!
//! Both sides are Postgres here, which proves the comparison and the Postgres
//! canonical forms. The other stores' forms are rendered by the same code and
//! pinned by the unit tests in `src/parity.rs`, but they are not executed here.

#![cfg(feature = "postgres")]

mod support;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use support::{split_password, url};

/// A pair of schemas, `<name>_src` and `<name>_dst`, dropped on drop.
struct Pair {
    url: String,
    password: Option<String>,
    src: String,
    dst: String,
}

impl Pair {
    fn new(url: &str, name: &str) -> Pair {
        let base = format!("parity_{name}_{}", std::process::id());
        let (url, password) = split_password(url);
        let pair = Pair { url, password, src: format!("{base}_src"), dst: format!("{base}_dst") };
        pair.sql(&format!(
            "DROP SCHEMA IF EXISTS {s} CASCADE; DROP SCHEMA IF EXISTS {d} CASCADE; CREATE SCHEMA {s}; CREATE SCHEMA {d};",
            s = pair.src,
            d = pair.dst
        ));
        pair
    }

    /// Run a script through the step itself, so the test needs no client.
    fn sql(&self, script: &str) {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
            .env_clear()
            .env("LOG_LEVEL", "warn")
            .env("SQL_ENGINE", "postgres")
            .env("SQL_DSN", &self.url)
            .envs(self.password.iter().map(|p| ("SQL_PASSWORD", p)))
            .env("SQL_MODE", "script")
            .env("SQL_STATEMENT", script)
            .output()
            .unwrap();
        assert!(out.status.success(), "setup failed: {}\n{script}", String::from_utf8_lossy(&out.stderr));
    }

    /// The events table on both sides, the target a copy of the source.
    fn seeded(url: &str, name: &str) -> Pair {
        let pair = Pair::new(url, name);
        pair.sql(&format!(
            "CREATE TABLE {s}.events (dt date, user_id bigint, n integer, amount numeric(10,2), ts timestamp, \
               tstz timestamptz, ok boolean, score double precision, note text);
             INSERT INTO {s}.events VALUES
               ('2026-06-20', 1, 3, 1.50, '2026-06-20 12:00:00.123456', '2026-06-20 12:00:00+02', true, 0.1, 'a|b'),
               ('2026-06-20', 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
               ('2026-06-20', 3, 7, 10.00, '2026-06-20 00:00:00', '2026-06-20 00:00:00+00', false, 1e20, 'ünïcode'),
               ('2026-06-21', 4, 1, 2.25, '2026-06-21 01:02:03', '2026-06-21 01:02:03+00', true, -2.5, 'other day');
             CREATE TABLE {d}.events AS SELECT * FROM {s}.events;",
            s = pair.src,
            d = pair.dst
        ));
        pair
    }

    fn parity(&self, extra: &[(&str, &str)]) -> Output {
        self.command(extra).output().unwrap()
    }

    fn command(&self, extra: &[(&str, &str)]) -> std::process::Command {
        let pred = "dt IN (DATE '2026-06-20')";
        let mut step = std::process::Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"));
        step.arg("parity")
            .env_clear()
            .env("LOG_LEVEL", "warn")
            .envs([
                ("PARITY_SOURCE_ENGINE", "postgres"),
                ("PARITY_SOURCE_DSN", self.url.as_str()),
                ("PARITY_SOURCE_SCHEMA", self.src.as_str()),
                ("PARITY_SOURCE_TABLE", "events"),
                ("PARITY_SOURCE_WHERE", pred),
                ("PARITY_TARGET_ENGINE", "postgres"),
                ("PARITY_TARGET_DSN", self.url.as_str()),
                ("PARITY_TARGET_SCHEMA", self.dst.as_str()),
                ("PARITY_TARGET_TABLE", "events"),
                ("PARITY_TARGET_WHERE", pred),
            ])
            .envs(self.password.iter().flat_map(|p| [("PARITY_SOURCE_PASSWORD", p), ("PARITY_TARGET_PASSWORD", p)]))
            .envs(extra.iter().copied());
        step
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let _ = std::process::Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
            .env_clear()
            .env("SQL_ENGINE", "postgres")
            .env("SQL_DSN", &self.url)
            .envs(self.password.iter().map(|p| ("SQL_PASSWORD", p)))
            .env("SQL_MODE", "script")
            .env("SQL_STATEMENT", format!("DROP SCHEMA IF EXISTS {} CASCADE; DROP SCHEMA IF EXISTS {} CASCADE;", self.src, self.dst))
            .output();
    }
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn assert_equal(out: &Output) {
    assert_eq!(out.status.code(), Some(0), "expected equal: {}", stderr(out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.lines().any(|l| l.starts_with("equal: 3 row(s)")), "{stdout}");
}

fn assert_different(out: &Output, needle: &str) {
    assert_eq!(out.status.code(), Some(2), "expected different (exit 2): {}", stderr(out));
    assert!(stderr(out).contains(needle), "expected {needle:?} in: {}", stderr(out));
}

#[test]
fn a_faithful_copy_is_shown_equal() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "equal");
    assert_equal(&pair.parity(&[]));
}

#[test]
fn a_changed_value_is_caught() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "changed");
    pair.sql(&format!("UPDATE {}.events SET amount = 1.51 WHERE user_id = 1", pair.dst));
    let out = pair.parity(&[]);
    assert_different(&out, "checksums differ");
    // Narrowed: the changed row is one of each, old on the source, new on the target.
    let e = stderr(&out);
    assert!(e.contains("1 row(s) on the source only, 1 on the target only"), "{e}");
    let shown = |label: &str| e.lines().filter(|l| l.trim_start().starts_with(label)).collect::<Vec<_>>().join("\n");
    assert!(shown("source only").contains(r#""amount":"1.50""#) && shown("source only").contains(r#""user_id":"1""#), "{e}");
    assert!(shown("target only").contains(r#""amount":"1.51""#), "{e}");
}

#[test]
fn a_duplicated_row_is_caught() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "duplicated");
    pair.sql(&format!("INSERT INTO {d}.events SELECT * FROM {d}.events WHERE user_id = 3", d = pair.dst));
    let out = pair.parity(&[]);
    assert_different(&out, "the source has 3 row(s) and the target 4");
    assert!(stderr(&out).contains("0 row(s) on the source only, 1 on the target only"), "one copy more: {}", stderr(&out));
    assert!(stderr(&out).contains(r#"target only: {"amount":"10.00""#), "{}", stderr(&out));
}

#[test]
fn a_dropped_row_is_caught() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "dropped");
    pair.sql(&format!("DELETE FROM {}.events WHERE user_id = 2", pair.dst));
    let out = pair.parity(&[]);
    assert_different(&out, "the source has 3 row(s) and the target 2");
    assert!(stderr(&out).contains("1 row(s) on the source only, 0 on the target only"), "{}", stderr(&out));
    assert!(stderr(&out).contains(r#""user_id":"2""#), "the dropped row, read back: {}", stderr(&out));
}

/// Narrowing is three more reads per side; `PARITY_NARROW_ROWS=0` skips them.
#[test]
fn narrowing_can_be_turned_off() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "unnarrowed");
    pair.sql(&format!("DELETE FROM {}.events WHERE user_id = 2", pair.dst));
    let out = pair.parity(&[("PARITY_NARROW_ROWS", "0")]);
    assert_different(&out, "the source has 3 row(s) and the target 2");
    assert!(!stderr(&out).contains("parity: narrowed to"), "{}", stderr(&out));
}

/// The swap that keeps both counts: one row's NULL became an empty string.
#[test]
fn null_is_not_the_empty_string() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "null");
    pair.sql(&format!("UPDATE {}.events SET note = '' WHERE user_id = 2", pair.dst));
    assert_different(&pair.parity(&[]), "checksums differ");
}

/// Rows outside the compared partition are not compared.
#[test]
fn only_the_partition_named_is_compared() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "scoped");
    pair.sql(&format!("UPDATE {}.events SET note = 'changed' WHERE dt = '2026-06-21'", pair.dst));
    assert_equal(&pair.parity(&[]));
    let whole = pair.parity(&[("PARITY_SOURCE_WHERE", ""), ("PARITY_TARGET_WHERE", "")]);
    assert_eq!(whole.status.code(), Some(2), "the whole relation does differ: {}", stderr(&whole));
}

/// A target created with its columns in another order, and wider types, holds
/// the same values: compared by name, at the larger scale.
#[test]
fn column_order_and_a_wider_type_do_not_matter() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "reordered");
    pair.sql(&format!(
        "DROP TABLE {d}.events;
         CREATE TABLE {d}.events (note text, tstz timestamptz, ts timestamp, score double precision, ok boolean,
           amount numeric(12,4), n bigint, user_id integer, dt date);
         INSERT INTO {d}.events (note, tstz, ts, score, ok, amount, n, user_id, dt)
           SELECT note, tstz, ts, score, ok, amount, n, user_id, dt FROM {s}.events;",
        s = pair.src,
        d = pair.dst
    ));
    assert_equal(&pair.parity(&[]));
}

#[test]
fn a_missing_column_is_a_difference_and_is_named() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "missing");
    pair.sql(&format!("ALTER TABLE {}.events DROP COLUMN score", pair.dst));
    assert_different(&pair.parity(&[]), "`score` is on the source only");
}

#[test]
fn a_column_left_out_is_compared_on_neither_side_and_is_said() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "exclude");
    // Never the same twice, of a type that is not compared, and on one side only.
    pair.sql(&format!(
        "ALTER TABLE {s}.events ADD COLUMN \"Loaded_At\" timestamptz DEFAULT now(), ADD COLUMN doc jsonb;
         ALTER TABLE {d}.events ADD COLUMN loaded_at timestamptz DEFAULT now() + interval '1 hour';",
        s = pair.src,
        d = pair.dst
    ));
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-exclude-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let artifacts = ("DAGRON_ARTIFACTS", dir.to_str().unwrap());
    let report = || -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(dir.join("parity.json")).unwrap()).unwrap()
    };

    let out = pair.parity(&[("PARITY_EXCLUDE", "LOADED_AT, doc, loaded_at"), artifacts]);
    assert_equal(&out);
    let said = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(said.trim_end().ends_with(", not comparing Loaded_At, doc"), "{said}");
    assert_eq!(report()["excluded"], serde_json::json!(["Loaded_At", "doc"]));
    let compared: Vec<String> =
        report()["columns"].as_array().unwrap().iter().map(|c| c["source"].as_str().unwrap().to_lowercase()).collect();
    assert_eq!(compared.len(), 9, "{compared:?}");
    assert!(!compared.contains(&"loaded_at".to_string()) && !compared.contains(&"doc".to_string()), "{compared:?}");

    // Two of one name, ignoring case, are both left out and both said. A receipt says so too.
    pair.sql(&format!("ALTER TABLE {}.events ADD COLUMN loaded_at int DEFAULT 1", pair.src));
    let out = pair.parity(&[("PARITY_EXCLUDE", "loaded_at,doc"), ("PARITY_RECEIPT", "true"), artifacts]);
    assert_equal(&out);
    let both = serde_json::json!(["Loaded_At", "loaded_at", "doc"]);
    assert_eq!((&report()["excluded"], &json(&dir.join("receipt.json"))["left_out"]), (&both, &both));
    let (status, says) = checked(&[&dir.join("receipt.json")]);
    assert_eq!(status, Some(0), "{says}");
    assert!(says.contains("not compared: Loaded_At, loaded_at, doc"), "{says}");
    pair.sql(&format!("ALTER TABLE {}.events DROP COLUMN loaded_at", pair.src));

    // One left in is compared as it was, and the others are still said.
    let left_in = pair.parity(&[("PARITY_EXCLUDE", "doc"), artifacts]);
    assert_different(&left_in, "their checksums differ");
    assert!(stderr(&left_in).contains(", not comparing doc."), "{}", stderr(&left_in));
    assert!(!stderr(&left_in).contains("\"doc\""), "a column left out is not shown either: {}", stderr(&left_in));
    pair.sql(&format!("ALTER TABLE {}.events DROP COLUMN score", pair.dst));
    assert_different(&pair.parity(&[("PARITY_EXCLUDE", "doc,loaded_at"), artifacts]), "`score` is on the source only");
    assert_eq!(report()["excluded"], serde_json::json!(["doc", "Loaded_At"]), "said of a difference in the columns too");

    for (extra, says) in [
        (&[("PARITY_EXCLUDE", "loaded")][..], "PARITY_EXCLUDE names `loaded`, which neither side has"),
        (&[("PARITY_EXCLUDE", "user_id,doc"), ("PARITY_KEY", "dt,USER_ID")][..], "PARITY_KEY and PARITY_EXCLUDE both name `USER_ID`"),
        (
            &[("PARITY_EXCLUDE", "dt,user_id,n,amount,ts,tstz,ok,score,note,doc,loaded_at")][..],
            "PARITY_EXCLUDE leaves no column to compare",
        ),
        (&[("PARITY_EXCLUDE", "doc,loaded_at"), ("PARITY_TARGET_TABLE", "evnts")][..], "shows no columns for"),
    ] {
        let out = pair.parity(extra);
        assert_eq!(out.status.code(), Some(1), "{says}: {}", stderr(&out));
        assert!(stderr(&out).contains(says), "expected {says:?} in: {}", stderr(&out));
    }
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_type_it_cannot_compare_is_refused_not_guessed() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "jsonb");
    pair.sql(&format!(
        "ALTER TABLE {s}.events ADD COLUMN doc jsonb; ALTER TABLE {d}.events ADD COLUMN doc jsonb;",
        s = pair.src,
        d = pair.dst
    ));
    let out = pair.parity(&[]);
    assert_eq!(out.status.code(), Some(1), "not compared is not 'different': {}", stderr(&out));
    assert!(stderr(&out).contains("doc (jsonb)"), "{}", stderr(&out));
}

#[test]
fn the_verdict_is_recorded_in_the_artifact() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "report");
    pair.sql(&format!("DELETE FROM {}.events WHERE user_id = 2", pair.dst));
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = pair.parity(&[("DAGRON_ARTIFACTS", dir.to_str().unwrap())]);
    assert_eq!(out.status.code(), Some(2));
    let report: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(dir.join("parity.json")).unwrap()).unwrap();
    assert_eq!(report["verdict"], "different");
    assert_eq!(report["reason"], "row_count");
    // What its checksums were made by: a reader can tell which others they compare with.
    assert_eq!((&report["spec"], &report["digest"]), (&"1.0".into(), &"md5-60".into()));
    assert_eq!(report["source"]["row_count"], "3");
    assert_eq!(report["target"]["row_count"], "2");
    let compared: Vec<&str> = report["columns"].as_array().unwrap().iter().map(|c| c["compared_as"].as_str().unwrap()).collect();
    assert!(compared.contains(&"exact at 2 place(s)") && compared.contains(&"rounded to 6 place(s)"), "{compared:?}");
    let narrowed = &report["narrowed"];
    assert_eq!((narrowed["buckets"].as_u64(), narrowed["buckets_differing"].as_u64()), (Some(4096), Some(1)));
    assert_eq!(narrowed["rows_listed"], true);
    assert_eq!(narrowed["only_in_source"]["rows"], 1);
    assert_eq!(narrowed["only_in_source"]["shown"][0]["copies"], 1);
    assert_eq!(narrowed["only_in_source"]["shown"][0]["row"]["user_id"], "2", "{narrowed}");
    assert_eq!(narrowed["only_in_target"]["rows"], 0);
    std::fs::remove_dir_all(&dir).ok();
}

/// A container is told the run's folder and does not have it. The verdict was lost there:
/// equal and different both exited 1, as a check that could not be made does.
#[test]
fn a_report_that_cannot_be_kept_is_said_and_the_verdict_stands() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "unkept");
    let gone = std::env::temp_dir().join(format!("dagron-step-sql-parity-gone-{}", std::process::id()));
    // An API that nothing answers at: its port is closed again.
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let silent = format!("http://127.0.0.1:{port}/task/v1/artifacts");
    let (refusing, _) = artifact_api("403 Forbidden", "its task is not running");
    let (elsewhere, _) = artifact_api("302 Found\r\nlocation: http://127.0.0.1:1/signin", "");
    let over = |api| vec![("DAGRON_ARTIFACTS_API", api), ("DAGRON_ARTIFACTS_TOKEN", "t"), ("DAGRON_TASK", "match")];
    let places = [
        (vec![("DAGRON_ARTIFACTS", gone.to_str().unwrap()), ("DAGRON_TASK", "match")], "artifact_api: true"),
        (over(silent.as_str()), "did not reach the artifact API: PUT http://127.0.0.1"),
        (over(refusing.as_str()), "403 Forbidden its task is not running"),
        (over(elsewhere.as_str()), "302 Found"),
    ];
    let warned = |out: &Output, why: &str| {
        let e = stderr(out);
        assert!(e.contains("parity: warning: ") && e.contains(why), "{why}: {e}");
    };
    for (env, why) in &places {
        let out = pair.parity(env);
        assert_equal(&out);
        warned(&out, why);
    }
    pair.sql(&format!("DELETE FROM {}.events WHERE user_id = 2", pair.dst));
    for (env, why) in &places {
        let out = pair.parity(env);
        assert_different(&out, "the source has 3 row(s) and the target 2");
        warned(&out, why);
    }
    assert!(!gone.exists(), "a folder made in a container goes with it");
}

/// An API that takes the connection and says no more has 5 seconds as the check starts and 5
/// as it ends, not all the time the task has.
#[test]
fn an_api_that_never_answers_does_not_hold_the_verdict() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "silent");
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let api = format!("http://{}/task/v1/artifacts", silent.local_addr().unwrap());
    let started = Instant::now();
    let out =
        pair.parity(&[("DAGRON_ARTIFACTS_API", &api), ("DAGRON_ARTIFACTS_TOKEN", "t"), ("DAGRON_TASK", "match")]);
    let took = started.elapsed();
    assert_equal(&out);
    assert!(stderr(&out).contains("did not reach the artifact API"), "{}", stderr(&out));
    assert!(took < Duration::from_secs(20), "{took:?}");
}

/// The task's own copy is where the artifact store looks for it. An attempt that ends with
/// no verdict leaves none, not the one before it.
#[test]
fn the_report_is_kept_under_the_task_and_an_older_one_is_not_left() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "own");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-own-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let env = |task| [("DAGRON_ARTIFACTS", dir.to_str().unwrap()), ("DAGRON_TASK", task)];
    let tasks = [("match/eu", "match_eu"), ("..", "_")];
    for (task, folder) in tasks {
        let out = pair.parity(&env(task));
        assert_equal(&out);
        assert!(!stderr(&out).contains("warning"), "{}", stderr(&out));
        for path in [dir.join(folder).join("parity.json"), dir.join("parity.json")] {
            let report: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!((&report["verdict"], &report["task"]), (&"equal".into(), &task.into()), "{}", path.display());
        }
    }
    // The first task's own, and not the shared one, which by now is the second's.
    let shared = dir.join("parity.json");
    pair.sql(&format!("DROP TABLE {}.events", pair.dst));
    for ((task, folder), left) in tasks.into_iter().zip([true, false]) {
        assert_eq!(pair.parity(&env(task)).status.code(), Some(1));
        assert!(!dir.join(folder).join("parity.json").exists(), "the last attempt's");
        assert_eq!(shared.exists(), left, "after {task}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// What the artifact API was sent: the request line, the headers and the body.
type Sent = (String, Vec<String>, serde_json::Value);

/// An artifact API that gives every request one answer, and passes on what it was sent.
fn artifact_api(status: &'static str, why: &'static str) -> (String, Receiver<Sent>) {
    artifact_api_that(move |_| (status, why))
}

/// One whose answer depends on what it is sent.
fn artifact_api_that(
    answer: impl Fn(&serde_json::Value) -> (&'static str, &'static str) + Send + Sync + 'static,
) -> (String, Receiver<Sent>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/task/v1/artifacts/", listener.local_addr().unwrap());
    let (send, sent) = channel();
    let answer = std::sync::Arc::new(answer);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (answer, send) = (answer.clone(), send.clone());
            std::thread::spawn(move || {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut lines = Vec::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    match line.trim_end() {
                        "" => break,
                        line => lines.push(line.to_ascii_lowercase()),
                    }
                }
                let length = lines.iter().find_map(|l| l.strip_prefix("content-length: ")).unwrap().parse().unwrap();
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body = serde_json::from_slice(&body).unwrap();
                let (status, why) = answer(&body);
                let length = why.len();
                let request = lines.remove(0);
                // A test may not want them.
                let _ = send.send((request, lines, body));
                // Nor does a step that was stopped wait for it.
                let _ = write!(stream, "HTTP/1.1 {status}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{why}");
            });
        }
    });
    (url, sent)
}

/// How a task in a container keeps its report: in the run's artifacts, over the API. The
/// API cannot delete an earlier attempt's, so each attempt starts by saying that there is
/// no verdict.
#[test]
fn the_report_goes_to_the_artifact_api() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "api");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-api-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (api, sent) = artifact_api("201 Created", "");
    let env = [
        ("DAGRON_ARTIFACTS_API", api.as_str()),
        ("DAGRON_ARTIFACTS_TOKEN", "attempt-token"),
        ("DAGRON_ARTIFACTS", dir.to_str().unwrap()),
        ("DAGRON_TASK", "orders match"),
    ];
    let next = || {
        let (request, headers, report) = sent.recv_timeout(Duration::from_secs(10)).expect("a request");
        assert_eq!(request, "put /task/v1/artifacts/orders%20match/parity.json http/1.1");
        assert!(headers.contains(&"authorization: bearer attempt-token".to_string()), "{headers:?}");
        report["verdict"].clone()
    };
    // The API is on this machine, so no proxy of the environment's is given the credential.
    let proxied: Vec<_> = env.iter().copied().chain([("http_proxy", "http://127.0.0.1:1")]).collect();
    let out = pair.parity(&proxied);
    assert_equal(&out);
    assert!(!stderr(&out).contains("warning"), "{}", stderr(&out));
    assert_eq!((next(), next()), (serde_json::Value::Null, "equal".into()));
    assert!(dir.join("parity.json").exists());
    assert!(!dir.join("orders_match").exists(), "the API has that one");

    pair.sql(&format!("DROP TABLE {}.events", pair.dst));
    assert_eq!(pair.parity(&env).status.code(), Some(1));
    assert_eq!(next(), serde_json::Value::Null);
    assert!(sent.try_recv().is_err() && !dir.join("parity.json").exists());
    std::fs::remove_dir_all(&dir).ok();
}

/// `PARITY_KEY` names the keys that differ, and tells a changed row from one missing and
/// one added; no value but the key's is written anywhere.
#[test]
fn with_a_key_a_difference_is_narrowed_to_keys_and_no_row_is_read_back() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "keyed");
    // Far more rows than are listed at once, so the key's ranges are cut first.
    pair.sql(&format!(
        "INSERT INTO {s}.events (dt, user_id, n, note) SELECT '2026-06-20', i, i % 7, 'secret' FROM generate_series(1000, 150999) i;
         INSERT INTO {d}.events SELECT * FROM {s}.events WHERE user_id >= 1000;
         ALTER TABLE {s}.events ADD PRIMARY KEY (user_id); ALTER TABLE {d}.events ADD PRIMARY KEY (user_id);
         UPDATE {d}.events SET note = 'changed' WHERE user_id = 77777;
         DELETE FROM {d}.events WHERE user_id = 2;
         INSERT INTO {d}.events (dt, user_id) VALUES ('2026-06-20', 900000);",
        s = pair.src,
        d = pair.dst
    ));
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-key-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // Named in another case than the column's.
    let out = pair.parity(&[("PARITY_KEY", "USER_ID"), ("DAGRON_ARTIFACTS", dir.to_str().unwrap())]);
    let written = std::fs::read_to_string(dir.join("parity.json")).unwrap();
    std::fs::remove_dir_all(&dir).ok();
    assert_different(&out, "checksums differ");
    let e = stderr(&out);
    assert!(e.contains("narrowed to 3 key(s): 1 on the source only, 1 on the target only, 1 changed"), "{e}");
    for line in [
        r#"  source only: {"user_id":"2"}"#,
        r#"  target only: {"user_id":"900000"}"#,
        r#"  changed: {"user_id":"77777"}"#,
    ] {
        assert!(e.lines().any(|l| l == line), "{line}: {e}");
    }
    assert!(!e.contains("secret") && !written.contains("secret"), "a value that is no key was written: {e}\n{written}");
    let report: serde_json::Value = serde_json::from_str(&written).unwrap();
    let narrowed = &report["narrowed"];
    assert_eq!((&narrowed["by"], &narrowed["complete"]), (&"key".into(), &true.into()), "{narrowed}");
    assert_eq!(narrowed["key"], serde_json::json!(["user_id"]));
    // The extent, the ranges, then the rows of the three that differ.
    assert_eq!(narrowed["queries"], 3, "{narrowed}");
    assert_eq!(narrowed["changed"], serde_json::json!({ "keys": 1, "shown": [{ "user_id": "77777" }] }));

    // The numbers are the ones a check with no key gives.
    let plain = pair.parity(&[("PARITY_NARROW_ROWS", "0")]);
    let numbers = |e: &str| e.lines().find(|l| l.contains("checksums differ")).unwrap().to_string();
    assert_eq!(numbers(&stderr(&plain)), numbers(&e));
}

/// A key of several columns, one of them a date: shown as its columns show it.
#[test]
fn a_key_of_several_columns_is_shown_as_its_columns_are() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "composite");
    pair.sql(&format!("UPDATE {}.events SET n = 4 WHERE user_id = 1", pair.dst));
    let out = pair.parity(&[("PARITY_KEY", "dt, amount"), ("PARITY_SOURCE_WHERE", "user_id = 1"), ("PARITY_TARGET_WHERE", "user_id = 1")]);
    assert_different(&out, r#"  changed: {"amount":"1.50","dt":"2026-06-20"}"#);
}

#[test]
fn a_key_that_names_no_row_or_no_column_is_said_and_never_guessed_around() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "badkey");
    let unknown = pair.parity(&[("PARITY_KEY", "id")]);
    assert_eq!(unknown.status.code(), Some(1), "not compared: {}", stderr(&unknown));
    assert!(stderr(&unknown).contains("the key column `id` is not one that is compared"), "{}", stderr(&unknown));

    // `n`, a whole number read by range, is NULL in one row, and no range holds that.
    // The verdict needs no key, so it stands either way.
    let by_n = [("PARITY_KEY", "n")];
    assert_equal(&pair.parity(&by_n));
    pair.sql(&format!("UPDATE {}.events SET amount = 1.51 WHERE user_id = 1", pair.dst));
    let null = pair.parity(&by_n);
    assert_different(&null, "checksums differ");
    assert!(stderr(&null).contains("could not be narrowed to its rows: 1 row(s) on the source have a NULL key"), "{}", stderr(&null));

    // A NULL in a key of another type is a value like any other.
    pair.sql(&format!("UPDATE {}.events SET ok = true WHERE user_id = 2", pair.dst));
    assert_different(&pair.parity(&[("PARITY_KEY", "note")]), r#"  changed: {"note":null}"#);

    // `dt` is the same day in all three.
    let repeated = pair.parity(&[("PARITY_KEY", "dt")]);
    assert_different(&repeated, "1 that name more than one row");
    assert!(stderr(&repeated).contains(r#"  repeated: {"dt":"2026-06-20"}"#), "{}", stderr(&repeated));
}

/// `step: sql-parity`: the same check, configured by the task's `with:`.
#[test]
fn a_step_task_is_configured_by_its_with() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "step");
    pair.sql(&format!("UPDATE {}.events SET n = 4 WHERE user_id = 1", pair.dst));
    let side = |schema: &str| serde_json::json!({ "engine": "postgres", "dsn": pair.url, "schema": schema, "table": "events" });
    let mut with = serde_json::json!({ "source": side(&pair.src), "target": side(&pair.dst), "key": ["dt", "user_id"] });
    let run = |with: &serde_json::Value, extra: &[(&str, &str)]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
            .arg("parity")
            .env_clear()
            .env("LOG_LEVEL", "warn")
            .env("DAGRON_STEP_WITH", with.to_string())
            .envs(pair.password.iter().flat_map(|p| [("PARITY_SOURCE_PASSWORD", p), ("PARITY_TARGET_PASSWORD", p)]))
            .envs(extra.iter().copied())
            .output()
            .unwrap()
    };
    assert_different(&run(&with, &[]), r#"  changed: {"dt":"2026-06-20","user_id":"1"}"#);
    let both = run(&with, &[("PARITY_KEY", "user_id")]);
    assert_eq!(both.status.code(), Some(1), "{}", stderr(&both));
    assert!(stderr(&both).contains("DAGRON_STEP_WITH and PARITY_KEY are both set"), "{}", stderr(&both));
    with["receipt"] = true.into();
    let asked = run(&with, &[]);
    assert_eq!(asked.status.code(), Some(1), "{}", stderr(&asked));
    assert!(stderr(&asked).contains("a receipt is asked for, and there is nowhere to keep it"), "{}", stderr(&asked));
}

/// The first key of RFC 8032, which everybody has.
fn signer() -> (String, String) {
    let pem = |what: &str, der: &str| format!("-----BEGIN {what}-----\n{der}\n-----END {what}-----\n");
    (
        pem("PRIVATE KEY", "MC4CAQAwBQYDK2VwBCIEIJ1hsZ3v/VpguoRK9JLsLMREScVpezJpGXA7rAMcrn9g"),
        pem("PUBLIC KEY", "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="),
    )
}

/// `dagron-step-sql receipt`, as a person runs it: with no store, and nothing set.
fn checked(files: &[&std::path::Path]) -> (Option<i32>, String) {
    let bin = env!("CARGO_BIN_EXE_dagron-step-sql");
    let out = std::process::Command::new(bin).arg("receipt").args(files).env_clear().output().unwrap();
    (out.status.code(), String::from_utf8([out.stdout, out.stderr].concat()).unwrap())
}

fn json(path: &std::path::Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// `PARITY_RECEIPT`: what ran on each side and what came back, kept under the task's name,
/// signed, and checked with no store.
#[test]
fn a_receipt_is_kept_and_checks_with_no_store() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "receipt");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-receipt-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let own = |name: &str| dir.join("match").join(name);
    let (receipt, signature, public) = (own("receipt.json"), own("receipt.sig.json"), dir.join("signer.pub.pem"));
    let (private_pem, public_pem) = signer();
    std::fs::write(&public, public_pem).unwrap();
    let by = |key: &str| {
        pair.parity(&[
            ("DAGRON_ARTIFACTS", dir.to_str().unwrap()),
            ("DAGRON_TASK", "match"),
            ("DAGRON_RUN_ID", "run-1"),
            ("DAGRON_IDEMPOTENCY_KEY", "run-1:task-9:2"),
            ("PARITY_RECEIPT", "true"),
            ("PARITY_RECEIPT_PRIVATE_KEY", &private_pem),
            ("PARITY_KEY", key),
        ])
    };

    let out = by("user_id");
    assert_equal(&out);
    assert_eq!(String::from_utf8_lossy(&out.stdout).lines().count(), 1, "one line, with a receipt or without");
    let (status, says) = checked(&[&receipt, &signature, &public]);
    assert_eq!(status, Some(0), "{says}");
    assert!(says.starts_with("equal: 3 rows on the source, 3 on the target"), "{says}");
    assert!(says.contains("signed   by the key SHA256:"), "{says}");
    // The log and the report name the file by its digest, and only the task's own folder has it.
    let report = json(&own("parity.json"));
    let sha256 = report["receipt"]["sha256"].as_str().unwrap();
    assert!(says.contains(sha256) && stderr(&out).contains(sha256), "{sha256}: {says}{}", stderr(&out));
    assert!(!dir.join("receipt.json").exists());
    let r = json(&receipt);
    assert_eq!(r["job"], serde_json::json!({ "run": "run-1", "task": "match", "attempt": "2" }));
    let source = &r["source"];
    assert_eq!((&source["engine"], &source["from"]), (&"postgres".into(), &format!("{}.events AS freshet_rows", pair.src).into()));
    assert_eq!(source["where"], "dt IN (DATE '2026-06-20')");
    assert!(source["version"].as_str().unwrap().starts_with(|c: char| c.is_ascii_digit()), "{source}");
    let user = pair.url.split("//").nth(1).unwrap().split('@').next().unwrap();
    assert!(!source["store"].as_str().unwrap().contains(&format!("{user}@")), "{source}");

    // One changed and one missing: found by the walk, and each question of it is there.
    pair.sql(&format!("UPDATE {d}.events SET n = 4 WHERE user_id = 1; DELETE FROM {d}.events WHERE user_id = 3", d = pair.dst));
    assert_different(&by("user_id"), "the source has 3 row(s) and the target 2");
    let (status, says) = checked(&[&receipt, &signature, &public]);
    assert_eq!(status, Some(0), "a good receipt of two that differ: {says}");
    assert!(says.starts_with("different: 3 rows on the source, 2 on the target"), "{says}");
    assert!(says.contains("1 missing, 0 extra, 1 differ, 0 repeated"), "{says}");
    assert_eq!(json(&receipt)["steps"].as_array().unwrap().len(), 2);

    // With no key it has the two sums. A signature is of one receipt.
    let before = std::fs::read(&signature).unwrap();
    let noted = pair.parity(&[
        ("DAGRON_ARTIFACTS", dir.to_str().unwrap()),
        ("PARITY_RECEIPT", "true"),
        ("PARITY_SOURCE_WHERE", "user_id = 2 -- the one"),
        ("PARITY_TARGET_WHERE", "user_id = 2 -- the one"),
    ]);
    assert_eq!(noted.status.code(), Some(0), "{}", stderr(&noted));
    std::fs::remove_file(dir.join("receipt.json")).unwrap();
    assert_different(&by(""), "narrowed to");
    assert_eq!(json(&receipt)["steps"][0]["ask"], "tally");
    std::fs::write(&signature, before).unwrap();
    let (status, says) = checked(&[&receipt, &signature, &public]);
    assert_eq!(status, Some(2), "{says}");

    // Nothing signs this one, and the signature that was there is of another.
    let asked = [("DAGRON_ARTIFACTS", dir.to_str().unwrap()), ("DAGRON_TASK", "match"), ("PARITY_RECEIPT", "true")];
    let extent: Vec<_> = asked.into_iter().chain([("PARITY_KEY", "user_id"), ("PARITY_NARROW_ROWS", "0")]).collect();
    assert_different(&pair.parity(&extent), "receipt.json is kept: sha256 ");
    let (status, says) = checked(&[&receipt]);
    assert_eq!((status, says.contains("not signed")), (Some(0), true), "{says}");
    assert_eq!(json(&receipt)["steps"].as_array().unwrap().len(), 1, "no key is looked for");
    assert!(!signature.exists());

    // No attempt leaves the one before it: neither one that asks for none, nor one that ends at
    // its settings, or at the key that is to sign.
    let folder = [("DAGRON_ARTIFACTS", dir.to_str().unwrap()), ("DAGRON_TASK", "match")];
    let asked = ("PARITY_RECEIPT", "true");
    for (ends, extra) in [
        (2, vec![]),
        (1, vec![asked, ("PARITY_RECEIPT_PRIVATE_KEY", "")]),
        (1, vec![asked, ("PARITY_FLOAT_DIGITS", "many")]),
        (1, vec![("DAGRON_STEP_WITH", r#"{"receipt": true, "no": "side"}"#)]),
    ] {
        by("user_id");
        assert!(receipt.exists() && signature.exists());
        let out = pair.parity(&folder.into_iter().chain(extra.clone()).collect::<Vec<_>>());
        assert_eq!(out.status.code(), Some(ends), "{extra:?}: {}", stderr(&out));
        let left: Vec<_> = std::fs::read_dir(dir.join("match")).unwrap().map(|f| f.unwrap().file_name()).collect();
        assert!(left.iter().all(|name| name == "parity.json"), "{extra:?}: {left:?}");
    }
    // Where no task has a folder, such a file is somebody's.
    std::fs::write(dir.join("receipt.json"), "a dinner").unwrap();
    assert_different(&pair.parity(&folder[..1]), "narrowed to");
    assert_eq!(std::fs::read_to_string(dir.join("receipt.json")).unwrap(), "a dinner");
    // A link gives way itself, and not what it leads to.
    #[cfg(unix)]
    {
        std::fs::remove_file(&receipt).ok();
        std::os::unix::fs::symlink(dir.join("receipt.json"), &receipt).unwrap();
        by("user_id");
        assert_eq!(json(&receipt)["verdict"], "different");
        assert_eq!(std::fs::read_to_string(dir.join("receipt.json")).unwrap(), "a dinner");
    }

    // An attempt that compares no row leaves none, not the one before it.
    pair.sql(&format!("ALTER TABLE {}.events DROP COLUMN note", pair.dst));
    assert_different(&by("user_id"), "there is no receipt: no row was compared");
    assert!(!receipt.exists() && !signature.exists());
    assert_eq!(json(&own("parity.json"))["receipt"]["error"], "no row was compared");
    std::fs::remove_dir_all(&dir).ok();
}

/// Which tables these were has to be in it, whatever the settings leave to the session, and
/// where another table's columns were taken for theirs.
#[test]
fn a_receipt_says_which_tables_were_read() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "whose");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-whose-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (private, _) = signer();
    let dsn = |schema: &str| {
        let more = if pair.url.contains('?') { '&' } else { '?' };
        // The driver passes a `schema` over, as other clients' DSNs have it.
        format!("{}{more}schema=elsewhere&options=-csearch_path%3D{schema}", pair.url)
    };
    let (source, target) = (dsn(&pair.src), dsn(&pair.dst));
    let by = |extra: &[(&str, &str)]| {
        let keep = [
            ("DAGRON_ARTIFACTS", dir.to_str().unwrap()),
            ("PARITY_RECEIPT", "true"),
            ("PARITY_RECEIPT_PRIVATE_KEY", private.as_str()),
            ("PARITY_SOURCE_DSN", source.as_str()),
            ("PARITY_TARGET_DSN", target.as_str()),
            ("PARITY_SOURCE_SCHEMA", ""),
            ("PARITY_TARGET_SCHEMA", ""),
        ];
        assert_equal(&pair.parity(&keep.into_iter().chain(extra.iter().copied()).collect::<Vec<_>>()));
        let envelope = json(&dir.join("receipt.sig.json"));
        let payload = support::unbase64(envelope["payload"].as_str().unwrap());
        let signed: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        (json(&dir.join("receipt.json")), signed["predicate"].clone())
    };
    let (r, signed) = by(&[]);
    for (side, schema) in [("source", &pair.src), ("target", &pair.dst)] {
        assert_eq!(r[side]["from"], "events AS freshet_rows");
        let store = r[side]["store"].as_str().unwrap();
        assert!(store.ends_with(&format!(" schema={schema}")) && !store.contains("elsewhere"), "{store}");
        assert_eq!((&signed[side]["store"], &signed[side]["from"]), (&store.into(), &"events AS freshet_rows".into()));
    }
    let (r, signed) = by(&[("PARITY_SOURCE_RELATION", &format!("(SELECT * FROM {}.events)", pair.src)), ("PARITY_TARGET_RELATION", "events")]);
    assert_eq!(r["source"]["columns_of"], format!("{}.events", pair.src));
    assert_eq!((&r["target"]["columns_of"], signed["source"].get("from")), (&serde_json::Value::Null, None));
    std::fs::remove_dir_all(&dir).ok();
}

/// What a verdict of "equal" leaves open is on the line that says it: rows that neither side
/// has, and values that a query gives and the table's own types cannot hold.
#[test]
fn an_equal_verdict_says_what_it_rests_on() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "resting");
    let none = "dt >= DATE '2026-07-01' AND dt < DATE '2026-07-02'";
    let out = pair.parity(&[("PARITY_SOURCE_WHERE", none), ("PARITY_TARGET_WHERE", none)]);
    assert_eq!((out.status.code(), String::from_utf8_lossy(&out.stdout).trim_end()), (Some(0), "equal: 0 row(s), checksum 0"));
    assert!(stderr(&out).contains(&format!("neither side has a row where {none}")), "{}", stderr(&out));
    // With rows, or where none were asked for by name, there is nothing to add.
    assert!(!stderr(&pair.parity(&[])).contains("neither side has a row"));
    pair.sql(&format!("DELETE FROM {}.events; DELETE FROM {}.events", pair.src, pair.dst));
    let out = pair.parity(&[("PARITY_SOURCE_WHERE", ""), ("PARITY_TARGET_WHERE", "")]);
    assert_eq!((out.status.code(), stderr(&out).contains("neither side has a row")), (Some(0), false), "{}", stderr(&out));

    // The query's third decimal is gone by the table's type, on both sides alike.
    pair.sql(&format!("INSERT INTO {}.events (dt, amount) VALUES ('2026-06-20', 1.23)", pair.dst));
    let relation = format!("(SELECT e.* FROM {}.events e)", pair.dst);
    let source = [("PARITY_SOURCE_SCHEMA", pair.dst.as_str()), ("PARITY_SOURCE_RELATION", relation.as_str())];
    let out = pair.parity(&source);
    let said = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(said.trim_end().ends_with(&format!(", at the column types of {}.events", pair.dst)), "{said}{}", stderr(&out));
}

/// Two sides with no row of a partition are equal there: a day that a load lost, or whose
/// name is written wrong, reads like one that agrees unless it is named.
#[test]
fn a_partition_with_no_row_is_named() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "empty");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-empty-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let said = |extra: &[(&str, &str)]| {
        let all = "dt >= DATE '2026-06-19' AND dt < DATE '2026-06-23'";
        let mut asked = vec![("PARITY_SOURCE_WHERE", all), ("PARITY_TARGET_WHERE", all), ("DAGRON_ARTIFACTS", dir.to_str().unwrap())];
        asked.extend(extra);
        let out = pair.parity(&asked);
        let line = String::from_utf8_lossy(&out.stdout).trim_end().to_string();
        let of = line.split_once(", with no row for ").or(line.split_once(", not looking for "));
        let of = of.map(|(_, of)| of.to_string());
        (out.status.code(), of, json(&dir.join("parity.json"))["empty_partitions"].clone(), stderr(&out))
    };
    let days = r#"{"2026-06-19": "dt = DATE '2026-06-19'", "2026-06-20": "dt = DATE '2026-06-20'", "2026-06-21": "dt = DATE '2026-06-21'", "eu, late": "note = 'x' OR n < 0"}"#;
    let (code, line, listed, err) = said(&[("PARITY_PARTITIONS", days)]);
    assert_eq!((code, line.as_deref()), (Some(0), Some("2026-06-19, eu, late (2 of 4 partitions)")), "{err}");
    assert_eq!(listed, serde_json::json!(["2026-06-19", "eu, late"]));

    // Each has a row, or nobody asked.
    let (code, line, listed, err) = said(&[("PARITY_PARTITIONS", r#"{"2026-06-20": "dt = DATE '2026-06-20'"}"#)]);
    assert_eq!((code, line, listed), (Some(0), None, serde_json::json!([])), "{err}");
    let (code, line, listed, err) = said(&[]);
    assert_eq!((code, line, listed), (Some(0), None, serde_json::Value::Null), "{err}");

    // More than one query's worth, all without a row, and only so many of them in the line.
    let many: std::collections::BTreeMap<String, String> = (100..305).map(|n| (n.to_string(), format!("user_id = {n}"))).collect();
    let (code, line, listed, err) = said(&[("PARITY_PARTITIONS", &serde_json::json!(many).to_string())]);
    let line = line.unwrap();
    assert!(line.starts_with("100, 101, ") && line.ends_with("109 and 195 more (205 of 205 partitions)"), "{line}{err}");
    assert_eq!((code, listed.as_array().unwrap().len()), (Some(0), 205));

    // Too many to ask, and a predicate that the store refuses: both are said, and neither
    // is the verdict.
    let (code, line, listed, _) = said(&[("PARITY_PARTITIONS", "4000")]);
    assert_eq!((code, line.as_deref()), (Some(0), Some("a row in each of the 4000 partitions")));
    assert!(listed["why"].as_str().unwrap().contains("4000"), "{listed}");
    let (code, line, listed, err) = said(&[("PARITY_PARTITIONS", r#"{"a": "nowhere = 1"}"#)]);
    assert_eq!((code, line), (Some(0), None), "{err}");
    assert!(err.contains("whether each partition has a row could not be read") && listed["error"].is_string(), "{err}{listed}");

    // One that cannot be read at all is a mistake to put right before anything is compared.
    for unread in ["2026-06-20", "[]", r#"{"a": null}"#, "-1", "null"] {
        let out = pair.parity(&[("PARITY_PARTITIONS", unread)]);
        let err = stderr(&out);
        assert!(out.status.code() == Some(1) && err.contains("PARITY_PARTITIONS must be a JSON object"), "{unread}: {err}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// A name in the store's quotes is looked up and read as it stands.
#[test]
fn a_table_whose_name_is_reserved_is_found_in_its_quotes() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "reserved");
    for schema in [&pair.src, &pair.dst] {
        pair.sql(&format!("ALTER TABLE {schema}.events RENAME TO \"User\""));
    }
    assert_equal(&pair.parity(&[("PARITY_SOURCE_TABLE", "\"User\""), ("PARITY_TARGET_TABLE", "\"User\"")]));
}

/// An account can be allowed no more connections than a check with no receipt needs.
#[test]
fn a_receipt_takes_no_connection_more() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "onlyone");
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-onlyone-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let role = |side: &str| format!("parity_{side}_{}", std::process::id());
    let dsn = |side: &str| {
        let (scheme, rest) = pair.url.split_once("://").unwrap();
        format!("{scheme}://{}@{}", role(side), rest.split_once('@').unwrap().1)
    };
    let sides = [("source", &pair.src), ("target", &pair.dst)];
    for (side, schema) in sides {
        let role = role(side);
        pair.sql(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'one' CONNECTION LIMIT 1; GRANT USAGE ON SCHEMA {schema} TO {role}; \
             GRANT SELECT ON {schema}.events TO {role}"
        ));
    }
    let (source, target) = (dsn("source"), dsn("target"));
    let outs: Vec<Output> = (0..6)
        .map(|_| {
            pair.parity(&[
                ("DAGRON_ARTIFACTS", dir.to_str().unwrap()),
                ("PARITY_RECEIPT", "true"),
                ("PARITY_SOURCE_DSN", &source),
                ("PARITY_TARGET_DSN", &target),
                ("PARITY_SOURCE_PASSWORD", "one"),
                ("PARITY_TARGET_PASSWORD", "one"),
            ])
        })
        .collect();
    let version = json(&dir.join("receipt.json"))["source"]["version"].clone();
    for (side, _) in sides {
        pair.sql(&format!("DROP OWNED BY {r}; DROP ROLE {r}", r = role(side)));
    }
    std::fs::remove_dir_all(&dir).ok();
    outs.iter().for_each(assert_equal);
    assert!(version.is_string());
}

/// A NaN lies nowhere among whole numbers. The verdict stands, as with a key that is NULL.
#[test]
fn a_key_with_a_nan_leaves_the_verdict() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "nankey");
    let nan = "ALTER TABLE {}.events ALTER user_id TYPE numeric(10,0); UPDATE {}.events SET user_id = 'NaN' WHERE user_id = 2";
    for schema in [&pair.src, &pair.dst] {
        pair.sql(&nan.replace("{}", schema));
    }
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-parity-nankey-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let by_key = ("PARITY_KEY", "user_id");
    let asked = [by_key, ("DAGRON_ARTIFACTS", dir.to_str().unwrap()), ("PARITY_RECEIPT", "true")];
    assert_equal(&pair.parity(&[by_key]));
    let out = pair.parity(&asked);
    assert_eq!(out.status.code(), Some(1), "equal, and it was to keep a receipt: {}", stderr(&out));
    assert!(stderr(&out).contains("there is no receipt: reading the source's answer"), "{}", stderr(&out));
    pair.sql(&format!("UPDATE {}.events SET n = 4 WHERE user_id = 1", pair.dst));
    assert_different(&pair.parity(&[by_key]), "could not be narrowed to its rows: reading the source's answer");
    assert_different(&pair.parity(&asked), "there is no receipt: reading the source's answer");
    let report = json(&dir.join("parity.json"));
    assert_eq!((&report["verdict"], &report["reason"]), (&"different".into(), &"checksum".into()));
    std::fs::remove_dir_all(&dir).ok();
}

/// A receipt can have many keys, and an API that takes it slowly must not cost the verdict.
#[cfg(unix)]
#[test]
fn a_check_stopped_as_it_sends_its_receipt_still_keeps_its_verdict() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "slowapi");
    let (api, sent) = artifact_api_that(|body| {
        if body["receipt"].is_string() {
            std::thread::sleep(Duration::from_secs(30));
        }
        ("201 Created", "")
    });
    let (begun, begins) = channel();
    let env = [
        ("DAGRON_ARTIFACTS_API", api.as_str()),
        ("DAGRON_ARTIFACTS_TOKEN", "t"),
        ("DAGRON_TASK", "match"),
        ("PARITY_RECEIPT", "true"),
    ];
    std::thread::scope(|scope| {
        let check = scope.spawn(|| {
            let mut step = pair.command(&env);
            let step = step.stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
            begun.send(step.id()).unwrap();
            step.wait_with_output().unwrap()
        });
        let id = begins.recv().unwrap();
        // It has said that there is no report and no receipt, and then takes well under a second.
        for _ in 0..2 {
            sent.recv_timeout(Duration::from_secs(20)).unwrap();
        }
        std::thread::sleep(Duration::from_secs(2));
        let stopped = Instant::now();
        assert!(std::process::Command::new("kill").args(["-TERM", &id.to_string()]).status().unwrap().success());
        let out = check.join().unwrap();
        assert!(stopped.elapsed() < Duration::from_secs(8), "{:?}", stopped.elapsed());
        assert_eq!(out.status.code(), Some(143), "{}", stderr(&out));
    });
    let last = sent.try_iter().last().unwrap().2;
    assert_eq!(last["verdict"], "equal", "{last}");
    assert!(last["receipt"]["error"].as_str().unwrap().contains("a task which is stopped"), "{last}");
}

/// A receipt is asked for because something rests on it. A check that cannot keep it does
/// not end as one that did.
#[test]
fn a_check_that_cannot_keep_its_receipt_does_not_succeed() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "noreceipt");
    let not_compared = |env: &[(&str, &str)], why: &str| {
        let out = pair.parity(env);
        assert_eq!(out.status.code(), Some(1), "{why}: {}", stderr(&out));
        assert!(out.stdout.is_empty() && stderr(&out).contains(why), "{why}: {}", stderr(&out));
    };
    let asked = ("PARITY_RECEIPT", "true");
    not_compared(&[("PARITY_RECEIPT", "yes")], "PARITY_RECEIPT is true or false, got 'yes'");
    for key in ["nonsense", ""] {
        not_compared(&[asked, ("PARITY_RECEIPT_PRIVATE_KEY", key)], "reading PARITY_RECEIPT_PRIVATE_KEY");
    }
    not_compared(&[asked], "nowhere to keep it, so nothing is compared: the engine gave the task no artifact store");
    not_compared(&[asked, ("DAGRON_ARTIFACTS", "/no/such/folder")], "there is no such folder here");
    let taken = std::env::temp_dir().join(format!("dagron-step-sql-parity-taken-{}", std::process::id()));
    std::fs::create_dir_all(&taken).unwrap();
    std::fs::write(taken.join("match"), "a file").unwrap();
    let folder = [asked, ("DAGRON_ARTIFACTS", taken.to_str().unwrap()), ("DAGRON_TASK", "match")];
    not_compared(&folder, "it cannot be kept, so nothing is compared");
    std::fs::remove_dir_all(&taken).ok();
    let over = |api| [asked, ("DAGRON_ARTIFACTS_API", api), ("DAGRON_ARTIFACTS_TOKEN", "t"), ("DAGRON_TASK", "match")];
    let (refusing, _) = artifact_api("403 Forbidden", "its task is not running");
    not_compared(&over(&refusing), "it cannot be kept, so nothing is compared");

    // One that takes the word that there is none yet, and then not the receipt.
    let (full, sent) = artifact_api_that(|body| match body["receipt"].is_string() {
        true => ("507 Insufficient Storage", "the store is full"),
        false => ("201 Created", ""),
    });
    not_compared(&over(&full), "are equal, 3 row(s)");
    let last = sent.try_iter().last().unwrap().2;
    assert_eq!(last["verdict"], "equal");
    assert!(last["receipt"]["error"].as_str().unwrap().contains("the store is full"), "{last}");
    pair.sql(&format!("DELETE FROM {}.events WHERE user_id = 1", pair.dst));
    assert_different(&pair.parity(&over(&full)), "there is no receipt: PUT http://127.0.0.1");
    // One that takes the receipt and not its signature is left with neither.
    let (private, _) = signer();
    let (half, sent) = artifact_api_that(|body| match body["payload"].is_string() {
        true => ("507 Insufficient Storage", "the store is full"),
        false => ("201 Created", ""),
    });
    let signed = over(&half).into_iter().chain([("PARITY_RECEIPT_PRIVATE_KEY", private.as_str())]);
    assert_different(&pair.parity(&signed.collect::<Vec<_>>()), "the store is full");
    let sent: Vec<_> = sent.try_iter().map(|(request, _, body)| (request, body)).collect();
    for name in ["/receipt.json ", "/receipt.sig.json "] {
        let last = &sent.iter().rfind(|(request, _)| request.contains(name)).unwrap().1;
        assert!(last["receipt"].is_null() && last["payload"].is_null(), "{last}");
        // Which is no receipt to be told that it is not good.
        let file = std::env::temp_dir().join(format!("dagron-step-sql-parity-none-{}", std::process::id()));
        std::fs::write(&file, last.to_string()).unwrap();
        let (status, says) = checked(&[&file]);
        std::fs::remove_file(&file).unwrap();
        assert_eq!(status, Some(1), "{says}");
        assert!(says.contains("has none in it: the comparison is running, or it ended with no receipt"), "{says}");
    }

    // A key with nothing to sign is most likely a receipt that somebody meant to ask for.
    let unasked = [("PARITY_RECEIPT_PRIVATE_KEY", private.as_str())];
    assert_different(&pair.parity(&unasked), "warning: PARITY_RECEIPT_PRIVATE_KEY is set, and no receipt is asked for");
}

/// Over the API, an earlier attempt's gives way as the check starts.
#[test]
fn a_receipt_goes_to_the_artifact_api() {
    let Some(url) = url() else { return };
    let pair = Pair::seeded(&url, "receiptapi");
    let (api, sent) = artifact_api("201 Created", "");
    let (private, _) = signer();
    let out = pair.parity(&[
        ("DAGRON_ARTIFACTS_API", &api),
        ("DAGRON_ARTIFACTS_TOKEN", "t"),
        ("DAGRON_TASK", "match"),
        ("PARITY_RECEIPT", "true"),
        ("PARITY_RECEIPT_PRIVATE_KEY", &private),
    ]);
    assert_equal(&out);
    let sent: Vec<_> = sent.try_iter().map(|(request, _, body)| (request.split(['/', ' ']).rev().nth(2).unwrap().to_string(), body)).collect();
    let names: Vec<&str> = sent.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!((names[0], names[5], names.len()), ("parity.json", "parity.json", 6), "{names:?}");
    let of = |name: &str| sent.iter().filter(|(n, _)| n == name).map(|(_, body)| body).collect::<Vec<_>>();
    let (receipts, signatures) = (of("receipt.json"), of("receipt.sig.json"));
    assert!(receipts[0]["receipt"].is_null() && receipts[1]["verdict"] == "equal", "{receipts:?}");
    assert!(signatures[0]["receipt"].is_null() && signatures[1]["payload"].is_string(), "{signatures:?}");
    assert!(sent[5].1["receipt"]["signed_by"].is_string(), "{}", sent[5].1);
}
