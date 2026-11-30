//! A stopped step cancels its statement on Postgres, from a second connection, by
//! the name it gave its own (`application_name`) and never by a backend pid,
//! which behind a pooling proxy can belong to another client.
//!
//! Needs a server, as `tests/parity.rs` does: `TEST_DATABASE_URL` (what
//! `scripts/ci-test.sh` starts in CI) or `DAGRON_STEP_SQL_PG_URL`. Without one,
//! each test says so and passes.

#![cfg(all(unix, feature = "postgres"))]

mod support;

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use support::{split_password, url};

struct Pg {
    dsn: String,
    password: Option<String>,
}

impl Pg {
    fn new(url: &str) -> Pg {
        let (dsn, password) = split_password(url);
        Pg { dsn, password }
    }

    fn step(&self, dsn: &str, mode: &str, statement: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"));
        cmd.env_clear()
            .env("LOG_LEVEL", "warn")
            .env("SQL_ENGINE", "postgres")
            .env("SQL_DSN", dsn)
            .env("SQL_MODE", mode)
            .env("SQL_STATEMENT", statement)
            .envs(self.password.iter().map(|p| ("SQL_PASSWORD", p)));
        cmd
    }

    fn scalar(&self, sql: &str) -> String {
        let out = self.step(&self.dsn, "scalar", sql).output().unwrap();
        assert!(out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// How many backends are running the statement marked `marker`.
    fn running(&self, marker: &str) -> u32 {
        self.scalar(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' \
             AND query LIKE '%{marker}%' AND pid <> pg_backend_pid()"
        ))
        .parse()
        .unwrap()
    }

    fn until_running(&self, marker: &str, want: u32, within: Duration) -> bool {
        let until = Instant::now() + within;
        while Instant::now() < until {
            if self.running(marker) == want {
                return true;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        false
    }
}

fn terminate(child: Child) -> std::process::Output {
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    child.wait_with_output().unwrap()
}

#[test]
fn a_stopped_step_cancels_its_statement_on_the_server() {
    let Some(url) = url() else { return };
    let pg = Pg::new(&url);
    let marker = format!("wire-stop-{}", std::process::id());
    let child = pg
        .step(&pg.dsn, "exec", &format!("SELECT pg_sleep(30) /* {marker} */"))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(pg.until_running(&marker, 1, Duration::from_secs(10)), "the statement never started");
    let named = pg.scalar(&format!(
        "SELECT application_name FROM pg_stat_activity WHERE query LIKE '%{marker}%' AND pid <> pg_backend_pid()"
    ));
    assert!(named.starts_with("dagron-step-sql/"), "the connection carries the step's own name: {named}");

    let out = terminate(child);
    let e = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(143), "{e}");
    assert!(e.contains("stopped by SIGTERM") && e.contains("a cancel was sent"), "{e}");
    assert!(
        pg.until_running(&marker, 0, Duration::from_secs(5)),
        "the backend stopped, rather than sleeping out its 30 s for a client that is gone"
    );
}

/// A DSN that names its connection itself leaves the step nothing it can tell
/// from another client's name. It still stops at once, says so, and cancels
/// nothing rather than guess.
#[test]
fn a_connection_the_dsn_names_is_not_cancelled_by_guesswork() {
    let Some(url) = url() else { return };
    let pg = Pg::new(&url);
    let marker = format!("wire-named-{}", std::process::id());
    let sep = if pg.dsn.contains('?') { '&' } else { '?' };
    let named = format!("{}{sep}application_name=etl", pg.dsn);
    let child = pg
        .step(&named, "exec", &format!("SELECT pg_sleep(30) /* {marker} */"))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(pg.until_running(&marker, 1, Duration::from_secs(10)), "the statement never started");
    let started = Instant::now();
    let out = terminate(child);
    let e = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(143), "{e}");
    assert!(started.elapsed() < Duration::from_secs(5), "stopped at once");
    assert!(e.contains("could not be cancelled") && e.contains("application_name"), "{e}");
    // The test's own cleanup, now that it has been shown the step left it.
    pg.scalar(&format!(
        "SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity WHERE query LIKE '%{marker}%' AND pid <> pg_backend_pid()"
    ));
}
