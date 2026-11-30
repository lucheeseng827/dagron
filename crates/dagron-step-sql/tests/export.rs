//! `SQL_MODE=export` against a live Postgres: a query's rows land in a file or
//! an object, typed where the format records types, the same bytes on a re-run,
//! and nothing at all when the export fails or is stopped.
//!
//! Needs a server, as `tests/wire_stop.rs` does: `TEST_DATABASE_URL` or
//! `DAGRON_STEP_SQL_PG_URL`. Without one, each test says so and passes.

#![cfg(all(unix, feature = "export"))]

mod support;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use support::{split_password, url};

struct Pg {
    dsn: String,
    password: Option<String>,
}

impl Pg {
    fn step(&self, mode: &str, statement: &str, env: &[(&str, &str)]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"));
        cmd.env_clear()
            .env("LOG_LEVEL", "warn")
            .env("SQL_ENGINE", "postgres")
            .env("SQL_DSN", &self.dsn)
            .env("SQL_MODE", mode)
            .env("SQL_STATEMENT", statement)
            .envs(self.password.iter().map(|p| ("SQL_PASSWORD", p)))
            .envs(env.iter().copied());
        cmd
    }

    fn script(&self, sql: &str) {
        let out = self.step("script", sql, &[]).output().unwrap();
        assert!(out.status.success(), "{sql}: {}", String::from_utf8_lossy(&out.stderr));
    }

    fn export(&self, sql: &str, to: &str) -> Output {
        self.step("export", sql, &[("SQL_OUTPUT", to)]).output().unwrap()
    }
}

fn connect() -> Option<Pg> {
    let url = url()?;
    let (dsn, password) = split_password(&url);
    Some(Pg { dsn, password })
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-sql-export-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A table of every type the export maps, unique to this test run.
fn orders(pg: &Pg, name: &str) -> String {
    let table = format!("export_{name}_{}", std::process::id());
    pg.script(&format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id bigint, email text, amount numeric(10,2), qty int, ratio double precision,
                               placed date, updated_at timestamptz, paid boolean, note text);
         INSERT INTO {table} VALUES
           (1, 'A@x.io', 490.30, 2, 0.5, '2026-11-17', '2026-11-17 09:30:00+00', true, 'first, with \"quotes\"'),
           (2, 'b@x.io', 12.00, 1, 1e-7, '2026-11-17', '2026-11-17 23:59:59.123456+08', false, NULL),
           (3, 'c@x.io', NULL, NULL, NULL, '2026-11-18', '2026-11-18 00:00:00+00', NULL, 'line
break');"
    ));
    table
}

fn drop_table(pg: &Pg, table: &str) {
    pg.script(&format!("DROP TABLE IF EXISTS {table}"));
}

fn ok(out: &Output) {
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "nothing to stdout: {}", String::from_utf8_lossy(&out.stdout));
}

/// Every row of a file, as text, through dagron-files: what the clean step reads.
fn rows(path: &Path) -> Vec<Vec<String>> {
    use dagron_files::formats::{self, InputSpec};
    let spec = InputSpec::new(path.to_str().unwrap(), None, None, "test").unwrap();
    let mut io = dagron_files::io::Io::default();
    let mut src = formats::open(&mut io, &spec).unwrap();
    let mut out = vec![src.header().to_vec()];
    let mut rec = csv::StringRecord::new();
    while src.read(&mut rec).unwrap() {
        out.push(rec.iter().map(String::from).collect());
    }
    out
}

#[test]
fn a_query_lands_as_csv_json_lines_and_parquet() {
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "formats");
    let dir = scratch("formats");
    let query = format!("SELECT * FROM {table} ORDER BY id;");
    for f in ["csv", "ndjson", "parquet", "csv.gz"] {
        ok(&pg.export(&query, dir.join(format!("orders.{f}")).to_str().unwrap()));
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("orders.csv")).unwrap(),
        "id,email,amount,qty,ratio,placed,updated_at,paid,note\n\
         1,A@x.io,490.30,2,0.5,2026-11-17,2026-11-17 09:30:00+00,true,\"first, with \"\"quotes\"\"\"\n\
         2,b@x.io,12.00,1,1e-07,2026-11-17,2026-11-17 15:59:59.123456+00,false,\n\
         3,c@x.io,,,,2026-11-18,2026-11-18 00:00:00+00,,\"line\nbreak\"\n",
        "numerics as Postgres wrote them, timestamps in UTC, booleans as true/false"
    );
    let ndjson = std::fs::read_to_string(dir.join("orders.ndjson")).unwrap();
    assert!(
        ndjson.starts_with(r#"{"id":1,"email":"A@x.io","amount":"490.30","qty":2,"ratio":0.5,"placed":"2026-11-17""#),
        "typed columns are JSON numbers, numeric stays its exact text: {ndjson}"
    );
    // The same rows whatever the format, as the clean step reads them.
    let csv = rows(&dir.join("orders.csv"));
    assert_eq!(rows(&dir.join("orders.ndjson")), csv);
    assert_eq!(rows(&dir.join("orders.csv.gz")), csv);
    let parquet = rows(&dir.join("orders.parquet"));
    assert_eq!(parquet[0], csv[0]);
    assert_eq!(parquet.len(), 4);
    // Parquet reads typed values back in their canonical text.
    assert_eq!(parquet[1][6], "2026-11-17T09:30:00Z", "a TIMESTAMP, read back as RFC 3339");
    assert_eq!(parquet[2][4], "0.0000001", "a DOUBLE");
    drop_table(&pg, &table);
}

/// A query that ends in a `-- comment` is exported as written: COPY's own
/// syntax goes on a line of its own.
#[test]
fn a_query_ending_in_a_comment_exports() {
    let Some(pg) = connect() else { return };
    let dir = scratch("comment");
    let out = dir.join("c.csv");
    ok(&pg.export("SELECT 1 AS n -- the day's extract\n", out.to_str().unwrap()));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "n\n1\n");
    // A `;` before the comment: described and copied as the same statement.
    ok(&pg.export("SELECT 2 AS n; -- the day's extract", out.to_str().unwrap()));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "n\n2\n");
}

#[test]
fn an_export_reads_and_a_statement_that_writes_is_refused() {
    // `COPY (DELETE … RETURNING *)` would delete the rows it lands before the
    // output is published, and lose them if it is not: the session is
    // read-only, so Postgres refuses it and the table keeps its rows.
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "readonly");
    let dir = scratch("readonly");
    let out = dir.join("gone.csv");
    for write in [format!("DELETE FROM {table} RETURNING id"), format!("UPDATE {table} SET qty = 0 RETURNING id")] {
        let o = pg.export(&write, out.to_str().unwrap());
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(!o.status.success() && err.contains("read-only transaction"), "{write}: {err}");
    }
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "no output and no temporary file");
    ok(&pg.export(&format!("SELECT count(*) AS n, sum(qty) AS q FROM {table}"), out.to_str().unwrap()));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "n,q\n3,3\n", "every row still there, unchanged");
    drop_table(&pg, &table);
}

#[test]
fn a_one_column_null_is_kept_as_a_row_in_every_format() {
    // COPY writes a one-column NULL as a blank line, which a CSV reader skips:
    // each must still be a row, its cell empty.
    let Some(pg) = connect() else { return };
    let dir = scratch("nulls");
    let query = "SELECT v FROM (VALUES (1, 'a'), (2, NULL), (3, ''), (4, E'x\\n\\ny'), (5, NULL)) t(n, v) ORDER BY n";
    for f in ["csv", "ndjson", "parquet"] {
        let out = dir.join(format!("v.{f}"));
        ok(&pg.export(query, out.to_str().unwrap()));
        let got = rows(&out);
        assert_eq!(got.len(), 6, "{f}: the header and five rows: {got:?}");
        assert_eq!(got[1..].iter().map(|r| r[0].as_str()).collect::<Vec<_>>(), ["a", "", "", "x\n\ny", ""], "{f}");
    }
}

#[test]
fn null_as_tells_a_null_from_an_empty_string_in_every_format() {
    // `null_as: NULL`: a CSV writes a NULL as NULL and an empty string as an
    // empty field, quoting the text NULL itself; JSON lines and Parquet write
    // their own null, and keep "" as "". Unset, both are one empty cell.
    let Some(pg) = connect() else { return };
    let dir = scratch("null-as");
    let query = "SELECT id, v, q FROM (VALUES (1, 'a', 10), (2, NULL, NULL), (3, '', 30), (4, 'NULL', 40)) t(id, v, q) ORDER BY id";
    let export = |file: &str, options: Option<&str>| {
        let out = dir.join(file);
        let mut env = vec![("SQL_OUTPUT", out.to_str().unwrap().to_string())];
        if let Some(o) = options {
            env.push(("SQL_OUTPUT_OPTIONS", o.to_string()));
        }
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        ok(&pg.step("export", query, &env).output().unwrap());
        out
    };

    let csv = export("set.csv", Some("{ null_as: NULL }"));
    assert_eq!(std::fs::read_to_string(&csv).unwrap(), "id,v,q\n1,a,10\n2,NULL,NULL\n3,,30\n4,\"NULL\",40\n");
    let ndjson = export("set.ndjson", Some("{ null_as: NULL }"));
    assert_eq!(
        std::fs::read_to_string(&ndjson).unwrap(),
        "{\"id\":1,\"v\":\"a\",\"q\":10}\n{\"id\":2,\"v\":null,\"q\":null}\n{\"id\":3,\"v\":\"\",\"q\":30}\n{\"id\":4,\"v\":\"NULL\",\"q\":40}\n"
    );
    // Any text: `\N`, as Postgres's own text format and MySQL write a NULL.
    let other = export("n.csv", Some(r"{ null_as: '\N' }"));
    assert_eq!(std::fs::read_to_string(&other).unwrap(), "id,v,q\n1,a,10\n2,\\N,\\N\n3,,30\n4,NULL,40\n");
    // Read back with parquet's own reader: dagron-files reads a null as an
    // empty cell, so only Parquet's own fields show which each one is.
    let parquet = export("set.parquet", Some("{ null_as: NULL }"));
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::Field;
    let reader = SerializedFileReader::new(std::fs::File::open(&parquet).unwrap()).unwrap();
    let got: Vec<Vec<Field>> = reader
        .get_row_iter(None)
        .unwrap()
        .map(|r| r.unwrap().get_column_iter().skip(1).map(|(_, f)| f.clone()).collect())
        .collect();
    assert_eq!(
        got,
        vec![
            vec![Field::Str("a".into()), Field::Long(10)],
            vec![Field::Null, Field::Null],
            vec![Field::Str(String::new()), Field::Long(30)],
            vec![Field::Str("NULL".into()), Field::Long(40)],
        ],
        "v and q: a NULL is Parquet's null, an empty string an empty string"
    );

    // Unset: as before, a NULL and an empty string are one empty cell.
    let plain = export("plain.csv", None);
    assert_eq!(std::fs::read_to_string(&plain).unwrap(), "id,v,q\n1,a,10\n2,,\n3,,30\n4,NULL,40\n");
    let plain = export("plain.ndjson", None);
    assert!(std::fs::read_to_string(&plain).unwrap().contains("{\"id\":3,\"v\":null,\"q\":30}"));
}

#[test]
fn a_re_run_writes_the_same_bytes() {
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "rerun");
    let dir = scratch("rerun");
    let query = format!("SELECT * FROM {table} WHERE placed = '2026-11-17' ORDER BY id");
    for f in ["csv", "parquet"] {
        let (a, b) = (dir.join(format!("a.{f}")), dir.join(format!("b.{f}")));
        ok(&pg.export(&query, a.to_str().unwrap()));
        ok(&pg.export(&query, b.to_str().unwrap()));
        assert_eq!(std::fs::read(&a).unwrap(), std::fs::read(&b).unwrap(), "{f}: the same day exported twice");
    }
    drop_table(&pg, &table);
}

#[test]
fn an_empty_result_is_an_empty_file_with_its_columns() {
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "empty");
    let dir = scratch("empty");
    let query = format!("SELECT id, placed FROM {table} WHERE false");
    ok(&pg.export(&query, dir.join("none.csv").to_str().unwrap()));
    assert_eq!(std::fs::read_to_string(dir.join("none.csv")).unwrap(), "id,placed\n");
    ok(&pg.export(&query, dir.join("none.parquet").to_str().unwrap()));
    assert_eq!(rows(&dir.join("none.parquet")), vec![vec!["id".to_string(), "placed".to_string()]]);
    drop_table(&pg, &table);
}

#[test]
fn a_failed_export_leaves_nothing() {
    let Some(pg) = connect() else { return };
    let dir = scratch("failed");
    let out = dir.join("out.csv");
    // Refused when described, before any row.
    let o = pg.export("SELECT no_such_column FROM pg_class", out.to_str().unwrap());
    assert!(!o.status.success());
    assert!(String::from_utf8_lossy(&o.stderr).contains("no_such_column"), "{}", String::from_utf8_lossy(&o.stderr));
    // Failing part-way through the rows: a division by zero on the 1000th.
    let o = pg.export("SELECT g, 1 / (1000 - g) AS x FROM generate_series(1, 2000) g", out.to_str().unwrap());
    assert!(!o.status.success());
    assert!(String::from_utf8_lossy(&o.stderr).contains("division by zero"), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "no output and no temporary file");
}

#[test]
fn an_output_the_step_cannot_open_fails_it_before_the_query_runs() {
    // A path under a file, which no directory can be made at: refused before
    // the COPY starts, so a slow query is not run to its first row first.
    let Some(pg) = connect() else { return };
    let dir = scratch("unwritable");
    std::fs::write(dir.join("a-file"), b"").unwrap();
    let out = dir.join("a-file/out.csv");
    let t = std::time::Instant::now();
    let o = pg.export("SELECT pg_sleep(10) AS slept", out.to_str().unwrap());
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(!o.status.success() && err.contains("a-file"), "{err}");
    assert!(t.elapsed() < std::time::Duration::from_secs(5), "failed before the query ran: {:?}", t.elapsed());
}

#[test]
fn a_stopped_export_cancels_its_copy_and_leaves_nothing() {
    let Some(pg) = connect() else { return };
    let dir = scratch("stopped");
    let out = dir.join("slow.parquet");
    let child = pg
        .step(
            "export",
            "SELECT g, pg_sleep(0.01) AS s FROM generate_series(1, 3000) g",
            &[("SQL_OUTPUT", out.to_str().unwrap())],
        )
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    let started = Instant::now();
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    let o = child.wait_with_output().unwrap();
    let e = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(143), "{e}");
    assert!(started.elapsed() < Duration::from_secs(10), "stopped promptly");
    assert!(e.contains("nothing was committed"), "{e}");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "no output and no temporary file");
}

#[test]
fn an_export_lands_in_an_object_store() {
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "objects");
    let dir = scratch("objects");
    let url = format!("file://{}/raw/orders/ds=2026-11-17/orders.ndjson", dir.display());
    ok(&pg.export(&format!("SELECT id, email FROM {table} ORDER BY id"), &url));
    assert_eq!(
        std::fs::read_to_string(dir.join("raw/orders/ds=2026-11-17/orders.ndjson")).unwrap(),
        "{\"id\":1,\"email\":\"A@x.io\"}\n{\"id\":2,\"email\":\"b@x.io\"}\n{\"id\":3,\"email\":\"c@x.io\"}\n"
    );
    drop_table(&pg, &table);
}

#[test]
fn only_postgres_exports_and_the_others_are_told_how_to_unload() {
    for (engine, dsn, says) in [
        ("redshift", "postgres://u@127.0.0.1:1/db", "UNLOAD"),
        ("clickhouse", "http://127.0.0.1:1/", "INSERT INTO FUNCTION s3"),
    ] {
        let o = Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
            .env_clear()
            .env("SQL_ENGINE", engine)
            .env("SQL_DSN", dsn)
            .env("SQL_MODE", "export")
            .env("SQL_STATEMENT", "SELECT 1")
            .env("SQL_OUTPUT", "/nonexistent/x.csv")
            .output()
            .unwrap();
        assert!(!o.status.success());
        let e = String::from_utf8_lossy(&o.stderr);
        assert!(e.contains(says), "{engine}: {e}");
    }
    let o = Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
        .env_clear()
        .env("SQL_ENGINE", "postgres")
        .env("SQL_DSN", "postgres://u@127.0.0.1:1/db")
        .env("SQL_MODE", "export")
        .env("SQL_STATEMENT", "SELECT 1")
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&o.stderr).contains("SQL_OUTPUT"), "the output is required, before connecting");
}

/// The step as a `step: sql-export` task runs it: its `with:` as JSON in
/// DAGRON_STEP_WITH, the password from SQL_PASSWORD (a secret), nothing else.
fn step_task(with: &serde_json::Value, env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"));
    cmd.env_clear().env("LOG_LEVEL", "warn").env("DAGRON_STEP_WITH", with.to_string()).envs(env.iter().copied());
    cmd
}

#[test]
fn a_step_task_exports_what_the_variables_would() {
    let Some(pg) = connect() else { return };
    let table = orders(&pg, "step_task");
    let dir = scratch("step-task");
    let query = format!("SELECT id, email, note FROM {table} ORDER BY id");
    let by_env = dir.join("env.csv");
    let env = [("SQL_OUTPUT", by_env.to_str().unwrap()), ("SQL_OUTPUT_OPTIONS", "{ null_as: NULL }")];
    ok(&pg.step("export", &query, &env).output().unwrap());

    let by_with = dir.join("with.csv");
    let with = serde_json::json!({
        "engine": "postgres",
        "dsn": pg.dsn,
        "query": query,
        "output": { "url": by_with.to_str().unwrap(), "null_as": "NULL" },
    });
    let password: Vec<(&str, &str)> = pg.password.iter().map(|p| ("SQL_PASSWORD", p.as_str())).collect();
    ok(&step_task(&with, &password).output().unwrap());
    assert_eq!(std::fs::read(&by_with).unwrap(), std::fs::read(&by_env).unwrap(), "the same bytes either way");
    assert!(std::fs::read_to_string(&by_with).unwrap().contains(",NULL\n"), "with.output's options are read");
}

#[test]
fn a_step_task_is_configured_by_its_with_alone() {
    // Nothing here reaches a store: each is refused before connecting.
    let with = serde_json::json!({
        "engine": "postgres",
        "dsn": "postgres://u@127.0.0.1:1/db",
        "query": "SELECT 1",
        "output": "/nonexistent/x.csv",
    });
    for k in ["SQL_MODE", "SQL_OUTPUT", "SQL_STATEMENT", "SQL_ENGINE", "SQL_OUTPUT_OPTIONS"] {
        let o = step_task(&with, &[(k, "x")]).output().unwrap();
        assert!(!o.status.success(), "{k}");
        let e = String::from_utf8_lossy(&o.stderr);
        assert!(e.contains(&format!("DAGRON_STEP_WITH and {k} are both set")), "{k}: {e}");
    }
    let refused = |patch: serde_json::Value, says: &str| {
        let mut w = with.clone();
        for (k, v) in patch.as_object().unwrap() {
            if v.is_null() {
                w.as_object_mut().unwrap().remove(k);
            } else {
                w[k] = v.clone();
            }
        }
        let o = step_task(&w, &[]).output().unwrap();
        assert!(!o.status.success(), "{patch}");
        let e = String::from_utf8_lossy(&o.stderr);
        assert!(e.contains(says), "{patch}: {e}");
        assert!(!e.contains("hunter2"), "{e}");
    };
    refused(serde_json::json!({ "engine": "clickhouse" }), "reads from postgres");
    refused(serde_json::json!({ "dsn": "postgres://u:hunter2@127.0.0.1:1/db" }), "carries a password");
    refused(serde_json::json!({ "output": null }), "with.output is required");
    refused(serde_json::json!({ "query": null }), "with.query is required");
    refused(serde_json::json!({ "qeury": "SELECT 1" }), "no 'qeury'");
    refused(serde_json::json!({ "output": { "url": "/nonexistent/x.csv", "delimitr": ";" } }), "delimitr");
}
