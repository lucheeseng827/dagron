//! The `object-store` build: URLs for input and output, and `csv-stats.json`
//! through dagron's artifact API. `file://` goes through the same object_store
//! code (streamed read, multipart write) as `s3://`, `gs://` and `az://`.
#![cfg(feature = "object-store")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-csv");
const RAW: &str = "id,email\n 1 ,A@X.IO\n2,\n1,a@x.io\n";
const RECIPE: &str = r#"[{ transform: { "*": trim, email: lower } }, { filter: { email: not_null } }, { dedupe: [id] }]"#;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-csv-os-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn url(p: &Path) -> String {
    format!("file://{}", p.display())
}

fn run(env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(BIN);
    for k in ["CSV_RECIPE_FILE", "DAGRON_TASK", "DAGRON_ARTIFACTS", "DAGRON_ARTIFACTS_API", "DAGRON_ARTIFACTS_TOKEN"] {
        cmd.env_remove(k);
    }
    // The artifact API is on loopback here; a sandbox's proxy must not take it.
    cmd.env("NO_PROXY", "127.0.0.1,localhost").env("no_proxy", "127.0.0.1,localhost");
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

#[test]
fn reads_and_writes_object_store_urls() {
    let dir = scratch("urls");
    std::fs::write(dir.join("raw.csv"), RAW).unwrap();
    let out = dir.join("clean/out.csv");
    let o = run(&[("CSV_INPUT", &url(&dir.join("raw.csv"))), ("CSV_OUTPUT", &url(&out)), ("CSV_RECIPE", RECIPE)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "id,email\n1,a@x.io\n");
    assert!(String::from_utf8_lossy(&o.stdout).contains(r#""rows_in":3,"rows_out":1"#));
}

#[test]
fn a_failed_upload_leaves_no_object_and_no_parts() {
    let dir = scratch("fail");
    std::fs::write(dir.join("raw.csv"), "n\n1\nx\n").unwrap();
    std::fs::create_dir_all(dir.join("clean")).unwrap();
    let out = dir.join("clean/out.csv");
    let o = run(&[
        ("CSV_INPUT", &url(&dir.join("raw.csv"))),
        ("CSV_OUTPUT", &url(&out)),
        ("CSV_RECIPE", "on_invalid: fail\nsteps: [{ cast: { n: int } }]"),
    ]);
    assert_eq!(o.status.code(), Some(3), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(!out.exists());
    let left: Vec<_> = std::fs::read_dir(dir.join("clean")).unwrap().collect();
    assert!(left.is_empty(), "the aborted upload left {left:?}");
}

#[test]
fn a_missing_object_is_an_io_error_naming_it() {
    let dir = scratch("missing");
    let o = run(&[
        ("CSV_INPUT", &url(&dir.join("nope.csv"))),
        ("CSV_OUTPUT", &url(&dir.join("out.csv"))),
        ("CSV_RECIPE", RECIPE),
    ]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("nope.csv"));
}

/// One HTTP request, answered 204: its request line, headers and body.
fn serve_once(listener: TcpListener) -> std::thread::JoinHandle<(String, Vec<String>, Vec<u8>)> {
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let mut headers = Vec::new();
        let mut length = 0;
        loop {
            let mut h = String::new();
            reader.read_line(&mut h).unwrap();
            let h = h.trim_end().to_string();
            if h.is_empty() {
                break;
            }
            if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                length = v.trim().parse().unwrap();
            }
            headers.push(h);
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let mut w = stream;
        w.write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n").unwrap();
        (line.trim_end().to_string(), headers, body)
    })
}

#[test]
fn step_counts_go_to_the_artifact_api() {
    let dir = scratch("api");
    std::fs::write(dir.join("raw.csv"), RAW).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let api = format!("http://{}/task/v1/artifacts/", listener.local_addr().unwrap());
    let server = serve_once(listener);
    let o = run(&[
        ("CSV_INPUT", dir.join("raw.csv").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("out.csv").to_str().unwrap()),
        ("CSV_RECIPE", RECIPE),
        ("DAGRON_TASK", "clean.step"),
        ("DAGRON_ARTIFACTS_API", &api),
        ("DAGRON_ARTIFACTS_TOKEN", "attempt-token"),
    ]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let (request, headers, body) = server.join().unwrap();
    assert_eq!(request, "PUT /task/v1/artifacts/clean.step/csv-stats.json HTTP/1.1");
    assert!(headers.iter().any(|h| h.eq_ignore_ascii_case("authorization: Bearer attempt-token")), "{headers:?}");
    let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["rows_out"], 1);
    assert_eq!(doc["steps"][1]["does"], "filter email");
    assert_eq!(doc["steps"][1]["dropped"], 1);
}

#[test]
fn an_unreachable_artifact_api_is_a_warning_not_a_failure() {
    let dir = scratch("api-down");
    std::fs::write(dir.join("raw.csv"), RAW).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port(); // closed again
    let o = run(&[
        ("CSV_INPUT", dir.join("raw.csv").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("out.csv").to_str().unwrap()),
        ("CSV_RECIPE", RECIPE),
        ("DAGRON_TASK", "clean.step"),
        ("DAGRON_ARTIFACTS_API", &format!("http://127.0.0.1:{port}/task/v1/artifacts")),
        ("DAGRON_ARTIFACTS_TOKEN", "t"),
    ]);
    assert!(o.status.success(), "the output is in place; the report is best-effort");
    assert!(String::from_utf8_lossy(&o.stderr).contains("warning: csv-stats.json not kept"));
    assert!(dir.join("out.csv").exists());
}

/// Parquet through a URL: written as a multipart upload, read back from a
/// temporary copy (Parquet is read from its end), the copy removed after.
#[cfg(feature = "parquet")]
#[test]
fn parquet_through_urls() {
    let dir = scratch("parquet");
    std::fs::write(dir.join("raw.csv"), RAW).unwrap();
    let pq = dir.join("clean/out.parquet");
    let o = run(&[("CSV_INPUT", &url(&dir.join("raw.csv"))), ("CSV_OUTPUT", &url(&pq)), ("CSV_RECIPE", RECIPE)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let back = dir.join("back.csv");
    let tmp = dir.join("tmp");
    std::fs::create_dir_all(&tmp).unwrap();
    let o = run(&[
        ("CSV_INPUT", &url(&pq)),
        ("CSV_OUTPUT", &url(&back)),
        ("CSV_RECIPE", "- select: [\"*\"]"),
        ("TMPDIR", tmp.to_str().unwrap()),
    ]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read_to_string(&back).unwrap(), "id,email\n1,a@x.io\n");
    assert_eq!(std::fs::read_dir(&tmp).unwrap().count(), 0, "the temporary copy is removed");
}

/// A wildcard in a URL lists the objects beside it, not below it.
#[test]
fn a_url_pattern_reads_the_objects_it_matches() {
    let dir = scratch("glob");
    std::fs::create_dir_all(dir.join("in/deeper")).unwrap();
    std::fs::write(dir.join("in/b.csv"), "id,email\n2,b@x.io\n").unwrap();
    std::fs::write(dir.join("in/a.csv"), "id,email\n1,a@x.io\n").unwrap();
    std::fs::write(dir.join("in/deeper/c.csv"), "id,email\n3,c@x.io\n").unwrap();
    let out = dir.join("out.csv");
    let o = run(&[("CSV_INPUT", &format!("{}/*.csv", url(&dir.join("in")))), ("CSV_OUTPUT", &url(&out)), ("CSV_RECIPE", RECIPE)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "id,email\n1,a@x.io\n2,b@x.io\n");
}

/// The author's subcommands read a URL as the task does. They open it through
/// an `Io` of their own, which must not take the runtime with it when it goes:
/// the body is read after the open returns.
#[test]
fn init_and_preview_read_urls() {
    let dir = scratch("authoring");
    let rows: String = (0..2000).map(|i| format!("{i},User{i}@X.IO\n")).collect();
    std::fs::write(dir.join("raw.csv"), format!("id,email\n{rows}")).unwrap();
    let sample = url(&dir.join("raw.csv"));

    let mut cmd = Command::new(BIN);
    let o = cmd.args(["init", "--sample", &sample]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let draft = String::from_utf8_lossy(&o.stdout);
    assert!(draft.contains("(2000 rows read)") || draft.contains("rows read"), "{draft}");
    assert!(draft.contains("id: int"), "{draft}");

    let mut cmd = Command::new(BIN);
    cmd.env_remove("CSV_RECIPE_FILE").env("CSV_RECIPE", RECIPE);
    let o = cmd.args(["preview", "--input", &sample, "--rows", "3"]).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(String::from_utf8_lossy(&o.stdout).contains("0,user0@x.io"), "{}", String::from_utf8_lossy(&o.stdout));
}
