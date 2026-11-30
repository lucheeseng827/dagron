//! The connector step end to end, against a fake Airbyte source
//! (`tests/fake_source.py`, run by `python3`; skipped where there is none):
//! the protocol's three commands, each stream landed as JSON lines, the
//! credentials kept out of logs and out of the connector's environment, and
//! every failure (and a stop) landing nothing. Unix only: the fake is run by
//! `python3`, and a stop is sent with `kill`.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-connector");
const KEY: &str = "sk_test_secret_1234";

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-connector-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn fake() -> Option<Vec<String>> {
    let ok = Command::new("python3").arg("--version").output().is_ok_and(|o| o.status.success());
    if !ok {
        // In CI these tests are the adapter's only coverage: none run is a
        // failure there, not a pass.
        assert!(std::env::var_os("CI").is_none(), "CI has no python3 to run the fake connector");
        eprintln!("skipped: no python3 to run the fake connector");
        return None;
    }
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake_source.py");
    Some(vec!["python3".into(), script.display().to_string()])
}

fn command(with: &serde_json::Value, env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(BIN);
    c.env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("DAGRON_STEP_WITH", with.to_string())
        .envs(env.iter().copied());
    c
}

fn run_with(with: &serde_json::Value, env: &[(&str, &str)]) -> Output {
    command(with, env).output().unwrap()
}

fn failed(o: &Output, code: i32) -> String {
    assert_eq!(o.status.code(), Some(code), "stdout {} stderr {}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr));
    let e = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(!e.contains(KEY), "the credential, said: {e}");
    e
}

fn lines(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect()
}

fn landed(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir).map_or(Vec::new(), |d| d.flatten().map(|e| e.file_name().into_string().unwrap()).collect());
    names.sort();
    names
}

/// A spec for the fake connector: `extra` merged into its config.
fn spec(fake: &[String], out: &Path, streams: &[&str], config: serde_json::Value) -> serde_json::Value {
    let mut c = serde_json::json!({ "api_key": { "from_env": "FAKE_KEY" }, "start_date": "2026-11-19" });
    for (k, v) in config.as_object().unwrap() {
        c[k] = v.clone();
    }
    serde_json::json!({ "config": c, "streams": streams, "output": format!("{}/", out.display()), "command": fake })
}

#[test]
fn each_stream_lands_as_json_lines_its_credential_kept_secret() {
    let Some(fake) = fake() else { return };
    let dir = scratch("land");
    let (out, tmp) = (dir.join("out"), dir.join("tmp"));
    std::fs::create_dir_all(&tmp).unwrap();
    let seen = dir.join("seen.json");
    let with = spec(&fake, &out, &["orders", "events"], serde_json::json!({ "records": 3, "seen": seen.display().to_string() }));
    let tmp_s = tmp.display().to_string();
    let env = [
        ("FAKE_KEY", KEY),
        ("AWS_SECRET_ACCESS_KEY", "the-lake-s-key"),
        ("DAGRON_SECRETS_DIR", "/run/dagron/secrets"),
        ("TMPDIR", tmp_s.as_str()),
    ];
    let o = run_with(&with, &env);
    let stderr = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(o.status.success(), "{stderr}");
    let said: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(said["records"], 6);
    assert_eq!(said["streams"], serde_json::json!({ "events": 3, "orders": 3 }));
    // One file a stream asked for, one record's data a line.
    assert_eq!(landed(&out), ["events.ndjson", "orders.ndjson"]);
    let orders = lines(&out.join("orders.ndjson"));
    assert_eq!(orders.len(), 3);
    assert_eq!(orders[2], serde_json::json!({ "id": 2, "stream": "orders", "start": "2026-11-19", "note": "a \"quoted\"\nline" }));
    // What the connector was given: the config filled in, the catalog of the
    // streams asked for as it offers them, and none of the task's secrets.
    let seen: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&seen).unwrap()).unwrap();
    assert_eq!(seen["config"]["api_key"], KEY);
    let modes: Vec<(String, String)> = seen["catalog"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["stream"]["name"].as_str().unwrap().into(), s["sync_mode"].as_str().unwrap().into()))
        .collect();
    assert_eq!(modes, [("orders".into(), "full_refresh".into()), ("events".into(), "incremental".into())]);
    assert_eq!(seen["catalog"]["streams"][1]["cursor_field"], serde_json::json!(["ts"]));
    let names = seen["env"].as_array().unwrap();
    for withheld in ["FAKE_KEY", "AWS_SECRET_ACCESS_KEY", "DAGRON_STEP_WITH", "DAGRON_SECRETS_DIR"] {
        assert!(!names.iter().any(|n| n == withheld), "{withheld} reached the connector");
    }
    // Its logs and stderr passed on, the credential masked.
    assert!(stderr.contains("[INFO] reading with key ***") && stderr.contains("the key *** is about to expire"), "{stderr}");
    assert!(!stderr.contains(KEY), "{stderr}");
    assert!(landed(&tmp).is_empty(), "the private directory is gone");
}

#[test]
fn a_record_lands_as_the_connector_wrote_it() {
    let Some(fake) = fake() else { return };
    let out = scratch("precise").join("out");
    let o = run_with(&spec(&fake, &out, &["orders"], serde_json::json!({ "mode": "precise", "records": 0 })), &[("FAKE_KEY", KEY)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    // A number past what a float holds, a decimal's every digit, and the
    // order of the keys: as written, not re-serialized.
    let landed = std::fs::read_to_string(out.join("orders.ndjson")).unwrap();
    assert_eq!(landed, "{\"amount\":12345678901234567890123,\"price\":0.12345678901234567890,\"b\":1,\"a\":2}\n");
}

#[test]
fn a_stream_with_no_records_lands_an_empty_file() {
    let Some(fake) = fake() else { return };
    let out = scratch("empty").join("out");
    let o = run_with(&spec(&fake, &out, &["customers"], serde_json::json!({ "records": 0 })), &[("FAKE_KEY", KEY)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read(out.join("customers.ndjson")).unwrap(), b"");
    let said: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(said["streams"]["customers"], 0);
}

#[test]
fn every_failure_lands_nothing() {
    let Some(fake) = fake() else { return };
    let dir = scratch("fail");
    let out = dir.join("out");
    let key = [("FAKE_KEY", KEY)];
    let case = |streams: &[&str], config: serde_json::Value| spec(&fake, &out, streams, config);
    // The connector's own error, its credential masked.
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "mode": "fail" })), &key), 1);
    assert!(e.contains("Invalid API key (401 for key ***)") && e.contains("nothing was committed"), "{e}");
    assert!(landed(&out).is_empty());
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "mode": "stray" })), &key), 1);
    assert!(e.contains("\"refunds\", a stream not asked for"), "{e}");
    // A message is read as what it says it is, whatever else it holds.
    // A RECORD cut short is a record lost: the read fails, landing nothing,
    // though the connector exits 0, whatever order the cut line's keys came in.
    // So is a message cut short at `discover`: the catalog that follows it
    // is not taken, and the cut line (the key in it) is not passed on.
    let o = run_with(&case(&["orders"], serde_json::json!({ "mode": "cutdiscover" })), &key);
    let e = failed(&o, 1);
    assert!(e.contains("the connector's discover sent a line that starts as a JSON object but is not JSON"), "{e}");
    assert!(!e.contains("discovering with key"), "the cut line is not passed on: {e}");
    assert!(landed(&out).is_empty());
    for mode in ["cutrecord", "cutfirst"] {
        let o = run_with(&case(&["orders"], serde_json::json!({ "mode": mode })), &key);
        let e = failed(&o, 1);
        assert!(e.contains("a line that starts as a JSON object but is not JSON (a message cut short?)"), "{mode}: {e}");
        assert!(!String::from_utf8_lossy(&o.stderr).contains("\"id\":2"), "{mode}: the cut line is not passed on");
        assert!(landed(&out).is_empty(), "{mode}");
    }
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "mode": "oddtrace" })), &key), 1);
    assert!(e.contains("the connector's read: Rate limited"), "{e}");
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "mode": "nodata" })), &key), 1);
    assert!(e.contains("a record of \"orders\" whose data is not an object"), "{e}");
    let mut big = case(&["orders"], serde_json::json!({ "mode": "big", "records": 5 }));
    big["max_bytes"] = 1_500_000.into();
    let e = failed(&run_with(&big, &key), 1);
    assert!(e.contains("past max_bytes (1500000)"), "{e}");
    assert!(landed(&out).is_empty());
    // The spec's faults: exit 2, before anything is read.
    let e = failed(&run_with(&case(&["orders", "refunds"], serde_json::json!({})), &key), 2);
    assert!(e.contains("no stream \"refunds\" (it has: customers, events, orders)"), "{e}");
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({})), &[]), 2);
    assert!(e.contains("config.api_key: FAKE_KEY is not set"), "{e}");
    // A secret by the connector's own word, written out: refused by its spec.
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "partner_code": "pc_written_out" })), &key), 2);
    assert!(e.contains("config.partner_code is a secret in the connector's own spec") && !e.contains("pc_written_out"), "{e}");
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({})), &[("FAKE_KEY", KEY), ("CONNECTOR_SPEC", "x")]), 2);
    assert!(e.contains("DAGRON_STEP_WITH and CONNECTOR_SPEC are both set"), "{e}");
    assert!(landed(&out).is_empty());
    // A line that never ends: refused at the most a message may be, not read
    // on until memory runs out, and the connector stopped.
    let started = Instant::now();
    let e = failed(&run_with(&case(&["orders"], serde_json::json!({ "mode": "endless" })), &key), 1);
    assert!(e.contains("a line past 67108864 bytes, the most a message may be"), "{e}");
    assert!(started.elapsed() < Duration::from_secs(60), "{:?}", started.elapsed());
    assert!(landed(&out).is_empty());
    // A stray line that is no message (a Python dict as Python prints it
    // too) may hold a record's data: counted, not passed on, and the read
    // goes on.
    let o = run_with(&case(&["orders"], serde_json::json!({ "mode": "noise" })), &key);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success(), "{stderr}");
    assert!(!stderr.contains("this line is no message") && !stderr.contains("a dict, as Python prints one"), "{stderr}");
    assert!(stderr.contains("the connector's read printed 2 lines on stdout that are no message ("), "{stderr}");
    assert!(stderr.contains(" bytes): not passed on, as one may hold a record's data (log_stray: true passes them on"), "{stderr}");
    // `log_stray: true` passes them on, masked, for debugging a connector.
    let mut loud = case(&["orders"], serde_json::json!({ "mode": "noise" }));
    loud["log_stray"] = true.into();
    let o = run_with(&loud, &key);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success() && stderr.contains("this line is no message"), "{stderr}");
    assert!(stderr.contains("{'note': 'a dict, as Python prints one'}") && !stderr.contains("not passed on, as"), "{stderr}");
    // So at `check`: the connector's stray print there is counted, not said.
    let o = run_with(&case(&["orders"], serde_json::json!({ "mode": "checknoise" })), &key);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success() && !stderr.contains("checking with key"), "{stderr}");
    assert!(stderr.contains("the connector's check printed a line on stdout that is no message"), "{stderr}");
}

#[test]
fn a_state_file_reads_only_what_is_new_and_is_saved_once_the_streams_land() {
    let Some(fake) = fake() else { return };
    let dir = scratch("state");
    let state = dir.join("state").join("fake.json");
    let key = [("FAKE_KEY", KEY)];
    let run = |day: &str, config: serde_json::Value| {
        let out = dir.join(day);
        let mut with = spec(&fake, &out, &["orders", "customers"], config);
        with["state"] = state.display().to_string().into();
        (run_with(&with, &key), out)
    };
    let ids = |f: &Path| -> Vec<u64> { lines(f).iter().map(|l| l["id"].as_u64().unwrap()).collect() };
    let cursor = || -> u64 {
        let s: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&state).unwrap()).unwrap();
        s["state"].as_array().unwrap().iter().find(|m| m["stream"]["stream_descriptor"]["name"] == "orders").unwrap()["stream"]["stream_state"]["cursor"]
            .as_u64()
            .unwrap()
    };
    // The first run: no state yet, so from the start; the state saved.
    let (o, out) = run("d1", serde_json::json!({}));
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success() && stderr.contains("no state at"), "{stderr}");
    assert_eq!(ids(&out.join("orders.ndjson")), [0, 1]);
    assert_eq!(cursor(), 2);
    let summary: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(summary["state"], "saved");
    // The next: on from it, for a stream read incrementally (`orders`, with a
    // cursor); one offering full refresh only (`customers`) is read whole.
    let (o, out) = run("d2", serde_json::json!({}));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(ids(&out.join("orders.ndjson")), [2, 3]);
    assert_eq!(ids(&out.join("customers.ndjson")), [0, 1]);
    assert_eq!(cursor(), 4);
    // The same day again, or an earlier one, however spelt: it would read on
    // from the state and replace that day's rows with fewer, so it is
    // refused, the day's rows left whole.
    let (o, out) = run("d2", serde_json::json!({}));
    assert!(failed(&o, 2).contains("was saved by the run that landed"));
    assert_eq!(ids(&out.join("orders.ndjson")), [2, 3]);
    let (o, out) = run("./d1/../d1", serde_json::json!({}));
    assert!(failed(&o, 2).contains("was saved by the run that landed"));
    assert_eq!(ids(&out.join("orders.ndjson")), [0, 1]);
    // Through a symlink to it, the output directory itself the link.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.join("d1"), dir.join("d1link")).unwrap();
        let (o, out) = run("d1link", serde_json::json!({}));
        assert!(failed(&o, 2).contains("was saved by the run that landed"));
        assert_eq!(ids(&out.join("orders.ndjson")), [0, 1]);
    }
    assert_eq!(cursor(), 4);
    // A run that fails leaves it as it was: the next reads the same rows.
    let (o, out) = run("d3", serde_json::json!({ "mode": "fail" }));
    failed(&o, 1);
    assert!(landed(&out).is_empty());
    assert_eq!(cursor(), 4);
    // A connector that gives no state leaves it as it was, saying so, but
    // its output is recorded: a later run into it is refused all the same.
    let (o, _) = run("d4", serde_json::json!({ "mode": "nostate" }));
    assert!(o.status.success() && String::from_utf8_lossy(&o.stderr).contains("gave no state"));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&o.stdout).unwrap()["state"], "unchanged");
    assert_eq!(cursor(), 4);
    let (o, out) = run("d4", serde_json::json!({}));
    assert!(failed(&o, 2).contains("was saved by the run that landed"));
    assert_eq!(ids(&out.join("orders.ndjson")), [4, 5]);
    // A connector's state as it is (from elsewhere) is one to start from.
    std::fs::write(&state, r#"[{"type":"STREAM","stream":{"stream_descriptor":{"name":"orders"},"stream_state":{"cursor":10}}}]"#).unwrap();
    let (o, out) = run("d6", serde_json::json!({}));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(ids(&out.join("orders.ndjson")), [10, 11]);
    assert_eq!(cursor(), 12);
    // A file there that is no state: the spec's to fix (exit 2), nothing read.
    std::fs::write(&state, "not json").unwrap();
    let (o, out) = run("d5", serde_json::json!({}));
    assert!(failed(&o, 2).contains("is not a connector's state"));
    assert!(landed(&out).is_empty());
}

#[test]
fn a_first_run_that_gives_no_state_is_recorded_all_the_same() {
    let Some(fake) = fake() else { return };
    let dir = scratch("nostate-first");
    let state = dir.join("state.json");
    let key = [("FAKE_KEY", KEY)];
    let run = |day: &str, config: serde_json::Value| {
        let out = dir.join(day);
        let mut with = spec(&fake, &out, &["orders"], config);
        with["state"] = state.display().to_string().into();
        (run_with(&with, &key), out)
    };
    // No file, no state given: the file is written, its output recorded.
    let (o, _) = run("e1", serde_json::json!({ "mode": "nostate" }));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let saved: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&state).unwrap()).unwrap();
    assert_eq!(saved["state"], serde_json::Value::Null);
    // A later run gives state; a re-run into the first day is still refused.
    let (o, _) = run("e2", serde_json::json!({}));
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let (o, out) = run("e1", serde_json::json!({}));
    assert!(failed(&o, 2).contains("was saved by the run that landed"));
    assert_eq!(lines(&out.join("orders.ndjson")).len(), 2);
}

#[test]
fn a_config_the_connector_s_check_refuses_fails_before_discover() {
    let Some(fake) = fake() else { return };
    let out = scratch("check").join("out");
    let e = failed(&run_with(&spec(&fake, &out, &["orders"], serde_json::json!({ "mode": "badkey" })), &[("FAKE_KEY", KEY)]), 1);
    // In the connector's own words, its credential masked; nothing asked after.
    assert!(e.contains("the connector's check: 401 Unauthorized: the key *** is not valid (FAILED)"), "{e}");
    assert!(!e.contains("discover was asked"), "{e}");
    assert!(landed(&out).is_empty());
}

#[test]
fn a_short_credential_is_masked_where_it_stands_alone() {
    let Some(fake) = fake() else { return };
    let out = scratch("short").join("out");
    // Three characters: too short to mask inside other words, masked where
    // it stands alone (the fake logs it and says it on stderr).
    let o = run_with(&spec(&fake, &out, &["orders"], serde_json::json!({})), &[("FAKE_KEY", "k3y")]);
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success(), "{stderr}");
    assert!(stderr.contains("reading with key ***") && stderr.contains("the key *** is about to expire"), "{stderr}");
    assert!(!stderr.contains(" k3y"), "{stderr}");
}

#[test]
fn the_image_s_own_entrypoint_runs_where_no_command_is_given() {
    let Some(fake) = fake() else { return };
    let out = scratch("entry").join("out");
    let mut with = spec(&fake, &out, &["orders"], serde_json::json!({}));
    with.as_object_mut().unwrap().remove("command");
    let entry = fake.join(" ");
    let o = run_with(&with, &[("FAKE_KEY", KEY), ("AIRBYTE_ENTRYPOINT", entry.as_str())]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(lines(&out.join("orders.ndjson")).len(), 2);
    let e = failed(&run_with(&with, &[("FAKE_KEY", KEY)]), 2);
    assert!(e.contains("AIRBYTE_ENTRYPOINT is not set"), "{e}");
}

/// Run `with` (a connector that hangs in its read), stop it once the read has
/// begun, and see it end, stopped, within 5 s, having landed nothing.
fn stopped_in_its_read(with: &serde_json::Value, seen: &Path, out: &Path) {
    let mut child = command(with, &[("FAKE_KEY", KEY)]).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    // Into the read, which hangs after a record: the fake writes what it was
    // given as the read begins.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !seen.exists() {
        assert!(Instant::now() < deadline && child.try_wait().unwrap().is_none(), "the read never began");
        std::thread::sleep(Duration::from_millis(20));
    }
    let started = Instant::now();
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("the step went on past its stop");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(128 + 15));
    assert!(started.elapsed() < Duration::from_secs(5), "stopped in {:?}", started.elapsed());
    let mut said = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut said).unwrap();
    assert!(said.contains("stopped by SIGTERM"), "{said}");
    assert!(landed(out).is_empty(), "{:?}", landed(out));
}

#[test]
fn a_stop_ends_the_connector_and_lands_nothing() {
    let Some(fake) = fake() else { return };
    let dir = scratch("stop");
    let (out, seen) = (dir.join("out"), dir.join("seen.json"));
    let with = spec(&fake, &out, &["orders"], serde_json::json!({ "mode": "hang", "seen": seen.display().to_string() }));
    stopped_in_its_read(&with, &seen, &out);
}

#[test]
fn a_stop_ends_a_wrapped_connector_whole() {
    let Some(fake) = fake() else { return };
    let dir = scratch("stop-wrapped");
    let (out, seen) = (dir.join("out"), dir.join("seen.json"));
    // An entrypoint that is a wrapper, the connector its child: stopping the
    // wrapper alone would leave the connector holding the pipes, and the step
    // waiting on them.
    let mut wrapped = vec!["sh".to_string(), "-c".into(), "\"$@\" & wait $!".into(), "sh".into()];
    wrapped.extend(fake);
    let with = spec(&wrapped, &out, &["orders"], serde_json::json!({ "mode": "hang", "seen": seen.display().to_string() }));
    stopped_in_its_read(&with, &seen, &out);
}

#[test]
fn a_commit_refused_partway_says_which_streams_landed() {
    let Some(fake) = fake() else { return };
    let out = scratch("partly").join("out");
    // Streams are committed in name order: customers lands, then orders'
    // place is a directory, which its rename into place is refused.
    std::fs::create_dir_all(out.join("orders.ndjson").join("in-the-way")).unwrap();
    let o = run_with(&spec(&fake, &out, &["orders", "customers"], serde_json::json!({})), &[("FAKE_KEY", KEY)]);
    let e = failed(&o, 1);
    assert!(
        e.contains("output orders: ") && e.contains("landed before it, and left: customers.ndjson; orders.ndjson and the rest were not committed"),
        "{e}"
    );
    assert!(!e.contains("nothing was committed"), "{e}");
    assert_eq!(lines(&out.join("customers.ndjson")).len(), 2);
}

/// The same through an object store (a `file://` URL): its commit can fail
/// after the object is in place, so the failure says whether it landed is not
/// known, and fails as an error, not a panic.
#[cfg(feature = "object-store")]
#[test]
fn a_commit_an_object_store_refuses_says_its_outcome_is_not_known() {
    let Some(fake) = fake() else { return };
    let out = scratch("partly-object").join("out");
    std::fs::create_dir_all(out.join("orders.ndjson").join("in-the-way")).unwrap();
    let mut with = spec(&fake, &out, &["orders", "customers"], serde_json::json!({}));
    with["output"] = format!("file://{}/", out.display()).into();
    let o = run_with(&with, &[("FAKE_KEY", KEY)]);
    let e = failed(&o, 1);
    assert!(
        e.contains("landed before it, and left: customers.ndjson; whether orders.ndjson landed is not known") && e.contains("check it"),
        "{e}"
    );
    assert!(!e.contains("panicked"), "{e}");
    assert_eq!(lines(&out.join("customers.ndjson")).len(), 2);
}

#[test]
fn a_process_that_leaves_the_group_holding_stderr_is_not_waited_on_forever() {
    let Some(fake) = fake() else { return };
    if !Command::new("setsid").arg("true").status().is_ok_and(|s| s.success()) {
        eprintln!("skipped: no setsid");
        return;
    }
    let out = scratch("setsid").join("out");
    // In its read, the connector starts a process that leaves its group
    // (setsid) and holds its stderr: past a grace the step goes on without it.
    let mut wrapped = vec![
        "sh".to_string(),
        "-c".into(),
        "[ \"$3\" = read ] && setsid sleep 20 >/dev/null & exec \"$@\"".into(),
        "sh".into(),
    ];
    wrapped.extend(fake);
    let started = Instant::now();
    let o = run_with(&spec(&wrapped, &out, &["orders"], serde_json::json!({})), &[("FAKE_KEY", KEY)]);
    let stderr = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(o.status.success(), "{stderr}");
    assert!(stderr.contains("still holds its stderr; not waiting for it"), "{stderr}");
    assert!(started.elapsed() < Duration::from_secs(15), "{:?}", started.elapsed());
    assert_eq!(lines(&out.join("orders.ndjson")).len(), 2);
}

#[test]
fn a_process_that_leaves_the_group_holding_stdout_is_not_waited_on_forever() {
    let Some(fake) = fake() else { return };
    if !Command::new("setsid").arg("true").status().is_ok_and(|s| s.success()) {
        eprintln!("skipped: no setsid");
        return;
    }
    let out = scratch("setsid-stdout").join("out");
    // In its read, the connector starts a process that leaves its group and
    // holds its stdout (and stderr): once the connector has exited and its
    // stdout has been quiet past a grace, the read is over.
    let mut wrapped = vec!["sh".to_string(), "-c".into(), "[ \"$3\" = read ] && setsid sleep 30 & exec \"$@\"".into(), "sh".into()];
    wrapped.extend(fake);
    let started = Instant::now();
    let o = run_with(&spec(&wrapped, &out, &["orders"], serde_json::json!({})), &[("FAKE_KEY", KEY)]);
    let stderr = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(o.status.success(), "{stderr}");
    assert!(stderr.contains("still holds its stdout; not waiting for it"), "{stderr}");
    assert!(started.elapsed() < Duration::from_secs(25), "{:?}", started.elapsed());
    assert_eq!(lines(&out.join("orders.ndjson")).len(), 2);
}

#[test]
fn a_process_left_writing_to_stdout_does_not_keep_the_read_open() {
    let Some(fake) = fake() else { return };
    if !Command::new("setsid").arg("true").status().is_ok_and(|s| s.success()) {
        eprintln!("skipped: no setsid");
        return;
    }
    let out = scratch("setsid-chatty").join("out");
    // In its read, the connector leaves behind a process, out of its group,
    // that writes to its stdout without end: once the connector has exited,
    // the read ends at the grace however busy the pipe is. (The process ends
    // when the pipe does, on its next write.)
    let chatty = "[ \"$3\" = read ] && setsid sh -c 'while :; do echo still-here; sleep 0.05; done' & exec \"$@\"";
    let mut wrapped = vec!["sh".to_string(), "-c".into(), chatty.into(), "sh".into()];
    wrapped.extend(fake);
    let started = Instant::now();
    let o = run_with(&spec(&wrapped, &out, &["orders"], serde_json::json!({})), &[("FAKE_KEY", KEY)]);
    let stderr = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(o.status.success(), "{stderr}");
    assert!(stderr.contains("still holds its stdout; not waiting for it"), "{stderr}");
    assert!(started.elapsed() < Duration::from_secs(25), "{:?}", started.elapsed());
    assert_eq!(lines(&out.join("orders.ndjson")).len(), 2);
}

#[test]
fn a_record_of_the_stream_in_another_namespace_is_not_taken_for_it() {
    let Some(fake) = fake() else { return };
    let out = scratch("namespaced").join("out");
    // The catalog has `orders` in the namespace `shop`: a record of it there
    // is taken, and one naming none (as the Python CDK writes it); one of
    // `other.orders` is not, and the read lands nothing.
    let e = failed(&run_with(&spec(&fake, &out, &["orders"], serde_json::json!({ "mode": "namespaced" })), &[("FAKE_KEY", KEY)]), 1);
    assert!(e.contains("a record of \"other.orders\", a stream not asked for"), "{e}");
    assert!(landed(&out).is_empty());
}

#[test]
fn a_record_in_a_namespace_is_not_taken_for_a_stream_in_none() {
    let Some(fake) = fake() else { return };
    let out = scratch("otherns").join("out");
    // The catalog has `orders` in no namespace: `other.orders` is not it.
    let e = failed(&run_with(&spec(&fake, &out, &["orders"], serde_json::json!({ "mode": "otherns" })), &[("FAKE_KEY", KEY)]), 1);
    assert!(e.contains("a record of \"other.orders\", a stream not asked for"), "{e}");
    assert!(landed(&out).is_empty());
}
