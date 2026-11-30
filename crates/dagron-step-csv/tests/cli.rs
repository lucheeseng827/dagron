//! The binary as dagron runs it: env in; an exit code, one stdout line and a
//! file (or no file) out.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-csv");

const RAW: &str = "id,Email,amount,signup_date,status,notes\n\
 007 , A@X.COM ,\"1,234.50\",2024-02-29,active,\"multi\nline\"\n\
7,b@x.io,2,2024-01-01,active,\n\
,c@x.io,3,2024-01-01,active,\n\
8,d@x.io,-1,2024-01-01,active,\n\
9,e@x.io,N/A,2024-01-01,active,\n\
10,f@x.io,4,,deleted,\n\
11,\"Doe, G@X.io\",5,,trial,\n\
12,h@x,6,2024-01-01,active,\n";

const RECIPE: &str = r#"
version: 1
steps:
  - rename:    { Email: email }
  - select:    [id, email, amount, signup_date, status]
  - transform: { "*": trim, email: lower }
  - replace:   { column: amount, find: ",", with: "" }
  - filter:    { id: not_null, email: "*@*.*" }
  - cast:      { id: int, amount: decimal(2), signup_date: date }
  - filter:    { amount: ">= 0", status: "!= deleted" }
  - dedupe:    [id]
"#;

/// A directory of this test's own, emptied first.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-csv-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(env: &[(&str, &str)], args: &[&str]) -> Output {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env_remove("CSV_RECIPE")
        .env_remove("CSV_RECIPE_FILE")
        .env_remove("CSV_REJECTS")
        .env_remove("DAGRON_STEP_WITH");
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn temp_outputs(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".tmp."))
        .collect()
}

#[test]
fn cleans_a_file_and_reports_its_counts() {
    let dir = scratch("clean");
    let (input, output) = (dir.join("raw.csv"), dir.join("out/clean.csv"));
    std::fs::write(&input, RAW).unwrap();
    let out = run(
        &[("CSV_INPUT", input.to_str().unwrap()), ("CSV_OUTPUT", output.to_str().unwrap()), ("CSV_RECIPE", RECIPE)],
        &[],
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    // "1,234.50" is rescued by the replace; the empty id, -1, `deleted` and the
    // email with no dot after its @ fail a filter; N/A fails its cast; the
    // second 7 is a duplicate. Row 11 keeps its empty date (an empty cell
    // passes a cast) and its comma, which the writer quotes.
    assert_eq!(
        std::fs::read_to_string(&output).unwrap(),
        "id,email,amount,signup_date,status\n7,a@x.com,1234.50,2024-02-29,active\n11,\"doe, g@x.io\",5.00,,trial\n"
    );
    let stats = String::from_utf8(out.stdout).unwrap();
    assert!(
        stats.starts_with(r#"{"engine":"dagron-step-csv","rows_in":8,"rows_out":2,"dropped":{"filter":4,"cast":1,"dedupe":1}"#),
        "{stats}"
    );
    assert_eq!(stats.lines().count(), 1, "one line, for the engine's output column");
    assert!(temp_outputs(output.parent().unwrap()).is_empty());
}

/// A `step: csv-clean` task: dagron hands the task's `with:` over as JSON in
/// DAGRON_STEP_WITH, the recipe as structure or as text, and the output is the
/// same as the CSV_ variables give.
#[test]
fn a_step_tasks_with_configures_it_alone() {
    let dir = scratch("with");
    let input = dir.join("raw.csv");
    std::fs::write(&input, RAW).unwrap();
    let recipe: serde_json::Value = serde_json::to_value(serde_yaml::from_str::<serde_yaml::Value>(RECIPE).unwrap()).unwrap();
    let expected = "id,email,amount,signup_date,status\n7,a@x.com,1234.50,2024-02-29,active\n11,\"doe, g@x.io\",5.00,,trial\n";
    for (name, recipe) in [("structure", recipe), ("text", serde_json::Value::String(RECIPE.into()))] {
        let output = dir.join(format!("{name}.csv"));
        let with = serde_json::json!({"input": input, "output": output, "recipe": recipe}).to_string();
        let out = run(&[("DAGRON_STEP_WITH", &with)], &[]);
        assert!(out.status.success(), "{name}: {}", String::from_utf8_lossy(&out.stderr));
        assert_eq!(std::fs::read_to_string(&output).unwrap(), expected, "{name}");
    }

    // Messages name what the author wrote.
    let with = serde_json::json!({"input": input, "output": dir.join("x.csv"), "recipe": [{"dedupe": ["idd"]}]}).to_string();
    let out = run(&[("DAGRON_STEP_WITH", &with)], &[]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("with.recipe step 1: \"idd\" is not a column"), "{err}");

    // One way only.
    let out = run(&[("DAGRON_STEP_WITH", &with), ("CSV_INPUT", "a.csv")], &[]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("DAGRON_STEP_WITH and CSV_INPUT are both set"));
    let out = run(&[("DAGRON_STEP_WITH", r#"{"input": "a.csv", "recipe": []}"#)], &[]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("with.output is required"));
}

#[test]
fn check_refuses_a_misspelt_column_naming_the_step_and_reads_no_rows() {
    let dir = scratch("check");
    let input = dir.join("raw.csv");
    std::fs::write(&input, RAW).unwrap();
    let typo = RECIPE.replace("dedupe:    [id]", "dedupe:    [idd]");
    let out = run(&[("CSV_INPUT", input.to_str().unwrap()), ("CSV_RECIPE", &typo)], &["--check"]);
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(err.contains("step 8") && err.contains("\"idd\" is not a column"), "{err}");

    let ok = run(&[("CSV_INPUT", input.to_str().unwrap()), ("CSV_RECIPE", RECIPE)], &["--check"]);
    assert!(ok.status.success());
    assert!(String::from_utf8(ok.stdout).unwrap().starts_with("ok: 8 steps, compiled against"));

    let syntax_only = run(&[("CSV_RECIPE", RECIPE)], &["--check"]);
    assert!(String::from_utf8(syntax_only.stdout).unwrap().contains("syntax only"));
}

#[test]
fn a_recipe_for_another_version_is_refused_before_anything_runs() {
    let out = run(&[("CSV_RECIPE", &RECIPE.replace("version: 1", "version: 2"))], &["--check"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8(out.stderr).unwrap().contains("version 2 is not one this step reads"));
}

#[test]
fn on_invalid_fail_names_the_value_and_writes_nothing() {
    let dir = scratch("fail");
    let (input, output) = (dir.join("raw.csv"), dir.join("clean.csv"));
    std::fs::write(&input, RAW).unwrap();
    let strict = RECIPE.replace("version: 1", "version: 1\non_invalid: fail");
    let out = run(
        &[("CSV_INPUT", input.to_str().unwrap()), ("CSV_OUTPUT", output.to_str().unwrap()), ("CSV_RECIPE", &strict)],
        &[],
    );
    assert_eq!(out.status.code(), Some(3));
    assert!(String::from_utf8(out.stderr).unwrap().contains(r#"amount = "N/A""#));
    assert!(!output.exists());
    assert!(temp_outputs(&dir).is_empty());
}

#[test]
fn answers_version_like_every_dagron_binary() {
    let out = run(&[], &["--version"]);
    assert!(out.status.success());
    assert!(String::from_utf8(out.stdout).unwrap().starts_with("dagron-step-csv "));
}

/// A stop arriving mid-run: the step is blocked reading a FIFO, is sent
/// SIGTERM, and the next row wakes it. It must exit 143 itself (the handler
/// ran: a process killed outright has no exit code) and leave no file behind.
#[cfg(unix)]
#[test]
fn a_stop_leaves_no_output_and_exits_143() {
    use std::io::Write;
    use std::time::{Duration, Instant};

    let dir = scratch("stop");
    let fifo = dir.join("in.csv");
    let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: a valid NUL-terminated path; mkfifo only reads it.
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0, "mkfifo");
    let output = dir.join("clean.csv");
    let child = Command::new(BIN)
        .env("CSV_INPUT", &fifo)
        .env("CSV_OUTPUT", &output)
        .env("CSV_RECIPE", r#"[{ transform: { "*": trim } }]"#)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    // Opening the write end waits for the step to open the read end.
    let mut writer = std::fs::OpenOptions::new().write(true).open(&fifo).unwrap();
    writer.write_all(b"a,b\n1,2\n").unwrap();
    writer.flush().unwrap();

    // Its temporary output exists once it is in the row loop, where it then
    // blocks waiting for the next row.
    let deadline = Instant::now() + Duration::from_secs(10);
    while temp_outputs(&dir).is_empty() {
        assert!(Instant::now() < deadline, "the step never started writing");
        std::thread::sleep(Duration::from_millis(10));
    }
    // SAFETY: signalling our own child by the pid we spawned it with.
    assert_eq!(unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) }, 0);
    writer.write_all(b"3,4\n").unwrap();
    drop(writer);

    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(143), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stderr).contains("stopped by SIGTERM; no output written"));
    assert!(!output.exists(), "a stopped run publishes nothing");
    assert!(temp_outputs(&dir).is_empty(), "and leaves no temporary file");
}

#[test]
fn step_counts_go_to_the_run_artifacts_directory_on_the_local_executor() {
    let dir = scratch("artifacts");
    let (input, output, artifacts) = (dir.join("raw.csv"), dir.join("clean.csv"), dir.join("artifacts"));
    std::fs::write(&input, RAW).unwrap();
    let out = run(
        &[
            ("CSV_INPUT", input.to_str().unwrap()),
            ("CSV_OUTPUT", output.to_str().unwrap()),
            ("CSV_RECIPE", RECIPE),
            ("DAGRON_TASK", "clean"),
            ("DAGRON_ARTIFACTS", artifacts.to_str().unwrap()),
        ],
        &[],
    );
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let doc = std::fs::read_to_string(artifacts.join("clean/csv-stats.json")).unwrap();
    assert!(doc.contains("\"does\": \"dedupe id\"") && doc.contains("\"rows_out\": 2"), "{doc}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("step counts kept as"));
}


/// `schema` prints the recipe's JSON Schema, the one dagron serves.
#[test]
fn schema_prints_the_recipe_schema() {
    let out = run(&[], &["schema"]);
    assert!(out.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["$schema"], "https://json-schema.org/draft/2020-12/schema");
    assert!(doc["$defs"]["step"]["properties"]["filter"].is_object());
}

/// CSV_REJECTS (or `with.rejects`): every dropped row, as read, with the step
/// that dropped it and why; written whole, beside the output, or not at all.
#[test]
fn dropped_rows_go_to_the_rejects_file() {
    let dir = scratch("rejects");
    let input = dir.join("raw.csv");
    std::fs::write(&input, RAW).unwrap();
    let (output, rejects) = (dir.join("clean.csv"), dir.join("rejects/rejects.csv"));
    let env = [
        ("CSV_INPUT", input.to_str().unwrap()),
        ("CSV_OUTPUT", output.to_str().unwrap()),
        ("CSV_REJECTS", rejects.to_str().unwrap()),
        ("CSV_RECIPE", RECIPE),
    ];
    let out = run(&env, &[]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let got = std::fs::read_to_string(&rejects).unwrap();
    let mut rd = csv::Reader::from_reader(got.as_bytes());
    assert_eq!(
        rd.headers().unwrap().iter().collect::<Vec<_>>(),
        ["id", "Email", "amount", "signup_date", "status", "notes", "_rejected_at_step", "_rejected_because"]
    );
    let rows: Vec<csv::StringRecord> = rd.records().map(Result::unwrap).collect();
    // Six of eight rows are dropped (as the counts in `cleans_a_file…` say),
    // each with the step and the rule.
    assert_eq!(rows.len(), 6, "{got}");
    assert!(rows.iter().any(|r| &r[0] == "9" && &r[7] == "cast: amount is not decimal(2)"), "{got}");
    assert!(rows.iter().any(|r| &r[0] == "7" && &r[7] == "dedupe: id repeats an earlier row"), "{got}");
    assert!(rows.iter().any(|r| &r[0] == "10" && &r[6] == "7" && r[7].starts_with("filter: status fails")), "{got}");

    // A run that fails leaves neither file.
    std::fs::remove_file(&output).unwrap();
    std::fs::remove_file(&rejects).unwrap();
    let fail = format!("on_invalid: fail\nsteps:\n{}", RECIPE.trim().strip_prefix("version: 1\nsteps:\n").unwrap());
    let out = run(&[env[0], env[1], env[2], ("CSV_RECIPE", fail.as_str())], &[]);
    assert_eq!(out.status.code(), Some(3), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(!output.exists() && !rejects.exists());
    assert!(temp_outputs(&dir).is_empty() && temp_outputs(rejects.parent().unwrap()).is_empty());

    // As a step task's `with:`.
    let with = serde_json::json!({"input": input, "output": output, "rejects": rejects, "recipe": RECIPE}).to_string();
    let out = run(&[("DAGRON_STEP_WITH", &with)], &[]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(std::fs::read_to_string(&rejects).unwrap(), got);
}

#[test]
fn a_rejects_file_needs_its_two_column_names_free() {
    let dir = scratch("rejects-names");
    let input = dir.join("raw.csv");
    std::fs::write(&input, "id,_rejected_because\n1,x\n").unwrap();
    let out = run(
        &[
            ("CSV_INPUT", input.to_str().unwrap()),
            ("CSV_OUTPUT", dir.join("o.csv").to_str().unwrap()),
            ("CSV_REJECTS", dir.join("r.csv").to_str().unwrap()),
            ("CSV_RECIPE", "- dedupe: [id]"),
        ],
        &[],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("already has a column \"_rejected_because\""));
    // A rejects file that is the output would overwrite it.
    let same = dir.join("o.csv");
    let out = run(
        &[
            ("CSV_INPUT", dir.join("raw.csv").to_str().unwrap()),
            ("CSV_OUTPUT", same.to_str().unwrap()),
            ("CSV_REJECTS", same.to_str().unwrap()),
            ("CSV_RECIPE", "- dedupe: [id]"),
        ],
        &[],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("is the output"), "{}", String::from_utf8_lossy(&out.stderr));
    // However it is written.
    let other = dir.join(".").join("o.csv");
    let out = run(
        &[
            ("CSV_INPUT", dir.join("raw.csv").to_str().unwrap()),
            ("CSV_OUTPUT", same.to_str().unwrap()),
            ("CSV_REJECTS", other.to_str().unwrap()),
            ("CSV_RECIPE", "- dedupe: [id]"),
        ],
        &[],
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("is the output"), "{}", String::from_utf8_lossy(&out.stderr));
}
