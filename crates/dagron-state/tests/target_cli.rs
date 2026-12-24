//! `validate` and `envelope`, through the built binary, on the shipped example
//! (`examples/state`) — the files a reader copies are the files tested.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/state")
}

/// Run the binary in `dir`, feeding `stdin`.
fn run_in(dir: &Path, args: &[&str], stdin: &str) -> (String, String, Option<i32>) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_dagron-state"))
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("binary must run");
    // The binary may refuse its flags before it reads stdin; a broken pipe then is
    // the behaviour under test, not a failure of the test.
    let _ = child.stdin.as_mut().unwrap().write_all(stdin.as_bytes());
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        out.status.code(),
    )
}

/// A fresh directory of this test's own, holding `.dagron/state/<name>` = `text`.
fn repo_with_manifest(test: &str, name: &str, text: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-state-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join(".dagron/state")).unwrap();
    std::fs::write(dir.join(".dagron/state").join(name), text).unwrap();
    dir
}

#[test]
fn validate_with_no_argument_checks_the_repositorys_manifests() {
    let (stdout, stderr, code) = run_in(&example(), &["validate"], "");
    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert_eq!(
        stdout,
        ".dagron/state/prod.yaml: ok (target prod; planner-embed/8; graph of 5 models; plans need \
         --sql; auto-approves up to 3 models)\n"
    );
    assert_eq!(stderr, "", "the shipped example has nothing to warn about");
}

#[test]
fn validate_names_every_problem_and_fails() {
    let dir = repo_with_manifest(
        "validate-fails",
        "prod.yaml",
        "target: staging\ncontract: planner-embed/6\noptions:\n  command_template: [sh, -c, \"run {{ modle }}\"]\n  tags: [\"sha:1\"]\n",
    );
    let (stdout, stderr, code) = run_in(&dir, &["validate"], "");
    assert_eq!(code, Some(1), "stdout: {stdout}");
    assert_eq!(stdout, "", "a manifest with an error gets no ok line");
    for expected in [
        ".dagron/state/prod.yaml: warning: options.command_template[2]: `{{ modle }}`",
        "did you mean `{{ model }}`?",
        ".dagron/state/prod.yaml: error: target `staging` is in a file named `prod`",
        "error: options.tags: tag `sha:1` may only contain [A-Za-z0-9_.-]",
    ] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in:\n{stderr}"
        );
    }
}

#[test]
fn validate_refuses_an_unknown_key_with_the_nearest_one() {
    let dir = repo_with_manifest(
        "validate-key",
        "prod.yaml",
        "target: prod\ncontract: planner-embed/6\noptions:\n  command_template: [run]\n  secret_evn: { P: S }\n",
    );
    let (_, stderr, code) = run_in(&dir, &["validate", ".dagron/state/prod.yaml"], "");
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains(
            "error: unknown key `options.secret_evn` — did you mean `options.secret_env`?"
        ),
        "{stderr}"
    );
}

#[test]
fn validate_says_when_there_is_nothing_to_validate() {
    let dir = repo_with_manifest("validate-empty", "README.md", "not a manifest");
    let (_, stderr, code) = run_in(&dir, &["validate"], "");
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains(".dagron/state: no manifest (*.yaml) in it"),
        "{stderr}"
    );
}

#[test]
fn envelope_joins_the_manifest_with_a_plan_into_something_explain_reads() {
    let (stdout, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--tag",
            "sha.4b4708e",
            "--env",
            "GIT_SHA=4b4708e",
        ],
        &std::fs::read_to_string(example().join("sample-plan.json")).unwrap(),
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    let envelope: serde_json::Value = serde_json::from_str(&stdout).expect("JSON on stdout");
    assert_eq!(
        envelope["options"]["tags"],
        serde_json::json!(["state-plan", "target.prod", "sha.4b4708e"])
    );
    assert_eq!(envelope["options"]["env"]["GIT_SHA"], "4b4708e");
    assert_eq!(
        envelope["graph"]["mart_revenue"],
        serde_json::json!(["stg_orders", "stg_customers"])
    );
    assert!(
        envelope["plan"]["next_state"].is_object(),
        "next_state travels with the plan"
    );

    // The graph came from the manifest, so the explanation can say what was pruned.
    let (explained, stderr, code) = run_in(&example(), &["explain", "-", "--exit-code"], &stdout);
    assert_eq!(
        code,
        Some(2),
        "a plan that rebuilds something; stderr: {stderr}"
    );
    assert!(
        explained.contains("**2 of 5 models rebuild — 60% pruned**"),
        "{explained}"
    );
}

#[test]
fn envelope_takes_no_command_and_its_flags_belong_to_it_alone() {
    let plan = std::fs::read_to_string(example().join("sample-plan.json")).unwrap();
    let (_, stderr, code) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-", "--command", "x"],
        &plan,
    );
    assert_eq!(code, Some(1));
    assert!(stderr.contains("`envelope` takes no --command"), "{stderr}");

    let (_, stderr, code) = run_in(&example(), &["plan", "-", "--tag", "sha.1"], &plan);
    assert_eq!(code, Some(1));
    assert!(
        stderr
            .contains("--tag, --env, --commit, --repo, --ci-run, --restate and --links are for `envelope`"),
        "{stderr}"
    );

    let (_, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--env",
            "NOEQUALS",
        ],
        &plan,
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("--env `NOEQUALS` is not NAME=value"),
        "{stderr}"
    );
}

#[test]
fn envelope_refuses_a_plan_that_could_not_run() {
    // The example's manifest runs `{{ sql }}`, so a plan made without --sql would
    // fail at submit, after someone had reviewed it. It fails here instead.
    let (stdout, stderr, code) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-"],
        r#"{"models":[{"name":"m","reason":"directly_changed","unit":"full_model"}]}"#,
    );
    assert_eq!(code, Some(1), "stdout: {stdout}");
    assert!(
        stderr.contains("model `m` carries no runnable SQL"),
        "{stderr}"
    );
}

#[test]
fn envelope_refuses_a_manifest_with_an_error() {
    let dir = repo_with_manifest(
        "envelope-bad-manifest",
        "prod.yaml",
        "target: prod\ncontract: planner-embed/99\noptions:\n  command_template: [run]\n",
    );
    let (_, stderr, code) = run_in(
        &dir,
        &["envelope", ".dagron/state/prod.yaml", "-"],
        r#"{"models":[]}"#,
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("`dagron-state validate .dagron/state/prod.yaml` lists them"),
        "{stderr}"
    );
    assert!(
        stderr.contains("contract `planner-embed/99` is newer"),
        "{stderr}"
    );
}

#[test]
fn an_empty_plan_still_makes_an_envelope_and_explains_as_nothing() {
    let (stdout, stderr, code) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-"],
        r#"{"models":[]}"#,
    );
    assert_eq!(
        code,
        Some(0),
        "nothing to rebuild is an outcome, not an error; stderr: {stderr}"
    );
    let (explained, _, code) = run_in(&example(), &["explain", "-", "--exit-code"], &stdout);
    assert_eq!(code, Some(0), "the gate's `nothing`");
    assert!(explained.contains("No models to rebuild"));
}

#[test]
fn envelope_records_where_the_plan_came_from() {
    let plan = std::fs::read_to_string(example().join("sample-plan.json")).unwrap();
    let (stdout, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--commit",
            "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
            "--repo",
            "github.com/acme/analytics",
            "--ci-run",
            "0190f0a0-0000-7000-8000-000000000009",
            "--restate",
        ],
        &plan,
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    let envelope: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(
        envelope["provenance"],
        serde_json::json!({
            "kind": "restate",
            "target": "prod",
            "repo": "github.com/acme/analytics",
            "commit": "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
            "ci_run": "0190f0a0-0000-7000-8000-000000000009"
        })
    );
    assert_eq!(
        envelope["options"]["tags"],
        serde_json::json!(["state-plan", "target.prod", "state-restate"])
    );

    // And the explanation of it says so.
    let (explained, _, _) = run_in(&example(), &["explain", "-"], &stdout);
    assert!(
        explained.contains(
            "A **restatement** for `prod`, at `4b4708e725f2` in `github.com/acme/analytics`"
        ),
        "{explained}"
    );
}

#[test]
fn provenance_flags_belong_to_envelope_and_are_checked() {
    let plan = std::fs::read_to_string(example().join("sample-plan.json")).unwrap();
    let (_, stderr, code) = run_in(&example(), &["explain", "-", "--restate"], &plan);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("are for `envelope`"), "{stderr}");

    let (_, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--commit",
            "main",
        ],
        &plan,
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("--commit `main` is not a commit"),
        "{stderr}"
    );

    // The whole line, so a message broken across source lines reads as one.
    let (_, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--repo",
            "acme/app",
        ],
        &plan,
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains(
            "--repo `acme/app` is not `host/owner/name` — e.g. `github.com/acme/app`, as \
             `$CI_FORGE_HOST/$CI_REPO` spells it\n"
        ),
        "{stderr}"
    );

    let (_, stderr, code) = run_in(
        &example(),
        &[
            "envelope",
            ".dagron/state/prod.yaml",
            "-",
            "--commit",
            "abcdef1",
            "--commit",
            "abcdef2",
        ],
        &plan,
    );
    assert_eq!(code, Some(1));
    assert!(stderr.contains("--commit given twice"), "{stderr}");
}

/// The shipped sample through `envelope`, with `extra` flags: the envelope's text.
fn sample_envelope(extra: &[&str]) -> String {
    let mut args = vec!["envelope", ".dagron/state/prod.yaml", "-"];
    args.extend_from_slice(extra);
    let (stdout, stderr, code) = run_in(
        &example(),
        &args,
        &std::fs::read_to_string(example().join("sample-plan.json")).unwrap(),
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    stdout
}

#[test]
fn verdict_says_whether_a_plan_needs_a_person() {
    // The sample rebuilds 2 models, clean, and prod auto-approves up to 3.
    let (stdout, stderr, code) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &sample_envelope(&[]),
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert_eq!(stdout, "small\n", "the word alone on stdout, for a `when:`");
    assert_eq!(
        stderr,
        "small: 2 models, within auto_approve.max_models (3), with no warning\n"
    );

    // The same plan as a restatement waits for a reviewer.
    let (stdout, stderr, _) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &sample_envelope(&["--restate"]),
    );
    assert_eq!(stdout, "rebuilds\n");
    assert_eq!(stderr, "rebuilds: a restatement is always reviewed\n");

    // And an empty plan has nothing to approve.
    let (stdout, _, _) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-"],
        r#"{"models":[]}"#,
    );
    let (word, _, code) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &stdout,
    );
    assert_eq!((word.as_str(), code), ("nothing\n", Some(0)));
}

#[test]
fn verdict_takes_this_targets_envelope_and_nothing_else() {
    let plan = std::fs::read_to_string(example().join("sample-plan.json")).unwrap();
    let (stdout, stderr, code) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &plan,
    );
    assert_eq!(
        (stdout.as_str(), code),
        ("", Some(1)),
        "nothing on stdout for a `when:` to misread"
    );
    assert!(
        stderr.contains("is a bare plan: `verdict` takes the envelope"),
        "{stderr}"
    );

    // An envelope made with another target's manifest.
    let dir = repo_with_manifest(
        "verdict-other-target",
        "staging.yaml",
        "target: staging\ncontract: planner-embed/6\noptions:\n  command_template: [run]\nauto_approve: { max_models: 50 }\n",
    );
    let (_, stderr, code) = run_in(
        &dir,
        &["verdict", ".dagron/state/staging.yaml", "-"],
        &sample_envelope(&[]),
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("this envelope is for target `prod`, and the manifest is `staging`'s"),
        "{stderr}"
    );

    let (_, stderr, code) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-", "--exit-code"],
        "",
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("`verdict` takes no --exit-code"),
        "{stderr}"
    );
}

/// A cold plan as the planner writes it at contract v6 (`freshet plan` with no state
/// file): two models, SQL rendered, and `"cold": true`.
const COLD_PLAN: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [],
      "sql": {
        "dialect": "postgres",
        "statements": [
          "BEGIN",
          "DROP TABLE IF EXISTS events",
          "CREATE TABLE events AS\nselect dt, user_id, n from raw_events",
          "COMMIT"
        ],
        "atomic": true
      }
    },
    {
      "name": "daily",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [
        "events"
      ],
      "sql": {
        "dialect": "postgres",
        "statements": [
          "BEGIN",
          "DROP TABLE IF EXISTS daily",
          "CREATE TABLE daily AS\nselect dt, sum(n) as total from events group by dt",
          "COMMIT"
        ],
        "atomic": true
      }
    }
  ],
  "cold": true
}"#;

#[test]
fn a_cold_plan_waits_for_a_reviewer_however_small() {
    // Two models with no warning, under prod's auto_approve of 3: `small`, were it
    // not cold.
    let (envelope, stderr, code) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-"],
        COLD_PLAN,
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&envelope).unwrap()["plan"]["cold"],
        true,
        "the planner's word travels in the envelope"
    );
    let (word, stderr, _) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &envelope,
    );
    assert_eq!(word, "rebuilds\n");
    assert!(
        stderr.contains("a cold plan, made with no committed state"),
        "{stderr}"
    );

    // And the explanation says so before anything else.
    let (explained, _, _) = run_in(&example(), &["explain", "-"], &envelope);
    let warning = explained
        .find("A cold plan: made with no committed state")
        .expect(&explained);
    let table = explained.find("| Model |").expect(&explained);
    assert!(warning < table, "{explained}");
}

/// A warm plan as the planner writes it at contract v8, captured from `freshet plan
/// --json --sql postgres` after a commit: `daily` reads `eventz`, one edit from
/// `events`. The edit was to `events`, so the plan rebuilds `events` alone and
/// `daily`, which meant to read it, is missing: what the warning is for.
const WARNED_PLAN: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [],
      "sql": {
        "dialect": "postgres",
        "statements": [
          "BEGIN",
          "DROP TABLE IF EXISTS events",
          "CREATE TABLE events AS\nselect dt, user_id, n, 1 as v from raw_events",
          "COMMIT"
        ],
        "atomic": true
      }
    }
  ],
  "warnings": [
    {
      "code": "undeclared_table",
      "message": "model `daily` reads `eventz`, which is neither a model nor a declared source: did you mean `events`? It is planned as an external table; strict_refs (--strict-refs) refuses it.",
      "model": "daily",
      "table": "eventz",
      "candidates": [
        "events"
      ]
    }
  ]
}"#;

#[test]
fn a_plan_the_planner_warns_about_waits_for_a_reviewer_however_small() {
    // One model with nothing the explanation flags of it, under prod's auto_approve of
    // 3, warm: `small`, were it not for the planner's warning.
    let (envelope, stderr, code) = run_in(
        &example(),
        &["envelope", ".dagron/state/prod.yaml", "-"],
        WARNED_PLAN,
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    let value: serde_json::Value = serde_json::from_str(&envelope).unwrap();
    assert_eq!(
        value["plan"]["warnings"][0]["model"], "daily",
        "the planner's word travels in the envelope"
    );
    let (word, stderr, _) = run_in(
        &example(),
        &["verdict", ".dagron/state/prod.yaml", "-"],
        &envelope,
    );
    assert_eq!(word, "rebuilds\n");
    assert_eq!(
        stderr,
        "rebuilds: the planner warns: model `daily` reads `eventz`, which is neither a model nor \
         a declared source: did you mean `events`? It is planned as an external table; \
         strict_refs (--strict-refs) refuses it.\n"
    );

    // And the explanation names `daily` before the table that leaves it out.
    let (explained, _, _) = run_in(&example(), &["explain", "-"], &envelope);
    let warning = explained.find("> - model `daily` reads `eventz`").expect(&explained);
    let table = explained.find("| Model |").expect(&explained);
    assert!(warning < table, "{explained}");
    assert!(!explained[table..].contains("`daily`"), "the plan leaves it out: {explained}");
}

/// `--links` is where the plan is shown, as `freshet submit --links` wrote it: each
/// task carries its model's place in the plan, and the explanation links the plan.
#[test]
fn envelope_links_each_task_to_its_model_where_the_plan_is_shown() {
    let dir = std::env::temp_dir().join(format!("dagron-state-links-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let links = dir.join("links.json");
    std::fs::write(
        &links,
        r#"{"url": "https://review.example.com/#/plans/p7",
            "model_url": "https://review.example.com/#/plans/p7/{model}"}"#,
    )
    .unwrap();
    let stdout = sample_envelope(&["--links", links.to_str().unwrap()]);
    let envelope: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(envelope["options"]["links"]["url"], "https://review.example.com/#/plans/p7");

    let (spec, stderr, code) = run_in(&example(), &["plan", "-"], &stdout);
    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert!(spec.contains("FRESHET_PLAN_URL"), "{spec}");
    assert!(spec.contains("https://review.example.com/#/plans/p7/stg_orders"), "{spec}");

    let (explained, _, _) = run_in(&example(), &["explain", "-"], &stdout);
    assert!(explained.contains("[The plan](<https://review.example.com/#/plans/p7>)"), "{explained}");

    // What is not a link is refused, and so is a file that is not the links.
    std::fs::write(&links, r#"{"url": "javascript:alert(1)"}"#).unwrap();
    let plan = std::fs::read_to_string(example().join("sample-plan.json")).unwrap();
    let args = ["envelope", ".dagron/state/prod.yaml", "-", "--links", links.to_str().unwrap()];
    let (_, stderr, code) = run_in(&example(), &args, &plan);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("options.links: `url` is not an http(s) link"), "{stderr}");
    std::fs::write(&links, r#"{"url": 7}"#).unwrap();
    let (_, stderr, code) = run_in(&example(), &args, &plan);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("is not `freshet submit --links`'s"), "{stderr}");
    let (_, stderr, code) = run_in(&example(), &["explain", "-", "--links", "x.json"], &plan);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("are for `envelope`"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}
