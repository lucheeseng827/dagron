//! The pipelines this tree ships are ones dagron runs: the starters in
//! `examples/ci`, the reviewed apply in `examples/state`, and the
//! repository's own in `.dagron/ci`.
//!
//! `dagron-ci validate` checks a pipeline's own keys. Dagron's pass through
//! as written, and dagron-ci cannot link dagron-core to check them (one
//! database backend per build): one written wrongly is refused when its run
//! is submitted. A task's `env:` is the one people get wrong, a list of
//! names and values where a step's is a map. So each shipped pipeline is
//! compiled here and read by dagron's own parser, as dagron-api reads a run
//! that is submitted.

use std::path::{Path, PathBuf};

use dagron_ci::pipeline::compile::{compile, Changes, Event, Outcome, Settings};

/// The pipeline files in `dir`, in order.
fn pipelines(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("yaml" | "yml")
            )
        })
        .collect();
    files.sort();
    files
}

/// An event of `kind` that a pipeline with no filter of its own would take.
fn event(kind: &str) -> Event {
    Event {
        kind: kind.into(),
        git_ref: match kind {
            "pull_request" => "refs/pull/7/head".into(),
            _ => "refs/heads/main".into(),
        },
        sha: "4b4708e725f29891d22b4c96af9f0a403ff51c7c".into(),
        base_ref: (kind == "pull_request").then(|| "main".into()),
        pr: (kind == "pull_request").then_some(7),
        trust: "trusted".into(),
        repo: "acme/widgets".into(),
        forge_host: "github.com".into(),
        // Which files changed is not known here: a paths filter lets its
        // pipeline run, as it does for a change too large for a forge to
        // list.
        changed: Changes::Unlisted("not looked up".into()),
        // A run of `ci` failed: what the event that says so carries.
        inputs: match kind {
            "failed" => [
                ("ci_failed_pipeline", "ci"),
                ("ci_failed_run", "0190f0a0-0000-7000-8000-000000000009"),
                ("ci_failed_job", "test"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
            _ => Default::default(),
        },
        ..Event::default()
    }
}

/// Compile the pipeline at `path` for each kind of event, and hand every
/// workflow that comes of it to dagron's own parse, expand and validate. At
/// least one kind must run it: a pipeline no event here runs was not checked.
/// Returns the kinds that run it, in the order they are tried.
fn dagron_takes(path: &Path) -> Vec<&'static str> {
    let shown = path.display();
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{shown}: {e}"));
    let pipeline = dagron_ci::pipeline::parse(&text)
        .unwrap_or_else(|problems| panic!("{shown} is not a pipeline: {problems:?}"));
    let mut ran = Vec::new();
    for kind in ["push", "pull_request", "merge_group", "dispatch", "failed"] {
        match compile(&pipeline, &event(kind), &Settings::default()) {
            Ok(Outcome::Run(compiled)) => {
                dagron_core::dag::DagGraph::from_yaml_with_params(
                    &compiled.yaml,
                    &compiled.parameters,
                )
                .unwrap_or_else(|e| {
                    panic!(
                        "{shown}: dagron refuses the workflow it compiles to for a {kind}: \
                         {e:#}\n{}",
                        compiled.yaml
                    )
                });
                ran.push(kind);
            }
            Ok(_) => {}
            Err(why) => panic!("{shown}: a {kind} is refused: {why}"),
        }
    }
    assert!(!ran.is_empty(), "{shown}: no event here runs it");
    eprintln!("{shown}: dagron takes it, for {}", ran.join(", "));
    ran
}

#[test]
fn dagron_runs_each_starter_pipeline() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/ci");
    let files = pipelines(&dir);
    let names: Vec<_> = files
        .iter()
        .map(|path| path.file_name().unwrap().to_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "dbt.yaml",
            "go.yaml",
            "java.yaml",
            "node.yaml",
            "python.yaml",
            "rust.yaml"
        ],
        "the starters the documents name"
    );
    for file in &files {
        // What the README and each starter's own header say runs it. One
        // that lost either would still be taken, for the other.
        assert_eq!(
            dagron_takes(file),
            ["push", "pull_request"],
            "{}: a starter runs on a push and on a pull request, and on nothing else",
            file.display()
        );
    }
}

/// The agent recipes in `examples/ci/agents`: the review is run for a pull
/// request alone, the fix for a failed run of `ci` alone, and dagron takes
/// what each compiles to.
#[test]
fn dagron_runs_each_agent_recipe() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/ci/agents");
    let files = pipelines(&dir);
    let names: Vec<_> = files
        .iter()
        .map(|path| path.file_name().unwrap().to_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["fix.yaml", "review.yaml"],
        "the recipes its README names"
    );
    for (file, runs_on) in files.iter().zip([&["failed"][..], &["pull_request"][..]]) {
        assert_eq!(
            dagron_takes(file),
            runs_on,
            "{}: what the recipe is run for, and nothing else",
            file.display()
        );
    }
}

/// The reviewed-apply pipeline in `examples/state`: plan, approval, apply, verify
/// and commit after a merge, and a restatement on a dispatch. It is run for those
/// two alone, and dagron takes
/// what it compiles to — its approval gate, `binds` and the `when:`s past the
/// gate included, which `dagron-ci validate` passes through unchecked.
#[test]
fn dagron_runs_the_state_plan_pipeline() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/state/.dagron/ci");
    let files = pipelines(&dir);
    let names: Vec<_> = files
        .iter()
        .map(|path| path.file_name().unwrap().to_str().unwrap())
        .collect();
    assert_eq!(names, ["state-prod.yaml"], "the pipeline its README names");
    assert_eq!(
        dagron_takes(&files[0]),
        ["push", "dispatch"],
        "a rebuild is planned after a merge, a restatement when someone asks, and nothing else"
    );

    // `commit` advances the target's state. After a merge's rebuild it must run;
    // after a restatement (a dispatch) it must not, or a snapshot would be written
    // for SQL nobody planned. dagron settles the event half of its `when:` as it
    // builds the run — a dispatch's run has no commit task at all — and the
    // plan's half at run time, which the test asks dagron's own evaluator about,
    // with the plan having found something to rebuild. `verify` and `record` run
    // after either: what a restatement wrote is checked like any rebuild's, and
    // what it took is a cost like any other.
    let text = std::fs::read_to_string(&files[0]).unwrap();
    let pipeline = dagron_ci::pipeline::parse(&text).unwrap();
    for (kind, runs) in [("push", true), ("dispatch", false)] {
        let Ok(Outcome::Run(compiled)) = compile(&pipeline, &event(kind), &Settings::default()) else {
            panic!("a {kind} runs the pipeline");
        };
        let graph = dagron_core::dag::DagGraph::from_yaml_with_params(&compiled.yaml, &compiled.parameters)
            .expect("dagron takes it");
        let decided = |name: &str| {
            graph.spec.tasks.iter().find(|t| t.name == name).map(|c| {
                let when = c.when.as_deref().unwrap_or_else(|| panic!("{name} has a when:"));
                let read = when
                    .replace("{{ tasks.plan_result.output }}", "rebuilds")
                    .replace("{{ ci_event }}", kind);
                dagron_core::expand::eval_when(&read).unwrap_or_else(|e| panic!("`{read}`: {e}"))
            })
        };
        assert_eq!(decided("commit").unwrap_or(false), runs, "commit after a {kind}");
        assert_eq!(decided("verify"), Some(true), "verify after a {kind}");
        assert_eq!(decided("record"), Some(true), "record after a {kind}");
    }
}

/// The repository's own pipelines, where this tree is inside the repository
/// that has them. A copy of the tree on its own has none, and nothing to
/// check.
#[test]
fn dagron_runs_this_repository_s_own_pipelines() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../../.dagron/ci");
    if !dir.is_dir() {
        eprintln!("no {} here - skipping", dir.display());
        return;
    }
    let files = pipelines(&dir);
    assert!(!files.is_empty(), "{} holds no pipeline", dir.display());
    for file in &files {
        dagron_takes(file);
    }
}

/// What dagron does with the state pipeline's run, on its own state machine (the
/// SQLite backend the workspace's tests use): for each verdict `plan_result` can
/// give, and each decision at the gate, which jobs run. The jobs are not run;
/// each claimed task is marked succeeded, with `plan_result` printing the verdict
/// as its command would.
///
/// The case worth a test of its own is `small`: `review` is skipped by its
/// `when:`, and dagron skips the dependents of a skipped task under the default
/// rule, so `apply` runs only because its `trigger_rule` says so — while a
/// rejection, which fails the gate, must still keep it from running.
///
/// The other is a check that finds a difference: `verify` fails, so `commit` must not
/// advance the state, and what the rebuild took is recorded all the same.
#[tokio::test]
async fn the_state_pipeline_applies_only_what_a_person_or_the_policy_approved() {
    use dagron_core::db::{
        advance_ready_tasks, claim_ready, create_run, init_pool, list_tasks, mark_task_failed,
        mark_task_succeeded, resolve_approval,
    };
    use dagron_core::models::TaskStatus;

    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/state/.dagron/ci/state-prod.yaml");
    let pipeline = dagron_ci::pipeline::parse(&std::fs::read_to_string(&file).unwrap()).unwrap();
    let Ok(Outcome::Run(compiled)) = compile(&pipeline, &event("push"), &Settings::default())
    else {
        panic!("a push runs the pipeline");
    };
    let dag =
        dagron_core::dag::DagGraph::from_yaml_with_params(&compiled.yaml, &compiled.parameters)
            .expect("dagron takes it");

    // apply parks on the rebuild rather than holding a worker for it, and stops
    // it when the pipeline's run is cancelled or waits too long. verify does the
    // same with the check's run.
    let task = |name: &str| dag.spec.tasks.iter().find(|t| t.name == name).unwrap();
    for (name, run) in [("apply", "rebuild"), ("verify", "check")] {
        let defer = task(name)
            .defer
            .as_ref()
            .unwrap_or_else(|| panic!("{name} defers to the {run} run"));
        let http = defer.http.as_ref().expect("polled over dagron's own API");
        assert!(http.url.ends_with("/api/runs/{{ handle }}"), "{}", http.url);
        assert!(
            http.cancel.is_some(),
            "a cancelled pipeline run stops its {run}"
        );
        assert!(
            defer.max_wait_secs.is_some(),
            "a {run} is not watched forever"
        );
    }
    assert_eq!(
        dagron_core::dag::parse_handle(
            "rebuild run: https://d/runs/detail/?id=r1\ndagron::handle=r1\n"
        ),
        Some("r1".into()),
        "what its step prints last is the handle the engine parks on"
    );

    // The check's `relation` is SQL that runs with the warehouse's credential, as the
    // rebuild's statements do: one approval covers the bytes of both.
    assert_eq!(
        task("review").binds,
        ["plan/state-envelope.json", "plan/state-check.json"]
    );

    let dir = tempfile::tempdir().unwrap();
    /// One verdict, what the gate's approver decides (`None`: nobody is asked),
    /// whether the check finds every table equal, the jobs that run, and how the
    /// four past `plan_result` end.
    struct Case {
        verdict: &'static str,
        decision: Option<bool>,
        equal: bool,
        ran: &'static [&'static str],
        review: TaskStatus,
        apply: TaskStatus,
        verify: TaskStatus,
        commit: TaskStatus,
    }
    use TaskStatus::{Failed, Skipped, Succeeded};
    let applied: &[&str] = &["plan", "plan_result", "apply", "verify", "commit", "record"];
    let stopped: &[&str] = &["plan", "plan_result"];
    let cases = [
        Case {
            verdict: "small",
            decision: None,
            equal: true,
            ran: applied,
            review: Skipped,
            apply: Succeeded,
            verify: Succeeded,
            commit: Succeeded,
        },
        Case {
            verdict: "rebuilds",
            decision: Some(true),
            equal: true,
            ran: applied,
            review: Succeeded,
            apply: Succeeded,
            verify: Succeeded,
            commit: Succeeded,
        },
        Case {
            verdict: "rebuilds",
            decision: Some(true),
            equal: false,
            ran: &["plan", "plan_result", "apply", "verify", "record"],
            review: Succeeded,
            apply: Succeeded,
            verify: Failed,
            commit: Skipped,
        },
        Case {
            verdict: "rebuilds",
            decision: Some(false),
            equal: true,
            ran: stopped,
            review: Failed,
            apply: Skipped,
            verify: Skipped,
            commit: Skipped,
        },
        Case {
            verdict: "nothing",
            decision: None,
            equal: true,
            ran: stopped,
            review: Skipped,
            apply: Skipped,
            verify: Skipped,
            commit: Skipped,
        },
    ];
    for (
        i,
        Case {
            verdict,
            decision,
            equal,
            ran: expect_ran,
            review,
            apply,
            verify,
            commit,
        },
    ) in cases.into_iter().enumerate()
    {
        let case = format!("{verdict}, approved: {decision:?}, equal: {equal}");
        let db = dir.path().join(format!("run-{i}.db"));
        let pool = init_pool(db.to_str().unwrap()).await.unwrap();
        let run_id = create_run(&pool, &dag, &compiled.yaml).await.unwrap();

        let mut ran = Vec::new();
        for _ in 0..20 {
            advance_ready_tasks(&pool).await.unwrap();
            for gate in list_tasks(&pool, &run_id).await.unwrap() {
                if gate.status == TaskStatus::AwaitingApproval {
                    let approve =
                        decision.unwrap_or_else(|| panic!("{case}: the gate waited for a person"));
                    assert!(resolve_approval(
                        &pool,
                        &run_id,
                        &gate.id,
                        approve,
                        Some("data-owner"),
                        None
                    )
                    .await
                    .unwrap());
                }
            }
            for task in claim_ready(&pool, "worker", 10).await.unwrap() {
                let fence = task.version + 1;
                let ended = if task.name == "verify" && !equal {
                    mark_task_failed(&pool, &task.id, "worker", fence, None).await
                } else {
                    let output = (task.name == "plan_result").then(|| format!("{verdict}\n"));
                    mark_task_succeeded(&pool, &task.id, "worker", fence, output).await
                };
                assert!(ended.unwrap());
                ran.push(task.name);
            }
        }

        // `verify` and `record` are ready at once, and claimed in either order.
        let (mut ran, mut expect_ran) = (ran, expect_ran.to_vec());
        ran.sort();
        expect_ran.sort();
        assert_eq!(ran, expect_ran, "{case}: the jobs that ran");
        let tasks = list_tasks(&pool, &run_id).await.unwrap();
        // `record` runs where the rebuild succeeded, whatever the check found.
        let record = apply.clone();
        for (name, status) in
            [("review", review), ("apply", apply), ("verify", verify), ("commit", commit), ("record", record)]
        {
            let task = tasks.iter().find(|t| t.name == name).unwrap();
            assert_eq!(task.status, status, "{case}: {name}");
        }
        pool.close().await;
    }
}

/// Stands in for `curl` as the state pipeline's jobs call it: artifacts are files under
/// `$WORLD/arts`, a submit starts the next run and has it succeed, and what was asked of
/// dagron's API is a line in `$WORLD/asked`.
const CURL: &str = r#"#!/bin/sh
cat > /dev/null
put= data=
while [ $# -gt 1 ]; do
  case $1 in
    -T) put=$2; shift ;;
    -d) data=$2; shift ;;
    -H|-X) shift ;;
  esac
  shift
done
case $1 in
  */arts/*)
    at=$WORLD/arts/${1#*/arts/}
    if [ -z "$put" ]; then exec cat "$at"; fi
    mkdir -p "$(dirname "$at")" && cp "$put" "$at" ;;
  */submit)
    id=run-$(($(cat "$WORLD/asked" 2>/dev/null | grep -c submit) + 1))
    echo "${1#*/api/}" >> "$WORLD/asked"
    echo succeeded > "$WORLD/$id"
    printf '{"run_id":"%s","unit_count":1,"not_checked":[]}' "$id" ;;
  */rerun) echo "${1#*/api/} $data" >> "$WORLD/asked" ;;
  */api/runs/*) printf '{"status":"%s"}' "$(cat "$WORLD/${1##*/}")" ;;
esac
"#;

/// `aws s3 cp FROM TO [--metadata KEY=VALUE]` and `aws s3api get-object` or `head-object`,
/// over a folder. It says what it put in the bucket, and by whom it says it was written.
#[cfg(unix)]
const AWS: &str = r#"#!/bin/sh
if [ -e "$WORLD/denied" ]; then echo "An error occurred (403): Forbidden" >&2; exit 254; fi
at() { case $1 in s3://*) echo "$WORLD/s3/${1##*/}" ;; *) echo "$1" ;; esac; }
missing() { echo "An error occurred ($1): Not Found" >&2; exit 254; }
case $2 in
  cp)
    [ -e "$(at "$3")" ] || missing 404
    cp "$(at "$3")" "$(at "$4")"
    case $4 in s3://*)
      echo "${6#written-by=}" > "$(at "$4").by"
      echo "put ${4##*/}" >> "$WORLD/asked" ;;
    esac ;;
  *-object)
    held=$WORLD/s3/${6##*/}
    [ -e "$held" ] || missing "$([ "$2" = get-object ] && echo NoSuchKey || echo 404)"
    [ "$2" = head-object ] || cp "$held" "$7"
    if [ -e "$held.by" ]; then printf '{"Metadata":{"written-by":"%s"}}' "$(cat "$held.by")"; else echo '{"Metadata":{}}'; fi ;;
esac
"#;

/// `freshet`, for a project of one model whose SQL is the committed one unless
/// `$WORLD/edited` is there. Its state says what was done to it, a line for each.
#[cfg(unix)]
const FRESHET: &str = r#"#!/bin/sh
all=" $* " command=$1
while [ $# -gt 0 ]; do
  case $1 in --state) state=$2 ;; --check) echo '{"units":[]}' > "$2" ;; esac
  shift
done
case $all in
  *" --owe "*) echo owed >> "$state" ;;
  *" --commit "*) echo rebuilt >> "$state" ;;
  *)
    if [ "$command" = plan ] && [ ! -e "$WORLD/edited" ]; then echo '{"models":[]}'; exit; fi
    case $all in *" --committed-in .planner/state.json "*)
      cmp -s .planner/state.json "$WORLD/s3/prod.json" && [ ! -e "$WORLD/edited" ] || {
        echo "not restated: orders" >&2; exit 1
      } ;;
    esac
    echo '{"models":[{"name":"orders","reason":"directly_changed"}]}' ;;
esac
"#;

/// `dagron-state`, for which every plan needs a person.
#[cfg(unix)]
const DAGRON_STATE: &str = r#"#!/bin/sh
case $1 in
  envelope) printf '{"plan":%s,"options":{}}' "$(cat "$3")" ;;
  verdict) echo rebuilds ;;
esac
"#;

/// The jobs of the state pipeline as they are shipped, run by `sh` against a stand-in for
/// dagron, the bucket and the two CLIs.
#[cfg(unix)]
struct Shipped {
    dir: tempfile::TempDir,
    pipeline: serde_yaml::Value,
    event: std::cell::Cell<&'static str>,
}

#[cfg(unix)]
impl Shipped {
    /// `None` where there is no `jq`, which the jobs need: not in CI.
    fn new() -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;
        if std::process::Command::new("jq").arg("--version").output().is_err() {
            assert!(std::env::var_os("CI").is_none(), "the jobs of this pipeline need jq");
            eprintln!("no jq here - skipping");
            return None;
        }
        let file = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/state/.dagron/ci/state-prod.yaml");
        let pipeline = serde_yaml::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        for part in ["bin", "s3", "models"] {
            std::fs::create_dir(dir.path().join(part)).unwrap();
        }
        for (name, script) in
            [("curl", CURL), ("aws", AWS), ("freshet", FRESHET), ("dagron-state", DAGRON_STATE)]
        {
            let path = dir.path().join("bin").join(name);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Some(Self { dir, pipeline, event: std::cell::Cell::new("push") })
    }

    /// A file of the world that the stand-ins keep.
    fn at(&self, name: &str) -> std::path::PathBuf {
        self.dir.path().join(name)
    }

    fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.at(name)).unwrap_or_default()
    }

    /// An artifact of the run, as an earlier job leaves it.
    fn artifact(&self, name: &str, holds: &str) {
        let path = self.at("arts").join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, holds).unwrap();
    }

    /// An approval of these artifacts, by their digests, as `binds` leaves it.
    fn approve(&self, names: &[&str]) {
        use sha2::{Digest, Sha256};
        let lines: String = (names.iter())
            .map(|name| format!("{}  {name}\n", hex::encode(Sha256::digest(self.read(&format!("arts/{name}"))))))
            .collect();
        self.artifact("review/approved.sha256", &lines);
    }

    /// The run that the job ends by waiting on, empty for one that waits on none, or what it
    /// said as it failed.
    fn job(&self, name: &str) -> Result<String, String> {
        let tasks = self.pipeline["tasks"].as_sequence().unwrap();
        let task = tasks.iter().find(|t| t["name"] == name).unwrap();
        let step = task["steps"].as_sequence().unwrap().last().unwrap();
        let out = std::process::Command::new("sh")
            .args(["-c", step["run"].as_str().unwrap()])
            .current_dir(self.dir.path())
            .env("PATH", format!("{}:{}", self.at("bin").display(), std::env::var("PATH").unwrap()))
            .env("WORLD", self.dir.path())
            .env("TMPDIR", self.dir.path())
            .env("CI_EVENT", self.event.get())
            .env("CI_SHA", "0".repeat(40))
            .env("CI_FORGE_HOST", "github.com")
            .env("CI_REPO", "acme/analytics")
            .env("DAGRON_RUN_ID", "ci-1")
            .env("RESTATE_MODEL", "orders")
            .env("RESTATE_PARTITIONS", "2026-09-01")
            .env("DAGRON_URL", "https://dagron.test")
            .env("DAGRON_AUTHORIZATION", "Bearer t")
            .env("DAGRON_ARTIFACTS_API", "https://dagron.test/arts")
            .env("DAGRON_ARTIFACTS_TOKEN", "t")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout).into_owned();
        if !out.status.success() {
            return Err(said + &String::from_utf8_lossy(&out.stderr));
        }
        let handle = said.lines().last().and_then(|line| line.strip_prefix("dagron::handle="));
        assert_eq!(handle.is_some(), !task["defer"].is_null(), "{name} names its run last: {said}");
        Ok(handle.unwrap_or_default().to_string())
    }

    /// What was asked of dagron's API, and put in the bucket, since the last time this was
    /// called.
    fn asked(&self) -> Vec<String> {
        let (said, done) = (self.read("asked"), self.read("read"));
        std::fs::write(self.at("read"), &said).unwrap();
        said[done.len()..].lines().map(str::to_string).collect()
    }

    fn ends(&self, run: &str, status: &str) {
        std::fs::write(self.at(run), status).unwrap();
    }
}

/// Another CI run's artifacts in place of this one's, which are kept aside for `back`.
#[cfg(unix)]
fn another_run(at: &Shipped, keep: &str, back: Option<&str>) {
    std::fs::rename(at.at("arts"), at.at(keep)).unwrap();
    if let Some(back) = back {
        std::fs::rename(at.at(back), at.at("arts")).unwrap();
    }
}

#[cfg(unix)]
const BOTH: [&str; 2] = ["plan/state-envelope.json", "plan/state-check.json"];

/// A rerun of every job of a CI run keeps its artifacts, the ids of the runs that its
/// `apply` and `verify` started among them. The new plan is applied and checked all the
/// same: taking up a run that an earlier plan made would end green with nothing rebuilt,
/// and `commit` would then advance the state.
///
/// And before it submits, `apply` has the committed state owe what the plan rebuilds, or a merge
/// whose rebuild failed half way could not be reverted.
#[cfg(unix)]
#[test]
fn the_state_pipeline_takes_up_a_run_again_only_for_the_plan_that_made_it() {
    let Some(at) = Shipped::new() else { return };
    let job = |name| at.job(name);
    std::fs::write(at.at("s3/prod.json"), "committed\n").unwrap();
    at.artifact("plan/state-envelope.json", "{\"plan\":1}");
    at.artifact("plan/state-check.json", "{\"check\":1}");
    at.approve(&BOTH);

    at.artifact("plan/round", "first");
    at.artifact("plan/planned-state.json", "committed\n");
    at.artifact("plan/planned-written-by", "nobody\n");
    assert_eq!((job("apply"), job("verify")), (Ok("run-1".into()), Ok("run-2".into())));
    assert_eq!(at.asked(), ["put prod.json", "state/plans/submit", "state/checks/submit"]);
    assert_eq!(at.read("s3/prod.json"), "committed\nowed\n");

    // The same plan again: a run that stands is waited for, and one that failed goes on.
    assert_eq!((job("apply"), job("verify")), (Ok("run-1".into()), Ok("run-2".into())));
    assert_eq!(at.asked(), [""; 0]);
    at.ends("run-1", "failed");
    at.ends("run-2", "failed");
    assert_eq!((job("apply"), job("verify")), (Ok("run-1".into()), Ok("run-2".into())));
    assert_eq!(
        at.asked(),
        [r#"runs/run-1/rerun {"from":"failed"}"#, r#"runs/run-2/rerun {"from":"all"}"#],
        "every comparison again: a reader of a table that was wrong was equal to it"
    );

    // A try that ended before it could say what it submitted leaves the state owing.
    std::fs::remove_file(at.at("arts/apply/rebuild-run")).unwrap();
    assert_eq!(job("apply"), Ok("run-3".into()));
    assert_eq!(at.asked(), ["put prod.json", "state/plans/submit"]);
    assert_eq!(at.read("s3/prod.json"), "committed\nowed\n");

    // Another plan, of the same bytes even, with the first one's ids still there.
    at.artifact("plan/round", "second");
    at.artifact("plan/planned-state.json", "committed\nowed\n");
    at.artifact("plan/planned-written-by", "apply-first\n");
    assert_eq!((job("apply"), job("verify")), (Ok("run-4".into()), Ok("run-5".into())));
    assert_eq!(at.asked(), ["put prod.json", "state/plans/submit", "state/checks/submit"]);
    // The console reads the id from the first line.
    assert_eq!(at.read("arts/apply/rebuild-run").lines().next(), Some("run-4"));

    // A state that cannot be read is not taken for none, and nothing is submitted.
    at.artifact("plan/round", "third");
    std::fs::write(at.at("denied"), "").unwrap();
    assert!(job("apply").unwrap_err().contains("(403)"));
    assert_eq!(at.asked(), [""; 0]);
    std::fs::remove_file(at.at("denied")).unwrap();
    // None is there yet, and the plan was a cold one.
    std::fs::remove_file(at.at("s3/prod.json")).unwrap();
    std::fs::remove_file(at.at("s3/prod.json.by")).unwrap();
    at.artifact("plan/planned-state.json", "{\"fingerprints\":{}}\n");
    at.artifact("plan/planned-written-by", "nobody\n");
    assert_eq!(job("apply"), Ok("run-6".into()));
    assert_eq!(at.asked(), ["put prod.json", "state/plans/submit"]);
    assert_eq!(at.read("s3/prod.json"), "{\"fingerprints\":{}}\nowed\n");

    // An approval of one file is none of the other.
    for (names, missing) in [(&BOTH[..1], BOTH[1]), (&BOTH[1..], BOTH[0])] {
        at.approve(names);
        for name in ["apply", "verify"] {
            let said = job(name).unwrap_err();
            assert!(said.contains(&format!("the approval does not name {missing}")), "{name}: {said}");
        }
    }
    at.approve(&BOTH);
    at.artifact("plan/state-check.json", "{\"check\":2}");
    for name in ["apply", "verify"] {
        assert!(job(name).unwrap_err().contains("did NOT match"), "{name} ran bytes nobody approved");
    }
    assert_eq!(at.asked(), [""; 0], "nothing is asked of dagron without the approval");
}

/// A CI run can be rerun days after it stopped, over what later merges have done. Its `apply`
/// must not put its rows over theirs, and its `commit` must not say that they are there. The
/// bytes of the state cannot tell: two merges of one model owe the same.
#[cfg(unix)]
#[test]
fn the_state_pipeline_writes_nothing_once_another_plan_has_had_the_tables() {
    let Some(at) = Shipped::new() else { return };
    let moved = |name| {
        let said = at.job(name).expect_err(name);
        assert!(said.contains("prod's state has moved"), "{name}: {said}");
        assert!(said.contains("nothing is left to do"), "{name}: {said}");
        // Every job is for a commit that is main's latest, and this one is not.
        assert!(said.contains("If this commit is still main's latest"), "{name}: {said}");
        assert_eq!(at.asked(), [""; 0], "{name} wrote all the same");
    };
    let plan = || {
        assert_eq!(at.job("plan"), Ok(String::new()));
        at.approve(&BOTH);
    };
    std::fs::write(at.at("s3/prod.json"), "committed\n").unwrap();
    std::fs::write(at.at("edited"), "").unwrap();

    // The first merge's rebuild stops half way. The second's plan is made of the state that
    // this left, and ends before it is applied.
    plan();
    assert_eq!(at.job("apply"), Ok("run-1".into()));
    at.ends("run-1", "failed");
    another_run(&at, "first", None);
    plan();
    // The third is planned from that same state, and rebuilds the tables.
    another_run(&at, "second", None);
    plan();
    assert_eq!(at.job("apply"), Ok("run-2".into()));
    assert_eq!(at.read("s3/prod.json"), "committed\nowed\nowed\n");
    at.asked();

    another_run(&at, "third", Some("first"));
    moved("apply");
    // Were its rebuild whole, its tables would still not be the ones that are there now.
    at.ends("run-1", "succeeded");
    assert_eq!(at.job("apply"), Ok("run-1".into()));
    moved("commit");
    // The second was planned of these very bytes, less what the third has owed since.
    std::fs::write(at.at("s3/prod.json"), at.read("second/plan/planned-state.json")).unwrap();
    another_run(&at, "first", Some("second"));
    moved("apply");

    // The third's own reruns go on. Its commit, tried again after an upload that landed, is
    // well and writes no more.
    another_run(&at, "second", Some("third"));
    at.ends("run-2", "failed");
    assert_eq!(at.job("apply"), Ok("run-2".into()));
    assert_eq!(at.job("commit"), Ok(String::new()));
    assert_eq!(at.asked(), [r#"runs/run-2/rerun {"from":"failed"}"#, "put prod.json"]);
    let committed = at.read("s3/prod.json");
    assert!(committed.ends_with("rebuilt\n"), "{committed}");
    assert_eq!(at.job("commit"), Ok(String::new()));
    assert_eq!(at.asked(), [""; 0]);
}

/// A restatement does not write the state, so it runs the committed SQL or none: the rows of a
/// change that was rejected would be in the table, and its revert would plan nothing.
#[cfg(unix)]
#[test]
fn the_state_pipeline_restates_only_what_is_committed() {
    let Some(at) = Shipped::new() else { return };
    at.event.set("dispatch");
    std::fs::write(at.at("s3/prod.json"), "committed\n").unwrap();
    std::fs::write(at.at("edited"), "").unwrap();
    let said = at.job("plan").unwrap_err();
    assert!(said.contains("not restated: orders"), "{said}");
    assert!(!at.at("arts").exists(), "nothing is left to review");

    std::fs::remove_file(at.at("edited")).unwrap();
    assert_eq!(at.job("plan"), Ok(String::new()));
    at.approve(&BOTH);
    assert_eq!(at.job("apply"), Ok("run-1".into()));
    assert_eq!(at.asked(), ["state/plans/submit"], "the state is left alone");
    at.ends("run-1", "failed");
    assert_eq!(at.job("apply"), Ok("run-1".into()));
    assert_eq!(at.asked(), [r#"runs/run-1/rerun {"from":"failed"}"#]);

    // A merge has rebuilt the tables since: these rows are of its SQL no more. It did not
    // have what this one left undone, so it is to be planned again.
    std::fs::write(at.at("s3/prod.json.by"), "commit-later").unwrap();
    let said = at.job("apply").unwrap_err();
    assert!(said.contains("prod's state has moved"), "{said}");
    assert!(said.contains("Dispatch the restatement again, at main"), "{said}");
    std::fs::remove_file(at.at("arts/apply/rebuild-run")).unwrap();
    assert!(at.job("apply").is_err(), "nor is it submitted anew");
    assert_eq!(at.asked(), [""; 0]);
}
