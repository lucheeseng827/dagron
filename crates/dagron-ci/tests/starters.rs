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

/// The reviewed-apply pipeline in `examples/state`: plan, approval, apply and
/// commit after a merge, and a restatement on a dispatch. It is run for those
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
    // with the plan having found something to rebuild.
    let text = std::fs::read_to_string(&files[0]).unwrap();
    let pipeline = dagron_ci::pipeline::parse(&text).unwrap();
    for (kind, runs) in [("push", true), ("dispatch", false)] {
        let Ok(Outcome::Run(compiled)) = compile(&pipeline, &event(kind), &Settings::default()) else {
            panic!("a {kind} runs the pipeline");
        };
        let graph = dagron_core::dag::DagGraph::from_yaml_with_params(&compiled.yaml, &compiled.parameters)
            .expect("dagron takes it");
        let commit = graph.spec.tasks.iter().find(|t| t.name == "commit");
        let decided = commit.map(|c| {
            let when = c.when.as_deref().expect("commit has a when:");
            let read = when
                .replace("{{ tasks.plan_result.output }}", "rebuilds")
                .replace("{{ ci_event }}", kind);
            dagron_core::expand::eval_when(&read).unwrap_or_else(|e| panic!("`{read}`: {e}"))
        });
        assert_eq!(decided.unwrap_or(false), runs, "commit after a {kind}");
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
#[tokio::test]
async fn the_state_pipeline_applies_only_what_a_person_or_the_policy_approved() {
    use dagron_core::db::{
        advance_ready_tasks, claim_ready, create_run, init_pool, list_tasks, mark_task_succeeded,
        resolve_approval,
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
    // it when the pipeline's run is cancelled or waits too long.
    let apply = dag.spec.tasks.iter().find(|t| t.name == "apply").unwrap();
    let defer = apply
        .defer
        .as_ref()
        .expect("apply defers to the rebuild run");
    let http = defer.http.as_ref().expect("polled over dagron's own API");
    assert!(http.url.ends_with("/api/runs/{{ handle }}"), "{}", http.url);
    assert!(
        http.cancel.is_some(),
        "a cancelled pipeline run stops its rebuild"
    );
    assert!(
        defer.max_wait_secs.is_some(),
        "a rebuild is not watched forever"
    );
    assert_eq!(
        dagron_core::dag::parse_handle(
            "rebuild run: https://d/runs/detail/?id=r1\ndagron::handle=r1\n"
        ),
        Some("r1".into()),
        "what its step prints last is the handle the engine parks on"
    );

    let dir = tempfile::tempdir().unwrap();
    /// One verdict, what the gate's approver decides (`None`: nobody is asked),
    /// the jobs that run, and how the three past `plan_result` end.
    struct Case {
        verdict: &'static str,
        decision: Option<bool>,
        ran: &'static [&'static str],
        review: TaskStatus,
        apply: TaskStatus,
        commit: TaskStatus,
    }
    use TaskStatus::{Failed, Skipped, Succeeded};
    let applied: &[&str] = &["plan", "plan_result", "apply", "commit"];
    let stopped: &[&str] = &["plan", "plan_result"];
    let cases = [
        Case {
            verdict: "small",
            decision: None,
            ran: applied,
            review: Skipped,
            apply: Succeeded,
            commit: Succeeded,
        },
        Case {
            verdict: "rebuilds",
            decision: Some(true),
            ran: applied,
            review: Succeeded,
            apply: Succeeded,
            commit: Succeeded,
        },
        Case {
            verdict: "rebuilds",
            decision: Some(false),
            ran: stopped,
            review: Failed,
            apply: Skipped,
            commit: Skipped,
        },
        Case {
            verdict: "nothing",
            decision: None,
            ran: stopped,
            review: Skipped,
            apply: Skipped,
            commit: Skipped,
        },
    ];
    for (
        i,
        Case {
            verdict,
            decision,
            ran: expect_ran,
            review,
            apply,
            commit,
        },
    ) in cases.into_iter().enumerate()
    {
        let case = format!("{verdict}, approved: {decision:?}");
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
                let output = (task.name == "plan_result").then(|| format!("{verdict}\n"));
                assert!(
                    mark_task_succeeded(&pool, &task.id, "worker", task.version + 1, output)
                        .await
                        .unwrap()
                );
                ran.push(task.name);
            }
        }

        assert_eq!(ran, expect_ran, "{case}: the jobs that ran");
        let tasks = list_tasks(&pool, &run_id).await.unwrap();
        for (name, status) in [("review", review), ("apply", apply), ("commit", commit)] {
            let task = tasks.iter().find(|t| t.name == name).unwrap();
            assert_eq!(task.status, status, "{case}: {name}");
        }
        pool.close().await;
    }
}
