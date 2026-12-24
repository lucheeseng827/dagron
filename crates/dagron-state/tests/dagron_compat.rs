//! Proof that this crate's hand-kept spec subset still agrees with dagron's real one.
//!
//! `spec.rs` mirrors a slice of `dagron_core::dag::DagSpec` rather than importing
//! it, because a build-time `dagron-core` dependency would drag that crate's
//! "exactly one DB backend" constraint into `dagron-api` (see `Cargo.toml`). The
//! cost of a hand-kept subset is drift; this test is what makes that cost payable.
//! `dagron-core` is a DEV-dependency, so it never enters a dependent's build graph.
//!
//! It parses generated YAML through `DagGraph::from_yaml` — the same parse →
//! expand → validate path `POST /api/runs` uses, so a spec that passes here is one
//! dagron will actually accept.

use std::collections::BTreeMap;

use dagron_core::dag::DagGraph;
use dagron_state::compile::{compile, CompileOptions, Ordering, PlanEnvelope};
use dagron_state::wire::{PlanModel, PlanResponse, Reason, Unit};

fn plan_of(models: Vec<PlanModel>) -> PlanResponse {
    PlanResponse { models, ..Default::default() }
}

fn direct(name: &str) -> PlanModel {
    PlanModel {
        name: name.into(),
        reason: Reason::DirectlyChanged,
        unit: Unit::FullModel,
        depends_on: None,
        replace: None,
        sql: None,
    }
}

fn compile_yaml(env: &PlanEnvelope) -> String {
    compile(env).expect("plan must compile").to_yaml().expect("spec must render")
}

fn options() -> CompileOptions {
    CompileOptions {
        command_template: vec!["sh".into(), "-c".into(), "dbt run --select {{ model }}".into()],
        max_attempts: Some(3),
        timeout_secs: Some(600),
        ..Default::default()
    }
}

#[test]
fn a_compiled_plan_is_a_valid_dagron_workflow() {
    let env = PlanEnvelope {
        provenance: None,
        plan: plan_of(vec![
            direct("stg_orders"),
            PlanModel {
                name: "mart_revenue".into(),
                reason: Reason::Downstream {
                    because_of: "stg_orders".into(),
                    via_columns: vec!["amount".into()],
                },
                unit: Unit::Partitions(vec!["2026-09-01".into()]),
                depends_on: None,
                replace: None,
                sql: None,
            },
        ]),
        graph: None,
        options: options(),
    };

    let yaml = compile_yaml(&env);
    let graph = DagGraph::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("dagron rejected a compiled plan: {e}\n---\n{yaml}"));

    // The edge survived the round trip as a real graph edge, not just as text.
    let mart = graph.task_spec("mart_revenue").expect("task must exist");
    assert_eq!(mart.depends_on, vec!["stg_orders"]);
    assert_eq!(mart.command, vec!["sh", "-c", "dbt run --select mart_revenue"]);
}

#[test]
fn sanitized_and_deduplicated_names_survive_dagron_validation() {
    // Duplicate task names are a parse-time rejection in dagron, so the collision
    // suffixing in `unique_task_name` has to hold up against the real validator.
    let env = PlanEnvelope {
        provenance: None,
        plan: plan_of(vec![
            direct("analytics.stg_orders"),
            direct("analytics-stg_orders"),
            direct("analytics/stg_orders"),
        ]),
        graph: None,
        options: options(),
    };

    let yaml = compile_yaml(&env);
    let graph = DagGraph::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("dagron rejected sanitized names: {e}\n---\n{yaml}"));

    // `.` and `/` collide into one sanitized name (so the second is suffixed);
    // `-` is already a legal dagron task character and stands on its own.
    for name in ["analytics_stg_orders", "analytics-stg_orders", "analytics_stg_orders_2"] {
        assert!(graph.task_spec(name).is_some(), "{name} must be a task");
    }
}

#[test]
fn a_sequential_plan_is_a_valid_chain() {
    let mut options = options();
    options.ordering = Ordering::Sequential;
    let env = PlanEnvelope {
        provenance: None,
        plan: plan_of(vec![direct("a"), direct("b"), direct("c")]),
        graph: None,
        options,
    };

    let yaml = compile_yaml(&env);
    let graph = DagGraph::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("dagron rejected a sequential plan: {e}\n---\n{yaml}"));
    assert_eq!(graph.task_spec("c").unwrap().depends_on, vec!["b"]);
}

#[test]
fn a_multi_parent_plan_from_an_explicit_graph_validates() {
    let mut graph_edges = BTreeMap::new();
    graph_edges.insert("mart".to_string(), vec!["a".to_string(), "b".to_string()]);

    let env = PlanEnvelope {
        provenance: None,
        plan: plan_of(vec![
            direct("a"),
            direct("b"),
            PlanModel {
                name: "mart".into(),
                reason: Reason::Downstream {
                    because_of: "a".into(),
                    via_columns: vec!["x".into()],
                },
                unit: Unit::FullModel,
                depends_on: None,
                replace: None,
                sql: None,
            },
        ]),
        graph: Some(graph_edges),
        options: options(),
    };

    let yaml = compile_yaml(&env);
    let graph = DagGraph::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("dagron rejected a fan-in plan: {e}\n---\n{yaml}"));
    assert_eq!(graph.task_spec("mart").unwrap().depends_on, vec!["a", "b"]);
}

#[test]
fn multi_line_sql_in_env_survives_dagron_s_own_parser() {
    // Statements carry newlines, quotes and semicolons; the YAML must carry them
    // through dagron's real parse -> expand -> validate path intact.
    use dagron_state::wire::Sql;
    let script = "BEGIN;\nDROP TABLE IF EXISTS events;\nCREATE TABLE events AS\nselect dt, 'a: b' as \"q\" from raw -- c\n;\nCOMMIT;";
    let mut m = direct("events");
    m.sql = Some(Sql {
        dialect: "postgres".into(),
        statements: vec![
            "BEGIN".into(),
            "DROP TABLE IF EXISTS events".into(),
            "CREATE TABLE events AS\nselect dt, 'a: b' as \"q\" from raw -- c\n".into(),
            "COMMIT".into(),
        ],
        atomic: true,
    });
    let mut opts = options();
    opts.command_template = vec!["dagron-step-sql".into()];
    opts.env = BTreeMap::from([("SQL_STATEMENT".to_string(), "{{ sql }}".to_string()), ("SQL_MODE".to_string(), "script".to_string())]);
    let yaml = compile_yaml(&PlanEnvelope { provenance: None, plan: plan_of(vec![m]), graph: None, options: opts });
    let graph = DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("dagron rejected it: {e}\n{yaml}"));
    let task = graph.task_spec("events").expect("task present");
    let value = task.env.iter().find(|e| e.name == "SQL_STATEMENT").map(|e| e.value.as_str());
    assert_eq!(value, Some(script));
}

#[test]
fn a_secret_env_reaches_dagron_as_value_from_and_never_as_a_value() {
    // The warehouse password travels as a secret NAME; dagron resolves it at dispatch.
    let mut opts = options();
    opts.command_template = vec!["dagron-step-sql".into()];
    opts.env = BTreeMap::from([("SQL_ENGINE".to_string(), "postgres".to_string())]);
    opts.secret_env = BTreeMap::from([("SQL_PASSWORD".to_string(), "WAREHOUSE_PASSWORD".to_string())]);
    let yaml = compile_yaml(&PlanEnvelope { provenance: None, plan: plan_of(vec![direct("events")]), graph: None, options: opts });
    let graph = DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("dagron rejected it: {e}\n{yaml}"));
    let task = graph.task_spec("events").expect("task present");
    let password = task.env.iter().find(|e| e.name == "SQL_PASSWORD").expect("SQL_PASSWORD is set");
    assert_eq!(password.value_from.as_ref().map(|s| s.secret.as_str()), Some("WAREHOUSE_PASSWORD"));
    assert!(password.value.is_empty(), "the value is resolved at dispatch, never stored");
    let engine = task.env.iter().find(|e| e.name == "SQL_ENGINE").unwrap();
    assert_eq!((engine.value.as_str(), engine.value_from.is_none()), ("postgres", true));
}

/// A compiled warehouse move: multi-line scripts in env, secrets by name, the
/// unload → load → parity chain per unit. dagron's own parser has to take it, or a
/// move compiles here and is refused at submit.
#[test]
fn a_compiled_move_parses_and_validates_in_dagron() {
    use dagron_state::moves::{compile_move, MoveEnvelope, MoveOptions, TaskEnv};

    let moved = serde_json::from_str(include_str!("fixtures/freshet_move_v1.json")).unwrap();
    let options = MoveOptions {
        unload: TaskEnv {
            env: BTreeMap::from([("SQL_DSN".into(), ":memory:".into())]),
            secret_env: BTreeMap::from([("SQL_PASSWORD".into(), "OLD_WAREHOUSE_PASSWORD".into())]),
        },
        parity: TaskEnv {
            env: BTreeMap::new(),
            secret_env: BTreeMap::from([("PARITY_TARGET_PASSWORD".into(), "SNOWFLAKE_PAT".into())]),
        },
        ..MoveOptions::default()
    };
    let yaml = compile_move(&MoveEnvelope { moved, options }).unwrap().to_yaml().unwrap();
    let graph = DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("dagron refused the move: {e}\n{yaml}"));
    assert_eq!(graph.spec.tasks.len(), 9, "{yaml}");
    let unload = graph.spec.tasks.iter().find(|t| t.name == "events__dt_2026-06-20__unload").unwrap();
    let script = unload.env.iter().find(|e| e.name == "SQL_STATEMENT").map(|e| e.value.clone()).unwrap_or_default();
    assert!(script.contains("\nATTACH '' AS freshet_pg (TYPE postgres, READ_ONLY);\n"), "the script survives YAML: {script}");
}

/// A compiled check: a model's whole SQL in the env, in brackets and with a comment in
/// it, and secrets by name. dagron's own parser has to take it, or a check compiles here
/// and is refused at submit, once the rebuild it is for has run.
#[test]
fn a_compiled_check_parses_and_validates_in_dagron() {
    use dagron_state::checks::{compile_check, Check, CheckEnvelope, CheckOptions};

    let check: Check = serde_json::from_str(include_str!("fixtures/freshet_check_v1.json")).unwrap();
    let options = CheckOptions {
        env: BTreeMap::from([("PARITY_SOURCE_DSN".into(), "postgresql://reader@warehouse/analytics".into())]),
        secret_env: BTreeMap::from([("PARITY_SOURCE_PASSWORD".into(), "WAREHOUSE_READER".into())]),
        max_attempts: Some(2),
        artifact_api: true,
        ..CheckOptions::default()
    };
    let yaml = compile_check(&CheckEnvelope { check: check.clone(), options }).unwrap().to_yaml().unwrap();
    let graph = DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("dagron refused the check: {e}\n{yaml}"));
    assert_eq!(graph.spec.tasks.len(), check.units.len(), "{yaml}");
    for unit in &check.units {
        let task = graph.task_spec(&format!("{}__check", unit.model)).expect("a task for each unit");
        let value = |name: &str| task.env.iter().find(|e| e.name == name).map(|e| e.value.as_str());
        assert_eq!(value("PARITY_SOURCE_RELATION"), Some(unit.computed.relation.as_str()), "the SQL survives YAML");
        assert_eq!(value("PARITY_TARGET_WHERE"), unit.built.predicate.as_deref());
        let password = task.env.iter().find(|e| e.name == "PARITY_SOURCE_PASSWORD").unwrap();
        assert_eq!(password.value_from.as_ref().map(|s| s.secret.as_str()), Some("WAREHOUSE_READER"));
        assert_eq!(task.input.as_ref().unwrap()["checked_model"], unit.model.as_str());
        assert!(task.artifact_api, "the step can keep its parity.json from a container");
    }
    let first = graph.spec.tasks[0].input.as_ref().unwrap();
    assert_eq!(first["not_checked"].as_array().unwrap().len(), check.not_checked.len(), "{yaml}");
}

/// The shipped target manifest, compiled — its probe and a real plan joined
/// with it — is a workflow dagron accepts, tags and all. The tags matter most:
/// `target.prod` and `sha.<commit>` are dagron's spelling, and a colon would be
/// refused at submit, after someone had approved the plan.
#[test]
fn the_example_target_compiles_to_workflows_dagron_accepts() {
    use dagron_state::target;

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/state");
    let loaded = target::load(&root.join(".dagron/state/prod.yaml")).expect("the example loads");
    assert!(loaded.findings.is_ok() && loaded.findings.warnings.is_empty(), "{:?}", loaded.findings);

    let probe = compile_yaml(&loaded.manifest.probe());
    DagGraph::from_yaml(&probe).unwrap_or_else(|e| panic!("dagron refused the probe: {e}\n{probe}"));

    let plan = serde_json::from_str(&std::fs::read_to_string(root.join("sample-plan.json")).unwrap()).unwrap();
    let envelope = target::assemble(
        &loaded.manifest,
        loaded.graph.as_ref(),
        plan,
        &[],
        &[],
        dagron_state::compile::Provenance {
            kind: dagron_state::compile::PlanKind::Restate,
            repo: Some("github.com/acme/analytics".into()),
            commit: Some("4b4708e725f29891d22b4c96af9f0a403ff51c7c".into()),
            ci_run: Some("0190f0a0-0000-7000-8000-000000000009".into()),
            ..Default::default()
        },
        // Where the plan is shown: each task carries its model's place in it, and
        // dagron takes the variable as any other.
        Some(dagron_state::compile::PlanLinks {
            url: Some("https://review.example.com/#/plans/p7".into()),
            model_url: Some("https://review.example.com/#/plans/p7/{model}".into()),
        }),
    )
    .expect("the sample plan assembles");
    let envelope: PlanEnvelope = serde_json::from_value(envelope).unwrap();
    let yaml = compile_yaml(&envelope);
    assert!(yaml.contains("FRESHET_PLAN_URL"), "{yaml}");
    let graph = DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("dagron refused the plan: {e}\n{yaml}"));
    assert_eq!(graph.spec.tasks.len(), 2, "{yaml}");
    // The provenance travels on each task's input, through dagron's own parse.
    for task in &graph.spec.tasks {
        let input = task.input.as_ref().expect("a compiled task carries its input");
        assert_eq!(input["provenance"]["commit"], "4b4708e725f29891d22b4c96af9f0a403ff51c7c", "{yaml}");
        assert_eq!(input["provenance"]["kind"], "restate", "{yaml}");
    }
    assert!(graph.spec.tags.iter().any(|t| t == "state-restate"), "{:?}", graph.spec.tags);
}

/// `target::check_tag` mirrors `dagron_core::dag::validate_tag`. The two must
/// give the same answer, or a manifest that validates is refused at submit.
#[test]
fn the_tag_rule_is_dagrons() {
    for tag in [
        "state-plan",
        "target.prod",
        "sha.4b4708e725f29891d22b4c96af9f0a403ff51c7c",
        "ci-run.0190f0a0-0000-7000-8000-000000000009",
        "sha:4b4708e",
        "target:prod",
        "has space",
        "",
        &"x".repeat(64),
        &"x".repeat(65),
        "ünïcode",
    ] {
        assert_eq!(
            dagron_state::target::check_tag(tag).is_ok(),
            dagron_core::dag::validate_tag(tag).is_ok(),
            "dagron-state and dagron disagree on the tag {tag:?}"
        );
    }
}

/// A rebuild dagron ran reads back through `costs`: its tasks are the names
/// the plan compiled to, and each carries the start dagron's claim stamped and
/// the end its finish did, under the names the run's detail gives them.
#[tokio::test]
async fn a_rebuild_dagron_ran_reads_back_into_runs_of_its_models() {
    use dagron_core::db;
    use dagron_state::costs::{run_costs, RunDetail};

    let path = std::env::temp_dir().join(format!("dagron-state-costs-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();

    let mut fct = direct("fct.events");
    fct.unit = Unit::Partitions(vec!["2026-09-01".into(), "2026-09-02".into()]);
    let env = PlanEnvelope { provenance: None, plan: plan_of(vec![direct("stg_orders"), fct]), graph: None, options: options() };
    let yaml = compile_yaml(&env);
    let run_id = db::create_run(&pool, &DagGraph::from_yaml(&yaml).unwrap(), &yaml).await.unwrap();
    // Each task claimed and finished, as a worker does.
    loop {
        db::advance_ready_tasks(&pool).await.unwrap();
        let claimed = db::claim_ready(&pool, "w", 10).await.unwrap();
        if claimed.is_empty() {
            break;
        }
        for t in claimed {
            assert!(db::mark_task_succeeded(&pool, &t.id, "w", t.version + 1, None).await.unwrap());
        }
    }
    // The run's end, as the reap that ends it says it.
    let ended = db::reap_completed_runs(&pool).await.unwrap();
    let (_, status) = ended.iter().find(|(id, _)| *id == run_id).expect("the run ended");

    let detail = serde_json::json!({
        "status": status,
        "tasks": db::list_tasks(&pool, &run_id).await.unwrap(),
    });
    let detail: RunDetail = serde_json::from_value(detail).unwrap();
    let costs = run_costs(&env, &detail).unwrap();
    assert!(costs.not_recorded.is_empty(), "{:?}", costs.not_recorded);
    let got: Vec<(&str, &str, Option<usize>)> =
        costs.records.iter().map(|r| (r.model.as_str(), r.task.as_str(), r.partitions)).collect();
    assert_eq!(got, vec![("stg_orders", "stg_orders", None), ("fct.events", "fct_events", Some(2))]);
    assert!(costs.records.iter().all(|r| (0.0..60.0).contains(&r.seconds)), "{:?}", costs.records);

    pool.close().await;
    let _ = std::fs::remove_file(&path);
}
