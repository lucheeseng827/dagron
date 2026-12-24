//! `costs`: a finished rebuild read back into the runs `freshet cost record`
//! keeps. What dagron's own run detail looks like, written by a real claim and
//! a real end, is `dagron_compat.rs`'s; these hold the rules.

use dagron_state::compile::{compile, plan_task_names, CompileOptions, PlanEnvelope};
use dagron_state::costs::{run_costs, CostsError, NotRecorded, Record, RunDetail, UNIT};
use dagron_state::wire::{PlanModel, PlanResponse, Reason, Unit};
use serde_json::json;

fn model(name: &str, unit: Unit) -> PlanModel {
    PlanModel { name: name.into(), reason: Reason::DirectlyChanged, unit, depends_on: None, replace: None, sql: None }
}

fn envelope(models: Vec<PlanModel>) -> PlanEnvelope {
    PlanEnvelope {
        provenance: None,
        plan: PlanResponse { models, ..Default::default() },
        graph: None,
        options: CompileOptions {
            command_template: vec!["sh".into(), "-c".into(), "dbt run --select {{ model }}".into()],
            ..Default::default()
        },
    }
}

fn partitions(ps: &[&str]) -> Unit {
    Unit::Partitions(ps.iter().map(|p| p.to_string()).collect())
}

/// A run's detail as `GET /api/runs/{id}` gives it, with only the fields read,
/// and one that is not, as the real one has many.
fn run(status: &str, tasks: serde_json::Value) -> RunDetail {
    serde_json::from_value(json!({ "id": "r-1", "status": status, "tasks": tasks })).unwrap()
}

fn task(name: &str, status: &str, started: Option<&str>, finished: Option<&str>) -> serde_json::Value {
    json!({ "id": format!("t-{name}"), "name": name, "status": status,
            "started_at": started, "finished_at": finished, "cache_hit": false })
}

const T0: &str = "2026-12-01T10:00:00+00:00";

#[test]
fn each_model_a_rebuild_succeeded_at_is_a_run_in_seconds() {
    let env = envelope(vec![
        model("stg.orders", Unit::FullModel),
        model("fct_events", partitions(&["2026-09-01", "2026-09-02"])),
    ]);
    let detail = run(
        "succeeded",
        json!([
            // The task is named for the model as `compile` names it.
            task("stg_orders", "succeeded", Some(T0), Some("2026-12-01T10:00:12.5+00:00")),
            // Another host's offset is the same instant.
            task("fct_events", "succeeded", Some("2026-12-01T11:00:00+01:00"), Some("2026-12-01T10:00:30Z")),
        ]),
    );
    let costs = run_costs(&env, &detail).unwrap();
    assert_eq!(costs.unit, UNIT);
    assert_eq!(
        costs.records,
        vec![
            Record { model: "stg.orders".into(), task: "stg_orders".into(), seconds: 12.5, partitions: None },
            Record { model: "fct_events".into(), task: "fct_events".into(), seconds: 30.0, partitions: Some(2) },
        ]
    );
    assert!(costs.not_recorded.is_empty());
    // What a script pipes into `freshet cost record`: a whole rebuild has no
    // partitions to name.
    let printed = serde_json::to_value(&costs).unwrap();
    assert_eq!(printed["records"][0], json!({"model": "stg.orders", "task": "stg_orders", "seconds": 12.5}));
    assert_eq!(printed["records"][1]["partitions"], 2);
}

/// A model whose task did not run, or ran nothing, is not a run of it; each is
/// said, and the rest are still recorded.
#[test]
fn a_task_that_ran_nothing_is_not_a_run() {
    let env = envelope(vec![
        model("a", Unit::FullModel),
        model("cached", Unit::FullModel),
        model("skipped", Unit::FullModel),
        model("unstamped", Unit::FullModel),
        model("none", partitions(&[])),
        model("skewed", Unit::FullModel),
    ]);
    let mut cached = task("cached", "succeeded", Some(T0), Some(T0));
    cached["cache_hit"] = json!(true);
    let detail = run(
        "succeeded",
        json!([
            task("a", "succeeded", Some(T0), Some("2026-12-01T10:01:00+00:00")),
            cached,
            task("skipped", "skipped", None, Some(T0)),
            // A dagron older than `started_at`: the field is not there at all.
            json!({ "name": "unstamped", "status": "succeeded", "finished_at": T0 }),
            task("none", "succeeded", Some(T0), Some(T0)),
            task("skewed", "succeeded", Some(T0), Some("2026-12-01T09:59:59+00:00")),
        ]),
    );
    let costs = run_costs(&env, &detail).unwrap();
    assert_eq!(
        costs.records,
        vec![Record { model: "a".into(), task: "a".into(), seconds: 60.0, partitions: None }]
    );
    let why: Vec<(&str, &str)> = costs.not_recorded.iter().map(|n| (n.model.as_str(), n.why.as_str())).collect();
    assert_eq!(
        why,
        vec![
            ("cached", "it was a cache hit: nothing ran"),
            ("skipped", "it is skipped, not succeeded"),
            ("unstamped", "the run does not say when it began and ended"),
            ("none", "it rebuilt no partitions"),
            ("skewed", "it ended before it began: the engine's clocks disagree"),
        ]
    );
    assert_eq!(
        costs.not_recorded[0],
        NotRecorded { model: "cached".into(), task: "cached".into(), why: "it was a cache hit: nothing ran".into() }
    );
}

/// Two models whose names sanitize alike are told apart as `compile` tells
/// them apart, so each is recorded with its own task's time.
#[test]
fn models_are_read_by_the_task_names_compile_gives_them() {
    let env = envelope(vec![model("a.b", Unit::FullModel), model("a_b", Unit::FullModel)]);
    let spec = compile(&env).unwrap();
    let compiled: Vec<String> = spec.tasks.iter().map(|t| t.name.clone()).collect();
    assert_eq!(plan_task_names(&env.plan.models), compiled);
    assert_eq!(compiled, ["a_b", "a_b_2"]);

    let detail = run(
        "succeeded",
        json!([
            task("a_b_2", "succeeded", Some(T0), Some("2026-12-01T10:00:02+00:00")),
            task("a_b", "succeeded", Some(T0), Some("2026-12-01T10:00:01+00:00")),
        ]),
    );
    let records = run_costs(&env, &detail).unwrap().records;
    let got: Vec<(&str, f64)> = records.iter().map(|r| (r.model.as_str(), r.seconds)).collect();
    assert_eq!(got, vec![("a.b", 1.0), ("a_b", 2.0)], "in plan order, each its own task's");
}

#[test]
fn a_run_that_has_not_succeeded_is_refused() {
    let env = envelope(vec![model("a", Unit::FullModel)]);
    for status in ["running", "failed", "cancelled"] {
        let detail = run(status, json!([task("a", "succeeded", Some(T0), Some(T0))]));
        let err = run_costs(&env, &detail).unwrap_err();
        assert_eq!(err, CostsError::NotSucceeded { status: status.into() });
        assert!(err.to_string().contains("recorded once it has succeeded"), "{err}");
    }
}

#[test]
fn another_plans_run_is_refused() {
    let env = envelope(vec![model("a", Unit::FullModel), model("b", Unit::FullModel)]);
    let detail = run(
        "succeeded",
        json!([task("a", "succeeded", Some(T0), Some(T0)), task("c", "succeeded", Some(T0), Some(T0))]),
    );
    let err = run_costs(&env, &detail).unwrap_err();
    assert_eq!(err, CostsError::NotThisRun { missing: vec!["b".into()], extra: vec!["c".into()] });
    assert_eq!(
        err.to_string(),
        "the run is not this envelope's rebuild: it has no task for b; the envelope has no model for its task c"
    );
}

#[test]
fn an_envelope_with_no_rebuild_is_refused() {
    let detail = run("succeeded", json!([]));
    assert!(matches!(run_costs(&envelope(vec![]), &detail), Err(CostsError::NoRebuild(_))));
}

#[test]
fn a_time_that_is_not_rfc_3339_is_refused() {
    let env = envelope(vec![model("a", Unit::FullModel)]);
    let detail = run("succeeded", json!([task("a", "succeeded", Some("yesterday"), Some(T0))]));
    assert_eq!(
        run_costs(&env, &detail).unwrap_err(),
        CostsError::BadTime { task: "a".into(), value: "yesterday".into() }
    );
}
