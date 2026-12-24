//! The golden guard on the duplicated wire contract.
//!
//! The planner's `freshet-embed` owns the frozen contract and guards its own half
//! with an exhaustive, no-wildcard match — adding a `BackfillReason` variant fails
//! to compile there until the contract is updated. This crate has no compiler link
//! to that, so this fixture is the guard on the dagron half: it is a byte-for-byte
//! sample of what `freshet-embed::PlanResponse` actually serializes, and it must
//! keep deserializing here.
//!
//! If this test fails, the contract moved. Fix `wire.rs` and bump
//! `WIRE_CONTRACT_VERSION` — do not edit the fixture to match the code.

use dagron_state::compile::{compile, CompileOptions, PlanEnvelope};
use dagron_state::wire::{
    PlanResponse, Reason, ReplaceStrategy, ReplaceTarget, Sql, Unit, Widening, WIRE_CONTRACT_VERSION,
};

/// Exactly the shape `freshet-embed` emits: externally-tagged, snake_case enums,
/// `next_state` present, `error` omitted.
const GOLDEN: &str = r#"{
  "models": [
    { "name": "stg_orders", "reason": "directly_changed", "unit": "full_model" },
    {
      "name": "mart_revenue",
      "reason": { "downstream": { "because_of": "stg_orders", "via_columns": ["amount", "qty"] } },
      "unit": { "partitions": ["2026-09-01", "2026-09-02"] }
    }
  ],
  "next_state": { "fingerprints": { "stg_orders": 12345, "mart_revenue": 67890 } }
}"#;

/// Captured verbatim from the real planner after seeding state and editing both
/// roots, so `mart_revenue` arrives as a genuine downstream fan-in:
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --commit   # seed
/// # edit stg_orders.sql AND dim_customer.sql
/// freshet plan --project ./models --state ./state.json --json
/// ```
///
/// This is the whole case for contract v2 in one payload: the attribution blames
/// `dim_customer` alone, while the model genuinely waits for `stg_orders` too.
const CAPTURED_V2_FAN_IN: &str = r#"{
  "models": [
    { "name": "dim_customer", "reason": "directly_changed", "unit": "full_model", "depends_on": [] },
    { "name": "stg_orders",   "reason": "directly_changed", "unit": "full_model", "depends_on": [] },
    {
      "name": "mart_revenue",
      "reason": { "downstream": { "because_of": "dim_customer", "via_columns": ["region"] } },
      "unit": "full_model",
      "depends_on": ["dim_customer", "stg_orders"]
    }
  ]
}"#;

/// Captured verbatim from the real planner, on a project that declares replace
/// strategies in `incremental.json`:
///
/// ```sh
/// freshet restate --project ./models --model events --partitions 2026-06-20 --json
/// ```
///
/// One payload holding all three v3 cases: a partition-wise strategy honoured,
/// a `merge` honoured on a key with no partition column, and a widening — the
/// `user_dim` table cannot be replaced partition-wise, so the planner escalated
/// to a full refresh and said why.
const CAPTURED_V3_WITH_A_WIDENING: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": { "partitions": ["2026-06-20"] },
      "depends_on": [],
      "replace": {
        "strategy": "insert_overwrite",
        "partition_column": "dt",
        "target": { "partitions": ["2026-06-20"] }
      }
    },
    {
      "name": "daily_rollup",
      "reason": { "downstream": { "because_of": "events", "via_columns": ["dt"] } },
      "unit": { "partitions": ["2026-06-20"] },
      "depends_on": ["events"],
      "replace": {
        "strategy": "merge",
        "unique_key": ["dt"],
        "target": { "partitions": ["2026-06-20"] }
      }
    },
    {
      "name": "user_dim",
      "reason": { "downstream": { "because_of": "events", "via_columns": ["last_seen", "user_id"] } },
      "unit": "full_model",
      "depends_on": ["events"],
      "replace": {
        "strategy": "full_refresh",
        "target": "whole",
        "widened": { "widened_because": "not_incremental", "materialization": "table" }
      }
    }
  ]
}"#;

#[test]
fn a_v3_plan_carries_what_each_rebuild_does_to_the_relation() {
    let plan: PlanResponse =
        serde_json::from_str(CAPTURED_V3_WITH_A_WIDENING).expect("real v3 output must parse");

    let events = plan.models.iter().find(|m| m.name == "events").unwrap();
    let r = events.replace.as_ref().expect("a declared model carries its op");
    assert_eq!(r.strategy, ReplaceStrategy::InsertOverwrite);
    assert_eq!(r.partition_column.as_deref(), Some("dt"));
    assert_eq!(r.target, ReplaceTarget::Partitions(vec!["2026-06-20".into()]));
    assert!(r.widened.is_none());

    // merge scopes on a key, so it needs no partition column and is not widened.
    let rollup = plan.models.iter().find(|m| m.name == "daily_rollup").unwrap();
    let r = rollup.replace.as_ref().unwrap();
    assert_eq!(r.strategy, ReplaceStrategy::Merge);
    assert_eq!(r.unique_key, ["dt"]);
    assert!(r.partition_column.is_none());
    assert!(r.widened.is_none());

    let dim = plan.models.iter().find(|m| m.name == "user_dim").unwrap();
    let r = dim.replace.as_ref().unwrap();
    assert_eq!(r.strategy, ReplaceStrategy::FullRefresh);
    assert_eq!(r.target, ReplaceTarget::Whole);
    match r.widened.as_ref().expect("a widened op must say why") {
        Widening::NotIncremental { materialization } => assert_eq!(materialization, "table"),
        other => panic!("expected not_incremental, got {other:?}"),
    }
}

#[test]
fn a_widening_explains_itself_in_one_actionable_sentence() {
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V3_WITH_A_WIDENING).unwrap();
    let dim = plan.models.iter().find(|m| m.name == "user_dim").unwrap();
    let said = dim.replace.as_ref().unwrap().widened.as_ref().unwrap().explain();
    assert!(said.contains("table"), "it should name the materialization: {said}");
    assert!(
        said.contains("no partitions to replace in place"),
        "and say what that means for the write: {said}"
    );
}

#[test]
fn a_v2_plan_reports_no_replace_and_that_is_not_an_error() {
    // The forward-compatibility direction that matters: a producer that predates
    // v3 keeps working, and its silence reads as "no replace-specific behaviour"
    // rather than as a parse failure or a guessed default.
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V2_FAN_IN).unwrap();
    assert!(plan.models.iter().all(|m| m.replace.is_none()));
    assert!(
        plan.models.iter().all(|m| m.depends_on.is_some()),
        "while its v2 half still parses as v2"
    );
}

#[test]
fn a_v2_plan_carries_edges_the_attribution_cannot_express() {
    let plan: PlanResponse =
        serde_json::from_str(CAPTURED_V2_FAN_IN).expect("real v2 planner output must parse");

    let mart = plan.models.iter().find(|m| m.name == "mart_revenue").unwrap();
    match &mart.reason {
        Reason::Downstream { because_of, .. } => assert_eq!(
            because_of, "dim_customer",
            "the attribution names ONE parent"
        ),
        other => panic!("expected downstream, got {other:?}"),
    }
    assert_eq!(
        mart.depends_on.as_deref(),
        Some(["dim_customer".to_string(), "stg_orders".to_string()].as_slice()),
        "but the model waits for BOTH — this is the gap v2 closes"
    );

    // Roots say so authoritatively, rather than being indistinguishable from v1.
    let stg = plan.models.iter().find(|m| m.name == "stg_orders").unwrap();
    assert_eq!(stg.depends_on.as_deref(), Some([].as_slice()));
}

#[test]
fn a_v2_fan_in_compiles_to_both_edges_without_a_caller_supplied_graph() {
    // The end-to-end payoff: no `graph`, no `sequential`, and the run graph is
    // still exact. Under v1 this same plan produced a single edge.
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V2_FAN_IN).unwrap();
    let spec = compile(&PlanEnvelope {
        provenance: None,
        plan,
        graph: None,
        options: CompileOptions {
            command_template: vec!["sh".into(), "-c".into(), "dbt run -s {{ model }}".into()],
            ..Default::default()
        },
    })
    .expect("must compile");

    let mart = spec.tasks.iter().find(|t| t.name == "mart_revenue").unwrap();
    assert_eq!(mart.depends_on, vec!["dim_customer", "stg_orders"]);
}

#[test]
fn a_v1_plan_still_parses_and_reports_no_edges() {
    // Backward compatibility is the reason `depends_on` is an Option: a v1 payload
    // must not look like a v2 plan whose models happen to wait for nothing.
    let plan: PlanResponse = serde_json::from_str(GOLDEN).expect("v1 payload must still parse");
    for m in &plan.models {
        assert!(m.depends_on.is_none(), "{} must report absent, not empty", m.name);
    }
}

#[test]
fn the_golden_plan_deserializes() {
    let plan: PlanResponse = serde_json::from_str(GOLDEN).expect("golden plan must parse");

    assert_eq!(plan.models.len(), 2);
    assert!(plan.error.is_none());
    assert!(plan.next_state.is_some(), "the snapshot is carried through opaquely");

    assert!(matches!(plan.models[0].reason, Reason::DirectlyChanged));
    assert!(matches!(plan.models[0].unit, Unit::FullModel));

    match &plan.models[1].reason {
        Reason::Downstream { because_of, via_columns } => {
            assert_eq!(because_of, "stg_orders");
            assert_eq!(via_columns, &["amount", "qty"]);
        }
        other => panic!("expected downstream, got {other:?}"),
    }
    match &plan.models[1].unit {
        Unit::Partitions(ps) => assert_eq!(ps, &["2026-09-01", "2026-09-02"]),
        other => panic!("expected partitions, got {other:?}"),
    }
}

#[test]
fn a_cold_plan_without_state_or_error_parses() {
    // Both optional fields are `skip_serializing_if` upstream, so a minimal plan
    // omits them entirely rather than sending nulls.
    let plan: PlanResponse =
        serde_json::from_str(r#"{"models":[{"name":"a","reason":"directly_changed","unit":"full_model"}]}"#)
            .expect("a plan with no state and no error must parse");
    assert_eq!(plan.models.len(), 1);
    assert!(plan.next_state.is_none());
}

#[test]
fn an_empty_plan_parses_as_success_not_failure() {
    let plan: PlanResponse = serde_json::from_str(r#"{"models":[]}"#).unwrap();
    assert!(plan.models.is_empty());
    assert!(plan.error.is_none());
}

#[test]
fn the_golden_plan_compiles_end_to_end() {
    let plan: PlanResponse = serde_json::from_str(GOLDEN).unwrap();
    let envelope = PlanEnvelope {
        provenance: None,
        plan,
        graph: None,
        options: CompileOptions {
            command_template: vec!["sh".into(), "-c".into(), "dbt run -s {{ model }}".into()],
            ..Default::default()
        },
    };

    let spec = compile(&envelope).unwrap();
    assert_eq!(spec.tasks.len(), 2);
    assert_eq!(spec.tasks[1].depends_on, vec!["stg_orders"]);
    assert!(spec.to_yaml().unwrap().contains("mart_revenue"));
}

#[test]
fn the_contract_version_is_stamped() {
    assert_eq!(WIRE_CONTRACT_VERSION, "planner-embed/12");
}

/// Captured verbatim from the real planner, not hand-written:
///
/// ```sh
/// planner plan --project ./models --state ./state.json --commit   # seed state
/// # edit stg_orders.sql
/// planner plan --project ./models --state ./state.json --json
/// ```
///
/// A hand-written fixture only proves this crate agrees with itself. This one
/// proves it agrees with the planner's `freshet-cli` as actually built.
const CAPTURED_FROM_PLANNER_CLI: &str = r#"{
  "models": [
    {
      "name": "stg_orders",
      "reason": "directly_changed",
      "unit": "full_model"
    },
    {
      "name": "mart_revenue",
      "reason": {
        "downstream": {
          "because_of": "stg_orders",
          "via_columns": [
            "amount",
            "order_id"
          ]
        }
      },
      "unit": "full_model"
    }
  ]
}"#;

#[test]
fn real_planner_output_compiles_into_a_run_graph() {
    let plan: PlanResponse =
        serde_json::from_str(CAPTURED_FROM_PLANNER_CLI).expect("real planner output must parse");

    let spec = compile(&PlanEnvelope {
        provenance: None,
        plan,
        graph: None,
        options: CompileOptions {
            command_template: vec!["sh".into(), "-c".into(), "dbt run -s {{ model }}".into()],
            ..Default::default()
        },
    })
    .expect("real planner output must compile");

    assert_eq!(spec.tasks.len(), 2);
    assert_eq!(spec.tasks[0].name, "stg_orders");
    // The planner's column-level attribution became a real dependency edge.
    assert_eq!(spec.tasks[1].depends_on, vec!["stg_orders"]);
    assert_eq!(spec.tasks[1].input.as_ref().unwrap()["via_columns"][0], "amount");
}

// ---------------------------------------------------------------- contract v4 --

/// Captured verbatim from the real planner, a restatement rendered for Postgres:
///
/// ```sh
/// freshet restate --project ./models --model events --partitions 2026-06-20 \
///   --sql postgres --json
/// ```
///
/// `events` declares `insert_overwrite` on a date-typed `dt`; `daily` is a table
/// downstream of it. Every row-level Postgres write is one statement.
const CAPTURED_V4_RESTATEMENT: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": {
        "partitions": [
          "2026-06-20"
        ]
      },
      "depends_on": [],
      "replace": {
        "strategy": "insert_overwrite",
        "partition_column": "dt",
        "target": {
          "partitions": [
            "2026-06-20"
          ]
        }
      },
      "sql": {
        "dialect": "postgres",
        "statements": [
          "WITH freshet_deleted AS (\n  DELETE FROM events WHERE dt IN (DATE '2026-06-20')\n)\nINSERT INTO events (dt, user_id, n)\nSELECT dt, user_id, n FROM (\nselect dt, user_id, n from raw_events\n) AS freshet_model\nWHERE freshet_model.dt IN (DATE '2026-06-20')"
        ],
        "atomic": true
      }
    },
    {
      "name": "daily",
      "reason": {
        "downstream": {
          "because_of": "events",
          "via_columns": [
            "dt",
            "total"
          ]
        }
      },
      "unit": "full_model",
      "depends_on": [
        "events"
      ],
      "sql": {
        "dialect": "postgres",
        "statements": [
          "WITH freshet_deleted AS (\n  DELETE FROM daily\n)\nINSERT INTO daily (dt, total)\nSELECT dt, total FROM (\nselect dt, sum(n) as total from events group by dt\n) AS freshet_model"
        ],
        "atomic": true
      }
    }
  ]
}"#;

/// Captured verbatim from the real planner: a cold code-change plan for Postgres, in
/// which both models are new and so are created — each a four-statement sequence.
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --sql postgres --json
/// ```
const CAPTURED_V4_COLD_PLAN: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [],
      "replace": {
        "strategy": "full_refresh",
        "target": "whole",
        "widened": {
          "widened_because": "whole_model_in_plan"
        }
      },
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
  ]
}"#;

/// Captured verbatim from the real planner at contract v6: the same project as
/// [`CAPTURED_V4_COLD_PLAN`], planned with no state file, now saying it is cold.
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --sql postgres --json
/// ```
const CAPTURED_V6_COLD_PLAN: &str = r#"{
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

/// Captured verbatim from the real planner at contract v7: the same project, with one
/// run of `events` recorded at 40 seconds, so the effort map `submit` sends carries
/// `cost.measured`.
///
/// ```sh
/// freshet cost record --project ./models --model events --value 40 --unit seconds
/// freshet submit --project ./models --state ./state.json --dry-run --no-graph   # its `plan`
/// ```
const CAPTURED_V7_MEASURED_PLAN: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": []
    },
    {
      "name": "daily",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [
        "events"
      ]
    }
  ],
  "cost": {
    "total_millicu": 2000,
    "per_model": [
      {
        "model": "events",
        "millicu": 1000,
        "basis": "table_full"
      },
      {
        "model": "daily",
        "millicu": 1000,
        "basis": "table_full"
      }
    ],
    "unpruned_millicu": 2000,
    "measured": {
      "unit": "seconds",
      "total": 80.0,
      "measured": 40.0,
      "per_cu": 40.0,
      "unpruned": 80.0,
      "avoided": 0.0,
      "per_model": [
        {
          "model": "events",
          "value": 40.0,
          "source": "measured"
        },
        {
          "model": "daily",
          "value": 40.0,
          "source": "extrapolated"
        }
      ]
    }
  },
  "cold": true
}"#;

/// Captured verbatim from the real planner at contract v8: `daily` reads `eventz`, one
/// edit from `events`, so it is planned as external, loses its edge, and the plan
/// warns of it.
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --json
/// ```
const CAPTURED_V8_WARNED_PLAN: &str = r#"{
  "models": [
    {
      "name": "daily",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": []
    },
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": []
    }
  ],
  "cold": true,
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

/// Captured verbatim from the real planner at contract v11 (the same bytes as
/// `freshet_plan`'s `captured_v11_owed_replan.json`): a restatement of `events` for
/// 2026-06-20 was recorded and never settled, so the next plan owes `events` that day
/// and `rolling`, which reads a two-day window of it, that day and the next. Each model
/// carries `changed_columns` and `owed`.
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --json
/// ```
const CAPTURED_V11_OWED_REPLAN: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": {
        "partitions": [
          "2026-06-20"
        ]
      },
      "depends_on": [],
      "changed_columns": [
        "dt",
        "n"
      ],
      "owed": true
    },
    {
      "name": "rolling",
      "reason": {
        "downstream": {
          "because_of": "events",
          "via_columns": [
            "dt",
            "n"
          ]
        }
      },
      "unit": {
        "partitions": [
          "2026-06-20",
          "2026-06-21"
        ]
      },
      "depends_on": [
        "events"
      ],
      "changed_columns": [
        "dt",
        "n"
      ],
      "owed": true
    }
  ]
}"#;

/// Captured verbatim from the real planner at contract v12 (the same bytes as
/// `freshet_plan`'s `captured_v12_unknown_function.json`): `tags` calls
/// `explode_tags`, the project's own function, which nothing declared, so the plan
/// warns of it. The warning writes `table` and `candidates` empty, as v8's readers
/// require them.
///
/// ```sh
/// freshet plan --project ./models --state ./state.json --json
/// ```
const CAPTURED_V12_UNKNOWN_FUNCTION: &str = r#"{
  "models": [
    {
      "name": "events",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [],
      "changed_columns": [
        "id",
        "tags"
      ]
    },
    {
      "name": "tags",
      "reason": "directly_changed",
      "unit": "full_model",
      "depends_on": [
        "events"
      ],
      "changed_columns": [
        "id",
        "tag"
      ]
    }
  ],
  "cold": true,
  "warnings": [
    {
      "code": "unknown_function",
      "message": "model `tags` calls `explode_tags` in a select list, a function Freshet does not know, and reads it as returning one value. If it returns rows, declare it in set_returning_functions, or the plan can leave out a model whose rows it changes; if it returns one value, declare it in scalar_functions.",
      "model": "tags",
      "table": "",
      "candidates": [],
      "function": "explode_tags"
    }
  ]
}"#;

#[test]
fn a_v12_unknown_function_warning_is_read_held_and_explained() {
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V12_UNKNOWN_FUNCTION).expect("v12 parses");
    let [w] = plan.warnings.as_slice() else { panic!("one warning: {:?}", plan.warnings) };
    assert_eq!(
        (w.code.as_str(), w.model.as_str(), w.function.as_str()),
        ("unknown_function", "tags", "explode_tags")
    );
    assert!(w.table.is_empty() && w.candidates.is_empty(), "{w:?}");
    assert!(w.sentence().contains("declare it in set_returning_functions"), "{}", w.sentence());
    // Written back with the function, and without the empty fields of the other kind.
    let back = serde_json::to_value(w).unwrap();
    assert_eq!(back["function"], "explode_tags");
    assert!(back.get("table").is_none() && back.get("candidates").is_none(), "{back}");
    // A v8 warning has no function, and writes none.
    let v8: PlanResponse = serde_json::from_str(CAPTURED_V8_WARNED_PLAN).unwrap();
    assert!(serde_json::to_value(&v8.warnings[0]).unwrap().get("function").is_none());
}

#[test]
fn a_v11_plan_compiles_as_a_v10_one_did() {
    // This crate does not mirror `changed_columns` or `owed`: the plan parses, and the
    // run it compiles is the one the same plan without them gives.
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V11_OWED_REPLAN).expect("v11 parses");
    assert_eq!(plan.models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["events", "rolling"]);
    let mut older: serde_json::Value = serde_json::from_str(CAPTURED_V11_OWED_REPLAN).unwrap();
    for m in older["models"].as_array_mut().unwrap() {
        let m = m.as_object_mut().unwrap();
        assert!(m.remove("changed_columns").is_some() && m.remove("owed").is_some(), "{m:?}");
    }
    let older: PlanResponse = serde_json::from_value(older).expect("the same plan at v10 parses");
    let run = |plan: PlanResponse| {
        let spec = compile(&PlanEnvelope {
            provenance: None,
            plan,
            graph: None,
            options: CompileOptions {
                command_template: vec!["run".into(), "{{ model }}".into()],
                ..Default::default()
            },
        })
        .expect("compiles");
        serde_json::to_value(&spec).unwrap()
    };
    let spec = run(plan);
    assert_eq!(spec, run(older), "the v11 fields change nothing this crate runs");
    assert_eq!(spec["tasks"][1]["depends_on"], serde_json::json!(["events"]));
}

#[test]
fn a_v8_plan_carries_the_planners_warnings_and_compiles_as_a_v7_one_did() {
    // The warning is read, field for field, and written back as it came: the
    // explanation's JSON carries it. (The envelope keeps the planner's own bytes:
    // `envelope` embeds the plan as it read it, so nothing here re-serializes them.)
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V8_WARNED_PLAN).expect("v8 parses");
    assert!(plan.cold);
    let [w] = plan.warnings.as_slice() else { panic!("one warning: {:?}", plan.warnings) };
    assert_eq!(
        (w.code.as_str(), w.model.as_str(), w.table.as_str(), w.candidates.as_slice()),
        ("undeclared_table", "daily", "eventz", ["events".to_string()].as_slice())
    );
    assert!(w.message.starts_with("model `daily` reads `eventz`"), "{}", w.message);
    let raw: serde_json::Value = serde_json::from_str(CAPTURED_V8_WARNED_PLAN).unwrap();
    assert_eq!(serde_json::to_value(&plan).unwrap()["warnings"], raw["warnings"]);

    // The run compiled is the one a v7 plan of the same project gives, edges and all.
    assert_eq!(plan.models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["daily", "events"]);
    let spec = compile(&PlanEnvelope {
        provenance: None,
        plan,
        graph: None,
        options: CompileOptions { command_template: vec!["run".into(), "{{ model }}".into()], ..Default::default() },
    })
    .expect("a v8 plan compiles");
    assert!(spec.tasks.iter().all(|t| t.depends_on.is_empty()), "the hazard the warning names: no edge");
}

#[test]
fn a_plan_without_warnings_is_written_back_without_the_key() {
    // What a v7 reader wrote, byte for byte: an envelope made before v8 still matches.
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V7_MEASURED_PLAN).expect("v7 parses");
    assert!(plan.warnings.is_empty());
    assert!(serde_json::to_value(&plan).unwrap().get("warnings").is_none());
}

#[test]
fn a_v7_plan_priced_from_measured_runs_compiles_as_a_v6_one_did() {
    // This crate does not mirror `cost`, measured or not: the plan it reads, and the
    // run it compiles, are the ones a v6 plan of the same project gives.
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V7_MEASURED_PLAN).expect("v7 parses");
    assert!(plan.cold);
    assert_eq!(plan.models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), ["events", "daily"]);
    let spec = compile(&PlanEnvelope {
        provenance: None,
        plan,
        graph: None,
        options: CompileOptions { command_template: vec!["run".into(), "{{ model }}".into()], ..Default::default() },
    })
    .expect("a v7 plan compiles");
    assert_eq!(spec.tasks[1].depends_on, vec!["events"]);
}

#[test]
fn a_v6_plan_says_when_it_was_made_with_no_state() {
    let cold: PlanResponse = serde_json::from_str(CAPTURED_V6_COLD_PLAN).expect("v6 parses");
    assert!(cold.cold, "the planner said so");
    assert_eq!(cold.models.len(), 2);
    // A plan from before v6, and a warm one, carry no key: both read as not cold.
    let older: PlanResponse = serde_json::from_str(CAPTURED_V4_COLD_PLAN).unwrap();
    assert!(!older.cold);
    // And the key round-trips only when true, as the planner writes it.
    let again = serde_json::to_value(&cold).unwrap();
    assert_eq!(again["cold"], true);
    assert!(serde_json::to_value(&older).unwrap().get("cold").is_none());
}

#[test]
fn a_v4_plan_carries_the_statements_that_perform_each_rebuild() {
    let plan: PlanResponse = serde_json::from_str(CAPTURED_V4_RESTATEMENT).expect("v4 parses");
    let events = plan.models[0].sql.as_ref().expect("rendered");
    assert_eq!(events.dialect, "postgres");
    assert!(events.atomic);
    assert_eq!(events.statements.len(), 1);
    assert!(events.statements[0].contains("DELETE FROM events WHERE dt IN (DATE '2026-06-20')"));
    assert_eq!(events.script(), events.statements[0], "one statement is passed through untouched");

    let cold: PlanResponse = serde_json::from_str(CAPTURED_V4_COLD_PLAN).expect("v4 parses");
    let sql: &Sql = cold.models[0].sql.as_ref().unwrap();
    assert_eq!(sql.statements.first().map(String::as_str), Some("BEGIN"));
    assert_eq!(
        sql.script(),
        "BEGIN;\nDROP TABLE IF EXISTS events;\nCREATE TABLE events AS\nselect dt, user_id, n from raw_events;\nCOMMIT;",
        "several statements join into one script, each terminated"
    );
}

#[test]
fn a_v4_plan_compiles_into_dagron_step_sql_tasks() {
    // The recipe the README documents: the statements travel in an env var, never
    // through a shell command line.
    let envelope = PlanEnvelope {
        provenance: None,
        plan: serde_json::from_str(CAPTURED_V4_COLD_PLAN).unwrap(),
        graph: None,
        options: CompileOptions {
            command_template: vec!["dagron-step-sql".into()],
            env: [
                ("SQL_ENGINE", "postgres"),
                ("SQL_DSN", "postgres://planner@warehouse/analytics"),
                ("SQL_MODE", "script"),
                ("SQL_STATEMENT", "{{ sql }}"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
            ..Default::default()
        },
    };
    let spec = compile(&envelope).expect("compiles");
    assert_eq!(spec.tasks.len(), 2);
    let events = &spec.tasks[0];
    assert!(events.env_value("SQL_STATEMENT").unwrap().starts_with("BEGIN;\nDROP TABLE IF EXISTS events;"), "{:?}", events.env);
    assert_eq!(events.env_value("SQL_MODE").unwrap(), "script", "constant env is untouched");
    assert_eq!(spec.tasks[1].depends_on, vec!["events"], "and the plan's own edges still order it");
    assert_eq!(events.input.as_ref().unwrap()["sql_statements"].as_array().unwrap().len(), 4);
}
