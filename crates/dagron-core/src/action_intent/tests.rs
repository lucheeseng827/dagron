use super::*;

const MIGRATION: &str = include_str!("../../migrations_pg/129_action_intents.sql");
/// Where the state CHECK is now: 131 put it back with `recovering`.
const STATES_MIGRATION: &str = include_str!("../../migrations_pg/131_action_sweeper.sql");
const RECOVERY_MIGRATION: &str = include_str!("../../migrations_pg/132_action_recovery.sql");

#[test]
fn every_state_reads_back_as_written() {
    for s in IntentState::ALL {
        assert_eq!(IntentState::parse(s.as_str()), Some(*s));
        assert_eq!(serde_json::to_value(s).unwrap(), json!(s.as_str()));
    }
    assert_eq!(
        IntentState::parse("Proposed"),
        None,
        "as written, not in any case"
    );
    assert_eq!(IntentState::parse(""), None);
}

/// The moves only go forward: none to itself, none back to `proposed`,
/// none out of a final state, every state reached from `proposed`, and
/// every state that is not final reaches one.
#[test]
fn an_intent_only_moves_forward() {
    use std::collections::BTreeSet;
    for s in IntentState::ALL {
        assert!(!s.may_move_to(*s), "{s} to itself");
        assert!(
            !s.may_move_to(IntentState::Proposed),
            "{s} back to proposed"
        );
    }
    // `ALL` is in the order an intent goes: every move is to a state after
    // its own, so no move, between any two states, goes back.
    let rank = |s: IntentState| IntentState::ALL.iter().position(|t| *t == s).unwrap();
    for s in IntentState::ALL {
        for n in s.next() {
            assert!(rank(*s) < rank(*n), "{s} to {n} goes back");
        }
    }
    let finals: BTreeSet<&str> = IntentState::ALL
        .iter()
        .filter(|s| s.is_final())
        .map(|s| s.as_str())
        .collect();
    assert_eq!(
        finals,
        BTreeSet::from([
            "denied",
            "rejected",
            "approval_timeout",
            "succeeded",
            "rolled_back",
            "rollback_failed",
            "refused",
            "withdrawn"
        ])
    );
    // Reached from `proposed`.
    let mut seen = BTreeSet::from([IntentState::Proposed.as_str()]);
    let mut todo = vec![IntentState::Proposed];
    while let Some(s) = todo.pop() {
        for n in s.next() {
            if seen.insert(n.as_str()) {
                todo.push(*n);
            }
        }
    }
    assert_eq!(seen.len(), IntentState::ALL.len());
    // Once it is verifying, the change is made: it is not refused, it is
    // undone or not.
    assert!(!IntentState::Verifying.may_move_to(IntentState::Refused));
    assert!(IntentState::Proposed.may_move_to(IntentState::Refused));
    assert!(
        !IntentState::Proposed.may_move_to(IntentState::Applying),
        "no apply unplanned"
    );
    assert!(
        !IntentState::Planned.may_move_to(IntentState::Applying),
        "no apply undecided"
    );
}

/// The table holds a state to the ones this module knows, and a decision
/// to its three: the migration's CHECKs name each, and nothing else.
#[test]
fn the_table_knows_the_states_the_code_does() {
    let check = STATES_MIGRATION
        .split("action_intents_state_known CHECK (state IN (")
        .nth(1)
        .and_then(|rest| rest.split("))").next())
        .expect("the state CHECK");
    let listed: Vec<String> = check
        .split(',')
        .map(|s| s.trim().trim_matches('\'').to_string())
        .collect();
    let known: Vec<String> = IntentState::ALL
        .iter()
        .map(|s| s.as_str().to_string())
        .collect();
    assert_eq!(listed, known);
    let check = MIGRATION
        .split("action_decisions_decision_known CHECK (decision IN (")
        .nth(1)
        .and_then(|rest| rest.split("))").next())
        .expect("the decision CHECK");
    let listed: Vec<&str> = check
        .split(',')
        .map(|s| s.trim().trim_matches('\''))
        .collect();
    assert_eq!(listed, ["allow", "approve", "deny"]);
    for d in [Decision::Allow, Decision::Approve, Decision::Deny] {
        assert!(listed.contains(&d.as_str()));
    }
}

#[test]
fn a_decision_moves_the_intent_on_or_ends_it() {
    assert_eq!(Decision::Deny.state(), IntentState::Denied);
    assert_eq!(Decision::Allow.state(), IntentState::AwaitingExecute);
    assert_eq!(Decision::Approve.state(), IntentState::AwaitingExecute);
    for d in [Decision::Allow, Decision::Approve, Decision::Deny] {
        assert!(IntentState::Planned.may_move_to(d.state()));
    }
}

/// Until the policy is built, every plan asks a human, whatever its
/// numbers; the limits it passes are kept as reasons.
#[test]
fn the_interim_policy_asks_a_human_of_every_plan() {
    let approval = crate::action::ApprovalSpec {
        approvers: vec!["group:sre-oncall".to_string()],
        timeout: "15m".to_string(),
    };
    let none = interim_decision(&[], &approval).unwrap();
    assert_eq!(none.decision, Decision::Approve);
    assert_eq!(none.approvers, ["group:sre-oncall"]);
    assert_eq!(none.approval_timeout_secs, Some(900));
    assert_eq!(
        none.reasons,
        [json!({
            "code": "policy_interim",
            "detail": "every plan asks a human until the action policy is built",
        })]
    );
    assert_eq!(none.policy, "interim-1");
    assert_eq!(
        none.policy_digest,
        dagron_crypto::bundle::sha256_hex(INTERIM_POLICY.as_bytes())
    );
    assert_eq!(none.policy_digest.len(), 64);

    let over = interim_decision(&["max_delta_ratio".to_string()], &approval).unwrap();
    assert_eq!(over.decision, Decision::Approve);
    assert_eq!(
        over.reasons[1],
        json!({ "code": "limit_exceeded", "limit": "max_delta_ratio" })
    );
}

fn inputs() -> BTreeMap<String, String> {
    [
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("replicas", "6"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect()
}

fn plan(intent: &str, class: &str, inputs: &BTreeMap<String, String>) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": PLAN_SCHEMA,
        "class": class,
        "target": "k8s:shop/Deployment/web",
        "intent": intent,
        "inputs": inputs,
        "change": { "replicas": 6 },
        "exceeds": ["max_delta_ratio"],
        "planned_at": "2026-12-12T00:00:00Z",
    }))
    .unwrap()
}

/// A plan is taken only where it is this intent's: made for it, of its
/// class, with exactly its inputs. Its digest is of its bytes.
#[test]
fn a_plan_is_taken_only_as_its_own_intent_s() {
    let bytes = plan("int-1", "k8s.scale", &inputs());
    let taken = take_plan(bytes.clone(), "int-1", "k8s.scale", TARGET, &inputs()).unwrap();
    assert_eq!(taken.digest, dagron_crypto::bundle::sha256_hex(&bytes));
    assert_eq!(taken.exceeds, ["max_delta_ratio"]);

    let mismatch = |bytes: &[u8]| {
        take_plan(bytes.to_vec(), "int-1", "k8s.scale", TARGET, &inputs()).unwrap_err()
    };
    assert_eq!(
        mismatch(&plan("int-2", "k8s.scale", &inputs())).code,
        refusal::PLAN_MISMATCH
    );
    assert_eq!(
        mismatch(&plan("int-1", "k8s.restart", &inputs())).code,
        refusal::PLAN_MISMATCH
    );
    let mut other = inputs();
    other.insert("replicas".to_string(), "7".to_string());
    assert_eq!(
        mismatch(&plan("int-1", "k8s.scale", &other)).code,
        refusal::PLAN_MISMATCH
    );
    let mut fewer = inputs();
    fewer.remove("kind");
    assert_eq!(
        mismatch(&plan("int-1", "k8s.scale", &fewer)).code,
        refusal::PLAN_MISMATCH
    );
    assert_eq!(mismatch(b"not json").code, refusal::PLAN_MISMATCH);
    let mut v: Value = serde_json::from_slice(&bytes).unwrap();
    v["schema"] = json!("dagron.action.plan/v0");
    assert_eq!(
        mismatch(&serde_json::to_vec(&v).unwrap()).code,
        refusal::PLAN_MISMATCH
    );
    let big = vec![b' '; PLAN_MAX_BYTES + 1];
    assert_eq!(mismatch(&big).code, refusal::PLAN_UNREADABLE);
    // The cap is the decision's: 1 MiB, past which a plan is not kept.
    assert_eq!(PLAN_MAX_BYTES, DECISION_PLAN_MAX_BYTES);
    assert_eq!(DECISION_PLAN_MAX_BYTES, 1024 * 1024);
    // At the cap, a plan is taken (JSON's trailing blanks pad it there); one
    // byte past it is not.
    let mut at_cap = bytes.clone();
    at_cap.resize(DECISION_PLAN_MAX_BYTES, b' ');
    assert!(take_plan(at_cap.clone(), "int-1", "k8s.scale", TARGET, &inputs()).is_ok());
    at_cap.push(b' ');
    assert_eq!(mismatch(&at_cap).code, refusal::PLAN_UNREADABLE);
}

/// A plan run that did not succeed is refused as the precondition that
/// failed, where its checks say which, else as the run's failure.
#[test]
fn a_failed_plan_run_names_its_precondition_or_its_tasks() {
    let checks = json!({
        "passed": false,
        "checks": [
            { "name": "object_exists", "ok": true, "detail": "" },
            { "name": "hpa_absent_or_within", "ok": false, "detail": "HPA web holds 2..4" },
        ],
    })
    .to_string();
    let r = plan_run_failed(
        "failed",
        Some(checks.as_bytes()),
        &["preconditions".to_string()],
    );
    assert_eq!(r.code, refusal::PRECONDITION_FAILED);
    assert_eq!(r.detail["precondition"], "hpa_absent_or_within");
    assert!(r.message.contains("HPA web holds 2..4"), "{r}");

    let passed = json!({ "passed": true, "checks": [] }).to_string();
    let r = plan_run_failed("failed", Some(passed.as_bytes()), &["plan".to_string()]);
    assert_eq!(r.code, refusal::PLAN_FAILED);
    assert_eq!(r.detail["failed_tasks"], json!(["plan"]));
    let r = plan_run_failed("cancelled", None, &[]);
    assert_eq!(r.code, refusal::PLAN_FAILED);
    assert_eq!(r.message, "the plan run ended cancelled");
    let r = plan_run_failed("failed", Some(b"garbage"), &[]);
    assert_eq!(
        r.code,
        refusal::PLAN_FAILED,
        "checks it cannot read name nothing"
    );
}

#[test]
fn a_plan_s_time_is_read_strictly() {
    assert_eq!(plan_ttl_secs(None).unwrap(), DEFAULT_PLAN_TTL_SECS);
    assert_eq!(plan_ttl_secs(Some("120")).unwrap(), 120);
    assert_eq!(plan_ttl_secs(Some(" 600 ")).unwrap(), 600);
    assert_eq!(
        plan_ttl_secs(Some("  ")).unwrap(),
        DEFAULT_PLAN_TTL_SECS,
        "empty is unset"
    );
    for bad in ["abc", "59", "86401", "-1", "1.5", "10m"] {
        assert!(plan_ttl_secs(Some(bad)).is_err(), "{bad:?}");
    }
}

#[test]
fn an_event_names_its_intent_and_what_changed() {
    let subject = Subject {
        intent_id: "int-1",
        workflow: "k8s-scale",
        class: "k8s.scale",
        target: "k8s:shop/Deployment/web",
        plan_run: "run-1",
    };
    let p: Value = serde_json::from_str(&event_payload(
        subject,
        IntentState::Refused,
        "2026-12-12T00:00:00Z",
        json!({ "refusal": { "code": "plan_failed" } }),
    ))
    .unwrap();
    assert_eq!(p["intent_id"], "int-1");
    assert_eq!(p["state"], "refused");
    assert_eq!(p["plan_run"], "run-1");
    assert_eq!(p["refusal"]["code"], "plan_failed");
}

#[test]
fn a_refusal_serialises_its_code_and_detail() {
    let r = Refusal::new(refusal::PLAN_FAILED, "x");
    assert_eq!(
        serde_json::to_value(&r).unwrap(),
        json!({ "code": "plan_failed", "message": "x" })
    );
    let r = r.with_detail(json!({ "a": 1 }));
    assert_eq!(
        serde_json::to_value(&r).unwrap()["detail"],
        json!({ "a": 1 })
    );
    assert_eq!(r.to_string(), "plan_failed: x");
}

/// The plan this reads is the one `dagron-step-kube` writes: its schema,
/// its task and file, and the preconditions' answers beside it.
#[test]
fn the_plan_is_read_as_the_step_writes_it() {
    let docs = include_str!("../../../dagron-step-kube/src/docs.rs");
    assert!(docs.contains(&format!("pub const PLAN_SCHEMA: &str = \"{PLAN_SCHEMA}\";")));
    assert!(docs.contains(&format!("pub const PLAN: &str = \"{PLAN_FILE}\";")));
    assert!(docs.contains(&format!("pub const CHECKS: &str = \"{CHECKS_FILE}\";")));
    assert!(docs.contains(&format!("`{PLAN_TASK}` (plan) | `{PLAN_TASK}/{PLAN_FILE}`")));
    assert!(docs.contains(&format!(
        "`{CHECKS_TASK}` (check) | `{CHECKS_TASK}/{CHECKS_FILE}`"
    )));
}

/// The step's `plan.sha256` witnesses the plan only as the step writes it:
/// its hex of these bytes, for `plan/plan.json`, and nothing else.
#[test]
fn the_step_s_digest_is_a_second_witness() {
    let d = "ab".repeat(32);
    assert!(check_step_digest(format!("{d}  plan/plan.json\n").as_bytes(), &d).is_ok());
    assert!(check_step_digest(
        format!("{}  plan/plan.json\n", d.to_uppercase()).as_bytes(),
        &d
    )
    .is_ok());
    for bad in [
        format!("{}  plan/plan.json\n", "cd".repeat(32)),
        format!("{d}  plan/other.json\n"),
        format!("{d}\n"),
        format!("{d}  plan/plan.json extra\n"),
        format!("{}  plan/plan.json\n", &d[..62]),
        String::new(),
    ] {
        let r = check_step_digest(bad.as_bytes(), &d).unwrap_err();
        assert_eq!(r.code, refusal::PLAN_MISMATCH, "{bad:?}");
    }
    assert!(check_step_digest(&[0xff, 0xfe], &d).is_err());
}

/// What is missing is waited for from the run's end, and from the
/// fallback where the end is not known; with neither, not at all.
#[test]
fn the_read_grace_counts_from_the_run_s_end() {
    let now = chrono::Utc::now();
    let ago = |s: i64| (now - chrono::TimeDelta::seconds(s)).to_rfc3339();
    assert!(within_read_grace(Some(&ago(10)), &ago(10_000), now));
    assert!(!within_read_grace(
        Some(&ago(PLAN_READ_GRACE_SECS + 1)),
        &ago(10),
        now
    ));
    assert!(within_read_grace(None, &ago(10), now));
    assert!(within_read_grace(Some("not a time"), &ago(10), now));
    assert!(!within_read_grace(
        None,
        &ago(PLAN_READ_GRACE_SECS + 1),
        now
    ));
    assert!(!within_read_grace(None, "never", now));
    assert!(PLAN_READ_GRACE_SECS > 0 && (PLAN_READ_GRACE_SECS as u64) <= DEFAULT_PLAN_TTL_SECS);
}

#[test]
fn the_intent_codes_are_the_module_s() {
    assert_eq!(refusal::INTENT_UNKNOWN, "intent_unknown");
}

/// A plan's time is read strictly: one that does not read as a time has
/// passed.
#[test]
fn a_plan_s_time_passes_or_is_taken_to_have() {
    let now = chrono::Utc::now();
    let at = |s: i64| (now + chrono::TimeDelta::seconds(s)).to_rfc3339();
    assert!(!plan_expired(&at(60), now));
    assert!(plan_expired(&at(-1), now));
    assert!(plan_expired(&at(0), now), "at its time, it has passed");
    assert!(plan_expired("never", now));
    assert!(plan_expired("", now));
}

const TARGET: &str = "k8s:shop/Deployment/web";

/// A plan of another target is not this intent's, whatever else it says.
#[test]
fn a_plan_of_another_target_is_not_taken() {
    let mut v: Value = serde_json::from_slice(&plan("int-1", "k8s.scale", &inputs())).unwrap();
    v["target"] = json!("k8s:shop/Deployment/api");
    let r = take_plan(
        serde_json::to_vec(&v).unwrap(),
        "int-1",
        "k8s.scale",
        TARGET,
        &inputs(),
    )
    .unwrap_err();
    assert_eq!(r.code, refusal::PLAN_MISMATCH);
}

/// Open is lapsing or held, never both, and every state not final is one:
/// an intent may be withdrawn from each state before an apply, and from
/// none after.
#[test]
fn the_open_states_are_lapsing_or_held() {
    let held = held_states();
    let lapsing = lapsing_states();
    assert_eq!(
        held,
        ["awaiting_approval", "applying", "verifying", "recovering"]
    );
    assert_eq!(lapsing, ["proposed", "planned", "awaiting_execute"]);
    for s in IntentState::ALL {
        let open = held.contains(&s.as_str()) || lapsing.contains(&s.as_str());
        assert_eq!(open, !s.is_final(), "{s}");
    }
    assert_eq!(
        withdrawable_states(),
        [
            IntentState::Proposed,
            IntentState::AwaitingExecute,
            IntentState::AwaitingApproval
        ]
    );
    assert!(IntentState::Withdrawn.is_final());
}

fn decided(decision: &str, approvers: &str, secs: Option<i64>) -> DecisionRow {
    DecisionRow {
        id: "d".into(),
        intent_id: "i".into(),
        plan_digest: "0".repeat(64),
        decision: decision.into(),
        reasons: "[]".into(),
        approvers: approvers.into(),
        approval_timeout_secs: secs,
        policy: "interim-1".into(),
        policy_digest: "p".into(),
        decided_at: "2026-12-12T00:00:00.000000Z".into(),
    }
}

/// An apply run's gate is the decision's: its approvers and its timeout,
/// not the action as it reads at execute; `allow` has none; a decision that
/// does not read, or a `deny`, makes no apply run.
#[test]
fn the_gate_is_the_decisions() {
    let gate = gate_of(&decided(
        "approve",
        r#"["group:sre","ops@example.com"]"#,
        Some(900),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(gate.approvers, ["group:sre", "ops@example.com"]);
    assert_eq!(crate::dag::parse_duration_secs(&gate.timeout).unwrap(), 900);
    assert!(gate_of(&decided("approve", "[]", Some(60)))
        .unwrap()
        .unwrap()
        .approvers
        .is_empty());
    assert!(gate_of(&decided("allow", "[]", None)).unwrap().is_none());
    for bad in [
        decided("deny", "[]", Some(60)),
        decided("approve", "not json", Some(60)),
        decided("approve", "[]", None),
        decided("approve", "[]", Some(0)),
        decided("maybe", "[]", Some(60)),
    ] {
        assert!(gate_of(&bad).is_err(), "{bad:?}");
    }
}

/// The moves an execute and an apply run's gate make are ones the states
/// allow.
#[test]
fn execute_and_the_gate_move_as_the_states_allow() {
    use IntentState::*;
    for (from, to) in [
        (AwaitingExecute, AwaitingApproval),
        (AwaitingExecute, Applying),
        (AwaitingExecute, Refused),
        (AwaitingApproval, Applying),
        (AwaitingApproval, Rejected),
        (AwaitingApproval, ApprovalTimeout),
    ] {
        assert!(from.may_move_to(to), "{from} → {to}");
    }
    assert!(!Proposed.may_move_to(AwaitingApproval));
    assert!(!AwaitingApproval.may_move_to(AwaitingExecute));
}

/// A recovery ends its intent as its verdict says: `recovering` moves to
/// `succeeded`, `rolled_back` or `rollback_failed`, and to nothing else.
#[test]
fn a_recovery_ends_its_intent_as_its_verdict_says() {
    use IntentState::*;
    for to in [Succeeded, RolledBack, RollbackFailed] {
        assert!(Recovering.may_move_to(to), "recovering → {to}");
    }
    for to in IntentState::ALL {
        if ![Succeeded, RolledBack, RollbackFailed].contains(to) {
            assert!(!Recovering.may_move_to(*to), "recovering → {to}");
        }
    }
}

/// A repeat of an execute is answered with the apply run only from a state
/// an executed intent is at its gate or past it by its apply run in.
#[test]
fn a_repeated_execute_is_answered_from_the_live_and_done_states_alone() {
    let answered: Vec<&str> = IntentState::ALL
        .iter()
        .filter(|s| s.answers_a_repeated_execute())
        .map(|s| s.as_str())
        .collect();
    assert_eq!(
        answered,
        [
            "awaiting_approval",
            "applying",
            "verifying",
            "recovering",
            "succeeded",
            "rolled_back",
            "rollback_failed"
        ]
    );
}

/// The interim policy's decision, as a settling stores it, always makes a
/// gate: `gate_of` is `Some`, with the action's approvers and timeout. An
/// `allow` (no gate) cannot come from it; a policy that could give one is
/// A3's, and must revisit execute's `allow` path first.
#[test]
fn the_interim_policy_always_makes_a_gate() {
    for approval in [
        crate::action::ApprovalSpec {
            approvers: vec!["group:sre".into()],
            ..Default::default()
        },
        crate::action::ApprovalSpec {
            approvers: vec!["ops@example.com".into(), "group:sre".into()],
            timeout: "2h".into(),
        },
    ] {
        for exceeds in [vec![], vec!["max_delta_ratio".to_string()]] {
            let draft = interim_decision(&exceeds, &approval).unwrap();
            assert_eq!(draft.decision, Decision::Approve);
            // As `settle_plan` writes it.
            let stored = DecisionRow {
                id: "d".into(),
                intent_id: "i".into(),
                plan_digest: "0".repeat(64),
                decision: draft.decision.as_str().into(),
                reasons: serde_json::to_string(&draft.reasons).unwrap(),
                approvers: serde_json::to_string(&draft.approvers).unwrap(),
                approval_timeout_secs: draft.approval_timeout_secs.map(|s| s as i64),
                policy: draft.policy.clone(),
                policy_digest: draft.policy_digest.clone(),
                decided_at: "2026-12-12T00:00:00.000000Z".into(),
            };
            let gate = gate_of(&stored).unwrap().expect("a gate");
            assert_eq!(gate.approvers, approval.approvers);
            assert_eq!(
                crate::dag::parse_duration_secs(&gate.timeout).unwrap(),
                crate::dag::parse_duration_secs(&approval.timeout).unwrap()
            );
        }
    }
}

/// Migration 131's partial index on the final intents names exactly the
/// final states, in order: what the retention's statement writes
/// (`db::final_states_sql`), so the planner can use it.
#[test]
fn the_final_intents_index_names_the_final_states() {
    let list = STATES_MIGRATION
        .split("idx_action_intents_final_updated")
        .nth(1)
        .and_then(|rest| rest.split("WHERE state IN (").nth(1))
        .and_then(|rest| rest.split(")").next())
        .expect("the partial index");
    let finals: Vec<String> = IntentState::ALL
        .iter()
        .filter(|s| s.is_final())
        .map(|s| format!("'{}'", s.as_str()))
        .collect();
    assert_eq!(list, finals.join(", "));
    // The trigger that keeps the runs of open intents names them too, in
    // each of its lookups.
    // Each run an intent holds has its lookup, each with the final states:
    // the plan and apply runs in 131's, and the recovery run too in 132's.
    for (migration, columns) in [
        (STATES_MIGRATION, &["plan_run_id", "apply_run_id"][..]),
        (
            RECOVERY_MIGRATION,
            &["plan_run_id", "apply_run_id", "recover_run_id"][..],
        ),
    ] {
        let trigger = migration
            .split("dagron_keep_runs_of_open_intents() RETURNS trigger")
            .nth(1)
            .and_then(|rest| rest.split("\n$$;").next())
            .expect("the trigger's function");
        // Scoped to the function: its body ends before the trigger is made.
        assert!(trigger.contains("RETURN OLD;"), "{trigger}");
        assert!(!trigger.contains("CREATE TRIGGER"), "{trigger}");
        for column in columns {
            let list = trigger
                .split(&format!("WHERE {column} = OLD.id"))
                .nth(1)
                .and_then(|rest| rest.split("state NOT IN (").nth(1))
                .and_then(|rest| rest.split(')').next())
                .unwrap_or_else(|| panic!("the trigger's lookup of {column}"));
            assert_eq!(list, finals.join(", "), "{column}");
        }
        let lists: Vec<&str> = trigger
            .split("state NOT IN (")
            .skip(1)
            .map(|rest| rest.split(')').next().unwrap())
            .collect();
        assert_eq!(
            lists.len(),
            columns.len(),
            "one lookup a run the intent holds"
        );
        for l in lists {
            assert_eq!(l, finals.join(", "));
        }
        // Each keeps the override.
        assert!(
            trigger.contains("current_setting('dagron.allow_open_intent_run_delete', true) = 'on'")
        );
    }
}
