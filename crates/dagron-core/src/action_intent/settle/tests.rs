use super::*;
use crate::action_intent::{PlanTaken, PLAN_READ_GRACE_SECS, PLAN_SCHEMA};

const ID: &str = "int-1";
const TARGET: &str = "k8s:shop/Deployment/web";

fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339("2026-12-13T12:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc)
}

fn ago(secs: i64) -> String {
    stamp(now() - chrono::TimeDelta::seconds(secs))
}

fn inputs() -> BTreeMap<String, String> {
    [("name", "web"), ("replicas", "6")]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// An intent `state`, its plan's time an hour off.
fn row(state: IntentState) -> IntentRow {
    IntentRow {
        id: ID.into(),
        workflow_id: "wf".into(),
        workflow_name: "scale".into(),
        workflow_version: 1,
        spec_sha256: "0".repeat(64),
        class: "k8s.scale".into(),
        target: TARGET.into(),
        inputs: serde_json::to_string(&inputs()).unwrap(),
        input_types: "{}".into(),
        given_inputs: "{}".into(),
        approval: json!({ "approvers": ["ops@example.com"], "timeout": "1h" }).to_string(),
        reason: "r".into(),
        incident: None,
        principal: "u1".into(),
        proposed_by: "u1@example.com".into(),
        idempotency_key: None,
        state: state.as_str().into(),
        refusal: None,
        plan_run_id: "plan-run".into(),
        plan_digest: None,
        plan_expires_at: stamp(now() + chrono::TimeDelta::hours(1)),
        apply_run_id: None,
        created_at: ago(60),
        updated_at: ago(60),
        executed_by: None,
        executed_at: None,
        executed_by_email: None,
        plan_run_ended_seen_at: None,
        apply_run_ended_seen_at: None,
        verdict: None,
        kind: "change".into(),
        rolls_back: None,
        recover_run_id: None,
    }
}

fn plan_bytes() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": PLAN_SCHEMA,
        "class": "k8s.scale",
        "target": TARGET,
        "intent": ID,
        "inputs": inputs(),
        "exceeds": [],
        "planned_at": "2026-12-13T11:59:00Z",
    }))
    .unwrap()
}

fn digest() -> String {
    dagron_crypto::bundle::sha256_hex(&plan_bytes())
}

/// A plan run that succeeded a minute ago and left everything as the plan
/// task writes it.
fn whole() -> PlanRunFound {
    PlanRunFound {
        status: "succeeded".into(),
        finished_at: Some(ago(60)),
        failed: vec![],
        plan_task: Some("succeeded".into()),
        checks: None,
        plan: Some(Found::Bytes(plan_bytes())),
        indexed: Some(Indexed::Digest(digest())),
        step_digest: Some(Found::Bytes(
            format!("{}  plan/plan.json\n", digest()).into_bytes(),
        )),
    }
}

fn code(step: &PlanStep) -> String {
    match step {
        PlanStep::Settle(PlanSettled::Refused(r)) => r.code.clone(),
        PlanStep::Settle(PlanSettled::Planned { .. }) => "planned".into(),
        PlanStep::Wait(w) => format!("wait: {w}"),
    }
}

fn settle(row: &IntentRow, run: &PlanRunFound) -> String {
    code(&settle_plan_run(row, Some(run), now()))
}

#[test]
fn a_whole_plan_is_taken_and_decided() {
    let step = settle_plan_run(&row(IntentState::Proposed), Some(&whole()), now());
    let PlanStep::Settle(PlanSettled::Planned { plan, decision }) = step else {
        panic!("{step:?}");
    };
    assert_eq!(
        plan,
        PlanTaken {
            digest: digest(),
            exceeds: vec![],
            plan: String::from_utf8(plan_bytes()).unwrap(),
        }
    );
    assert_eq!(decision.decision, crate::action_intent::Decision::Approve);
    assert_eq!(decision.approvers, ["ops@example.com"]);
}

#[test]
fn a_gone_or_running_plan_run() {
    let r = row(IntentState::Proposed);
    let gone = settle_plan_run(&r, None, now());
    assert_eq!(code(&gone), refusal::PLAN_FAILED);
    for status in ["pending", "running", "queued", "not a status"] {
        let run = PlanRunFound {
            status: status.into(),
            finished_at: None,
            ..PlanRunFound::default()
        };
        assert_eq!(settle(&r, &run), "wait: plan run", "{status}");
    }
}

#[test]
fn a_failed_plan_run_is_refused_by_its_precondition_or_its_tasks() {
    let r = row(IntentState::Proposed);
    let checks = json!({
        "passed": false,
        "checks": [{ "name": "replicas_known", "ok": false, "detail": "no such deployment" }],
    });
    let failed = |checks: Option<Found>| PlanRunFound {
        status: "failed".into(),
        finished_at: Some(ago(10)),
        failed: vec![CHECKS_TASK.to_string()],
        plan_task: Some("skipped".into()),
        checks,
        ..PlanRunFound::default()
    };
    let bytes = serde_json::to_vec(&checks).unwrap();
    assert_eq!(
        settle(&r, &failed(Some(Found::Bytes(bytes)))),
        refusal::PRECONDITION_FAILED
    );
    // Not there yet, or no store here: waited for within the grace.
    for f in [Found::Absent, Found::NoStore, Found::Failed] {
        assert_eq!(
            settle(&r, &failed(Some(f.clone()))),
            "wait: preconditions/checks.json",
            "{f:?}"
        );
    }
    // Past the grace: the run's failure, without the precondition's name.
    let mut late = failed(Some(Found::Absent));
    late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
    assert_eq!(settle(&r, &late), refusal::PLAN_FAILED);
    // A read that fails is tried again past the grace too, until the plan's
    // time.
    let mut late = failed(Some(Found::Failed));
    late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
    assert_eq!(settle(&r, &late), "wait: preconditions/checks.json");
    let mut expired = row(IntentState::Proposed);
    expired.plan_expires_at = ago(1);
    assert_eq!(settle(&expired, &late), refusal::PLAN_FAILED);
    // No store here: waited for past the grace too, until the plan's time.
    let mut no_store = failed(Some(Found::NoStore));
    no_store.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
    assert_eq!(settle(&r, &no_store), "wait: preconditions/checks.json");
    assert_eq!(settle(&expired, &no_store), refusal::PLAN_FAILED);
    // Past the plan's time, answers read still name the precondition.
    let answered = failed(Some(Found::Bytes(serde_json::to_vec(&checks).unwrap())));
    assert_eq!(settle(&expired, &answered), refusal::PRECONDITION_FAILED);
    // A run that failed elsewhere has no checks to wait for.
    let other = PlanRunFound {
        status: "cancelled".into(),
        finished_at: Some(ago(1)),
        failed: vec!["plan".into()],
        ..PlanRunFound::default()
    };
    assert_eq!(settle(&r, &other), refusal::PLAN_FAILED);
}

#[test]
fn a_run_that_succeeded_without_its_plan_task_left_no_plan() {
    let mut run = whole();
    run.plan_task = Some("skipped".into());
    assert_eq!(
        settle(&row(IntentState::Proposed), &run),
        refusal::PLAN_MISSING
    );
}

/// Each artifact absent, unreadable or wrong: waited for within the grace,
/// refused past it; what is found and wrong is refused at once; a read
/// that failed, or no store here, is waited for whatever the grace (the
/// plan's time ends it: `the_plan_s_time_bounds_every_wait`).
#[test]
fn each_artifact_is_waited_for_or_refused() {
    let r = row(IntentState::Proposed);
    let late = |mut run: PlanRunFound| {
        run.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        run
    };
    let cases: Vec<(&str, PlanRunFound, &str, &str)> = vec![
        (
            "no plan",
            PlanRunFound {
                plan: Some(Found::Absent),
                ..whole()
            },
            "wait: plan/plan.json",
            refusal::PLAN_MISSING,
        ),
        (
            "plan not read",
            PlanRunFound {
                plan: None,
                ..whole()
            },
            "wait: plan/plan.json",
            refusal::PLAN_MISSING,
        ),
        (
            "no store",
            PlanRunFound {
                plan: Some(Found::NoStore),
                ..whole()
            },
            // No store here is this replica's want: never refused for it.
            "wait: artifact store",
            "wait: artifact store",
        ),
        (
            "no index record",
            PlanRunFound {
                indexed: Some(Indexed::Absent),
                ..whole()
            },
            "wait: index record",
            refusal::PLAN_MISMATCH,
        ),
        (
            "index record being written",
            PlanRunFound {
                indexed: Some(Indexed::Writing),
                ..whole()
            },
            "wait: index record",
            refusal::PLAN_MISMATCH,
        ),
        (
            "no step digest",
            PlanRunFound {
                step_digest: Some(Found::Absent),
                ..whole()
            },
            "wait: plan/plan.sha256",
            refusal::PLAN_MISSING,
        ),
        (
            "no store for the step digest",
            PlanRunFound {
                step_digest: Some(Found::NoStore),
                ..whole()
            },
            "wait: artifact store",
            "wait: artifact store",
        ),
    ];
    for (what, run, within, past) in cases {
        assert_eq!(settle(&r, &run), within, "{what}, within the grace");
        assert_eq!(settle(&r, &late(run)), past, "{what}, past the grace");
    }
    let failed: Vec<(&str, PlanRunFound, &str)> = vec![
        (
            "plan",
            PlanRunFound {
                plan: Some(Found::Failed),
                ..whole()
            },
            "wait: plan/plan.json",
        ),
        (
            "index",
            PlanRunFound {
                indexed: Some(Indexed::Failed),
                ..whole()
            },
            "wait: index record",
        ),
        (
            "step digest",
            PlanRunFound {
                step_digest: Some(Found::Failed),
                ..whole()
            },
            "wait: plan/plan.sha256",
        ),
    ];
    for (what, run, wait) in failed {
        assert_eq!(settle(&r, &late(run)), wait, "a failed read of the {what}");
    }
    let wrong: Vec<(&str, PlanRunFound, &str)> = vec![
        (
            "a plan past its size",
            PlanRunFound {
                plan: Some(Found::TooLarge),
                ..whole()
            },
            refusal::PLAN_UNREADABLE,
        ),
        (
            "another digest indexed",
            PlanRunFound {
                indexed: Some(Indexed::Digest("ab".repeat(32))),
                ..whole()
            },
            refusal::PLAN_MISMATCH,
        ),
        (
            "another step digest",
            PlanRunFound {
                step_digest: Some(Found::Bytes(
                    format!("{}  plan/plan.json\n", "ab".repeat(32)).into_bytes(),
                )),
                ..whole()
            },
            refusal::PLAN_MISMATCH,
        ),
        (
            "a step digest past its size",
            PlanRunFound {
                step_digest: Some(Found::TooLarge),
                ..whole()
            },
            refusal::PLAN_MISMATCH,
        ),
        (
            "not a plan",
            PlanRunFound {
                plan: Some(Found::Bytes(b"{}".to_vec())),
                ..whole()
            },
            refusal::PLAN_MISMATCH,
        ),
    ];
    for (what, run, refused) in wrong {
        assert_eq!(settle(&r, &run), refused, "{what}");
    }
    // The index's digest is read in any case.
    let upper = PlanRunFound {
        indexed: Some(Indexed::Digest(digest().to_uppercase())),
        ..whole()
    };
    assert_eq!(settle(&r, &upper), "planned");
}

/// A run with no end time is waited for from when it was first seen ended
/// (the stable anchor), and, where it has not been yet, from now.
#[test]
fn a_run_with_no_end_time_counts_from_when_it_was_first_seen_ended() {
    let run = PlanRunFound {
        finished_at: None,
        plan: Some(Found::Absent),
        ..whole()
    };
    let mut r = row(IntentState::Proposed);
    assert_eq!(settle(&r, &run), "wait: plan/plan.json");
    r.plan_run_ended_seen_at = Some(ago(10));
    assert_eq!(settle(&r, &run), "wait: plan/plan.json");
    r.plan_run_ended_seen_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
    assert_eq!(settle(&r, &run), refusal::PLAN_MISSING);
    // An end time that does not read is none.
    let unreadable = PlanRunFound {
        finished_at: Some("not a time".into()),
        ..run
    };
    assert_eq!(settle(&r, &unreadable), refusal::PLAN_MISSING);
    // The anchor is noted once, only for an ended run with no end time.
    assert!(notes_ended("succeeded", None, None));
    assert!(notes_ended("failed", Some("not a time"), None));
    assert!(!notes_ended("succeeded", Some(&ago(1)), None));
    assert!(!notes_ended("succeeded", None, Some(&ago(1))));
    assert!(!notes_ended("running", None, None));
}

/// The plan's time bounds every wait: past it, refused `plan_expired`,
/// naming only what the run's row tells (`plan run`, not ended): the
/// sweeper reads no store past the plan's time; a run that failed is
/// refused for that.
#[test]
fn the_plan_s_time_bounds_every_wait() {
    let mut r = row(IntentState::Proposed);
    r.plan_expires_at = ago(1);
    let waiting = |run: &PlanRunFound| match settle_plan_run(&r, Some(run), now()) {
        PlanStep::Settle(PlanSettled::Refused(refused)) => {
            assert_eq!(refused.code, refusal::PLAN_EXPIRED);
            refused.detail.get("waiting_for").cloned()
        }
        other => panic!("{other:?}"),
    };
    let running = PlanRunFound {
        status: "running".into(),
        ..PlanRunFound::default()
    };
    assert_eq!(waiting(&running), Some(json!("plan run")));
    assert_eq!(waiting(&whole()), None, "all there: still not decided");
    // Nothing read (the sweeper's case past the plan's time), or whatever
    // was: refused all the same, and no store's want named.
    let unread = PlanRunFound {
        plan: None,
        indexed: None,
        step_digest: None,
        ..whole()
    };
    let cases = [
        unread,
        PlanRunFound {
            plan: Some(Found::NoStore),
            ..whole()
        },
        PlanRunFound {
            plan: Some(Found::Absent),
            ..whole()
        },
        PlanRunFound {
            indexed: Some(Indexed::Writing),
            ..whole()
        },
        PlanRunFound {
            step_digest: Some(Found::NoStore),
            ..whole()
        },
        PlanRunFound {
            plan: Some(Found::Failed),
            ..whole()
        },
    ];
    for run in cases {
        assert_eq!(waiting(&run), None, "{run:?}");
    }
    let failed = PlanRunFound {
        status: "failed".into(),
        finished_at: Some(ago(1)),
        failed: vec!["plan".into()],
        ..PlanRunFound::default()
    };
    assert_eq!(settle(&r, &failed), refusal::PLAN_FAILED);
    // A plan's time that does not read has passed.
    let mut unreadable = row(IntentState::Proposed);
    unreadable.plan_expires_at = "never".into();
    assert_eq!(settle(&unreadable, &whole()), refusal::PLAN_EXPIRED);
}

#[test]
fn a_corrupt_record_is_refused_for_good() {
    let mut r = row(IntentState::Proposed);
    r.inputs = "not json".into();
    assert_eq!(settle(&r, &whole()), refusal::INTENT_CORRUPT);
    let mut r = row(IntentState::Proposed);
    r.approval = "not json".into();
    assert_eq!(settle(&r, &whole()), refusal::INTENT_CORRUPT);
    let mut r = row(IntentState::Proposed);
    r.approval = json!({ "approvers": ["a@example.com"], "timeout": "soon" }).to_string();
    assert_eq!(settle(&r, &whole()), refusal::INTENT_CORRUPT);
}

#[test]
fn what_a_plan_run_is_read_for() {
    let none: Vec<String> = vec![];
    let checks = vec![CHECKS_TASK.to_string()];
    assert_eq!(
        plan_run_reads("succeeded", &none),
        PlanReads {
            checks: false,
            plan: true
        }
    );
    assert_eq!(
        plan_run_reads("failed", &checks),
        PlanReads {
            checks: true,
            plan: false
        }
    );
    assert_eq!(
        plan_run_reads("failed", &none),
        PlanReads {
            checks: false,
            plan: false
        }
    );
    assert_eq!(
        plan_run_reads("running", &checks),
        PlanReads {
            checks: false,
            plan: false
        }
    );
}

// ── The apply run ────────────────────────────────────────────────────────

fn executed(state: IntentState) -> IntentRow {
    IntentRow {
        plan_digest: Some(digest()),
        apply_run_id: Some("apply-run".into()),
        ..row(state)
    }
}

fn record(outcome: &str, quarantine: bool) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": RECORD_SCHEMA,
        "intent": ID,
        "outcome": outcome,
        "quarantine": quarantine,
        "plan": { "digest": digest() },
        "drift": { "outcome": "refused", "reasons": ["replicas moved"] },
    }))
    .unwrap()
}

/// An apply run that ended `status` a minute ago, every task `succeeded`
/// but those given, with `record` as its record.
fn ended(status: &str, tasks: &[(&str, &str)], record: Option<Found>) -> ApplyRunFound {
    let mut all: BTreeMap<String, String> = ["plan", "drift_check", "apply", "verify", RECORD_TASK]
        .iter()
        .map(|t| (t.to_string(), "succeeded".to_string()))
        .collect();
    for (t, s) in tasks {
        all.insert(t.to_string(), s.to_string());
    }
    ApplyRunFound {
        status: status.into(),
        finished_at: Some(ago(60)),
        tasks: all,
        gate_timed_out: false,
        record,
    }
}

/// A step as the tests name it: `refused <code>` only for a move to
/// `refused` with that refusal, the state alone for a move with none, and
/// anything else (a refusal on a move elsewhere) named so it matches no
/// expected answer.
fn to(step: &ApplyStep) -> String {
    match step {
        ApplyStep::Wait(w) => format!("wait: {w}"),
        ApplyStep::Move(m) => match (&m.refusal, m.to) {
            (Some(r), IntentState::Refused) => format!("refused {}", r.code),
            (Some(r), to) => format!("{to} carrying refusal {}", r.code),
            (None, IntentState::Refused) => "refused with no refusal".to_string(),
            (None, to) => to.as_str().to_string(),
        },
    }
}

fn apply(row: &IntentRow, run: &ApplyRunFound) -> String {
    to(&settle_apply_run(row, Some(run), now()))
}

/// The record's outcomes, each to its move.
#[test]
fn the_record_says_where_the_intent_goes() {
    let applying = executed(IntentState::Applying);
    let verifying = executed(IntentState::Verifying);
    let rec = |outcome: &str, q: bool| Some(Found::Bytes(record(outcome, q)));
    let cases: Vec<(&IntentRow, ApplyRunFound, &str)> = vec![
        (
            &applying,
            ended("succeeded", &[], rec("succeeded", false)),
            "succeeded",
        ),
        (
            &verifying,
            ended("succeeded", &[], rec("succeeded", false)),
            "succeeded",
        ),
        // A run that failed is not one that succeeded, whatever its record.
        (
            &applying,
            ended("failed", &[], rec("succeeded", false)),
            "recovering",
        ),
        (
            &applying,
            ended("failed", &[("verify", "failed")], rec("rolled_back", false)),
            "rolled_back",
        ),
        (
            &verifying,
            ended("failed", &[("verify", "failed")], rec("rolled_back", false)),
            "rolled_back",
        ),
        (
            &applying,
            ended(
                "failed",
                &[("drift_check", "failed")],
                rec("refused", false),
            ),
            "refused plan_drift",
        ),
        (
            &verifying,
            ended("failed", &[], rec("refused", false)),
            "recovering",
        ),
        (
            &applying,
            ended(
                "failed",
                &[("drift_check", "failed")],
                rec("not_applied", false),
            ),
            "refused not_applied",
        ),
        (
            &applying,
            ended(
                "failed",
                &[("plan", "failed")],
                rec("plan_not_loaded", false),
            ),
            "refused not_applied",
        ),
        (
            &applying,
            ended("failed", &[], rec("rollback_failed", false)),
            "rollback_failed",
        ),
        // A record that asks for quarantine: its end, the target
        // quarantined; one that cannot tell what it did is recovered.
        (
            &applying,
            ended("failed", &[], rec("rollback_failed", true)),
            "rollback_failed",
        ),
        (
            &applying,
            ended("failed", &[], rec("rolled_back", true)),
            "rolled_back",
        ),
        (
            &applying,
            ended("failed", &[], rec("uncertain", true)),
            "recovering",
        ),
        (
            &applying,
            ended("failed", &[], rec("plan_not_loaded", true)),
            "recovering",
        ),
        (
            &applying,
            ended("failed", &[], rec("something new", false)),
            "recovering",
        ),
    ];
    for (row, run, want) in cases {
        let record = run
            .record
            .as_ref()
            .and_then(|f| match f {
                Found::Bytes(b) => serde_json::from_slice::<Value>(b).ok(),
                _ => None,
            })
            .unwrap();
        assert_eq!(apply(row, &run), want, "{} with {record}", row.state);
    }
    // The drift refusal says what moved, and every end keeps its verdict.
    let step = settle_apply_run(
        &applying,
        Some(&ended("failed", &[], rec("refused", false))),
        now(),
    );
    let ApplyStep::Move(m) = step else {
        panic!("{step:?}")
    };
    assert_eq!(
        m.refusal.unwrap().detail["reasons"],
        json!(["replicas moved"])
    );
    let verdict = m.verdict.unwrap();
    assert_eq!(verdict["run_status"], "failed");
    assert_eq!(verdict["outcome"], "refused");
    assert_eq!(verdict["quarantine"], false);
}

/// A run that does not say what it did leaves its intent `recovering`.
#[test]
fn an_interrupted_apply_is_recovering() {
    let applying = executed(IntentState::Applying);
    let ok = || Some(Found::Bytes(record("succeeded", false)));
    let cases: Vec<(&str, ApplyRunFound, &str)> = vec![
        (
            "cancelled (or past its deadline)",
            ended("cancelled", &[], ok()),
            "recovering",
        ),
        (
            "its record did not run",
            ended("failed", &[(RECORD_TASK, "skipped")], None),
            "recovering",
        ),
        (
            "its record failed",
            ended("failed", &[(RECORD_TASK, "failed")], None),
            "recovering",
        ),
        (
            "its record past its size",
            ended("succeeded", &[], Some(Found::TooLarge)),
            "recovering",
        ),
        (
            "not a record",
            ended("succeeded", &[], Some(Found::Bytes(b"{}".to_vec()))),
            "recovering",
        ),
    ];
    for (what, run, want) in cases {
        assert_eq!(apply(&applying, &run), want, "{what}");
    }
    assert_eq!(
        to(&settle_apply_run(&applying, None, now())),
        "recovering",
        "a run that is gone"
    );
    // Another intent's record, another schema, another plan's.
    let mut other: Value = serde_json::from_slice(&record("succeeded", false)).unwrap();
    other["intent"] = json!("int-2");
    let mut schema: Value = serde_json::from_slice(&record("succeeded", false)).unwrap();
    schema["schema"] = json!("dagron.action.record/v0");
    let mut plan: Value = serde_json::from_slice(&record("succeeded", false)).unwrap();
    plan["plan"]["digest"] = json!("ab".repeat(32));
    let mut no_plan: Value = serde_json::from_slice(&record("succeeded", false)).unwrap();
    no_plan["plan"] = json!(null);
    for v in [other, schema, plan, no_plan] {
        let run = ended(
            "succeeded",
            &[],
            Some(Found::Bytes(serde_json::to_vec(&v).unwrap())),
        );
        assert_eq!(apply(&applying, &run), "recovering", "{v}");
    }
}

/// A record not there is waited for within the read grace from the run's
/// end (or from when it was first seen ended), then the intent is
/// `recovering`; one that cannot be read for now (a read that failed, no
/// store here) is waited for whatever the grace.
#[test]
fn the_record_is_waited_for_within_the_grace() {
    let applying = executed(IntentState::Applying);
    // A read that failed, or no store here: waited for whatever the grace,
    // until the store answers.
    for f in [Some(Found::NoStore), Some(Found::Failed)] {
        let mut late = ended("succeeded", &[], f.clone());
        late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        assert_eq!(apply(&applying, &late), "wait: record/action.json", "{f:?}");
        let verifying = executed(IntentState::Verifying);
        assert_eq!(
            apply(&verifying, &late),
            "wait: record/action.json",
            "{f:?}"
        );
    }
    for f in [None, Some(Found::Absent)] {
        let run = ended("succeeded", &[], f.clone());
        assert_eq!(apply(&applying, &run), "wait: record/action.json", "{f:?}");
        let mut late = run.clone();
        late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        assert_eq!(apply(&applying, &late), "recovering", "{f:?}");
        let mut unknown_end = run;
        unknown_end.finished_at = None;
        assert_eq!(
            apply(&applying, &unknown_end),
            "wait: record/action.json",
            "{f:?}"
        );
        let mut seen = applying.clone();
        seen.apply_run_ended_seen_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        assert_eq!(apply(&seen, &unknown_end), "recovering", "{f:?}");
    }
    assert!(apply_run_reads_record(
        "failed",
        &ended("failed", &[], None).tasks
    ));
    assert!(!apply_run_reads_record(
        "running",
        &ended("running", &[], None).tasks
    ));
    assert!(!apply_run_reads_record(
        "failed",
        &ended("failed", &[(RECORD_TASK, "failed")], None).tasks
    ));
}

/// While the run goes: `verifying` once `apply` succeeded, else nothing.
#[test]
fn a_going_apply_run_moves_to_verifying_once_applied() {
    let applying = executed(IntentState::Applying);
    let going = |apply: &str| ApplyRunFound {
        status: "running".into(),
        tasks: [("apply".to_string(), apply.to_string())].into(),
        ..ApplyRunFound::default()
    };
    assert_eq!(apply(&applying, &going("succeeded")), "verifying");
    let step = settle_apply_run(&applying, Some(&going("succeeded")), now());
    assert!(matches!(
        step,
        ApplyStep::Move(ApplySettled { verdict: None, .. })
    ));
    assert_eq!(apply(&applying, &going("running")), "wait: apply run");
    assert_eq!(
        apply(&executed(IntentState::Verifying), &going("succeeded")),
        "wait: apply run"
    );
}

/// At its gate: its timeout, or a run that ended without its gate's
/// approval, which applied nothing.
#[test]
fn an_intent_at_its_gate() {
    let at_gate = executed(IntentState::AwaitingApproval);
    let mut timed_out = ApplyRunFound {
        status: "running".into(),
        gate_timed_out: true,
        ..ApplyRunFound::default()
    };
    assert_eq!(apply(&at_gate, &timed_out), "approval_timeout");
    timed_out.status = "failed".into();
    assert_eq!(apply(&at_gate, &timed_out), "approval_timeout");
    let waiting = ApplyRunFound {
        status: "running".into(),
        ..ApplyRunFound::default()
    };
    assert_eq!(apply(&at_gate, &waiting), "wait: the gate's answer");
    // Ended at its gate, nothing of it past: not applied.
    for status in ["cancelled", "failed", "succeeded"] {
        let run = ApplyRunFound {
            status: status.into(),
            ..ApplyRunFound::default()
        };
        assert_eq!(apply(&at_gate, &run), "refused not_applied", "{status}");
    }
    let tasks = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    // The gate failed, and `apply` never ran (absent, pending, skipped).
    for apply_task in [None, Some("pending"), Some("skipped")] {
        let mut pairs = vec![(crate::action::GATE, "failed")];
        if let Some(a) = apply_task {
            pairs.push(("apply", a));
        }
        let run = ApplyRunFound {
            status: "failed".into(),
            tasks: tasks(&pairs),
            ..ApplyRunFound::default()
        };
        assert_eq!(
            apply(&at_gate, &run),
            "refused not_applied",
            "{apply_task:?}"
        );
    }
    // Past its gate, the intent not moved yet: not known, recovering.
    for pairs in [
        vec![(crate::action::GATE, "succeeded")],
        vec![(crate::action::GATE, "succeeded"), ("apply", "succeeded")],
        vec![(crate::action::GATE, "failed"), ("apply", "running")],
        vec![("apply", "failed")],
    ] {
        for status in ["succeeded", "failed", "cancelled"] {
            let run = ApplyRunFound {
                status: status.into(),
                tasks: tasks(&pairs),
                ..ApplyRunFound::default()
            };
            assert_eq!(apply(&at_gate, &run), "recovering", "{status} {pairs:?}");
            let ApplyStep::Move(moved) = settle_apply_run(&at_gate, Some(&run), now()) else {
                panic!("{status} {pairs:?}");
            };
            assert_eq!(
                moved.verdict.as_ref().and_then(|v| v["reason"].as_str()),
                Some(
                    "the apply run ended past its gate while the intent was still at it: \
                     what it did is not known"
                )
            );
        }
    }
    assert_eq!(
        to(&settle_apply_run(&at_gate, None, now())),
        "refused not_applied"
    );
}

/// Only an executed intent the apply run still decides moves.
#[test]
fn only_an_intent_at_its_apply_moves() {
    let run = ended(
        "succeeded",
        &[],
        Some(Found::Bytes(record("succeeded", false))),
    );
    for s in IntentState::ALL {
        let moves = matches!(
            s,
            IntentState::AwaitingApproval | IntentState::Applying | IntentState::Verifying
        );
        let step = settle_apply_run(&executed(*s), Some(&run), now());
        assert_eq!(matches!(step, ApplyStep::Move(_)), moves, "{s}");
        if let ApplyStep::Move(m) = step {
            let from = *s;
            // Through `verifying`, where it is not a move of its own.
            assert!(
                from.may_move_to(m.to)
                    || (from.may_move_to(IntentState::Verifying)
                        && IntentState::Verifying.may_move_to(m.to)),
                "{from} to {}",
                m.to
            );
        }
    }
    let mut unknown = executed(IntentState::Applying);
    unknown.state = "not a state".into();
    assert!(matches!(
        settle_apply_run(&unknown, Some(&run), now()),
        ApplyStep::Wait(_)
    ));
}

/// The record this reads is the one `dagron-step-kube` writes.
#[test]
fn the_record_is_read_as_the_step_writes_it() {
    let docs = include_str!("../../../../dagron-step-kube/src/docs.rs");
    assert!(docs.contains(&format!(
        "pub const RECORD_SCHEMA: &str = \"{RECORD_SCHEMA}\";"
    )));
    assert!(docs.contains(&format!("pub const RECORD: &str = \"{RECORD_FILE}\";")));
    assert!(docs.contains(&format!("`{RECORD_TASK}` | `{RECORD_TASK}/{RECORD_FILE}`")));
    // Every outcome the record writes is one this maps.
    for outcome in [
        "succeeded",
        "rolled_back",
        "rollback_failed",
        "refused",
        "not_applied",
        "plan_not_loaded",
        "uncertain",
    ] {
        assert!(docs.contains(&format!("`{outcome}`")), "{outcome}");
    }
}

#[test]
fn the_sweeper_s_settings_are_read_strictly() {
    assert_eq!(sweep_secs(None).unwrap(), DEFAULT_SWEEP_SECS);
    assert_eq!(sweep_secs(Some(" ")).unwrap(), DEFAULT_SWEEP_SECS);
    assert_eq!(sweep_secs(Some("0")).unwrap(), 0);
    assert_eq!(sweep_secs(Some("30")).unwrap(), 30);
    assert_eq!(sweep_secs(Some("3600")).unwrap(), 3600);
    for bad in ["3601", "-1", "1.5", "ten"] {
        assert!(sweep_secs(Some(bad)).is_err(), "{bad}");
    }
    assert_eq!(plan_retention_days(None).unwrap(), 90);
    assert_eq!(plan_retention_days(Some("0")).unwrap(), 0);
    assert_eq!(plan_retention_days(Some("3650")).unwrap(), 3650);
    for bad in ["3651", "-1", "7d", ""] {
        if bad.is_empty() {
            assert_eq!(plan_retention_days(Some(bad)).unwrap(), 90);
        } else {
            assert!(plan_retention_days(Some(bad)).is_err(), "{bad}");
        }
    }
}

/// A run that ended while its record (an `on_exit` task) has not: waited
/// for within the read grace, recovered past it; a record that ended
/// without succeeding is recovered at once.
#[test]
fn a_record_still_running_is_waited_for() {
    let applying = executed(IntentState::Applying);
    for status in ["pending", "ready", "running"] {
        let run = ended("failed", &[(RECORD_TASK, status)], None);
        assert_eq!(apply(&applying, &run), "wait: record task", "{status}");
        let mut late = run;
        late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        assert_eq!(apply(&applying, &late), "recovering", "{status}");
    }
    for status in ["failed", "skipped", "cancelled"] {
        let run = ended("failed", &[(RECORD_TASK, status)], None);
        assert_eq!(apply(&applying, &run), "recovering", "{status}");
    }
}

/// The ended statuses the sweeper reads are the model's terminal ones,
/// derived, and every status parses as `run_ended` reads it.
#[test]
fn the_ended_statuses_are_the_model_s_terminal_ones() {
    use crate::models::RunStatus;
    for (i, s) in RunStatus::ALL.iter().enumerate() {
        assert_eq!(s.listed(), i, "{s}");
        assert_eq!(run_ended(&s.to_string()).is_some(), s.is_terminal(), "{s}");
    }
    assert_eq!(RunStatus::texts(true), ["succeeded", "failed", "cancelled"]);
    assert_eq!(RunStatus::texts(false), ["pending", "running"]);
}

/// A record that asks for quarantine with an end it knows moves to that
/// end, the target quarantined with it; every other move quarantines
/// nothing.
#[test]
fn a_record_s_quarantine_goes_with_its_end() {
    let applying = executed(IntentState::Applying);
    let q = |outcome: &str, quarantine: bool| match settle_apply_run(
        &applying,
        Some(&ended(
            "failed",
            &[],
            Some(Found::Bytes(record(outcome, quarantine))),
        )),
        now(),
    ) {
        ApplyStep::Move(m) => (m.to, m.quarantine),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        q("rollback_failed", true),
        (IntentState::RollbackFailed, true)
    );
    assert_eq!(q("rolled_back", true), (IntentState::RolledBack, true));
    assert_eq!(q("uncertain", true), (IntentState::Recovering, false));
    assert_eq!(q("plan_not_loaded", true), (IntentState::Recovering, false));
    assert_eq!(q("rolled_back", false), (IntentState::RolledBack, false));
}

// ── The recovery run ────────────────────────────────────────────────────

fn recovering() -> IntentRow {
    IntentRow {
        recover_run_id: Some("recover-run".into()),
        ..executed(IntentState::Recovering)
    }
}

fn verdict_doc(outcome: &str, quarantine: bool) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": RECOVER_SCHEMA,
        "intent": ID,
        "plan_digest": digest(),
        "outcome": outcome,
        "quarantine": quarantine,
        "reason": "as found",
        "nothing_written": false,
        "logs": {},
        "recovered_at": "2026-12-13T12:00:00Z",
    }))
    .unwrap()
}

fn recover_ended(status: &str, verdict: Option<Found>) -> RecoverRunFound {
    RecoverRunFound {
        status: status.into(),
        finished_at: Some(ago(60)),
        tasks: BTreeMap::new(),
        verdict,
    }
}

fn recovered(run: Option<&RecoverRunFound>) -> (String, bool) {
    match settle_recover_run(&recovering(), run, now()) {
        ApplyStep::Wait(w) => (format!("wait: {w}"), false),
        ApplyStep::Move(m) => {
            assert_eq!(m.verdict.as_ref().unwrap()["recovered"], true);
            (m.to.as_str().to_string(), m.quarantine)
        }
    }
}

/// The recovery's verdict, each to its move; what is not one, the run's
/// own failure, and a verdict not this intent's are `rollback_failed`,
/// quarantined.
#[test]
fn a_recovery_s_verdict_says_where_the_intent_goes() {
    let v = |o: &str, q: bool| Some(Found::Bytes(verdict_doc(o, q)));
    let cases: Vec<(RecoverRunFound, (&str, bool))> = vec![
        (
            recover_ended("succeeded", v("rolled_back", false)),
            ("rolled_back", false),
        ),
        (
            recover_ended("succeeded", v("rolled_back", true)),
            ("rolled_back", true),
        ),
        (
            recover_ended("succeeded", v("succeeded", false)),
            ("succeeded", false),
        ),
        (
            recover_ended("failed", v("rollback_failed", true)),
            ("rollback_failed", true),
        ),
        (
            recover_ended("failed", v("uncertain", true)),
            ("rollback_failed", true),
        ),
        // A run that failed is not one that recovered, whatever it says.
        (
            recover_ended("failed", v("rolled_back", false)),
            ("rollback_failed", true),
        ),
        (
            recover_ended("succeeded", v("something new", false)),
            ("rollback_failed", true),
        ),
        (recover_ended("cancelled", None), ("rollback_failed", true)),
        (recover_ended("failed", None), ("rollback_failed", true)),
        (
            recover_ended("succeeded", Some(Found::Bytes(b"{}".to_vec()))),
            ("rollback_failed", true),
        ),
        (
            recover_ended("succeeded", Some(Found::TooLarge)),
            ("rollback_failed", true),
        ),
    ];
    for (run, want) in cases {
        let got = recovered(Some(&run));
        assert_eq!(
            (got.0.as_str(), got.1),
            want,
            "{} {:?}",
            run.status,
            run.verdict
        );
    }
    assert_eq!(recovered(None), ("rollback_failed".to_string(), true));
    // Another intent's, another plan's.
    for (key, value) in [
        ("intent", json!("int-2")),
        ("plan_digest", json!("ab".repeat(32))),
    ] {
        let mut doc: Value = serde_json::from_slice(&verdict_doc("rolled_back", false)).unwrap();
        doc[key] = value;
        let run = recover_ended(
            "succeeded",
            Some(Found::Bytes(serde_json::to_vec(&doc).unwrap())),
        );
        assert_eq!(
            recovered(Some(&run)),
            ("rollback_failed".to_string(), true),
            "{key}"
        );
    }
}

/// While the recovery goes, and its verdict not there yet within the read
/// grace, the intent waits; past the grace, `rollback_failed`. A verdict
/// that cannot be read for now (a read that failed, no store here) is
/// waited for whatever the grace.
#[test]
fn a_recovery_is_waited_for() {
    let going = RecoverRunFound {
        status: "running".into(),
        ..RecoverRunFound::default()
    };
    assert_eq!(recovered(Some(&going)).0, "wait: recovery run");
    for f in [Some(Found::NoStore), Some(Found::Failed)] {
        for status in ["succeeded", "failed"] {
            let mut late = recover_ended(status, f.clone());
            late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
            assert_eq!(
                recovered(Some(&late)).0,
                "wait: recover/verdict.json",
                "{f:?} {status}"
            );
        }
        let cancelled = recover_ended("cancelled", f.clone());
        assert_eq!(
            recovered(Some(&cancelled)),
            ("rollback_failed".to_string(), true)
        );
    }
    for f in [None, Some(Found::Absent)] {
        let run = recover_ended("succeeded", f.clone());
        assert_eq!(
            recovered(Some(&run)).0,
            "wait: recover/verdict.json",
            "{f:?}"
        );
        let mut late = run;
        late.finished_at = Some(ago(PLAN_READ_GRACE_SECS + 1));
        assert_eq!(
            recovered(Some(&late)),
            ("rollback_failed".to_string(), true),
            "{f:?}"
        );
    }
    // Only an intent recovering is settled so.
    for s in IntentState::ALL {
        if *s == IntentState::Recovering {
            continue;
        }
        let row = IntentRow {
            state: s.as_str().into(),
            ..recovering()
        };
        assert!(matches!(
            settle_recover_run(&row, None, now()),
            ApplyStep::Wait(_)
        ));
    }
}

/// The verdict this reads is the one `dagron-step-kube` writes.
#[test]
fn the_recovery_s_verdict_is_read_as_the_step_writes_it() {
    let docs = include_str!("../../../../dagron-step-kube/src/docs.rs");
    assert!(docs.contains(&format!(
        "pub const RECOVER_SCHEMA: &str = \"{RECOVER_SCHEMA}\";"
    )));
    assert!(docs.contains(&format!("pub const VERDICT: &str = \"{RECOVER_FILE}\";")));
    assert!(docs.contains(&format!(
        "`{RECOVER_TASK}` (recover) | `{RECOVER_TASK}/touched.json`, `{RECOVER_TASK}/{RECOVER_FILE}`"
    )));
    for outcome in ["rolled_back", "succeeded", "rollback_failed", "uncertain"] {
        assert!(docs.contains(&format!("`{outcome}`")), "{outcome}");
    }
}
