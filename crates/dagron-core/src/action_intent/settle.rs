//! What the action sweeper decides of an intent from what it read, as pure
//! functions: [`settle_plan_run`] (a `proposed` intent, from its plan run)
//! and [`settle_apply_run`] (one executed, from its apply run). dagron-api's
//! sweeper reads the datastore and the artifact store and passes what it
//! found; these decide, and are tested over the whole table without
//! Postgres or a store. The writes are `crate::db`'s, under the intent's
//! row lock, from the state these were given.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    check_step_digest, interim_decision, plan_expired, plan_expired_refusal, plan_run_failed,
    refusal, stamp, take_plan, within_read_grace, IntentRow, IntentState, PlanSettled, Refusal,
    CHECKS_TASK,
};

/// Who the sweeper is, as a settling, a move and its audit line name it
/// (`settled_by`): no session's subject is one (a subject is a user's id or
/// a token's `tok:` name).
pub const SWEEPER: &str = "system:action-sweeper";

/// The record the apply run's `record` task leaves: `record/action.json`,
/// of `dagron-step-kube`'s `docs::RECORD_SCHEMA` (a test holds the two
/// together).
pub const RECORD_TASK: &str = "record";
pub const RECORD_FILE: &str = "action.json";
pub const RECORD_SCHEMA: &str = "dagron.action.record/v1";
/// The most a record is read to: a drain's write log, with every pod it
/// evicted, is far under it.
pub const RECORD_MAX_BYTES: usize = 4 * 1024 * 1024;

/// How a run with `status` ended: `Some(true)` succeeded, `Some(false)`
/// ended any other way (failed, or cancelled, which is also how a run's
/// deadline ends it), and `None` where it has not ended, or where the
/// status is none [`crate::models::RunStatus`] knows. A settling is final,
/// so only a run the model calls ended settles an intent; anything else is
/// read again later.
pub fn run_ended(status: &str) -> Option<bool> {
    use crate::models::RunStatus;
    match status.parse::<RunStatus>() {
        Ok(RunStatus::Succeeded) => Some(true),
        Ok(s) if s.is_terminal() => Some(false),
        Ok(_) => None,
        Err(_) => {
            tracing::debug!(
                status,
                "a run's status is none this dagron knows: read again later"
            );
            None
        }
    }
}

/// What a read of one artifact found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// Its bytes.
    Bytes(Vec<u8>),
    /// Not in the store (not yet, or not here).
    Absent,
    /// This dagron-api keeps no artifact store.
    NoStore,
    /// Past what is read of it.
    TooLarge,
    /// The read failed: tried again later.
    Failed,
}

/// What the artifact index recorded of the plan as it was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Indexed {
    /// Its sha256, hex.
    Digest(String),
    /// A record, its write not finished.
    Writing,
    /// No record (not yet, or not here).
    Absent,
    /// The read failed: tried again later.
    Failed,
}

/// A plan run as the sweeper found it: its status, end and tasks, and what
/// it left, each read only where [`plan_run_reads`] asks for it (`None`
/// otherwise).
#[derive(Debug, Clone, Default)]
pub struct PlanRunFound {
    pub status: String,
    /// When it ended (RFC 3339), where it has.
    pub finished_at: Option<String>,
    /// Its failed tasks, by name.
    pub failed: Vec<String>,
    /// The status of its `plan` task.
    pub plan_task: Option<String>,
    /// `preconditions/checks.json`.
    pub checks: Option<Found>,
    /// `plan/plan.json`.
    pub plan: Option<Found>,
    /// The index's record of `plan/plan.json`.
    pub indexed: Option<Indexed>,
    /// `plan/plan.sha256`.
    pub step_digest: Option<Found>,
}

/// What a plan run of `status`, its tasks `failed`, is read for: the
/// preconditions' answers (it failed at them), and the plan with its two
/// witnesses (it succeeded).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanReads {
    pub checks: bool,
    pub plan: bool,
}

pub fn plan_run_reads(status: &str, failed: &[String]) -> PlanReads {
    let ended = run_ended(status);
    PlanReads {
        checks: ended == Some(false) && failed.iter().any(|t| t == CHECKS_TASK),
        plan: ended == Some(true),
    }
}

/// What the sweeper does with an intent, from what it found.
#[derive(Debug, Clone)]
pub enum PlanStep {
    /// Nothing yet: read again at the next pass. What it waits for.
    Wait(&'static str),
    /// Settle it so.
    Settle(PlanSettled),
}

/// What a `proposed` intent's plan run came to (`run`: `None`, the run is
/// gone), at `now`.
///
/// What is missing may only be missing here, or not yet: one replica that
/// has not caught up with another's store. So a plan, its witnesses or the
/// preconditions' answers that cannot be found are waited for, for
/// [`super::PLAN_READ_GRACE_SECS`] after the run ended, and refused only
/// after; a read that failed is tried again whenever. A store the sweeper
/// does not have (`Found::NoStore`) is never a reason to refuse: that is
/// the replica's want, not the plan's, so it is waited for, and only the
/// plan's time ends such an intent (`plan_expired`); dagron-api does not
/// start its sweeper without a store. What
/// was found and is wrong (another plan, a digest that is not the plan's,
/// a plan past its size) is refused at once. A run that ended with no end
/// time counts from when the sweeper first saw it ended
/// (`plan_run_ended_seen_at`), or, where it has not yet, from now.
///
/// The plan's time, from the proposal, bounds every wait: a plan past it is
/// refused [`refusal::PLAN_EXPIRED`], never decided, whatever is or is not
/// there yet. The caller checks it before reading the store, and reads
/// nothing then: so `detail.waiting_for` names only what the run's own
/// row tells, `plan run` where it had not ended, and is left out
/// otherwise. A run that failed says more, and is refused for that.
pub fn settle_plan_run(
    row: &IntentRow,
    run: Option<&PlanRunFound>,
    now: chrono::DateTime<chrono::Utc>,
) -> PlanStep {
    let Some(run) = run else {
        return PlanStep::Settle(PlanSettled::Refused(
            Refusal::new(refusal::PLAN_FAILED, "the plan run is gone")
                .with_detail(json!({ "run_status": null })),
        ));
    };
    let just_seen = stamp(now);
    let anchor = row.plan_run_ended_seen_at.as_deref().unwrap_or(&just_seen);
    let grace = within_read_grace(run.finished_at.as_deref(), anchor, now);
    let out_of_time = plan_expired(&row.plan_expires_at, now);
    let refused = |r: Refusal| PlanStep::Settle(PlanSettled::Refused(r));
    let missing = |what: &'static str, r: Refusal| {
        if grace {
            PlanStep::Wait(what)
        } else {
            refused(r)
        }
    };
    let ended = run_ended(&run.status);
    match ended {
        Some(true) | None if out_of_time => {
            let waiting = ended.is_none().then_some("plan run");
            let mut r = plan_expired_refusal(&row.plan_expires_at);
            if let (Some(waiting), Some(detail)) = (waiting, r.detail.as_object_mut()) {
                detail.insert("waiting_for".to_string(), json!(waiting));
            }
            return refused(r);
        }
        // The plan is the plan task's: a run that succeeded without it
        // succeeding (skipped, say) left no plan of its own.
        Some(true) if run.plan_task.as_deref() != Some("succeeded") => {
            return refused(
                Refusal::new(
                    refusal::PLAN_MISSING,
                    "the plan run succeeded and its plan task did not",
                )
                .with_detail(json!({ "plan_task": run.plan_task })),
            )
        }
        Some(true) => {}
        None => return PlanStep::Wait("plan run"),
        Some(false) => {
            // The preconditions' answers say which failed, where that task
            // is one that failed; else there are none to wait for.
            let checks = if run.failed.iter().any(|t| t == CHECKS_TASK) {
                match &run.checks {
                    Some(Found::Bytes(bytes)) => Some(bytes.as_slice()),
                    // Waited for, and tried again, within the grace and the
                    // plan's time; past either, the run's failure is the
                    // refusal, without the precondition's name.
                    Some(Found::Absent) if grace && !out_of_time => {
                        return PlanStep::Wait("preconditions/checks.json")
                    }
                    // A read that failed, or no store here: until the
                    // plan's time.
                    Some(Found::Failed | Found::NoStore) if !out_of_time => {
                        return PlanStep::Wait("preconditions/checks.json")
                    }
                    _ => None,
                }
            } else {
                None
            };
            return refused(plan_run_failed(&run.status, checks, &run.failed));
        }
    }
    let bytes = match &run.plan {
        Some(Found::Bytes(bytes)) => bytes.clone(),
        Some(Found::Absent) | None => {
            return missing(
                "plan/plan.json",
                Refusal::new(
                    refusal::PLAN_MISSING,
                    "the plan run succeeded and left no plan/plan.json",
                ),
            )
        }
        // This replica's want, not the plan's: waited for, until the
        // plan's time.
        Some(Found::NoStore) => return PlanStep::Wait("artifact store"),
        Some(Found::TooLarge) => {
            return refused(Refusal::new(
                refusal::PLAN_UNREADABLE,
                format!(
                    "plan/plan.json is past the {} bytes a plan may be",
                    super::PLAN_MAX_BYTES
                ),
            ))
        }
        // Logged where it failed; the next pass tries again.
        Some(Found::Failed) => return PlanStep::Wait("plan/plan.json"),
    };
    // A record this cannot read is refused for good (`intent_corrupt`), so
    // the intent ends, rather than tried again at every pass.
    let inputs: BTreeMap<String, String> = match serde_json::from_str(&row.inputs) {
        Ok(inputs) => inputs,
        Err(e) => return PlanStep::Settle(corrupt(row, "inputs", e)),
    };
    let plan = match take_plan(bytes, &row.id, &row.class, &row.target, &inputs) {
        Ok(plan) => plan,
        Err(r) => return refused(r),
    };
    // Two witnesses that these bytes are the ones the plan task wrote: the
    // digest the artifact index recorded as they were written (only the
    // run's own task and dagron-api write a compiled run's artifacts), and
    // the step's own sha256 of them, beside them.
    match &run.indexed {
        Some(Indexed::Digest(sha)) if sha.eq_ignore_ascii_case(&plan.digest) => {}
        Some(Indexed::Digest(_)) => {
            return refused(Refusal::new(
                refusal::PLAN_MISMATCH,
                "plan/plan.json is not the plan its task wrote: its sha256 is not the one \
                 recorded as it was written",
            ))
        }
        // Being written, or written where this replica's index is not yet.
        Some(Indexed::Writing | Indexed::Absent) | None => {
            return missing(
                "index record",
                Refusal::new(
                    refusal::PLAN_MISMATCH,
                    "plan/plan.json has no record of what was written",
                ),
            )
        }
        Some(Indexed::Failed) => return PlanStep::Wait("index record"),
    }
    match &run.step_digest {
        Some(Found::Bytes(line)) => {
            if let Err(r) = check_step_digest(line, &plan.digest) {
                return refused(r);
            }
        }
        Some(Found::NoStore) => return PlanStep::Wait("artifact store"),
        Some(Found::Absent) | None => {
            return missing(
                "plan/plan.sha256",
                Refusal::new(
                    refusal::PLAN_MISSING,
                    "the plan run left no plan/plan.sha256 beside its plan",
                ),
            )
        }
        Some(Found::TooLarge) => {
            return refused(Refusal::new(
                refusal::PLAN_MISMATCH,
                "plan/plan.sha256 is not the step's sha256 line of plan/plan.json",
            ))
        }
        Some(Found::Failed) => return PlanStep::Wait("plan/plan.sha256"),
    }
    let approval: crate::action::ApprovalSpec = match serde_json::from_str(&row.approval) {
        Ok(approval) => approval,
        Err(e) => return PlanStep::Settle(corrupt(row, "approval", e)),
    };
    match interim_decision(&plan.exceeds, &approval) {
        Ok(decision) => PlanStep::Settle(PlanSettled::Planned { plan, decision }),
        Err(e) => PlanStep::Settle(corrupt(row, "approval", e)),
    }
}

/// The refusal of an intent whose stored `field` cannot be read or used:
/// logged in full, and refused without the words of the error.
fn corrupt(row: &IntentRow, field: &str, e: impl std::fmt::Display) -> PlanSettled {
    tracing::error!(intent = %row.id, field, error = %e, "an intent's stored record cannot be used");
    PlanSettled::Refused(
        Refusal::new(
            refusal::INTENT_CORRUPT,
            format!("the intent's stored {field} cannot be read: propose again"),
        )
        .with_detail(json!({ "field": field })),
    )
}

/// Whether the sweeper is to write down that it saw a run ended now
/// (`*_run_ended_seen_at`): ended, with no end time that reads, and not
/// seen so before. The anchor is written once, so the read grace ends
/// however often the intent is read.
pub fn notes_ended(status: &str, finished_at: Option<&str>, seen: Option<&str>) -> bool {
    run_ended(status).is_some()
        && seen.is_none()
        && finished_at
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .is_none()
}

/// An apply run as the sweeper found it.
#[derive(Debug, Clone, Default)]
pub struct ApplyRunFound {
    pub status: String,
    /// When it ended (RFC 3339), where it has.
    pub finished_at: Option<String>,
    /// Each task's status, by name.
    pub tasks: BTreeMap<String, String>,
    /// Whether its gate was rejected for its time passing (the engine's
    /// sweep, [`crate::models::APPROVAL_TIMEOUT_DECIDER`]).
    pub gate_timed_out: bool,
    /// `record/action.json`, where [`apply_run_reads_record`] asks for it.
    pub record: Option<Found>,
}

/// Whether an apply run of `status`, its tasks `tasks`, is read for its
/// record: it ended, and its `record` task succeeded.
pub fn apply_run_reads_record(status: &str, tasks: &BTreeMap<String, String>) -> bool {
    run_ended(status).is_some() && tasks.get(RECORD_TASK).map(String::as_str) == Some("succeeded")
}

/// A move the sweeper makes of an executed intent.
#[derive(Debug, Clone, PartialEq)]
pub struct ApplySettled {
    pub to: IntentState,
    /// Where `to` is `refused`.
    pub refusal: Option<Refusal>,
    /// What the run said, kept with the intent (`action_intents.verdict`),
    /// where the move ends the apply's part; `None` for `verifying`.
    pub verdict: Option<Value>,
    /// The target is to be quarantined with the move (`action_quarantine`),
    /// its reason the verdict's: an undo or a recovery that could not leave
    /// it known.
    pub quarantine: bool,
}

/// What the sweeper does with an executed intent.
#[derive(Debug, Clone, PartialEq)]
pub enum ApplyStep {
    /// Nothing yet: what it waits for.
    Wait(&'static str),
    /// Move it so.
    Move(ApplySettled),
}

/// What became of an executed intent from its apply run (`run`: `None`,
/// the run is gone), at `now`. Only an intent `awaiting_approval`,
/// `applying` or `verifying` moves; any other waits.
///
/// - At its gate: the gate timed out, `approval_timeout`; the run ended
///   otherwise (cancelled, or gone) with its gate not passed and `apply`
///   never started (not there, `pending` or `skipped`), `refused`
///   [`refusal::NOT_APPLIED`]: nothing was applied. Ended any other way
///   while the intent still read its gate (the gate passed, or `apply` ran,
///   the intent not moved yet): `recovering`, as what it did is not known
///   (*decided*: fail closed).
/// - While the run goes: `applying → verifying` once `apply` succeeded.
/// - Once it ended, by its record (`record/action.json`, the run's own
///   account, of what its tasks left): `succeeded` (only where the run
///   did), `rolled_back`, `refused` ([`refusal::PLAN_DRIFT`], or
///   [`refusal::NOT_APPLIED`]) where nothing was written, and `rollback_failed`.
/// - A record that cannot be read for now (a read that failed, or no
///   store on this replica) is waited for whatever the read grace: an
///   outage of the store leaves the intent `applying` or `verifying`, its
///   target held, until the store answers.
/// - **`recovering`**, the target held, where the run does not say what it
///   did: it ended cancelled or past its deadline, its record did not run,
///   is not there past the read grace, is past its size or not a record, or
///   is not this intent's, or
///   it says `uncertain` (or its plan not loaded) and asks for the target to
///   be quarantined. The recovery run (A4.3b) then decides.
/// - A record that asks for quarantine with an end it knows
///   (`rollback_failed`, or `rolled_back` with what it cannot vouch for, a
///   drain's evictions): that end, the target quarantined with it.
pub fn settle_apply_run(
    row: &IntentRow,
    run: Option<&ApplyRunFound>,
    now: chrono::DateTime<chrono::Utc>,
) -> ApplyStep {
    use IntentState::*;
    let Some(state) = IntentState::parse(&row.state) else {
        return ApplyStep::Wait("a state this dagron knows");
    };
    if !matches!(state, AwaitingApproval | Applying | Verifying) {
        return ApplyStep::Wait("an apply run to settle");
    }
    let status = run.map(|r| r.status.as_str());
    let verdict = |outcome: Option<&str>, quarantine: Option<bool>, reason: &str| {
        Some(json!({
            "run_status": status,
            "outcome": outcome,
            "quarantine": quarantine,
            "reason": reason,
        }))
    };
    let recovering = |outcome: Option<&str>, quarantine: Option<bool>, reason: &str| {
        ApplyStep::Move(ApplySettled {
            to: Recovering,
            refusal: None,
            verdict: verdict(outcome, quarantine, reason),
            quarantine: false,
        })
    };
    let not_applied = |reason: &str| {
        ApplyStep::Move(ApplySettled {
            to: Refused,
            refusal: Some(
                Refusal::new(refusal::NOT_APPLIED, reason.to_string())
                    .with_detail(json!({ "run_status": status })),
            ),
            verdict: verdict(None, None, reason),
            quarantine: false,
        })
    };
    let Some(run) = run else {
        return if state == AwaitingApproval {
            not_applied(
                "the apply run is gone, and its gate was never approved: nothing was applied",
            )
        } else {
            recovering(
                None,
                None,
                "the apply run is gone: what it did is not known",
            )
        };
    };
    let task = |name: &str| run.tasks.get(name).map(String::as_str);
    if state == AwaitingApproval {
        if run.gate_timed_out {
            return ApplyStep::Move(ApplySettled {
                to: ApprovalTimeout,
                refusal: None,
                verdict: verdict(None, None, "nobody answered the gate in time"),
                quarantine: false,
            });
        }
        if run_ended(&run.status).is_none() {
            return ApplyStep::Wait("the gate's answer");
        }
        // Ended while the intent still reads its gate: nothing was applied
        // only where the gate did not pass and `apply` never started. Any
        // other end (the gate passed, or `apply` ran, as the intent was not
        // moved yet) is not known for sure: recovering, failing closed.
        let gate_passed = task(crate::action::GATE) == Some("succeeded");
        let apply_never_ran = matches!(task("apply"), None | Some("pending" | "skipped"));
        return if !gate_passed && apply_never_ran {
            not_applied(&format!(
                "the apply run ended {} at its gate, which was never approved: nothing was applied",
                run.status
            ))
        } else {
            recovering(
                None,
                None,
                "the apply run ended past its gate while the intent was still at it: what it did \
                 is not known",
            )
        };
    }
    if run_ended(&run.status).is_none() {
        if state == Applying && task("apply") == Some("succeeded") {
            return ApplyStep::Move(ApplySettled {
                to: Verifying,
                refusal: None,
                verdict: None,
                quarantine: false,
            });
        }
        return ApplyStep::Wait("apply run");
    }
    if run.status == "cancelled" {
        return recovering(
            None,
            None,
            "the apply run ended cancelled, or past its deadline: what it did is not known",
        );
    }
    let just_seen = stamp(now);
    let anchor = row.apply_run_ended_seen_at.as_deref().unwrap_or(&just_seen);
    let grace = within_read_grace(run.finished_at.as_deref(), anchor, now);
    match task(RECORD_TASK) {
        Some("succeeded") => {}
        // The run ended and its record (an `on_exit` task) has not, yet:
        // waited for within the read grace.
        Some("pending" | "ready" | "running") if grace => return ApplyStep::Wait("record task"),
        _ => {
            return recovering(
                None,
                None,
                "the apply run's record did not run: what it did is not known",
            )
        }
    }
    let bytes =
        match &run.record {
            Some(Found::Bytes(bytes)) => bytes,
            Some(Found::Absent) | None if grace => return ApplyStep::Wait("record/action.json"),
            // A read that failed, or no store here: what the record says
            // cannot be told yet, not that it is wrong. Waited for, whatever
            // the grace (the target held as `recovering` would hold it),
            // until the store answers.
            Some(Found::Failed | Found::NoStore) => return ApplyStep::Wait("record/action.json"),
            Some(Found::TooLarge) => {
                return recovering(
                    None,
                    None,
                    "the apply run's record/action.json is past what is read of it",
                )
            }
            _ => return recovering(
                None,
                None,
                "the apply run's record/action.json could not be read: what it did is not known",
            ),
        };
    #[derive(Deserialize)]
    struct RecordHead {
        schema: String,
        intent: String,
        outcome: String,
        quarantine: bool,
        #[serde(default)]
        plan: Value,
        #[serde(default)]
        drift: Value,
    }
    let Ok(record) = serde_json::from_slice::<RecordHead>(bytes) else {
        return recovering(
            None,
            None,
            "the apply run's record/action.json is not a record",
        );
    };
    let outcome = Some(record.outcome.as_str());
    let quarantine = Some(record.quarantine);
    if record.schema != RECORD_SCHEMA || record.intent != row.id {
        return recovering(
            outcome,
            quarantine,
            "the apply run's record/action.json is not this intent's record",
        );
    }
    let digest = record.plan.get("digest").and_then(Value::as_str);
    if digest.is_none() || digest != row.plan_digest.as_deref() {
        return recovering(
            outcome,
            quarantine,
            "the apply run's record is of another plan than the intent's",
        );
    }
    // A record that asks for quarantine: its undo failed, or it rolled
    // back what it cannot vouch for (a drain's evictions not known), and
    // the target is quarantined with that end; anything else it cannot
    // tell (`uncertain`, its plan not loaded) is recovered.
    if record.quarantine {
        let to = match record.outcome.as_str() {
            "rollback_failed" => RollbackFailed,
            "rolled_back" => RolledBack,
            _ => {
                return recovering(
                    outcome,
                    quarantine,
                    "the apply run could not tell what it did, and asks for its target to \
                     be quarantined: it is recovered",
                )
            }
        };
        return ApplyStep::Move(ApplySettled {
            to,
            refusal: None,
            verdict: verdict(
                outcome,
                quarantine,
                "the apply run asks for its target to be quarantined",
            ),
            quarantine: true,
        });
    }
    let moved = |to: IntentState, reason: &str| {
        ApplyStep::Move(ApplySettled {
            to,
            refusal: None,
            verdict: verdict(outcome, quarantine, reason),
            quarantine: false,
        })
    };
    match record.outcome.as_str() {
        "succeeded" if run.status == "succeeded" => moved(Succeeded, "applied and verified"),
        "rolled_back" => moved(RolledBack, "the change was undone to the plan's before"),
        "rollback_failed" => moved(RollbackFailed, "the undo failed"),
        "refused" if state == Applying => {
            let reasons = record.drift.get("reasons").cloned().unwrap_or(Value::Null);
            let reason = "the target moved since the plan was made: nothing was written";
            ApplyStep::Move(ApplySettled {
                to: Refused,
                refusal: Some(
                    Refusal::new(refusal::PLAN_DRIFT, format!("{reason}; propose again"))
                        .with_detail(json!({ "reasons": reasons })),
                ),
                verdict: verdict(outcome, quarantine, reason),
                quarantine: false,
            })
        }
        "not_applied" | "plan_not_loaded" if state == Applying => {
            let reason = format!(
                "the apply run ended {} having applied nothing ({})",
                run.status, record.outcome
            );
            ApplyStep::Move(ApplySettled {
                to: Refused,
                refusal: Some(
                    Refusal::new(refusal::NOT_APPLIED, format!("{reason}: propose again"))
                        .with_detail(json!({ "run_status": status, "outcome": record.outcome })),
                ),
                verdict: verdict(outcome, quarantine, &reason),
                quarantine: false,
            })
        }
        _ => recovering(
            outcome,
            quarantine,
            "the apply run's record does not say the change is done or undone",
        ),
    }
}

/// Where the recovery run leaves its verdict: `recover/verdict.json`, of
/// `dagron-step-kube`'s `docs::RECOVER_SCHEMA` (a test holds the two
/// together).
pub const RECOVER_TASK: &str = "recover";
pub const RECOVER_FILE: &str = "verdict.json";
pub const RECOVER_SCHEMA: &str = "dagron.action.recover/v1";

/// A recovery run as the sweeper found it.
#[derive(Debug, Clone, Default)]
pub struct RecoverRunFound {
    pub status: String,
    /// When it ended (RFC 3339), where it has.
    pub finished_at: Option<String>,
    /// Each task's status, by name.
    pub tasks: BTreeMap<String, String>,
    /// `recover/verdict.json`, read once the run ended.
    pub verdict: Option<Found>,
}

/// What became of a `recovering` intent from its recovery run (`run`:
/// `None`, the run is gone), at `now`: its verdict's outcome, held to the
/// intent and its plan's digest, where the run succeeded: `rolled_back`,
/// `succeeded`; `rollback_failed` (quarantined) where the verdict says it,
/// or `uncertain`, or anything this does not read as one of those. The run's
/// own failure (cancelled, past its deadline, failed), a verdict not there
/// past the read grace, one not this intent's or not of this plan: also
/// `rollback_failed`, quarantined; a verdict that cannot be read for now (a
/// read that failed, no store here) is waited for until the store answers,
/// unless the run ended cancelled. A recovery is not tried twice
/// (*decided*): a second automatic try at a target in an unknown state is
/// what quarantine is there to stop.
pub fn settle_recover_run(
    row: &IntentRow,
    run: Option<&RecoverRunFound>,
    now: chrono::DateTime<chrono::Utc>,
) -> ApplyStep {
    use IntentState::*;
    if IntentState::parse(&row.state) != Some(Recovering) {
        return ApplyStep::Wait("a recovery to settle");
    }
    let status = run.map(|r| r.status.as_str());
    let failed = |outcome: Option<&str>, reason: &str| {
        ApplyStep::Move(ApplySettled {
            to: RollbackFailed,
            refusal: None,
            verdict: Some(json!({
                "run_status": status,
                "outcome": outcome,
                "quarantine": true,
                "reason": reason,
                "recovered": true,
            })),
            quarantine: true,
        })
    };
    let Some(run) = run else {
        return failed(
            None,
            "the recovery run is gone: what the target is is not known",
        );
    };
    if run_ended(&run.status).is_none() {
        return ApplyStep::Wait("recovery run");
    }
    let just_seen = stamp(now);
    let grace = within_read_grace(run.finished_at.as_deref(), &just_seen, now);
    let bytes =
        match &run.verdict {
            Some(Found::Bytes(b)) => b,
            Some(Found::Absent) | None if grace && run.status == "succeeded" => {
                return ApplyStep::Wait("recover/verdict.json")
            }
            // A read that failed, or no store here: what the verdict says
            // cannot be told yet. Waited for, whatever the grace, until the
            // store answers (as an apply run's record is).
            Some(Found::Failed | Found::NoStore) if run.status != "cancelled" => {
                return ApplyStep::Wait("recover/verdict.json")
            }
            _ if run.status == "cancelled" => return failed(
                None,
                "the recovery run ended cancelled, or past its deadline: what the target is is \
                 not known",
            ),
            _ => {
                return failed(
                    None,
                    "the recovery run left no verdict that can be read: what the target is is not \
                 known",
                )
            }
        };
    #[derive(Deserialize)]
    struct VerdictHead {
        schema: String,
        intent: String,
        plan_digest: String,
        outcome: String,
        quarantine: bool,
        reason: String,
    }
    let Ok(v) = serde_json::from_slice::<VerdictHead>(bytes) else {
        return failed(None, "the recovery's verdict is not one");
    };
    let outcome = Some(v.outcome.as_str());
    if v.schema != RECOVER_SCHEMA
        || v.intent != row.id
        || Some(v.plan_digest.as_str()) != row.plan_digest.as_deref()
    {
        return failed(
            outcome,
            "the recovery's verdict is not this intent's, or not of its plan",
        );
    }
    let to = match v.outcome.as_str() {
        "rolled_back" if run.status == "succeeded" => RolledBack,
        "succeeded" if run.status == "succeeded" => Succeeded,
        _ => return failed(outcome, &v.reason),
    };
    ApplyStep::Move(ApplySettled {
        to,
        refusal: None,
        verdict: Some(json!({
            "run_status": run.status,
            "outcome": v.outcome,
            "quarantine": v.quarantine,
            "reason": v.reason,
            "recovered": true,
        })),
        quarantine: v.quarantine,
    })
}

/// The default seconds between two passes of the action sweeper.
pub const DEFAULT_SWEEP_SECS: u64 = 10;
/// The longest the passes may be set apart: an hour.
pub const MAX_SWEEP_SECS: u64 = 3600;

/// `DAGRON_ACTIONS_SWEEP_SECS`, read: unset or empty is
/// [`DEFAULT_SWEEP_SECS`]; `0` turns the sweeper off; a value that is not a
/// whole number of seconds up to [`MAX_SWEEP_SECS`] is an error, never a
/// default.
pub fn sweep_secs(raw: Option<&str>) -> anyhow::Result<u64> {
    let Some(raw) = raw.filter(|r| !r.trim().is_empty()) else {
        return Ok(DEFAULT_SWEEP_SECS);
    };
    let secs: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("DAGRON_ACTIONS_SWEEP_SECS '{raw}' is not a whole number of seconds")
    })?;
    if secs > MAX_SWEEP_SECS {
        anyhow::bail!(
            "DAGRON_ACTIONS_SWEEP_SECS is {secs}: the action sweeper runs every 1 to \
             {MAX_SWEEP_SECS} seconds, or 0 for not at all"
        );
    }
    Ok(secs)
}

/// The default days a decided plan's bytes are kept with its decision once
/// its intent is final.
pub const DEFAULT_PLAN_RETENTION_DAYS: u32 = 90;
/// The longest they may be kept by the setting: ten years.
pub const MAX_PLAN_RETENTION_DAYS: u32 = 3650;

/// `DAGRON_ACTIONS_PLAN_RETENTION_DAYS`, read: unset or empty is
/// [`DEFAULT_PLAN_RETENTION_DAYS`]; `0` keeps them for good; a value that
/// is not a whole number of days up to [`MAX_PLAN_RETENTION_DAYS`] is an
/// error, never a default.
pub fn plan_retention_days(raw: Option<&str>) -> anyhow::Result<u32> {
    let Some(raw) = raw.filter(|r| !r.trim().is_empty()) else {
        return Ok(DEFAULT_PLAN_RETENTION_DAYS);
    };
    let days: u32 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("DAGRON_ACTIONS_PLAN_RETENTION_DAYS '{raw}' is not a whole number of days")
    })?;
    if days > MAX_PLAN_RETENTION_DAYS {
        anyhow::bail!(
            "DAGRON_ACTIONS_PLAN_RETENTION_DAYS is {days}: a decided plan is kept 1 to \
             {MAX_PLAN_RETENTION_DAYS} days after its intent ended, or 0 for good"
        );
    }
    Ok(days)
}

#[cfg(test)]
mod tests;
