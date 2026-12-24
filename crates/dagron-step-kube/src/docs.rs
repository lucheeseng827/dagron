//! The documents the step leaves in a run's artifacts, one per operation.
//!
//! | Task (op) | Artifact | What it is |
//! |---|---|---|
//! | `snapshot` | `snapshot/snapshot.json` | [`Snapshot`] |
//! | `preconditions` (check) | `preconditions/checks.json` | [`Checks`] |
//! | `plan` (plan) | `plan/plan.json`, `plan/plan.sha256` | [`Plan`], `sha256sum` line |
//! | `plan` (load-plan) | the same two, the plan run's bytes | |
//! | `drift_check` | `drift_check/drift.json` | [`Drift`] |
//! | `apply` | `apply/touched.json` | [`WriteLog`] |
//! | `verify` | `verify/verdict.json` | [`Verdict`] |
//! | `rollback` | `rollback/touched.json`, `rollback/rollback.json` | [`WriteLog`], [`RollbackDoc`] |
//! | `apply`, `rollback` (a second attempt) | `<task>/retry_refused.json` | why it did not start |
//! | `record` | `record/action.json` | [`Record`] |
//! | `recover` (recover) | `recover/touched.json`, `recover/verdict.json` | [`WriteLog`], [`RecoverDoc`] |
//! | `plan` (plan-rollback) | `plan/plan.json`, `plan/plan.sha256` | [`Plan`] (with `rolls_back`) |
//!
//! **The write log** ([`WriteLog`], `touched.json`) is the one a recovery
//! reads. `apply` and `rollback` put it, with no entry, before anything
//! else, and send nothing if they could not. Every write to the cluster is
//! then in it twice over: an entry is put, with `state: attempted`,
//! *before* the write is sent, and the step does not send the write unless
//! that put succeeded; once the API server has answered, the entry is put
//! again with its outcome. So:
//!
//! - a log with no entry, or only `not_written` ones: the task's own word
//!   that it attempted no write that changed anything (the one "no
//!   mutation");
//! - no `touched.json` at all (missing or unreadable): not known — the
//!   task may not have run, or the log may be lost; uncertain, never
//!   "nothing written";
//! - an entry still `attempted`: the write may or may not have committed
//!   (the step died, or its put failed, after sending it) — uncertain;
//! - `uncertain`: the answer does not establish whether it was written (a
//!   408, a 5xx, a lost connection, or an eviction refusal that may come
//!   after the server changed something) — uncertain;
//! - `not_written`: the refusal establishes that the operation changed
//!   nothing (a patch's precondition or a gone object; an eviction's
//!   budget refusal, 429, which the server makes before it writes);
//! - `refused_budget_maybe_debited`: an eviction refused with a 404 or 409
//!   (its pod gone, made again, or changed since it was read), settled once
//!   the pod was read again: that try did not evict it, and the API server may have
//!   taken a disruption from its budget first, which the budget holds until
//!   it expires. Not uncertain, and not "nothing changed" either;
//! - `completed`: it was written.
//!
//! A reconciler that finds a log ending `attempted` or `uncertain`, or no
//! log at all, reads the object against the plan's
//! `before`/`after_digest` rather than trust the log's silence.
//!
//! **A second attempt** of `apply` or `rollback` (the engine retried the
//! task, or its pod was evicted) never overwrites a log an earlier attempt
//! left with an entry in it, nor one it cannot read: it refuses
//! (`write_log_failed`), writes nothing to the cluster, and leaves
//! `retry_refused.json` beside the log where it can. The earlier attempt's
//! log stands as its evidence; the rollback judges the target by the
//! cluster, and the record says `uncertain` (to be quarantined) unless the
//! rollback proved the target as before. A log with no entry is an earlier
//! attempt's word that it sent nothing, and a second attempt starts over it.
//!
//! An eviction a budget refuses (429) is tried again on the same entry:
//! `retries` counts the tries after the first, `attempted_at` is the first
//! and `answered_at` the last answer. Each try puts the entry, `attempted`,
//! before it is sent; a 429 is not put on its own (the next try's marker,
//! or the log's end, carries it), so the log kept between two tries says
//! `attempted`, which a reader takes as uncertain, never as nothing. Only a
//! try a 429 answered is tried again on its entry: after any other answer
//! the next try is an entry of its own, so no later answer erases what an
//! earlier try may have done.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::with::{BlastRadius, Class, ObjectRef};

pub const SNAPSHOT: &str = "snapshot.json";
pub const CHECKS: &str = "checks.json";
pub const PLAN: &str = "plan.json";
pub const PLAN_SHA256: &str = "plan.sha256";
pub const DRIFT: &str = "drift.json";
pub const TOUCHED: &str = "touched.json";
pub const VERDICT: &str = "verdict.json";
pub const ROLLBACK: &str = "rollback.json";
pub const RECORD: &str = "action.json";
/// What a second attempt of `apply` or `rollback` leaves where it refused
/// to start over an earlier attempt's write log.
pub const RETRY_REFUSED: &str = "retry_refused.json";
/// `retry_refused.json`'s `kind`: an earlier attempt's log with an entry in
/// it was found ...
pub const RETRY_EARLIER_ATTEMPT: &str = "earlier_attempt";
/// ... or the log could not be read, or read as a log.
pub const RETRY_LOG_UNREADABLE: &str = "log_unreadable";
/// What an approval gate with `binds` publishes under its own name.
pub const APPROVED: &str = "approved.sha256";

pub const SNAPSHOT_SCHEMA: &str = "dagron.action.snapshot/v1";
pub const PLAN_SCHEMA: &str = "dagron.action.plan/v1";
pub const WRITES_SCHEMA: &str = "dagron.action.writes/v1";
pub const VERDICT_SCHEMA: &str = "dagron.action.verdict/v1";
pub const ROLLBACK_SCHEMA: &str = "dagron.action.rollback/v1";
pub const RECORD_SCHEMA: &str = "dagron.action.record/v1";
pub const RECOVER_SCHEMA: &str = "dagron.action.recover/v1";

/// An object as a task read it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema: String,
    pub class: Class,
    pub object: ObjectRef,
    pub exists: bool,
    #[serde(default)]
    pub uid: Option<String>,
    #[serde(default)]
    pub resource_version: Option<String>,
    #[serde(default)]
    pub generation: Option<i64>,
    /// The fields the class may change (`objects::class_fields`).
    pub fields: Value,
    /// The digest of `fields` (`json::digest`).
    pub field_digest: String,
    pub taken_at: String,
}

/// One precondition's answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckResult {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

/// `preconditions/checks.json`: each precondition run, in order, up to the
/// first that failed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checks {
    pub passed: bool,
    pub checks: Vec<CheckResult>,
}

/// One limit of `blast_radius.limits` against the plan's number.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LimitCheck {
    pub name: String,
    pub limit: f64,
    /// `null` where the number has no value (a ratio of a change from 0).
    pub actual: Option<f64>,
    pub within: bool,
}

/// The blast radius, declared and computed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanBlastRadius {
    pub declared: BlastRadius,
    pub computed: Value,
}

/// `plan/plan.json`: what the apply run applies, and what the approval
/// binds. Its sha256 is the plan's digest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub schema: String,
    pub class: Class,
    pub target: String,
    pub intent: String,
    /// The inputs the plan was made for; the apply run must be given the
    /// same.
    pub inputs: BTreeMap<String, String>,
    pub object: ObjectRef,
    /// The before-snapshot: what drift is judged against and what a rollback
    /// restores.
    pub before: Snapshot,
    /// The change, as the class says it (`{"replicas": 5}`, the restart's
    /// timestamp, the revision's template, the pods to evict).
    pub change: Value,
    /// The class's fields as the change leaves them, and their digest.
    pub after_fields: Value,
    pub after_digest: String,
    /// What the server-side dry run (`dryRun=All`) answered.
    pub dry_run: Value,
    /// Each field that changes: `{path, before, after}`.
    pub diff: Vec<Value>,
    pub blast_radius: PlanBlastRadius,
    pub limits: Vec<LimitCheck>,
    /// The limits the plan passes: a plan with any needs a human, and the
    /// step refuses to apply it without an approval gate.
    pub exceeds: Vec<String>,
    pub planned_at: String,
    /// A rollback intent's plan (`plan-rollback`): the intent it undoes,
    /// and its plan run and digest, whose `before` this plans back to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rolls_back: Option<Value>,
}

/// `drift_check/drift.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Drift {
    /// `ok` or `refused`.
    pub outcome: String,
    pub reasons: Vec<String>,
    pub now: Option<Snapshot>,
}

/// What became of one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteState {
    /// Recorded before the write was sent; no answer recorded since.
    Attempted,
    /// The API server took it.
    Completed,
    /// Refused, in a way that establishes the operation changed nothing.
    NotWritten,
    /// The answer does not establish whether it was written: a 408, a 5xx,
    /// a lost connection, or an eviction refusal that may follow a write
    /// of the server's own.
    Uncertain,
    /// An eviction refused with a 404 or 409 (its pod gone, made again
    /// under its name, or changed since it was read): that try did not
    /// evict it. The API server takes a disruption from the pod's budget
    /// (`checkAndDecrement`) before the delete that finds the pod gone or
    /// checks the preconditions (`addConditionAndDeletePod`, Kubernetes 1.31
    /// `pkg/registry/core/pod/storage/eviction.go`), and the budget holds
    /// it until it expires. It is not `not_written`, and it does not
    /// quarantine the run, because nothing it may have changed needs a
    /// human: the debit is temporary (the disruption controller drops a
    /// `disruptedPods` entry it does not see deleted, about two minutes on,
    /// and the budget is given back), and of the pod, the server may at
    /// most have set its `DisruptionTarget` status condition (written by
    /// `addConditionAndDeletePod` just before a delete the precondition
    /// then refused): status, not spec, and the pod still runs as judged.
    /// The pod itself is read again before this is written: one still there
    /// is still to evict (or not) on its own terms. Written only once the
    /// pod was read again; the refusal is `uncertain` until then.
    #[serde(rename = "refused_budget_maybe_debited")]
    BudgetMaybeDebited,
}

/// The object a write was to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteObject {
    /// `Deployment`, `StatefulSet`, `DaemonSet`, `Node` or `Pod`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
}

/// One write, in the order made.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriteEntry {
    pub seq: u32,
    /// `patch`, `patch_scale` (the `scale` subresource) or `evict`.
    pub call: String,
    pub object: WriteObject,
    /// The resourceVersion the write was made from, and carried as its
    /// precondition: for an eviction, the pod's as read just before the try
    /// (the last try's, where a 429 had it tried again on this entry). On
    /// the unready-pod path the API server holds the eviction to its own
    /// read instead (README, "drain").
    #[serde(default)]
    pub from_resource_version: Option<String>,
    /// What was sent: the merge patch, or `null` for an eviction.
    pub change: Value,
    pub state: WriteState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The first try.
    pub attempted_at: String,
    /// The last answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_at: Option<String>,
    /// Tries after the first (an eviction a budget refused for now).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retries: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// `apply/touched.json`, `rollback/touched.json`: the write log, as the
/// module docs say.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriteLog {
    pub schema: String,
    pub class: Class,
    pub target: String,
    pub intent: String,
    /// The task that wrote it (`apply`, `rollback`).
    pub task: String,
    pub writes: Vec<WriteEntry>,
    /// Whether the task finished everything it set out to write.
    pub complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl WriteLog {
    /// Whether any write may have reached the cluster
    /// (`refused_budget_maybe_debited` counts: a budget may have taken a
    /// disruption for it).
    pub fn maybe_written(&self) -> bool {
        self.writes
            .iter()
            .any(|w| w.state != WriteState::NotWritten)
    }

    /// Whether some write's outcome is not known.
    pub fn uncertain(&self) -> bool {
        self.writes
            .iter()
            .any(|w| matches!(w.state, WriteState::Attempted | WriteState::Uncertain))
    }
}

/// `verify/verdict.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Verdict {
    pub schema: String,
    /// `pass` or `fail`.
    pub verdict: String,
    pub checks: Vec<CheckResult>,
    pub elapsed_secs: u64,
    pub timeout_secs: u64,
    /// The last error a round met (a read or a check that failed), where one
    /// did: such a round did not pass, and verify asked again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// `rollback/rollback.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RollbackDoc {
    pub schema: String,
    /// `restored`, `already_as_before`, `nothing_applied`, `refused`.
    pub outcome: String,
    /// The target must be quarantined: a human finishes the job.
    pub quarantine: bool,
    pub reason: String,
    /// Why `apply/touched.json` could not be read, where it could not: the
    /// rollback then took apply to have maybe written, and judged by the
    /// cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_log_error: Option<String>,
}

/// `record/action.json`: the run's account of the action, from what its
/// tasks left.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub schema: String,
    pub workflow: String,
    pub intent: String,
    pub class: Class,
    pub target: String,
    pub plan: Value,
    pub approval: Value,
    pub drift: Value,
    pub apply: Value,
    pub verify: Value,
    pub rollback: Value,
    /// `succeeded`, `rolled_back`, `rollback_failed`, `refused`,
    /// `not_applied`, `plan_not_loaded`, or `uncertain` (an artifact the
    /// record could not read (`unknown`), a write whose
    /// outcome no task recorded, no verdict and no rollback after one, no
    /// `apply/touched.json` where the drift check cleared the apply, or a
    /// second attempt of apply that refused to start over the first's log).
    pub outcome: String,
    pub quarantine: bool,
    /// The artifacts the record could not read, or read as their document,
    /// and why: any makes the outcome `uncertain`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown: Vec<String>,
    /// Pods a drain evicted, where a rollback ran: an uncordon brings none
    /// back, so a `rolled_back` drain still moved them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evicted_irreversibly: Option<u64>,
    /// Per task (`apply`, `rollback`) whose second attempt refused to
    /// start: its `kind` (`earlier_attempt`, `log_unreadable`) and what it
    /// says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_refused: Option<Value>,
    pub recorded_at: String,
}

/// `recover/verdict.json`: what a recovery found the target to be, and
/// did, after an apply run that ended without saying what it did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecoverDoc {
    pub schema: String,
    pub intent: String,
    /// The plan's digest, as the recovery run was given it.
    pub plan_digest: String,
    /// `rolled_back` (the target is as the plan's before: nothing was
    /// written, or it was undone), `succeeded` (it is as the plan's after,
    /// and the checks pass), `rollback_failed` (an undo was tried and did
    /// not take), or `uncertain` (what it is cannot be told, or it is
    /// neither and is not this recovery's to overwrite).
    pub outcome: String,
    /// The target is to be quarantined: a human finishes the job.
    pub quarantine: bool,
    pub reason: String,
    /// The apply run's write log said, conclusively, that nothing was
    /// written (no entry, or only `not_written` ones).
    pub nothing_written: bool,
    /// What the logs it read said: `{apply, rollback}`, each `missing`,
    /// `unreadable`, `nothing`, `written` or `uncertain`.
    pub logs: Value,
    /// The checks run where the target was found as the plan's after.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<CheckResult>,
    pub recovered_at: String,
}
