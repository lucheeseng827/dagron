//! An action's **intent**: one caller's request to run an action workflow
//! (`crate::action`) on one target, with the inputs, the reason and the
//! incident it gave. It is recorded once and never changed but for its
//! state, which moves only forward, along [`IntentState::may_move_to`].
//!
//! ```text
//! proposed ─▶ planned ─▶ denied
//!    │           │
//!    │           └─▶ awaiting_execute ─▶ awaiting_approval ─▶ rejected | approval_timeout
//!    │                      │                    │
//!    │                      └────────────────────┴─▶ applying ─▶ verifying ─▶ succeeded
//!    │                                                   │            │
//!    │                                                   ├────────────┴─▶ rolled_back | rollback_failed
//!    │                                                   └─▶ recovering ─▶ succeeded | rolled_back | rollback_failed
//!    └─▶ refused   (and from any state before `verifying`)
//!
//! proposed | awaiting_execute | awaiting_approval ─▶ withdrawn   (by its proposer, or an admin)
//! ```
//!
//! What this module holds is what is true of an intent wherever it is
//! stored: its states and the moves between them, the decision a plan is
//! given, the refusals an API answers with (each a code a caller can act
//! on), the plan's check against the intent it was made for, and the
//! outbox events (`action.*`) each change writes. The tables are
//! Postgres's (`migrations_pg/129_action_intents.sql`), as only the
//! Postgres build saves an action workflow; the reads and writes are
//! `crate::db`'s there.
//!
//! **The decision, until the policy is built.** The policy that judges a
//! plan (typed limits, window budgets, CEL: docs/AGENT-ACTUATOR.md §8.3, A3)
//! is not built. Until it is, every plan is given [`Decision::Approve`] by
//! [`INTERIM_POLICY`]: nothing is applied without a person other than the
//! one who asked, whatever the plan's numbers. The limits a plan passes
//! (`exceeds`) are kept as the decision's reasons.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The states of an intent, as stored (`action_intents.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentState {
    /// Recorded, and its plan run started; the plan is not known yet.
    Proposed,
    /// The plan run made a plan of the intent's own: its digest is known,
    /// and it waits for the decision.
    Planned,
    /// The decision refused the plan. Final.
    Denied,
    /// The decision let the plan be applied (by itself, or with a human's
    /// approval); nothing is applied until the caller asks.
    AwaitingExecute,
    /// The apply run waits at its gate for a human.
    AwaitingApproval,
    /// The human said no. Final.
    Rejected,
    /// Nobody answered the gate in time, which is a no. Final.
    ApprovalTimeout,
    /// The apply run is past its gate (or has none) and changing the target.
    Applying,
    /// The change was written; its checks run.
    Verifying,
    /// The apply run ended without saying what it did (cancelled, past its
    /// deadline, its record missing or unreadable, or one that asks for
    /// quarantine): the target is held until the intent is recovered
    /// (A4.3b) or a human ends it.
    Recovering,
    /// Applied and verified. Final.
    Succeeded,
    /// A failed apply or verify was undone to the plan's before-snapshot.
    /// Final.
    RolledBack,
    /// The undo failed: the target is to be quarantined. Final.
    RollbackFailed,
    /// Refused at a gate of its own, with the reason
    /// (`action_intents.refusal`): its plan failed or did not match it, and
    /// (later) a digest mismatch, an expired plan, a held or quarantined
    /// target, drift. Final.
    Refused,
    /// Withdrawn before anything was applied, by its proposer or an admin:
    /// what frees its target and its proposer's place before its plan's
    /// time passes. Final.
    Withdrawn,
}

impl IntentState {
    /// Every state, in the order the diagram reads.
    pub const ALL: &'static [IntentState] = &[
        IntentState::Proposed,
        IntentState::Planned,
        IntentState::Denied,
        IntentState::AwaitingExecute,
        IntentState::AwaitingApproval,
        IntentState::Rejected,
        IntentState::ApprovalTimeout,
        IntentState::Applying,
        IntentState::Verifying,
        IntentState::Recovering,
        IntentState::Succeeded,
        IntentState::RolledBack,
        IntentState::RollbackFailed,
        IntentState::Refused,
        IntentState::Withdrawn,
    ];

    /// As stored.
    pub fn as_str(self) -> &'static str {
        match self {
            IntentState::Proposed => "proposed",
            IntentState::Planned => "planned",
            IntentState::Denied => "denied",
            IntentState::AwaitingExecute => "awaiting_execute",
            IntentState::AwaitingApproval => "awaiting_approval",
            IntentState::Rejected => "rejected",
            IntentState::ApprovalTimeout => "approval_timeout",
            IntentState::Applying => "applying",
            IntentState::Verifying => "verifying",
            IntentState::Recovering => "recovering",
            IntentState::Succeeded => "succeeded",
            IntentState::RolledBack => "rolled_back",
            IntentState::RollbackFailed => "rollback_failed",
            IntentState::Refused => "refused",
            IntentState::Withdrawn => "withdrawn",
        }
    }

    /// A stored state. `None` for a text that is none: a reader that finds
    /// one takes the intent for nothing it can act on.
    pub fn parse(s: &str) -> Option<IntentState> {
        IntentState::ALL.iter().copied().find(|st| st.as_str() == s)
    }

    /// Whether nothing comes after this state.
    pub fn is_final(self) -> bool {
        self.next().is_empty()
    }

    /// Whether an intent executed and now in this state is answered, by a
    /// repeat of its execute, with its one apply run: at its gate, applying
    /// or verifying, or ended by what its apply run did. An intent that
    /// ended any other way (withdrawn, rejected, its gate's time passed,
    /// refused) is not: a repeat is `not_executable`.
    pub fn answers_a_repeated_execute(self) -> bool {
        use IntentState::*;
        matches!(
            self,
            AwaitingApproval
                | Applying
                | Verifying
                | Recovering
                | Succeeded
                | RolledBack
                | RollbackFailed
        )
    }

    /// The states this one may move to.
    pub fn next(self) -> &'static [IntentState] {
        use IntentState::*;
        match self {
            Proposed => &[Planned, Refused, Withdrawn],
            Planned => &[Denied, AwaitingExecute, Refused],
            AwaitingExecute => &[AwaitingApproval, Applying, Refused, Withdrawn],
            // `recovering` where its apply run ended past the gate before
            // the intent was moved off it.
            AwaitingApproval => &[
                Rejected,
                ApprovalTimeout,
                Applying,
                Recovering,
                Refused,
                Withdrawn,
            ],
            // A drift refusal is the apply run's first task after its gate.
            Applying => &[Verifying, Recovering, RolledBack, RollbackFailed, Refused],
            Verifying => &[Recovering, Succeeded, RolledBack, RollbackFailed],
            Recovering => &[Succeeded, RolledBack, RollbackFailed],
            Denied | Rejected | ApprovalTimeout | Succeeded | RolledBack | RollbackFailed
            | Refused | Withdrawn => &[],
        }
    }

    /// Whether an intent in this state may move to `to`.
    pub fn may_move_to(self, to: IntentState) -> bool {
        self.next().contains(&to)
    }
}

impl std::fmt::Display for IntentState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The policy's answer for one plan (`action_decisions.decision`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    /// Applied without a human.
    Allow,
    /// Applied once a human other than the caller approves the plan's bytes.
    Approve,
    /// Not applied.
    Deny,
}

impl Decision {
    pub fn as_str(self) -> &'static str {
        match self {
            Decision::Allow => "allow",
            Decision::Approve => "approve",
            Decision::Deny => "deny",
        }
    }

    /// The state an intent moves to once its plan is given this decision.
    pub fn state(self) -> IntentState {
        match self {
            Decision::Deny => IntentState::Denied,
            Decision::Allow | Decision::Approve => IntentState::AwaitingExecute,
        }
    }
}

/// The policy every plan is decided by until the action policy (A3) is
/// built: a human approves every plan. Its digest is recorded with each
/// decision ([`policy_digest`]), so a decision made by it is told from one
/// a later policy makes.
pub const INTERIM_POLICY: &str =
    "dagron.action.policy/interim-1: every plan is decided `approve` (a human other than the \
     caller approves its bytes); the action policy that may allow or deny a plan is not built";

/// The name a decision records its policy by.
pub const INTERIM_POLICY_NAME: &str = "interim-1";

/// sha256 of a policy's text, hex.
pub fn policy_digest(policy: &str) -> String {
    dagron_crypto::bundle::sha256_hex(policy.as_bytes())
}

/// A decision, before it is stored.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DecisionDraft {
    pub decision: Decision,
    /// Every reason, each `{code, …}`.
    pub reasons: Vec<Value>,
    /// Who may approve, where the decision asks a human: the action's
    /// `approval.approvers` (empty is anyone signed in but the caller).
    pub approvers: Vec<String>,
    /// How long the gate waits, where the decision asks a human.
    pub approval_timeout_secs: Option<u64>,
    pub policy: String,
    pub policy_digest: String,
}

/// The decision [`INTERIM_POLICY`] gives a plan: `approve`, with the
/// action's approvers and timeout, and the limits the plan passes
/// (`exceeds`) among its reasons.
pub fn interim_decision(
    exceeds: &[String],
    approval: &crate::action::ApprovalSpec,
) -> anyhow::Result<DecisionDraft> {
    let mut reasons = vec![json!({
        "code": "policy_interim",
        "detail": "every plan asks a human until the action policy is built",
    })];
    for limit in exceeds {
        reasons.push(json!({ "code": "limit_exceeded", "limit": limit }));
    }
    Ok(DecisionDraft {
        decision: Decision::Approve,
        reasons,
        approvers: approval.approvers.clone(),
        approval_timeout_secs: Some(crate::dag::parse_duration_secs(&approval.timeout)?),
        policy: INTERIM_POLICY_NAME.to_string(),
        policy_digest: policy_digest(INTERIM_POLICY),
    })
}

/// The refusals an action route answers with, by code. Each is a reason a
/// caller can act on, and is the same text in the API, the stored intent
/// and the event.
pub mod refusal {
    /// No action workflow of that name.
    pub const ACTION_UNKNOWN: &str = "action_unknown";
    /// A workflow of that name, which is not an action workflow.
    pub const NOT_AN_ACTION: &str = "not_an_action";
    /// The action workflow is paused or retired.
    pub const ACTION_NOT_ACTIVE: &str = "action_not_active";
    /// The stored action workflow does not pass the checks this dagron makes
    /// of one now (a compiler or an allowlist changed since it was saved).
    pub const ACTION_INVALID: &str = "action_invalid";
    /// The request's `reason` or `incident` is not one this API keeps.
    pub const REQUEST_INVALID: &str = "request_invalid";
    /// An agent's token, which may not propose until it holds a grant for
    /// the action (docs/AGENT-ACTUATOR.md §8.5, A5).
    pub const AGENT_NOT_GRANTED: &str = "agent_not_granted";
    /// The plan run failed at a precondition, named in the detail.
    pub const PRECONDITION_FAILED: &str = "precondition_failed";
    /// The plan run failed, ended cancelled, or ran past its deadline.
    pub const PLAN_FAILED: &str = "plan_failed";
    /// The plan run succeeded and left no plan.
    pub const PLAN_MISSING: &str = "plan_missing";
    /// The plan the run left is not one of this intent (another intent's,
    /// other inputs, another class), or not a plan.
    pub const PLAN_MISMATCH: &str = "plan_mismatch";
    /// The plan cannot be read where this dagron keeps artifacts (none is
    /// configured, or it is past what a plan may be).
    pub const PLAN_UNREADABLE: &str = "plan_unreadable";
    /// No intent of that id.
    pub const INTENT_UNKNOWN: &str = "intent_unknown";
    /// The plan's time (`plan_expires_at`) passed before it was decided:
    /// propose again for a plan of the target as it is now.
    pub const PLAN_EXPIRED: &str = "plan_expired";
    /// Proposing actions is off on this dagron-api
    /// (`DAGRON_ACTIONS_PROPOSE`).
    pub const ACTIONS_DISABLED: &str = "actions_disabled";
    /// The caller is in none of the groups that may propose
    /// (`DAGRON_ACTIONS_PROPOSERS`).
    pub const PROPOSER_NOT_ALLOWED: &str = "proposer_not_allowed";
    /// A viewer's session or token, which changes nothing.
    pub const READ_ONLY: &str = "read_only";
    /// The `Idempotency-Key` header is not one a key may be.
    pub const IDEMPOTENCY_KEY_INVALID: &str = "idempotency_key_invalid";
    /// The `Idempotency-Key` was used for another request, or a request
    /// under it is still being made.
    pub const IDEMPOTENCY_KEY_CONFLICT: &str = "idempotency_key_conflict";
    /// This dagron is at a cap on runs or tasks in flight: try again later.
    pub const INFLIGHT_CAP: &str = "inflight_cap";
    /// The plan run was refused as it was made, for a reason of its own
    /// (in the message).
    pub const RUN_REFUSED: &str = "run_refused";
    /// The caller has as many open intents (not final, their plan's time
    /// not passed) as one may (`DAGRON_ACTIONS_OPEN_PER_PROPOSER`): 429.
    pub const OPEN_INTENTS_CAP: &str = "open_intents_cap";
    /// The target has as many open intents as it may
    /// (`DAGRON_ACTIONS_OPEN_PER_TARGET`): 409.
    pub const TARGET_HAS_OPEN_INTENT: &str = "target_has_open_intent";
    /// The run's team has as many runs in flight as it may: 429.
    pub const TEAM_CAP: &str = "team_cap";
    /// The intent is past where it may be withdrawn (its plan applied, or it
    /// ended otherwise): 409.
    pub const NOT_WITHDRAWABLE: &str = "not_withdrawable";
    /// The caller is neither the intent's proposer nor an admin: 403.
    pub const NOT_THE_PROPOSER: &str = "not_the_proposer";
    /// The intent's stored record (its inputs, its approval) cannot be read
    /// or used: it is refused for good, and proposed again.
    pub const INTENT_CORRUPT: &str = "intent_corrupt";
    /// A change (a proposal, a withdraw) a browser made from another site,
    /// or a cookie session's that does not say it came from this one: 403.
    pub const CROSS_SITE: &str = "cross_site";
    /// The `plan_digest` an execute gave is not the intent's: 409. The
    /// intent is left as it was.
    pub const PLAN_DIGEST_MISMATCH: &str = "plan_digest_mismatch";
    /// The apply run's key (its target, or a drain's class) is held by
    /// another apply run: 409. The intent is left as it was, to execute
    /// again once the key is free.
    pub const TARGET_LOCKED: &str = "target_locked";
    /// An execute of an intent that is not `awaiting_execute`, and was never
    /// executed: 409.
    pub const NOT_EXECUTABLE: &str = "not_executable";
    /// The action workflow the intent was proposed under is not what would
    /// be run now (its version gone, or its spec another): 409, and the
    /// intent is refused for good.
    pub const ACTION_CHANGED: &str = "action_changed";
    /// The apply run's drift check found the target moved since the plan
    /// was made, and nothing was written: propose again (`detail.reasons`,
    /// what moved).
    pub const PLAN_DRIFT: &str = "plan_drift";
    /// The apply run ended having applied nothing (its gate never approved,
    /// its plan not loaded, or its drift check failed without a verdict):
    /// propose again.
    pub const NOT_APPLIED: &str = "not_applied";
    /// The target is quarantined (`action_quarantine`): an earlier intent's
    /// undo or recovery could not leave it known, and a human clears it
    /// first: 409, `detail` the quarantining intent and its reason.
    pub const TARGET_QUARANTINED: &str = "target_quarantined";
    /// A rollback of an intent not `succeeded` (`detail.state`), or of a
    /// class whose change is not undone (a drain's evictions): 409.
    pub const NOT_ROLLBACKABLE: &str = "not_rollbackable";
    /// The rollback's target, as the action workflow renders it now, is not
    /// the target of the intent it rolls back: 409.
    pub const ROLLBACK_TARGET_CHANGED: &str = "rollback_target_changed";
    /// A rollback of an intent that already has a rollback not final yet
    /// (`detail.rollback`, its id): 409. Let that one end first.
    pub const ROLLBACK_OPEN: &str = "rollback_open";
    /// A change only an admin makes (clearing a quarantine): 403.
    pub const ADMIN_ONLY: &str = "admin_only";
    /// A clear of a target no quarantine holds: 404.
    pub const NOT_QUARANTINED: &str = "not_quarantined";
    /// A clear that names another quarantining intent than the one that
    /// holds the target now (it was quarantined again since the caller
    /// looked): 409, `detail` the quarantine that holds it.
    pub const QUARANTINE_CHANGED: &str = "quarantine_changed";
    /// A confirmation of a stop for an intent that waits for none (not
    /// `recovering`, its recovery run made, or no task of its apply run
    /// whose stop was not confirmed): 409, `detail.state`.
    pub const NOT_WAITING_FOR_A_STOP: &str = "not_waiting_for_a_stop";
    /// A clear of a quarantine whose run (a recovery run) ended with a stop
    /// not confirmed: 409, `detail.run`. Confirm the stop first.
    pub const STOP_UNCONFIRMED: &str = "stop_unconfirmed";
    /// An execute on a target with more than one open intent (left from a
    /// cap above one before the upgrade): 409, `detail.intents`. Resolve the
    /// others first.
    pub const TARGET_SHARED: &str = "target_shared";
}

/// A refusal raised where an intent is written (`crate::db`), inside the
/// transaction that would write it, which it ends: nothing of the intent or
/// its run is kept. The caller answers with it.
#[derive(Debug, Clone)]
pub struct IntentRefused(pub Refusal);

impl std::fmt::Display for IntentRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for IntentRefused {}

/// The open states in which an intent stops being open once its plan's
/// time passes: nothing has been started on its plan, and nothing can be.
pub const LAPSING_STATES: &[IntentState] = &[
    IntentState::Proposed,
    IntentState::Planned,
    IntentState::AwaitingExecute,
];

/// The states an intent is open in whatever its plan's time says: an apply
/// run has been started on it (at its gate, applying, verifying), and holds
/// its target until it ends. Every state not final nor lapsing.
pub fn held_states() -> Vec<&'static str> {
    IntentState::ALL
        .iter()
        .filter(|s| !s.is_final() && !LAPSING_STATES.contains(s))
        .map(|s| s.as_str())
        .collect()
}

/// [`LAPSING_STATES`] as stored.
pub fn lapsing_states() -> Vec<&'static str> {
    LAPSING_STATES.iter().map(|s| s.as_str()).collect()
}

/// The states an intent may be withdrawn from: those before anything was
/// applied ([`IntentState::Withdrawn`] follows each).
pub fn withdrawable_states() -> Vec<IntentState> {
    IntentState::ALL
        .iter()
        .copied()
        .filter(|s| s.may_move_to(IntentState::Withdrawn))
        .collect()
}

/// A refusal: its code ([`refusal`]), a sentence, and what else a caller
/// can act on (the input, the precondition, the tasks).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub detail: Value,
}

impl Refusal {
    pub fn new(code: &str, message: impl Into<String>) -> Refusal {
        Refusal {
            code: code.to_string(),
            message: message.into(),
            detail: Value::Null,
        }
    }

    pub fn with_detail(mut self, detail: Value) -> Refusal {
        self.detail = detail;
        self
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

/// Where the plan run leaves the plan: `plan/plan.json`.
pub const PLAN_TASK: &str = "plan";
/// The plan's file name.
pub const PLAN_FILE: &str = "plan.json";
/// Where the plan run's preconditions leave their answers.
pub const CHECKS_TASK: &str = "preconditions";
pub const CHECKS_FILE: &str = "checks.json";
/// The plan document's schema, as `dagron-step-kube` writes it (its
/// `docs::PLAN_SCHEMA`; a test there holds the two together).
pub const PLAN_SCHEMA: &str = "dagron.action.plan/v1";
/// The most a plan kept with its decision may be (`action_decisions.plan`,
/// a copy in Postgres outside the artifact store's sealing and retention):
/// 1 MiB. A Kubernetes class's plan is a few KiB; a drain's, with every
/// pod it evicts, still far under it.
pub const DECISION_PLAN_MAX_BYTES: usize = 1024 * 1024;
/// The most a plan's bytes may be as it is read: what its decision may keep
/// ([`DECISION_PLAN_MAX_BYTES`]), so a plan past it is not read, and is
/// refused [`refusal::PLAN_UNREADABLE`], never decided.
pub const PLAN_MAX_BYTES: usize = DECISION_PLAN_MAX_BYTES;
/// The step's own sha256 of the plan, beside it: `<hex>  plan/plan.json`.
pub const PLAN_SHA256_FILE: &str = "plan.sha256";

/// How long after its plan run ended an intent waits for what it reads to
/// be there (the plan, the step's sha256 of it, its record in the artifact
/// index, the preconditions' answers): a store this replica does not have,
/// or one that has not caught up, may hold them later. Past it, what is
/// still missing is a refusal.
///
/// It is counted from the run's end, and a plan's time (`plan_expires_at`)
/// from its proposal, so the wait may outlast the plan: it never keeps one
/// past it. An intent whose plan's time has passed is refused
/// [`refusal::PLAN_EXPIRED`] as it is settled, whatever is or is not there
/// to read ([`plan_expired`]).
pub const PLAN_READ_GRACE_SECS: i64 = 600;

/// The [`refusal::PLAN_EXPIRED`] of a plan whose time was `expires_at`.
pub fn plan_expired_refusal(expires_at: &str) -> Refusal {
    Refusal::new(
        refusal::PLAN_EXPIRED,
        "the plan's time passed before it was decided: propose again",
    )
    .with_detail(serde_json::json!({ "plan_expires_at": expires_at }))
}

/// Whether a plan whose time is `expires_at` (RFC 3339) has expired by
/// `now`. A time that does not read as one has: what cannot be shown to be
/// in time is not.
pub fn plan_expired(expires_at: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    chrono::DateTime::parse_from_rfc3339(expires_at)
        .map(|t| now >= t.with_timezone(&chrono::Utc))
        .unwrap_or(true)
}

/// Whether a plan run that ended at `finished_at` (RFC 3339; `None`, or
/// unreadable, counts from `fallback`) is still within
/// [`PLAN_READ_GRACE_SECS`] of `now`.
pub fn within_read_grace(
    finished_at: Option<&str>,
    fallback: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    let parse = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    match finished_at.and_then(parse).or_else(|| parse(fallback)) {
        Some(at) => (now - at.with_timezone(&chrono::Utc)).num_seconds() < PLAN_READ_GRACE_SECS,
        // Neither reads as a time: nothing says how long to wait.
        None => false,
    }
}

/// The step's `plan.sha256` against the digest dagron-api took of the
/// plan's bytes: a second witness of what was planned. `Err` names why it
/// is not one: its line is not `<64 hex>  plan/plan.json`, or its hex is
/// another digest's.
pub fn check_step_digest(line: &[u8], digest: &str) -> Result<(), Refusal> {
    let text = std::str::from_utf8(line).unwrap_or_default();
    let mut parts = text.split_whitespace();
    let (hex, file) = (parts.next(), parts.next());
    let well_formed = hex
        .is_some_and(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        && file == Some("plan/plan.json")
        && parts.next().is_none();
    if !well_formed {
        return Err(Refusal::new(
            refusal::PLAN_MISMATCH,
            "plan/plan.sha256 is not the step's sha256 line of plan/plan.json",
        ));
    }
    if !hex.unwrap_or_default().eq_ignore_ascii_case(digest) {
        return Err(Refusal::new(
            refusal::PLAN_MISMATCH,
            "plan/plan.json is not the plan the step wrote: its sha256 is not the one the step \
             recorded beside it",
        ));
    }
    Ok(())
}

/// What a plan says of itself, as far as an intent checks it.
#[derive(Debug, Deserialize)]
struct PlanHead {
    schema: String,
    class: String,
    target: String,
    intent: String,
    inputs: BTreeMap<String, String>,
    #[serde(default)]
    exceeds: Vec<String>,
}

/// A plan the intent took: its digest and the limits it passes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanTaken {
    /// sha256 of the plan's bytes, hex: what the apply run, the approval
    /// and the record are bound to.
    pub digest: String,
    pub exceeds: Vec<String>,
    /// The plan's bytes, as text (a plan is JSON): kept with the decision,
    /// so what was decided outlives the artifact (`action_decisions.plan`).
    pub plan: String,
}

/// Check the bytes a plan run left as `plan/plan.json` against the intent
/// they are to be the plan of: a plan document, of the intent's class and
/// target, made for this intent (`intent`) with exactly its inputs.
/// Anything else is refused [`refusal::PLAN_MISMATCH`]: a plan the run was
/// not asked for is not one a human should be shown as this intent's.
pub fn take_plan(
    bytes: Vec<u8>,
    intent_id: &str,
    class: &str,
    target: &str,
    inputs: &BTreeMap<String, String>,
) -> Result<PlanTaken, Refusal> {
    if bytes.len() > PLAN_MAX_BYTES {
        return Err(Refusal::new(
            refusal::PLAN_UNREADABLE,
            format!(
                "the plan is {} bytes, past the {PLAN_MAX_BYTES} a plan may be",
                bytes.len()
            ),
        ));
    }
    let mismatch = |why: String| Err(Refusal::new(refusal::PLAN_MISMATCH, why));
    let head: PlanHead = match serde_json::from_slice(&bytes) {
        Ok(h) => h,
        Err(e) => {
            tracing::warn!(intent = intent_id, error = %e, "a plan run's plan/plan.json is not a plan");
            return mismatch("plan/plan.json is not a plan".to_string());
        }
    };
    if head.schema != PLAN_SCHEMA {
        return mismatch(format!(
            "plan/plan.json is of schema '{}', not {PLAN_SCHEMA}",
            head.schema
        ));
    }
    if head.intent != intent_id {
        return mismatch(format!(
            "the plan was made for intent '{}', not this one",
            head.intent
        ));
    }
    if head.class != class {
        return mismatch(format!(
            "the plan is of class '{}', not {class}",
            head.class
        ));
    }
    if head.target != target {
        return mismatch(format!(
            "the plan is of target '{}', not the intent's",
            head.target
        ));
    }
    if &head.inputs != inputs {
        return mismatch("the plan was made for other inputs than the intent's".to_string());
    }
    let digest = dagron_crypto::bundle::sha256_hex(&bytes);
    // Moved, not copied: a plan may be megabytes.
    let Ok(plan) = String::from_utf8(bytes) else {
        return mismatch("plan/plan.json is not UTF-8 text".to_string());
    };
    Ok(PlanTaken {
        digest,
        exceeds: head.exceeds,
        plan,
    })
}

/// The refusal for a plan run that ended and did not succeed: the
/// precondition that failed, where `preconditions/checks.json` names one,
/// else the run's failed tasks.
pub fn plan_run_failed(status: &str, checks: Option<&[u8]>, failed_tasks: &[String]) -> Refusal {
    #[derive(Deserialize)]
    struct Check {
        name: String,
        ok: bool,
        #[serde(default)]
        detail: String,
    }
    #[derive(Deserialize)]
    struct Checks {
        passed: bool,
        checks: Vec<Check>,
    }
    let failed_check = checks
        .and_then(|b| serde_json::from_slice::<Checks>(b).ok())
        .filter(|c| !c.passed)
        .and_then(|c| c.checks.into_iter().find(|c| !c.ok));
    if let Some(check) = failed_check {
        return Refusal::new(
            refusal::PRECONDITION_FAILED,
            format!("precondition {} failed: {}", check.name, check.detail),
        )
        .with_detail(json!({ "precondition": check.name, "detail": check.detail }));
    }
    let tasks = if failed_tasks.is_empty() {
        String::new()
    } else {
        format!(" (failed: {})", failed_tasks.join(", "))
    };
    Refusal::new(
        refusal::PLAN_FAILED,
        format!("the plan run ended {status}{tasks}"),
    )
    .with_detail(json!({ "run_status": status, "failed_tasks": failed_tasks }))
}

/// An intent to record, with the plan run it starts (the run's id is the
/// one the run is written with: `crate::db::create_run_for_intent`).
#[derive(Debug, Clone)]
pub struct NewIntent<'a> {
    pub id: &'a str,
    pub workflow_id: &'a str,
    pub workflow_name: &'a str,
    pub workflow_version: i64,
    /// sha256 of the stored action workflow the runs were compiled from.
    pub spec_sha256: &'a str,
    pub class: &'a str,
    /// The rendered target key.
    pub target: &'a str,
    /// Every input's value, defaults filled in.
    pub inputs: &'a BTreeMap<String, String>,
    /// Each input's type, as the action declared it: what a retry's values
    /// are read as, to tell whether it asks for the same.
    pub input_types: &'a BTreeMap<String, crate::action::InputType>,
    /// The inputs the caller gave, as their text, and no default: what a
    /// retry under the same key must give again, no more and no fewer.
    pub given_inputs: &'a BTreeMap<String, String>,
    /// The most open intents (not final, their plan's time not passed) the
    /// caller may hold with this one, and the target; `0` is no cap.
    pub open_per_proposer: u32,
    pub open_per_target: u32,
    /// The action's `approval:` as the runs were compiled with it.
    pub approval: &'a crate::action::ApprovalSpec,
    pub reason: &'a str,
    pub incident: Option<&'a str>,
    /// The caller's subject: whose `Idempotency-Key` it is.
    pub principal: &'a str,
    /// The caller, by the name a run records it (an email, or the subject).
    pub proposed_by: &'a str,
    pub idempotency_key: Option<&'a str>,
    /// Until when the plan may be executed (RFC 3339): counted from the
    /// proposal, which is before the plan's snapshot, so never late.
    pub plan_expires_at: &'a str,
    /// When the intent is written (RFC 3339): its `created_at` and first
    /// `updated_at`, given by the caller so that it can show the intent as
    /// written without reading it back.
    pub created_at: &'a str,
    /// A rollback intent's: the intent it rolls back (`kind: rollback`);
    /// `None` for an intent of its inputs' change.
    pub rolls_back: Option<&'a str>,
}

/// The event names each change writes to the outbox.
pub mod event {
    pub const PROPOSED: &str = "action.proposed";
    pub const PLANNED: &str = "action.planned";
    pub const DECIDED: &str = "action.decided";
    pub const REFUSED: &str = "action.refused";
    pub const WITHDRAWN: &str = "action.withdrawn";
    /// The intent was executed: its apply run made.
    pub const EXECUTED: &str = "action.executed";
    /// Its apply run's gate approved, through the intent.
    pub const APPROVED: &str = "action.approved";
    /// Its apply run's gate rejected, through the intent.
    pub const REJECTED: &str = "action.rejected";
    /// Its apply run's gate rejected for its time passing.
    pub const APPROVAL_TIMEOUT: &str = "action.approval_timeout";
    /// Its apply run applied the change; its checks run.
    pub const VERIFYING: &str = "action.verifying";
    /// Applied and verified.
    pub const SUCCEEDED: &str = "action.succeeded";
    /// A failed apply or verify was undone.
    pub const ROLLED_BACK: &str = "action.rolled_back";
    /// The undo failed.
    pub const ROLLBACK_FAILED: &str = "action.rollback_failed";
    /// The apply run ended without saying what it did: the target held.
    pub const RECOVERING: &str = "action.recovering";
    /// The target was quarantined, with the intent that did.
    pub const QUARANTINED: &str = "action.quarantined";
    /// An admin cleared the target's quarantine.
    pub const UNQUARANTINED: &str = "action.unquarantined";
    /// An admin confirmed the stop of a `recovering` intent's apply run
    /// (its old work gone), so its recovery run is made.
    pub const STOP_CONFIRMED: &str = "action.stop_confirmed";
    /// The recovery run of an intent `recovering` was made.
    pub const RECOVERY_STARTED: &str = "action.recovery_started";
}

/// The gate an apply run is compiled with, from the decision its plan was
/// given (`approve`: its approvers and its timeout), never from the action
/// as it reads now; `None` for `allow`, which has no gate. A decision this
/// cannot read, or a `deny` (nothing to apply), is an error.
pub fn gate_of(decision: &DecisionRow) -> anyhow::Result<Option<crate::action::ApprovalSpec>> {
    match decision.decision.as_str() {
        "allow" => Ok(None),
        "approve" => {
            let approvers: Vec<String> = serde_json::from_str(&decision.approvers)
                .map_err(|e| anyhow::anyhow!("the decision's approvers do not read: {e}"))?;
            let secs = decision
                .approval_timeout_secs
                .filter(|s| *s > 0)
                .ok_or_else(|| anyhow::anyhow!("the decision has no approval timeout"))?;
            Ok(Some(crate::action::ApprovalSpec {
                approvers,
                timeout: format!("{secs}s"),
            }))
        }
        other => anyhow::bail!("a plan decided '{other}' is not applied"),
    }
}

/// What an execute found, under the intent's lock, that refuses it
/// (`db::create_apply_run_for_intent`); the transaction is ended and nothing
/// is made. The caller answers with it, and, for [`ExecuteRefused::Expired`],
/// refuses the intent (`db::refuse_intent`).
#[derive(Debug, Clone, PartialEq)]
pub enum ExecuteRefused {
    /// It is not `awaiting_execute`: its state.
    NotExecutable(String),
    /// It was executed already: its apply run.
    Executed(String),
    /// The digest given is not its plan's: its plan's.
    DigestMismatch(String),
    /// Its plan's time has passed.
    Expired,
    /// Its action workflow is no longer active (paused, retired, since the
    /// execute read it): its state. The intent is left as it is.
    NotActive(String),
    /// Its action workflow, at the version it was proposed under, is gone
    /// or not the spec it was (its sha256 another): the intent is refused
    /// for it (`action_changed`).
    Changed,
    /// Its target is quarantined: the quarantining intent and the reason.
    /// The intent is left as it is.
    Quarantined(serde_json::Value),
    /// Its target has more than one open intent (left from a cap above one
    /// before the upgrade): those. The intent is left as it is.
    Shared(Vec<String>),
}

impl std::fmt::Display for ExecuteRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecuteRefused::NotExecutable(s) => {
                write!(f, "the intent is {s}, not awaiting_execute")
            }
            ExecuteRefused::Executed(run) => write!(f, "the intent was executed: apply run {run}"),
            ExecuteRefused::DigestMismatch(_) => f.write_str("the plan digest is not the intent's"),
            ExecuteRefused::Expired => f.write_str("the intent's plan's time has passed"),
            ExecuteRefused::NotActive(s) => write!(f, "the intent's action workflow is {s}"),
            ExecuteRefused::Changed => {
                f.write_str("the intent's action workflow is not what it was proposed under")
            }
            ExecuteRefused::Quarantined(_) => f.write_str("the intent's target is quarantined"),
            ExecuteRefused::Shared(_) => {
                f.write_str("the intent's target has more than one open intent")
            }
        }
    }
}

impl std::error::Error for ExecuteRefused {}

/// What an execute writes with the apply run, in its transaction.
#[derive(Debug, Clone)]
pub struct Execute<'a> {
    pub intent_id: &'a str,
    /// The digest the caller gave, held to the intent's under its lock.
    pub plan_digest: &'a str,
    /// Who executed (a subject).
    pub executed_by: &'a str,
    /// Their email, where the session had one.
    pub executed_by_email: Option<&'a str>,
    /// Where the intent moves: `awaiting_approval` (a gate) or `applying`.
    pub to: IntentState,
}

/// Why an answer to an apply run's gate, through its intent, was not
/// written: the intent is not at its gate (its state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateNotOpen(pub String);

impl std::fmt::Display for GateNotOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the intent is {}, not awaiting_approval", self.0)
    }
}

impl std::error::Error for GateNotOpen {}

/// Which intent an event is of: what every `action.*` event names.
#[derive(Debug, Clone, Copy)]
pub struct Subject<'a> {
    pub intent_id: &'a str,
    pub workflow: &'a str,
    pub class: &'a str,
    pub target: &'a str,
    pub plan_run: &'a str,
}

/// One `action.*` event's payload: the intent, where it is, and what
/// changed (`extra`, its keys added beside them).
pub fn event_payload(subject: Subject<'_>, state: IntentState, at: &str, extra: Value) -> String {
    let mut v = json!({
        "intent_id": subject.intent_id,
        "workflow": subject.workflow,
        "class": subject.class,
        "target": subject.target,
        "state": state.as_str(),
        "plan_run": subject.plan_run,
        "at": at,
    });
    if let (Some(m), Value::Object(extra)) = (v.as_object_mut(), extra) {
        m.extend(extra);
    }
    v.to_string()
}

/// An intent as stored.
#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct IntentRow {
    pub id: String,
    pub workflow_id: String,
    pub workflow_name: String,
    pub workflow_version: i64,
    pub spec_sha256: String,
    pub class: String,
    pub target: String,
    /// JSON: an object of input name to value.
    pub inputs: String,
    /// JSON: an object of input name to its type (`string`, `int`, `bool`,
    /// `enum`), as the action declared it at the proposal.
    pub input_types: String,
    /// JSON: an object of the inputs the caller gave (as their text), with
    /// no default filled in.
    pub given_inputs: String,
    /// JSON: the action's [`crate::action::ApprovalSpec`] at the proposal.
    pub approval: String,
    pub reason: String,
    pub incident: Option<String>,
    pub principal: String,
    pub proposed_by: String,
    pub idempotency_key: Option<String>,
    pub state: String,
    /// JSON: a [`Refusal`], where the intent was refused or denied.
    pub refusal: Option<String>,
    pub plan_run_id: String,
    pub plan_digest: Option<String>,
    pub plan_expires_at: String,
    pub apply_run_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    /// Who executed it (a subject), where it was: written with its
    /// `apply_run_id` (migration 130).
    pub executed_by: Option<String>,
    /// When it was executed (RFC 3339, UTC, `Z`), where it was.
    pub executed_at: Option<String>,
    /// The email of who executed it, where the session had one: kept so
    /// that they do not answer its gate under another subject.
    pub executed_by_email: Option<String>,
    /// The first time the sweeper saw its plan run ended with no end time
    /// of its own (migration 131): the read grace's anchor for that run.
    pub plan_run_ended_seen_at: Option<String>,
    /// The same, for its apply run.
    pub apply_run_ended_seen_at: Option<String>,
    /// JSON: what its apply run said of itself as the sweeper moved it on
    /// that ([`ApplySettled::verdict`]), where it has.
    pub verdict: Option<String>,
    /// `change` or `rollback` (migration 132).
    pub kind: String,
    /// A rollback intent's: the intent it rolls back.
    pub rolls_back: Option<String>,
    /// The recovery run the sweeper made for it, where it was `recovering`.
    pub recover_run_id: Option<String>,
}

/// The columns of [`IntentRow`], in its order.
pub const INTENT_COLUMNS: &str = "id, workflow_id, workflow_name, workflow_version, spec_sha256, \
     class, target, inputs, input_types, given_inputs, approval, reason, incident, principal, proposed_by, idempotency_key, state, \
     refusal, plan_run_id, plan_digest, plan_expires_at, apply_run_id, created_at, updated_at, \
     executed_by, executed_at, executed_by_email, plan_run_ended_seen_at, apply_run_ended_seen_at, \
     verdict, kind, rolls_back, recover_run_id";

/// The one form every time the intents write takes (their columns, and the
/// `created_at` of each `action.*` event): RFC 3339 in UTC, to the
/// microsecond, `Z`. One length and one offset, so the outbox's TEXT
/// `created_at` sorts an intent's events in the order they were written.
pub fn stamp(t: chrono::DateTime<chrono::Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// A decision as stored.
#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct DecisionRow {
    pub id: String,
    pub intent_id: String,
    pub plan_digest: String,
    pub decision: String,
    /// JSON array.
    pub reasons: String,
    /// JSON array.
    pub approvers: String,
    pub approval_timeout_secs: Option<i64>,
    pub policy: String,
    pub policy_digest: String,
    pub decided_at: String,
}

/// The columns of [`DecisionRow`], in its order.
pub const DECISION_COLUMNS: &str = "id, intent_id, plan_digest, decision, reasons, approvers, \
     approval_timeout_secs, policy, policy_digest, decided_at";

/// What became of a plan run, as the intent settles it.
#[derive(Debug, Clone)]
pub enum PlanSettled {
    /// A plan of the intent's own, and the decision it was given.
    Planned {
        plan: PlanTaken,
        decision: DecisionDraft,
    },
    /// No plan the intent can take.
    Refused(Refusal),
}

/// How long a plan may be executed after it was proposed, by default.
pub const DEFAULT_PLAN_TTL_SECS: u64 = 600;
/// The shortest and the longest a plan's time may be set to.
pub const MIN_PLAN_TTL_SECS: u64 = 60;
pub const MAX_PLAN_TTL_SECS: u64 = 86_400;

/// `DAGRON_ACTION_PLAN_TTL_SECS`, read: how long after its proposal a
/// plan may be executed. Unset or empty is [`DEFAULT_PLAN_TTL_SECS`], as
/// its sibling settings read; a value that is not a whole number of
/// seconds from [`MIN_PLAN_TTL_SECS`] to [`MAX_PLAN_TTL_SECS`] is an error,
/// never a default.
pub fn plan_ttl_secs(raw: Option<&str>) -> anyhow::Result<u64> {
    let Some(raw) = raw.filter(|r| !r.trim().is_empty()) else {
        return Ok(DEFAULT_PLAN_TTL_SECS);
    };
    let secs: u64 = raw.trim().parse().map_err(|_| {
        anyhow::anyhow!("DAGRON_ACTION_PLAN_TTL_SECS '{raw}' is not a whole number of seconds")
    })?;
    if !(MIN_PLAN_TTL_SECS..=MAX_PLAN_TTL_SECS).contains(&secs) {
        anyhow::bail!(
            "DAGRON_ACTION_PLAN_TTL_SECS is {secs}: a plan may be executed for \
             {MIN_PLAN_TTL_SECS} to {MAX_PLAN_TTL_SECS} seconds after it was proposed"
        );
    }
    Ok(secs)
}

mod settle;
pub use settle::*;

#[cfg(test)]
mod tests;
