//! Action intents on Postgres (`crate::action_intent`,
//! `migrations_pg/129_action_intents.sql`, 130, 131): the intent written
//! with its plan run, read back, and settled by the sweeper once its plan
//! run has ended, and moved on what its apply run says. Every
//! change of an intent's state writes its `action.*` event to the outbox
//! in the same transaction, with the plan run as the event's run.

use anyhow::{bail, Result};

use serde::Serialize;

use super::Pool;
use crate::action_intent::{
    event, event_payload, refusal, DecisionRow, Execute, ExecuteRefused, GateNotOpen,
    IntentRefused, IntentRow, IntentState, NewIntent, PlanSettled, Refusal, Subject,
    DECISION_COLUMNS, INTENT_COLUMNS,
};

/// The lock key space of the open-intent caps' advisory locks: "dgai".
const OPEN_INTENTS_LOCK: i32 = 0x6467_6169;

/// The one rule of an open intent, as a SQL condition on `action_intents`:
/// one of the lapsing states (`$2`, [`crate::action_intent::lapsing_states`]:
/// proposed, planned, awaiting execute) with its plan's time not passed at
/// `$3`, or a held one (`$4`, [`crate::action_intent::held_states`]: at its
/// gate, applying, verifying, recovering) whatever its plan's time. The caps
/// count it, and an intent's target is shared by it
/// ([`open_intents_on`], [`targets_shared`]): one rule, so an intent whose
/// plan's time passed, not yet refused by the sweeper, shares no target.
macro_rules! open_intent {
    () => {
        "((state = ANY($2)
          AND COALESCE(dagron_try_timestamptz(plan_expires_at) > $3::timestamptz, false))
         OR state = ANY($4))"
    };
}

/// How many intents of one proposer (`$1`) are open: lapsing (`$2`) with
/// its plan's time after `$3`, or held (`$4`). A plan's time that does not
/// read (`dagron_try_timestamptz`, of migration 129, gives NULL for it,
/// never an error) is past, as `plan_expired` reads it: that intent is not
/// counted.
const OPEN_BY_PRINCIPAL: &str = concat!(
    "SELECT COUNT(*) FROM action_intents WHERE principal = $1 AND ",
    open_intent!()
);

/// [`OPEN_BY_PRINCIPAL`] for one target (`$1`).
const OPEN_BY_TARGET: &str = concat!(
    "SELECT COUNT(*) FROM action_intents WHERE target = $1 AND ",
    open_intent!()
);

/// Refuse `intent` where its caller, or its target, already has as many
/// open intents as `intent.open_per_proposer` or `intent.open_per_target`
/// allow. Open: one of the lapsing states
/// ([`crate::action_intent::lapsing_states`]: proposed, planned, awaiting
/// execute) with its plan's time not passed, or a held one (at its gate, applying,
/// verifying) whatever its plan's time, as its apply run holds the target
/// ([`crate::action_intent::held_states`]). Refused with
/// ([`IntentRefused`], which ends the transaction). Counted under a
/// transaction-scoped advisory lock of the caller, then of the target
/// (always in that order), held to the commit: two proposals at once are
/// counted one after the other, never both as under the cap.
async fn hold_to_open_caps(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    intent: &NewIntent<'_>,
    now: &str,
) -> Result<()> {
    let lapsing = crate::action_intent::lapsing_states();
    let held_states = crate::action_intent::held_states();
    let caps = [
        (
            intent.open_per_proposer,
            "principal",
            OPEN_BY_PRINCIPAL,
            intent.principal,
            refusal::OPEN_INTENTS_CAP,
            "this caller has as many open intents as one may: let one end, or its plan's time pass",
        ),
        (
            intent.open_per_target,
            "target",
            OPEN_BY_TARGET,
            intent.target,
            refusal::TARGET_HAS_OPEN_INTENT,
            "this target has as many open intents as it may: let one end, or its plan's time pass",
        ),
    ];
    for (cap, column, count, key, code, said) in caps {
        if cap == 0 {
            continue;
        }
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(OPEN_INTENTS_LOCK)
            .bind(format!("{column}\u{1f}{key}"))
            .execute(&mut **tx)
            .await?;
        let held: i64 = sqlx::query_scalar(count)
            .bind(key)
            .bind(&lapsing)
            .bind(now)
            .bind(&held_states)
            .fetch_one(&mut **tx)
            .await?;
        if held >= i64::from(cap) {
            return Err(anyhow::Error::new(IntentRefused(
                Refusal::new(code, said)
                    .with_detail(serde_json::json!({ "open": held, "cap": cap })),
            )));
        }
    }
    Ok(())
}

/// Write `intent`, in state `proposed`, as the intent of the plan run
/// `run_id`, and its `action.proposed` event: inside the run's own
/// transaction (`create_run_for_intent`).
pub(super) async fn insert_intent(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: &str,
    intent: &NewIntent<'_>,
    now: &str,
) -> Result<()> {
    // The run's time, in the one form the intents' times take
    // (`action_intent::stamp`), so its `action.proposed` sorts with the
    // intent's later events.
    let now = &crate::action_intent::stamp(
        chrono::DateTime::parse_from_rfc3339(now)?.with_timezone(&chrono::Utc),
    );
    hold_to_open_caps(tx, intent, now).await?;
    // A quarantined target takes no intent: asked under the target's lock
    // the caps take (taken again here, where no cap took it), so a
    // quarantine committed first refuses this one.
    lock_target(tx, intent.target).await?;
    if let Some(q) = quarantine_in(tx, intent.target).await? {
        return Err(anyhow::Error::new(IntentRefused(q.refusal())));
    }
    // One rollback of an intent open at a time: asked under the same
    // target lock (a rollback has its intent's target), so two at once are
    // asked one after the other, and the second refused. On
    // `idx_action_intents_rolls_back`.
    if let Some(rolled) = intent.rolls_back {
        let open: Option<String> = sqlx::query_scalar(&format!(
            "SELECT id FROM action_intents
              WHERE rolls_back = $1 AND state NOT IN ({})
              LIMIT 1",
            final_states_sql()
        ))
        .bind(rolled)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(open) = open {
            return Err(anyhow::Error::new(IntentRefused(
                Refusal::new(
                    refusal::ROLLBACK_OPEN,
                    format!(
                        "intent {rolled} has a rollback not final yet ({open}): let it end first"
                    ),
                )
                .with_detail(serde_json::json!({ "rollback": open })),
            )));
        }
    }
    let inputs = serde_json::to_string(intent.inputs)?;
    let approval = serde_json::to_string(intent.approval)?;
    let input_types = serde_json::to_string(intent.input_types)?;
    let given_inputs = serde_json::to_string(intent.given_inputs)?;
    sqlx::query(
        "INSERT INTO action_intents
           (id, workflow_id, workflow_name, workflow_version, spec_sha256, class, target, inputs,
            reason, incident, principal, proposed_by, idempotency_key, state, plan_run_id,
            plan_expires_at, created_at, updated_at, approval, input_types, given_inputs, kind,
            rolls_back)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $17, $18, $19, $20,
                 $21, $22)",
    )
    .bind(intent.id)
    .bind(intent.workflow_id)
    .bind(intent.workflow_name)
    .bind(intent.workflow_version)
    .bind(intent.spec_sha256)
    .bind(intent.class)
    .bind(intent.target)
    .bind(&inputs)
    .bind(intent.reason)
    .bind(intent.incident)
    .bind(intent.principal)
    .bind(intent.proposed_by)
    .bind(intent.idempotency_key)
    .bind(IntentState::Proposed.as_str())
    .bind(run_id)
    .bind(intent.plan_expires_at)
    .bind(intent.created_at)
    .bind(&approval)
    .bind(&input_types)
    .bind(&given_inputs)
    .bind(if intent.rolls_back.is_some() { "rollback" } else { "change" })
    .bind(intent.rolls_back)
    .execute(&mut **tx)
    .await?;
    let subject = Subject {
        intent_id: intent.id,
        workflow: intent.workflow_name,
        class: intent.class,
        target: intent.target,
        plan_run: run_id,
    };
    let payload = event_payload(
        subject,
        IntentState::Proposed,
        now,
        serde_json::json!({
            "inputs": intent.inputs,
            "proposed_by": intent.proposed_by,
            "incident": intent.incident,
            "plan_expires_at": intent.plan_expires_at,
            "kind": if intent.rolls_back.is_some() { "rollback" } else { "change" },
            "rolls_back": intent.rolls_back,
        }),
    );
    insert_event(tx, run_id, event::PROPOSED, &payload, now).await
}

/// An execute's target, not quarantined: asked under the target's lock,
/// held to the commit, so a quarantine being written meanwhile is waited
/// for and seen, and a clear lands before or after the execute, never
/// across it. The intent is left as it is ([`ExecuteRefused::Quarantined`],
/// which ends the transaction), to execute once an admin has cleared it.
/// Called after the admission lock (`create_run_written`), in the lock
/// order every action path keeps (see there).
pub(super) async fn hold_execute_to_quarantine(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &IntentRow,
) -> Result<()> {
    lock_target(tx, &row.target).await?;
    if let Some(q) = quarantine_in(tx, &row.target).await? {
        return Err(anyhow::Error::new(ExecuteRefused::Quarantined(q.detail())));
    }
    // Nor one of a target with another open intent (left from a cap above
    // one): two applies on one target at once is what one open intent a
    // target keeps from happening.
    let open = open_on_target(tx, &row.target).await?;
    if open.len() > 1 {
        return Err(anyhow::Error::new(ExecuteRefused::Shared(open)));
    }
    Ok(())
}

/// The open intents of `target`, as the caps count them
/// ([`open_intent`]), read in `tx`.
async fn open_on_target(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &str,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(concat!(
        "SELECT id FROM action_intents WHERE target = $1 AND ",
        open_intent!(),
        " ORDER BY created_at, id"
    ))
    .bind(target)
    .bind(crate::action_intent::lapsing_states())
    .bind(chrono::Utc::now().to_rfc3339())
    .bind(crate::action_intent::held_states())
    .fetch_all(&mut **tx)
    .await?)
}

/// The open intents of `target`, as the caps count them.
pub async fn open_intents_on(pool: &Pool, target: &str) -> Result<Vec<String>> {
    let mut tx = pool.begin().await?;
    let open = open_on_target(&mut tx, target).await?;
    tx.rollback().await?;
    Ok(open)
}

/// The open-intent caps' advisory lock of `target`, in `tx`.
async fn lock_target(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, target: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(OPEN_INTENTS_LOCK)
        .bind(format!("target\u{1f}{target}"))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// A target's quarantine (`action_quarantine`, migration 132): held while it
/// has no `cleared_at`.
#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct QuarantineRow {
    pub target: String,
    pub intent_id: String,
    /// JSON: the refusal that quarantined it.
    pub reason: String,
    pub quarantined_at: String,
    pub cleared_by: Option<String>,
    pub cleared_at: Option<String>,
    pub clear_reason: Option<String>,
    /// One more each time another intent says the target is not known while
    /// this holds it: what a clear names, as it reviewed it.
    pub revision: i64,
}

const QUARANTINE_COLUMNS: &str =
    "target, intent_id, reason, quarantined_at, cleared_by, cleared_at, clear_reason, revision";

impl QuarantineRow {
    /// The `target_quarantined` refusal of a proposal or an execute on it.
    pub fn refusal(&self) -> Refusal {
        Refusal::new(
            refusal::TARGET_QUARANTINED,
            format!(
                "target {} is quarantined since {}: an admin clears it, having looked at it \
                 (POST /api/actions/quarantine/{{target}}/clear)",
                self.target, self.quarantined_at
            ),
        )
        .with_detail(self.detail())
    }

    /// What a refusal names of it: its reason's code and message alone (the
    /// verdict it carries in full is the quarantining intent's, and an
    /// admin's to read there).
    pub fn detail(&self) -> serde_json::Value {
        let mut reason = serde_json::from_str::<serde_json::Value>(&self.reason)
            .unwrap_or(serde_json::Value::Null);
        if let Some(r) = reason.as_object_mut() {
            r.retain(|k, _| k == "code" || k == "message");
        }
        serde_json::json!({
            "target": self.target,
            "intent_id": self.intent_id,
            "reason": reason,
            "quarantined_at": self.quarantined_at,
        })
    }
}

/// The quarantine holding `target`, where one does, read in `tx`.
async fn quarantine_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &str,
) -> Result<Option<QuarantineRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {QUARANTINE_COLUMNS} FROM action_quarantine WHERE target = $1 AND cleared_at IS NULL"
    ))
    .bind(target)
    .fetch_optional(&mut **tx)
    .await?)
}

/// Who reads an intent, as a list's SQL asks it ([`readable_sql`]): every
/// intent for an admin; else the caller's subject, email and groups.
#[derive(Debug, Clone, Default)]
pub struct Readers {
    pub admin: bool,
    pub sub: String,
    pub email: String,
    /// The caller's groups, each as an approver names one
    /// (`group:<name>`), ASCII-lowercased.
    pub groups: Vec<String>,
}

/// The characters Rust's `str::trim_ascii` trims (space, tab, line feed,
/// form feed, carriage return), as a SQL string: what `btrim` is given, so
/// that a proposer's email is trimmed here as `readscope::may_read_intent`
/// trims it (`btrim` alone trims spaces only).
const ASCII_WHITESPACE: &str = "(' ' || chr(9) || chr(10) || chr(12) || chr(13))";

/// `e` ASCII-lowercased in SQL: the gate's `eq_ignore_ascii_case`, as
/// `lower()` (which folds more than ASCII) would not be.
fn ascii_lower(e: &str) -> String {
    format!("translate({e}, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')")
}

/// The condition that the intent `alias` (a row of `action_intents`) is
/// read by [`Readers`] bound as `$n` (`admin`), `$n+1` (`sub`), `$n+2`
/// (`email`) and `$n+3` (`groups`): an admin; its proposer, by subject or
/// by email; an approver its latest decision names, by email or subject, or
/// by a group of the caller's, each compared as the gate compares it
/// (`dag::approver_permits`: ASCII case aside). The one rule a single read
/// asks in code (dagron-api's `readscope::may_read_intent`), said for a
/// list, all of it in SQL. A decision whose approvers do not read as a JSON
/// array of strings (as the read in code takes a `Vec<String>`) names no
/// one here (`dagron_try_jsonb`, migration 133): one corrupt
/// row fails no list.
pub fn readable_sql(alias: &str, n: usize) -> String {
    let (admin, sub, email, groups) = (n, n + 1, n + 2, n + 3);
    let x = ascii_lower("x");
    let email_l = ascii_lower(&format!("${email}"));
    let sub_l = ascii_lower(&format!("${sub}"));
    let proposed_l = ascii_lower(&format!("btrim({alias}.proposed_by, {ASCII_WHITESPACE})"));
    format!(
        "(CAST(${admin} AS BOOLEAN)
          OR (CAST(${sub} AS TEXT) <> '' AND {alias}.principal = ${sub})
          OR (CAST(${email} AS TEXT) <> '' AND {proposed_l} = {email_l})
          OR EXISTS (
               SELECT 1 FROM (
                        SELECT dagron_try_jsonb(approvers) AS j
                          FROM action_decisions
                         WHERE intent_id = {alias}.id
                         ORDER BY decided_at DESC, id DESC LIMIT 1) AS decided
                CROSS JOIN LATERAL jsonb_array_elements_text(
                        CASE WHEN jsonb_typeof(decided.j) = 'array'
                                  AND NOT EXISTS (
                                        SELECT 1 FROM jsonb_array_elements(decided.j) AS el(v)
                                         WHERE jsonb_typeof(el.v) <> 'string')
                             THEN decided.j ELSE '[]'::jsonb END) AS named(x)
                WHERE CASE WHEN x LIKE 'group:%' THEN {x} = ANY(CAST(${groups} AS TEXT[]))
                           ELSE (${email} <> '' AND {x} = {email_l})
                                OR (${sub} <> '' AND {x} = {sub_l}) END))"
    )
}

/// Intents, newest first (`created_at`, then `id`): those `readers` read
/// ([`readable_sql`]), in `state` where one is given, and before `before`
/// (a page's last `(created_at, id)`), `limit` at most.
pub async fn list_intents(
    pool: &Pool,
    readers: &Readers,
    state: Option<&str>,
    before: Option<(&str, &str)>,
    limit: i64,
) -> Result<Vec<IntentRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents i
          WHERE {}
            AND (CAST($1 AS TEXT) IS NULL OR state = $1)
            AND (CAST($2 AS TEXT) IS NULL OR (created_at, id) < ($2, $3))
          ORDER BY created_at DESC, id DESC
          LIMIT $4",
        readable_sql("i", 5)
    ))
    .bind(state)
    .bind(before.map(|b| b.0))
    .bind(before.map(|b| b.1))
    .bind(limit)
    .bind(readers.admin)
    .bind(&readers.sub)
    .bind(&readers.email)
    .bind(&readers.groups)
    .fetch_all(pool)
    .await?)
}

/// The quarantines, newest first, at most `limit`: those that hold their
/// target, and with `cleared` the cleared ones too.
pub async fn list_quarantine(pool: &Pool, cleared: bool, limit: i64) -> Result<Vec<QuarantineRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {QUARANTINE_COLUMNS} FROM action_quarantine
          WHERE $1 OR cleared_at IS NULL
          ORDER BY quarantined_at DESC, target
          LIMIT $2"
    ))
    .bind(cleared)
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

/// What [`clear_quarantine`] came to.
#[derive(Debug, Clone, PartialEq)]
pub enum Cleared {
    /// Cleared now: the row as written, its `cleared_*` the ones stored.
    Cleared(QuarantineRow),
    /// The target is not quarantined (never, or cleared already).
    NotQuarantined,
    /// Another intent's quarantine holds the target than the one the clear
    /// named: nothing cleared, the one that holds it.
    Changed(QuarantineRow),
    /// Runs of intents on the target (apply runs or recovery runs) have a
    /// stop not confirmed yet (their work may still be writing): nothing
    /// cleared, each run with its intent.
    StopUnconfirmed(Vec<(String, String)>),
}

/// Clear `target`'s quarantine, by `by` (a subject), for `reason`: the row
/// kept, `cleared_*` written, and `action.unquarantined` (the quarantining
/// intent's plan run as the event's run), under the target's lock. Only the
/// quarantine the caller reviewed, by its quarantining intent `intent_id`
/// and its `revision`: one another intent holds the target with now, or
/// that another intent has said more of since (its revision moved on), is
/// [`Cleared::Changed`], nothing cleared. Who may is the caller's to have
/// checked (an admin). `audit`, the request's audit row, is written in the
/// clear's own transaction.
pub async fn clear_quarantine(
    pool: &Pool,
    target: &str,
    intent_id: &str,
    revision: i64,
    by: &str,
    reason: &str,
    audit: Option<&AuditRow>,
) -> Result<Cleared> {
    let mut tx = pool.begin().await?;
    lock_target(&mut tx, target).await?;
    let Some(row) = quarantine_in(&mut tx, target).await? else {
        tx.rollback().await?;
        return Ok(Cleared::NotQuarantined);
    };
    if row.intent_id != intent_id || row.revision != revision {
        tx.rollback().await?;
        return Ok(Cleared::Changed(row));
    }
    // No clear while any run of an intent on this target (an apply run, a
    // recovery run: every one, not the first alone) has a stop not
    // confirmed: its work may still be writing (an admin confirms it first,
    // `confirm_stopped`).
    let unconfirmed = unconfirmed_runs_on(&mut tx, target).await?;
    if !unconfirmed.is_empty() {
        tx.rollback().await?;
        return Ok(Cleared::StopUnconfirmed(unconfirmed));
    }
    let now = crate::action_intent::stamp(chrono::Utc::now());
    sqlx::query(
        "UPDATE action_quarantine SET cleared_by = $2, cleared_at = $3, clear_reason = $4
          WHERE target = $1",
    )
    .bind(target)
    .bind(by)
    .bind(&now)
    .bind(reason)
    .execute(&mut *tx)
    .await?;
    let intent: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1"
    ))
    .bind(&row.intent_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(intent) = intent {
        let payload = event_payload(
            subject_of(&intent),
            IntentState::parse(&intent.state).unwrap_or(IntentState::RollbackFailed),
            &now,
            serde_json::json!({ "cleared_by": by, "reason": reason, "quarantined_at": row.quarantined_at }),
        );
        insert_event(
            &mut tx,
            &intent.plan_run_id,
            event::UNQUARANTINED,
            &payload,
            &now,
        )
        .await?;
    }
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(Cleared::Cleared(QuarantineRow {
        cleared_by: Some(by.to_string()),
        cleared_at: Some(now),
        clear_reason: Some(reason.to_string()),
        ..row
    }))
}

/// Quarantine `intent`'s target with `reason`, in `tx` (a move that ends
/// with the target not known): its row written, or a cleared one replaced,
/// and `action.quarantined` (`run_id` the run that said so). A quarantine
/// that holds the target already (another intent's, not cleared) is kept as
/// it is: the admin reviews and clears the first by its `intent_id`, and
/// this one is told in its event (`held_by`, the intent that holds it).
async fn quarantine_target(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    intent: &IntentRow,
    run_id: &str,
    reason: &serde_json::Value,
    now: &str,
) -> Result<()> {
    lock_target(tx, &intent.target).await?;
    let wrote = sqlx::query(
        "INSERT INTO action_quarantine (target, intent_id, reason, quarantined_at)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (target) DO UPDATE
            SET intent_id = $2, reason = $3, quarantined_at = $4,
                cleared_by = NULL, cleared_at = NULL, clear_reason = NULL,
                revision = action_quarantine.revision + 1
          WHERE action_quarantine.cleared_at IS NOT NULL",
    )
    .bind(&intent.target)
    .bind(&intent.id)
    .bind(reason.to_string())
    .bind(now)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    // Held already by another's quarantine, kept: this one names it, and
    // the quarantine's revision moves on, so a clear of what was reviewed
    // before this is refused.
    let held_by = if wrote == 0 {
        sqlx::query_scalar::<_, String>(
            "UPDATE action_quarantine SET revision = revision + 1
              WHERE target = $1 AND cleared_at IS NULL AND intent_id <> $2
              RETURNING intent_id",
        )
        .bind(&intent.target)
        .bind(&intent.id)
        .fetch_optional(&mut **tx)
        .await?
    } else {
        None
    };
    let state = IntentState::parse(&intent.state).unwrap_or(IntentState::RollbackFailed);
    let mut extra = serde_json::json!({ "run": run_id, "reason": reason });
    if let Some(holder) = held_by {
        extra["held_by"] = serde_json::json!(holder);
    }
    let payload = event_payload(subject_of(intent), state, now, extra);
    insert_event(tx, run_id, event::QUARANTINED, &payload, now).await
}

/// One `action.*` event, in `tx`.
/// An `audit_log` row (the enterprise build's), written in the transaction
/// of the change it records, so a change committed is always audited and
/// one rolled back never is. The caller fills it (the action, the run, the
/// place are the API's to say); the build with no audit trail passes none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRow {
    pub id: String,
    pub at: String,
    pub who: String,
    pub method: String,
    pub path: String,
    pub status: i64,
    pub action: String,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    pub org: Option<String>,
    pub workspace: Option<String>,
}

/// Bound `tx` from here to `bound`, where one is given: each statement
/// (`SET LOCAL statement_timeout`) and each wait for a lock
/// (`lock_timeout`). A statement that would take longer fails in the
/// database (SQLSTATE `57014`, on every version), its transaction rolled
/// back whole. No `transaction_timeout` is set (PostgreSQL 17's would end
/// the session with another code): the write as a whole is bounded by its
/// caller's wait for the server's answer instead (the sweeper's
/// `WRITE_WAIT`), which a server that answers never meets.
pub(crate) async fn bound_statements(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    bound: Option<std::time::Duration>,
) -> Result<()> {
    let Some(bound) = bound else {
        return Ok(());
    };
    let ms = bound.as_millis().max(1);
    for setting in ["statement_timeout", "lock_timeout"] {
        sqlx::query(&format!("SET LOCAL {setting} = {ms}"))
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

// The enterprise build writes `row` in `tx` (intents_audit_ee.rs).
#[cfg(feature = "enterprise")]
include!("intents_audit_ee.rs");

/// The open build keeps no audit trail, and has no `audit_log` table: its
/// callers pass no row. One given all the same fails the change, as the
/// insert into the missing table did, so a change is never committed
/// without the audit row it was given.
#[cfg(not(feature = "enterprise"))]
pub(crate) async fn insert_audit(
    _tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: Option<&AuditRow>,
) -> Result<()> {
    if row.is_some() {
        bail!("an audit row was given to a build with no audit trail");
    }
    Ok(())
}

async fn insert_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: &str,
    event_type: &str,
    payload: &str,
    now: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO event_outbox
           (id, run_id, event_type, payload, status, attempts, next_attempt_at, created_at)
         VALUES ($1, $2, $3, $4, 'pending', 0, $5, $5)",
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(run_id)
    .bind(event_type)
    .bind(payload)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The intent `id`.
pub async fn action_intent(pool: &Pool, id: &str) -> Result<Option<IntentRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?)
}

/// The intent whose plan run is `run_id`.
pub async fn action_intent_of_plan_run(pool: &Pool, run_id: &str) -> Result<Option<IntentRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE plan_run_id = $1"
    ))
    .bind(run_id)
    .fetch_optional(pool)
    .await?)
}

/// The intent a caller (`principal`, its subject) made under its
/// `Idempotency-Key` `key`: one at most (migration 131's unique index). A
/// replay is read from it, so it holds as long as the intent is kept.
pub async fn action_intent_by_key(
    pool: &Pool,
    principal: &str,
    key: &str,
) -> Result<Option<IntentRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE principal = $1 AND idempotency_key = $2"
    ))
    .bind(principal)
    .bind(key)
    .fetch_optional(pool)
    .await?)
}

/// The decision the intent's plan was given, where it was given one (the
/// newest, should a later plan of it be decided again).
pub async fn action_decision(pool: &Pool, intent_id: &str) -> Result<Option<DecisionRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT {DECISION_COLUMNS} FROM action_decisions WHERE intent_id = $1
          ORDER BY decided_at DESC, id DESC LIMIT 1"
    ))
    .bind(intent_id)
    .fetch_optional(pool)
    .await?)
}

/// How a plan run stands ([`PlanRunStatus`]): the run, its failed tasks and
/// its plan task, read in one snapshot, so never some of them from before a
/// rerun and some after. `None` where there is no such run (never made, or
/// deleted since).
pub async fn plan_run_status(pool: &Pool, run_id: &str) -> Result<Option<PlanRunStatus>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let row: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((status, finished_at)) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let failed: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM task_runs WHERE run_id = $1 AND status = 'failed' ORDER BY name",
    )
    .bind(run_id)
    .fetch_all(&mut *tx)
    .await?;
    let plan_task: Option<String> =
        sqlx::query_scalar("SELECT status FROM task_runs WHERE run_id = $1 AND name = $2")
            .bind(run_id)
            .bind(crate::action_intent::PLAN_TASK)
            .fetch_optional(&mut *tx)
            .await?;
    tx.commit().await?;
    Ok(Some(PlanRunStatus {
        status,
        finished_at,
        failed,
        plan_task,
    }))
}

/// A plan run as an intent settles it.
#[derive(Debug, Clone)]
pub struct PlanRunStatus {
    pub status: String,
    /// When it ended (RFC 3339), where it has.
    pub finished_at: Option<String>,
    /// Its failed tasks, by name.
    pub failed: Vec<String>,
    /// The status of its `plan` task, the one that writes the plan.
    pub plan_task: Option<String>,
}

/// Which of an intent's runs a note is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentRun {
    Plan,
    Apply,
}

/// Write down that the sweeper saw the intent `id`'s plan or apply run
/// ended at `at`, with no end time of its own
/// ([`crate::action_intent::notes_ended`]): once, while the intent is in
/// `state` (the state that waits on that run). The read grace counts from
/// it, so it ends whoever reads the intent and however often.
/// `bound`, where given, bounds the write in the database
/// ([`bound_statements`]).
pub async fn note_run_ended_seen<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    id: &str,
    run: IntentRun,
    state: IntentState,
    at: &str,
    bound: Option<std::time::Duration>,
) -> Result<()> {
    let column = match run {
        IntentRun::Plan => "plan_run_ended_seen_at",
        IntentRun::Apply => "apply_run_ended_seen_at",
    };
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    sqlx::query(&format!(
        "UPDATE action_intents SET {column} = $3 WHERE id = $1 AND state = $2 AND {column} IS NULL"
    ))
    .bind(id)
    .bind(state.as_str())
    .bind(at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// The run statuses of a run that has ended: the model's terminal ones
/// ([`crate::models::RunStatus::is_terminal`], as
/// [`crate::action_intent::run_ended`] reads them), derived, so the two
/// cannot drift.
pub fn ended_run_statuses() -> Vec<String> {
    crate::models::RunStatus::texts(true)
}

/// Stamp the intent `id` as tried by the sweeper now (`swept_at`, migration
/// 131), where it was left waiting or failed, and unless it was stamped
/// after `since` (so a quiet wait does not write it each pass): the
/// sweeper reads the least lately tried first, so one that keeps failing
/// does not hold a newer one off. Whether it wrote. `bound`, where given,
/// bounds the write in the database ([`bound_statements`]).
pub async fn note_swept<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    id: &str,
    since: &str,
    bound: Option<std::time::Duration>,
) -> Result<bool> {
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let done = sqlx::query(
        "UPDATE action_intents SET swept_at = $2
          WHERE id = $1 AND (swept_at IS NULL OR swept_at < $3)",
    )
    .bind(id)
    .bind(crate::action_intent::stamp(chrono::Utc::now()))
    .bind(since)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(done.rows_affected() > 0)
}

/// The `proposed` intents the sweeper is to look at, the least lately tried
/// first (then the oldest), at most `limit`: their plan run ended or
/// gone, or their plan's time passed (one that does not read has).
///
/// `workflow` (here and in the sweeper's other reads): only the intents of
/// that action workflow, where given. The sweeper gives none; a live test,
/// which shares its database with others running beside it, sweeps its own.
pub async fn intents_to_settle(
    pool: &Pool,
    now: &str,
    limit: i64,
    workflow: Option<&str>,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT i.id FROM action_intents i
           LEFT JOIN workflow_runs r ON r.id = i.plan_run_id
          WHERE i.state = $1
            AND ($5::text IS NULL OR i.workflow_name = $5)
            AND (r.id IS NULL OR r.status = ANY($2)
                 OR COALESCE(dagron_try_timestamptz(i.plan_expires_at) <= $3::timestamptz, true))
          ORDER BY i.swept_at NULLS FIRST, i.created_at, i.id
          LIMIT $4",
    )
    .bind(IntentState::Proposed.as_str())
    .bind(ended_run_statuses())
    .bind(now)
    .bind(limit)
    .bind(workflow)
    .fetch_all(pool)
    .await?)
}

/// The executed intents (at their gate, applying, verifying) the sweeper is
/// to look at, the least lately tried first (then the oldest), at most
/// `limit`: their apply run ended or gone, its `apply` task succeeded
/// (applying), or its gate timed out (at the gate).
pub async fn executed_to_settle(
    pool: &Pool,
    limit: i64,
    workflow: Option<&str>,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT i.id FROM action_intents i
           LEFT JOIN workflow_runs r ON r.id = i.apply_run_id
          WHERE i.state = ANY($1)
            AND ($8::text IS NULL OR i.workflow_name = $8)
            AND (r.id IS NULL OR r.status = ANY($2)
                 OR (i.state = $3 AND EXISTS (
                       SELECT 1 FROM task_runs t
                        WHERE t.run_id = i.apply_run_id AND t.name = 'apply'
                          AND t.status = 'succeeded'))
                 OR (i.state = $4 AND EXISTS (
                       SELECT 1 FROM task_runs t
                        WHERE t.run_id = i.apply_run_id AND t.name = $5
                          AND t.status = 'failed' AND t.decided_by = $6)))
          ORDER BY i.swept_at NULLS FIRST, i.created_at, i.id
          LIMIT $7",
    )
    .bind(
        [
            IntentState::AwaitingApproval,
            IntentState::Applying,
            IntentState::Verifying,
        ]
        .map(IntentState::as_str),
    )
    .bind(ended_run_statuses())
    .bind(IntentState::Applying.as_str())
    .bind(IntentState::AwaitingApproval.as_str())
    .bind(crate::action::GATE)
    .bind(crate::models::APPROVAL_TIMEOUT_DECIDER)
    .bind(limit)
    .bind(workflow)
    .fetch_all(pool)
    .await?)
}

/// A run an intent is done with, that still goes.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct RunToCallOff {
    pub intent_id: String,
    pub run_id: String,
    /// `plan_run` or `apply_run`: which of the intent's runs it is.
    pub which: String,
}

/// How many intents are `recovering`, and when the one longest so last
/// changed (`updated_at`, as written: when it became `recovering`), for
/// the sweeper's gauges. One read on the state index. `workflow` as for
/// [`intents_to_settle`].
pub async fn recovering_now(pool: &Pool, workflow: Option<&str>) -> Result<(i64, Option<String>)> {
    Ok(sqlx::query_as(
        "SELECT COUNT(*), MIN(updated_at) FROM action_intents
          WHERE state = $1 AND ($2::text IS NULL OR workflow_name = $2)",
    )
    .bind(IntentState::Recovering.as_str())
    .bind(workflow)
    .fetch_one(pool)
    .await?)
}

/// The intents decided and never executed (`planned`, `awaiting_execute`)
/// whose plan's time has passed (one that does not read has), the least
/// lately tried first (then the oldest), at most `limit`: the sweeper
/// refuses them `plan_expired`, so they end, and their plan run and plan
/// are let go (retention, an archive). `workflow` as for
/// [`intents_to_settle`].
pub async fn expired_unexecuted(
    pool: &Pool,
    now: &str,
    limit: i64,
    workflow: Option<&str>,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT i.id FROM action_intents i
          WHERE i.state = ANY($1)
            AND ($4::text IS NULL OR i.workflow_name = $4)
            AND COALESCE(dagron_try_timestamptz(i.plan_expires_at) <= $2::timestamptz, true)
          ORDER BY i.swept_at NULLS FIRST, i.created_at, i.id
          LIMIT $3",
    )
    .bind([IntentState::Planned, IntentState::AwaitingExecute].map(IntentState::as_str))
    .bind(now)
    .bind(limit)
    .bind(workflow)
    .fetch_all(pool)
    .await?)
}

/// The runs of intents that are done with them and that still go, with no
/// cancel asked of them yet, at most `limit`: the plan run of a final
/// intent (refused for its plan's time, or withdrawn, while it ran), and
/// the apply run of a withdrawn one (parked at its gate). Read from the
/// runs that go (every status the model does not call terminal, so a
/// `pending` one too; a queued run is `running`, with `queued_at`), which
/// are few, by their provenance mark (migration 130). A run whose cancel
/// was asked (`stop_requested_at`) is the engine's to stop, and is not
/// asked again. By run id, after `after` where given: the sweeper reads
/// them in turn, so ones that stay stuck do not hold off the rest.
pub async fn runs_to_call_off(
    pool: &Pool,
    limit: i64,
    workflow: Option<&str>,
    after: Option<&str>,
) -> Result<Vec<RunToCallOff>> {
    let finals: Vec<&str> = IntentState::ALL
        .iter()
        .filter(|s| s.is_final())
        .map(|s| s.as_str())
        .collect();
    Ok(sqlx::query_as(
        "SELECT i.id AS intent_id, r.id AS run_id,
                CASE WHEN i.plan_run_id = r.id THEN 'plan_run' ELSE 'apply_run' END AS which
           FROM workflow_runs r
           JOIN action_intents i ON i.id = r.action_intent_id
          WHERE r.status = ANY($5) AND r.stop_requested_at IS NULL
            AND r.action_intent_id IS NOT NULL
            AND ($4::text IS NULL OR i.workflow_name = $4)
            AND ($6::text IS NULL OR r.id > $6)
            AND ((i.plan_run_id = r.id AND i.state = ANY($1))
                 OR (i.apply_run_id = r.id AND i.state = $2))
          ORDER BY r.id
          LIMIT $3",
    )
    .bind(&finals)
    .bind(IntentState::Withdrawn.as_str())
    .bind(limit)
    .bind(workflow)
    .bind(crate::models::RunStatus::texts(false))
    .bind(after)
    .fetch_all(pool)
    .await?)
}

/// The final states as a SQL list (`'denied', 'rejected', …`), in
/// [`IntentState::ALL`]'s order: what migration 131's partial index on
/// the final intents' `updated_at` names (a test holds the two together).
pub fn final_states_sql() -> String {
    IntentState::ALL
        .iter()
        .filter(|s| s.is_final())
        .map(|s| format!("'{}'", s.as_str()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Drop the plan's bytes (`action_decisions.plan`, keeping `plan_digest`)
/// of at most `limit` decisions whose intent is final and was last changed
/// (became final) before `cutoff` (RFC 3339): the plan retention
/// (`DAGRON_ACTIONS_PLAN_RETENTION_DAYS`). How many were dropped. An
/// intent whose time does not read is kept: what cannot be shown to be old
/// is not dropped. `bound`, where given, bounds the write in the database
/// ([`bound_statements`]).
pub async fn drop_retained_plans<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    cutoff: &str,
    limit: i64,
    workflow: Option<&str>,
    bound: Option<std::time::Duration>,
) -> Result<u64> {
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    // The final states written into the statement (the code's own words,
    // never a caller's), as migration 131's partial index
    // `idx_action_intents_final_updated` names them, so the planner can use
    // it; and the time compared as its text first (every time the intents
    // write is `stamp`'s one form, which sorts as it reads), which the
    // index's range scan serves, then read strictly
    // (`dagron_try_timestamptz`), so a time in another form is never
    // dropped on its text alone.
    let done = sqlx::query(&format!(
        "UPDATE action_decisions SET plan = NULL
          WHERE id IN (SELECT d.id FROM action_intents i
                         JOIN action_decisions d ON d.intent_id = i.id AND d.plan IS NOT NULL
                        WHERE i.state IN ({})
                          AND i.updated_at < $1
                          AND ($3::text IS NULL OR i.workflow_name = $3)
                          AND dagron_try_timestamptz(i.updated_at) < $1::timestamptz
                        LIMIT $2)",
        final_states_sql()
    ))
    .bind(cutoff)
    .bind(limit)
    .bind(workflow)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(done.rows_affected())
}

/// The latest decision of each of the intents `ids` (one where it has
/// any), read in one statement: a page of the intents list's.
pub async fn latest_decisions(pool: &Pool, ids: &[String]) -> Result<Vec<DecisionRow>> {
    Ok(sqlx::query_as(&format!(
        "SELECT DISTINCT ON (intent_id) {DECISION_COLUMNS} FROM action_decisions
          WHERE intent_id = ANY($1)
          ORDER BY intent_id, decided_at DESC, id DESC"
    ))
    .bind(ids)
    .fetch_all(pool)
    .await?)
}

/// The intent `id` and its decision, read in one snapshot: both as they
/// were before a settling, or both as it left them, never one of each.
pub async fn action_intent_with_decision(
    pool: &Pool,
    id: &str,
) -> Result<Option<(IntentRow, Option<DecisionRow>)>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let decision: Option<DecisionRow> = sqlx::query_as(&format!(
        "SELECT {DECISION_COLUMNS} FROM action_decisions WHERE intent_id = $1
          ORDER BY decided_at DESC, id DESC LIMIT 1"
    ))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some((row, decision)))
}

/// The plan the intent's decision was made on, as its bytes were when it
/// was decided (`action_decisions.plan`): what an apply is bound to, kept
/// whatever becomes of the artifact: its digest, and its bytes, `None` once
/// a retention sweep has dropped them.
pub async fn action_decision_plan(
    pool: &Pool,
    intent_id: &str,
) -> Result<Option<(String, Option<String>)>> {
    Ok(sqlx::query_as(
        "SELECT plan_digest, plan FROM action_decisions WHERE intent_id = $1
          ORDER BY decided_at DESC, id DESC LIMIT 1",
    )
    .bind(intent_id)
    .fetch_optional(pool)
    .await?)
}

/// Settle `intent`, still `proposed`, now that its plan run has ended:
/// with its plan and the decision the plan was given (the intent moves to
/// the decision's state, writing the decision, `action.planned` and
/// `action.decided`), or refused (`action.refused`). In one transaction,
/// under the intent's row lock, and only from `proposed`: `false` where
/// another settled it first, and then nothing is written.
///
/// `run` is the plan run's status and end as they were read to settle it
/// (`None`: the run was gone). They are read again here, the run's row
/// held (`FOR SHARE`) to the commit, and nothing is written where they are
/// not those any more: a run put back to run (a rerun) is not settled on
/// what its earlier end left, nor is one that has ended again since.
///
/// `settled_by` is who did (the sweeper,
/// [`crate::action_intent::SWEEPER`]), written into each event as
/// `settled_by`.
///
/// A plan is never decided past its time: the clock is read again once the
/// locks are held (the read of the artifacts, or a wait on a lock, may have
/// taken it past), and a plan past its time is refused
/// [`refusal::PLAN_EXPIRED`] here instead of decided. What was written is
/// the answer: `Some` of it (`settled`, or that refusal), `None` where
/// nothing was.
pub async fn settle_plan(
    pool: &Pool,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &PlanSettled,
    settled_by: &str,
) -> Result<Option<PlanSettled>> {
    settle_plan_audited(pool, intent, run, settled, settled_by, None, None).await
}

/// [`settle_plan`], with the `audit_log` row of the settling written in
/// its transaction (where one is given), and every statement of it bounded
/// to `bound` ([`bound_statements`]).
pub async fn settle_plan_audited<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &PlanSettled,
    settled_by: &str,
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<Option<PlanSettled>> {
    settle_plan_inner(
        db,
        intent,
        run,
        settled,
        settled_by,
        &chrono::Utc::now,
        audit,
        bound,
    )
    .await
}

/// [`settle_plan`] by `clock`, read once, when the locks are held: the
/// plan's time is judged by that instant, and every time written is it.
/// The system clock, but where a test sets the time the write sees (a plan
/// whose time passes while it is read).
///
/// For tests alone: callers use [`settle_plan`]. Public, and hidden from the
/// docs, because the tests that set the clock live in dagron-api, another
/// crate, where a `pub(crate)` or `#[cfg(test)]` item is not seen.
#[doc(hidden)]
pub async fn settle_plan_by_clock(
    pool: &Pool,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &PlanSettled,
    settled_by: &str,
    clock: &(dyn Fn() -> chrono::DateTime<chrono::Utc> + Sync),
) -> Result<Option<PlanSettled>> {
    settle_plan_inner(pool, intent, run, settled, settled_by, clock, None, None).await
}

#[allow(clippy::too_many_arguments)]
async fn settle_plan_inner<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &PlanSettled,
    settled_by: &str,
    clock: &(dyn Fn() -> chrono::DateTime<chrono::Utc> + Sync),
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<Option<PlanSettled>> {
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let state: Option<String> =
        sqlx::query_scalar("SELECT state FROM action_intents WHERE id = $1 FOR UPDATE")
            .bind(&intent.id)
            .fetch_optional(&mut *tx)
            .await?;
    if state.as_deref() != Some(IntentState::Proposed.as_str()) {
        tx.rollback().await?;
        return Ok(None);
    }
    let now_run: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1 FOR SHARE")
            .bind(&intent.plan_run_id)
            .fetch_optional(&mut *tx)
            .await?;
    let now_run = now_run
        .as_ref()
        .map(|(status, finished)| (status.as_str(), finished.as_deref()));
    if now_run != run {
        tx.rollback().await?;
        return Ok(None);
    }
    // The locks held: the clock read once, for the plan's time and for every
    // time this writes. The outbox orders events by `created_at` (it has no
    // sequence of its own), so the two events of one settling are a
    // microsecond apart, the plan before its decision, each written to the
    // microsecond.
    let at = clock();
    let stamp = crate::action_intent::stamp;
    let now = stamp(at);
    let then = stamp(at + chrono::TimeDelta::microseconds(1));
    let late;
    let settled = match settled {
        PlanSettled::Planned { .. }
            if crate::action_intent::plan_expired(&intent.plan_expires_at, at) =>
        {
            late = PlanSettled::Refused(crate::action_intent::plan_expired_refusal(
                &intent.plan_expires_at,
            ));
            &late
        }
        settled => settled,
    };
    let subject = Subject {
        intent_id: &intent.id,
        workflow: &intent.workflow_name,
        class: &intent.class,
        target: &intent.target,
        plan_run: &intent.plan_run_id,
    };
    match settled {
        PlanSettled::Planned { plan, decision } => {
            let to = decision.decision.state();
            // proposed → planned → the decision's state, in this one write.
            if !(IntentState::Proposed.may_move_to(IntentState::Planned)
                && IntentState::Planned.may_move_to(to))
            {
                bail!("an intent does not move from planned to {to}");
            }
            sqlx::query(
                "UPDATE action_intents SET state = $2, plan_digest = $3, updated_at = $4 WHERE id = $1",
            )
            .bind(&intent.id)
            .bind(to.as_str())
            .bind(&plan.digest)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO action_decisions
                   (id, intent_id, plan_digest, decision, reasons, approvers, approval_timeout_secs,
                    policy, policy_digest, decided_at, plan)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            )
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(&intent.id)
            .bind(&plan.digest)
            .bind(decision.decision.as_str())
            .bind(serde_json::to_string(&decision.reasons)?)
            .bind(serde_json::to_string(&decision.approvers)?)
            .bind(
                decision
                    .approval_timeout_secs
                    .map(|s| s.min(i64::MAX as u64) as i64),
            )
            .bind(&decision.policy)
            .bind(&decision.policy_digest)
            .bind(&now)
            .bind(&plan.plan)
            .execute(&mut *tx)
            .await?;
            let planned = event_payload(
                subject,
                IntentState::Planned,
                &now,
                serde_json::json!({
                    "plan_digest": plan.digest,
                    "exceeds": plan.exceeds,
                    "settled_by": settled_by,
                }),
            );
            insert_event(&mut tx, &intent.plan_run_id, event::PLANNED, &planned, &now).await?;
            let decided = event_payload(
                subject,
                to,
                &then,
                serde_json::json!({
                    "plan_digest": plan.digest,
                    "decision": decision.decision.as_str(),
                    "reasons": decision.reasons,
                    "approvers": decision.approvers,
                    "policy": decision.policy,
                    "policy_digest": decision.policy_digest,
                    "settled_by": settled_by,
                }),
            );
            insert_event(
                &mut tx,
                &intent.plan_run_id,
                event::DECIDED,
                &decided,
                &then,
            )
            .await?;
        }
        PlanSettled::Refused(refusal) => {
            sqlx::query(
                "UPDATE action_intents SET state = $2, refusal = $3, updated_at = $4 WHERE id = $1",
            )
            .bind(&intent.id)
            .bind(IntentState::Refused.as_str())
            .bind(serde_json::to_string(refusal)?)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
            let refused = event_payload(
                subject,
                IntentState::Refused,
                &now,
                serde_json::json!({ "refusal": refusal, "settled_by": settled_by }),
            );
            insert_event(&mut tx, &intent.plan_run_id, event::REFUSED, &refused, &now).await?;
        }
    }
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(Some(settled.clone()))
}

/// What [`withdraw_intent`] came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Withdrawal {
    /// Withdrawn now: its plan run, where it still goes, is the caller's to
    /// call off.
    Withdrawn,
    /// It was withdrawn already: nothing is written.
    Already,
    /// Past where it may be withdrawn: its state.
    NotWithdrawable(String),
    /// No such intent.
    Unknown,
}

/// Withdraw the intent `id`, by `by` (a subject): from a state before
/// anything was applied ([`crate::action_intent::withdrawable_states`]) to
/// `withdrawn`, writing `action.withdrawn`, under its row lock in one
/// transaction. Who may is the caller's to have checked.
pub async fn withdraw_intent(pool: &Pool, id: &str, by: &str) -> Result<Withdrawal> {
    let mut tx = pool.begin().await?;
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(Withdrawal::Unknown);
    };
    let state = IntentState::parse(&row.state);
    if state == Some(IntentState::Withdrawn) {
        tx.rollback().await?;
        return Ok(Withdrawal::Already);
    }
    if !state.is_some_and(|s| s.may_move_to(IntentState::Withdrawn)) {
        tx.rollback().await?;
        return Ok(Withdrawal::NotWithdrawable(row.state));
    }
    // The clock is read under the lock, after the checks: a settling that
    // committed while this waited for the lock is never stamped after the
    // withdrawal that follows it.
    let now = crate::action_intent::stamp(chrono::Utc::now());
    sqlx::query("UPDATE action_intents SET state = $2, updated_at = $3 WHERE id = $1")
        .bind(id)
        .bind(IntentState::Withdrawn.as_str())
        .bind(&now)
        .execute(&mut *tx)
        .await?;
    let subject = Subject {
        intent_id: &row.id,
        workflow: &row.workflow_name,
        class: &row.class,
        target: &row.target,
        plan_run: &row.plan_run_id,
    };
    let payload = event_payload(
        subject,
        IntentState::Withdrawn,
        &now,
        serde_json::json!({ "withdrawn_by": by, "from": row.state }),
    );
    insert_event(&mut tx, &row.plan_run_id, event::WITHDRAWN, &payload, &now).await?;
    tx.commit().await?;
    Ok(Withdrawal::Withdrawn)
}

/// Put the provenance mark on run `run_id`: the intent `intent_id` it is
/// the plan or the apply run of (`workflow_runs.action_intent_id`, of
/// migration 130). Written only here, in the run's own transaction.
pub(super) async fn mark_run(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: &str,
    intent_id: &str,
) -> Result<()> {
    sqlx::query("UPDATE workflow_runs SET action_intent_id = $2 WHERE id = $1")
        .bind(run_id)
        .bind(intent_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Lock the intent `exec.intent_id` (`FOR UPDATE`) and hold it to what an
/// execute needs: `awaiting_execute`, the digest given its plan's, its
/// plan's time not passed by the clock read now, under the lock. Refused
/// with [`ExecuteRefused`], which ends the transaction.
pub(super) async fn hold_for_execute(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    exec: &Execute<'_>,
) -> Result<IntentRow> {
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(exec.intent_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        bail!("no intent '{}'", exec.intent_id);
    };
    let digest = row.plan_digest.clone().unwrap_or_default();
    let mismatch = digest.is_empty() || digest != exec.plan_digest;
    // Executed already: answered with its one apply run only for the digest
    // it was executed on, and only while the intent is at its gate or past
    // it by its apply run; one withdrawn, rejected, timed out or refused
    // since is not executable.
    if let Some(run) = &row.apply_run_id {
        if mismatch {
            return Err(anyhow::Error::new(ExecuteRefused::DigestMismatch(digest)));
        }
        if IntentState::parse(&row.state).is_some_and(IntentState::answers_a_repeated_execute) {
            return Err(anyhow::Error::new(ExecuteRefused::Executed(run.clone())));
        }
        return Err(anyhow::Error::new(ExecuteRefused::NotExecutable(row.state)));
    }
    if row.state != IntentState::AwaitingExecute.as_str() {
        return Err(anyhow::Error::new(ExecuteRefused::NotExecutable(row.state)));
    }
    if mismatch {
        return Err(anyhow::Error::new(ExecuteRefused::DigestMismatch(digest)));
    }
    if crate::action_intent::plan_expired(&row.plan_expires_at, chrono::Utc::now()) {
        return Err(anyhow::Error::new(ExecuteRefused::Expired));
    }
    // Its target's quarantine is asked later, under the target's lock,
    // after the admission lock ([`hold_execute_to_quarantine`]).
    hold_to_proposed_workflow(tx, &row).await?;
    if !IntentState::AwaitingExecute.may_move_to(exec.to) {
        bail!(
            "an intent does not move from awaiting_execute to {}",
            exec.to
        );
    }
    Ok(row)
}

/// Hold the intent `row` (locked) to its action workflow as it was
/// proposed under, in the execute's transaction: the workflow still there
/// and `active`, its row shared-locked (`FOR SHARE`) to the commit so that
/// no pause or retire lands between this and the apply run; and the spec
/// at the intent's `workflow_version` (its history row, or the workflow's
/// own where that is the version) the one whose sha256 the intent recorded,
/// which is what the apply run was compiled from. Refused with
/// [`ExecuteRefused::Changed`] (gone, or another spec) or
/// [`ExecuteRefused::NotActive`] (its state), which ends the transaction.
/// What the API checked before compiling, asked again under the lock.
///
/// Lock order, everywhere an intent is locked: the intent, then its
/// workflow (this `FOR SHARE`), then task rows (the run's, written after).
/// No path takes a workflow row and then an intent's.
///
/// What the share lock holds up, and for how long: only a write to this
/// one action workflow's row (a save, a pause or retire, a delete, a
/// GitOps sync or a bundle import of it, each an operator's act), which
/// waits for this execute to commit. Nothing hot locks `workflows` rows:
/// the engine's run start and scheduler, and every run submit, read them
/// without a lock. The wait is this transaction's rest: the admission
/// advisory lock (an apply run's key is `when_full: refuse`, so it waits
/// only on other admissions' short sections, never on a run) and the
/// compiled apply run's few task rows. So the lock is kept here, from the
/// check to the commit, which is what makes a pause that commits first
/// refuse the execute and one that commits after leave the run made.
async fn hold_to_proposed_workflow(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &IntentRow,
) -> Result<()> {
    let current: Option<(String, i64, String)> =
        sqlx::query_as("SELECT state, version, spec FROM workflows WHERE id = $1 FOR SHARE")
            .bind(&row.workflow_id)
            .fetch_optional(&mut **tx)
            .await?;
    let versioned: Option<String> = sqlx::query_scalar(
        "SELECT spec FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(&row.workflow_id)
    .bind(row.workflow_version)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((state, version, spec)) = current else {
        return Err(anyhow::Error::new(ExecuteRefused::Changed));
    };
    let proposed = versioned.or((version == row.workflow_version).then_some(spec));
    let same = proposed
        .is_some_and(|s| dagron_crypto::bundle::sha256_hex(s.as_bytes()) == row.spec_sha256);
    if !same {
        return Err(anyhow::Error::new(ExecuteRefused::Changed));
    }
    // The one rule the API's routes ask too.
    if !crate::models::workflow_is_runnable(&state) {
        return Err(anyhow::Error::new(ExecuteRefused::NotActive(state)));
    }
    Ok(())
}

/// The intent `row`, locked by [`hold_for_execute`], executed: moved to
/// `exec.to` with its apply run `run_id`, who executed it and when, and its
/// `action.executed` event (the apply run as the event's run). The plan's
/// time is read once more here, after the admission lock and every other
/// wait of the run's transaction, with the clock that stamps
/// `executed_at`: past it, [`ExecuteRefused::Expired`], and the run is not
/// made (the transaction ends).
pub(super) async fn write_executed(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: &str,
    row: &IntentRow,
    exec: &Execute<'_>,
) -> Result<()> {
    let at = chrono::Utc::now();
    if crate::action_intent::plan_expired(&row.plan_expires_at, at) {
        return Err(anyhow::Error::new(ExecuteRefused::Expired));
    }
    let now = crate::action_intent::stamp(at);
    sqlx::query(
        "UPDATE action_intents SET state = $2, apply_run_id = $3, executed_by = $4,
                executed_at = $5, updated_at = $5, executed_by_email = $6
          WHERE id = $1",
    )
    .bind(&row.id)
    .bind(exec.to.as_str())
    .bind(run_id)
    .bind(exec.executed_by)
    .bind(&now)
    .bind(exec.executed_by_email.filter(|e| !e.trim().is_empty()))
    .execute(&mut **tx)
    .await?;
    let payload = event_payload(
        subject_of(row),
        exec.to,
        &now,
        serde_json::json!({
            "apply_run": run_id,
            "plan_digest": row.plan_digest,
            "executed_by": exec.executed_by,
        }),
    );
    insert_event(tx, run_id, event::EXECUTED, &payload, &now).await
}

/// Which intent `row` is, as its events name it.
fn subject_of(row: &IntentRow) -> Subject<'_> {
    Subject {
        intent_id: &row.id,
        workflow: &row.workflow_name,
        class: &row.class,
        target: &row.target,
        plan_run: &row.plan_run_id,
    }
}

/// Refuse the intent `id` with `refusal`, where it is still `from`: moved
/// to `refused` under its row lock, with its `action.refused` event (its
/// plan run as the event's run), by `by` (a subject). `false` where it had
/// moved on and nothing was written.
pub async fn refuse_intent(
    pool: &Pool,
    id: &str,
    from: IntentState,
    refusal: &Refusal,
    by: &str,
) -> Result<bool> {
    refuse_intent_audited(pool, id, from, refusal, by, None, None).await
}

/// [`refuse_intent`], with the `audit_log` row of the refusal written in
/// its transaction (where one is given), and every statement of it bounded
/// to `bound` ([`bound_statements`]).
pub async fn refuse_intent_audited<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    id: &str,
    from: IntentState,
    refusal: &Refusal,
    by: &str,
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<bool> {
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row.filter(|r| r.state == from.as_str()) else {
        tx.rollback().await?;
        return Ok(false);
    };
    if !from.may_move_to(IntentState::Refused) {
        bail!("an intent does not move from {from} to refused");
    }
    let now = crate::action_intent::stamp(chrono::Utc::now());
    sqlx::query(
        "UPDATE action_intents SET state = $2, refusal = $3, updated_at = $4 WHERE id = $1",
    )
    .bind(id)
    .bind(IntentState::Refused.as_str())
    .bind(serde_json::to_string(refusal)?)
    .bind(&now)
    .execute(&mut *tx)
    .await?;
    let payload = event_payload(
        subject_of(&row),
        IntentState::Refused,
        &now,
        serde_json::json!({ "refusal": refusal, "refused_by": by }),
    );
    insert_event(&mut tx, &row.plan_run_id, event::REFUSED, &payload, &now).await?;
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(true)
}

/// The intent whose apply run is `run_id`, and who executed it.
pub async fn action_intent_of_apply_run(
    pool: &Pool,
    run_id: &str,
) -> Result<Option<(IntentRow, Option<String>)>> {
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE apply_run_id = $1"
    ))
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| {
        let by = row.executed_by.clone();
        (row, by)
    }))
}

/// The intent `run_id` belongs to by its provenance mark, where the mark
/// holds: the run carries one, its workflow is a compiled action run's
/// (`action-plan`, `action-apply`, `action-recover`), and the intent it names
/// has this run as its plan, its apply or its recovery run. `None` otherwise: what the engine's dispatch
/// asks before a task may run as an action class's account.
pub async fn action_run_intent(pool: &Pool, run_id: &str) -> Result<Option<String>> {
    let found: Option<String> = sqlx::query_scalar(
        "SELECT i.id FROM workflow_runs r
           JOIN workflow_definitions d ON d.id = r.definition_id
           JOIN action_intents i ON i.id = r.action_intent_id
          WHERE r.id = $1
            AND lower(trim(d.name)) IN ($2, $3, $4)
            AND (i.plan_run_id = r.id OR i.apply_run_id = r.id OR i.recover_run_id = r.id)",
    )
    .bind(run_id)
    .bind(crate::action::PLAN_DAG)
    .bind(crate::action::APPLY_DAG)
    .bind(crate::action::RECOVER_DAG)
    .fetch_optional(pool)
    .await?;
    Ok(found)
}

/// An answer to the gate of the apply run of the intent `intent_id`, in
/// the gate's own transaction `tx` (dagron-api's approve or reject): the
/// intent, locked, must be `awaiting_approval` ([`GateNotOpen`] otherwise,
/// which ends the transaction), and moves to `applying` (approved) or
/// `rejected`, with `action.approved` or `action.rejected` (the apply run as
/// the event's run). An approval on a quarantined target is refused
/// (`target_quarantined`).
pub async fn answer_action_gate(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    intent_id: &str,
    approve: bool,
    decided_by: &str,
    comment: Option<&str>,
) -> Result<()> {
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(intent_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        bail!("no intent '{intent_id}'")
    };
    if row.state != IntentState::AwaitingApproval.as_str() {
        return Err(anyhow::Error::new(GateNotOpen(row.state)));
    }
    // An approval of an apply on a target quarantined since its execute
    // (a recovery of another intent of it, say) is refused
    // ([`IntentRefused`], `target_quarantined`, which ends the
    // transaction): the gate is left waiting, to be rejected or to time out.
    // Asked under the target's lock, after the intent's row (the order every
    // action path keeps: `create_run_written`). A rejection is not held.
    if approve {
        lock_target(tx, &row.target).await?;
        if let Some(q) = quarantine_in(tx, &row.target).await? {
            return Err(anyhow::Error::new(IntentRefused(q.refusal())));
        }
    }
    let (to, event_type) = if approve {
        (IntentState::Applying, event::APPROVED)
    } else {
        (IntentState::Rejected, event::REJECTED)
    };
    // An intent at its gate has its apply run; one without is an error,
    // never an event with an empty run.
    let Some(run) = row.apply_run_id.clone() else {
        bail!("intent '{intent_id}' is awaiting_approval with no apply run");
    };
    let now = crate::action_intent::stamp(chrono::Utc::now());
    sqlx::query("UPDATE action_intents SET state = $2, updated_at = $3 WHERE id = $1")
        .bind(intent_id)
        .bind(to.as_str())
        .bind(&now)
        .execute(&mut **tx)
        .await?;
    let payload = event_payload(
        subject_of(&row),
        to,
        &now,
        serde_json::json!({ "apply_run": run, "decided_by": decided_by, "comment": comment }),
    );
    insert_event(tx, &run, event_type, &payload, &now).await
}

/// How an apply run stands, read in one snapshot: its status and end, each
/// task's status, and whether its gate was rejected for its time passing.
/// `None` where there is no such run.
pub async fn apply_run_status(
    pool: &Pool,
    run_id: &str,
) -> Result<Option<crate::action_intent::ApplyRunFound>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let row: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((status, finished_at)) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let tasks: Vec<(String, String, Option<String>)> =
        sqlx::query_as("SELECT name, status, decided_by FROM task_runs WHERE run_id = $1")
            .bind(run_id)
            .fetch_all(&mut *tx)
            .await?;
    tx.commit().await?;
    let gate_timed_out = tasks.iter().any(|(name, status, by)| {
        name == crate::action::GATE
            && status == "failed"
            && by.as_deref() == Some(crate::models::APPROVAL_TIMEOUT_DECIDER)
    });
    Ok(Some(crate::action_intent::ApplyRunFound {
        status,
        finished_at,
        tasks: tasks.into_iter().map(|(n, s, _)| (n, s)).collect(),
        gate_timed_out,
        record: None,
    }))
}

/// How the tasks of an apply run stand, as a recovery asks before it acts:
/// those whose end its engine could not confirm gone, whatever their
/// status (cancelled with a stop not confirmed, or failed with a process
/// not seen to go: their output the engine's
/// [`crate::models::UNCONFIRMED_STOP_NOTE`], their work maybe still going), and those still held (`running`, a claim and a
/// lease on them).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunStopped {
    pub unconfirmed: Vec<String>,
    pub live: Vec<String>,
}

impl RunStopped {
    /// Every task of it confirmed stopped: none unconfirmed, none held.
    pub fn all_stopped(&self) -> bool {
        self.unconfirmed.is_empty() && self.live.is_empty()
    }
}

/// The runs of intents on `target` (apply runs and recovery runs, every
/// intent's), each with its intent, with a task not confirmed stopped, read
/// in `tx`: one
/// whose end its engine could not confirm gone
/// ([`crate::models::UNCONFIRMED_STOP_NOTE`]), or still running. The same
/// test as [`apply_run_stopped`], of each run.
async fn unconfirmed_runs_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &str,
) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT r.run, i.id FROM action_intents i
           CROSS JOIN LATERAL (VALUES (i.apply_run_id), (i.recover_run_id)) AS r(run)
          WHERE i.target = $1 AND r.run IS NOT NULL
            AND EXISTS (SELECT 1 FROM task_runs t WHERE t.run_id = r.run
                         AND (t.status = 'running'
                              OR COALESCE(t.output, '') LIKE $2 || '%'))
          ORDER BY i.created_at, r.run",
    )
    .bind(target)
    .bind(crate::models::UNCONFIRMED_STOP_NOTE)
    .fetch_all(&mut **tx)
    .await?)
}

/// The targets with more than one open intent (as the caps count them), each with them,
/// `workflow`'s alone where one is given: none where one open intent a
/// target holds, as it must for the sweeper to act on any (an install that
/// ran with a cap above one before may have left some).
pub async fn targets_shared(
    pool: &Pool,
    workflow: Option<&str>,
) -> Result<Vec<(String, Vec<String>)>> {
    Ok(sqlx::query_as(concat!(
        "SELECT target, array_agg(id ORDER BY created_at, id) FROM action_intents
          WHERE ($1::text IS NULL OR workflow_name = $1) AND ",
        open_intent!(),
        " GROUP BY target HAVING COUNT(*) > 1 ORDER BY target"
    ))
    .bind(workflow)
    .bind(crate::action_intent::lapsing_states())
    .bind(chrono::Utc::now().to_rfc3339())
    .bind(crate::action_intent::held_states())
    .fetch_all(pool)
    .await?)
}

/// [`RunStopped`] of the run `run_id` (nothing, where it has no task).
pub async fn apply_run_stopped(pool: &Pool, run_id: &str) -> Result<RunStopped> {
    let rows: Vec<(String, bool, bool)> = sqlx::query_as(
        "SELECT name,
                status <> 'running' AND COALESCE(output, '') LIKE $2 || '%',
                status = 'running'
           FROM task_runs WHERE run_id = $1 ORDER BY name",
    )
    .bind(run_id)
    .bind(crate::models::UNCONFIRMED_STOP_NOTE)
    .fetch_all(pool)
    .await?;
    let mut stopped = RunStopped::default();
    for (name, unconfirmed, live) in rows {
        if unconfirmed {
            stopped.unconfirmed.push(name);
        } else if live {
            stopped.live.push(name);
        }
    }
    Ok(stopped)
}

/// What [`confirm_stopped`] came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopConfirmed {
    /// Confirmed: the tasks whose stop was not confirmed, and the intent's
    /// state as it was read (the confirmation moves none).
    Confirmed(Vec<String>, String),
    /// No such intent.
    NoIntent,
    /// It waits for no stop (not `recovering`, its recovery run made, or no
    /// task of its apply run with a stop not confirmed): its state.
    NotWaiting(String),
}

/// An admin's word that the apply run of the `recovering` intent
/// `intent_id` has stopped (its old work gone, checked on the cluster):
/// each task of it whose stop its engine could not confirm
/// ([`crate::models::UNCONFIRMED_STOP_NOTE`]) says so now
/// ([`crate::models::CONFIRMED_STOP_NOTE`], who, why, and what it said),
/// so the sweeper's next pass makes the recovery run; with
/// `action.stop_confirmed` on the apply run, and `audit` (the request's
/// `audit_log` row, where the caller gives one), in one transaction under
/// the intent's row lock. Who may (an admin) is the caller's to have
/// checked.
pub async fn confirm_stopped(
    pool: &Pool,
    intent_id: &str,
    by: &str,
    reason: &str,
    audit: Option<&AuditRow>,
) -> Result<StopConfirmed> {
    let mut tx = pool.begin().await?;
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(intent_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(StopConfirmed::NoIntent);
    };
    // The runs whose stop it waits on: a recovering intent's apply run (no
    // recovery run made while its stop is not confirmed); a final intent's
    // apply run and recovery run (no quarantine of its target cleared while
    // either's is not).
    let fin = IntentState::parse(&row.state).is_some_and(IntentState::is_final);
    let runs: Vec<String> = match (
        row.state.as_str(),
        row.apply_run_id.as_deref(),
        row.recover_run_id.as_deref(),
    ) {
        (s, Some(apply), None) if s == IntentState::Recovering.as_str() => vec![apply.to_string()],
        (_, apply, recover) if fin => apply
            .into_iter()
            .chain(recover)
            .map(str::to_string)
            .collect(),
        _ => {
            tx.rollback().await?;
            return Ok(StopConfirmed::NotWaiting(row.state.clone()));
        }
    };
    let apply = runs.first().map(String::as_str).unwrap_or_default();
    let note = format!("{}: by {by}: {reason}", crate::models::CONFIRMED_STOP_NOTE);
    let names: Vec<String> = sqlx::query_scalar(
        "UPDATE task_runs SET output = $3 || ' (it said: ' || output || ')'
          WHERE run_id = ANY($1) AND status <> 'running' AND COALESCE(output, '') LIKE $2 || '%'
          RETURNING name",
    )
    .bind(&runs)
    .bind(crate::models::UNCONFIRMED_STOP_NOTE)
    .bind(&note)
    .fetch_all(&mut *tx)
    .await?;
    if names.is_empty() {
        tx.rollback().await?;
        return Ok(StopConfirmed::NotWaiting(row.state));
    }
    let now = crate::action_intent::stamp(chrono::Utc::now());
    let payload = event_payload(
        subject_of(&row),
        IntentState::parse(&row.state).unwrap_or(IntentState::Recovering),
        &now,
        serde_json::json!({
            "runs": runs, "confirmed_by": by, "reason": reason, "tasks": names,
        }),
    );
    insert_event(&mut tx, apply, event::STOP_CONFIRMED, &payload, &now).await?;
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(StopConfirmed::Confirmed(names, row.state.clone()))
}

/// The event an intent's move to `to` writes, by the sweeper.
fn move_event(to: IntentState) -> Result<&'static str> {
    Ok(match to {
        IntentState::Verifying => event::VERIFYING,
        IntentState::Succeeded => event::SUCCEEDED,
        IntentState::RolledBack => event::ROLLED_BACK,
        IntentState::RollbackFailed => event::ROLLBACK_FAILED,
        IntentState::Recovering => event::RECOVERING,
        IntentState::Refused => event::REFUSED,
        IntentState::ApprovalTimeout => event::APPROVAL_TIMEOUT,
        other => bail!("the sweeper does not move an executed intent to {other}"),
    })
}

/// Move the executed intent `intent`, which has no apply run (a record
/// that cannot be), to `recovering`: under its row lock, only from the
/// state it was read in and while it still has none, its verdict naming
/// `reason` (`intent_corrupt`), its `action.recovering` event on its plan
/// run, and the `audit_log` row, where one is given, in its transaction;
/// every statement bounded to `bound`. `false` where it had moved on.
pub async fn recover_corrupt_intent<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    intent: &IntentRow,
    reason: &str,
    settled_by: &str,
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<bool> {
    let Some(from) = IntentState::parse(&intent.state) else {
        bail!("intent '{}' is in no state this dagron knows", intent.id);
    };
    if !from.may_move_to(IntentState::Recovering) {
        bail!("an intent does not move from {from} to recovering");
    }
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let still: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT state, apply_run_id FROM action_intents WHERE id = $1 FOR UPDATE")
            .bind(&intent.id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(&still, Some((state, None)) if state.as_str() == from.as_str()) {
        tx.rollback().await?;
        return Ok(false);
    }
    let now = crate::action_intent::stamp(chrono::Utc::now());
    let verdict = serde_json::json!({
        "run_status": null,
        "outcome": null,
        "quarantine": null,
        "reason": reason,
    });
    sqlx::query(
        "UPDATE action_intents SET state = $2, verdict = $3, updated_at = $4 WHERE id = $1",
    )
    .bind(&intent.id)
    .bind(IntentState::Recovering.as_str())
    .bind(verdict.to_string())
    .bind(&now)
    .execute(&mut *tx)
    .await?;
    let payload = event_payload(
        subject_of(intent),
        IntentState::Recovering,
        &now,
        serde_json::json!({ "settled_by": settled_by, "verdict": verdict }),
    );
    insert_event(
        &mut tx,
        &intent.plan_run_id,
        move_event(IntentState::Recovering)?,
        &payload,
        &now,
    )
    .await?;
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(true)
}

/// End the `recovering` intent `intent` that no recovery run can be made
/// for (no apply run or plan to recover from, or inputs that do not read):
/// `rollback_failed`, its verdict `reason` (`intent_corrupt: …`) with
/// `quarantine: true`, and its target quarantined, under its row lock and
/// only while it is still `recovering` with no recovery run; its
/// `action.rollback_failed` on its apply run, or its plan run where it has
/// none. Failing closed: the quarantine holds the target, and an admin's
/// clear is the way out. `false` where it had moved on.
pub async fn fail_unrecoverable_intent<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    intent: &IntentRow,
    reason: &str,
    settled_by: &str,
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<bool> {
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let still: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT state, recover_run_id FROM action_intents WHERE id = $1 FOR UPDATE")
            .bind(&intent.id)
            .fetch_optional(&mut *tx)
            .await?;
    if !matches!(&still, Some((state, None)) if state.as_str() == IntentState::Recovering.as_str())
    {
        tx.rollback().await?;
        return Ok(false);
    }
    let now = crate::action_intent::stamp(chrono::Utc::now());
    let verdict = serde_json::json!({
        "run_status": null,
        "outcome": null,
        "quarantine": true,
        "reason": reason,
        "recovered": false,
    });
    sqlx::query(
        "UPDATE action_intents SET state = $2, verdict = $3, updated_at = $4 WHERE id = $1",
    )
    .bind(&intent.id)
    .bind(IntentState::RollbackFailed.as_str())
    .bind(verdict.to_string())
    .bind(&now)
    .execute(&mut *tx)
    .await?;
    let run = intent
        .apply_run_id
        .clone()
        .unwrap_or_else(|| intent.plan_run_id.clone());
    let payload = event_payload(
        subject_of(intent),
        IntentState::RollbackFailed,
        &now,
        serde_json::json!({ "settled_by": settled_by, "verdict": verdict }),
    );
    insert_event(
        &mut tx,
        &run,
        move_event(IntentState::RollbackFailed)?,
        &payload,
        &now,
    )
    .await?;
    let ended = IntentRow {
        state: IntentState::RollbackFailed.as_str().to_string(),
        ..intent.clone()
    };
    let reason_of = serde_json::json!({
        "code": refusal::TARGET_QUARANTINED,
        "message": "the intent ended rollback_failed: nothing could recover it, its target not known to be as planned",
        "detail": verdict,
    });
    quarantine_target(&mut tx, &ended, &run, &reason_of, &now).await?;
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(true)
}

/// Move the executed intent `intent` as its apply run says (`settled`,
/// [`crate::action_intent::settle_apply_run`]), by `settled_by`: under its
/// row lock, in one transaction, only from the state it was read in, and
/// only while its apply run's status and end are still `run` as they were
/// read (`None`: the run was gone), its row held `FOR SHARE` to the commit.
/// An `applying` intent whose run says `succeeded` moves through
/// `verifying`, writing both events. The intent's `refusal` and `verdict`
/// are written with the move that ends the apply's part. `false` where it
/// had moved on, or its run had, and nothing was written.
pub async fn move_executed(
    pool: &Pool,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &crate::action_intent::ApplySettled,
    settled_by: &str,
) -> Result<bool> {
    move_executed_audited(pool, intent, run, settled, settled_by, None, None).await
}

/// [`move_executed`], with the `audit_log` row of the move written in its
/// transaction (where one is given), and every statement of it bounded to
/// `bound` ([`bound_statements`]).
pub async fn move_executed_audited<'c>(
    db: impl sqlx::Acquire<'c, Database = sqlx::Postgres>,
    intent: &IntentRow,
    run: Option<(&str, Option<&str>)>,
    settled: &crate::action_intent::ApplySettled,
    settled_by: &str,
    audit: Option<&AuditRow>,
    bound: Option<std::time::Duration>,
) -> Result<bool> {
    let Some(from) = IntentState::parse(&intent.state) else {
        bail!("intent '{}' is in no state this dagron knows", intent.id);
    };
    let to = settled.to;
    let path: Vec<IntentState> = if from.may_move_to(to) {
        vec![to]
    } else if from.may_move_to(IntentState::Verifying) && IntentState::Verifying.may_move_to(to) {
        vec![IntentState::Verifying, to]
    } else {
        bail!("an intent does not move from {from} to {to}");
    };
    // The run the move is made on: the recovery run, for an intent
    // recovering; its apply run otherwise.
    // (A recovery never made, its workflow gone, is ended on the apply run.)
    let (held, key) = if from == IntentState::Recovering && intent.recover_run_id.is_some() {
        (intent.recover_run_id.as_deref(), "recover_run")
    } else {
        (intent.apply_run_id.as_deref(), "apply_run")
    };
    let Some(apply_run) = held else {
        bail!("intent '{}' is {from} with no {key}", intent.id);
    };
    let mut tx = db.begin().await?;
    bound_statements(&mut tx, bound).await?;
    let state: Option<String> =
        sqlx::query_scalar("SELECT state FROM action_intents WHERE id = $1 FOR UPDATE")
            .bind(&intent.id)
            .fetch_optional(&mut *tx)
            .await?;
    if state.as_deref() != Some(from.as_str()) {
        tx.rollback().await?;
        return Ok(false);
    }
    let now_run: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1 FOR SHARE")
            .bind(apply_run)
            .fetch_optional(&mut *tx)
            .await?;
    let now_run = now_run
        .as_ref()
        .map(|(status, finished)| (status.as_str(), finished.as_deref()));
    if now_run != run {
        tx.rollback().await?;
        return Ok(false);
    }
    // A move for the gate's timeout holds the gate as it was read: failed
    // by its timeout. One a retry or a clear reset meanwhile is stale, and
    // nothing is written, as for a state that moved on.
    if to == IntentState::ApprovalTimeout {
        let decided: Option<Option<String>> = sqlx::query_scalar(
            "SELECT decided_by FROM task_runs
              WHERE run_id = $1 AND name = $2 AND status = 'failed' FOR SHARE",
        )
        .bind(apply_run)
        .bind(crate::action::GATE)
        .fetch_optional(&mut *tx)
        .await?;
        if decided.flatten().as_deref() != Some(crate::models::APPROVAL_TIMEOUT_DECIDER) {
            tx.rollback().await?;
            return Ok(false);
        }
    }
    let at = chrono::Utc::now();
    let stamps: Vec<String> = (0..path.len())
        .map(|i| crate::action_intent::stamp(at + chrono::TimeDelta::microseconds(i as i64)))
        .collect();
    let last = stamps.last().cloned().unwrap_or_default();
    let refusal = match &settled.refusal {
        Some(r) => Some(serde_json::to_string(r)?),
        None => None,
    };
    let verdict = match &settled.verdict {
        Some(v) => Some(serde_json::to_string(v)?),
        None => None,
    };
    sqlx::query(
        "UPDATE action_intents
            SET state = $2, updated_at = $3,
                refusal = COALESCE($4, refusal), verdict = COALESCE($5, verdict)
          WHERE id = $1",
    )
    .bind(&intent.id)
    .bind(to.as_str())
    .bind(&last)
    .bind(&refusal)
    .bind(&verdict)
    .execute(&mut *tx)
    .await?;
    for (step, now) in path.iter().zip(&stamps) {
        let mut extra = serde_json::json!({ key: apply_run, "settled_by": settled_by });
        // A move on the recovery run names the apply run too, as every
        // other move does: one key a consumer reads on any end.
        if key != "apply_run" {
            extra["apply_run"] = serde_json::json!(intent.apply_run_id);
        }
        if *step == to {
            if let Some(r) = &settled.refusal {
                extra["refusal"] = serde_json::to_value(r)?;
            }
            if let Some(v) = &settled.verdict {
                extra["verdict"] = v.clone();
            }
        }
        let payload = event_payload(subject_of(intent), *step, now, extra);
        insert_event(&mut tx, apply_run, move_event(*step)?, &payload, now).await?;
    }
    if settled.quarantine {
        let reason = serde_json::json!({
            "code": refusal::TARGET_QUARANTINED,
            "message": format!("the intent ended {to}, its target not known to be as planned"),
            "detail": settled.verdict,
        });
        let moved = IntentRow {
            state: to.as_str().to_string(),
            ..intent.clone()
        };
        // A microsecond after the move's last event: the outbox orders
        // events by `created_at`, so the quarantine follows the end that
        // made it, never ties with it.
        let after =
            crate::action_intent::stamp(at + chrono::TimeDelta::microseconds(path.len() as i64));
        quarantine_target(&mut tx, &moved, apply_run, &reason, &after).await?;
    }
    insert_audit(&mut tx, audit).await?;
    tx.commit().await?;
    Ok(true)
}

/// Why no recovery run was made: the intent is not `recovering`, or has one
/// already. Ends the transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryNotDue(pub String);

impl std::fmt::Display for RecoveryNotDue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no recovery run is due: {}", self.0)
    }
}

impl std::error::Error for RecoveryNotDue {}

/// Lock the intent `id` and hold it to being `recovering` with no recovery
/// run yet ([`RecoveryNotDue`] otherwise): in the recovery run's own
/// transaction, before its admission.
pub(super) async fn hold_for_recovery(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &str,
) -> Result<IntentRow> {
    let row: Option<IntentRow> = sqlx::query_as(&format!(
        "SELECT {INTENT_COLUMNS} FROM action_intents WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(anyhow::Error::new(RecoveryNotDue(format!(
            "no intent '{id}'"
        ))));
    };
    if row.state != IntentState::Recovering.as_str() {
        return Err(anyhow::Error::new(RecoveryNotDue(format!(
            "intent '{id}' is {}",
            row.state
        ))));
    }
    if let Some(run) = &row.recover_run_id {
        return Err(anyhow::Error::new(RecoveryNotDue(format!(
            "intent '{id}' has its recovery run {run}"
        ))));
    }
    Ok(row)
}

/// The intent `row`, locked by [`hold_for_recovery`], given its recovery
/// run `run_id`, with `action.recovery_started` (the recovery run as the
/// event's run).
pub(super) async fn write_recovery_started(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: &str,
    row: &IntentRow,
) -> Result<()> {
    let now = crate::action_intent::stamp(chrono::Utc::now());
    sqlx::query("UPDATE action_intents SET recover_run_id = $2, updated_at = $3 WHERE id = $1")
        .bind(&row.id)
        .bind(run_id)
        .bind(&now)
        .execute(&mut **tx)
        .await?;
    let payload = event_payload(
        subject_of(row),
        IntentState::Recovering,
        &now,
        serde_json::json!({ "recover_run": run_id, "apply_run": row.apply_run_id }),
    );
    insert_event(tx, run_id, event::RECOVERY_STARTED, &payload, &now).await
}

/// The intents `recovering` the sweeper is to look at, the least lately
/// tried first (then the oldest), at most `limit` (`workflow` as for [`intents_to_settle`]): with no recovery
/// run yet, or one that ended or is gone.
pub async fn recovering_to_settle(
    pool: &Pool,
    limit: i64,
    workflow: Option<&str>,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT i.id FROM action_intents i
           LEFT JOIN workflow_runs r ON r.id = i.recover_run_id
          WHERE i.state = $1
            AND ($4::text IS NULL OR i.workflow_name = $4)
            AND (i.recover_run_id IS NULL OR r.id IS NULL OR r.status = ANY($2))
          ORDER BY i.swept_at NULLS FIRST, i.created_at, i.id
          LIMIT $3",
    )
    .bind(IntentState::Recovering.as_str())
    .bind(ended_run_statuses())
    .bind(limit)
    .bind(workflow)
    .fetch_all(pool)
    .await?)
}
