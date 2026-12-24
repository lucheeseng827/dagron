//! Rollback intents and quarantine (docs/AGENT-ACTUATOR.md §8.4, A4.3b).
//!
//! - `POST /api/actions/intents/{id}/rollback`: a new intent (`kind:
//!   rollback`) that plans the target of a `succeeded` intent back to that
//!   intent's plan's `before`, against the target as it is now, and is then
//!   decided, executed and gated as any intent.
//! - `GET /api/actions/quarantine`: the targets quarantined (`?cleared=true`,
//!   the cleared ones too).
//! - `POST /api/actions/quarantine/{target}/clear`: an admin clears one,
//!   with a reason (the target percent-encoded, as one holds `/`).
//! - `POST /api/actions/intents/{id}/confirm-stopped`: an admin's word that
//!   the apply run of a `recovering` intent has stopped, where its engine
//!   could not confirm it, so its recovery run is made.

use std::collections::BTreeMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use dagron_core::action_intent::{self as intents, refusal, IntentState, NewIntent, Refusal};

use super::{
    agent_not_granted, built_refusal, coded, created_refusal_code, cross_site, internal, json_body,
    made_view, not_a_proposer, owns, printable, read_body, read_only, readable_or_unknown, refuse,
    same_site_or_bearer, shown, told, Answer, REASON_MAX,
};
use crate::auth::AuthUser;
use crate::routes::control;
use crate::state::AppState;

/// `POST /api/actions/intents/{id}/rollback`: `{reason, incident?}` → `201`
/// the rollback intent, `proposed`, with its plan run.
///
/// Who: the intent's proposer (while `DAGRON_ACTIONS_PROPOSERS` admits
/// them) or an admin, with proposing on, from this origin or with a token;
/// the caller is the new intent's proposer. From `succeeded` alone
/// (*decided*: `rolled_back` has nothing to undo, `rollback_failed` is
/// quarantined and a human's), and of a class whose change is undone (a
/// drain's evictions are not: `not_rollbackable`). The rollback is of the
/// same action, compiled as it is saved now (it must be `active`), with
/// the intent's inputs: a target that renders otherwise now is
/// `rollback_target_changed`. Its plan run's `plan` task reads the rolled
/// back plan through the cross-run route (`plan-rollback`): one whose plan
/// is gone from the store and from its decision (retention) is
/// `plan_unreadable` (a store that cannot say is a `503`, to try again).
/// One rollback of an intent open at a time (`rollback_open`); a rollback
/// intent is not rolled back (`not_rollbackable`, `detail.kind`). Through the
/// same caps and quarantine check as a proposal.
pub async fn rollback(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<(StatusCode, Json<Value>), Answer> {
    if crate::auth::is_agent(&auth.0) {
        return Err(agent_not_granted());
    }
    if crate::auth::is_viewer(&auth.0) {
        return Err(read_only());
    }
    if !same_site_or_bearer(&headers) {
        return Err(cross_site());
    }
    if matches!(state.action_proposers, crate::auth::ActionProposers::Off) {
        return Err(not_a_proposer(refusal::ACTIONS_DISABLED));
    }
    let original = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
            )
        })?;
    readable_or_unknown(&state, &auth, &id).await?;
    let admin = crate::auth::is_admin(&auth.0);
    if !owns(&auth.0, &original) && !admin {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::NOT_THE_PROPOSER,
                "an intent is rolled back by its proposer, or an admin",
            ),
        ));
    }
    if !admin {
        state
            .action_proposers
            .admits(&auth.0)
            .map_err(not_a_proposer)?;
    }
    let body = json_body(&headers, &body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    let body = read_body(body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    if !body.inputs.is_empty() {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(
                refusal::REQUEST_INVALID,
                "a rollback takes the inputs of the intent it rolls back: send {reason, \
                 incident?} alone",
            ),
        ));
    }
    if let Some(refused) = not_rollbackable(&original) {
        return Err(refused);
    }
    let Some(digest) = original.plan_digest.clone() else {
        return Err(internal("a succeeded intent has no plan digest", &id));
    };
    // The plan rolled back is read by the rollback's plan task, from the
    // store or the decision's copy: one gone from both is refused now.
    let kept = dagron_core::db::action_decision_plan(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent's decision could not be read", e))?
        .and_then(|(_, plan)| plan)
        .is_some();
    // The store is asked only where the decision kept no copy. A store that
    // cannot answer is no answer: `503`, to try again, never the refusal
    // for good that a plan known gone is.
    let in_store = match state.artifact_store.as_deref() {
        Some(_) if kept => true,
        Some(store) => store
            .exists(&dagron_artifact::ArtifactKey::new(
                original.plan_run_id.clone(),
                intents::PLAN_TASK.to_string(),
                intents::PLAN_FILE.to_string(),
            ))
            .await
            .map_err(|e| {
                tracing::error!(intent = %id, error = %format!("{e:#}"), "the artifact store could not say whether a plan rolled back is there");
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({
                        "error": "the artifact store could not be read just now: try again"
                    })),
                )
            })?,
        // No store on this replica, and no copy kept: whether the plan is
        // there is not known here, so nothing is refused for good.
        None if !kept => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": "this replica cannot see the artifact store, and the decision keeps \
                              no copy of the plan: try a replica that has the store"
                })),
            ))
        }
        None => false,
    };
    if !kept && !in_store {
        return Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::PLAN_UNREADABLE,
                "the plan rolled back is gone: its run's artifact by its retention, and its \
                 decision's copy by DAGRON_ACTIONS_PLAN_RETENTION_DAYS",
            )
            .with_detail(json!({ "retention": true })),
        ));
    }
    let action = super::load_action(&state, &original.workflow_name).await?;
    // What the original's caller gave, as it was recorded (not the inputs
    // resolved with their defaults): the rollback gives none of its own.
    let original_given: BTreeMap<String, String> = serde_json::from_str(&original.given_inputs)
        .map_err(|e| internal("an intent's given inputs could not be read", e))?;
    let wf = &action.workflow;
    let resolved_inputs: BTreeMap<String, String> = serde_json::from_str(&original.inputs)
        .map_err(|e| internal("an intent's inputs could not be read", e))?;
    // Resolved again from the values the original was resolved to, as their
    // text: an input of any type takes its text (`scalar_text`: `"true"` for a
    // `bool`, `"6"` for an `int`), held to the same rule, so they resolve to
    // themselves (a test holds it: `resolved_inputs_resolve_again_to_themselves`),
    // and a default changed since the original does not move them.
    let as_json: serde_json::Map<String, Value> = resolved_inputs
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    let inputs = wf.resolve_inputs(&as_json).map_err(|r| {
        refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::ROLLBACK_TARGET_CHANGED,
                format!("the action no longer takes the inputs of the intent rolled back: {r}"),
            )
            .with_detail(json!({ "input": r.input })),
        )
    })?;
    // Another action under the same name (deleted and saved again as
    // another class) is no rollback of this intent, whatever its target.
    if wf.action.class.as_str() != original.class {
        return Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::ROLLBACK_TARGET_CHANGED,
                format!(
                    "the action `{}` is of class {} now, and the intent rolled back was of {}",
                    original.workflow_name,
                    wf.action.class.as_str(),
                    original.class
                ),
            )
            .with_detail(
                json!({ "class": wf.action.class.as_str(), "rolled_back": original.class }),
            ),
        ));
    }
    let target = wf
        .render_target(&inputs)
        .map_err(|e| internal("an action's target could not be rendered", e))?;
    if target != original.target {
        return Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::ROLLBACK_TARGET_CHANGED,
                "the action renders another target for these inputs now than the intent rolled \
                 back acted on",
            )
            .with_detail(json!({ "target": target, "rolled_back": original.target })),
        ));
    }
    let new_id = uuid::Uuid::new_v4().to_string();
    let compiled = wf
        .plan_rollback_run()
        .map_err(|e| internal("a rollback's plan run could not be compiled", e))?;
    let mut params = inputs.clone();
    params.insert(
        dagron_core::action::INTENT_PARAM.to_string(),
        new_id.clone(),
    );
    params.insert(
        dagron_core::action::ROLLS_BACK_RUN_PARAM.to_string(),
        original.plan_run_id.clone(),
    );
    params.insert(
        dagron_core::action::ROLLS_BACK_DIGEST_PARAM.to_string(),
        digest,
    );
    let dag = control::build_compiled_admitted(&state, &compiled, &params)
        .await
        .map_err(built_refusal)?;
    let proposed_by = control::caller_identity(&auth.0);
    let trigger =
        control::manual_trigger(&proposed_by).from_source(format!("action-intent:{new_id}"));
    let at = chrono::Utc::now();
    let expires =
        intents::stamp(at + chrono::TimeDelta::seconds(state.action_plan_ttl_secs as i64));
    let written_at = intents::stamp(at);
    let input_types: BTreeMap<String, dagron_core::action::InputType> = wf
        .action
        .inputs
        .iter()
        .map(|(name, input)| (name.clone(), input.kind))
        .collect();
    let new = NewIntent {
        id: &new_id,
        workflow_id: &action.id,
        workflow_name: &original.workflow_name,
        workflow_version: action.version,
        spec_sha256: &action.spec_sha256,
        class: wf.action.class.as_str(),
        target: &target,
        inputs: &inputs,
        input_types: &input_types,
        given_inputs: &original_given,
        open_per_proposer: state.action_limits.open_per_proposer,
        open_per_target: state.action_limits.open_per_target,
        approval: &wf.action.approval,
        reason: &body.reason,
        incident: body.incident.as_deref(),
        principal: &auth.0.sub,
        proposed_by: &proposed_by,
        idempotency_key: None,
        plan_expires_at: &expires,
        created_at: &written_at,
        rolls_back: Some(&original.id),
    };
    let made = dagron_core::db::create_run_for_intent(
        &state.write_pool,
        &dag,
        compiled.yaml(),
        &proposed_by,
        &trigger,
        None,
        &new,
    )
    .await;
    let run_id = match made {
        Ok(Some(run_id)) => run_id,
        Ok(None) => return Err(internal("a rollback's plan run was not made", &new_id)),
        Err(e) => {
            if let Some(intents::IntentRefused(r)) = e.downcast_ref::<intents::IntentRefused>() {
                let status = if r.code == refusal::OPEN_INTENTS_CAP {
                    StatusCode::TOO_MANY_REQUESTS
                } else {
                    StatusCode::CONFLICT
                };
                return Err(refuse(status, told(&state, &auth.0, r.clone()).await));
            }
            let code = created_refusal_code(&e);
            return Err(coded(code, control::create_run_refusal(e)));
        }
    };
    // Made, and committed: a read of it that fails now must not answer as
    // if nothing was (the caller would roll back again), so it is answered
    // from what was written, as a proposal is.
    let body = match shown(&state, &new_id).await {
        Ok(body) => body,
        Err(_) => {
            tracing::error!(intent = %new_id, "a made rollback intent could not be read back: answered from what was written");
            made_view(&new, &run_id)
        }
    };
    Ok((StatusCode::CREATED, Json(body)))
}

/// `?cleared=true`: the cleared quarantines too.
#[derive(Debug, Default, Deserialize)]
pub struct QuarantineQuery {
    #[serde(default)]
    pub cleared: bool,
}

/// The most a quarantine list answers with.
const QUARANTINE_LIST_MAX: i64 = 500;

/// Why the intent `original` is not rolled back, whoever asks: a rollback
/// intent (not rolled back in turn), one that did not succeed, a drain, a
/// restart. `None` where it is, as far as its row says (the plan kept, its
/// target, an open rollback of it: the route asks those).
pub(super) fn not_rollbackable(original: &dagron_core::action_intent::IntentRow) -> Option<Answer> {
    // A rollback is not rolled back in turn: its own undo is the intent it
    // undid, proposed again.
    if original.kind == "rollback" {
        return Some(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::NOT_ROLLBACKABLE,
                "a rollback intent is not rolled back: propose the change it undid again",
            )
            .with_detail(json!({ "state": original.state, "kind": original.kind })),
        ));
    }
    if original.state != IntentState::Succeeded.as_str() {
        return Some(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::NOT_ROLLBACKABLE,
                format!(
                    "intent '{}' is {}: only one that succeeded is rolled back",
                    original.id, original.state
                ),
            )
            .with_detail(json!({ "state": original.state })),
        ));
    }
    if original.class == dagron_core::action::Class::CordonDrain.as_str() {
        return Some(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::NOT_ROLLBACKABLE,
                "a drain is not rolled back: its evictions are not undone, and an uncordon is no \
                 action class's change",
            )
            .with_detail(json!({ "state": original.state, "class": original.class })),
        ));
    }
    // Nor a restart: putting its annotation back changes the pod template,
    // which restarts the pods again; it undoes nothing.
    if original.class == dagron_core::action::Class::Restart.as_str() {
        return Some(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::NOT_ROLLBACKABLE,
                "a restart is not rolled back: its pods restarted are not undone, and putting \
                 its annotation back restarts them again",
            )
            .with_detail(json!({ "state": original.state, "class": original.class })),
        ));
    }
    None
}

/// Whether the intent `row` waits for an admin to confirm a stop, as
/// `confirm_stopped` (`db::confirm_stopped`) reads it: a `recovering` one
/// whose recovery run is not made, of its apply run; a final one, of its
/// apply and recovery runs; each with a task whose stop was not confirmed.
pub(super) async fn waits_for_a_stop(
    state: &AppState,
    row: &dagron_core::action_intent::IntentRow,
) -> anyhow::Result<bool> {
    let st = IntentState::parse(&row.state);
    let runs: Vec<&str> = match st {
        Some(IntentState::Recovering) if row.recover_run_id.is_none() => {
            row.apply_run_id.as_deref().into_iter().collect()
        }
        Some(s) if s.is_final() => row
            .apply_run_id
            .as_deref()
            .into_iter()
            .chain(row.recover_run_id.as_deref())
            .collect(),
        _ => Vec::new(),
    };
    for run in runs {
        if !dagron_core::db::apply_run_stopped(&state.write_pool, run)
            .await?
            .unconfirmed
            .is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `GET /api/actions/quarantine`: `{quarantine: [{target, intent_id,
/// reason, quarantined_at, cleared_by, cleared_at, clear_reason}]}`, newest
/// first; those that hold their target, and with `?cleared=true` the
/// cleared ones too. An admin's (`403 admin_only` for anyone else): a
/// quarantine names its target, its quarantining intent and why, which only
/// that intent's readers read, and it is cleared by an admin alone.
pub async fn list_quarantine(
    auth: AuthUser,
    State(state): State<AppState>,
    Query(q): Query<QuarantineQuery>,
) -> Result<Json<Value>, Answer> {
    if !crate::auth::is_admin(&auth.0) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::ADMIN_ONLY,
                "the quarantine is listed to an admin, who clears it",
            ),
        ));
    }
    // One past the most answered, read to tell whether more are held.
    let mut rows =
        dagron_core::db::list_quarantine(&state.write_pool, q.cleared, QUARANTINE_LIST_MAX + 1)
            .await
            .map_err(|e| internal("the quarantine could not be read", e))?;
    let truncated = rows.len() as i64 > QUARANTINE_LIST_MAX;
    rows.truncate(QUARANTINE_LIST_MAX as usize);
    // Listed with the reason's code and message alone: the verdict it
    // carries in full is the quarantining intent's, read there.
    let rows: Vec<Value> = rows
        .iter()
        .map(|q| {
            let mut v = quarantine_view(q);
            if let Some(reason) = v["reason"].as_object_mut() {
                reason.retain(|k, _| k == "code" || k == "message");
            }
            v
        })
        .collect();
    Ok(Json(json!({ "quarantine": rows, "truncated": truncated })))
}

fn quarantine_view(q: &dagron_core::db::QuarantineRow) -> Value {
    json!({
        "target": q.target,
        "intent_id": q.intent_id,
        "reason": serde_json::from_str::<Value>(&q.reason).unwrap_or(Value::Null),
        "quarantined_at": q.quarantined_at,
        "cleared_by": q.cleared_by,
        "cleared_at": q.cleared_at,
        "clear_reason": q.clear_reason,
        "revision": q.revision,
    })
}

/// The body of a confirmation of a stop: what the admin checked.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfirmStoppedBody {
    reason: String,
}

/// `POST /api/actions/intents/{id}/confirm-stopped`: `{reason}` → `200` the
/// intent, with `confirmed` the tasks whose stop is confirmed now. An
/// admin's word that the old work of an intent's runs is gone (its pods or
/// containers, checked on the cluster), where its engine could not confirm
/// the stop: a `recovering` intent's apply run (no recovery run is made while
/// that work may still be writing; the next pass of the sweeper makes it), or
/// a final intent's apply and recovery runs (no quarantine of its target is
/// cleared while theirs may). The engine records no later confirmation of it.
///
/// By an admin alone (`403 admin_only`; a viewer's `read_only`, an agent's
/// `agent_not_granted`), from this origin or with a token (`cross_site`);
/// `reason` (1 to 2000 characters) is required. `404 intent_unknown`;
/// `409 not_waiting_for_a_stop` (`detail.state`) for an intent that waits
/// for none: one neither `recovering` (its recovery run not made) nor final,
/// or none of whose runs has a task with a stop not confirmed. Audited
/// (`action.confirm_stopped`): in the
/// enterprise build its `audit_log` row is written in the transaction that
/// confirms the stop, as the sweeper's moves are, and the audit middleware
/// writes no second one (`AuditedInTx`); with `action.stop_confirmed`
/// written on the apply run.
pub async fn confirm_stopped(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<(axum::Extension<super::AuditedInTx>, Json<Value>), Answer> {
    if crate::auth::is_agent(&auth.0) {
        return Err(agent_not_granted());
    }
    if crate::auth::is_viewer(&auth.0) {
        return Err(read_only());
    }
    if !same_site_or_bearer(&headers) {
        return Err(cross_site());
    }
    if !crate::auth::is_admin(&auth.0) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::ADMIN_ONLY,
                "an apply run's stop is confirmed by an admin, having seen its old work gone",
            ),
        ));
    }
    let body = json_body(&headers, &body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    let invalid = |m: &str| {
        refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(refusal::REQUEST_INVALID, m.to_string()),
        )
    };
    let shape = "the body is `{\"reason\": \"…\"}`: what was checked (the apply run's old \
                 pods or containers gone)";
    if !body.is_object() {
        return Err(invalid(shape));
    }
    let body: ConfirmStoppedBody = serde_json::from_value(body).map_err(|_| invalid(shape))?;
    let reason = body.reason.trim();
    if reason.is_empty() || reason.chars().count() > REASON_MAX || !printable(reason) {
        return Err(invalid(&format!(
            "`reason` is empty, over {REASON_MAX} characters, or holds a control or format \
             character"
        )));
    }
    let by = control::caller_identity(&auth.0);
    // The request's audit row, in the confirmation's own transaction.
    #[cfg(feature = "enterprise")]
    let audit = Some(crate::routes::audit::audit_row_of(
        crate::auth::audit_who(&auth.0),
        "POST",
        &format!("/api/actions/intents/{id}/confirm-stopped"),
        200,
    ));
    #[cfg(not(feature = "enterprise"))]
    let audit: Option<dagron_core::db::AuditRow> = None;
    match dagron_core::db::confirm_stopped(&state.write_pool, &id, &by, reason, audit.as_ref())
        .await
        .map_err(|e| internal("a stop could not be confirmed", e))?
    {
        dagron_core::db::StopConfirmed::Confirmed(tasks, st) => {
            tracing::warn!(
                target: "dagron::audit",
                intent = %id,
                confirmed_by = %by,
                tasks = ?tasks,
                reason,
                "an action intent's apply run's stop was confirmed by hand: its recovery run is made next"
            );
            // Committed, audited with it: a read of it that fails now is
            // answered from what was written, never as a failure.
            let mut v = shown(&state, &id)
                .await
                .unwrap_or_else(|_| json!({ "intent_id": id, "state": st }));
            v["confirmed"] = json!(tasks);
            Ok((axum::Extension(super::AuditedInTx), Json(v)))
        }
        dagron_core::db::StopConfirmed::NoIntent => Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
        )),
        dagron_core::db::StopConfirmed::NotWaiting(st) => Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::NOT_WAITING_FOR_A_STOP,
                format!(
                    "intent '{id}' is {st}, and waits for no stop to be confirmed: only a \
                     recovering one whose apply run's stop was not confirmed does, or a final \
                     one whose apply or recovery run's was not"
                ),
            )
            .with_detail(json!({ "state": st })),
        )),
    }
}

/// The longest `intent_id` a clear takes.
const INTENT_ID_MAX: usize = 128;

/// The body of a clear: the quarantine reviewed, by its quarantining
/// intent, and why the target is safe now.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClearBody {
    intent_id: String,
    revision: i64,
    reason: String,
}

/// `POST /api/actions/quarantine/{target}/clear`: `{intent_id, revision,
/// reason}` → `200` the quarantine, with `cleared_by`, `cleared_at` (as
/// stored) and `clear_reason`. `intent_id` and `revision` name the
/// quarantine reviewed (its quarantining intent, and its revision as the
/// list showed it): one that holds the target with another now, or whose
/// revision moved on, is `409 quarantine_changed`, nothing cleared.
/// By an admin alone (`403 admin_only` for anyone else; a viewer's
/// `read_only`, an agent's `agent_not_granted`),
/// from this origin or with a token. The row is kept as the record;
/// `action.unquarantined` is written, and the clear is audited
/// (`action.unquarantine`): in the enterprise build its `audit_log` row is
/// written in the clear's own transaction, and the audit middleware writes no
/// second one (`AuditedInTx`). `404 not_quarantined` where the target is
/// not held.
pub async fn clear_quarantine(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    body: axum::body::Bytes,
) -> Result<(axum::Extension<super::AuditedInTx>, Json<Value>), Answer> {
    if crate::auth::is_agent(&auth.0) {
        return Err(agent_not_granted());
    }
    if crate::auth::is_viewer(&auth.0) {
        return Err(read_only());
    }
    if !same_site_or_bearer(&headers) {
        return Err(cross_site());
    }
    if !crate::auth::is_admin(&auth.0) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::ADMIN_ONLY,
                "a quarantine is cleared by an admin, having looked at the target",
            ),
        ));
    }
    let body = json_body(&headers, &body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    let invalid = |m: &str| {
        refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(refusal::REQUEST_INVALID, m.to_string()),
        )
    };
    let shape = "the body is `{\"intent_id\": \"…\", \"revision\": n, \"reason\": \"…\"}`: the \
                 quarantine reviewed (its quarantining intent and revision, as the list shows \
                 them), and why the target is safe now";
    // An object, before anything is read of it (as a proposal's is).
    if !body.is_object() {
        return Err(invalid(shape));
    }
    let body: ClearBody = serde_json::from_value(body).map_err(|_| invalid(shape))?;
    // An intent's id as dagron makes one (a UUID), within the id charset
    // and 128 characters; anything else names no quarantine.
    let id_ok = !body.intent_id.is_empty()
        && body.intent_id.len() <= INTENT_ID_MAX
        && body
            .intent_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !id_ok {
        return Err(invalid(&format!(
            "`intent_id` is the quarantining intent's id: 1 to {INTENT_ID_MAX} letters, digits, `-` or `_`"
        )));
    }
    let reason = body.reason.trim();
    if reason.is_empty() || reason.chars().count() > REASON_MAX || !printable(reason) {
        return Err(invalid(&format!(
            "`reason` is empty, over {REASON_MAX} characters, or holds a control or format \
             character"
        )));
    }
    let by = control::caller_identity(&auth.0);
    // The request's audit row, in the clear's own transaction: its path the
    // request's own, as the middleware would have written it.
    #[cfg(feature = "enterprise")]
    let audit = Some(crate::routes::audit::audit_row_of(
        crate::auth::audit_who(&auth.0),
        "POST",
        uri.path(),
        200,
    ));
    #[cfg(not(feature = "enterprise"))]
    let audit: Option<dagron_core::db::AuditRow> = {
        let _ = &uri;
        None
    };
    match dagron_core::db::clear_quarantine(
        &state.write_pool,
        &target,
        &body.intent_id,
        body.revision,
        &by,
        reason,
        audit.as_ref(),
    )
    .await
    .map_err(|e| internal("a quarantine could not be cleared", e))?
    {
        dagron_core::db::Cleared::Cleared(row) => {
            tracing::warn!(
                target: "dagron::audit",
                quarantine_target = %target,
                intent = %row.intent_id,
                cleared_by = %by,
                reason,
                "an action target's quarantine was cleared"
            );
            // What was written, its `cleared_at` the stored one; audited
            // with it.
            Ok((
                axum::Extension(super::AuditedInTx),
                Json(quarantine_view(&row)),
            ))
        }
        dagron_core::db::Cleared::Changed(now) => Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::QUARANTINE_CHANGED,
                format!(
                    "target '{target}' is quarantined by intent {} at revision {} now, not by {} \
                     at revision {}: review it as it is, and clear it by its id and revision",
                    now.intent_id, now.revision, body.intent_id, body.revision
                ),
            )
            .with_detail(quarantine_view(&now)),
        )),
        dagron_core::db::Cleared::StopUnconfirmed(runs) => {
            let first = runs.first().map(|(run, _)| run.clone()).unwrap_or_default();
            let listed: Vec<Value> = runs
                .iter()
                .map(|(run, intent)| json!({ "run": run, "intent_id": intent }))
                .collect();
            Err(refuse(
                StatusCode::CONFLICT,
                Refusal::new(
                    refusal::STOP_UNCONFIRMED,
                    format!(
                        "{} run(s) of intents on target '{target}' ended with a stop not \
                         confirmed (the first, {first}): their work may still be writing. \
                         Confirm each first (POST /api/actions/intents/{{id}}/confirm-stopped \
                         of each intent listed), having seen it gone",
                        runs.len()
                    ),
                )
                .with_detail(json!({ "run": first, "runs": listed })),
            ))
        }
        dagron_core::db::Cleared::NotQuarantined => Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(
                refusal::NOT_QUARANTINED,
                format!("target '{target}' is not quarantined"),
            ),
        )),
    }
}

/// Whether the run `run` (an artifact credential's) may read `task/name`
/// of run `from`, for an intent: the readers A4.3b adds to the cross-run
/// route, beside the apply run's `plan` task (`task_artifacts`). `Ok(None)`
/// where it is none of them; `Ok(Some(digest))` where it is, the digest its
/// bytes are held to where they are a plan (`None` for a write log).
#[allow(clippy::type_complexity)]
pub(crate) async fn cross_run_reader(
    state: &AppState,
    run: &str,
    task: &str,
    from: &str,
    from_task: &str,
    name: &str,
) -> anyhow::Result<Option<(String, Option<String>)>> {
    // A recovery run: its `plan` task reads its intent's plan; its
    // `recover` task, its intent's apply run's write logs.
    let recovering: Option<dagron_core::action_intent::IntentRow> = sqlx::query_as(&format!(
        "SELECT {} FROM action_intents WHERE recover_run_id = $1",
        intents::INTENT_COLUMNS
    ))
    .bind(run)
    .fetch_optional(&state.write_pool)
    .await?;
    if let Some(i) = recovering {
        if i.state != IntentState::Recovering.as_str() {
            return Ok(None);
        }
        let plan = task == intents::PLAN_TASK
            && from == i.plan_run_id
            && from_task == intents::PLAN_TASK
            && name == intents::PLAN_FILE;
        if plan {
            return Ok(i.plan_digest.map(|d| (i.id, Some(d))));
        }
        let logs = task == intents::RECOVER_TASK
            && Some(from) == i.apply_run_id.as_deref()
            && matches!(from_task, "apply" | "rollback")
            && name == "touched.json";
        return Ok(logs.then_some((i.id, None)));
    }
    // A rollback intent's plan run: its `plan` task reads the plan of the
    // intent it rolls back, held to that intent's digest.
    let rolling: Option<dagron_core::action_intent::IntentRow> = sqlx::query_as(&format!(
        "SELECT {} FROM action_intents WHERE plan_run_id = $1 AND kind = 'rollback'",
        intents::INTENT_COLUMNS
    ))
    .bind(run)
    .fetch_optional(&state.write_pool)
    .await?;
    let Some(i) = rolling else {
        return Ok(None);
    };
    if i.state != IntentState::Proposed.as_str()
        || task != intents::PLAN_TASK
        || from_task != intents::PLAN_TASK
        || name != intents::PLAN_FILE
    {
        return Ok(None);
    }
    let Some(original) = i.rolls_back.as_deref() else {
        return Ok(None);
    };
    let Some(orig) = dagron_core::db::action_intent(&state.write_pool, original).await? else {
        return Ok(None);
    };
    if orig.plan_run_id != from {
        return Ok(None);
    }
    Ok(orig.plan_digest.map(|d| (orig.id, Some(d))))
}
