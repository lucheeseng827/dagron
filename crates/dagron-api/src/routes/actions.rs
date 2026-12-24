//! Action intents (docs/AGENT-ACTUATOR.md §4, §8.4; A4.1): a caller asks
//! for an action workflow to be run on one target, and dagron records the
//! intent, plans it and decides the plan. Nothing here writes to a target:
//! the plan run reads it and dry-runs the change. Applying a plan is
//! `POST /api/actions/intents/{id}/execute`, which is A4.2's.
//!
//! - `POST /api/actions/{name}/propose`: `{inputs, reason, incident?}` for
//!   the action workflow saved as `name`. The inputs are held to the
//!   action's types and rules, the plan run is compiled from the workflow as
//!   it is saved now, and the intent is written with the run, in its
//!   transaction. Idempotent under an `Idempotency-Key`: a repeat answers
//!   `200` with the intent the key made, read from the intents.
//! - `GET /api/actions/intents/{id}`: the intent, its plan's digest, its
//!   decision and its apply run's verdict: a pure read. The sweeper
//!   ([`sweep`], A4.3a) settles an intent whose plan run has ended (its plan
//!   taken, only one made for it with its inputs, and decided, or the
//!   intent refused with the reason) and moves an executed one on what its
//!   apply run says.
//! - `POST /api/actions/intents/{id}/withdraw`: an intent not yet applied,
//!   withdrawn by its proposer or an admin.
//!
//! Every refusal but a 500 is `{error, refusal: {code, message, detail?}}`,
//! its code one of `dagron_core::action_intent::refusal`'s (or an input's):
//! a reason a caller can act on. A 500 is `{error}`, as everywhere here.
//!
//! Anything this cannot establish (a workflow that no longer checks, a plan
//! it cannot read, a plan that is not the intent's own) is a refusal, never
//! a pass.
//!
//! Postgres only: only that build saves an action workflow.

use std::collections::BTreeMap;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use dagron_core::action_intent::{
    self as intents, refusal, IntentRow, IntentState, NewIntent, Refusal,
};

use crate::auth::AuthUser;
use crate::routes::artifacts;
use crate::routes::control;
use crate::state::AppState;

/// An answer: a status and a JSON body.
type Answer = (StatusCode, Json<Value>);

/// The longest `reason` an intent keeps.
pub const REASON_MAX: usize = 2000;
/// The longest `incident` an intent keeps.
pub const INCIDENT_MAX: usize = 256;

/// A refusal, as every action route answers one.
fn refuse(status: StatusCode, r: Refusal) -> Answer {
    (status, Json(json!({ "error": r.message, "refusal": r })))
}

/// A `(status, message)` from the shared submit path, in the refusal shape
/// with `code`; a 500 stays `{error}` alone, as every 500 of this API is.
fn coded(code: &str, (status, message): (StatusCode, String)) -> Answer {
    if status.is_server_error() {
        return (status, Json(json!({ "error": message })));
    }
    refuse(status, Refusal::new(code, message))
}

/// A refusal of [`control::build_compiled_admitted`], coded by what it is:
/// its one 400 is a parameter its rules refuse (`ParameterInvalid`,
/// `input_invalid`), its one 429 the installation's in-flight caps
/// (`inflight_cap`), anything else `run_refused`.
fn built_refusal(e: (StatusCode, String)) -> Answer {
    let code = match e.0 {
        StatusCode::BAD_REQUEST => dagron_core::action::InputRefusal::Invalid.code(),
        StatusCode::TOO_MANY_REQUESTS => refusal::INFLIGHT_CAP,
        _ => refusal::RUN_REFUSED,
    };
    coded(code, e)
}

/// The code of a refusal of the write that makes the run, by the error's
/// type, not its status: a team at its cap on runs in flight
/// (`team_cap`), the installation's in-flight caps (`inflight_cap`), and
/// anything else, the other 429s among them (`max_active_runs`, a
/// licence's cap on runs), `run_refused`.
fn created_refusal_code(e: &anyhow::Error) -> &'static str {
    match e.downcast_ref::<dagron_core::inflight::Refused>() {
        Some(dagron_core::inflight::Refused::TeamRuns { .. }) => refusal::TEAM_CAP,
        Some(_) => refusal::INFLIGHT_CAP,
        None => refusal::RUN_REFUSED,
    }
}

fn internal(what: &str, e: impl std::fmt::Display) -> Answer {
    tracing::error!(error = %e, "{what}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": "internal server error" })),
    )
}

/// The refusal a viewer's session or token gets for a change under
/// `/api/actions/` (`auth::read_only_refusal_for`, the read-only
/// middleware's).
pub(crate) fn read_only() -> Answer {
    refuse(
        StatusCode::FORBIDDEN,
        Refusal::new(refusal::READ_ONLY, "viewer role is read-only"),
    )
}

/// `POST /api/actions/{name}/propose`'s body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposeBody {
    /// Each input by name, as the action's input schema describes it.
    #[serde(default)]
    pub inputs: serde_json::Map<String, Value>,
    /// Why: kept with the intent and shown to whoever approves it.
    pub reason: String,
    /// The incident it is for, by the caller's reference.
    #[serde(default)]
    pub incident: Option<String>,
}

/// The refusal an agent's token gets for any change under `/api/actions/`:
/// from this module's handlers, and from `auth::agent_gate`, which meets
/// it first.
pub(crate) fn agent_not_granted() -> Answer {
    refuse(
        StatusCode::FORBIDDEN,
        Refusal::new(
            refusal::AGENT_NOT_GRANTED,
            "an agent's token proposes an action only under a grant of it, which this \
             dagron does not issue yet",
        ),
    )
}

/// The refusal for a caller [`crate::auth::ActionProposers`] does not
/// admit, by its `code`.
fn not_a_proposer(code: &'static str) -> Answer {
    let message = if code == refusal::ACTIONS_DISABLED {
        "proposing actions is off on this dagron: its operator turns it on"
    } else {
        "this caller is not one that may propose actions here"
    };
    refuse(StatusCode::FORBIDDEN, Refusal::new(code, message))
}

/// The request's body as JSON, sent as JSON (`Content-Type:
/// application/json`, or a `+json` type), or the refusal. A body of another
/// type is refused, not read. This is one layer against a page elsewhere
/// (a form cannot send JSON across sites without a preflight), not the
/// guard: dagron-api's CORS is permissive, and the guard is
/// [`same_site_or_bearer`], asked before the body is read.
fn json_body(headers: &HeaderMap, body: &[u8]) -> Result<Value, Refusal> {
    let invalid = |m: String| Refusal::new(refusal::REQUEST_INVALID, m);
    let kind = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map(|v| v.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if kind != "application/json" && !(kind.starts_with("application/") && kind.ends_with("+json"))
    {
        return Err(invalid(
            "send the proposal as JSON: Content-Type: application/json".to_string(),
        ));
    }
    serde_json::from_slice(body).map_err(|e| invalid(format!("the body is not JSON: {e}")))
}

/// Whether `s` is text an intent keeps: no control character but a line
/// break (`\n`, or the `\r` of a CRLF: a bare `\r`, which a terminal reads
/// as a return to the line's start, is not one) or a tab, no format
/// character ([`is_format`]), and no Unicode line or paragraph separator
/// ([`is_separator`]).
fn printable(s: &str) -> bool {
    let chars: Vec<char> = s.chars().collect();
    chars.iter().enumerate().all(|(i, &c)| {
        let allowed = match c {
            '\n' | '\t' => true,
            '\r' => chars.get(i + 1) == Some(&'\n'),
            c => !c.is_control(),
        };
        allowed && !is_separator(c) && !hidden(&chars, i)
    })
}

/// Whether the character at `i` of `chars` is one that shows nothing, which
/// the text may not hold: a format character ([`is_format`]) or a filler
/// or selector ([`is_invisible_filler`]). But for those ordinary text is
/// written with, where they stand between what shows:
/// - a single text or emoji presentation selector (U+FE0E, U+FE0F) right
///   after a character that shows, as emoji are written ("❤️", "⚠️", the
///   keycap "#️⃣");
/// - a zero-width non-joiner or joiner (U+200C, U+200D) between two that
///   show, as Persian and Indic text and emoji sequences are written (a
///   ZWNJ inside a Persian word; man ZWJ woman ZWJ girl), a selector let
///   through counting as showing on its left (white flag, VS16, ZWJ,
///   rainbow).
///
/// At the start or the end, doubled, or beside what shows nothing, each is
/// refused.
fn hidden(chars: &[char], i: usize) -> bool {
    let shows = |j: usize| {
        chars
            .get(j)
            .is_some_and(|&c| !c.is_control() && !is_format(c) && !is_invisible_filler(c))
    };
    let selector_kept =
        |j: usize| matches!(chars.get(j), Some('\u{FE0E}' | '\u{FE0F}')) && j > 0 && shows(j - 1);
    match chars[i] {
        '\u{FE0E}' | '\u{FE0F}' => !selector_kept(i),
        '\u{200C}' | '\u{200D}' => {
            !(i > 0 && (shows(i - 1) || selector_kept(i - 1)) && shows(i + 1))
        }
        c => is_format(c) || is_invisible_filler(c),
    }
}

/// Letters and marks that show as nothing, though they are not `Cf`: the
/// Hangul fillers (U+115F, U+1160, U+3164, U+FFA0), the combining
/// grapheme joiner (U+034F) and the variation selectors (U+FE00 to U+FE0F,
/// U+E0100 to U+E01EF), which carry nothing of their own and can hide data
/// in text. One hides a gap, or joins what reads apart, in what the
/// approver reads. (An emoji's one presentation selector is let through
/// where it follows what it presents: [`hidden`].)
fn is_invisible_filler(c: char) -> bool {
    matches!(
        c,
        '\u{034F}'
            | '\u{115F}'
            | '\u{1160}'
            | '\u{3164}'
            | '\u{FFA0}'
            | '\u{FE00}'..='\u{FE0F}'
            | '\u{E0100}'..='\u{E01EF}'
    )
}

/// U+2028 LINE SEPARATOR and U+2029 PARAGRAPH SEPARATOR: breaks a reader
/// shows and a line-based log or terminal does not, so a reason could read
/// otherwise in one than the other.
fn is_separator(c: char) -> bool {
    matches!(c, '\u{2028}' | '\u{2029}')
}

/// A refusal of the `Idempotency-Key` claim: a key held by another request
/// (or one still being made), `idempotency_key_conflict`; any other 4xx,
/// `request_invalid`; a 500 as it is.
fn key_refusal(e: (StatusCode, String)) -> Answer {
    let code = if e.0 == StatusCode::CONFLICT {
        refusal::IDEMPOTENCY_KEY_CONFLICT
    } else {
        refusal::REQUEST_INVALID
    };
    coded(code, e)
}

/// Whether `c` is a Unicode format character (general category `Cf`): one
/// that shows nothing itself and changes how the text around it shows, as
/// a bidirectional override does. A reason or an incident that holds one
/// could read otherwise to the human who approves it than it says. The
/// `Cf` characters of Unicode 16, by range.
fn is_format(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{0600}'..='\u{0605}'
            | '\u{061C}'
            | '\u{06DD}'
            | '\u{070F}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08E2}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{2066}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{110BD}'
            | '\u{110CD}'
            | '\u{13430}'..='\u{1343F}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0001}'
            | '\u{E0020}'..='\u{E007F}'
    )
}

/// The body read and its text fields checked, or the refusal.
fn read_body(body: Value) -> Result<ProposeBody, Refusal> {
    let invalid = |m: String| Refusal::new(refusal::REQUEST_INVALID, m);
    // An object, and nothing else: serde reads a struct from a list too.
    if !body.is_object() {
        return Err(invalid(
            "the body is not a proposal: send a JSON object {inputs, reason, incident?}"
                .to_string(),
        ));
    }
    let body: ProposeBody = serde_json::from_value(body)
        .map_err(|e| invalid(format!("the body is not a proposal: {e}")))?;
    let reason = body.reason.trim();
    if reason.is_empty() {
        return Err(invalid(
            "`reason` is empty: say why the action is asked for".to_string(),
        ));
    }
    if reason.chars().count() > REASON_MAX || !printable(reason) {
        return Err(invalid(format!(
            "`reason` is over {REASON_MAX} characters, or holds a control or format character"
        )));
    }
    if let Some(incident) = &body.incident {
        let i = incident.trim();
        if i.is_empty()
            || i.chars().count() > INCIDENT_MAX
            // One line: a line's end (`\n`, the `\r` of a CRLF) is trimmed
            // above, and none may stand inside it.
            || {
                let chars: Vec<char> = i.chars().collect();
                chars
                    .iter()
                    .enumerate()
                    .any(|(at, &c)| c.is_control() || is_separator(c) || hidden(&chars, at))
            }
        {
            return Err(invalid(format!(
                "`incident` is empty, over {INCIDENT_MAX} characters, or holds a control or \
                 format character"
            )));
        }
    }
    Ok(ProposeBody {
        reason: reason.to_string(),
        incident: body.incident.map(|i| i.trim().to_string()),
        inputs: body.inputs,
    })
}

/// The action workflow saved as `name`, checked as one is now, or why not.
struct Action {
    id: String,
    version: i64,
    spec_sha256: String,
    workflow: dagron_core::action::ActionWorkflow,
}

async fn load_action(state: &AppState, name: &str) -> Result<Action, Answer> {
    // From the database that is written to, as a gate is read: a replica
    // behind would plan a workflow since paused, or edited.
    let row: Option<(String, String, String, i64)> =
        sqlx::query_as("SELECT id, spec, state, version FROM workflows WHERE name = $1")
            .bind(name)
            .fetch_optional(&state.write_pool)
            .await
            .map_err(|e| internal("an action workflow could not be read", e))?;
    let Some((id, spec, wf_state, version)) = row else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(
                refusal::ACTION_UNKNOWN,
                format!("no action workflow '{name}'"),
            ),
        ));
    };
    let not_an_action = || {
        refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(
                refusal::NOT_AN_ACTION,
                format!("workflow '{name}' is not an action workflow (it has no `action:`)"),
            ),
        )
    };
    if !dagron_core::action::declares_action(&spec) {
        return Err(not_an_action());
    }
    // Its state before its checks: a paused workflow is that, whatever a
    // check of it would say, and the cheaper and the more useful answer.
    if !crate::routes::lifecycle::is_runnable(&wf_state) {
        return Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::ACTION_NOT_ACTIVE,
                format!("action workflow '{name}' is {wf_state}: set it active to propose it"),
            )
            .with_detail(json!({ "state": wf_state })),
        ));
    }
    let allowed = dagron_core::action::allowed_service_accounts_from_env();
    let workflow = match dagron_core::action::check_yaml(&spec, allowed.as_deref()) {
        Ok(Some(wf)) => wf,
        Ok(None) => return Err(not_an_action()),
        // Saved once, and not what this dagron takes now: a compiler, a
        // class or the allowlist changed since. Not planned.
        // Why is logged, not answered: a check's words may name the
        // operator's allowlist or the compiler's insides. Its author sees
        // them by saving it again.
        Err(e) => {
            tracing::warn!(workflow = name, error = %format!("{e:#}"), "a saved action workflow does not pass this dagron's checks");
            return Err(refuse(
                StatusCode::CONFLICT,
                Refusal::new(
                    refusal::ACTION_INVALID,
                    format!(
                        "action workflow '{name}' does not pass this dagron's checks as it is \
                         saved: save it again to be told why"
                    ),
                ),
            ));
        }
    };
    Ok(Action {
        id,
        version,
        spec_sha256: dagron_crypto::bundle::sha256_hex(spec.as_bytes()),
        workflow,
    })
}

/// `POST /api/actions/{name}/propose`.
///
/// `201` with the intent, in state `proposed`, its plan run started; `200`
/// with the first intent for a repeat under the same `Idempotency-Key`.
/// Refused: `403 agent_not_granted` (an agent's token, until A5's grant),
/// `actions_disabled`, `proposer_not_allowed`, `read_only`;
/// `400 request_invalid`, `idempotency_key_invalid`, `input_unknown`,
/// `input_reserved`, `input_missing`, `input_invalid` (also a value the
/// compiled run's rules refuse); `404 action_unknown`, `not_an_action`;
/// `409 action_not_active`, `action_invalid`, `idempotency_key_conflict`,
/// `target_has_open_intent`; `429 inflight_cap`, `team_cap`,
/// `open_intents_cap`; and `run_refused` (any other refusal of making the
/// plan run, with its status).
///
/// The checks, in order (the order is part of what is safe):
/// 1. An agent's token: refused. A change from another site, or a cookie
///    session's that does not say it came from this one: `403 cross_site`
///    ([`same_site_or_bearer`]; dagron-api's CORS is permissive, so the
///    preflight a JSON body asks for is no guard of its own).
/// 2. The key looked up: whether it already made an intent (one query).
/// 3. Admission (the propose switch, the proposers): refused here, first,
///    unless the key made an intent, so work already accepted is never
///    hidden by proposing turned off since.
/// 4. The key's form (`idempotency_key_invalid`), then the body: JSON,
///    sent as JSON, its reason and incident only text.
/// 5. A key that made an intent answers with it (the same request only,
///    else `409`), before the workflow is read.
/// 6. The action workflow, as saved now: there, an action, active, valid.
/// 7. The inputs, held to their types and rules; the target rendered.
/// 8. The key claimed (a repeat in flight, or another request's, is
///    answered here).
/// 9. The plan run compiled and admitted (in-flight caps).
/// 10. One transaction: the claim, the admission lock, the open-intent
///     caps (proposer, then target), the run, the intent and its event.
pub async fn propose(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Answer, Answer> {
    // An agent's token is refused every change but its own runs' reruns
    // and cancels before it reaches here (`auth::agent_gate`, which answers
    // with this same refusal); said again, so that a change there does not
    // let an agent propose without a grant. A viewer likewise: the read-only
    // middleware refuses one first, with this same `read_only`.
    if crate::auth::is_agent(&auth.0) {
        return Err(agent_not_granted());
    }
    if crate::auth::is_viewer(&auth.0) {
        return Err(read_only());
    }
    if !same_site_or_bearer(&headers) {
        return Err(cross_site());
    }
    // Who may propose at all, until each action is granted (A5): asked
    // before anything else, but for a request whose key already made an
    // intent, which is answered with it (below) whatever the propose switch
    // and the proposers say now, so that work already accepted is never
    // hidden. A key that made nothing (or is no key) defers nothing.
    let admitted = state.action_proposers.admits(&auth.0);
    let key = control::idempotency_key(&headers);
    let made = match &key {
        Ok(Some(key)) => key_intent(&state, &auth.0.sub, key).await?,
        _ => None,
    };
    if made.is_none() {
        admitted.map_err(not_a_proposer)?;
    }
    let key = key.map_err(|e| coded(refusal::IDEMPOTENCY_KEY_INVALID, e))?;
    let body = json_body(&headers, &body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    let body = read_body(body).map_err(|r| refuse(StatusCode::BAD_REQUEST, r))?;
    // A key that already made an intent is answered from that intent, by
    // the request it was made for, before the workflow is read: a retry of
    // a proposal that was made gets it back, whatever became of the
    // workflow since (paused, edited, its defaults changed), and of the
    // propose switch and the proposers.
    if let (Some(row), Some(key)) = (made, &key) {
        return replayed(&state, key, row, &name, &body).await;
    }
    let action = load_action(&state, &name).await?;
    let wf = &action.workflow;
    let inputs = wf.resolve_inputs(&body.inputs).map_err(|r| {
        refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(r.refusal.code(), r.to_string()).with_detail(json!({ "input": r.input })),
        )
    })?;
    // The inputs' rules refuse an empty value, so every input the target
    // names has one; were a rule ever to let one through empty, the caller
    // is told which (`input_invalid`), not answered with a 500.
    let target = match wf.render_target(&inputs) {
        Ok(target) => target,
        Err(e) => {
            let empty = wf
                .target_inputs()
                .into_iter()
                .find(|name| inputs.get(name).is_none_or(|v| v.is_empty()));
            let Some(input) = empty else {
                return Err(internal("an action's target could not be rendered", e));
            };
            return Err(refuse(
                StatusCode::BAD_REQUEST,
                Refusal::new(
                    dagron_core::action::InputRefusal::Invalid.code(),
                    format!("input '{input}' is part of the action's target and may not be empty"),
                )
                .with_detail(json!({ "input": input })),
            ));
        }
    };
    // Read and checked at the start.
    let ttl = state.action_plan_ttl_secs;

    let principal = auth.0.sub.clone();
    let fingerprint =
        control::action_propose_fingerprint(&name, &inputs, &body.reason, body.incident.as_deref());
    let claimed_at = match &key {
        Some(key) => match control::claim_idempotency_key(&state, &principal, key, &fingerprint)
            .await
            .map_err(key_refusal)?
        {
            control::Claim::Replay(run_id) => {
                return replay(&state, key, &principal, &run_id, &name, &body).await
            }
            control::Claim::Held(at) => Some(at),
        },
        None => None,
    };
    let held = Held {
        principal: &principal,
        key: key.as_deref(),
        claimed_at: claimed_at.as_deref(),
    };

    let id = uuid::Uuid::new_v4().to_string();
    let compiled = match wf.plan_run() {
        Ok(run) => run,
        Err(e) => {
            held.release(&state).await;
            return Err(internal("an action's plan run could not be compiled", e));
        }
    };
    let mut params = inputs.clone();
    params.insert(dagron_core::action::INTENT_PARAM.to_string(), id.clone());
    let dag = match control::build_compiled_admitted(&state, &compiled, &params).await {
        Ok(dag) => dag,
        Err(e) => {
            held.release(&state).await;
            return Err(built_refusal(e));
        }
    };

    let proposed_by = control::caller_identity(&auth.0);
    let trigger = control::manual_trigger(&proposed_by).from_source(format!("action-intent:{id}"));
    let proposed_at = chrono::Utc::now();
    let expires = intents::stamp(proposed_at + chrono::TimeDelta::seconds(ttl as i64));
    let written_at = intents::stamp(proposed_at);
    let input_types: BTreeMap<String, dagron_core::action::InputType> = wf
        .action
        .inputs
        .iter()
        .map(|(name, input)| (name.clone(), input.kind))
        .collect();
    // Every given input was resolved above, so each reads; one that did not
    // would be a fault of this code, and nothing is made on it.
    let Some(given) = given_inputs(&input_types, &body.inputs) else {
        held.release(&state).await;
        return Err(internal(
            "a proposal's given inputs could not be read as resolved",
            &id,
        ));
    };
    let new = NewIntent {
        id: &id,
        workflow_id: &action.id,
        workflow_name: &name,
        workflow_version: action.version,
        spec_sha256: &action.spec_sha256,
        class: wf.action.class.as_str(),
        target: &target,
        inputs: &inputs,
        input_types: &input_types,
        given_inputs: &given,
        open_per_proposer: state.action_limits.open_per_proposer,
        open_per_target: state.action_limits.open_per_target,
        approval: &wf.action.approval,
        reason: &body.reason,
        incident: body.incident.as_deref(),
        principal: &principal,
        proposed_by: &proposed_by,
        idempotency_key: key.as_deref(),
        plan_expires_at: &expires,
        created_at: &written_at,
        rolls_back: None,
    };
    let claim = match (&key, &claimed_at) {
        (Some(key), Some(at)) => Some(dagron_core::db::IdempotencyClaim {
            principal: &principal,
            key,
            claimed_at: at,
        }),
        _ => None,
    };
    let made = dagron_core::db::create_run_for_intent(
        &state.write_pool,
        &dag,
        compiled.yaml(),
        &proposed_by,
        &trigger,
        claim.as_ref(),
        &new,
    )
    .await;
    let run_id = match made {
        Ok(Some(run_id)) => run_id,
        // The claim was taken over while this was in flight: nothing was
        // made, and whoever holds the key now has the answer.
        Ok(None) => {
            let key = key.as_deref().unwrap_or_default();
            let run_id = control::key_holder(&state, &principal, key, &fingerprint)
                .await
                .map_err(key_refusal)?;
            return replay(&state, key, &principal, &run_id, &name, &body).await;
        }
        Err(e) => {
            held.release(&state).await;
            // The key made an intent meanwhile (its unique index refused
            // this one): answered with that intent, as any repeat is. Only
            // on that refusal (`23505`): any other error is answered as
            // what it is, never as a repeat.
            if let Some(key) = key.as_deref().filter(|_| unique_violation(&e)) {
                if let Ok(Some(row)) =
                    dagron_core::db::action_intent_by_key(&state.write_pool, &principal, key).await
                {
                    return replayed(&state, key, row, &name, &body).await;
                }
            }
            // A cap on open intents, which the write counted under its lock.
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
    // if nothing was (the caller would propose again). It is answered from
    // what was written, as the intent stands at its making.
    let body = match shown(&state, &id).await {
        Ok(body) => body,
        // `shown` logged why; this says what was answered instead.
        Err(_) => {
            tracing::error!(intent = %id, "a made intent could not be read back: answered from what was written");
            made_view(&new, &run_id)
        }
    };
    Ok((StatusCode::CREATED, Json(body)))
}

/// Whether `e` is, or was caused by, Postgres's refusal of a row the
/// intents' key index already holds (SQLSTATE `23505` on
/// [`INTENT_KEY_INDEX`]); any other unique violation is not, and is
/// answered as the error it is.
fn unique_violation(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        cause
            .downcast_ref::<sqlx::Error>()
            .and_then(|e| e.as_database_error())
            .is_some_and(|d| {
                d.code().is_some_and(|code| code == "23505")
                    && d.constraint() == Some(INTENT_KEY_INDEX)
            })
    })
}

/// The unique index that holds one intent per caller's `Idempotency-Key`
/// (migration 131): the one refusal answered as a repeat.
const INTENT_KEY_INDEX: &str = "idx_action_intents_key";

/// The intent `new`, just written with its plan run `run_id`, as the API
/// shows one, from what was written: `proposed`, no plan and no decision
/// yet, its two times the one it was written with. What [`view`] shows of
/// it.
fn made_view(new: &NewIntent<'_>, run_id: &str) -> Value {
    IntentView {
        id: new.id,
        state: IntentState::Proposed.as_str(),
        workflow_id: new.workflow_id,
        workflow_name: new.workflow_name,
        workflow_version: new.workflow_version,
        spec_sha256: new.spec_sha256,
        class: new.class,
        target: new.target,
        inputs: json!(new.inputs),
        reason: new.reason,
        incident: new.incident,
        proposed_by: new.proposed_by,
        plan_run: run_id,
        plan_digest: None,
        plan_expires_at: new.plan_expires_at,
        apply_run: None,
        executed_by: None,
        executed_at: None,
        verdict: None,
        kind: if new.rolls_back.is_some() {
            "rollback"
        } else {
            "change"
        },
        rolls_back: new.rolls_back,
        recover_run: None,
        refusal: None,
        decision: None,
        created_at: Some(new.created_at),
        updated_at: Some(new.created_at),
    }
    .json()
}

/// A caller's claim on its `Idempotency-Key`, where it made one: given back
/// ([`control::release_idempotency_claim`]) when the proposal is refused
/// after it, so that the key is not spent on nothing.
struct Held<'a> {
    principal: &'a str,
    key: Option<&'a str>,
    claimed_at: Option<&'a str>,
}

impl Held<'_> {
    async fn release(&self, state: &AppState) {
        if let (Some(key), Some(at)) = (self.key, self.claimed_at) {
            control::release_idempotency_claim(state, self.principal, key, at).await;
        }
    }
}

/// The intent a `principal`'s `key` already made, read from the intents
/// (one a key, migration 131), before anything of the workflow is (and
/// before admission): a replay holds as long as the intent is kept,
/// whatever the plan run's retention does to its `run_idempotency` row.
/// `None` where the key made no intent (unused, in flight, or used for a
/// run of no intent), which its claim then answers.
async fn key_intent(
    state: &AppState,
    principal: &str,
    key: &str,
) -> Result<Option<IntentRow>, Answer> {
    dagron_core::db::action_intent_by_key(&state.write_pool, principal, key)
        .await
        .map_err(|e| internal("an intent could not be read", e))
}

/// Whether `body`, for the action `name`, asks for what the intent `row`
/// was made for: the same action, reason and incident, and the same inputs
/// given, no more and no fewer, each read by its type as a proposal reads
/// it (`dagron_core::action::scalar_text`: `6` and `"6"` alike for an
/// `int`, and a number never for a string). An input left out both times
/// took its default then, which is the intent's, whatever the workflow's
/// default is now; one given once and left out the other time is another
/// request. What cannot be read is not the same.
fn same_request(row: &IntentRow, name: &str, body: &ProposeBody) -> bool {
    let Ok(given) = serde_json::from_str::<BTreeMap<String, String>>(&row.given_inputs) else {
        return false;
    };
    let Ok(types) =
        serde_json::from_str::<BTreeMap<String, dagron_core::action::InputType>>(&row.input_types)
    else {
        return false;
    };
    let Some(asked) = given_inputs(&types, &body.inputs) else {
        return false;
    };
    row.workflow_name == name
        && row.reason == body.reason
        && row.incident == body.incident
        && asked == given
}

/// The inputs a caller gave, each as the text its declared type reads it
/// as (`dagron_core::action::scalar_text`), and nothing it left out. `None`
/// where one is no input of `types`, or not a value of its type.
fn given_inputs(
    types: &BTreeMap<String, dagron_core::action::InputType>,
    inputs: &serde_json::Map<String, Value>,
) -> Option<BTreeMap<String, String>> {
    inputs
        .iter()
        .map(|(k, v)| {
            let kind = types.get(k)?;
            Some((k.clone(), dagron_core::action::scalar_text(*kind, v)?))
        })
        .collect()
}

/// The answer to a repeat under `principal`'s (the caller's subject, as
/// `propose` names it) `Idempotency-Key` whose claim names the run `run_id`:
/// the intent the key made (read by the key, then by that
/// run as its plan run), `200`. A key that made no intent was used for
/// something else, which its fingerprint should have told: a `409`.
async fn replay(
    state: &AppState,
    key: &str,
    principal: &str,
    run_id: &str,
    name: &str,
    body: &ProposeBody,
) -> Result<Answer, Answer> {
    let row = match key_intent(state, principal, key).await? {
        Some(row) => Some(row),
        None => dagron_core::db::action_intent_of_plan_run(&state.write_pool, run_id)
            .await
            .map_err(|e| internal("an intent could not be read", e))?,
    };
    let Some(row) = row else {
        return Err(coded(
            refusal::IDEMPOTENCY_KEY_CONFLICT,
            (
                StatusCode::CONFLICT,
                format!("Idempotency-Key '{key}': already used for a request that made no intent"),
            ),
        ));
    };
    replayed(state, key, row, name, body).await
}

/// The intent `row`, which a key made, as the answer to `body`: `200` where
/// `body` asks for what it was made for ([`same_request`]: the inputs given,
/// not only their resolved values, which the key's fingerprint compares),
/// and a `409 idempotency_key_conflict` where it asks for something else.
/// Every path that answers a repeat comes here.
async fn replayed(
    state: &AppState,
    key: &str,
    row: IntentRow,
    name: &str,
    body: &ProposeBody,
) -> Result<Answer, Answer> {
    if !same_request(&row, name, body) {
        return Err(coded(
            refusal::IDEMPOTENCY_KEY_CONFLICT,
            (
                StatusCode::CONFLICT,
                format!("Idempotency-Key '{key}': already used for a different request body"),
            ),
        ));
    }
    Ok((StatusCode::OK, Json(shown(state, &row.id).await?)))
}

/// The intent `id` as the API shows it, read with its decision in one
/// snapshot.
async fn shown(state: &AppState, id: &str) -> Result<Value, Answer> {
    let (row, decision) = dagron_core::db::action_intent_with_decision(&state.write_pool, id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?
        .ok_or_else(|| internal("an intent is gone", id))?;
    view(&row, decision)
}

/// `GET /api/actions/intents/{id}`: the intent as it is, with `may`, what
/// the caller may ask of it now ([`may_do`]). `404 intent_unknown`.
///
/// Read by its readers alone ([`crate::readscope`]): an admin, its
/// proposer, and an approver its decision names. Anyone else, a viewer's or
/// an agent's token among them, is answered `404 intent_unknown`, as for an
/// intent that is not there, so its existence is not told either. The runs
/// it made are read so too ([`crate::auth::ACTION_READS_SCOPED`]).
///
/// A pure read, for every caller and from anywhere: it writes nothing and
/// takes no lock. The sweeper ([`sweep`]) settles every intent, whether
/// anyone reads it or not.
pub async fn get_intent(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Answer> {
    let read = dagron_core::db::action_intent_with_decision(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?;
    let unknown = || {
        refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
        )
    };
    let Some((row, decision)) = read else {
        return Err(unknown());
    };
    let approvers = decision.as_ref().map(|d| d.approvers.clone());
    if !crate::readscope::may_read_intent(
        &auth.0,
        &row.principal,
        &row.proposed_by,
        approvers.as_deref(),
    ) {
        return Err(unknown());
    }
    let may = may_do(&state, &auth.0, &row, decision.as_ref()).await?;
    let mut v = view(&row, decision)?;
    v["may"] = may;
    Ok(Json(v))
}

/// The query of `GET /api/actions/intents`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntentsQuery {
    state: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

/// The most intents one page of the list holds, and its default.
const INTENTS_PAGE_MAX: i64 = 200;
const INTENTS_PAGE: i64 = 50;

/// `GET /api/actions/intents?state=&cursor=&limit=`: `{intents: [...], next}`,
/// the intents the caller reads ([`crate::readscope`]: all of them for an
/// admin; their own, and those whose decision names them, for anyone else;
/// none for a viewer or an agent that is neither), newest first, in `state`
/// where one is given; `limit` (default 50, at most 200) a page, `next` the
/// cursor of the page after (`null` on the last). Each is shown as
/// `GET …/intents/{id}` shows it, its decision with it, without `may` (one
/// whose stored record does not read, by what does, `corrupt: true`). `400 request_invalid` for
/// a state that is none, or a cursor this list did not give.
pub async fn list_intents(
    auth: AuthUser,
    State(state): State<AppState>,
    axum::extract::Query(q): axum::extract::Query<IntentsQuery>,
) -> Result<Json<Value>, Answer> {
    let invalid = |m: String| {
        refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(refusal::REQUEST_INVALID, m),
        )
    };
    let st = match q.state.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => Some(
            IntentState::parse(s)
                .ok_or_else(|| invalid(format!("no intent is ever in state '{s}'")))?
                .as_str(),
        ),
        None => None,
    };
    // The cursor is the last shown's `created_at` and id, as given: an
    // instant (written again as an intent's is stamped, so that one given at
    // another offset pages as the same instant) and an id as one is made.
    let restamped = q
        .cursor
        .as_deref()
        .and_then(|c| c.split_once('|'))
        .and_then(|(at, id)| {
            chrono::DateTime::parse_from_rfc3339(at).ok().map(|t| {
                (
                    intents::stamp(t.with_timezone(&chrono::Utc)),
                    id.to_string(),
                )
            })
        });
    let cursor = match q.cursor.as_deref().filter(|c| !c.is_empty()) {
        Some(c) => Some(
            c.split_once('|')
                .filter(|(at, id)| {
                    chrono::DateTime::parse_from_rfc3339(at).is_ok()
                        && !id.is_empty()
                        && id.len() <= 128
                        && id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                })
                .ok_or_else(|| invalid("`cursor` is the `next` a page of this list gave".into()))?,
        ),
        None => None,
    };
    let limit = q.limit.unwrap_or(INTENTS_PAGE).clamp(1, INTENTS_PAGE_MAX);
    let readers = crate::readscope::readers(&auth.0);
    let cursor = cursor.and(
        restamped
            .as_ref()
            .map(|(at, id)| (at.as_str(), id.as_str())),
    );
    let mut rows =
        dagron_core::db::list_intents(&state.write_pool, &readers, st, cursor, limit + 1)
            .await
            .map_err(|e| internal("the intents could not be listed", e))?;
    let more = rows.len() as i64 > limit;
    rows.truncate(limit as usize);
    let next = more
        .then(|| rows.last().map(|r| format!("{}|{}", r.created_at, r.id)))
        .flatten();
    // One whose stored record does not read (a corrupt field) is listed by
    // what does, marked `corrupt`, never failing the page: its own read
    // answers the 500 that says so.
    let ids: Vec<String> = rows.iter().map(|r| r.id.clone()).collect();
    let mut decisions: std::collections::HashMap<String, dagron_core::action_intent::DecisionRow> =
        dagron_core::db::latest_decisions(&state.write_pool, &ids)
            .await
            .map_err(|e| internal("the intents' decisions could not be read", e))?
            .into_iter()
            .map(|d| (d.intent_id.clone(), d))
            .collect();
    let intents: Vec<Value> = rows
        .iter()
        .map(|r| {
            view(r, decisions.remove(&r.id)).unwrap_or_else(|_| {
                tracing::warn!(intent = %r.id, "an intent's stored record does not read: listed by what does");
                json!({
                    "intent_id": r.id,
                    "state": r.state,
                    "workflow": { "id": r.workflow_id, "name": r.workflow_name },
                    "class": r.class,
                    "target": r.target,
                    "kind": r.kind,
                    "proposed_by": r.proposed_by,
                    "created_at": r.created_at,
                    "corrupt": true,
                })
            })
        })
        .collect();
    Ok(Json(json!({ "intents": intents, "next": next })))
}

/// What the caller may ask of the intent `row` now, each as its route
/// answers it from the row in hand (who asks, and the state it is in):
/// `{withdraw, execute, rollback, confirm_stopped}`. The console shows its
/// buttons by these, never by a copy of the rules; a route may still refuse
/// for what only it reads (a digest, a quarantine, a lock, the plan kept).
async fn may_do(
    state: &AppState,
    claims: &crate::auth::SessionClaims,
    row: &IntentRow,
    decision: Option<&dagron_core::action_intent::DecisionRow>,
) -> Result<Value, Answer> {
    let admin = crate::auth::is_admin(claims);
    let changes = may_change(claims);
    // The proposer, or an admin: who withdraws, executes and rolls back.
    let theirs = owns(claims, row) || admin;
    // Proposing on, and the caller among the proposers (an admin always).
    let admitted = !matches!(state.action_proposers, crate::auth::ActionProposers::Off)
        && (admin || state.action_proposers.admits(claims).is_ok());
    let st = IntentState::parse(&row.state);
    let withdraw = changes && theirs && st.is_some_and(|s| s.may_move_to(IntentState::Withdrawn));
    // Its decision's gate one someone answers, as the execute route asks
    // (a decision that does not read as a gate: not executed from here).
    let answerable = decision
        .map(|d| intents::gate_of(d).is_ok_and(|g| !no_one_answers(g.as_ref())))
        .unwrap_or(false);
    let execute =
        changes && theirs && admitted && answerable && executable_now(row, chrono::Utc::now());
    let rollback = changes && theirs && admitted && recovery::not_rollbackable(row).is_none();
    let confirm_stopped = changes
        && admin
        && recovery::waits_for_a_stop(state, row)
            .await
            .map_err(|e| internal("an intent's runs could not be read", e))?;
    Ok(json!({
        "withdraw": withdraw,
        "execute": execute,
        "rollback": rollback,
        "confirm_stopped": confirm_stopped,
    }))
}

/// Whether the gate a decision asks for (`None`: none, an `allow`) is one
/// no one could answer: it names no approvers. The execute route refuses an
/// intent so decided, and `may` says so.
fn no_one_answers(gate: Option<&dagron_core::action::ApprovalSpec>) -> bool {
    gate.is_some_and(|g| g.approvers.is_empty())
}

/// Whether `row` is executed now, by the state the execute route asks it
/// to be in: `awaiting_execute`, no apply run made, its plan's time not
/// passed.
fn executable_now(row: &IntentRow, now: chrono::DateTime<chrono::Utc>) -> bool {
    row.apply_run_id.is_none()
        && row.state == IntentState::AwaitingExecute.as_str()
        && !intents::plan_expired(&row.plan_expires_at, now)
}

/// The refusal `r` as `claims` is told it: a `target_quarantined` names its
/// quarantining intent and why to a reader of that intent alone, a
/// `rollback_open` its open rollback to a reader of that rollback alone,
/// and a `target_shared` the open intents the caller reads
/// (`crate::readscope`). A `target_has_open_intent` names no intent.
/// One whose reading cannot be told is told nothing of it.
pub(crate) async fn told(
    state: &AppState,
    claims: &crate::auth::SessionClaims,
    mut r: Refusal,
) -> Refusal {
    if r.code == refusal::TARGET_QUARANTINED {
        let id = r
            .detail
            .get("intent_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let reads = match id {
            Some(id) => crate::readscope::intent_readable(&state.write_pool, claims, &id)
                .await
                .unwrap_or(false),
            None => true,
        };
        if !reads {
            if let Some(d) = r.detail.as_object_mut() {
                d.remove("intent_id");
                d.remove("reason");
            }
        }
    }
    if r.code == refusal::ROLLBACK_OPEN {
        let id = r
            .detail
            .get("rollback")
            .and_then(Value::as_str)
            .map(str::to_string);
        let reads = match &id {
            Some(id) => crate::readscope::intent_readable(&state.write_pool, claims, id)
                .await
                .unwrap_or(false),
            None => true,
        };
        if !reads {
            if let Some(d) = r.detail.as_object_mut() {
                d.remove("rollback");
            }
            r.message = "the intent has a rollback not final yet: let it end first".to_string();
        }
    }
    if r.code == refusal::TARGET_SHARED {
        let open: Vec<String> = r.detail["intents"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|i| i.as_str().map(str::to_string))
            .collect();
        let mut named = Vec::new();
        for id in open {
            if crate::readscope::intent_readable(&state.write_pool, claims, &id)
                .await
                .unwrap_or(false)
            {
                named.push(id);
            }
        }
        // Set on an object alone: a detail of another shape is left as it is
        // (indexing a JSON value that is no object would panic).
        if let Some(d) = r.detail.as_object_mut() {
            d.insert("intents".to_string(), json!(named));
        }
    }
    r
}

/// `404 intent_unknown` where `auth` does not read the intent `id`
/// ([`crate::readscope`]): one a change route is asked of is not told to
/// exist to anyone who may not read it.
async fn readable_or_unknown(state: &AppState, auth: &AuthUser, id: &str) -> Result<(), Answer> {
    let reads = crate::readscope::intent_readable(&state.write_pool, &auth.0, id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?;
    if reads {
        Ok(())
    } else {
        Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
        ))
    }
}

/// Whether a request may change an intent (propose one, withdraw one,
/// execute one) for where it came from. A bearer token's caller may,
/// whatever its `Sec-Fetch-Site` says: no page on another site can get the
/// token to send. A session the cookie carries (which a browser sends by
/// itself, to a request another site makes it make) may only where the
/// browser says the request came from this origin: `Sec-Fetch-Site` of
/// `same-origin`, or `none` (typed in, a bookmark). Without the header (an
/// older browser, a webview), or from `same-site` (a sibling subdomain) or
/// `cross-site`, it may not: a console on a sibling subdomain uses a token.
pub(crate) fn same_site_or_bearer(headers: &HeaderMap) -> bool {
    if !crate::auth::by_cookie(headers) {
        return true;
    }
    matches!(
        headers.get("sec-fetch-site").map(|v| v.to_str()),
        Some(Ok("same-origin" | "none"))
    )
}

/// The `403 cross_site` of a change [`same_site_or_bearer`] refuses.
pub(crate) fn cross_site() -> Answer {
    refuse(
        StatusCode::FORBIDDEN,
        Refusal::new(
            refusal::CROSS_SITE,
            "a change from another site, or from a browser that does not say where it came \
             from: make it from this site, or with a token (Authorization: Bearer)",
        ),
    )
}

/// `POST /api/actions/intents/{id}/withdraw`: withdraw an intent before
/// anything of it was applied (proposed, awaiting execute, at its gate),
/// which frees its target and its proposer's place before its plan's time
/// passes. By its proposer, or an admin (`403 not_the_proposer` for anyone
/// else; a viewer and an agent are refused before this), from this site or
/// with a token (`403 cross_site` otherwise: [`same_site_or_bearer`]). Its
/// plan run, where it still goes, is called off. `200` with the intent,
/// `withdrawn`, also where it was withdrawn already; `404 intent_unknown`;
/// `409 not_withdrawable` from any other state.
pub async fn withdraw(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, Answer> {
    // As in `propose`: `auth::agent_gate` refuses an agent's token first;
    // said again, so that a change there does not let one withdraw. A
    // viewer likewise (the read-only middleware's same `read_only`).
    if crate::auth::is_agent(&auth.0) {
        return Err(agent_not_granted());
    }
    if crate::auth::is_viewer(&auth.0) {
        return Err(read_only());
    }
    if !same_site_or_bearer(&headers) {
        return Err(cross_site());
    }
    let unknown = || {
        refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
        )
    };
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?
        .ok_or_else(unknown)?;
    readable_or_unknown(&state, &auth, &id).await?;
    if !owns(&auth.0, &row) && !crate::auth::is_admin(&auth.0) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::NOT_THE_PROPOSER,
                "an intent is withdrawn by its proposer, or an admin",
            ),
        ));
    }
    use dagron_core::db::Withdrawal;
    // Whether every cancel asked below was made (a run that had ended is
    // one: there is nothing to call off).
    let mut runs_cancelled = true;
    match dagron_core::db::withdraw_intent(&state.write_pool, &id, &auth.0.sub)
        .await
        .map_err(|e| internal("an intent could not be withdrawn", e))?
    {
        // A plan run that still goes is called off, as a cancel through the
        // API calls it off; one that has ended is left as it is. Asked again
        // on a repeat of the withdraw (which writes no second
        // `action.withdrawn`): the first one's cancel may have failed.
        // Its apply run too, where it has one (parked at its gate, from
        // `awaiting_approval`): left, it would hold the target's key and
        // could still be approved.
        Withdrawal::Withdrawn | Withdrawal::Already => {
            // Read again now that it is withdrawn, and so moves no more: an
            // apply run made between the read above and the withdraw is
            // named.
            let apply = match dagron_core::db::action_intent(&state.write_pool, &id).await {
                Ok(Some(now)) => now.apply_run_id,
                _ => row.apply_run_id.clone(),
            };
            for run in std::iter::once(&row.plan_run_id).chain(apply.as_ref()) {
                if let Err(e) = dagron_core::db::cancel_run(&state.write_pool, run).await {
                    runs_cancelled = false;
                    tracing::warn!(intent = %id, %run, error = %format!("{e:#}"), "a withdrawn intent's run could not be cancelled");
                }
            }
        }
        Withdrawal::NotWithdrawable(now) => {
            return Err(refuse(
                StatusCode::CONFLICT,
                Refusal::new(
                    refusal::NOT_WITHDRAWABLE,
                    format!("intent '{id}' is {now}: only one not yet applied is withdrawn"),
                )
                .with_detail(json!({ "state": now })),
            ))
        }
        Withdrawal::Unknown => return Err(unknown()),
    }
    // The intent, and whether its runs were called off: `false` where a
    // cancel failed (logged), which a withdraw again asks again.
    let mut body = shown(&state, &id).await?;
    if let Some(fields) = body.as_object_mut() {
        fields.insert("runs_cancelled".to_string(), json!(runs_cancelled));
    }
    Ok(Json(body))
}

/// The body of `POST …/execute`: the digest of the plan the caller saw.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteBody {
    plan_digest: String,
}

/// `POST /api/actions/intents/{id}/execute`: make the intent's apply run,
/// which applies the plan it was decided on, behind the decision's gate.
///
/// `202` with the intent, `awaiting_approval` (or `applying`, for a plan
/// decided `allow`), its `apply_run` made; `200` with it, making nothing,
/// for an intent executed already on that digest and at its gate or past
/// it by its apply run (`IntentState::answers_a_repeated_execute`; one
/// withdrawn, rejected, timed out or refused since is `409
/// not_executable`). Refused: `403 agent_not_granted`,
/// `read_only`, `cross_site`, `actions_disabled`, `proposer_not_allowed`,
/// `not_the_proposer`; `400 request_invalid`; `404 intent_unknown`; `409
/// not_executable` (not `awaiting_execute`), `plan_digest_mismatch`
/// (`detail.plan_digest`, the intent's), `plan_expired` (and the intent is
/// refused so), `action_changed` (the workflow it was proposed under is
/// gone or another: the intent is refused so), `action_not_active`,
/// `action_invalid`, `target_locked` (another apply run holds the key:
/// `detail.held_by`); `429 inflight_cap`, `team_cap`; `run_refused`.
///
/// Who: the intent's proposer, while the proposers still admit them, or an
/// admin, and either only with proposing on. Checked first from the row in
/// hand; then, under the intent's row lock, in the run's own transaction
/// (`db::create_apply_run_for_intent`), again: the intent's state, the
/// digest, the plan's time, and its action workflow still there, `active`
/// (its row shared-locked to the commit) and at the version and sha256 the
/// apply run was compiled from. A refusal there makes nothing.
pub async fn execute(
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
    // An apply run is a write under the action's ServiceAccount: with
    // proposing off, nobody's, an admin's neither.
    if matches!(state.action_proposers, crate::auth::ActionProposers::Off) {
        return Err(not_a_proposer(refusal::ACTIONS_DISABLED));
    }
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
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
    if !owns(&auth.0, &row) && !admin {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            Refusal::new(
                refusal::NOT_THE_PROPOSER,
                "an intent is executed by its proposer, or an admin",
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
    let body: ExecuteBody = serde_json::from_value(body).map_err(|e| {
        refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(
                refusal::REQUEST_INVALID,
                format!("the body is `{{\"plan_digest\": \"<sha256>\"}}`: {e}"),
            ),
        )
    })?;
    let digest = body.plan_digest.trim().to_ascii_lowercase();
    if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            Refusal::new(
                refusal::REQUEST_INVALID,
                "`plan_digest` is the plan's sha256, 64 hex characters, as the intent shows it",
            ),
        ));
    }
    // Asked first from the row in hand, so that a refusal compiles nothing;
    // asked again under the lock.
    let theirs = row.plan_digest.clone().unwrap_or_default();
    // Executed already: the same answer only for the digest it was
    // executed on, and only while it is at its gate or past it by its apply
    // run; withdrawn, rejected, timed out or refused since, it is not
    // executable. Checked, and answered, from one snapshot read
    // (`read_for_repeat`), so a withdraw that commits after it is not shown
    // in a `200`.
    if row.apply_run_id.is_some() {
        return repeated(&state, &id, &digest).await;
    }
    if row.state != IntentState::AwaitingExecute.as_str() {
        return Err(not_executable(&row.state));
    }
    if theirs != digest {
        return Err(digest_mismatch(&theirs));
    }
    if intents::plan_expired(&row.plan_expires_at, chrono::Utc::now()) {
        return Err(expired(&state, &row, &auth.0.sub).await);
    }
    let decision = dagron_core::db::action_decision(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent's decision could not be read", e))?
        .ok_or_else(|| internal("an intent awaiting execute has no decision", &id))?;
    let gate = intents::gate_of(&decision)
        .map_err(|e| internal("an intent's decision could not be read as a gate", e))?;
    // `None` is an `allow` decision: the apply run has no gate, and the
    // intent goes straight to `applying`. No decision can be `allow` today
    // (the interim policy decides every plan `approve`, which
    // `the_interim_policy_always_makes_a_gate` pins); A3 must revisit this
    // path (who answers for an ungated apply, its audit, its limits) before
    // any policy may return one.
    let to = if gate.is_some() {
        IntentState::AwaitingApproval
    } else {
        IntentState::Applying
    };
    // A gate that names no approvers would be answered by no one
    // (`control::action_run_gate` refuses every answer to it): no apply run
    // is made that could only wait out its time. A decision made before an
    // action had to name them; the intent is left as it is.
    if no_one_answers(gate.as_ref()) {
        return Err(refuse(
            StatusCode::CONFLICT,
            Refusal::new(
                refusal::ACTION_INVALID,
                "the intent's decision asks for an approval and names no approvers, so no one \
                 could answer its gate: name the action's approvers, and propose it again",
            )
            .with_detail(json!({ "missing": "approvers" })),
        ));
    }
    let wf = proposed_action(&state, &row, &auth.0.sub).await?;
    let compiled = wf
        .apply_run(gate.as_ref())
        .map_err(|e| internal("an action's apply run could not be compiled", e))?;
    let mut params: BTreeMap<String, String> = serde_json::from_str(&row.inputs)
        .map_err(|e| internal("an intent's inputs could not be read", e))?;
    params.insert(dagron_core::action::INTENT_PARAM.to_string(), id.clone());
    params.insert(
        dagron_core::action::PLAN_RUN_PARAM.to_string(),
        row.plan_run_id.clone(),
    );
    params.insert(
        dagron_core::action::PLAN_DIGEST_PARAM.to_string(),
        digest.clone(),
    );
    let dag = match control::build_compiled_admitted(&state, &compiled, &params).await {
        Ok(dag) => dag,
        Err(e) => return executed_meanwhile(&state, &id, &digest, built_refusal(e)).await,
    };
    let executed_by = control::caller_identity(&auth.0);
    let trigger = control::manual_trigger(&executed_by).from_source(format!("action-intent:{id}"));
    let exec = intents::Execute {
        intent_id: &id,
        plan_digest: &digest,
        executed_by: &auth.0.sub,
        executed_by_email: Some(auth.0.email.as_str()).filter(|e| !e.is_empty()),
        to,
    };
    let made = dagron_core::db::create_apply_run_for_intent(
        &state.write_pool,
        &dag,
        compiled.yaml(),
        &executed_by,
        &trigger,
        &exec,
    )
    .await;
    if let Err(e) = made {
        use intents::ExecuteRefused;
        return match e.downcast_ref::<ExecuteRefused>() {
            Some(ExecuteRefused::Executed(_)) => repeated(&state, &id, &digest).await,
            Some(ExecuteRefused::NotExecutable(now)) => Err(not_executable(now)),
            Some(ExecuteRefused::DigestMismatch(theirs)) => Err(digest_mismatch(theirs)),
            Some(ExecuteRefused::Expired) => Err(expired(&state, &row, &auth.0.sub).await),
            // What `proposed_action` checked, found otherwise under the lock.
            Some(ExecuteRefused::NotActive(wf_state)) => Err(action_not_active(&row, wf_state)),
            Some(ExecuteRefused::Changed) => Err(action_changed(&state, &row, &auth.0.sub).await),
            // The target quarantined: the intent is left as it is, to execute
            // once an admin has cleared it.
            Some(ExecuteRefused::Quarantined(detail)) => Err(refuse(
                StatusCode::CONFLICT,
                told(
                    &state,
                    &auth.0,
                    Refusal::new(
                        refusal::TARGET_QUARANTINED,
                        "the intent's target is quarantined: an admin clears it, having looked \
                         at it, and the intent is executed then",
                    )
                    .with_detail(detail.clone()),
                )
                .await,
            )),
            // Another open intent on its target (from a cap above one
            // before the upgrade): left as it is, until the others end.
            Some(ExecuteRefused::Shared(open)) => Err(refuse(
                StatusCode::CONFLICT,
                told(
                    &state,
                    &auth.0,
                    Refusal::new(
                        refusal::TARGET_SHARED,
                        "the intent's target has more than one open intent (from before \
                         the upgrade): withdraw the others, or let them end, and execute it then",
                    )
                    .with_detail(json!({ "intents": open })),
                )
                .await,
            )),
            None => {
                if let Some(full) = e.downcast_ref::<dagron_core::models::MaxActiveRunsReached>() {
                    // Named where the caller reads them: an apply run is
                    // read by its intent's readers alone.
                    let mut held_by = Vec::new();
                    for run in &full.holders {
                        if crate::readscope::run_readable(&state.write_pool, &auth.0, run)
                            .await
                            .unwrap_or(false)
                        {
                            held_by.push(run.clone());
                        }
                    }
                    return Err(refuse(
                        StatusCode::CONFLICT,
                        Refusal::new(
                            refusal::TARGET_LOCKED,
                            "another apply run holds this action's target: let it end, then \
                             execute again",
                        )
                        .with_detail(json!({ "held_by": held_by })),
                    ));
                }
                let code = created_refusal_code(&e);
                executed_meanwhile(
                    &state,
                    &id,
                    &digest,
                    coded(code, control::create_run_refusal(e)),
                )
                .await
            }
        };
    }
    Ok((StatusCode::ACCEPTED, Json(shown(&state, &id).await?)))
}

/// An execute's `429` (no room for its run: in-flight or team caps) where
/// a repeat of it raced the one that made the apply run, whose run is what
/// filled the room: the intent is read again, and where it now has an apply
/// run, for this digest, and is in a state a repeat is answered from, the
/// answer is that (`200`), as a repeat's is. Anything else is `refused` as
/// it was.
async fn executed_meanwhile(
    state: &AppState,
    id: &str,
    digest: &str,
    refused: Answer,
) -> Result<(StatusCode, Json<Value>), Answer> {
    if refused.0 != StatusCode::TOO_MANY_REQUESTS {
        return Err(refused);
    }
    match read_for_repeat(state, id, Some(digest)).await {
        Ok(Some(Repeat::Answer(view))) => Ok((StatusCode::OK, Json(view))),
        _ => Err(refused),
    }
}

/// A repeat of an execute on `digest`, answered from one snapshot read:
/// `200` with the intent and its one apply run, `plan_digest_mismatch`, or
/// `not_executable` (its state).
async fn repeated(
    state: &AppState,
    id: &str,
    digest: &str,
) -> Result<(StatusCode, Json<Value>), Answer> {
    match read_for_repeat(state, id, Some(digest)).await? {
        Some(Repeat::Answer(view)) => Ok((StatusCode::OK, Json(view))),
        Some(Repeat::Mismatch { theirs, .. }) => Err(digest_mismatch(&theirs)),
        Some(Repeat::Not(now)) => Err(not_executable(&now)),
        None => Err(internal("an executed intent is gone", id)),
    }
}

/// The `409 not_executable` of an intent in state `now`.
fn not_executable(now: &str) -> Answer {
    refuse(
        StatusCode::CONFLICT,
        Refusal::new(
            refusal::NOT_EXECUTABLE,
            format!("the intent is {now}: only one awaiting_execute is executed"),
        )
        .with_detail(json!({ "state": now })),
    )
}

/// The `409 plan_digest_mismatch` of an execute, naming the intent's digest.
fn digest_mismatch(theirs: &str) -> Answer {
    refuse(
        StatusCode::CONFLICT,
        Refusal::new(
            refusal::PLAN_DIGEST_MISMATCH,
            "the plan digest given is not the intent's: read the intent, and its plan, again",
        )
        .with_detail(json!({ "plan_digest": theirs })),
    )
}

/// An execute past the plan's time: the intent is refused `plan_expired`
/// (where it is still `awaiting_execute`), and the execute answered so.
async fn expired(state: &AppState, row: &IntentRow, by: &str) -> Answer {
    let r = Refusal::new(
        refusal::PLAN_EXPIRED,
        "the plan's time passed before it was executed: propose again",
    )
    .with_detail(json!({ "plan_expires_at": row.plan_expires_at }));
    refuse_for_good(state, row, r, by).await
}

/// What a repeat of an execute finds, read in one snapshot (the intent and
/// its decision, as [`shown`] reads them).
enum Repeat {
    /// Executed, on this digest, at its gate or past it by its apply run:
    /// the intent as this read found it, to answer with (`200`).
    Answer(Value),
    /// Executed on another digest: the intent's digest, and its state.
    Mismatch { theirs: String, state: String },
    /// Not one a repeat is answered from (never executed, or since
    /// withdrawn, rejected, timed out, refused): its state.
    Not(String),
}

/// Read the intent `id` and its decision in one snapshot, and say what a
/// repeat of an execute on `digest` finds there. The answer is rendered
/// from this same read, so an intent that moves after it (a withdraw
/// committing) is not shown in a state the check did not see. `None`
/// where there is no such intent.
async fn read_for_repeat(
    state: &AppState,
    id: &str,
    digest: Option<&str>,
) -> Result<Option<Repeat>, Answer> {
    let read = dagron_core::db::action_intent_with_decision(&state.write_pool, id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?;
    let Some((row, decision)) = read else {
        return Ok(None);
    };
    if row.apply_run_id.is_none() {
        return Ok(Some(Repeat::Not(row.state)));
    }
    let theirs = row.plan_digest.clone().unwrap_or_default();
    if digest != Some(theirs.as_str()) {
        return Ok(Some(Repeat::Mismatch {
            theirs,
            state: row.state,
        }));
    }
    if IntentState::parse(&row.state).is_some_and(IntentState::answers_a_repeated_execute) {
        return Ok(Some(Repeat::Answer(view(&row, decision)?)));
    }
    Ok(Some(Repeat::Not(row.state)))
}

/// Refuse the intent `row`, still awaiting execute, with `r` for good, and
/// answer so (`409`) only where that was written. Where another request
/// moved the intent first, it is read again: executed by it (its apply
/// run, this digest, a repeat state), `200` with that run, as a repeat is
/// answered; otherwise `not_executable`, its state. Where the write
/// failed, `503`: nothing final is said of an intent that was not refused.
async fn refuse_for_good(state: &AppState, row: &IntentRow, r: Refusal, by: &str) -> Answer {
    let unavailable = || {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "the intent could not be refused just now: try again" })),
        )
    };
    match dagron_core::db::refuse_intent(
        &state.write_pool,
        &row.id,
        IntentState::AwaitingExecute,
        &r,
        by,
    )
    .await
    {
        Ok(true) => refuse(StatusCode::CONFLICT, r),
        // Moved by another first. Executed by it (an apply run, at its gate
        // or past it by its apply run): answered as a repeat is, `200` with
        // that run, from the read that found it so. The caller's digest is
        // the intent's own on every path here (each checked it before the
        // refusal it was going to write), and a plan's digest never
        // changes, so the intent's is the one held to.
        Ok(false) => match read_for_repeat(state, &row.id, row.plan_digest.as_deref()).await {
            Ok(Some(Repeat::Answer(view))) => (StatusCode::OK, Json(view)),
            Ok(Some(Repeat::Mismatch { state, .. } | Repeat::Not(state))) => not_executable(&state),
            Ok(None) => unavailable(),
            Err(e) => e,
        },
        Err(e) => {
            tracing::error!(intent = %row.id, error = %format!("{e:#}"), "an intent could not be refused ({})", r.code);
            unavailable()
        }
    }
}

/// The `409 action_changed` of an execute: the intent is refused so, for
/// good, where it is still awaiting execute.
async fn action_changed(state: &AppState, row: &IntentRow, by: &str) -> Answer {
    let r = Refusal::new(
        refusal::ACTION_CHANGED,
        format!(
            "action workflow '{}' at version {} is not what the intent was proposed under any \
             more: propose again",
            row.workflow_name, row.workflow_version
        ),
    );
    refuse_for_good(state, row, r, by).await
}

/// The `409 action_not_active` of an execute whose workflow is `wf_state`:
/// the intent is left as it is.
fn action_not_active(row: &IntentRow, wf_state: &str) -> Answer {
    refuse(
        StatusCode::CONFLICT,
        Refusal::new(
            refusal::ACTION_NOT_ACTIVE,
            format!(
                "action workflow '{}' is {wf_state}: set it active to execute it",
                row.workflow_name
            ),
        )
        .with_detail(json!({ "state": wf_state })),
    )
}

/// The action workflow the intent `row` was proposed under, as it was: the
/// version it names, held to its sha256, in a workflow still there and
/// active, and passing this dagron's checks. A version gone, or another
/// spec, refuses the intent `action_changed` for good; a paused workflow, or
/// one this dagron no longer takes, is refused and the intent left as it is.
async fn proposed_action(
    state: &AppState,
    row: &IntentRow,
    by: &str,
) -> Result<dagron_core::action::ActionWorkflow, Answer> {
    let current: Option<(String, String, i64)> =
        sqlx::query_as("SELECT spec, state, version FROM workflows WHERE id = $1")
            .bind(&row.workflow_id)
            .fetch_optional(&state.write_pool)
            .await
            .map_err(|e| internal("an action workflow could not be read", e))?;
    let versioned: Option<String> = sqlx::query_scalar(
        "SELECT spec FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(&row.workflow_id)
    .bind(row.workflow_version)
    .fetch_optional(&state.write_pool)
    .await
    .map_err(|e| internal("an action workflow's version could not be read", e))?;
    let spec = versioned.or_else(|| {
        current
            .as_ref()
            .filter(|(_, _, v)| *v == row.workflow_version)
            .map(|(spec, _, _)| spec.clone())
    });
    let same = spec
        .as_ref()
        .filter(|s| dagron_crypto::bundle::sha256_hex(s.as_bytes()) == row.spec_sha256);
    let (Some(spec), Some((_, wf_state, _))) = (same, current.as_ref()) else {
        return Err(action_changed(state, row, by).await);
    };
    if !crate::routes::lifecycle::is_runnable(wf_state) {
        return Err(action_not_active(row, wf_state));
    }
    let allowed = dagron_core::action::allowed_service_accounts_from_env();
    match dagron_core::action::check_yaml(spec, allowed.as_deref()) {
        Ok(Some(wf)) => Ok(wf),
        Ok(None) => Err(internal(
            "a proposed action's spec is not an action",
            &row.id,
        )),
        Err(e) => {
            tracing::warn!(workflow = %row.workflow_name, error = %format!("{e:#}"), "a proposed action workflow does not pass this dagron's checks");
            Err(refuse(
                StatusCode::CONFLICT,
                Refusal::new(
                    refusal::ACTION_INVALID,
                    format!(
                        "action workflow '{}' does not pass this dagron's checks as it was \
                         proposed: save it again to be told why, and propose again",
                        row.workflow_name
                    ),
                ),
            ))
        }
    }
}

/// Refuse a person's `POST /api/runs/{id}/cancel` of a run compiled from an
/// action workflow (`action-plan`, `action-apply`) by one who does not
/// answer for its intent: a cancel refuses the intent. Who may is who may
/// withdraw it: its proposer or an admin, never a viewer or an agent, nor
/// another proposer; a compiled run with no intent (one made before
/// intents were), an admin alone. And from this origin or with a token, as
/// a withdraw ([`same_site_or_bearer`]). `403`, the body starting
/// `action_run:`. Any other run is let through, as before.
pub(crate) async fn refuse_action_run_cancel(
    state: &AppState,
    claims: &crate::auth::SessionClaims,
    headers: &HeaderMap,
    run_id: &str,
) -> Result<(), (StatusCode, String)> {
    if !artifacts::is_compiled_action_run(state, run_id).await? {
        return Ok(());
    }
    if !same_site_or_bearer(headers) {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "{} run '{run_id}' is a run compiled from an action workflow: its cancel is made \
                 from this origin, or with a token (Authorization: Bearer)",
                dagron_core::action::ACTION_RUN_PREFIX
            ),
        ));
    }
    // The intents the run is the plan, apply or recovery run of. Each
    // column is unique on its own, but one run could be one intent's plan
    // run and another's apply run: every intent it answers for is read, and
    // the cancel is the caller's only where each of them is (fails closed).
    // A recovery run is cancelled by an admin alone: its cancel ends the
    // intent `rollback_failed` and quarantines a target others share, which
    // is no proposer's to do.
    let held: Vec<(String, bool)> = sqlx::query_as(
        "SELECT principal, recover_run_id IS NOT DISTINCT FROM $1 FROM action_intents
          WHERE plan_run_id = $1 OR apply_run_id = $1 OR recover_run_id = $1",
    )
    .bind(run_id)
    .fetch_all(&state.write_pool)
    .await
    .map_err(|e| {
        tracing::error!(error = ?e, run_id, "a run's intent could not be read");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error".to_string(),
        )
    })?;
    let recovery = held.iter().any(|(_, recovery)| *recovery);
    let may = may_change(claims)
        && (crate::auth::is_admin(claims)
            || (!recovery && !held.is_empty() && held.iter().all(|(p, _)| *p == claims.sub)));
    if may {
        return Ok(());
    }
    if recovery {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "{} run '{run_id}' is an action intent's recovery run: it is cancelled by an \
                 admin alone, as its cancel quarantines the target",
                dagron_core::action::ACTION_RUN_PREFIX
            ),
        ));
    }
    Err((
        StatusCode::FORBIDDEN,
        format!(
            "{} run '{run_id}' is a run compiled from an action workflow: it is cancelled by its \
             intent's proposer or an admin, as the intent is withdrawn \
             (POST /api/actions/intents/{{id}}/withdraw)",
            dagron_core::action::ACTION_RUN_PREFIX
        ),
    ))
}

/// A response's mark that its handler wrote the request's `audit_log` row
/// itself, in the transaction of the change it records (the enterprise
/// build's): the audit middleware then writes no second row for it, and
/// forwards it to the central sink as it does any.
#[derive(Debug, Clone, Copy)]
pub struct AuditedInTx;

/// Whether `claims` may change anything: not a viewer, not an agent.
fn may_change(claims: &crate::auth::SessionClaims) -> bool {
    !crate::auth::is_viewer(claims) && !crate::auth::is_agent(claims)
}

/// `GET /api/actions/intents/{id}/plan`: the plan the intent was decided on,
/// as its decision kept it (its bytes, `application/json`), and its digest
/// (`X-Dagron-Plan-Digest`): for when its plan run's artifact is gone. Read
/// by the intent's readers alone (`404 intent_unknown` for anyone else, as
/// for one not there); `404 plan_unreadable` where it has no decision, or
/// retention let its plan go (`DAGRON_ACTIONS_PLAN_RETENTION_DAYS`). A reader
/// checks the bytes against the digest the intent shows.
pub async fn get_intent_plan(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<axum::response::Response, Answer> {
    // An intent that is not there is no intent, whoever asks (an admin, who
    // reads every intent, too).
    let there = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent could not be read", e))?
        .is_some();
    if !there {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(refusal::INTENT_UNKNOWN, format!("no intent '{id}'")),
        ));
    }
    readable_or_unknown(&state, &auth, &id).await?;
    let kept = dagron_core::db::action_decision_plan(&state.write_pool, &id)
        .await
        .map_err(|e| internal("an intent's decision could not be read", e))?;
    let Some((digest, Some(plan))) = kept else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            Refusal::new(
                refusal::PLAN_UNREADABLE,
                format!("intent '{id}' keeps no plan: it is undecided, or retention let it go"),
            ),
        ));
    };
    use axum::response::IntoResponse;
    Ok((
        [
            (
                axum::http::header::CONTENT_TYPE,
                "application/json".to_string(),
            ),
            (
                axum::http::HeaderName::from_static("x-dagron-plan-digest"),
                digest,
            ),
        ],
        plan,
    )
        .into_response())
}

/// Whether `claims` is the intent `row`'s proposer.
fn owns(claims: &crate::auth::SessionClaims, row: &IntentRow) -> bool {
    row.principal == claims.sub
}

const _: () = assert!(
    !crate::auth::ACTION_PROPOSE_SCOPED,
    "proposals are scoped now: check the caller's grant of the action in propose"
);

const _: () = assert!(
    crate::auth::ACTION_READS_SCOPED,
    "an intent's read (get_intent, list_intents) is scoped to its readers: it is not to be \
     opened while its runs are"
);

/// An intent as the API shows it, with its decision where it has one (read
/// with it: [`shown`]).
fn view(
    row: &IntentRow,
    decision: Option<dagron_core::action_intent::DecisionRow>,
) -> Result<Value, Answer> {
    // A stored field that does not read as JSON is a corrupt record: a 500,
    // logged with the intent, never shown as `null`.
    let json_of = |what: &str, s: &str| {
        serde_json::from_str::<Value>(s).map_err(|e| {
            internal(
                "a stored intent field is not JSON",
                format!("intent {}, {what}: {e}", row.id),
            )
        })
    };
    let decision = match decision {
        Some(d) => Some(json!({
            "decision": d.decision,
            "plan_digest": d.plan_digest,
            "reasons": json_of("action_decisions.reasons", &d.reasons)?,
            "approvers": json_of("action_decisions.approvers", &d.approvers)?,
            "approval_timeout_secs": d.approval_timeout_secs,
            "policy": d.policy,
            "policy_digest": d.policy_digest,
            "decided_at": d.decided_at,
        })),
        None => None,
    };
    let refusal = match row.refusal.as_deref() {
        Some(r) => Some(json_of("action_intents.refusal", r)?),
        None => None,
    };
    let verdict = match row.verdict.as_deref() {
        Some(v) => Some(json_of("action_intents.verdict", v)?),
        None => None,
    };
    // The inputs as the settling reads them, a map of name to text: what
    // does not read so (an intent the settling refuses `intent_corrupt`,
    // or is to) is shown as `null`, never a 500, and never as something
    // the settling would not take.
    let inputs = match serde_json::from_str::<BTreeMap<String, String>>(&row.inputs) {
        Ok(inputs) => json!(inputs),
        Err(_) => Value::Null,
    };
    Ok(IntentView {
        id: &row.id,
        state: &row.state,
        workflow_id: &row.workflow_id,
        workflow_name: &row.workflow_name,
        workflow_version: row.workflow_version,
        spec_sha256: &row.spec_sha256,
        class: &row.class,
        target: &row.target,
        inputs,
        reason: &row.reason,
        incident: row.incident.as_deref(),
        proposed_by: &row.proposed_by,
        plan_run: &row.plan_run_id,
        plan_digest: row.plan_digest.as_deref(),
        plan_expires_at: &row.plan_expires_at,
        apply_run: row.apply_run_id.as_deref(),
        executed_by: row.executed_by.as_deref(),
        executed_at: row.executed_at.as_deref(),
        refusal,
        verdict,
        kind: &row.kind,
        rolls_back: row.rolls_back.as_deref(),
        recover_run: row.recover_run_id.as_deref(),
        decision,
        created_at: Some(&row.created_at),
        updated_at: Some(&row.updated_at),
    }
    .json())
}

/// An intent as the API shows it: the one shape of [`view`] (an intent
/// read) and [`made_view`] (one as it was just written).
struct IntentView<'a> {
    id: &'a str,
    state: &'a str,
    workflow_id: &'a str,
    workflow_name: &'a str,
    workflow_version: i64,
    spec_sha256: &'a str,
    class: &'a str,
    target: &'a str,
    inputs: Value,
    reason: &'a str,
    incident: Option<&'a str>,
    proposed_by: &'a str,
    plan_run: &'a str,
    plan_digest: Option<&'a str>,
    plan_expires_at: &'a str,
    apply_run: Option<&'a str>,
    executed_by: Option<&'a str>,
    executed_at: Option<&'a str>,
    refusal: Option<Value>,
    /// What the apply run said, as the sweeper moved the intent on it.
    verdict: Option<Value>,
    /// `change`, or `rollback` (with the intent it rolls back).
    kind: &'a str,
    rolls_back: Option<&'a str>,
    /// Its recovery run, where it was recovered.
    recover_run: Option<&'a str>,
    decision: Option<Value>,
    created_at: Option<&'a str>,
    updated_at: Option<&'a str>,
}

impl IntentView<'_> {
    fn json(self) -> Value {
        json!({
            "intent_id": self.id,
            "state": self.state,
            "workflow": {
                "id": self.workflow_id,
                "name": self.workflow_name,
                "version": self.workflow_version,
                "spec_sha256": self.spec_sha256,
            },
            "class": self.class,
            "target": self.target,
            "inputs": self.inputs,
            "reason": self.reason,
            "incident": self.incident,
            "proposed_by": self.proposed_by,
            "plan_run": self.plan_run,
            "plan_digest": self.plan_digest,
            "plan_expires_at": self.plan_expires_at,
            "apply_run": self.apply_run,
            "executed_by": self.executed_by,
            "executed_at": self.executed_at,
            "refusal": self.refusal,
            "verdict": self.verdict,
            "kind": self.kind,
            "rolls_back": self.rolls_back,
            "recover_run": self.recover_run,
            "decision": self.decision,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        })
    }
}

#[cfg(test)]
mod tests;

// The action sweeper: the Postgres build's alone, as every action route is
// (`routes::actions` is itself compiled for Postgres only).
#[cfg(feature = "postgres")]
pub(crate) mod sweep;

pub(crate) mod recovery;
