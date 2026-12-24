use std::sync::Arc;

use super::*;
use crate::auth::SessionClaims;
use crate::routes::ops::redrive_tests::test_state;
use dagron_artifact::ArtifactKey;
use dagron_core::action_intent::PlanSettled;

// ── Without a datastore ─────────────────────────────────────────────────────

#[test]
fn a_proposal_needs_a_reason_and_keeps_only_text() {
    let ok = read_body(json!({ "inputs": { "replicas": 6 }, "reason": "  p99 is up  " })).unwrap();
    assert_eq!(ok.reason, "p99 is up", "trimmed");
    assert_eq!(ok.incident, None);
    let ok = read_body(json!({ "reason": "why\nand more", "incident": " INC-42 " })).unwrap();
    assert_eq!(ok.incident.as_deref(), Some("INC-42"));
    assert!(ok.inputs.is_empty());

    for bad in [
        json!({ "inputs": {} }),
        json!({ "reason": "   " }),
        json!({ "reason": "a\u{7}b" }),
        json!({ "reason": "x".repeat(REASON_MAX + 1) }),
        json!({ "reason": "ok", "incident": "" }),
        json!({ "reason": "ok", "incident": "a\nb" }),
        json!({ "reason": "ok", "incident": "i".repeat(INCIDENT_MAX + 1) }),
        json!({ "reason": "ok", "colour": "red" }),
        json!({ "reason": "ok", "inputs": [1] }),
        json!("a string"),
        json!(["a reason", null, null]),
        json!(null),
        // Format characters: a right-to-left override, a bidi isolate, a
        // zero-width space and a byte-order mark, in either field.
        json!({ "reason": "scale up \u{202E}nwod elacs" }),
        json!({ "reason": "ok \u{2066}x\u{2069}" }),
        json!({ "reason": "o\u{200B}k" }),
        json!({ "reason": "ok", "incident": "INC\u{FEFF}-7" }),
        json!({ "reason": "ok", "incident": "INC-\u{202A}7" }),
        // The Unicode line and paragraph separators.
        json!({ "reason": "one\u{2028}two" }),
        json!({ "reason": "one\u{2029}two" }),
        json!({ "reason": "ok", "incident": "INC\u{2028}7" }),
    ] {
        let r = read_body(bad.clone()).unwrap_err();
        assert_eq!(r.code, refusal::REQUEST_INVALID, "{bad}");
    }
}

/// One key, one request: the fingerprint is the action, every input's
/// value, the reason and the incident, and nothing else is the same.
#[test]
fn a_proposal_s_fingerprint_is_its_whole_request() {
    let inputs = |r: &str| -> BTreeMap<String, String> {
        [("name", "web"), ("replicas", r)]
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect()
    };
    let fp = |wf: &str, r: &str, reason: &str, inc: Option<&str>| {
        control::action_propose_fingerprint(wf, &inputs(r), reason, inc)
    };
    let base = fp("k8s-scale", "6", "why", None);
    assert_eq!(base, fp("k8s-scale", "6", "why", None));
    assert_ne!(base, fp("k8s-scale-2", "6", "why", None));
    assert_ne!(base, fp("k8s-scale", "7", "why", None));
    assert_ne!(base, fp("k8s-scale", "6", "why not", None));
    assert_ne!(base, fp("k8s-scale", "6", "why", Some("")));
    assert_ne!(
        fp("k8s-scale", "6", "why", Some("a")),
        fp("k8s-scale", "6", "why", Some("b"))
    );
    assert_ne!(
        base,
        control::workflow_run_fingerprint("k8s-scale", &inputs("6"))
    );
}

// ── Against a datastore ─────────────────────────────────────────────────────

const EXAMPLE: &str = include_str!("../../../../../examples/actions/k8s_scale.yaml");

fn caller() -> AuthUser {
    AuthUser(SessionClaims {
        sub: "sub-actions".to_string(),
        email: "actions@example.com".to_string(),
        name: String::new(),
        groups: vec![],
        exp: 0,
    })
}

/// A fresh name, so that the shared database holds this test's alone.
fn fresh(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    )
}

/// The example action workflow, saved as `name`.
async fn save_action(state: &AppState, name: &str) {
    save(
        state,
        name,
        &EXAMPLE.replace("name: k8s-scale\n", &format!("name: {name}\n")),
    )
    .await;
}

async fn save(state: &AppState, name: &str, spec: &str) {
    sqlx::query("INSERT INTO workflows (id, name, spec, created_at, updated_at) VALUES ($1, $2, $3, 'now', 'now')")
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(name)
        .bind(spec)
        .execute(&state.write_pool)
        .await
        .unwrap();
}

/// A proposal's headers as a token's client sends them (a bearer
/// credential, no `Sec-Fetch-Site`).
fn headers(key: Option<&str>) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert("authorization", "Bearer dgp_test".parse().unwrap());
    h.insert("content-type", "application/json".parse().unwrap());
    if let Some(key) = key {
        h.insert("idempotency-key", key.parse().unwrap());
    }
    h
}

async fn propose_as(
    state: &AppState,
    who: AuthUser,
    name: &str,
    key: Option<&str>,
    body: Value,
) -> Result<Answer, Answer> {
    propose(
        who,
        State(state.clone()),
        Path(name.to_string()),
        headers(key),
        axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
    )
    .await
}

async fn propose_ok(
    state: &AppState,
    name: &str,
    key: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let (code, Json(v)) = propose_as(state, caller(), name, key, body)
        .await
        .unwrap_or_else(|(c, Json(e))| {
            panic!("refused {c}: {e}");
        });
    (code, v)
}

fn scale(name: &str, replicas: Value) -> Value {
    json!({
        "inputs": { "namespace": "shop", "kind": "Deployment", "name": name, "replicas": replicas },
        "reason": "p99 latency is over its objective",
        "incident": "INC-7",
    })
}

async fn intents_of(state: &AppState, workflow: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM action_intents WHERE workflow_name = $1")
        .bind(workflow)
        .fetch_one(&state.write_pool)
        .await
        .unwrap()
}

async fn events(state: &AppState, run: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT event_type FROM event_outbox WHERE run_id = $1 AND event_type LIKE 'action.%'
          ORDER BY created_at",
    )
    .bind(run)
    .fetch_all(&state.write_pool)
    .await
    .unwrap()
}

/// A proposal records the intent with the plan run it starts, in one
/// write: the run is a compiled `action-plan` run given the intent's id
/// and inputs, recorded as the caller's for this intent, and the intent's
/// `action.proposed` event is written with it.
#[tokio::test]
async fn a_proposal_records_its_intent_with_its_plan_run() {
    let Some(state) = test_state("action-propose").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (code, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    assert_eq!(code, StatusCode::CREATED);
    assert_eq!(v["state"], "proposed");
    assert_eq!(v["class"], "k8s.scale");
    assert_eq!(v["target"], "k8s:shop/Deployment/web");
    assert_eq!(v["inputs"]["replicas"], "6");
    assert_eq!(v["reason"], "p99 latency is over its objective");
    assert_eq!(v["incident"], "INC-7");
    assert_eq!(v["proposed_by"], "actions@example.com");
    assert_eq!(v["workflow"]["name"], wf.as_str());
    assert_eq!(v["workflow"]["version"], 1);
    assert_eq!(v["plan_digest"], Value::Null);
    assert_eq!(v["decision"], Value::Null);
    let id = v["intent_id"].as_str().unwrap().to_string();
    let run = v["plan_run"].as_str().unwrap().to_string();

    let (def, params): (String, String) = sqlx::query_as(
        "SELECT d.name, r.parameters FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
          WHERE r.id = $1",
    )
    .bind(&run)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(def, dagron_core::action::PLAN_DAG);
    let params: BTreeMap<String, String> = serde_json::from_str(&params).unwrap();
    assert_eq!(params["intent_id"], id);
    assert_eq!(params["replicas"], "6");
    let trigger = dagron_core::db::run_trigger(&state.write_pool, &run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        trigger.source.as_deref(),
        Some(format!("action-intent:{id}").as_str())
    );
    assert_eq!(trigger.principal, "user:actions@example.com");
    assert_eq!(events(&state, &run).await, ["action.proposed"]);
    let expires =
        chrono::DateTime::parse_from_rfc3339(v["plan_expires_at"].as_str().unwrap()).unwrap();
    // The time the state is set to.
    let ttl = state.action_plan_ttl_secs as i64;
    let left = expires.with_timezone(&chrono::Utc) - chrono::Utc::now();
    assert!(
        left.num_seconds() > ttl - 60 && left.num_seconds() <= ttl,
        "{left} of {ttl}"
    );
}

/// Under an `Idempotency-Key` a repeat is the first intent (`200`, nothing
/// made), whether an int input is sent as a number or as its text; the key
/// with another request is a `409`, and makes nothing.
#[tokio::test]
async fn a_repeat_under_a_key_is_the_first_intent() {
    let Some(state) = test_state("action-propose-key").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let key = fresh("key");
    let (code, first) = propose_ok(&state, &wf, Some(&key), scale("api", json!(6))).await;
    assert_eq!(code, StatusCode::CREATED);
    let (code, again) = propose_ok(&state, &wf, Some(&key), scale("api", json!("6"))).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(again["intent_id"], first["intent_id"]);
    assert_eq!(intents_of(&state, &wf).await, 1);

    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), scale("api", json!(7)))
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT, "{e}");
    assert!(
        e["error"].as_str().unwrap().contains("different request"),
        "{e}"
    );
    assert_eq!(intents_of(&state, &wf).await, 1);

    // The key is the caller's: another's same key is a request of its own.
    let other = AuthUser(SessionClaims {
        sub: "sub-other".to_string(),
        ..caller().0
    });
    let (code, Json(v)) = propose_as(&state, other, &wf, Some(&key), scale("api", json!(6)))
        .await
        .unwrap();
    assert_eq!(code, StatusCode::CREATED);
    assert_ne!(v["intent_id"], first["intent_id"]);

    // A key used to submit a run is not an intent's.
    let used = fresh("key");
    let held = control::claim_idempotency_key(&state, "sub-actions", &used, "fp").await;
    assert!(matches!(held, Ok(control::Claim::Held(_))));
    let (code, _) = propose_as(&state, caller(), &wf, Some(&used), scale("api", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(intents_of(&state, &wf).await, 2);
}

fn code_of(e: &Value) -> &str {
    e["refusal"]["code"].as_str().unwrap_or_default()
}

/// Each refusal before anything is written: its status and code, and no
/// intent and no claim on the key left behind.
#[tokio::test]
async fn a_proposal_is_refused_before_anything_is_written() {
    let Some(state) = test_state("action-propose-refused").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let refused = |who: AuthUser, name: String, body: Value, key: Option<String>| {
        let state = state.clone();
        async move {
            let (code, Json(e)) = propose_as(&state, who, &name, key.as_deref(), body)
                .await
                .unwrap_err();
            (code, e)
        }
    };

    let (code, e) = refused(caller(), fresh("none"), scale("web", json!(6)), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::NOT_FOUND, "action_unknown"),
        "{e}"
    );

    let plain = fresh("plain");
    save(
        &state,
        &plain,
        &format!("name: {plain}\ntasks:\n  - name: a\n    command: echo a\n"),
    )
    .await;
    let (code, e) = refused(caller(), plain, scale("web", json!(6)), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::NOT_FOUND, "not_an_action"),
        "{e}"
    );

    let key = fresh("key");
    let (code, e) = refused(
        caller(),
        wf.clone(),
        scale("web", json!(201)),
        Some(key.clone()),
    )
    .await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::BAD_REQUEST, "input_invalid"),
        "{e}"
    );
    assert_eq!(e["refusal"]["detail"]["input"], "replicas");
    let (code, e) = refused(
        caller(),
        wf.clone(),
        json!({ "inputs": {}, "reason": "x" }),
        None,
    )
    .await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::BAD_REQUEST, "input_missing"),
        "{e}"
    );
    let mut own = scale("web", json!(6));
    own["inputs"]["intent_id"] = json!("theirs");
    let (code, e) = refused(caller(), wf.clone(), own, None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::BAD_REQUEST, "input_reserved"),
        "{e}"
    );
    let (code, e) = refused(caller(), wf.clone(), json!({ "inputs": {} }), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::BAD_REQUEST, "request_invalid"),
        "{e}"
    );

    let agent = AuthUser(SessionClaims {
        sub: "agent:triage".to_string(),
        email: String::new(),
        ..caller().0
    });
    let (code, e) = refused(agent, wf.clone(), scale("web", json!(6)), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "agent_not_granted"),
        "{e}"
    );

    sqlx::query("UPDATE workflows SET state = 'paused' WHERE name = $1")
        .bind(&wf)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, e) = refused(caller(), wf.clone(), scale("web", json!(6)), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "action_not_active"),
        "{e}"
    );
    sqlx::query("UPDATE workflows SET state = 'active', spec = $2 WHERE name = $1")
        .bind(&wf)
        .bind(
            EXAMPLE
                .replace("name: k8s-scale\n", &format!("name: {wf}\n"))
                .replace("min_replicas: 1", "min_replicas: 0\n      max_pods: 3"),
        )
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, e) = refused(caller(), wf.clone(), scale("web", json!(6)), None).await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "action_invalid"),
        "{e}"
    );

    assert_eq!(intents_of(&state, &wf).await, 0);
    // The key refused with the input was given back: no claim is left.
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM run_idempotency WHERE idempotency_key = $1")
            .bind(&key)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(left, 0);
}

/// A directory of a test's own, removed when the test ends, passed or not.
struct TempDir(std::path::PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A state with an artifact store of its own, in a fresh directory.
fn with_store(state: &AppState) -> (AppState, TempDir) {
    let dir = std::env::temp_dir().join(fresh("actions-store"));
    std::fs::create_dir_all(&dir).unwrap();
    let mut state = state.clone();
    state.artifact_store = Some(Arc::new(dagron_artifact::LocalFsStore::new(&dir)));
    (state, TempDir(dir))
}

fn at(run: &str, task: &str, name: &str) -> ArtifactKey {
    ArtifactKey::new(run.to_string(), task.to_string(), name.to_string())
}

/// Bytes put in the store behind the API's back: recorded nowhere, as a
/// write to the store itself would be.
async fn put(state: &AppState, run: &str, task: &str, name: &str, bytes: &[u8]) {
    state
        .artifact_store
        .as_deref()
        .unwrap()
        .put(&at(run, task, name), bytes)
        .await
        .unwrap();
}

/// A plan as the plan task writes it through its door: `plan/plan.json`
/// recorded with its digest, and the step's `plan/plan.sha256` beside it.
async fn put_plan(state: &AppState, run: &str, bytes: &[u8]) {
    let line = format!(
        "{}  plan/plan.json\n",
        dagron_crypto::bundle::sha256_hex(bytes)
    );
    put_plan_with(state, run, bytes, line.as_bytes()).await;
}

async fn put_plan_with(state: &AppState, run: &str, bytes: &[u8], line: &[u8]) {
    let put = crate::routes::artifact_index::put_recorded;
    put(state, &at(run, "plan", "plan.json"), bytes)
        .await
        .unwrap();
    put(state, &at(run, "plan", "plan.sha256"), line)
        .await
        .unwrap();
}

async fn end_run(state: &AppState, run: &str, status: &str) {
    end_run_ago(state, run, status, 0).await;
}

/// The run ended `secs` ago.
async fn end_run_ago(state: &AppState, run: &str, status: &str, secs: i64) {
    let at = chrono::Utc::now() - chrono::TimeDelta::seconds(secs);
    sqlx::query("UPDATE workflow_runs SET status = $2, finished_at = $3 WHERE id = $1")
        .bind(run)
        .bind(status)
        .bind(at.to_rfc3339())
        .execute(&state.write_pool)
        .await
        .unwrap();
    // A run that succeeded had its plan task succeed. One row a statement:
    // the live tests share a database.
    if status == "succeeded" {
        set_task(state, run, "plan", "succeeded").await;
    }
}

async fn set_task(state: &AppState, run: &str, task: &str, status: &str) {
    sqlx::query("UPDATE task_runs SET status = $3 WHERE run_id = $1 AND name = $2")
        .bind(run)
        .bind(task)
        .bind(status)
        .execute(&state.write_pool)
        .await
        .unwrap();
}

/// Past the read grace.
const LONG_AGO: i64 = intents::PLAN_READ_GRACE_SECS + 60;

/// The intent `id` as the sweeper leaves it: swept once (as a pass sweeps
/// it), then read.
async fn read(state: &AppState, id: &str) -> Value {
    read_as(state, caller(), id).await
}

/// [`read`], the read by `who`.
async fn read_as(state: &AppState, who: AuthUser, id: &str) -> Value {
    sweep_one(state, id).await;
    look_as(state, who, id).await
}

/// The intent `id` swept once, as a pass sweeps it.
async fn sweep_one(state: &AppState, id: &str) -> sweep::Settled {
    sweep::settle_intent(state, id).await.unwrap()
}

/// The intent `id` read, as it is: `GET` alone, which settles nothing.
async fn look(state: &AppState, id: &str) -> Value {
    look_as(state, caller(), id).await
}

async fn look_as(state: &AppState, who: AuthUser, id: &str) -> Value {
    let Json(v) = get_intent(who, State(state.clone()), Path(id.to_string()))
        .await
        .unwrap();
    v
}

fn by_token() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert("authorization", "Bearer dgp_test".parse().unwrap());
    h
}

fn plan_doc(v: &Value) -> Vec<u8> {
    plan_doc_changing(v, 6)
}

fn plan_doc_changing(v: &Value, replicas: u32) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": intents::PLAN_SCHEMA,
        "class": v["class"],
        "target": v["target"],
        "intent": v["intent_id"],
        "inputs": v["inputs"],
        "change": { "replicas": replicas },
        "exceeds": ["max_delta_ratio"],
        "planned_at": "2026-12-12T00:00:00Z",
    }))
    .unwrap()
}

/// A plan run that succeeded with a plan of the intent's own: the intent
/// takes the plan's digest and the decision (until the policy is built,
/// `approve`, with the action's approvers and timeout), writes
/// `action.planned` and `action.decided`, and is read so thereafter
/// without settling again.
#[tokio::test]
async fn an_intent_takes_its_own_plan_and_is_decided() {
    let Some(state) = test_state("action-settle").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let id = v["intent_id"].as_str().unwrap();
    let run = v["plan_run"].as_str().unwrap();
    let plan = plan_doc(&v);
    put_plan(&state, run, &plan).await;
    end_run(&state, run, "succeeded").await;

    let got = read(&state, id).await;
    assert_eq!(got["state"], "awaiting_execute", "{got}");
    let digest = dagron_crypto::bundle::sha256_hex(&plan);
    assert_eq!(got["plan_digest"], digest.as_str());
    let d = &got["decision"];
    assert_eq!(d["decision"], "approve");
    assert_eq!(d["plan_digest"], digest.as_str());
    assert_eq!(d["approvers"], json!(["group:sre-oncall"]));
    assert_eq!(d["approval_timeout_secs"], 900);
    assert_eq!(d["policy"], "interim-1");
    assert_eq!(
        d["reasons"][1],
        json!({ "code": "limit_exceeded", "limit": "max_delta_ratio" })
    );
    assert_eq!(
        events(&state, run).await,
        ["action.proposed", "action.planned", "action.decided"],
        "in the order they happened, by `created_at` alone"
    );

    // Settled once: read again, nothing more is written, and a plan put
    // since is not taken.
    put(&state, run, "plan", "plan.json", b"{}").await;
    let again = read(&state, id).await;
    assert_eq!(again["plan_digest"], digest.as_str());
    assert_eq!(events(&state, run).await.len(), 3);
    // The plan decided on is kept with the decision, whatever becomes of
    // the artifact.
    let (kept_digest, kept) = dagron_core::db::action_decision_plan(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept_digest, digest);
    assert_eq!(kept.unwrap().as_bytes(), plan.as_slice());
    let row = dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap();
    // A second settling, on the run's end as it is now (so the finish fence
    // lets it through): the intent is settled already, and nothing is
    // written.
    let late = PlanSettled::Refused(Refusal::new(refusal::PLAN_FAILED, "late"));
    let (status, finished) = observed(&state, run).await;
    assert!(dagron_core::db::settle_plan(
        &state.write_pool,
        &row,
        Some((status.as_str(), finished.as_deref())),
        &late,
        "sub-actions"
    )
    .await
    .unwrap()
    .is_none());
    assert_eq!(read(&state, id).await["state"], "awaiting_execute");
    assert_eq!(events(&state, run).await.len(), 3);
}

fn refusal_of(v: &Value) -> String {
    v["refusal"]["code"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

/// Each way a plan run's end is refused at once: a plan not the intent's,
/// a plan put in place of the one its task wrote, a plan the step's own
/// digest disowns, a failed precondition, a cancelled run, a plan too large.
#[tokio::test]
async fn an_intent_is_refused_a_plan_it_cannot_take() {
    let Some(state) = test_state("action-settle-refused").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let fresh_intent = |name: &'static str| {
        let state = state.clone();
        let wf = wf.clone();
        async move { propose_ok(&state, &wf, None, scale(name, json!(6))).await.1 }
    };

    // Another intent's plan.
    let v = fresh_intent("a").await;
    let run = v["plan_run"].as_str().unwrap();
    let mut other = v.clone();
    other["intent_id"] = json!("someone-else");
    put_plan(&state, run, &plan_doc(&other)).await;
    end_run(&state, run, "succeeded").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "plan_mismatch"),
        "{got}"
    );
    assert_eq!(
        events(&state, run).await,
        ["action.proposed", "action.refused"]
    );
    assert_eq!(got["decision"], Value::Null);

    // Another input's plan.
    let v = fresh_intent("b").await;
    let run = v["plan_run"].as_str().unwrap();
    let mut other = v.clone();
    other["inputs"]["replicas"] = json!("7");
    put_plan(&state, run, &plan_doc(&other)).await;
    end_run(&state, run, "succeeded").await;
    assert_eq!(
        refusal_of(&read(&state, v["intent_id"].as_str().unwrap()).await),
        "plan_mismatch"
    );

    // A plan of this intent, with another change, put in the store in place
    // of the one its task wrote: the index's digest of what was written is
    // not its.
    let v = fresh_intent("swap").await;
    let run = v["plan_run"].as_str().unwrap();
    put_plan(&state, run, &plan_doc(&v)).await;
    put(&state, run, "plan", "plan.json", &plan_doc_changing(&v, 0)).await;
    end_run(&state, run, "succeeded").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(refusal_of(&got), "plan_mismatch", "{got}");
    assert!(got["refusal"]["message"]
        .as_str()
        .unwrap()
        .contains("recorded as it was written"));

    // The step's own digest is another plan's.
    let v = fresh_intent("witness").await;
    let run = v["plan_run"].as_str().unwrap();
    let line = format!("{}  plan/plan.json\n", "0".repeat(64));
    put_plan_with(&state, run, &plan_doc(&v), line.as_bytes()).await;
    end_run(&state, run, "succeeded").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(refusal_of(&got), "plan_mismatch", "{got}");
    assert!(got["refusal"]["message"]
        .as_str()
        .unwrap()
        .contains("the step recorded"));

    // A precondition failed: its task failed, and its answers name it.
    let v = fresh_intent("d").await;
    let run = v["plan_run"].as_str().unwrap();
    let checks = json!({ "passed": false, "checks": [{ "name": "not_paused", "ok": false, "detail": "paused" }] });
    put(
        &state,
        run,
        "preconditions",
        "checks.json",
        checks.to_string().as_bytes(),
    )
    .await;
    fail_task(&state, run, "preconditions").await;
    end_run(&state, run, "failed").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(refusal_of(&got), "precondition_failed");
    assert_eq!(got["refusal"]["detail"]["precondition"], "not_paused");

    // Cancelled, with no precondition's answers to wait for: at once.
    let v = fresh_intent("e").await;
    let run = v["plan_run"].as_str().unwrap();
    end_run(&state, run, "cancelled").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(refusal_of(&got), "plan_failed");
    assert_eq!(got["refusal"]["detail"]["run_status"], "cancelled");

    // A plan too large to be one.
    let v = fresh_intent("g").await;
    let run = v["plan_run"].as_str().unwrap();
    put(
        &state,
        run,
        "plan",
        "plan.json",
        &vec![b' '; intents::PLAN_MAX_BYTES + 1],
    )
    .await;
    end_run(&state, run, "succeeded").await;
    assert_eq!(
        refusal_of(&read(&state, v["intent_id"].as_str().unwrap()).await),
        "plan_unreadable"
    );

    assert_eq!(intents_of(&state, &wf).await, 7);
}

async fn fail_task(state: &AppState, run: &str, task: &str) {
    sqlx::query("UPDATE task_runs SET status = 'failed' WHERE run_id = $1 AND name = $2")
        .bind(run)
        .bind(task)
        .execute(&state.write_pool)
        .await
        .unwrap();
}

/// What is not there yet is waited for: within the read grace after the
/// run ended the intent stays `proposed` and writes nothing, and past it
/// is refused. A plan, the step's digest of it, its record in the index,
/// a failed precondition's answers; and a store this replica does not
/// have, which is waited for until the plan's time.
#[tokio::test]
async fn what_is_not_there_yet_is_waited_for_then_refused() {
    let Some(base) = test_state("action-settle-grace").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let fresh_intent = |name: &'static str| {
        let state = state.clone();
        let wf = wf.clone();
        async move { propose_ok(&state, &wf, None, scale(name, json!(6))).await.1 }
    };
    // `reader` reads it within the grace and past it.
    let waited = |reader: AppState, v: Value, status: &'static str, code: &'static str| async move {
        let (id, run) = (
            v["intent_id"].as_str().unwrap(),
            v["plan_run"].as_str().unwrap(),
        );
        end_run(&reader, run, status).await;
        let got = read(&reader, id).await;
        assert_eq!(got["state"], "proposed", "{code}: {got}");
        assert_eq!(events(&reader, run).await, ["action.proposed"], "{code}");
        end_run_ago(&reader, run, status, LONG_AGO).await;
        let got = read(&reader, id).await;
        assert_eq!(
            (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
            ("refused", code),
            "{got}"
        );
    };

    // No plan.
    waited(
        state.clone(),
        fresh_intent("a").await,
        "succeeded",
        "plan_missing",
    )
    .await;

    // A replica with no artifact store: never refused for its own want; it
    // waits past the grace too, and only the plan's time ends it.
    let v = fresh_intent("b").await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    end_run_ago(&base, run, "succeeded", LONG_AGO).await;
    let got = read(&base, id).await;
    assert_eq!(got["state"], "proposed", "{got}");
    assert_eq!(events(&base, run).await, ["action.proposed"]);
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(id)
        .bind((chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339())
        .execute(&base.write_pool)
        .await
        .unwrap();
    let got = read(&base, id).await;
    assert_eq!(refusal_of(&got), "plan_expired", "{got}");

    // A plan with no record of what was written (put behind the API).
    let v = fresh_intent("c").await;
    let run = v["plan_run"].as_str().unwrap().to_string();
    put(&state, &run, "plan", "plan.json", &plan_doc(&v)).await;
    waited(state.clone(), v, "succeeded", "plan_mismatch").await;

    // A plan without the step's digest beside it.
    let v = fresh_intent("d").await;
    let run = v["plan_run"].as_str().unwrap().to_string();
    let plan = plan_doc(&v);
    crate::routes::artifact_index::put_recorded(&state, &at(&run, "plan", "plan.json"), &plan)
        .await
        .unwrap();
    waited(state.clone(), v, "succeeded", "plan_missing").await;

    // A failed precondition task whose answers are not there: past the
    // grace, refused for the run's failure, naming no precondition.
    let v = fresh_intent("e").await;
    fail_task(&state, v["plan_run"].as_str().unwrap(), "preconditions").await;
    waited(state.clone(), v, "failed", "plan_failed").await;
}

/// `GET` is a pure read for every caller: its proposer, an admin, a viewer,
/// an agent, from anywhere, settle nothing, even an intent whose plan run
/// ended and whose plan's time passed; the sweeper settles it.
#[tokio::test]
async fn a_read_settles_nothing_whoever_reads() {
    let Some(state) = test_state("action-settle-viewer").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    let (_, expiring) = propose_ok(&state, &wf, None, scale("api", json!(6))).await;
    let expiring_id = expiring["intent_id"].as_str().unwrap();
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(expiring_id)
        .bind(intents::stamp(
            chrono::Utc::now() - chrono::TimeDelta::seconds(5),
        ))
        .execute(&state.write_pool)
        .await
        .unwrap();
    let row_of = |id: &str| {
        let state = state.clone();
        let id = id.to_string();
        async move {
            dagron_core::db::action_intent(&state.write_pool, &id)
                .await
                .unwrap()
                .unwrap()
        }
    };
    let before = (row_of(id).await, row_of(expiring_id).await);

    let viewer = AuthUser(SessionClaims {
        groups: vec!["viewer".to_string()],
        ..caller().0
    });
    let agent = AuthUser(SessionClaims {
        sub: "agent:triage".to_string(),
        email: String::new(),
        ..caller().0
    });
    let admin = admin_named("settle-admin");
    // Its readers (the proposer, as a viewer too, and an admin) and an agent
    // that is none of them (answered as for one not there): none settles it.
    for who in [caller(), admin, viewer] {
        for intent in [id, expiring_id] {
            let got = look_as(&state, AuthUser(who.0.clone()), intent).await;
            assert_eq!(got["state"], "proposed", "{got}");
        }
    }
    for intent in [id, expiring_id] {
        let e = get_intent(
            AuthUser(agent.0.clone()),
            State(state.clone()),
            Path(intent.to_string()),
        )
        .await
        .map_err(|(c, Json(e))| (c, e))
        .unwrap_err();
        assert_eq!(refused_code(&e), (StatusCode::NOT_FOUND, "intent_unknown"));
    }
    assert_eq!((row_of(id).await, row_of(expiring_id).await), before);
    assert_eq!(events(&state, run).await, ["action.proposed"]);
    let expiring_run = expiring["plan_run"].as_str().unwrap();
    assert_eq!(events(&state, expiring_run).await, ["action.proposed"]);
    assert!(!cancelled(&state, expiring_run).await);

    assert_eq!(read(&state, id).await["state"], "awaiting_execute");
    assert_eq!(refusal_of(&read(&state, expiring_id).await), "plan_expired");
}

/// No person or token writes a compiled action run's artifacts through the
/// API: `PUT`, `DELETE`, a direct upload begun or completed are refused,
/// and the plan its task wrote stays. Another run's are written as before.
#[tokio::test]
async fn a_plan_run_s_artifacts_are_its_tasks_alone() {
    use crate::routes::artifact_index::{
        artifact_complete, artifact_upload, delete_artifact, Keep,
    };

    let Some(state) = test_state("action-plan-writes").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let run = v["plan_run"].as_str().unwrap().to_string();
    let plan = plan_doc(&v);
    put_plan(&state, &run, &plan).await;
    let path = || Path((run.clone(), "plan".to_string(), "plan.json".to_string()));

    let (code, why) = crate::routes::artifacts::put_artifact(
        caller(),
        State(state.clone()),
        path(),
        axum::extract::Query(Keep::default()),
        axum::body::Body::from("{}"),
    )
    .await
    .unwrap_err();
    assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
    assert!(why.contains("its own tasks alone"), "{why}");
    let (code, _) = delete_artifact(caller(), State(state.clone()), path())
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::FORBIDDEN);
    let (code, _) = artifact_upload(caller(), State(state.clone()), path())
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::FORBIDDEN);
    let (code, _) = artifact_complete(
        caller(),
        State(state.clone()),
        path(),
        axum::extract::Query(Keep::default()),
    )
    .await
    .unwrap_err();
    assert_eq!(code, StatusCode::FORBIDDEN);
    let kept = state
        .artifact_store
        .as_deref()
        .unwrap()
        .get(&at(&run, "plan", "plan.json"))
        .await
        .unwrap();
    assert_eq!(kept, plan);

    // A run of an ordinary workflow is written as it always was.
    let yaml = format!(
        "name: {}\ntasks:\n  - name: a\n    command: [\"echo\", \"a\"]\n",
        fresh("plain")
    );
    let dag = dagron_core::dag::DagGraph::from_yaml(&yaml).unwrap();
    let other = dagron_core::db::create_run(&state.write_pool, &dag, &yaml)
        .await
        .unwrap();
    let (code, _) = crate::routes::artifacts::put_artifact(
        caller(),
        State(state.clone()),
        Path((other, "a".to_string(), "out.txt".to_string())),
        axum::extract::Query(Keep::default()),
        axum::body::Body::from("x"),
    )
    .await
    .unwrap();
    assert_eq!(code, StatusCode::CREATED);
}

/// The routes are where the API reference says, in the router this
/// build serves: each asks for a session before anything else, and a
/// workflow named `intents` is the one name the propose route cannot take.
#[tokio::test]
async fn the_routes_are_served() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let Some(state) = test_state("action-routes").await else {
        return;
    };
    let app = crate::build_app(state, "").unwrap();
    let call = |method: &str, path: &str| {
        Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap()
    };
    for (method, path) in [
        ("POST", "/api/actions/k8s-scale/propose"),
        ("GET", "/api/actions/intents/some-intent"),
        ("POST", "/api/actions/intents/some-intent/withdraw"),
    ] {
        let r = app.clone().oneshot(call(method, path)).await.unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{method} {path}");
        // Every answer of these routes, a refusal too, is never cached.
        assert_eq!(
            r.headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "{method} {path}"
        );
    }
    let r = app
        .clone()
        .oneshot(call("POST", "/api/actions/intents/propose"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    // A body past the limit is refused by its layer, before any handler:
    // `413`, never cached either.
    let big = crate::CORE_BODY_LIMIT + 1;
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/actions/k8s-scale/propose")
                .header("content-type", "application/json")
                .header("content-length", big.to_string())
                .body(Body::from(vec![b' '; big]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        r.headers()
            .get(axum::http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
}

/// Only a run the model calls ended settles an intent: a status it does
/// not know, or one still going, is read again later, never refused.
#[test]
fn only_an_ended_plan_run_settles_its_intent() {
    assert_eq!(intents::run_ended("succeeded"), Some(true));
    assert_eq!(intents::run_ended("failed"), Some(false));
    assert_eq!(intents::run_ended("cancelled"), Some(false));
    for going in [
        "pending",
        "running",
        "queued",
        "paused",
        "timed_out",
        "",
        "Succeeded",
    ] {
        assert_eq!(intents::run_ended(going), None, "{going:?}");
    }
}

/// A proposal is JSON sent as JSON; anything else is refused in the
/// refusal's shape, not read.
#[test]
fn a_proposal_is_json_sent_as_json() {
    let with = |kind: Option<&str>| {
        let mut h = HeaderMap::new();
        if let Some(kind) = kind {
            h.insert("content-type", kind.parse().unwrap());
        }
        h
    };
    let ok = br#"{"reason":"r"}"#;
    for kind in [
        "application/json",
        "application/json; charset=utf-8",
        "Application/JSON",
        "application/merge-patch+json",
    ] {
        assert!(json_body(&with(Some(kind)), ok).is_ok(), "{kind}");
    }
    for kind in [
        None,
        Some("text/plain"),
        Some("application/x-www-form-urlencoded"),
        Some("application/jsonp"),
    ] {
        let r = json_body(&with(kind), ok).unwrap_err();
        assert_eq!(r.code, refusal::REQUEST_INVALID, "{kind:?}");
    }
    let r = json_body(&with(Some("application/json")), b"reason=r").unwrap_err();
    assert_eq!(r.code, refusal::REQUEST_INVALID);
}

/// A claim on the caller's key, made before a refusal, is given back: the
/// key is free again, and no intent was made.
#[tokio::test]
async fn a_proposal_refused_after_its_claim_gives_the_key_back() {
    let Some(state) = test_state("action-propose-release").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    // One run in flight at least (this one), and a cap of one: the next is
    // refused as it is built, after its key was claimed.
    propose_ok(&state, &wf, None, scale("first", json!(6))).await;
    let capped = AppState {
        inflight: dagron_core::inflight::Caps { runs: 1, tasks: 0 },
        ..state.clone()
    };
    let key = fresh("key");
    let (code, Json(e)) = propose_as(
        &capped,
        caller(),
        &wf,
        Some(&key),
        scale("second", json!(6)),
    )
    .await
    .unwrap_err();
    assert_eq!(code, StatusCode::TOO_MANY_REQUESTS, "{e}");
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM run_idempotency WHERE idempotency_key = $1")
            .bind(&key)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(left, 0, "the claim is given back");
    assert_eq!(intents_of(&state, &wf).await, 1);
    // The key is free: the same request without the cap makes the intent.
    let (code, _) = propose_ok(&state, &wf, Some(&key), scale("second", json!(6))).await;
    assert_eq!(code, StatusCode::CREATED);
}

/// A stored field that is not JSON is a corrupt record: a 500, not `null`
/// (but the inputs, which are shown `null` where they do not read as the
/// settling reads them: `an_intent_refused_for_its_corrupt_inputs_is_still_read`).
/// And inputs stored as something else than a map of text (`[]`) are shown
/// as `null`, a valid map as it is.
#[tokio::test]
async fn a_corrupt_intent_is_an_error_not_a_null() {
    let Some(state) = test_state("action-corrupt").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let id = v["intent_id"].as_str().unwrap();
    assert_eq!(read(&state, id).await["inputs"]["namespace"], "shop");
    sqlx::query("UPDATE action_intents SET inputs = '[]' WHERE id = $1")
        .bind(id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(read(&state, id).await["inputs"], Value::Null);
    sqlx::query("UPDATE action_intents SET refusal = 'not json' WHERE id = $1")
        .bind(id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, _) = get_intent(caller(), State(state.clone()), Path(id.to_string()))
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR);
}

/// Through the router, with real tokens: an agent's token is refused a
/// proposal with the action routes' own refusal (the agent gate answers
/// first, in that shape), and reads an intent only as one of its readers
/// (it is none here: `404`, as for one not there); a body not sent as JSON
/// is refused in the same shape.
#[tokio::test]
async fn an_agent_s_token_reads_intents_and_proposes_none() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use crate::auth::SessionAuth;
    use crate::routes::tokens::{create_token, CreateToken};

    let Some(state) = test_state("action-agent").await else {
        return;
    };
    let id = uuid::Uuid::new_v4().to_string();
    let email = format!("{id}@example.com");
    sqlx::query("INSERT INTO users (id, email, name, pw_hash, groups, created_at) VALUES ($1, $2, 'Owner', 'x', '[]', $3)")
        .bind(&id)
        .bind(&email)
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&state.write_pool)
        .await
        .unwrap();
    let owner = SessionClaims {
        sub: id,
        email,
        name: "Owner".into(),
        groups: vec![],
        exp: 0,
    };
    let mint = |agent: Option<String>| {
        let (state, owner) = (state.clone(), owner.clone());
        async move {
            let body = CreateToken {
                name: "t".into(),
                expires_in_days: Some(1),
                agent,
            };
            let (_, Json(t)) = create_token(SessionAuth(owner), State(state), Json(body))
                .await
                .unwrap();
            t.token
        }
    };
    let agent_token = mint(Some(format!(
        "triage-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    )))
    .await;
    let own_token = mint(None).await;

    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let intent = v["intent_id"].as_str().unwrap().to_string();

    let app = crate::build_app(state.clone(), "").unwrap();
    let call = |method: &str, path: &str, token: &str, kind: &str, body: Vec<u8>| {
        Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", kind)
            .body(Body::from(body))
            .unwrap()
    };
    let read = |r: axum::response::Response| async move {
        let status = r.status();
        let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
        (
            status,
            serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
        )
    };
    let proposal = serde_json::to_vec(&scale("web", json!(6))).unwrap();

    let (status, body) = read(
        app.clone()
            .oneshot(call(
                "POST",
                &format!("/api/actions/{wf}/propose"),
                &agent_token,
                "application/json",
                proposal.clone(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["refusal"]["code"], "agent_not_granted", "{body}");

    let (status, body) = read(
        app.clone()
            .oneshot(call(
                "GET",
                &format!("/api/actions/intents/{intent}"),
                &agent_token,
                "application/json",
                vec![],
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["refusal"]["code"], "intent_unknown", "{body}");

    let (status, body) = read(
        app.clone()
            .oneshot(call(
                "POST",
                &format!("/api/actions/{wf}/propose"),
                &own_token,
                "text/plain",
                proposal,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["refusal"]["code"], "request_invalid", "{body}");

    // A viewer's token proposes nothing: the read-only middleware refuses
    // it, as it refuses a viewer's `POST /api/runs`.
    let viewer_id = uuid::Uuid::new_v4().to_string();
    let viewer_email = format!("{viewer_id}@example.com");
    sqlx::query("INSERT INTO users (id, email, name, pw_hash, groups, created_at) VALUES ($1, $2, 'Viewer', 'x', '[\"viewer\"]', $3)")
        .bind(&viewer_id)
        .bind(&viewer_email)
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&state.write_pool)
        .await
        .unwrap();
    let viewer = SessionClaims {
        sub: viewer_id,
        email: viewer_email,
        name: "Viewer".into(),
        groups: vec!["viewer".into()],
        exp: 0,
    };
    let body = CreateToken {
        name: "v".into(),
        expires_in_days: Some(1),
        agent: None,
    };
    let (_, Json(t)) = create_token(SessionAuth(viewer), State(state.clone()), Json(body))
        .await
        .unwrap();
    let proposal = serde_json::to_vec(&scale("web", json!(6))).unwrap();
    let (status, body) = read(
        app.clone()
            .oneshot(call(
                "POST",
                &format!("/api/actions/{wf}/propose"),
                &t.token,
                "application/json",
                proposal,
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["refusal"]["code"], "read_only", "{body}");
    assert_eq!(intents_of(&state, &wf).await, 1);
}

/// The plan is its plan task's: a run that succeeded with that task not
/// succeeding left no plan of its own, whatever its artifacts hold. And a
/// run put back to run since it was read is not settled on what its
/// earlier end left.
#[tokio::test]
async fn a_plan_is_its_plan_task_s_and_of_the_run_as_it_ends() {
    let Some(state) = test_state("action-settle-producer").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;

    let (_, v) = propose_ok(&state, &wf, None, scale("skipped", json!(6))).await;
    let run = v["plan_run"].as_str().unwrap();
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    set_task(&state, run, "plan", "skipped").await;
    let got = read(&state, v["intent_id"].as_str().unwrap()).await;
    assert_eq!(refusal_of(&got), "plan_missing", "{got}");
    assert_eq!(got["refusal"]["detail"]["plan_task"], "skipped");

    // Read as succeeded; running again by the time the settling writes.
    let (_, v) = propose_ok(&state, &wf, None, scale("reopened", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    let row = dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap();
    let late = PlanSettled::Refused(Refusal::new(refusal::PLAN_FAILED, "on an end since undone"));
    assert!(dagron_core::db::settle_plan(
        &state.write_pool,
        &row,
        Some(("succeeded", None)),
        &late,
        "sub-actions"
    )
    .await
    .unwrap()
    .is_none());
    assert!(
        dagron_core::db::settle_plan(&state.write_pool, &row, None, &late, "sub-actions")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(read(&state, id).await["state"], "proposed");
    assert_eq!(events(&state, run).await, ["action.proposed"]);
}

/// A retry under the key of a proposal that was made gets its intent back
/// before the workflow is read: after the workflow was paused, and with an
/// int input as its text. The key with another request is still a `409`.
#[tokio::test]
async fn a_made_proposal_is_recovered_whatever_became_of_its_workflow() {
    let Some(state) = test_state("action-propose-recover").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let key = fresh("key");
    let (_, first) = propose_ok(&state, &wf, Some(&key), scale("web", json!(6))).await;
    sqlx::query("UPDATE workflows SET state = 'paused' WHERE name = $1")
        .bind(&wf)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, again) = propose_ok(&state, &wf, Some(&key), scale("web", json!("6"))).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(again["intent_id"], first["intent_id"]);

    let mut other = scale("web", json!(6));
    other["reason"] = json!("another reason");
    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), other)
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT, "{e}");
    assert!(
        e["error"].as_str().unwrap().contains("different request"),
        "{e}"
    );
    // Without the key, the paused workflow is refused as before.
    let (code, Json(e)) = propose_as(&state, caller(), &wf, None, scale("web", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "action_not_active")
    );
    assert_eq!(intents_of(&state, &wf).await, 1);
}

/// Who may propose is read strictly, and admits as it says.
#[test]
fn who_may_propose_is_off_unless_set() {
    use crate::auth::ActionProposers;
    // Read from the environment: absent alone is unset; a value that is not
    // Unicode is an error that names the variable, never a default.
    let read = |r| crate::auth::env_setting_from("DAGRON_ACTIONS_PROPOSE", r);
    assert_eq!(read(Err(std::env::VarError::NotPresent)).unwrap(), None);
    assert_eq!(read(Ok(" ".into())).unwrap().as_deref(), Some(" "));
    let bad = read(Err(std::env::VarError::NotUnicode(
        std::ffi::OsString::new(),
    )))
    .unwrap_err();
    assert!(bad.to_string().contains("DAGRON_ACTIONS_PROPOSE"), "{bad}");
    let p = |a: Option<&str>, b: Option<&str>| ActionProposers::from_values(a, b).unwrap();
    assert_eq!(p(None, None), ActionProposers::Off);
    assert_eq!(p(Some("off"), Some("sre")), ActionProposers::Off);
    // On with no proposers set (unset or blank) is closed, and an error:
    // open to all is said, `*`.
    for unset in [None, Some(""), Some("  ")] {
        let e = ActionProposers::from_values(Some(" ON "), unset).unwrap_err();
        assert!(e.to_string().contains("DAGRON_ACTIONS_PROPOSERS"), "{e}");
    }
    assert_eq!(p(Some("on"), Some(" * ")), ActionProposers::AnyNonViewer);
    assert_eq!(p(Some("off"), Some("*")), ActionProposers::Off);
    // A list that names no group, or `*` among groups, is a mistake,
    // whether proposing is on.
    for on in ["on", "off"] {
        for bad in [" , ", ",", "*, sre", "sre,*"] {
            assert!(
                ActionProposers::from_values(Some(on), Some(bad)).is_err(),
                "{on} {bad}"
            );
        }
    }
    assert_eq!(
        p(Some("1"), Some("sre, platform")),
        ActionProposers::Groups(vec!["sre".into(), "platform".into()])
    );
    for bad in ["yes", "enabled", "2"] {
        assert!(
            ActionProposers::from_values(Some(bad), None).is_err(),
            "{bad}"
        );
    }

    let who = |groups: &[&str], sub: &str| SessionClaims {
        sub: sub.to_string(),
        email: String::new(),
        name: String::new(),
        groups: groups.iter().map(|g| g.to_string()).collect(),
        exp: 0,
    };
    let operator = who(&[], "u");
    let sre = who(&["sre"], "u");
    let viewer = who(&["viewer", "sre"], "u");
    let agent = who(&["sre"], "agent:fixer");
    assert_eq!(
        ActionProposers::Off.admits(&operator),
        Err(refusal::ACTIONS_DISABLED)
    );
    assert_eq!(ActionProposers::AnyNonViewer.admits(&operator), Ok(()));
    let groups = ActionProposers::Groups(vec!["sre".into()]);
    assert_eq!(groups.admits(&operator), Err(refusal::PROPOSER_NOT_ALLOWED));
    assert_eq!(groups.admits(&sre), Ok(()));
    for never in [&viewer, &agent] {
        assert_eq!(groups.admits(never), Err(refusal::PROPOSER_NOT_ALLOWED));
        assert_eq!(
            ActionProposers::AnyNonViewer.admits(never),
            Err(refusal::PROPOSER_NOT_ALLOWED)
        );
    }
}

/// Off (the default), a proposal is refused before anything is read or
/// written; on for groups, only their members propose. An intent made
/// while it was on is still settled by a read after it is turned off.
#[tokio::test]
async fn proposing_is_off_unless_it_is_turned_on() {
    let Some(on) = test_state("action-proposers").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&on, &wf).await;
    let off = AppState {
        action_proposers: crate::auth::ActionProposers::Off,
        ..on.clone()
    };
    let (code, Json(e)) = propose_as(&off, caller(), &wf, None, scale("web", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "actions_disabled"),
        "{e}"
    );

    let sre_only = AppState {
        action_proposers: crate::auth::ActionProposers::Groups(vec!["sre".into()]),
        ..on.clone()
    };
    let (code, Json(e)) = propose_as(&sre_only, caller(), &wf, None, scale("web", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "proposer_not_allowed"),
        "{e}"
    );
    assert_eq!(intents_of(&on, &wf).await, 0);
    let sre = AuthUser(SessionClaims {
        groups: vec!["sre".into()],
        ..caller().0
    });
    let (code, Json(v)) = propose_as(&sre_only, sre, &wf, None, scale("web", json!(6)))
        .await
        .unwrap();
    assert_eq!(code, StatusCode::CREATED);

    // Proposing turned off since: the intent is settled all the same, by
    // what its plan run left.
    let (on, _dir) = with_store(&on);
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&on, run, &plan_doc(&v)).await;
    end_run(&on, run, "succeeded").await;
    let off = AppState {
        action_proposers: crate::auth::ActionProposers::Off,
        ..on.clone()
    };
    // A read, proposing off: shown as it is, nothing written.
    assert_eq!(
        look_as(&off, caller_named(&fresh("other")), id).await["state"],
        "proposed"
    );
    assert_eq!(events(&on, run).await, ["action.proposed"]);
    // The sweeper settles it all the same.
    assert_eq!(read(&off, id).await["state"], "awaiting_execute");

    // A retry under a key that made an intent is answered with it, proposing
    // turned off since or not (and still only for the same request); a new
    // key is a new proposal, and refused.
    let key = fresh("key");
    let (_, made) = propose_ok(&on, &wf, Some(&key), scale("keyed", json!(6))).await;
    let (code, Json(again)) = propose_as(&off, caller(), &wf, Some(&key), scale("keyed", json!(6)))
        .await
        .unwrap();
    assert_eq!(
        (code, &again["intent_id"]),
        (StatusCode::OK, &made["intent_id"])
    );
    let (code, Json(e)) = propose_as(&off, caller(), &wf, Some(&key), scale("keyed", json!(7)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "idempotency_key_conflict"),
        "{e}"
    );
    let (code, Json(e)) = propose_as(
        &off,
        caller(),
        &wf,
        Some(&fresh("key")),
        scale("other", json!(6)),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "actions_disabled"),
        "{e}"
    );
    // A key that made nothing defers nothing: the refusal of admission
    // comes first, before the body or the key's form is read.
    for (key, body) in [
        (fresh("key"), json!("not a proposal")),
        (" ".to_string(), scale("other", json!(6))),
    ] {
        let (code, Json(e)) = propose_as(&off, caller(), &wf, Some(&key), body)
            .await
            .unwrap_err();
        assert_eq!(
            (code, code_of(&e)),
            (StatusCode::FORBIDDEN, "actions_disabled"),
            "{key:?}: {e}"
        );
    }
    let (code, _) = propose_as(
        &sre_only,
        caller(),
        &wf,
        Some(&key),
        scale("keyed", json!(6)),
    )
    .await
    .unwrap();
    assert_eq!(
        code,
        StatusCode::OK,
        "a caller not in the proposers gets theirs back too"
    );
}

/// The refusals of the shared submit path come in the refusal's shape,
/// with codes: a key that is no key, a key used for another request, and
/// the cap on what is in flight.
#[tokio::test]
async fn every_refusal_has_its_code() {
    let Some(state) = test_state("action-refusal-codes").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;

    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(" "), scale("web", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::BAD_REQUEST, "idempotency_key_invalid"),
        "{e}"
    );

    let key = fresh("key");
    propose_ok(&state, &wf, Some(&key), scale("web", json!(6))).await;
    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), scale("web", json!(7)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "idempotency_key_conflict"),
        "{e}"
    );

    let capped = AppState {
        inflight: dagron_core::inflight::Caps { runs: 1, tasks: 0 },
        ..state.clone()
    };
    let (code, Json(e)) = propose_as(&capped, caller(), &wf, None, scale("api", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::TOO_MANY_REQUESTS, "inflight_cap"),
        "{e}"
    );
}

/// A retry is the same request only as a proposal reads it: a number
/// given for a string input never is, though its text is the value held.
#[tokio::test]
async fn a_retry_is_read_by_the_inputs_types() {
    let Some(state) = test_state("action-retry-types").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let key = fresh("key");
    let mut body = scale("web", json!(6));
    body["inputs"]["namespace"] = json!("123");
    let (_, first) = propose_ok(&state, &wf, Some(&key), body.clone()).await;
    let (code, again) = propose_ok(&state, &wf, Some(&key), body.clone()).await;
    assert_eq!(
        (code, &again["intent_id"]),
        (StatusCode::OK, &first["intent_id"])
    );
    body["inputs"]["namespace"] = json!(123);
    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), body)
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "idempotency_key_conflict"),
        "{e}"
    );
}

/// A plan is never decided past its time: an intent whose plan's time has
/// passed is refused `plan_expired`, whether its run is still going, or
/// ended with a plan of its own.
#[tokio::test]
async fn a_plan_past_its_time_is_not_decided() {
    let Some(state) = test_state("action-plan-expired").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let past = (chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339();
    let out_of_time = |id: String| {
        let (state, past) = (state.clone(), past.clone());
        async move {
            sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
                .bind(&id)
                .bind(&past)
                .execute(&state.write_pool)
                .await
                .unwrap();
        }
    };

    let (_, v) = propose_ok(&state, &wf, None, scale("ended", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    out_of_time(id.to_string()).await;
    let got = read(&state, id).await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "plan_expired"),
        "{got}"
    );
    assert_eq!(got["decision"], Value::Null);
    // All of it was there: nothing named as waited for.
    assert_eq!(
        got["refusal"]["detail"]["waiting_for"],
        Value::Null,
        "{got}"
    );

    let (_, v) = propose_ok(&state, &wf, None, scale("going", json!(6))).await;
    let id = v["intent_id"].as_str().unwrap();
    out_of_time(id.to_string()).await;
    let got = read(&state, id).await;
    assert_eq!(refusal_of(&got), "plan_expired");
    assert_eq!(got["refusal"]["detail"]["waiting_for"], "plan run");

    // Failed at its preconditions: their answers are still read past the
    // plan's time (one small read), so the refusal names the precondition;
    // without them, the run's failure.
    for answered in [true, false] {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("pre"), json!(6))).await;
        let (id, run) = (
            v["intent_id"].as_str().unwrap(),
            v["plan_run"].as_str().unwrap(),
        );
        if answered {
            let checks = json!({ "passed": false, "checks": [{ "name": "not_paused", "ok": false, "detail": "paused" }] });
            put(
                &state,
                run,
                "preconditions",
                "checks.json",
                checks.to_string().as_bytes(),
            )
            .await;
        }
        fail_task(&state, run, "preconditions").await;
        end_run(&state, run, "failed").await;
        out_of_time(id.to_string()).await;
        let got = read(&state, id).await;
        if answered {
            assert_eq!(refusal_of(&got), "precondition_failed", "{got}");
            assert_eq!(got["refusal"]["detail"]["precondition"], "not_paused");
        } else {
            assert_eq!(refusal_of(&got), "plan_failed", "{got}");
        }
    }

    // Ended, and what it left not all there, or no store on this replica:
    // nothing is read past the plan's time, so nothing more is named.
    for left in [false, true] {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("w"), json!(6))).await;
        let (id, run) = (
            v["intent_id"].as_str().unwrap(),
            v["plan_run"].as_str().unwrap(),
        );
        if left {
            // The plan, recorded, and no step's digest beside it.
            crate::routes::artifact_index::put_recorded(
                &state,
                &at(run, "plan", "plan.json"),
                &plan_doc(&v),
            )
            .await
            .unwrap();
        }
        end_run(&state, run, "succeeded").await;
        out_of_time(id.to_string()).await;
        let got = read(&state, id).await;
        assert_eq!(refusal_of(&got), "plan_expired", "{got}");
        assert_eq!(
            got["refusal"]["detail"]["waiting_for"],
            Value::Null,
            "{got}"
        );
    }
    let bare = AppState {
        artifact_store: None,
        ..state.clone()
    };
    let (_, v) = propose_ok(&bare, &wf, None, scale(&fresh("w"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    end_run(&bare, run, "succeeded").await;
    out_of_time(id.to_string()).await;
    let got = read(&bare, id).await;
    assert_eq!(refusal_of(&got), "plan_expired", "{got}");
    assert_eq!(
        got["refusal"]["detail"]["waiting_for"],
        Value::Null,
        "{got}"
    );
}

/// A retry under a key asks for the same only with the same inputs given:
/// one given the first time and left out the second is another request
/// (`409`), whatever its default; one left out both times is the same,
/// though the workflow's default has changed since.
#[tokio::test]
async fn a_retry_gives_the_inputs_the_first_gave() {
    let Some(state) = test_state("action-retry-given").await else {
        return;
    };
    let wf = fresh("scale");
    let with_default = |n: u32| {
        EXAMPLE
            .replace("name: k8s-scale\n", &format!("name: {wf}\n"))
            .replace("max: 200,", &format!("max: 200, default: {n},"))
    };
    assert_ne!(
        with_default(3),
        EXAMPLE.replace("name: k8s-scale\n", &format!("name: {wf}\n"))
    );
    save(&state, &wf, &with_default(3)).await;

    // Given, then left out: another request.
    let key = fresh("key");
    let (_, first) = propose_ok(&state, &wf, Some(&key), scale("given", json!(6))).await;
    let mut left_out = scale("given", json!(6));
    left_out["inputs"]
        .as_object_mut()
        .unwrap()
        .remove("replicas");
    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), left_out)
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "idempotency_key_conflict"),
        "{e}"
    );

    // Left out, the default changed, and left out again: the same.
    let key = fresh("key");
    let mut body = scale("omitted", json!(6));
    body["inputs"].as_object_mut().unwrap().remove("replicas");
    let (_, made) = propose_ok(&state, &wf, Some(&key), body.clone()).await;
    assert_eq!(made["inputs"]["replicas"], "3");
    sqlx::query("UPDATE workflows SET spec = $2 WHERE name = $1")
        .bind(&wf)
        .bind(with_default(4))
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, again) = propose_ok(&state, &wf, Some(&key), body.clone()).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(again["intent_id"], made["intent_id"]);
    assert_eq!(
        again["inputs"]["replicas"], "3",
        "the intent's, not today's default"
    );
    // Left out the first time, given (as its default then) the second.
    let mut given = body;
    given["inputs"]["replicas"] = json!(3);
    let (code, _) = propose_as(&state, caller(), &wf, Some(&key), given)
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::CONFLICT);
    assert_ne!(first["intent_id"], made["intent_id"]);
}

/// A settling's events name who settled it: the sweeper, whoever reads it.
#[tokio::test]
async fn a_settling_names_the_sweeper() {
    let Some(state) = test_state("action-settled-by").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    let reader = fresh("reader");
    assert_eq!(
        read_as(&state, caller_named(&reader), id).await["state"],
        "awaiting_execute"
    );
    let payloads: Vec<String> = sqlx::query_scalar(
        "SELECT payload FROM event_outbox WHERE run_id = $1 AND event_type IN ('action.planned', 'action.decided')",
    )
    .bind(run)
    .fetch_all(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(payloads.len(), 2);
    for p in payloads {
        let p: Value = serde_json::from_str(&p).unwrap();
        assert_eq!(p["settled_by"], intents::SWEEPER, "{p}");
    }
}

/// A store that cannot be read: every read of it fails, as a store that is
/// away does.
struct Away;

#[async_trait::async_trait]
impl dagron_artifact::ArtifactStore for Away {
    async fn put(&self, _key: &ArtifactKey, _bytes: &[u8]) -> anyhow::Result<String> {
        anyhow::bail!("the bucket is away")
    }
    async fn get(&self, _key: &ArtifactKey) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!("the bucket is away")
    }
    async fn exists(&self, _key: &ArtifactKey) -> anyhow::Result<bool> {
        anyhow::bail!("the bucket is away")
    }
    async fn delete(&self, _key: &ArtifactKey) -> anyhow::Result<bool> {
        anyhow::bail!("the bucket is away")
    }
}

/// A failed precondition's answers, which a store that is away cannot
/// give, are tried for again within the plan's time, and past it the
/// intent is refused for the run's failure; and an intent refused for its
/// plan's time while its plan run still goes has that run called off.
#[tokio::test]
async fn the_plan_s_time_bounds_every_wait_and_stops_its_run() {
    let Some(state) = test_state("action-expired-run").await else {
        return;
    };
    let away = AppState {
        artifact_store: Some(Arc::new(Away)),
        ..state.clone()
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let out_of_time = |id: String| {
        let state = state.clone();
        async move {
            sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
                .bind(&id)
                .bind((chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339())
                .execute(&state.write_pool)
                .await
                .unwrap();
        }
    };

    let (_, v) = propose_ok(&state, &wf, None, scale("failed", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    fail_task(&state, run, "preconditions").await;
    end_run(&state, run, "failed").await;
    assert_eq!(
        read(&away, id).await["state"],
        "proposed",
        "a failed read is tried again"
    );
    out_of_time(id.to_string()).await;
    let got = read(&away, id).await;
    assert_eq!(refusal_of(&got), "plan_failed", "{got}");

    let (_, v) = propose_ok(&state, &wf, None, scale("going", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    out_of_time(id.to_string()).await;
    assert_eq!(refusal_of(&read(&state, id).await), "plan_expired");
    // The pass that refused it, or the next, calls its run off.
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.called_off, 1, "{swept:?}");
    // Cancelled, or asked to stop as cancelled where a task still runs, as
    // a cancel through the API leaves it.
    let (status, stopping): (String, Option<String>) =
        sqlx::query_as("SELECT status, stopping_as FROM workflow_runs WHERE id = $1")
            .bind(run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert!(
        status == "cancelled" || stopping.as_deref() == Some("cancelled"),
        "the plan run is called off: {status} {stopping:?}"
    );
}

/// Text of any script is kept; only what hides or turns text is refused.
#[test]
fn a_reason_in_any_script_is_kept() {
    for reason in ["réplicas à 6", "副本数过低", "تكرار منخفض", "a\tb\nc"] {
        assert!(read_body(json!({ "reason": reason })).is_ok(), "{reason}");
    }
    assert!(is_format('\u{202E}') && is_format('\u{E0041}') && !is_format('é'));
    // Korean is kept; a filler that shows as nothing is not, in a reason or
    // an incident.
    assert!(read_body(json!({ "reason": "레플리카 6" })).is_ok());
    for filler in [
        '\u{034F}',
        '\u{115F}',
        '\u{1160}',
        '\u{3164}',
        '\u{FFA0}',
        '\u{FE00}',
        '\u{FE0D}',
        '\u{E0100}',
        '\u{E01EF}',
    ] {
        let hidden = format!("scale{filler}up");
        assert!(
            read_body(json!({ "reason": hidden })).is_err(),
            "U+{:04X}",
            filler as u32
        );
        assert!(
            read_body(json!({ "reason": "ok", "incident": hidden })).is_err(),
            "U+{:04X}",
            filler as u32
        );
    }
    // An emoji's one presentation selector, after what it presents, is
    // kept: VS16 (and the keycap mark after it), VS15. And a ZWNJ or ZWJ
    // between two that show: Persian (mi + ZWNJ + khaham), emoji sequences
    // (man ZWJ woman ZWJ girl; white flag VS16 ZWJ rainbow, a kept VS16
    // showing on the joiner's left).
    for emoji in [
        "\u{26A0}\u{FE0F} prod down",
        "\u{2764}\u{FE0F}",
        "#\u{FE0F}\u{20E3}",
        "\u{2764}\u{FE0E}",
        "\u{645}\u{6CC}\u{200C}\u{62E}\u{648}\u{627}\u{647}\u{645}",
        "\u{1F468}\u{200D}\u{1F469}\u{200D}\u{1F467}",
        "\u{1F3F3}\u{FE0F}\u{200D}\u{1F308}",
    ] {
        assert!(read_body(json!({ "reason": emoji })).is_ok(), "{emoji:?}");
        assert!(
            read_body(json!({ "reason": "ok", "incident": emoji })).is_ok(),
            "{emoji:?}"
        );
    }
    // But not at the start or the end, stacked or doubled, beside what
    // shows nothing, nor any other selector.
    for hid in [
        "\u{FE0F}scale",
        "a\u{FE0F}\u{FE0F}",
        "a\u{FE00}",
        "a\u{200B}\u{FE0F}",
        "a\u{3164}\u{FE0E}",
        "\u{200D}a",
        "a\u{200C}",
        "a\u{200D}\u{200D}b",
        "a\u{200D}\u{200B}b",
        "a\u{3164}\u{200D}b",
    ] {
        assert!(read_body(json!({ "reason": hid })).is_err(), "{hid:?}");
        assert!(
            read_body(json!({ "reason": "ok", "incident": hid })).is_err(),
            "{hid:?}"
        );
    }
}

#[test]
fn a_reason_may_end_its_lines_crlf() {
    assert!(read_body(json!({ "reason": "first\r\nsecond" })).is_ok());
    assert!(
        read_body(json!({ "reason": "ok", "incident": " INC-7\r\n" })).is_ok(),
        "trimmed"
    );
    assert!(
        read_body(json!({ "reason": "ok", "incident": "INC\r7" })).is_err(),
        "one line"
    );
    // A bare CR is no line break: inside a line, or doubled before an LF.
    // (One at either end is trimmed with the reason's other blanks.)
    for reason in ["first\rsecond", "a\r\r\nb", "a\n\rb"] {
        assert!(
            read_body(json!({ "reason": reason })).is_err(),
            "{reason:?}"
        );
    }
    assert!(read_body(json!({ "reason": "a\r\nb\r\n\tc\n" })).is_ok());
}

#[test]
fn the_open_intent_caps_are_read_strictly() {
    use crate::auth::ActionLimits;
    let l = |a: Option<&str>, b: Option<&str>| ActionLimits::from_values(a, b);
    assert_eq!(
        l(None, None).unwrap(),
        ActionLimits {
            open_per_proposer: 10,
            open_per_target: 1
        }
    );
    assert_eq!(
        l(Some(" 3 "), Some(" 1 ")).unwrap(),
        ActionLimits {
            open_per_proposer: 3,
            open_per_target: 1
        }
    );
    assert_eq!(l(Some("0"), None).unwrap().open_per_proposer, 0);
    for bad in ["-1", "ten", "1.5"] {
        assert!(l(Some(bad), None).is_err(), "{bad}");
        assert!(l(None, Some(bad)).is_err(), "{bad}");
    }
    // One open intent a target, and only one: no cap (0), or more, stops
    // the start, saying why.
    for other in ["0", "2", "10"] {
        let e = l(None, Some(other)).unwrap_err();
        assert!(format!("{e}").contains("only 1 is taken"), "{other}: {e}");
    }
}

fn caller_named(sub: &str) -> AuthUser {
    AuthUser(SessionClaims {
        sub: sub.to_string(),
        ..caller().0
    })
}

/// A proposer holds at most its cap of open intents (`429
/// open_intents_cap`), an intent whose plan's time has passed counting no
/// more; a target holds at most its own (`409 target_has_open_intent`),
/// an intent that ended counting no more, and proposals made at once are
/// counted one after the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_intents_are_capped_per_proposer_and_per_target() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-open-caps").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&base, &wf).await;

    let per_proposer = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 2,
            open_per_target: 0,
        },
        ..base.clone()
    };
    let who = fresh("sub");
    let mut made = Vec::new();
    for name in ["p1", "p2"] {
        let (code, Json(v)) = propose_as(
            &per_proposer,
            caller_named(&who),
            &wf,
            None,
            scale(name, json!(6)),
        )
        .await
        .unwrap();
        assert_eq!(code, StatusCode::CREATED);
        made.push(v["intent_id"].as_str().unwrap().to_string());
    }
    let (code, Json(e)) = propose_as(
        &per_proposer,
        caller_named(&who),
        &wf,
        None,
        scale("p3", json!(6)),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::TOO_MANY_REQUESTS, "open_intents_cap"),
        "{e}"
    );
    // Another proposer is not held to this one's.
    let _ = propose_as(
        &per_proposer,
        caller_named(&fresh("sub")),
        &wf,
        None,
        scale("p3", json!(6)),
    )
    .await
    .unwrap();
    // One's plan's time passes: it is not open any more.
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(&made[0])
        .bind((chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339())
        .execute(&base.write_pool)
        .await
        .unwrap();
    let _ = propose_as(
        &per_proposer,
        caller_named(&who),
        &wf,
        None,
        scale("p3", json!(6)),
    )
    .await
    .unwrap();

    let per_target = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 1,
        },
        ..base.clone()
    };
    let target = fresh("solo");
    let (_, Json(first)) = propose_as(&per_target, caller(), &wf, None, scale(&target, json!(6)))
        .await
        .unwrap();
    let (code, Json(e)) = propose_as(
        &per_target,
        caller_named(&fresh("sub")),
        &wf,
        None,
        scale(&target, json!(6)),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "target_has_open_intent"),
        "{e}"
    );
    sqlx::query("UPDATE action_intents SET state = 'refused' WHERE id = $1")
        .bind(first["intent_id"].as_str().unwrap())
        .execute(&base.write_pool)
        .await
        .unwrap();
    let _ = propose_as(&per_target, caller(), &wf, None, scale(&target, json!(6)))
        .await
        .unwrap();

    // Five at once on a fresh target: one is made. The target's lock is
    // held here until all five wait at it, so they are in flight together
    // rather than one after another (as the concurrent redrives are).
    const RACERS: i64 = 5;
    let target = fresh("race");
    let mut gate = base.write_pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(0x6467_6169_i32)
        .bind(format!("target\u{1f}k8s:shop/Deployment/{target}"))
        .execute(&mut *gate)
        .await
        .unwrap();
    let tries: Vec<_> = (0..RACERS)
        .map(|_| {
            let (state, wf, target) = (per_target.clone(), wf.clone(), target.clone());
            tokio::spawn(async move {
                propose_as(
                    &state,
                    caller_named(&fresh("sub")),
                    &wf,
                    None,
                    scale(&target, json!(6)),
                )
                .await
                .map(|_| ())
                .map_err(|(code, _)| code)
            })
        })
        .collect();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let queued: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity
              WHERE application_name = 'action-open-caps' AND wait_event_type = 'Lock'",
        )
        .fetch_one(&base.read_pool)
        .await
        .unwrap();
        if queued >= RACERS {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "only {queued} of {RACERS} proposals reached the cap's lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    gate.commit().await.unwrap();
    let mut created = 0;
    for t in tries {
        match t.await.unwrap() {
            Ok(()) => created += 1,
            Err(code) => assert_eq!(code, StatusCode::CONFLICT),
        }
    }
    assert_eq!(created, 1);
}

async fn withdraw_as(
    state: &AppState,
    who: AuthUser,
    id: &str,
) -> Result<Value, (StatusCode, Value)> {
    withdraw_with(state, who, id, by_token()).await
}

/// A withdraw with the request's `headers` (a browser's `Sec-Fetch-Site`,
/// a cookie or a token).
async fn withdraw_with(
    state: &AppState,
    who: AuthUser,
    id: &str,
    headers: HeaderMap,
) -> Result<Value, (StatusCode, Value)> {
    withdraw(who, State(state.clone()), Path(id.to_string()), headers)
        .await
        .map(|Json(v)| v)
        .map_err(|(code, Json(e))| (code, e))
}

/// An intent is withdrawn by its proposer or an admin, from before an
/// apply: it ends `withdrawn`, its plan run is called off, `action.withdrawn`
/// is written, and its target is free again. Again is the same answer; by
/// anyone else, or past an apply, it is refused.
#[tokio::test]
async fn an_intent_is_withdrawn_by_its_proposer_or_an_admin() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-withdraw").await else {
        return;
    };
    let state = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 1,
        },
        ..base.clone()
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let target = fresh("held");
    let owner = fresh("sub");
    let (_, Json(v)) = propose_as(
        &state,
        caller_named(&owner),
        &wf,
        None,
        scale(&target, json!(6)),
    )
    .await
    .unwrap();
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    let (code, Json(e)) = propose_as(
        &state,
        caller_named(&fresh("sub")),
        &wf,
        None,
        scale(&target, json!(6)),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "target_has_open_intent")
    );

    // Not another user's to withdraw.
    let (code, e) = withdraw_as(&state, caller_named(&fresh("sub")), id)
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "not_the_proposer"),
        "{e}"
    );

    let done = withdraw_as(&state, caller_named(&owner), id).await.unwrap();
    assert_eq!(done["state"], "withdrawn");
    assert_eq!(
        events(&state, run).await,
        ["action.proposed", "action.withdrawn"]
    );
    let (status, stopping): (String, Option<String>) =
        sqlx::query_as("SELECT status, stopping_as FROM workflow_runs WHERE id = $1")
            .bind(run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert!(
        status == "cancelled" || stopping.as_deref() == Some("cancelled"),
        "{status} {stopping:?}"
    );
    // Again, as after a cancel that failed (the run going, nothing stopping
    // it): the same answer, the run called off again, no event written.
    sqlx::query(
        "UPDATE workflow_runs SET status = 'running', stopping_as = NULL, finished_at = NULL
          WHERE id = $1",
    )
    .bind(run)
    .execute(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(
        withdraw_as(&state, caller_named(&owner), id).await.unwrap()["state"],
        "withdrawn"
    );
    assert_eq!(events(&state, run).await.len(), 2);
    let (status, stopping): (String, Option<String>) =
        sqlx::query_as("SELECT status, stopping_as FROM workflow_runs WHERE id = $1")
            .bind(run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert!(
        status == "cancelled" || stopping.as_deref() == Some("cancelled"),
        "cancelled again: {status} {stopping:?}"
    );
    // The target is free.
    let (_, Json(next)) = propose_as(
        &state,
        caller_named(&fresh("sub")),
        &wf,
        None,
        scale(&target, json!(6)),
    )
    .await
    .unwrap();

    // An admin may withdraw another's.
    let admin = AuthUser(SessionClaims {
        sub: fresh("admin"),
        groups: vec!["admin".into()],
        ..caller().0
    });
    let next_id = next["intent_id"].as_str().unwrap();
    assert_eq!(
        withdraw_as(&state, admin, next_id).await.unwrap()["state"],
        "withdrawn"
    );

    // Past an apply, or ended otherwise: not withdrawable.
    let (_, Json(v)) = propose_as(
        &state,
        caller_named(&owner),
        &wf,
        None,
        scale(&fresh("late"), json!(6)),
    )
    .await
    .unwrap();
    let late = v["intent_id"].as_str().unwrap();
    for past in ["applying", "refused"] {
        sqlx::query("UPDATE action_intents SET state = $2 WHERE id = $1")
            .bind(late)
            .bind(past)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let (code, e) = withdraw_as(&state, caller_named(&owner), late)
            .await
            .unwrap_err();
        assert_eq!(
            (code, code_of(&e)),
            (StatusCode::CONFLICT, "not_withdrawable"),
            "{past}: {e}"
        );
    }
    let (code, e) = withdraw_as(&state, caller_named(&owner), "no-such-intent")
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::NOT_FOUND, "intent_unknown")
    );
}

/// An intent whose apply run has started (at its gate, applying,
/// verifying) holds its target past its plan's time; one not yet executed
/// does not.
#[tokio::test]
async fn an_intent_past_its_gate_holds_its_target_past_its_plan_s_time() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-held-target").await else {
        return;
    };
    let state = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 1,
        },
        ..base.clone()
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let past = (chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339();
    for (held, s) in [
        (false, "awaiting_execute"),
        (true, "awaiting_approval"),
        (true, "applying"),
        (true, "verifying"),
    ] {
        let target = fresh("t");
        let (_, Json(v)) = propose_as(
            &state,
            caller_named(&fresh("sub")),
            &wf,
            None,
            scale(&target, json!(6)),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE action_intents SET state = $2, plan_expires_at = $3 WHERE id = $1")
            .bind(v["intent_id"].as_str().unwrap())
            .bind(s)
            .bind(&past)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let next = propose_as(
            &state,
            caller_named(&fresh("sub")),
            &wf,
            None,
            scale(&target, json!(6)),
        )
        .await;
        match (held, next) {
            (false, Ok(_)) => {}
            (true, Err((code, Json(e)))) => {
                assert_eq!(
                    (code, code_of(&e)),
                    (StatusCode::CONFLICT, "target_has_open_intent"),
                    "{s}"
                )
            }
            (held, other) => panic!(
                "{s}: held {held}, got {:?}",
                other.map(|(c, _)| c).map_err(|(c, _)| c)
            ),
        }
    }
}

/// An intent whose stored record cannot be used is refused for good
/// (`intent_corrupt`), so it ends, rather than tried again at every read.
#[tokio::test]
async fn a_corrupt_record_ends_its_intent() {
    let Some(state) = test_state("action-corrupt-approval").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    sqlx::query("UPDATE action_intents SET approval = 'not json' WHERE id = $1")
        .bind(id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let got = read(&state, id).await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "intent_corrupt"),
        "{got}"
    );
    assert_eq!(got["refusal"]["detail"]["field"], "approval");
}

/// The plan run's end, as the settling reads it: its status and its
/// `finished_at`.
async fn observed(state: &AppState, run: &str) -> (String, Option<String>) {
    sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1")
        .bind(run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap()
}

/// A settling is fenced by the run's end as it was read, its finish time
/// too: a run that ended, was put back, and ended again (the same status,
/// a later time) is not settled on its first end; on its last, it is.
#[tokio::test]
async fn a_settling_is_fenced_by_the_run_s_finish_time() {
    let Some(state) = test_state("action-settle-fence").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("fenced", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    end_run_ago(&state, run, "succeeded", 60).await;
    let first = observed(&state, run).await;
    assert!(first.1.is_some(), "the end has a time");
    // Ended again since, as a rerun that succeeded leaves it.
    end_run(&state, run, "succeeded").await;
    let last = observed(&state, run).await;
    assert_eq!(first.0, last.0);
    assert_ne!(first.1, last.1);

    let row = dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap();
    let late = PlanSettled::Refused(Refusal::new(refusal::PLAN_FAILED, "on the first end"));
    let on_first = dagron_core::db::settle_plan(
        &state.write_pool,
        &row,
        Some((first.0.as_str(), first.1.as_deref())),
        &late,
        "sub-actions",
    )
    .await
    .unwrap();
    assert!(on_first.is_none(), "not settled on an end since replaced");
    assert_eq!(read_as(&state, viewer(), id).await["state"], "proposed");
    assert_eq!(events(&state, run).await, ["action.proposed"]);

    let on_last = dagron_core::db::settle_plan(
        &state.write_pool,
        &row,
        Some((last.0.as_str(), last.1.as_deref())),
        &late,
        "sub-actions",
    )
    .await
    .unwrap();
    assert!(on_last.is_some(), "settled on the end it is");
}

/// A plan is not decided once its time has passed by the clock the write
/// reads, the locks held: a settling read in time and written late refuses
/// the intent `plan_expired`, with no decision.
#[tokio::test]
async fn a_plan_whose_time_passes_while_it_is_read_is_not_decided() {
    let Some(state) = test_state("action-settle-late").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("late", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    end_run(&state, run, "succeeded").await;
    let row = dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap();
    // Decided as a read in time would decide it: the plan's time, stored and
    // as the reader holds it, is left as it is (minutes ahead).
    let deadline = chrono::DateTime::parse_from_rfc3339(&row.plan_expires_at)
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert!(deadline > chrono::Utc::now(), "in time as it is read");
    let inputs: BTreeMap<String, String> = serde_json::from_str(&row.inputs).unwrap();
    let plan = intents::take_plan(plan_doc(&v), id, &row.class, &row.target, &inputs).unwrap();
    let approval: dagron_core::action::ApprovalSpec = serde_json::from_str(&row.approval).unwrap();
    let decision = intents::interim_decision(&plan.exceeds, &approval).unwrap();
    let decided = PlanSettled::Planned { plan, decision };
    // The write's clock is past the deadline: time passed while it read.
    let late_clock = move || deadline + chrono::TimeDelta::seconds(1);
    let seen = observed(&state, run).await;
    let wrote = dagron_core::db::settle_plan_by_clock(
        &state.write_pool,
        &row,
        Some((seen.0.as_str(), seen.1.as_deref())),
        &decided,
        "sub-actions",
        &late_clock,
    )
    .await
    .unwrap();
    let stored: String =
        sqlx::query_scalar("SELECT plan_expires_at FROM action_intents WHERE id = $1")
            .bind(id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(stored, row.plan_expires_at, "the deadline is not changed");
    assert!(
        matches!(&wrote, Some(PlanSettled::Refused(r)) if r.code == refusal::PLAN_EXPIRED),
        "{wrote:?}"
    );
    let got = read_as(&state, viewer(), id).await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "plan_expired"),
        "{got}"
    );
    assert_eq!(got["decision"], Value::Null);
    assert_eq!(
        events(&state, run).await,
        ["action.proposed", "action.refused"]
    );
}

/// A viewer's session: its read of an intent settles nothing.
fn viewer() -> AuthUser {
    AuthUser(SessionClaims {
        groups: vec!["viewer".to_string()],
        ..caller().0
    })
}

/// Whether run `run` is cancelled, or being stopped as cancelled.
async fn cancelled(state: &AppState, run: &str) -> bool {
    let (status, stopping): (String, Option<String>) =
        sqlx::query_as("SELECT status, stopping_as FROM workflow_runs WHERE id = $1")
            .bind(run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    status == "cancelled" || stopping.as_deref() == Some("cancelled")
}

/// A withdraw calls off the intent's apply run too, where it has one (at
/// its gate, from `awaiting_approval`), and a repeat of it does again.
#[tokio::test]
async fn a_withdraw_cancels_the_apply_run_too() {
    let Some(state) = test_state("action-withdraw-apply").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let owner = fresh("sub");
    let (_, Json(v)) = propose_as(
        &state,
        caller_named(&owner),
        &wf,
        None,
        scale(&fresh("gated"), json!(6)),
    )
    .await
    .unwrap();
    let (id, plan) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    // A run going, to stand for the apply run at its gate: another
    // proposal's plan run.
    let (_, Json(other)) = propose_as(
        &state,
        caller_named(&fresh("sub")),
        &wf,
        None,
        scale(&fresh("apply"), json!(6)),
    )
    .await
    .unwrap();
    let apply = other["plan_run"].as_str().unwrap();
    sqlx::query(
        "UPDATE action_intents SET state = 'awaiting_approval', apply_run_id = $2 WHERE id = $1",
    )
    .bind(id)
    .bind(apply)
    .execute(&state.write_pool)
    .await
    .unwrap();

    let done = withdraw_as(&state, caller_named(&owner), id).await.unwrap();
    assert_eq!(done["state"], "withdrawn");
    assert_eq!(done["runs_cancelled"], true, "{done}");
    assert!(cancelled(&state, plan).await, "the plan run");
    assert!(cancelled(&state, apply).await, "the apply run");

    // Again, after a cancel that failed: both called off again.
    for run in [plan, apply] {
        sqlx::query(
            "UPDATE workflow_runs SET status = 'running', stopping_as = NULL, finished_at = NULL
              WHERE id = $1",
        )
        .bind(run)
        .execute(&state.write_pool)
        .await
        .unwrap();
    }
    withdraw_as(&state, caller_named(&owner), id).await.unwrap();
    assert!(cancelled(&state, plan).await && cancelled(&state, apply).await);
    assert_eq!(
        events(&state, plan).await,
        ["action.proposed", "action.withdrawn"]
    );
}

/// The code of a refusal of the write that makes a run is its error's type:
/// a team's cap, the installation's in-flight caps, and anything else.
#[test]
fn a_refused_run_is_coded_by_its_error() {
    use dagron_core::inflight::Refused;
    let team = anyhow::Error::new(Refused::TeamRuns {
        team: "sre".into(),
        active: 3,
        cap: 3,
    });
    assert_eq!(created_refusal_code(&team), "team_cap");
    let runs = anyhow::Error::new(Refused::Runs { active: 9, cap: 9 });
    assert_eq!(created_refusal_code(&runs), "inflight_cap");
    assert_eq!(
        created_refusal_code(&anyhow::anyhow!("max_active_runs reached")),
        "run_refused"
    );
}

/// The inputs a target names, which the proposal holds to a value.
#[test]
fn the_target_names_its_inputs() {
    let wf = dagron_core::action::parse(EXAMPLE).unwrap().unwrap();
    assert_eq!(wf.target_inputs(), ["namespace", "kind", "name"]);
}

/// An intent refused `intent_corrupt` for its stored inputs is still read:
/// the inputs shown as `null`, its refusal naming them. A record not
/// refused so is read strictly (`a_corrupt_intent_is_an_error_not_a_null`).
#[tokio::test]
async fn an_intent_refused_for_its_corrupt_inputs_is_still_read() {
    let Some(state) = test_state("action-corrupt-inputs").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("web", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    sqlx::query("UPDATE action_intents SET inputs = 'not json' WHERE id = $1")
        .bind(id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    for _ in 0..2 {
        let got = read(&state, id).await;
        assert_eq!(
            (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
            ("refused", "intent_corrupt"),
            "{got}"
        );
        assert_eq!(got["refusal"]["detail"]["field"], "inputs");
        assert_eq!(got["inputs"], Value::Null);
    }
}

/// A string input's default is its text, as a value given for it is read
/// (`scalar_text`): no quotes in the parameter or the target.
#[test]
fn a_string_default_is_its_text() {
    let spec = EXAMPLE.replace(
        "description: Namespace of the workload }",
        "default: shop, description: Namespace of the workload }",
    );
    assert_ne!(spec, EXAMPLE);
    let wf = dagron_core::action::parse(&spec).unwrap().unwrap();
    let given = json!({ "kind": "Deployment", "name": "web", "replicas": 3 });
    let inputs = wf.resolve_inputs(given.as_object().unwrap()).unwrap();
    assert_eq!(inputs["namespace"], "shop");
    assert_eq!(
        wf.render_target(&inputs).unwrap(),
        "k8s:shop/Deployment/web"
    );
    // Given, the same text.
    let given = json!({ "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": 3 });
    assert_eq!(
        wf.resolve_inputs(given.as_object().unwrap()).unwrap(),
        inputs
    );
}

/// The plan task writes its plan through its own door, with its attempt's
/// credential (`PUT /task/v1/artifacts/plan/…`), as the step does: the
/// person routes' refusal of a compiled run's artifacts does not reach it,
/// and the intent is decided on what it wrote. (The door has no direct
/// upload: a task's `PUT` is the one way in.)
#[tokio::test]
async fn the_plan_task_writes_its_plan_through_its_door() {
    use axum::http::HeaderValue;
    let Some(state) = test_state("action-plan-door").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("door", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    let task: dagron_core::models::TaskRun =
        sqlx::query_as("SELECT * FROM task_runs WHERE run_id = $1 AND name = 'plan'")
            .bind(run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let token = dagron_core::artifact_api::credential(&state.write_pool, &task, Some(60))
        .await
        .unwrap();
    set_task(&state, run, "plan", "running").await;
    let door = |name: &str, bytes: Vec<u8>| {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        crate::routes::task_artifacts::put(
            State(state.clone()),
            headers,
            Path(("plan".to_string(), name.to_string())),
            axum::body::Body::from(bytes),
        )
    };
    let plan = plan_doc(&v);
    let line = format!(
        "{}  plan/plan.json\n",
        dagron_crypto::bundle::sha256_hex(&plan)
    );
    let (code, _) = door("plan.json", plan.clone()).await.unwrap();
    assert_eq!(code, StatusCode::CREATED);
    let (code, _) = door("plan.sha256", line.into_bytes()).await.unwrap();
    assert_eq!(code, StatusCode::CREATED);

    // A person's write of the same run's artifacts is still refused.
    let (code, _) = crate::routes::artifacts::refuse_action_run_write(&state, run)
        .await
        .unwrap_err();
    assert_eq!(code, StatusCode::FORBIDDEN);

    end_run(&state, run, "succeeded").await;
    let got = read(&state, id).await;
    assert_eq!(got["state"], "awaiting_execute", "{got}");
    assert_eq!(
        got["plan_digest"],
        dagron_crypto::bundle::sha256_hex(&plan).as_str()
    );
}

/// The request's headers as a browser or a client sends them: a cookie
/// session or a bearer token, and `Sec-Fetch-Site` where given.
fn from_site(site: Option<&str>, cookie: bool) -> HeaderMap {
    let mut h = if cookie {
        let mut h = HeaderMap::new();
        h.insert("cookie", "dagron_session=jwt".parse().unwrap());
        h
    } else {
        by_token()
    };
    h.insert("content-type", "application/json".parse().unwrap());
    if let Some(site) = site {
        h.insert("sec-fetch-site", site.parse().unwrap());
    }
    h
}

/// The cases a change is refused `403 cross_site` in, and those it is not,
/// as `(Sec-Fetch-Site, by the session cookie)`: a cookie session only from
/// this origin, a bearer token whatever the header says.
const REFUSED_FROM: [(Option<&str>, bool); 3] = [
    (Some("cross-site"), true),
    (Some("same-site"), true),
    (None, true),
];
const LET_FROM: [(Option<&str>, bool); 7] = [
    (Some("same-origin"), true),
    (Some("none"), true),
    (Some("same-origin"), false),
    (Some("none"), false),
    (Some("same-site"), false),
    (Some("cross-site"), false),
    (None, false),
];

/// A withdraw, and a proposal, a cookie session makes from anywhere but
/// this origin (or without saying where it came from) is refused `403
/// cross_site` and changes nothing; from this origin, typed in, or with a
/// token from anywhere, it is made.
#[tokio::test]
async fn a_cross_site_change_is_refused() {
    let Some(state) = test_state("action-cross-site-change").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    for (site, cookie) in REFUSED_FROM {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
        let id = v["intent_id"].as_str().unwrap();
        let (code, e) = withdraw_with(&state, caller(), id, from_site(site, cookie))
            .await
            .unwrap_err();
        assert_eq!(
            (code, code_of(&e)),
            (StatusCode::FORBIDDEN, "cross_site"),
            "withdraw {site:?} cookie {cookie}"
        );
        assert_eq!(read(&state, id).await["state"], "proposed");

        let before = intents_of(&state, &wf).await;
        let (code, Json(e)) = propose(
            caller(),
            State(state.clone()),
            Path(wf.clone()),
            from_site(site, cookie),
            axum::body::Bytes::from(serde_json::to_vec(&scale(&fresh("t"), json!(6))).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (code, code_of(&e)),
            (StatusCode::FORBIDDEN, "cross_site"),
            "propose {site:?} cookie {cookie}"
        );
        assert_eq!(intents_of(&state, &wf).await, before, "nothing made");
    }
    for (site, cookie) in LET_FROM {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
        let id = v["intent_id"].as_str().unwrap();
        let done = withdraw_with(&state, caller(), id, from_site(site, cookie))
            .await
            .unwrap();
        assert_eq!(done["state"], "withdrawn", "{site:?} cookie {cookie}");

        let (code, _) = propose(
            caller(),
            State(state.clone()),
            Path(wf.clone()),
            from_site(site, cookie),
            axum::body::Bytes::from(serde_json::to_vec(&scale(&fresh("t"), json!(6))).unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(
            code,
            StatusCode::CREATED,
            "propose {site:?} cookie {cookie}"
        );
    }
}

/// An agent's token withdraws nothing (`403 agent_not_granted`), even its
/// own proposer's intent, as it proposes nothing.
#[tokio::test]
async fn an_agent_s_token_withdraws_nothing() {
    let Some(state) = test_state("action-withdraw-agent").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("a"), json!(6))).await;
    let id = v["intent_id"].as_str().unwrap();
    let agent = AuthUser(SessionClaims {
        sub: "agent:triage".to_string(),
        email: String::new(),
        ..caller().0
    });
    let (code, e) = withdraw_as(&state, agent, id).await.unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "agent_not_granted"),
        "{e}"
    );
    assert_eq!(read(&state, id).await["state"], "proposed");
}

/// A bearer credential is the one asked whenever it is sent: an invalid
/// one with a valid session cookie beside it answers `401`, never falling
/// back to the cookie (which `same_site_or_bearer` would then let through as
/// a token's). The cookie alone authenticates.
#[tokio::test]
async fn an_invalid_bearer_never_falls_back_to_the_cookie() {
    let Some(state) = test_state("action-bearer-pin").await else {
        return;
    };
    let claims = SessionClaims {
        exp: (chrono::Utc::now() + chrono::TimeDelta::hours(1)).timestamp() as usize,
        ..caller().0
    };
    let jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(state.jwt_secret.as_bytes()),
    )
    .unwrap();
    let mut cookie_only = HeaderMap::new();
    cookie_only.insert(
        "cookie",
        format!("{}={jwt}", crate::auth::SESSION_COOKIE)
            .parse()
            .unwrap(),
    );
    let who = crate::auth::authenticate(&cookie_only, &state).await;
    assert_eq!(
        who.map(|c| c.map(|c| c.sub)),
        Ok(Some(caller().0.sub)),
        "the cookie alone"
    );

    let mut both = cookie_only.clone();
    both.insert("authorization", "Bearer not-a-token".parse().unwrap());
    assert!(
        matches!(crate::auth::authenticate(&both, &state).await, Ok(None)),
        "an invalid bearer is a 401, whatever cookie is beside it"
    );
    assert!(
        !crate::auth::by_cookie(&both),
        "and it is read as a bearer's request"
    );

    // Through the router: 401.
    use tower::ServiceExt;
    let app = crate::build_app(state, "").unwrap();
    let mut req = axum::http::Request::builder()
        .method("GET")
        .uri("/api/actions/intents/some-intent")
        .body(axum::body::Body::empty())
        .unwrap();
    *req.headers_mut() = both;
    let r = app.oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

/// The runs an intent is done with, still going, are called off by the
/// sweeper, once each: the plan run of an intent refused `plan_expired`
/// while it ran, and the plan and apply runs of one withdrawn whose cancel
/// did not go through (written here by hand: the withdraw's own cancel
/// failed). A run whose cancel was asked is not asked again; a final
/// intent's ended run, and an open intent's going one, are left.
#[tokio::test]
async fn the_sweeper_calls_off_the_runs_an_intent_is_done_with() {
    let Some(state) = test_state("action-expired-cancel").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let past = (chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339();
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(id)
        .bind(&past)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // Withdrawn behind the API's back, its plan run still going.
    let (_, w) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (withdrawn, withdrawn_run) = (
        w["intent_id"].as_str().unwrap(),
        w["plan_run"].as_str().unwrap(),
    );
    sqlx::query("UPDATE action_intents SET state = 'withdrawn' WHERE id = $1")
        .bind(withdrawn)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // Open, its run going: left.
    let (_, o) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let open_run = o["plan_run"].as_str().unwrap();

    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.settled, 1, "the expired one: {swept:?}");
    assert_eq!(swept.called_off, 2, "{swept:?}");
    assert_eq!(swept.errors, 0, "{swept:?}");
    assert_eq!(refusal_of(&look(&state, id).await), "plan_expired");
    assert!(cancelled(&state, run).await);
    assert!(cancelled(&state, withdrawn_run).await);
    assert!(!cancelled(&state, open_run).await, "an open intent's run");
    // Asked once: the next pass calls nothing off.
    let again = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(again, sweep::Swept::default(), "{again:?}");
    // In the build that keeps an audit trail, the cancel is a row, as the
    // settling is: the sweeper, `CANCEL`, the run and the intent's path.
    #[cfg(feature = "enterprise")]
    {
        let (who, method, action, by_run): (String, String, String, Option<String>) =
            sqlx::query_as(
                "SELECT user_email, method, action, run_id FROM audit_log WHERE path = $1",
            )
            .bind(format!("/api/actions/intents/{id}/plan_run/{run}"))
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
        assert_eq!(
            (
                who.as_str(),
                method.as_str(),
                action.as_str(),
                by_run.as_deref()
            ),
            (
                intents::SWEEPER,
                "CANCEL",
                "action.cancel_plan_run",
                Some(run)
            )
        );
        let settled: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_log WHERE path = $1 AND method = 'SETTLE'",
        )
        .bind(format!("/api/actions/intents/{id}"))
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
        assert_eq!(settled, 1, "the settling, once");
    }
}

/// A withdraw of an intent whose plan run has ended (it was decided:
/// `awaiting_execute`) calls nothing off and says its runs are called off:
/// an ended run is nothing to cancel (`cancel_run` answers it with `None`).
#[tokio::test]
async fn a_withdraw_after_the_plan_ended_says_its_runs_are_called_off() {
    let Some(state) = test_state("action-withdraw-ended").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    assert_eq!(read(&state, id).await["state"], "awaiting_execute");
    let done = withdraw_as(&state, caller(), id).await.unwrap();
    assert_eq!(done["state"], "withdrawn");
    assert_eq!(done["runs_cancelled"], true, "{done}");
    let status: String = sqlx::query_scalar("SELECT status FROM workflow_runs WHERE id = $1")
        .bind(run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(status, "succeeded", "an ended run is left as it ended");
}

/// A proposer who is a viewer now cannot withdraw their own intent: the
/// handler answers as the read-only middleware does (`403 read_only`, the
/// same body), and the intent is as it was.
#[tokio::test]
async fn a_proposer_who_is_now_a_viewer_withdraws_nothing() {
    let Some(state) = test_state("action-withdraw-viewer").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let owner = fresh("owner");
    let (_, Json(v)) = propose_as(
        &state,
        caller_named(&owner),
        &wf,
        None,
        scale(&fresh("t"), json!(6)),
    )
    .await
    .unwrap();
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    let viewer = AuthUser(SessionClaims {
        groups: vec!["viewer".to_string()],
        ..caller_named(&owner).0
    });
    let (code, e) = withdraw_as(&state, viewer, id).await.unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::FORBIDDEN, "read_only"),
        "{e}"
    );
    let (_, Json(middleware)) = read_only();
    assert_eq!(e, middleware, "the middleware's answer, byte for byte");
    assert_eq!(read(&state, id).await["state"], "proposed");
    assert_eq!(events(&state, run).await, ["action.proposed"]);
}

/// An open intent whose plan's time does not read (written by hand, say)
/// is read as past, as `plan_expired` reads it: it holds no target, and
/// the next proposal on that target is made, not a 500.
#[tokio::test]
async fn an_unreadable_plan_time_holds_nothing_and_fails_nothing() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-junk-expiry").await else {
        return;
    };
    let state = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 1,
        },
        ..base.clone()
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    // Not a time at all, and a time of the right shape on no calendar day.
    // And an offset past the 15 hours Postgres takes, on a day far ahead:
    // a parser that wrongly took one would hold the target, and fail here.
    for junk in [
        "not a time",
        "2026-02-30T00:00:00Z",
        "2099-01-01T00:00:00+16:00",
        "2099-01-01T00:00:00-16:00",
    ] {
        let target = fresh("junk");
        let (_, Json(v)) = propose_as(
            &state,
            caller_named(&fresh("sub")),
            &wf,
            None,
            scale(&target, json!(6)),
        )
        .await
        .unwrap();
        let first = v["intent_id"].as_str().unwrap();
        sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
            .bind(first)
            .bind(junk)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let (code, _) = propose_as(
            &state,
            caller_named(&fresh("sub")),
            &wf,
            None,
            scale(&target, json!(6)),
        )
        .await
        .unwrap();
        assert_eq!(
            code,
            StatusCode::CREATED,
            "{junk}: the junk intent holds nothing"
        );
        // The sweeper reads it without an error.
        assert!(sweep::settle_intent(&state, first).await.is_ok(), "{junk}");
    }
}

/// A run compiled from an action workflow is cancelled through the person
/// route only as its intent is withdrawn: by its proposer or an admin (an
/// admitted peer no more than anyone else), from this origin or with a
/// token. Anyone else is `403 action_run:`,
/// the run going on; a compiled run with no intent, by an admin alone. An
/// ordinary run is cancelled by anyone, as before.
#[tokio::test]
async fn an_action_run_is_cancelled_only_by_those_who_answer_for_it() {
    use crate::routes::control;
    let Some(base) = test_state("action-cancel-who").await else {
        return;
    };
    let state = AppState {
        action_proposers: crate::auth::ActionProposers::Groups(vec!["sre".into()]),
        ..base.clone()
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let in_sre = |sub: &str| {
        AuthUser(SessionClaims {
            sub: sub.to_string(),
            groups: vec!["sre".into()],
            ..caller().0
        })
    };
    let admin = || {
        AuthUser(SessionClaims {
            sub: fresh("admin"),
            groups: vec!["admin".into()],
            ..caller().0
        })
    };
    let owner = fresh("owner");
    let plan_run = || async {
        let (_, Json(v)) = propose_as(
            &state,
            in_sre(&owner),
            &wf,
            None,
            scale(&fresh("t"), json!(6)),
        )
        .await
        .unwrap();
        v["plan_run"].as_str().unwrap().to_string()
    };
    let cancel_with = |who: AuthUser, run: String, headers: HeaderMap| {
        let state = state.clone();
        async move { control::cancel_run(who, State(state), Path(run), headers).await }
    };
    let cancel = |who: AuthUser, run: String| cancel_with(who, run, by_token());

    // Another human, not an admin, and an admitted peer too: refused, as a
    // withdraw would be, the run going on.
    for who in [caller_named(&fresh("other")), in_sre(&fresh("peer"))] {
        let run = plan_run().await;
        let (code, why) = cancel(who, run.clone()).await.err().expect("refused");
        assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
        assert!(
            why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
            "{why}"
        );
        assert!(!cancelled(&state, &run).await, "not cancelled");
    }

    // The proposer's cookie session from a sibling subdomain: refused; the
    // same with a token: made.
    let run = plan_run().await;
    let (code, why) = cancel_with(
        in_sre(&owner),
        run.clone(),
        from_site(Some("same-site"), true),
    )
    .await
    .err()
    .expect("refused");
    assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
    assert!(
        why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
        "{why}"
    );
    assert!(!cancelled(&state, &run).await, "not cancelled");
    let _ = cancel_with(
        in_sre(&owner),
        run.clone(),
        from_site(Some("same-site"), false),
    )
    .await
    .unwrap();
    assert!(cancelled(&state, &run).await);

    // The proposer, an admin: each cancels.
    for who in [in_sre(&owner), admin()] {
        let run = plan_run().await;
        let _ = cancel(who, run.clone()).await.unwrap();
        assert!(cancelled(&state, &run).await);
    }

    // A compiled run with no intent: an admin alone.
    let compiled = dagron_core::action::parse(EXAMPLE)
        .unwrap()
        .unwrap()
        .plan_run()
        .unwrap();
    let params: BTreeMap<String, String> = [
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "legacy"),
        ("replicas", "6"),
        (dagron_core::action::INTENT_PARAM, "none"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    let dag =
        dagron_core::dag::DagGraph::from_compiled_yaml_with_params(&compiled, &params).unwrap();
    let legacy = dagron_core::db::create_run(&state.write_pool, &dag, compiled.yaml())
        .await
        .unwrap();
    let (code, _) = cancel(in_sre(&owner), legacy.clone())
        .await
        .err()
        .expect("refused");
    assert_eq!(code, StatusCode::FORBIDDEN);
    let _ = cancel(admin(), legacy.clone()).await.unwrap();
    assert!(cancelled(&state, &legacy).await);

    // An ordinary run: anyone, as before.
    let yaml = format!(
        "name: plain-{}\ntasks:\n  - name: a\n    command: [\"true\"]\n",
        fresh("w")
    );
    let plain = dagron_core::dag::DagGraph::from_yaml(&yaml).unwrap();
    let ordinary = dagron_core::db::create_run(&state.write_pool, &plain, &yaml)
        .await
        .unwrap();
    let _ = cancel(caller_named(&fresh("other")), ordinary.clone())
        .await
        .unwrap();
    assert!(cancelled(&state, &ordinary).await);
}

/// A run that is one intent's plan run and another's apply run is the
/// cancel of neither proposer alone: each is refused (`403 action_run:`),
/// whichever row a read would find first, and an admin cancels it.
#[tokio::test]
async fn a_run_two_intents_answer_for_is_cancelled_by_an_admin_alone() {
    use crate::routes::control;
    let Some(state) = test_state("action-cancel-two").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (a, b) = (fresh("a"), fresh("b"));
    let (_, Json(va)) = propose_as(
        &state,
        caller_named(&a),
        &wf,
        None,
        scale(&fresh("t"), json!(6)),
    )
    .await
    .unwrap();
    let run = va["plan_run"].as_str().unwrap().to_string();
    let (_, Json(vb)) = propose_as(
        &state,
        caller_named(&b),
        &wf,
        None,
        scale(&fresh("t"), json!(6)),
    )
    .await
    .unwrap();
    // B's apply run is A's plan run.
    sqlx::query("UPDATE action_intents SET apply_run_id = $2 WHERE id = $1")
        .bind(vb["intent_id"].as_str().unwrap())
        .bind(&run)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let cancel = |who: AuthUser| {
        let (state, run) = (state.clone(), run.clone());
        async move { control::cancel_run(who, State(state), Path(run), by_token()).await }
    };
    for who in [&a, &b] {
        let (code, why) = cancel(caller_named(who)).await.err().expect("refused");
        assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
        assert!(
            why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
            "{why}"
        );
        assert!(!cancelled(&state, &run).await, "not {who}'s alone");
    }
    let admin = AuthUser(SessionClaims {
        sub: fresh("admin"),
        groups: vec!["admin".into()],
        ..caller().0
    });
    let _ = cancel(admin).await.unwrap();
    assert!(cancelled(&state, &run).await);
}

/// A gate of a run compiled from an action workflow is not approved or
/// rejected through the run routes, by anyone, an admin among them: `409`,
/// the body starting `action_run:`, until A4.2 answers it through its
/// intent. An ordinary run's gate routes are as before.
#[tokio::test]
async fn an_action_runs_gate_is_not_answered_through_the_run_routes() {
    use crate::routes::control;
    let Some(state) = test_state("action-gate-refused").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let run = v["plan_run"].as_str().unwrap().to_string();
    let tid: String = sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1 LIMIT 1")
        .bind(&run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    let admin = || {
        AuthUser(SessionClaims {
            sub: fresh("admin"),
            groups: vec!["admin".into()],
            ..caller().0
        })
    };
    for approve in [true, false] {
        for who in [caller(), admin()] {
            let path = Path((run.clone(), tid.clone()));
            let got = if approve {
                control::approve_task(who, State(state.clone()), path, HeaderMap::new(), None).await
            } else {
                control::reject_task(who, State(state.clone()), path, HeaderMap::new(), None).await
            };
            let (code, why) = got.err().expect("refused");
            assert_eq!(code, StatusCode::CONFLICT, "{why}");
            assert!(
                why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
                "{why}"
            );
            assert!(why.contains("answered through its intent"), "{why}");
        }
        // A viewer and an agent are told no first (403), before anything
        // of the run is said.
        let agent = AuthUser(SessionClaims {
            sub: format!("{}a1", crate::auth::AGENT_PREFIX),
            ..caller().0
        });
        for who in [viewer(), agent] {
            let path = Path((run.clone(), tid.clone()));
            let got = if approve {
                control::approve_task(who, State(state.clone()), path, HeaderMap::new(), None).await
            } else {
                control::reject_task(who, State(state.clone()), path, HeaderMap::new(), None).await
            };
            let (code, why) = got.err().expect("refused");
            assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
            assert!(why.contains("a viewer or an agent"), "{why}");
        }
    }
    // A task the compiled run has not: the route's 404 first, whoever asks.
    for who in [caller(), viewer()] {
        let (code, why) = control::approve_task(
            who,
            State(state.clone()),
            Path((run.clone(), fresh("no-task"))),
            HeaderMap::new(),
            None,
        )
        .await
        .err()
        .expect("no such task");
        assert_eq!(code, StatusCode::NOT_FOUND, "{why}");
    }
    // An ordinary run: not refused as an action run (a task it has not is
    // the route's 404).
    let yaml = format!(
        "name: plain-{}\ntasks:\n  - name: a\n    command: [\"true\"]\n",
        fresh("w")
    );
    let plain = dagron_core::dag::DagGraph::from_yaml(&yaml).unwrap();
    let ordinary = dagron_core::db::create_run(&state.write_pool, &plain, &yaml)
        .await
        .unwrap();
    let (code, why) = control::approve_task(
        admin(),
        State(state.clone()),
        Path((ordinary, fresh("no-task"))),
        HeaderMap::new(),
        None,
    )
    .await
    .err()
    .expect("no such task");
    assert_eq!(code, StatusCode::NOT_FOUND, "{why}");
}

/// Another task of the plan run (`preconditions`, `snapshot`) cannot write
/// the `plan` task's plan through its own door: a credential writes its own
/// task's artifacts alone (`403`), and nothing is written.
#[tokio::test]
async fn another_task_cannot_write_the_plan() {
    use axum::http::HeaderValue;
    let Some(state) = test_state("action-plan-door-other").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let run = v["plan_run"].as_str().unwrap();
    for other in ["preconditions", "snapshot"] {
        let task: dagron_core::models::TaskRun =
            sqlx::query_as("SELECT * FROM task_runs WHERE run_id = $1 AND name = $2")
                .bind(run)
                .bind(other)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        let token = dagron_core::artifact_api::credential(&state.write_pool, &task, Some(60))
            .await
            .unwrap();
        set_task(&state, run, other, "running").await;
        for name in ["plan.json", "plan.sha256"] {
            let mut headers = HeaderMap::new();
            headers.insert(
                axum::http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            );
            let (code, why) = crate::routes::task_artifacts::put(
                State(state.clone()),
                headers,
                Path(("plan".to_string(), name.to_string())),
                axum::body::Body::from("{}"),
            )
            .await
            .unwrap_err();
            assert_eq!(code, StatusCode::FORBIDDEN, "{other} {name}: {why}");
            assert!(why.contains("writes its own artifacts alone"), "{why}");
        }
        assert!(
            artifacts::indexed_sha256(&state, &at(run, "plan", "plan.json"))
                .await
                .unwrap()
                .is_none(),
            "nothing written"
        );
    }
}

/// Every `action.*` event of one intent is stamped in one form (to the
/// microsecond, `Z`): their `created_at` texts are of one length, and sort
/// as they were written.
#[tokio::test]
async fn an_intent_s_events_are_stamped_in_one_form() {
    let Some(state) = test_state("action-event-stamps").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    assert_eq!(read(&state, id).await["state"], "awaiting_execute");
    withdraw_as(&state, caller(), id).await.unwrap();
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT event_type, created_at FROM event_outbox
          WHERE run_id = $1 AND event_type LIKE 'action.%' ORDER BY created_at",
    )
    .bind(run)
    .fetch_all(&state.write_pool)
    .await
    .unwrap();
    let kinds: Vec<&str> = rows.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "action.proposed",
            "action.planned",
            "action.decided",
            "action.withdrawn"
        ],
        "in the order written"
    );
    for (kind, at) in &rows {
        assert_eq!(
            at.len(),
            "2026-01-01T00:00:00.000000Z".len(),
            "{kind}: {at}"
        );
        assert!(at.ends_with('Z'), "{kind}: {at}");
    }
    // The intent's own times too.
    let (created, updated, expires): (String, String, String) = sqlx::query_as(
        "SELECT created_at, updated_at, plan_expires_at FROM action_intents WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    for at in [created, updated, expires] {
        assert_eq!(at.len(), "2026-01-01T00:00:00.000000Z".len(), "{at}");
    }
}

/// A plan run that ended with no end time written is waited for from when
/// the sweeper first saw it ended (`plan_run_ended_seen_at`, written once),
/// never from the proposal: an intent proposed long ago is not refused at
/// its first sweep, and later sweeps do not move the mark.
#[tokio::test]
async fn a_run_with_no_end_time_is_waited_for_from_when_it_was_seen_ended() {
    let Some(base) = test_state("action-grace-no-end").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    let long_ago = intents::stamp(chrono::Utc::now() - chrono::TimeDelta::seconds(LONG_AGO));
    end_run(&state, run, "succeeded").await;
    sqlx::query("UPDATE workflow_runs SET finished_at = NULL WHERE id = $1")
        .bind(run)
        .execute(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE action_intents SET created_at = $2 WHERE id = $1")
        .bind(id)
        .bind(&long_ago)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let seen = || async {
        dagron_core::db::action_intent(&state.write_pool, id)
            .await
            .unwrap()
            .unwrap()
            .plan_run_ended_seen_at
    };
    // Not seen yet: as just ended, so the missing plan is waited for, and
    // the mark is written.
    let got = read(&state, id).await;
    assert_eq!(got["state"], "proposed", "{got}");
    assert_eq!(events(&state, run).await, ["action.proposed"]);
    let first = seen().await.expect("the mark is written");
    // A second sweep keeps it.
    assert_eq!(read(&state, id).await["state"], "proposed");
    assert_eq!(seen().await.as_deref(), Some(first.as_str()));
    // Seen ended long ago: past the grace, refused.
    sqlx::query("UPDATE action_intents SET plan_run_ended_seen_at = $2 WHERE id = $1")
        .bind(id)
        .bind(&long_ago)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let got = read(&state, id).await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "plan_missing"),
        "{got}"
    );
}

/// A withdrawal reads the clock under the intent's lock: one that waited
/// for the lock while another wrote the intent is stamped after that write.
#[tokio::test]
async fn a_withdrawal_is_stamped_after_what_held_the_lock() {
    let Some(state) = test_state("action-withdraw-clock").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let id = v["intent_id"].as_str().unwrap().to_string();
    // The withdraw's pool names its connections so (`test_state`), which is
    // what the poll below looks for.
    let named: String = sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(named, "action-withdraw-clock");
    let mut tx = state.write_pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM action_intents WHERE id = $1 FOR UPDATE")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let withdrawal = {
        let (pool, id) = (state.write_pool.clone(), id.clone());
        tokio::spawn(async move { dagron_core::db::withdraw_intent(&pool, &id, "someone").await })
    };
    // Until the withdrawal waits on the intent's lock: a backend of this
    // test's (its application name) waiting on a lock, as Postgres says,
    // asked every 20 ms for at most 10 s.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity
              WHERE application_name = 'action-withdraw-clock'
                AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE%'",
        )
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
        if waiting > 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the withdrawal never waited on the intent's lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // What held the lock writes the intent, and commits.
    let held = intents::stamp(chrono::Utc::now());
    sqlx::query("UPDATE action_intents SET updated_at = $2 WHERE id = $1")
        .bind(&id)
        .bind(&held)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        withdrawal.await.unwrap().unwrap(),
        dagron_core::db::Withdrawal::Withdrawn
    );
    let stamped: String = sqlx::query_scalar("SELECT updated_at FROM action_intents WHERE id = $1")
        .bind(&id)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    let at = |s: &str| chrono::DateTime::parse_from_rfc3339(s).unwrap();
    assert!(at(&stamped) >= at(&held), "{stamped} before {held}");
}

// ── Execute, the apply run's plan and its gate (A4.2) ──────────────────────

/// An intent proposed by `who` and settled `awaiting_execute` from a plan
/// of its own: `(intent, plan run, plan's digest, the plan's bytes)`.
async fn ready_as(
    state: &AppState,
    who: AuthUser,
    wf: &str,
    target: &str,
) -> (String, String, String, Vec<u8>) {
    let (_, Json(v)) = propose_as(
        state,
        AuthUser(who.0.clone()),
        wf,
        None,
        scale(target, json!(6)),
    )
    .await
    .unwrap_or_else(|(c, Json(e))| panic!("refused {c}: {e}"));
    let id = v["intent_id"].as_str().unwrap().to_string();
    let run = v["plan_run"].as_str().unwrap().to_string();
    let plan = plan_doc(&v);
    put_plan(state, &run, &plan).await;
    end_run(state, &run, "succeeded").await;
    let got = read_as(state, who, &id).await;
    assert_eq!(got["state"], "awaiting_execute", "{got}");
    assert!(
        got["executed_by"].is_null() && got["executed_at"].is_null(),
        "{got}"
    );
    let digest = dagron_crypto::bundle::sha256_hex(&plan);
    (id, run, digest, plan)
}

async fn execute_with(
    state: &AppState,
    who: AuthUser,
    id: &str,
    body: Value,
    headers: HeaderMap,
) -> Result<(StatusCode, Value), (StatusCode, Value)> {
    execute(
        who,
        State(state.clone()),
        Path(id.to_string()),
        headers,
        axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
    )
    .await
    .map(|(code, Json(v))| (code, v))
    .map_err(|(code, Json(e))| (code, e))
}

async fn execute_as(
    state: &AppState,
    who: AuthUser,
    id: &str,
    digest: &str,
) -> Result<(StatusCode, Value), (StatusCode, Value)> {
    execute_with(
        state,
        who,
        id,
        json!({ "plan_digest": digest }),
        headers(None),
    )
    .await
}

fn refused_code(e: &(StatusCode, Value)) -> (StatusCode, &str) {
    (e.0, e.1["refusal"]["code"].as_str().unwrap_or_default())
}

fn admin_named(sub: &str) -> AuthUser {
    AuthUser(SessionClaims {
        sub: sub.to_string(),
        groups: vec!["admin".into()],
        ..caller().0
    })
}

async fn intent_state(state: &AppState, id: &str) -> String {
    dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap()
        .state
}

/// An intent awaiting execute is executed by its proposer into its apply
/// run: compiled with the decision's gate, keyed by its target, bound to
/// its plan run and digest, marked as the intent's, the intent moved to
/// `awaiting_approval` with `action.executed`. Again is the same apply run,
/// and nothing new; the provenance mark holds for the plan and the apply
/// run and for no other run.
#[tokio::test]
async fn an_intent_is_executed_into_its_apply_run() {
    let Some(base) = test_state("action-execute").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let target = fresh("web");
    let (id, plan_run, digest, _) = ready_as(&state, caller(), &wf, &target).await;

    let (code, v) = execute_as(&state, caller(), &id, &digest).await.unwrap();
    assert_eq!(code, StatusCode::ACCEPTED, "{v}");
    assert_eq!(v["state"], "awaiting_approval", "{v}");
    // Who executed it, and when, are shown.
    assert_eq!(v["executed_by"], caller().0.sub.as_str(), "{v}");
    let at = v["executed_at"].as_str().unwrap();
    assert!(
        at.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(at).is_ok(),
        "{at}"
    );
    assert_eq!(read(&state, &id).await["executed_at"], at);
    let apply = v["apply_run"].as_str().unwrap().to_string();
    let (name, key, mark, params): (String, Option<String>, Option<String>, String) =
        sqlx::query_as(
            "SELECT d.name, r.concurrency_key, r.action_intent_id, r.parameters
               FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
              WHERE r.id = $1",
        )
        .bind(&apply)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(name, dagron_core::action::APPLY_DAG);
    assert_eq!(
        key.as_deref(),
        Some(format!("k8s:shop/Deployment/{target}").as_str())
    );
    assert_eq!(mark.as_deref(), Some(id.as_str()));
    let params: BTreeMap<String, String> = serde_json::from_str(&params).unwrap();
    assert_eq!(params["plan_run"], plan_run);
    assert_eq!(params["plan_digest"], digest);
    assert_eq!(params["intent_id"], id);
    // The gate is the decision's.
    let gate: String =
        sqlx::query_scalar("SELECT input FROM task_runs WHERE run_id = $1 AND name = 'approve'")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let gate: Value = serde_json::from_str(&gate).unwrap();
    assert_eq!(gate["approvers"], json!(["group:sre-oncall"]));
    assert_eq!(gate["approval_timeout_secs"], 900);
    assert_eq!(events(&state, &apply).await, ["action.executed"]);

    // Again, by its proposer or an admin: the same, and nothing new.
    for who in [caller(), admin_named(&fresh("admin"))] {
        let (code, again) = execute_as(&state, who, &id, &digest).await.unwrap();
        assert_eq!(code, StatusCode::OK);
        assert_eq!(again["apply_run"], apply.as_str());
    }
    let applies: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs WHERE action_intent_id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(applies, 2, "its plan run and its one apply run");
    assert_eq!(events(&state, &apply).await, ["action.executed"]);

    // The mark holds for the intent's two runs, and for no other.
    let mark_of = |run: String| {
        let pool = state.write_pool.clone();
        async move {
            dagron_core::db::action_run_intent(&pool, &run)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        mark_of(plan_run.clone()).await.as_deref(),
        Some(id.as_str())
    );
    assert_eq!(mark_of(apply.clone()).await.as_deref(), Some(id.as_str()));
    // A run marked with an intent that is not its own.
    let (other, ..) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let other_run: String =
        sqlx::query_scalar("SELECT plan_run_id FROM action_intents WHERE id = $1")
            .bind(&other)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    sqlx::query("UPDATE workflow_runs SET action_intent_id = $2 WHERE id = $1")
        .bind(&other_run)
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(mark_of(other_run.clone()).await, None);
    // A compiled run no intent made.
    sqlx::query("UPDATE workflow_runs SET action_intent_id = NULL WHERE id = $1")
        .bind(&other_run)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(mark_of(other_run).await, None);
}

/// Every refusal of an execute, and what each leaves: the intent as it
/// was, but where it is refused for good (its plan's time, its action
/// changed).
#[tokio::test]
async fn an_execute_is_refused_as_it_must_be() {
    let Some(base) = test_state("action-execute-refused").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let body = json!({ "plan_digest": digest });

    // Who: an agent, a viewer, a cookie session from elsewhere, another
    // proposer.
    let agent = AuthUser(SessionClaims {
        sub: format!("{}a1", crate::auth::AGENT_PREFIX),
        ..caller().0
    });
    let e = execute_as(&state, agent, &id, &digest).await.unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::FORBIDDEN, refusal::AGENT_NOT_GRANTED)
    );
    let e = execute_as(&state, viewer(), &id, &digest)
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "read_only"));
    for (site, cookie) in REFUSED_FROM {
        let e = execute_with(&state, caller(), &id, body.clone(), from_site(site, cookie))
            .await
            .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::FORBIDDEN, refusal::CROSS_SITE)
        );
    }
    let e = execute_as(&state, caller_named(&fresh("other")), &id, &digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::FORBIDDEN, refusal::NOT_THE_PROPOSER)
    );
    // Proposing off: nobody, an admin neither.
    let off = AppState {
        action_proposers: crate::auth::ActionProposers::Off,
        ..state.clone()
    };
    for who in [caller(), admin_named(&fresh("admin"))] {
        let e = execute_as(&off, who, &id, &digest).await.unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::FORBIDDEN, refusal::ACTIONS_DISABLED)
        );
    }
    // Its proposer, no longer among the proposers: refused.
    let groups = AppState {
        action_proposers: crate::auth::ActionProposers::Groups(vec!["sre".into()]),
        ..state.clone()
    };
    let e = execute_as(&groups, caller(), &id, &digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::FORBIDDEN, refusal::PROPOSER_NOT_ALLOWED)
    );
    // An unknown intent; a body that is not the digest.
    let e = execute_as(&state, caller(), &fresh("nope"), &digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::NOT_FOUND, refusal::INTENT_UNKNOWN)
    );
    for bad in [
        json!({}),
        json!({ "plan_digest": "abc" }),
        json!({ "plan_digest": "z".repeat(64) }),
        json!({ "plan_digest": digest, "force": true }),
        json!(digest),
    ] {
        let e = execute_with(&state, caller(), &id, bad.clone(), headers(None))
            .await
            .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::BAD_REQUEST, refusal::REQUEST_INVALID),
            "{bad}"
        );
    }
    // Another digest: refused, naming the intent's, and left as it was.
    let e = execute_as(&state, caller(), &id, &"0".repeat(64))
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::PLAN_DIGEST_MISMATCH)
    );
    assert_eq!(e.1["refusal"]["detail"]["plan_digest"], digest.as_str());
    assert_eq!(intent_state(&state, &id).await, "awaiting_execute");
    // Its workflow paused: refused, and left as it was.
    sqlx::query("UPDATE workflows SET state = 'paused' WHERE name = $1")
        .bind(&wf)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = execute_as(&state, caller(), &id, &digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::ACTION_NOT_ACTIVE)
    );
    assert_eq!(intent_state(&state, &id).await, "awaiting_execute");
    sqlx::query("UPDATE workflows SET state = 'active' WHERE name = $1")
        .bind(&wf)
        .execute(&state.write_pool)
        .await
        .unwrap();

    // Not awaiting execute: a proposed one.
    let (_, Json(v)) = propose_as(&state, caller(), &wf, None, scale(&fresh("web"), json!(6)))
        .await
        .unwrap();
    let proposed = v["intent_id"].as_str().unwrap();
    let e = execute_as(&state, caller(), proposed, &digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::NOT_EXECUTABLE)
    );
    assert_eq!(e.1["refusal"]["detail"]["state"], "proposed");

    // Past its plan's time: refused, and the intent refused so for good.
    let (late, late_run, late_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(&late)
        .bind(intents::stamp(
            chrono::Utc::now() - chrono::TimeDelta::seconds(1),
        ))
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = execute_as(&state, caller(), &late, &late_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::PLAN_EXPIRED)
    );
    let got = read(&state, &late).await;
    assert_eq!(
        (got["state"].as_str(), refusal_of(&got).as_str()),
        (Some("refused"), "plan_expired")
    );
    assert_eq!(
        events(&state, &late_run).await.last().map(String::as_str),
        Some("action.refused")
    );
    let e = execute_as(&state, caller(), &late, &late_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::NOT_EXECUTABLE)
    );

    // The workflow's history, as a save writes it (`lifecycle::record_version`):
    // version 1 is the spec as saved.
    let (wf_id, spec): (String, String) =
        sqlx::query_as("SELECT id, spec FROM workflows WHERE name = $1")
            .bind(&wf)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let save_version = |spec: String| {
        let (pool, wf_id, wf) = (state.write_pool.clone(), wf_id.clone(), wf.clone());
        async move {
            sqlx::query("UPDATE workflows SET spec = $2 WHERE id = $1")
                .bind(&wf_id)
                .bind(&spec)
                .execute(&pool)
                .await
                .unwrap();
            let mut conn = pool.acquire().await.unwrap();
            crate::routes::lifecycle::record_version(&mut conn, &wf_id, &wf, &spec, None)
                .await
                .unwrap()
        }
    };
    assert_eq!(save_version(spec.clone()).await, 1);
    // Edited after the proposal: the intent runs the version it was
    // proposed under, which is still there, as it was.
    let (kept, _, kept_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    assert_eq!(save_version(format!("{spec}\n# edited once\n")).await, 2);
    let (code, _) = execute_as(&state, caller(), &kept, &kept_digest)
        .await
        .unwrap();
    assert_eq!(code, StatusCode::ACCEPTED);
    // Its version's spec is not what it was at the proposal (its digest
    // another): refused for good.
    let (changed, _, changed_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    sqlx::query(
        "UPDATE workflow_versions SET spec = spec || E'\\n# rewritten\\n'
          WHERE workflow_id = $1 AND version = 2",
    )
    .bind(&wf_id)
    .execute(&state.write_pool)
    .await
    .unwrap();
    let e = execute_as(&state, caller(), &changed, &changed_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::ACTION_CHANGED)
    );
    assert_eq!(intent_state(&state, &changed).await, "refused");
    // Its version gone, and the workflow moved on: refused for good too.
    let (gone, _, gone_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let gone_version: i64 =
        sqlx::query_scalar("SELECT workflow_version FROM action_intents WHERE id = $1")
            .bind(&gone)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    sqlx::query("DELETE FROM workflow_versions WHERE workflow_id = $1 AND version = $2")
        .bind(&wf_id)
        .bind(gone_version)
        .execute(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE workflows SET version = version + 1 WHERE id = $1")
        .bind(&wf_id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = execute_as(&state, caller(), &gone, &gone_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::ACTION_CHANGED)
    );
    assert_eq!(intent_state(&state, &gone).await, "refused");
    // Nothing was made for any of them.
    let made: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM action_intents WHERE id = ANY($1) AND apply_run_id IS NOT NULL",
    )
    .bind(vec![
        id.clone(),
        late.clone(),
        changed.clone(),
        gone.clone(),
        proposed.to_string(),
    ])
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(made, 0);
}

/// An apply run holds its target: a second intent on it is refused
/// `target_locked`, naming the run that holds it, and is left awaiting
/// execute, to execute once the first has ended. (Its first intent has ended
/// while its run still goes, a cancel not yet taken: two open on one target
/// are refused `target_shared` before the lock is asked.)
#[tokio::test]
async fn an_execute_on_a_held_target_is_refused_and_left() {
    let Some(base) = test_state("action-execute-locked").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let target = fresh("web");
    let (first, _, first_digest, _) = ready_as(&state, caller(), &wf, &target).await;
    let (_, v) = execute_as(&state, caller(), &first, &first_digest)
        .await
        .unwrap();
    let holder = v["apply_run"].as_str().unwrap().to_string();
    sqlx::query("UPDATE action_intents SET state = 'refused' WHERE id = $1")
        .bind(&first)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (second, _, second_digest, _) =
        ready_as(&state, caller_named(&fresh("p")), &wf, &target).await;
    let second_owner: String =
        sqlx::query_scalar("SELECT principal FROM action_intents WHERE id = $1")
            .bind(&second)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let e = execute_as(&state, caller_named(&second_owner), &second, &second_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, refusal::TARGET_LOCKED)
    );
    assert_eq!(e.1["refusal"]["detail"]["held_by"], json!([holder]));
    assert_eq!(intent_state(&state, &second).await, "awaiting_execute");
    // The holder ends: the second executes.
    end_run(&state, &holder, "failed").await;
    let (code, _) = execute_as(&state, caller_named(&second_owner), &second, &second_digest)
        .await
        .unwrap();
    assert_eq!(code, StatusCode::ACCEPTED);
}

/// A task's credential for `task` of `run`, its task set running.
async fn task_token(state: &AppState, run: &str, task: &str) -> String {
    let row: dagron_core::models::TaskRun =
        sqlx::query_as("SELECT * FROM task_runs WHERE run_id = $1 AND name = $2")
            .bind(run)
            .bind(task)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    sqlx::query("UPDATE task_runs SET status = 'running' WHERE id = $1")
        .bind(&row.id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    dagron_core::artifact_api::credential(&state.write_pool, &row, Some(60))
        .await
        .unwrap()
}

async fn plan_of_run(
    state: &AppState,
    token: &str,
    run: &str,
    task: &str,
    name: &str,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let mut h = HeaderMap::new();
    h.insert("authorization", format!("Bearer {token}").parse().unwrap());
    let got = crate::routes::task_artifacts::get_from_run(
        State(state.clone()),
        h,
        Path((run.to_string(), task.to_string(), name.to_string())),
    )
    .await?;
    Ok(axum::body::to_bytes(got.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec())
}

/// An apply run's `plan` task reads its own intent's plan run's plan, and
/// nothing else of another run: no other task of it, no task of another
/// run, no other file, no other run. Bytes that are not the decided digest
/// are refused; bytes the store no longer has are served from the
/// decision's copy.
#[tokio::test]
async fn an_apply_run_reads_its_own_plan_alone() {
    let Some(base) = test_state("action-plan-route").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, plan_run, digest, plan) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let (_, v) = execute_as(&state, caller(), &id, &digest).await.unwrap();
    let apply = v["apply_run"].as_str().unwrap().to_string();
    let token = task_token(&state, &apply, "plan").await;
    let served = || {
        let m = sweep::metrics();
        (
            m.plan_served_store
                .load(std::sync::atomic::Ordering::Relaxed),
            m.plan_served_decision
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    };

    let before = served();
    assert_eq!(
        plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
            .await
            .unwrap(),
        plan
    );
    // Counted by where it came from (`dagron_action_plan_served_total`):
    // the store. (At least: the counters are the process's, and other
    // tests read plans beside this one.)
    assert!(served().0 > before.0);
    // Another file, another task, another run.
    let (other, other_run, ..) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let _ = other;
    for (run, task, name) in [
        (plan_run.as_str(), "plan", "plan.sha256"),
        (plan_run.as_str(), "snapshot", "snapshot.json"),
        (other_run.as_str(), "plan", "plan.json"),
        (apply.as_str(), "plan", "plan.json"),
    ] {
        let e = plan_of_run(&state, &token, run, task, name)
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::FORBIDDEN, "{run}/{task}/{name}: {}", e.1);
    }
    // Another task of the apply run, and the plan run's own task.
    let drift = task_token(&state, &apply, "drift_check").await;
    let e = plan_of_run(&state, &drift, &plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    let own = task_token(&state, &other_run, "plan").await;
    let e = plan_of_run(&state, &own, &plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    // A replica with no store: the decision's copy, counted so.
    let before = served();
    assert_eq!(
        plan_of_run(&base, &token, &plan_run, "plan", "plan.json")
            .await
            .unwrap(),
        plan
    );
    assert!(served().1 > before.1);
    // Once retention has dropped the decision's copy too, nothing is served.
    sqlx::query("UPDATE action_decisions SET plan = NULL WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = plan_of_run(&base, &token, &plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::NOT_FOUND, "{}", e.1);
    // The store's copy is still served where it is.
    assert_eq!(
        plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
            .await
            .unwrap(),
        plan
    );
    // Served while the apply may go ahead (at its gate, applying,
    // verifying), and refused once the intent is past that: withdrawn,
    // rejected, timed out, ended.
    let set = |to: &'static str| {
        let (pool, id) = (state.write_pool.clone(), id.clone());
        async move {
            sqlx::query("UPDATE action_intents SET state = $2 WHERE id = $1")
                .bind(&id)
                .bind(to)
                .execute(&pool)
                .await
                .unwrap();
        }
    };
    for live in ["applying", "verifying", "awaiting_approval"] {
        set(live).await;
        assert_eq!(
            plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
                .await
                .unwrap(),
            plan,
            "{live}"
        );
    }
    for ended in [
        "withdrawn",
        "rejected",
        "approval_timeout",
        "succeeded",
        "rolled_back",
    ] {
        set(ended).await;
        let e = plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::CONFLICT, "{ended}: {}", e.1);
        assert!(e.1.contains(ended), "{}", e.1);
    }
    // Withdrawn the way it is: refused too, for the intent's state (the
    // withdraw's cancel of the apply run would end the task's credential
    // as well; its task is set running again so that the state is what
    // answers).
    set("awaiting_approval").await;
    let _ = withdraw_as(&state, caller(), &id).await.unwrap();
    sqlx::query("UPDATE task_runs SET status = 'running' WHERE run_id = $1 AND name = 'plan'")
        .bind(&apply)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::CONFLICT, "{}", e.1);
    assert!(e.1.contains("withdrawn"), "{}", e.1);
    // Bytes that are not the plan decided on (an intent the apply may go
    // ahead for).
    set("awaiting_approval").await;
    put(&state, &plan_run, "plan", "plan.json", b"{\"other\":1}").await;
    let e = plan_of_run(&state, &token, &plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::CONFLICT, "{}", e.1);
}

/// `(approve, comment)` of the gate of `apply` by `who`, with `headers`;
/// the plan's digest given as the gate's `binds` ask.
async fn answer(
    state: &AppState,
    who: AuthUser,
    apply: &str,
    approve: bool,
    digest: &str,
    headers: HeaderMap,
) -> Result<control::ApprovalResponse, (StatusCode, String)> {
    use crate::routes::control;
    let tid: String =
        sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1 AND name = 'approve'")
            .bind(apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let body = Some(Json(control::DecisionBody {
        comment: Some("looked at it".into()),
        digests: [("plan/plan.json".to_string(), digest.to_string())].into(),
    }));
    let path = Path((apply.to_string(), tid));
    let got = if approve {
        control::approve_task(who, State(state.clone()), path, headers, body).await
    } else {
        control::reject_task(who, State(state.clone()), path, headers, body).await
    };
    got.map(|Json(v)| v)
}

/// An executed intent at its gate, the gate asking: `(intent, apply run,
/// digest)`, executed by `executor` for `proposer`'s intent.
async fn at_gate(
    state: &AppState,
    wf: &str,
    proposer: AuthUser,
    executor: AuthUser,
) -> (String, String, String) {
    let (id, _, digest, plan) = ready_as(state, proposer, wf, &fresh("web")).await;
    let (_, v) = execute_as(state, executor, &id, &digest).await.unwrap();
    let apply = v["apply_run"].as_str().unwrap().to_string();
    // The apply run's `plan` task brought the plan in, and the gate asks.
    crate::routes::artifact_index::put_recorded(state, &at(&apply, "plan", "plan.json"), &plan)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_runs SET status = 'awaiting_approval' WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .execute(&state.write_pool)
    .await
    .unwrap();
    (id, apply, digest)
}

/// An apply run's gate is answered through its intent: by a person among
/// the approvers its decision named, never its proposer, who executed it,
/// a viewer, an agent or anyone else, from this origin or with a token, and
/// only while the intent is at its gate. An approve moves the intent to
/// `applying`, a reject to `rejected`, each with its event; a gate rejected
/// for its time moves it to `approval_timeout` as it is read.
#[tokio::test]
async fn an_apply_run_s_gate_is_answered_through_its_intent() {
    let Some(base) = test_state("action-gate").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let in_group = |sub: &str, extra: &[&str]| {
        let mut groups = vec!["sre-oncall".to_string()];
        groups.extend(extra.iter().map(|g| g.to_string()));
        AuthUser(SessionClaims {
            sub: sub.to_string(),
            email: format!("{sub}@example.com"),
            groups,
            ..caller().0
        })
    };
    let proposer = fresh("proposer");
    let executor = fresh("admin");
    let approver = fresh("approver");
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        in_group(&proposer, &[]),
        in_group(&executor, &["admin"]),
    )
    .await;
    let refused = |e: (StatusCode, String), code: StatusCode| {
        assert_eq!(e.0, code, "{}", e.1);
        assert!(
            e.1.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
            "{}",
            e.1
        );
    };
    for approve in [true, false] {
        // Its proposer, who executed it, one not among the approvers, a
        // viewer among them, an agent.
        for who in [
            in_group(&proposer, &[]),
            in_group(&executor, &["admin"]),
            caller_named(&fresh("nobody")),
            in_group(&fresh("v"), &["viewer"]),
            in_group(&format!("{}x", crate::auth::AGENT_PREFIX), &[]),
        ] {
            let e = answer(&state, who, &apply, approve, &digest, by_token())
                .await
                .err()
                .expect("refused");
            refused(e, StatusCode::FORBIDDEN);
        }
        // An approver, by a cookie session from elsewhere.
        for (site, cookie) in REFUSED_FROM {
            let e = answer(
                &state,
                in_group(&approver, &[]),
                &apply,
                approve,
                &digest,
                from_site(site, cookie),
            )
            .await
            .err()
            .expect("refused");
            refused(e, StatusCode::FORBIDDEN);
        }
    }
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    // One not among the approvers is not told who is.
    let (_, why) = answer(
        &state,
        caller_named(&fresh("nobody")),
        &apply,
        true,
        &digest,
        by_token(),
    )
    .await
    .err()
    .expect("refused");
    assert!(why.contains("not among the approvers"), "{why}");
    assert!(!why.contains("sre-oncall"), "{why}");
    // An approver approves: the intent applies.
    let done = answer(
        &state,
        in_group(&approver, &[]),
        &apply,
        true,
        &digest,
        by_token(),
    )
    .await
    .unwrap();
    assert_eq!(done.resolution, "approved");
    assert_eq!(intent_state(&state, &id).await, "applying");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.approved"]
    );

    // Another, rejected.
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        in_group(&proposer, &[]),
        in_group(&proposer, &[]),
    )
    .await;
    let done = answer(
        &state,
        in_group(&approver, &[]),
        &apply,
        false,
        &digest,
        by_token(),
    )
    .await
    .unwrap();
    assert_eq!(done.resolution, "rejected");
    assert_eq!(intent_state(&state, &id).await, "rejected");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.rejected"]
    );

    // Another, withdrawn at its gate: its gate is answered no more, and
    // the gate is left as it was.
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        in_group(&proposer, &[]),
        in_group(&proposer, &[]),
    )
    .await;
    sqlx::query("UPDATE action_intents SET state = 'withdrawn' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = answer(
        &state,
        in_group(&approver, &[]),
        &apply,
        true,
        &digest,
        by_token(),
    )
    .await
    .err()
    .expect("refused");
    refused(e, StatusCode::CONFLICT);
    let gate: String =
        sqlx::query_scalar("SELECT status FROM task_runs WHERE run_id = $1 AND name = 'approve'")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(gate, "awaiting_approval");

    // Another, its gate rejected for its time: settled by the sweeper.
    let (id, apply, _) = at_gate(
        &state,
        &wf,
        in_group(&proposer, &[]),
        in_group(&proposer, &[]),
    )
    .await;
    sqlx::query(
        "UPDATE task_runs SET status = 'failed', decided_by = 'timeout' WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .execute(&state.write_pool)
    .await
    .unwrap();
    // A read alone settles nothing (an approver's, who reads it, as a
    // viewer).
    assert_eq!(
        look_as(&state, in_group(&approver, &["viewer"]), &id).await["state"],
        "awaiting_approval"
    );
    assert_eq!(
        read_as(&state, in_group(&approver, &["viewer"]), &id).await["state"],
        "approval_timeout"
    );
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.approval_timeout"]
    );
    // Read again: settled once, and audited once.
    assert_eq!(
        read_as(&state, in_group(&proposer, &[]), &id).await["state"],
        "approval_timeout"
    );
    // In the build that keeps an audit trail, the settling is a row, as a
    // plan's is: `SETTLE`, `action.approval_timeout`, the apply run.
    #[cfg(feature = "enterprise")]
    {
        let rows: Vec<(String, String, Option<String>)> =
            sqlx::query_as("SELECT method, action, run_id FROM audit_log WHERE path = $1")
                .bind(format!(
                    "/api/actions/intents/{id}/apply_run/{apply}/approval_timeout"
                ))
                .fetch_all(&state.write_pool)
                .await
                .unwrap();
        assert_eq!(
            rows,
            [(
                "SETTLE".to_string(),
                "action.approval_timeout".to_string(),
                Some(apply.clone())
            )]
        );
    }
}

/// A decision that names no approvers (one made before a workflow had to
/// name them) is answered by no one: an admin, an approver of anything
/// else, anyone is `403 action_run:` (an empty list is "anyone" to a plain
/// gate, which an action's gate never is). The gate times out as any does.
#[tokio::test]
async fn a_gate_whose_decision_names_no_approvers_is_answered_by_no_one() {
    let Some(base) = test_state("action-gate-nobody").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = fresh("proposer");
    let (id, _, digest, plan) = ready_as(&state, caller_named(&proposer), &wf, &fresh("web")).await;
    // Execute refuses such a decision before an apply run is made; so,
    // to reach the gate's own check, the decision is emptied once the
    // apply run is there.
    let (_, v) = execute_as(&state, caller_named(&proposer), &id, &digest)
        .await
        .unwrap();
    sqlx::query("UPDATE action_decisions SET approvers = '[]' WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let apply = v["apply_run"].as_str().unwrap().to_string();
    crate::routes::artifact_index::put_recorded(&state, &at(&apply, "plan", "plan.json"), &plan)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE task_runs SET status = 'awaiting_approval' WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .execute(&state.write_pool)
    .await
    .unwrap();
    for approve in [true, false] {
        // Each its own email: the proposer's (`caller`'s) would be refused
        // as the proposer's, before the approvers are asked.
        let own = |sub: String, groups: Vec<String>| {
            AuthUser(SessionClaims {
                email: format!("{sub}@example.com"),
                sub,
                groups,
                ..caller().0
            })
        };
        for who in [
            own(fresh("admin"), vec!["admin".into()]),
            own(fresh("anyone"), vec![]),
            own(fresh("oncall"), vec!["sre-oncall".into()]),
        ] {
            let (code, why) = answer(&state, who, &apply, approve, &digest, by_token())
                .await
                .err()
                .expect("refused");
            assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
            assert!(
                why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
                "{why}"
            );
            assert!(why.contains("names no approvers"), "{why}");
        }
    }
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    // Its time passes: settled as any gate's.
    sqlx::query(
        "UPDATE task_runs SET status = 'failed', decided_by = 'timeout' WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .execute(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(
        read_as(&state, caller_named(&proposer), &id).await["state"],
        "approval_timeout"
    );
}

/// A repeat of an execute: answered with the one apply run only for the
/// digest it was executed on (another is `plan_digest_mismatch`), and only
/// while the intent is at its gate or past it by its apply run; one
/// withdrawn, rejected, timed out or refused since is `not_executable`,
/// naming its state. Nothing new is made either way.
#[tokio::test]
async fn a_repeated_execute_is_answered_only_while_its_intent_lives() {
    let Some(base) = test_state("action-execute-repeat").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let (_, v) = execute_as(&state, caller(), &id, &digest).await.unwrap();
    let apply = v["apply_run"].as_str().unwrap().to_string();
    let set = |to: &'static str| {
        let (pool, id) = (state.write_pool.clone(), id.clone());
        async move {
            sqlx::query("UPDATE action_intents SET state = $2 WHERE id = $1")
                .bind(&id)
                .bind(to)
                .execute(&pool)
                .await
                .unwrap();
        }
    };
    for live in [
        "awaiting_approval",
        "applying",
        "verifying",
        "succeeded",
        "rolled_back",
        "rollback_failed",
    ] {
        set(live).await;
        let e = execute_as(&state, caller(), &id, &"0".repeat(64))
            .await
            .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::CONFLICT, refusal::PLAN_DIGEST_MISMATCH),
            "{live}"
        );
        let (code, again) = execute_as(&state, caller(), &id, &digest).await.unwrap();
        assert_eq!(code, StatusCode::OK, "{live}");
        assert_eq!(again["apply_run"], apply.as_str(), "{live}");
    }
    for ended in ["withdrawn", "rejected", "approval_timeout", "refused"] {
        set(ended).await;
        let e = execute_as(&state, caller(), &id, &digest)
            .await
            .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::CONFLICT, refusal::NOT_EXECUTABLE),
            "{ended}"
        );
        assert_eq!(e.1["refusal"]["detail"]["state"], ended);
    }
    let applies: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs WHERE action_intent_id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(applies, 2, "its plan run and its one apply run");
}

/// A decision that asks for an approval and names no approvers (one made
/// before an action had to name them) makes no apply run: execute is `409
/// action_invalid`, naming what is missing, and the intent is left
/// awaiting execute.
#[tokio::test]
async fn an_execute_of_a_decision_with_no_approvers_is_refused() {
    let Some(base) = test_state("action-execute-nobody").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    sqlx::query("UPDATE action_decisions SET approvers = '[]' WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    for who in [caller(), admin_named(&fresh("admin"))] {
        let e = execute_as(&state, who, &id, &digest).await.unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::CONFLICT, refusal::ACTION_INVALID)
        );
        assert_eq!(e.1["refusal"]["detail"]["missing"], "approvers");
    }
    assert_eq!(intent_state(&state, &id).await, "awaiting_execute");
    let made: Option<String> =
        sqlx::query_scalar("SELECT apply_run_id FROM action_intents WHERE id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(made, None);
}

/// An approve and a withdraw of one intent at its gate, at once: they
/// queue on the gate's row and the intent's (taken in one order by every
/// path), so neither is a `500` or a deadlock (`40P01`). One is made, and
/// the other is a coded refusal: the approve's `409 action_run:` where the
/// withdraw came first, the withdraw's `409 not_withdrawable` where the
/// approve did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_approve_and_a_withdraw_at_once_end_one_way() {
    let Some(base) = test_state("action-gate-race").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let approver = || {
        AuthUser(SessionClaims {
            sub: "race-approver".into(),
            email: "race-approver@example.com".into(),
            groups: vec!["sre-oncall".into()],
            ..caller().0
        })
    };
    let proposer = fresh("proposer");
    for round in 0..8 {
        let (id, apply, digest) = at_gate(
            &state,
            &wf,
            caller_named(&proposer),
            caller_named(&proposer),
        )
        .await;
        let (approved, withdrawn) = tokio::join!(
            answer(&state, approver(), &apply, true, &digest, by_token()),
            withdraw_as(&state, caller_named(&proposer), &id),
        );
        match (&approved, &withdrawn) {
            (Ok(_), Err((code, e))) => {
                assert_eq!(*code, StatusCode::CONFLICT, "{round}: {e}");
                assert_eq!(code_of(e), refusal::NOT_WITHDRAWABLE, "{round}: {e}");
                assert_eq!(intent_state(&state, &id).await, "applying");
            }
            (Err((code, why)), Ok(_)) => {
                assert_eq!(*code, StatusCode::CONFLICT, "{round}: {code} {why}");
                assert!(
                    why.starts_with(dagron_core::action::ACTION_RUN_PREFIX),
                    "{round}: {why}"
                );
                assert_eq!(intent_state(&state, &id).await, "withdrawn");
            }
            (a, w) => panic!(
                "{round}: both or neither made: approve {:?}, withdraw {:?}",
                a.as_ref().err(),
                w.as_ref().err()
            ),
        }
    }
}

/// What the execute checked before compiling is asked again under the
/// intent's lock, in the run's transaction: a workflow paused (or
/// retired) after the execute read it, or its spec changed, makes no apply
/// run. The window between the API's read and the transaction is stood for
/// by compiling the apply run as `execute` does, then changing the
/// workflow, then making the run (`db::create_apply_run_for_intent`).
#[tokio::test]
async fn the_workflow_is_held_to_what_was_compiled_under_the_lock() {
    use crate::routes::control;
    let Some(base) = test_state("action-execute-locked-wf").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, plan_run, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    // Compiled as execute compiles it, from the workflow as it reads now.
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let decision = dagron_core::db::action_decision(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let gate = intents::gate_of(&decision).unwrap();
    let spec: String = sqlx::query_scalar("SELECT spec FROM workflows WHERE name = $1")
        .bind(&wf)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    let compiled = dagron_core::action::check_yaml(&spec, None)
        .unwrap()
        .unwrap()
        .apply_run(gate.as_ref())
        .unwrap();
    let mut params: BTreeMap<String, String> = serde_json::from_str(&row.inputs).unwrap();
    params.insert(dagron_core::action::INTENT_PARAM.into(), id.clone());
    params.insert(dagron_core::action::PLAN_RUN_PARAM.into(), plan_run.clone());
    params.insert(
        dagron_core::action::PLAN_DIGEST_PARAM.into(),
        digest.clone(),
    );
    let dag = control::build_compiled_admitted(&state, &compiled, &params)
        .await
        .unwrap();
    let make = || {
        let (state, dag, compiled) = (state.clone(), dag.clone(), compiled.clone());
        let (id, digest) = (id.clone(), digest.clone());
        async move {
            let exec = intents::Execute {
                intent_id: &id,
                plan_digest: &digest,
                executed_by: "sub-actions",
                executed_by_email: Some("actions@example.com"),
                to: IntentState::AwaitingApproval,
            };
            let trigger = control::manual_trigger("actions@example.com");
            dagron_core::db::create_apply_run_for_intent(
                &state.write_pool,
                &dag,
                compiled.yaml(),
                "actions@example.com",
                &trigger,
                &exec,
            )
            .await
        }
    };
    let set = |sql: &'static str| {
        let (pool, wf) = (state.write_pool.clone(), wf.clone());
        async move {
            sqlx::query(sql).bind(&wf).execute(&pool).await.unwrap();
        }
    };
    // Paused, and retired, since: refused, the intent left as it was.
    for paused in ["paused", "retired"] {
        sqlx::query("UPDATE workflows SET state = $2 WHERE name = $1")
            .bind(&wf)
            .bind(paused)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let e = make().await.unwrap_err();
        assert_eq!(
            e.downcast_ref::<intents::ExecuteRefused>(),
            Some(&intents::ExecuteRefused::NotActive(paused.to_string())),
            "{e:#}"
        );
        assert_eq!(intent_state(&state, &id).await, "awaiting_execute");
    }
    set("UPDATE workflows SET state = 'active' WHERE name = $1").await;
    // Its spec changed since: refused as changed.
    set("UPDATE workflows SET spec = spec || E'\n# edited\n' WHERE name = $1").await;
    let e = make().await.unwrap_err();
    assert_eq!(
        e.downcast_ref::<intents::ExecuteRefused>(),
        Some(&intents::ExecuteRefused::Changed),
        "{e:#}"
    );
    let made: Option<String> =
        sqlx::query_scalar("SELECT apply_run_id FROM action_intents WHERE id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(made, None, "nothing made");
    // As it was compiled from: made.
    sqlx::query("UPDATE workflows SET spec = $2 WHERE name = $1")
        .bind(&wf)
        .bind(&spec)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let run = make().await.unwrap();
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    assert_eq!(
        dagron_core::db::action_run_intent(&state.write_pool, &run)
            .await
            .unwrap()
            .as_deref(),
        Some(id.as_str())
    );
}

/// A refusal for good (`plan_expired`, `action_changed`) is answered as
/// such only where it was written: where another request moved the intent
/// first, it is answered as the intent is now (`not_executable`, its
/// state), never with a refusal it was not given.
#[tokio::test]
async fn a_refusal_for_good_is_said_only_where_it_was_written() {
    let Some(base) = test_state("action-refuse-moved").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, _, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    // Withdrawn by another meanwhile: the row in hand is stale.
    let _ = withdraw_as(&state, caller(), &id).await.unwrap();
    let (code, Json(e)) = expired(&state, &row, "sub-actions").await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(code_of(&e), refusal::NOT_EXECUTABLE, "{e}");
    assert_eq!(e["refusal"]["detail"]["state"], "withdrawn");
    let (code, Json(e)) = action_changed(&state, &row, "sub-actions").await;
    assert_eq!(code_of(&e), refusal::NOT_EXECUTABLE, "{e}");
    assert_eq!(code, StatusCode::CONFLICT);
    assert_eq!(intent_state(&state, &id).await, "withdrawn");
    // Executed by another first (the row in hand still awaiting execute):
    // answered as a repeat is, 200 with its one apply run; withdrawn after,
    // 409 not_executable.
    let (raced, _, raced_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let stale = dagron_core::db::action_intent(&state.write_pool, &raced)
        .await
        .unwrap()
        .unwrap();
    let (_, v) = execute_as(&state, caller(), &raced, &raced_digest)
        .await
        .unwrap();
    let (code, Json(got)) = expired(&state, &stale, "sub-actions").await;
    assert_eq!(code, StatusCode::OK, "{got}");
    assert_eq!(got["apply_run"], v["apply_run"]);
    assert_eq!(got["state"], "awaiting_approval");
    let (code, Json(got)) = action_changed(&state, &stale, "sub-actions").await;
    assert_eq!(code, StatusCode::OK, "{got}");
    let _ = withdraw_as(&state, caller(), &raced).await.unwrap();
    let (code, Json(e)) = expired(&state, &stale, "sub-actions").await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, refusal::NOT_EXECUTABLE)
    );
    assert_eq!(e["refusal"]["detail"]["state"], "withdrawn");
    // Still awaiting execute: refused, and said so.
    let (other, _, _, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let row = dagron_core::db::action_intent(&state.write_pool, &other)
        .await
        .unwrap()
        .unwrap();
    let (code, Json(e)) = expired(&state, &row, "sub-actions").await;
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, refusal::PLAN_EXPIRED)
    );
    assert_eq!(intent_state(&state, &other).await, "refused");
}

/// An execute that found no room (`429`) while a repeat of it made the
/// apply run is answered as the repeat is: `200` with the one apply run,
/// for the same digest; another refusal, or another digest, stays as it
/// was.
#[tokio::test]
async fn a_raced_repeat_s_429_is_answered_with_the_apply_run() {
    let Some(base) = test_state("action-execute-raced").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let full = || {
        coded(
            refusal::INFLIGHT_CAP,
            (StatusCode::TOO_MANY_REQUESTS, "full".into()),
        )
    };
    // Not executed yet: the 429 stands.
    let e = executed_meanwhile(&state, &id, &digest, full())
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::TOO_MANY_REQUESTS);
    let (_, v) = execute_as(&state, caller(), &id, &digest).await.unwrap();
    let (code, Json(again)) = executed_meanwhile(&state, &id, &digest, full())
        .await
        .unwrap();
    assert_eq!(code, StatusCode::OK);
    assert_eq!(again["apply_run"], v["apply_run"]);
    // Another digest, or another refusal: as it was.
    let e = executed_meanwhile(&state, &id, &"0".repeat(64), full())
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::TOO_MANY_REQUESTS);
    let locked = refuse(
        StatusCode::CONFLICT,
        Refusal::new(refusal::TARGET_LOCKED, "held"),
    );
    let e = executed_meanwhile(&state, &id, &digest, locked)
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::CONFLICT);
}

/// An answer to a gate that timed out (or was failed by the engine) after
/// the intent was read at its gate: the gate's own update finds it no
/// longer asking, and the transaction, the intent's move with it, is
/// rolled back. `409`; the intent is never `applying`, and its next read
/// settles it `approval_timeout`.
#[tokio::test]
async fn an_answer_to_a_gate_that_timed_out_meanwhile_moves_nothing() {
    let Some(base) = test_state("action-gate-timed-out").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = fresh("proposer");
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    // The intent still at its gate (what `action_run_gate` reads), and the
    // gate rejected for its time.
    sqlx::query(
        "UPDATE task_runs SET status = 'failed', decided_by = 'timeout' WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .execute(&state.write_pool)
    .await
    .unwrap();
    // Neither the proposer nor who executed it (by subject or by email).
    let sub = fresh("approver");
    let approver = AuthUser(SessionClaims {
        email: format!("{sub}@example.com"),
        sub,
        groups: vec!["sre-oncall".into()],
        ..caller().0
    });
    let (code, why) = answer(&state, approver, &apply, true, &digest, by_token())
        .await
        .err()
        .expect("refused");
    assert_eq!(code, StatusCode::CONFLICT, "{why}");
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    assert_eq!(events(&state, &apply).await, ["action.executed"]);
    assert_eq!(
        read_as(&state, caller_named(&proposer), &id).await["state"],
        "approval_timeout"
    );
}

/// Its proposer and who executed it do not answer its gate by subject or
/// by email: approvers are named by email, so the same email under another
/// subject (a token beside a session), in any case, is the same person and
/// refused; another email, among the approvers, answers it.
#[tokio::test]
async fn the_proposer_and_executor_are_refused_by_email_too() {
    let Some(base) = test_state("action-gate-email").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let person = |sub: &str, email: &str, groups: &[&str]| {
        AuthUser(SessionClaims {
            sub: sub.to_string(),
            email: email.to_string(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            ..caller().0
        })
    };
    let (p, x) = (fresh("proposer"), fresh("executor"));
    let (p_email, x_email) = (format!("{p}@example.com"), format!("{x}@example.com"));
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        person(&p, &p_email, &["sre-oncall"]),
        person(&x, &x_email, &["admin", "sre-oncall"]),
    )
    .await;
    let stored: Option<String> =
        sqlx::query_scalar("SELECT executed_by_email FROM action_intents WHERE id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(stored.as_deref(), Some(x_email.as_str()));
    for (who, said) in [
        (
            person(&fresh("pat"), &p_email, &["sre-oncall"]),
            "its proposer",
        ),
        (
            person(
                &fresh("pat"),
                &p_email.to_ascii_uppercase(),
                &["sre-oncall"],
            ),
            "its proposer",
        ),
        (
            person(&fresh("pat"), &x_email, &["sre-oncall"]),
            "who executed it",
        ),
        (
            person(
                &fresh("pat"),
                &format!(" {} ", x_email.to_ascii_uppercase()),
                &["sre-oncall"],
            ),
            "who executed it",
        ),
    ] {
        for approve in [true, false] {
            let (code, why) = answer(
                &state,
                AuthUser(who.0.clone()),
                &apply,
                approve,
                &digest,
                by_token(),
            )
            .await
            .err()
            .expect("refused");
            assert_eq!(code, StatusCode::FORBIDDEN, "{why}");
            assert!(why.contains(said), "{said}: {why}");
        }
    }
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    // Another email: answered.
    let other = fresh("other");
    let done = answer(
        &state,
        person(&other, &format!("{other}@example.com"), &["sre-oncall"]),
        &apply,
        true,
        &digest,
        by_token(),
    )
    .await
    .unwrap();
    assert_eq!(done.resolution, "approved");
    assert_eq!(intent_state(&state, &id).await, "applying");
}

/// The engine's own timeout path (the function its gate-timeout sweep
/// calls, with the decider the sweep writes) rejects an apply run's gate,
/// and the intent's next read settles it `approval_timeout`: the marker
/// the settling looks for is the one the sweep writes
/// (`models::APPROVAL_TIMEOUT_DECIDER`).
#[tokio::test]
async fn the_engine_s_gate_timeout_settles_the_intent() {
    let Some(base) = test_state("action-gate-engine-timeout").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = fresh("proposer");
    let (id, apply, _) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    let gate: String =
        sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1 AND name = 'approve'")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    // As `db::resolve_expired_approvals` answers a gate past its time with
    // `approval_on_timeout: reject` (the compiled gate's).
    assert!(dagron_core::db::resolve_approval(
        &state.write_pool,
        &apply,
        &gate,
        false,
        Some(dagron_core::models::APPROVAL_TIMEOUT_DECIDER),
        Some("approval_timeout_secs (900s) elapsed; defaulted to reject"),
    )
    .await
    .unwrap());
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    assert_eq!(
        read_as(&state, caller_named(&proposer), &id).await["state"],
        "approval_timeout"
    );
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.approval_timeout"]
    );
}

// ── The sweeper (A4.3a) ─────────────────────────────────────────────────────

/// The record an apply run's `record` task leaves, for intent `id` and
/// the plan `digest`.
fn record_doc(id: &str, digest: &str, outcome: &str, quarantine: bool) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": intents::RECORD_SCHEMA,
        "intent": id,
        "outcome": outcome,
        "quarantine": quarantine,
        "plan": { "digest": digest },
        "drift": { "outcome": "refused", "reasons": ["spec.replicas moved"] },
    }))
    .unwrap()
}

/// An intent at its gate, then approved behind the API's back: `applying`,
/// its gate's task succeeded. `(intent, apply run, digest)`.
async fn applying(state: &AppState, wf: &str) -> (String, String, String) {
    let proposer = fresh("proposer");
    let (id, apply, digest) =
        at_gate(state, wf, caller_named(&proposer), caller_named(&proposer)).await;
    set_task(state, &apply, "approve", "succeeded").await;
    sqlx::query("UPDATE action_intents SET state = 'applying' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    (id, apply, digest)
}

/// The apply run's `record` ran and left `bytes`.
async fn recorded(state: &AppState, apply: &str, bytes: &[u8]) {
    put(state, apply, "record", "action.json", bytes).await;
    set_task(state, apply, "record", "succeeded").await;
}

/// The sweeper moves an executed intent on its apply run, from the tasks'
/// statuses and the record set by hand: `verifying` once applied, then
/// `succeeded` by the record, each move once, with its event, its verdict
/// and its audit line. A sweep while nothing moved writes nothing.
#[tokio::test]
async fn the_sweeper_moves_an_applied_intent_to_succeeded() {
    let Some(base) = test_state("action-sweep-apply").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, digest) = applying(&state, &wf).await;
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    assert_eq!(intent_state(&state, &id).await, "applying");

    set_task(&state, &apply, "apply", "succeeded").await;
    assert_eq!(read(&state, &id).await["state"], "verifying");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.verifying"]
    );
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);

    set_task(&state, &apply, "verify", "succeeded").await;
    recorded(
        &state,
        &apply,
        &record_doc(&id, &digest, "succeeded", false),
    )
    .await;
    end_run(&state, &apply, "succeeded").await;
    let got = read(&state, &id).await;
    assert_eq!(got["state"], "succeeded", "{got}");
    assert_eq!(got["verdict"]["outcome"], "succeeded", "{got}");
    assert_eq!(got["verdict"]["run_status"], "succeeded", "{got}");
    assert_eq!(got["verdict"]["quarantine"], false, "{got}");
    assert_eq!(got["refusal"], Value::Null);
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.verifying", "action.succeeded"]
    );
    // Final: the sweeper has nothing more to do with it.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    assert_eq!(events(&state, &apply).await.len(), 3);
    let payload: String = sqlx::query_scalar(
        "SELECT payload FROM event_outbox WHERE run_id = $1 AND event_type = 'action.succeeded'",
    )
    .bind(&apply)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    let payload: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["settled_by"], intents::SWEEPER);
    assert_eq!(payload["verdict"]["outcome"], "succeeded");
    #[cfg(feature = "enterprise")]
    {
        let rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT user_email, method, action, run_id FROM audit_log WHERE path = $1",
        )
        .bind(format!(
            "/api/actions/intents/{id}/apply_run/{apply}/succeeded"
        ))
        .fetch_all(&state.write_pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [(
                intents::SWEEPER.to_string(),
                "SETTLE".to_string(),
                "action.succeeded".to_string(),
                Some(apply.clone())
            )]
        );
    }

    // Applied, verified and recorded in one pass: through `verifying`, both
    // events written.
    let (id, apply, digest) = applying(&state, &wf).await;
    for task in ["apply", "verify"] {
        set_task(&state, &apply, task, "succeeded").await;
    }
    recorded(
        &state,
        &apply,
        &record_doc(&id, &digest, "succeeded", false),
    )
    .await;
    end_run(&state, &apply, "succeeded").await;
    assert_eq!(read(&state, &id).await["state"], "succeeded");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.verifying", "action.succeeded"]
    );
}

/// Each end of an apply run, by its record: undone, drifted, applied
/// nothing; and the ends that do not say what was done (cancelled, past
/// its deadline, a record that asks for quarantine, or none past the read
/// grace), which leave the intent `recovering`, its target held.
#[tokio::test]
async fn an_apply_run_s_end_moves_its_intent_as_its_record_says() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-sweep-ends").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let ended = |outcome: &'static str, quarantine: bool, status: &'static str| {
        let (state, wf) = (state.clone(), wf.clone());
        async move {
            let (id, apply, digest) = applying(&state, &wf).await;
            set_task(&state, &apply, "apply", "failed").await;
            recorded(
                &state,
                &apply,
                &record_doc(&id, &digest, outcome, quarantine),
            )
            .await;
            end_run(&state, &apply, status).await;
            let got = read(&state, &id).await;
            (got, apply)
        }
    };
    let (got, apply) = ended("rolled_back", false, "failed").await;
    assert_eq!(got["state"], "rolled_back", "{got}");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.rolled_back"]
    );
    let (got, apply) = ended("refused", false, "failed").await;
    assert_eq!(
        (got["state"].as_str().unwrap(), refusal_of(&got).as_str()),
        ("refused", "plan_drift"),
        "{got}"
    );
    assert_eq!(
        got["refusal"]["detail"]["reasons"],
        json!(["spec.replicas moved"])
    );
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.refused"]
    );
    let (got, _) = ended("not_applied", false, "failed").await;
    assert_eq!(refusal_of(&got), "not_applied", "{got}");
    // A record asking for quarantine with an end it knows: that end, the
    // target quarantined (A4.3b).
    for (outcome, end) in [
        ("rolled_back", "rolled_back"),
        ("rollback_failed", "rollback_failed"),
    ] {
        let (got, apply) = ended(outcome, true, "failed").await;
        assert_eq!(got["state"], end, "{got}");
        assert_eq!(
            events(&state, &apply).await,
            [
                "action.executed",
                format!("action.{end}").as_str(),
                "action.quarantined"
            ]
        );
    }
    for (outcome, quarantine, status) in [
        ("uncertain", true, "failed"),
        ("succeeded", false, "cancelled"),
    ] {
        let (got, apply) = ended(outcome, quarantine, status).await;
        assert_eq!(
            got["state"], "recovering",
            "{outcome} {quarantine} {status}: {got}"
        );
        assert_eq!(
            events(&state, &apply).await,
            ["action.executed", "action.recovering"]
        );
        assert!(
            got["verdict"]["reason"].as_str().unwrap().len() > 10,
            "{got}"
        );
    }

    // No record: waited for within the grace, `recovering` past it.
    let (id, apply, _) = applying(&state, &wf).await;
    set_task(&state, &apply, "record", "succeeded").await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &id).await["state"], "applying");
    end_run_ago(&state, &apply, "failed", LONG_AGO).await;
    assert_eq!(read(&state, &id).await["state"], "recovering");
    // Its record not run yet (still pending): waited for within the grace.
    let (id, apply, _) = applying(&state, &wf).await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &id).await["state"], "applying");
    // Its record skipped (it will never run): `recovering` at once.
    set_task(&state, &apply, "record", "skipped").await;
    let got = read(&state, &id).await;
    assert_eq!(got["state"], "recovering", "{got}");

    // A recovering intent holds its target, as an applying one does: the
    // next proposal on it is refused, and it is not withdrawn.
    let capped = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 1,
        },
        ..state.clone()
    };
    let name = got["inputs"]["name"].as_str().unwrap().to_string();
    let (code, Json(e)) = propose_as(&capped, caller(), &wf, None, scale(&name, json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "target_has_open_intent"),
        "{e}"
    );
    let (code, e) = withdraw_as(&state, admin_named("sweep-admin"), &id)
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "not_withdrawable")
    );

    // At its gate, its run ended (cancelled by hand): it applied nothing.
    let proposer = fresh("proposer");
    let (id, apply, _) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    end_run(&state, &apply, "cancelled").await;
    let got = read(&state, &id).await;
    assert_eq!(refusal_of(&got), "not_applied", "{got}");
    assert_eq!(
        events(&state, &apply).await,
        ["action.executed", "action.refused"]
    );
}

/// Two sweepers at once, and a sweeper beside withdraws: each intent is
/// settled once (its events once each), no sweep errs, and no withdraw is
/// a `500`. Correctness rests on each intent's row lock, not on the
/// sweeper's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_sweepers_at_once_write_each_move_once() {
    let Some(base) = test_state("action-sweep-race").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let mut plans = Vec::new();
    for _ in 0..6 {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
        let run = v["plan_run"].as_str().unwrap().to_string();
        put_plan(&state, &run, &plan_doc(&v)).await;
        end_run(&state, &run, "succeeded").await;
        plans.push((v["intent_id"].as_str().unwrap().to_string(), run));
    }
    let mut applies = Vec::new();
    for _ in 0..2 {
        let (id, apply, digest) = applying(&state, &wf).await;
        for task in ["apply", "verify"] {
            set_task(&state, &apply, task, "succeeded").await;
        }
        recorded(
            &state,
            &apply,
            &record_doc(&id, &digest, "succeeded", false),
        )
        .await;
        end_run(&state, &apply, "succeeded").await;
        applies.push((id, apply));
    }
    let (a, b) = tokio::join!(
        sweep::sweep(&state, 0, Some(&wf)),
        sweep::sweep(&state, 0, Some(&wf))
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.errors, b.errors), (0, 0), "{a:?} {b:?}");
    assert_eq!(a.settled + b.settled, 6, "{a:?} {b:?}");
    assert_eq!(a.moved + b.moved, 2, "{a:?} {b:?}");
    for (id, run) in &plans {
        assert_eq!(intent_state(&state, id).await, "awaiting_execute");
        assert_eq!(
            events(&state, run).await,
            ["action.proposed", "action.planned", "action.decided"]
        );
        let decisions: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM action_decisions WHERE intent_id = $1")
                .bind(id)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        assert_eq!(decisions, 1);
    }
    for (id, apply) in &applies {
        assert_eq!(intent_state(&state, id).await, "succeeded");
        assert_eq!(
            events(&state, apply).await,
            ["action.executed", "action.verifying", "action.succeeded"]
        );
    }

    // A sweeper beside withdraws of the same intents.
    let mut ready = Vec::new();
    for _ in 0..6 {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
        let run = v["plan_run"].as_str().unwrap().to_string();
        put_plan(&state, &run, &plan_doc(&v)).await;
        end_run(&state, &run, "succeeded").await;
        ready.push((v["intent_id"].as_str().unwrap().to_string(), run));
    }
    let withdraws = async {
        for (id, _) in &ready {
            withdraw_as(&state, caller(), id).await.unwrap();
        }
    };
    let (swept, ()) = tokio::join!(sweep::sweep(&state, 0, Some(&wf)), withdraws);
    assert_eq!(swept.unwrap().errors, 0);
    for (id, run) in &ready {
        assert_eq!(intent_state(&state, id).await, "withdrawn");
        let got = events(&state, run).await;
        assert!(
            got == ["action.proposed", "action.withdrawn"]
                || got
                    == [
                        "action.proposed",
                        "action.planned",
                        "action.decided",
                        "action.withdrawn"
                    ],
            "{got:?}"
        );
    }
}

/// One replica sweeps at a time: while another holds the sweeper's lock a
/// pass skips (and counts it), and once it is let go a pass sweeps (and
/// says when it last did).
#[tokio::test]
async fn a_pass_skips_while_another_replica_sweeps() {
    let Some(base) = test_state("action-sweep-lock").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    let settings = sweep::Settings {
        secs: 10,
        retention_days: 0,
    };
    let m = sweep::metrics();
    let load = |a: &std::sync::atomic::AtomicU64| a.load(std::sync::atomic::Ordering::Relaxed);

    let mut other = state.write_pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1::int4, $2::int4)")
        .bind(sweep::SWEEPER_LOCK.0)
        .bind(sweep::SWEEPER_LOCK.1)
        .execute(&mut *other)
        .await
        .unwrap();
    let skipped = load(&m.skipped);
    assert_eq!(
        sweep::pass_of(&state, settings, true, Some(&wf))
            .await
            .unwrap(),
        None
    );
    assert!(load(&m.skipped) > skipped);
    assert_eq!(intent_state(&state, id).await, "proposed");
    other.rollback().await.unwrap();

    let passes = load(&m.passes);
    let swept = sweep::pass_of(&state, settings, true, Some(&wf))
        .await
        .unwrap()
        .expect("swept");
    assert_eq!(swept.settled, 1, "{swept:?}");
    assert!(load(&m.passes) > passes);
    assert!(load(&m.last_success) >= chrono::Utc::now().timestamp() as u64 - 60);
    assert!(load(&m.last_pass) >= chrono::Utc::now().timestamp() as u64 - 60);
    assert_eq!(intent_state(&state, id).await, "awaiting_execute");
    // Shown in `GET /api/metrics`, as a Prometheus exporter would name them.
    let shown = serde_json::to_value(sweep::action_metrics()).unwrap();
    for key in [
        "dagron_action_sweep_passes_total",
        "dagron_action_sweep_skipped_total",
        "dagron_action_sweep_errors_total",
        "dagron_action_sweep_last_success",
        "dagron_action_sweep_last_pass",
        "dagron_action_store_read_failures_total",
        "dagron_action_intents_recovering",
        "dagron_action_runs_pending_stuck",
    ] {
        assert!(shown[key].as_u64().is_some(), "{key}: {shown}");
    }
    // Whether this replica's sweeper runs, and why not: a test starts none.
    assert!(
        shown["dagron_action_sweeper_running"].is_boolean(),
        "{shown}"
    );
    if shown["dagron_action_sweeper_running"] == false {
        assert!(
            shown["dagron_action_sweeper_not_running"].is_string(),
            "{shown}"
        );
    }
    for source in ["store", "decision"] {
        assert!(
            shown["dagron_action_plan_served_total"][source]
                .as_u64()
                .is_some(),
            "{shown}"
        );
    }
}

/// A final intent's decided plan is dropped once it has been final for
/// longer than the retention, its digest kept; one final since less long,
/// and an open one however old, keep theirs; `0` keeps every one.
#[tokio::test]
async fn decided_plans_are_dropped_past_their_retention() {
    let Some(base) = test_state("action-sweep-retention").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let old = intents::stamp(chrono::Utc::now() - chrono::TimeDelta::days(91));
    let aged = |id: String| {
        let (state, old) = (state.clone(), old.clone());
        async move {
            sqlx::query("UPDATE action_intents SET updated_at = $2 WHERE id = $1")
                .bind(&id)
                .bind(&old)
                .execute(&state.write_pool)
                .await
                .unwrap();
        }
    };
    let kept = |id: String| {
        let state = state.clone();
        async move {
            dagron_core::db::action_decision_plan(&state.write_pool, &id)
                .await
                .unwrap()
                .unwrap()
        }
    };
    let (gone, ..) = ready_as(&state, caller(), &wf, &fresh("t")).await;
    withdraw_as(&state, caller(), &gone).await.unwrap();
    aged(gone.clone()).await;
    let (recent, ..) = ready_as(&state, caller(), &wf, &fresh("t")).await;
    withdraw_as(&state, caller(), &recent).await.unwrap();
    let (open, ..) = ready_as(&state, caller(), &wf, &fresh("t")).await;
    aged(open.clone()).await;

    // `0` keeps them.
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.dropped, 0);
    assert!(kept(gone.clone()).await.1.is_some());

    let swept = sweep::sweep(&state, 90, Some(&wf)).await.unwrap();
    assert_eq!(swept.dropped, 1, "{swept:?}");
    let (digest, plan) = kept(gone.clone()).await;
    assert_eq!(plan, None, "dropped");
    assert_eq!(digest.len(), 64, "the digest kept");
    assert_eq!(look(&state, &gone).await["decision"]["plan_digest"], digest);
    assert!(kept(recent).await.1.is_some(), "final for less long");
    assert!(kept(open).await.1.is_some(), "open, however old");
    let again = sweep::sweep(&state, 90, Some(&wf)).await.unwrap();
    assert_eq!(again.dropped, 0);
}

/// A replay under an `Idempotency-Key` is answered from the intent: once
/// the plan run's retention has purged the key's `run_idempotency` row, a
/// repeat still gets the intent the key made, and another body under it is
/// still a `409`; nothing new is made.
#[tokio::test]
async fn a_replay_outlives_the_run_s_retention() {
    let Some(state) = test_state("action-replay-purged").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let key = fresh("key");
    let (_, first) = propose_ok(&state, &wf, Some(&key), scale("web", json!(6))).await;
    sqlx::query("DELETE FROM run_idempotency WHERE principal = $1 AND idempotency_key = $2")
        .bind(&caller().0.sub)
        .bind(&key)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (code, again) = propose_ok(&state, &wf, Some(&key), scale("web", json!(6))).await;
    assert_eq!(code, StatusCode::OK, "{again}");
    assert_eq!(again["intent_id"], first["intent_id"]);
    let (code, Json(e)) = propose_as(&state, caller(), &wf, Some(&key), scale("api", json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "idempotency_key_conflict"),
        "{e}"
    );
    assert_eq!(intents_of(&state, &wf).await, 1);
    // One intent a key, held by the table: a second row under it is refused.
    let dup = sqlx::query(
        "INSERT INTO action_intents
           (id, workflow_id, workflow_name, workflow_version, spec_sha256, class, target, inputs,
            input_types, given_inputs, approval, reason, principal, proposed_by, idempotency_key,
            state, plan_run_id, plan_expires_at, created_at, updated_at)
         SELECT $1, workflow_id, workflow_name, workflow_version, spec_sha256, class, target,
                inputs, input_types, given_inputs, approval, reason, principal, proposed_by,
                idempotency_key, state, $1, plan_expires_at, created_at, updated_at
           FROM action_intents WHERE id = $2",
    )
    .bind(fresh("dup"))
    .bind(first["intent_id"].as_str().unwrap())
    .execute(&state.write_pool)
    .await;
    assert!(dup.is_err(), "a second intent under one key");
}

/// A withdrawn intent's plan run that is not running yet: a queued one
/// (`running`, with `queued_at`) is called off as any; one `pending` is
/// found too, and, as a cancel stops a running run alone, deferred each
/// pass (no error), and stuck once pending past `PENDING_LOUD_AFTER`:
/// never passed over.
#[tokio::test]
async fn a_withdrawn_intent_s_pending_or_queued_run_is_not_passed_over() {
    let Some(state) = test_state("action-call-off-pending").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let withdrawn = |status: &'static str| {
        let (state, wf) = (state.clone(), wf.clone());
        async move {
            let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
            let (id, run) = (
                v["intent_id"].as_str().unwrap().to_string(),
                v["plan_run"].as_str().unwrap().to_string(),
            );
            sqlx::query(
                "UPDATE workflow_runs SET status = $2,
                        queued_at = CASE WHEN $2 = 'running' THEN $3 ELSE queued_at END
                  WHERE id = $1",
            )
            .bind(&run)
            .bind(status)
            .bind(intents::stamp(chrono::Utc::now()))
            .execute(&state.write_pool)
            .await
            .unwrap();
            sqlx::query("UPDATE action_intents SET state = 'withdrawn' WHERE id = $1")
                .bind(&id)
                .execute(&state.write_pool)
                .await
                .unwrap();
            run
        }
    };
    let queued = withdrawn("running").await;
    let pending = withdrawn("pending").await;
    let found: Vec<String> =
        dagron_core::db::runs_to_call_off(&state.write_pool, 100, Some(&wf), None)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.run_id)
            .collect();
    assert!(
        found.contains(&queued) && found.contains(&pending),
        "{found:?}"
    );
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.called_off, 1, "{swept:?}");
    assert_eq!(swept.deferred, 1, "the pending one: {swept:?}");
    assert_eq!(swept.errors, 0, "{swept:?}");
    assert!(cancelled(&state, &queued).await);
    let status: String = sqlx::query_scalar("SELECT status FROM workflow_runs WHERE id = $1")
        .bind(&pending)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(status, "pending");
    // Pending past PENDING_LOUD_AFTER: stuck, counted on its own (logged
    // at error), not as an error that would hold last_success.
    let long_ago = chrono::Utc::now() - chrono::TimeDelta::minutes(16);
    sqlx::query("UPDATE workflow_runs SET created_at = $2 WHERE id = $1")
        .bind(&pending)
        .bind(long_ago.to_rfc3339())
        .execute(&state.write_pool)
        .await
        .unwrap();
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(
        (swept.deferred, swept.stuck, swept.errors),
        (0, 1, 0),
        "{swept:?}"
    );
    assert!(swept.succeeded(), "{swept:?}");
}

/// A batch that keeps failing does not hold a newer intent off: a try that
/// leaves an intent waiting, or fails, stamps it (`swept_at`, at most every
/// `STAMP_EVERY`), and the sweeper reads the least lately tried first, then
/// the oldest. One settled is not stamped.
#[tokio::test]
async fn an_intent_that_keeps_failing_does_not_hold_a_newer_one_off() {
    let Some(state) = test_state("action-sweep-fair").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let mut ids = Vec::new();
    for name in ["older", "newer"] {
        let (_, v) = propose_ok(&state, &wf, None, scale(name, json!(6))).await;
        // Ended, with nothing left: it waits, pass after pass.
        end_run(&state, v["plan_run"].as_str().unwrap(), "succeeded").await;
        ids.push(v["intent_id"].as_str().unwrap().to_string());
    }
    let pool = &state.write_pool;
    let first = || {
        let (pool, wf) = (state.write_pool.clone(), wf.clone());
        async move {
            let now = intents::stamp(chrono::Utc::now());
            dagron_core::db::intents_to_settle(&pool, &now, 1, Some(&wf))
                .await
                .unwrap()
        }
    };
    // Never tried: the oldest first.
    assert_eq!(first().await, [ids[0].clone()]);
    let since = || {
        intents::stamp(
            chrono::Utc::now() - chrono::TimeDelta::from_std(sweep::STAMP_EVERY).unwrap(),
        )
    };
    let note = |id: String| {
        let pool = state.write_pool.clone();
        let since = since();
        async move {
            dagron_core::db::note_swept(&pool, &id, &since, None)
                .await
                .unwrap()
        }
    };
    // A pass tries it (and it waits): the newer one is next.
    assert!(note(ids[0].clone()).await);
    assert_eq!(first().await, [ids[1].clone()]);
    assert!(note(ids[1].clone()).await);
    assert_eq!(first().await, [ids[0].clone()]);
    // Stamped lately: not written again.
    assert!(!note(ids[0].clone()).await);
    // A pass stamps every intent it leaves waiting.
    sqlx::query("UPDATE action_intents SET swept_at = NULL WHERE workflow_name = $1")
        .bind(&wf)
        .execute(pool)
        .await
        .unwrap();
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.settled, 0, "{swept:?}");
    let stamped: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM action_intents WHERE workflow_name = $1 AND swept_at IS NOT NULL",
    )
    .bind(&wf)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(stamped, 2);
    // One it settles is not stamped.
    let (_, v) = propose_ok(&state, &wf, None, scale("settled", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    end_run(&state, run, "cancelled").await;
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.settled, 1, "{swept:?}");
    let stamp: Option<String> =
        sqlx::query_scalar("SELECT swept_at FROM action_intents WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(stamp, None);
}

/// Runs to call off that stay stuck (here `pending`, deferred each pass) do
/// not hold off one behind them: a pass reads them in turn, from where the
/// last one stopped, and the stuck ones come round again. A batch of 2
/// stands for the pass's 100.
#[tokio::test]
async fn runs_that_stay_stuck_do_not_hold_off_one_behind_them() {
    let Some(state) = test_state("action-call-off-turns").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let mut runs = Vec::new();
    for _ in 0..3 {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("t"), json!(6))).await;
        sqlx::query("UPDATE action_intents SET state = 'withdrawn' WHERE id = $1")
            .bind(v["intent_id"].as_str().unwrap())
            .execute(&state.write_pool)
            .await
            .unwrap();
        runs.push(v["plan_run"].as_str().unwrap().to_string());
    }
    // Read by run id: the first two stay pending, the last can be stopped.
    runs.sort();
    for (run, status) in runs.iter().zip(["pending", "pending", "running"]) {
        sqlx::query("UPDATE workflow_runs SET status = $2 WHERE id = $1")
            .bind(run)
            .bind(status)
            .execute(&state.write_pool)
            .await
            .unwrap();
    }
    let swept = sweep::sweep_calling_off(&state, Some(&wf), 2)
        .await
        .unwrap();
    assert_eq!((swept.deferred, swept.called_off), (2, 0), "{swept:?}");
    let swept = sweep::sweep_calling_off(&state, Some(&wf), 2)
        .await
        .unwrap();
    assert_eq!((swept.deferred, swept.called_off), (0, 1), "{swept:?}");
    assert!(cancelled(&state, &runs[2]).await);
    // Round again: the stuck ones are tried again.
    let swept = sweep::sweep_calling_off(&state, Some(&wf), 2)
        .await
        .unwrap();
    assert_eq!((swept.deferred, swept.called_off), (2, 0), "{swept:?}");
}

/// An intent decided and never executed is refused `plan_expired` once its
/// plan's time passes, by the sweeper, with its event: so it ends, and its
/// plan run and plan are let go. Its plan run, where it still goes, is
/// called off in the same pass.
#[tokio::test]
async fn a_decided_intent_never_executed_ends_when_its_plan_expires() {
    let Some(state) = test_state("action-unexecuted-expires").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("idle", json!(6))).await;
    let (id, run) = (
        v["intent_id"].as_str().unwrap(),
        v["plan_run"].as_str().unwrap(),
    );
    put_plan(&state, run, &plan_doc(&v)).await;
    end_run(&state, run, "succeeded").await;
    assert_eq!(read(&state, id).await["state"], "awaiting_execute");
    // Within its time: left as it is.
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.settled, 0, "{swept:?}");
    // Past it, its plan run going again (as if never stopped): refused, and
    // the run called off.
    sqlx::query("UPDATE action_intents SET plan_expires_at = $2 WHERE id = $1")
        .bind(id)
        .bind((chrono::Utc::now() - chrono::TimeDelta::seconds(1)).to_rfc3339())
        .execute(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE workflow_runs SET status = 'running', finished_at = NULL WHERE id = $1")
        .bind(run)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!((swept.settled, swept.called_off), (1, 1), "{swept:?}");
    let got = look(&state, id).await;
    assert_eq!(got["state"], "refused", "{got}");
    assert_eq!(refusal_of(&got), "plan_expired");
    assert_eq!(
        events(&state, run).await.last().map(String::as_str),
        Some("action.refused")
    );
    assert!(cancelled(&state, run).await);
}

/// A pass stops settling intents once its budget is spent (each kind with an
/// intent having had one unit), and leaves the rest to the next pass.
#[tokio::test]
async fn a_pass_past_its_budget_leaves_the_rest_to_the_next() {
    let Some(state) = test_state("action-sweep-budget").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    for name in ["a", "b"] {
        let (_, v) = propose_ok(&state, &wf, None, scale(name, json!(6))).await;
        end_run(&state, v["plan_run"].as_str().unwrap(), "cancelled").await;
    }
    let swept = sweep::sweep_within(&state, Some(&wf), std::time::Duration::ZERO)
        .await
        .unwrap();
    // Each kind with an intent gets one unit whatever the budget: one of
    // the two proposals.
    assert_eq!(swept.settled, 1, "{swept:?}");
    assert!(swept.cut_short, "{swept:?}");
    let swept = sweep::sweep(&state, 0, Some(&wf)).await.unwrap();
    assert_eq!(swept.settled, 1, "{swept:?}");
    assert!(!swept.cut_short);
    // An executed intent beside a backlog of proposals, the budget spent:
    // each kind still has its unit.
    let (id, apply, _) = applying(&state, &wf).await;
    set_task(&state, &apply, "apply", "succeeded").await;
    for _ in 0..2 {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("p"), json!(6))).await;
        end_run(&state, v["plan_run"].as_str().unwrap(), "cancelled").await;
    }
    let swept = sweep::sweep_within(&state, Some(&wf), std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!((swept.settled, swept.moved), (1, 1), "{swept:?}");
    assert_eq!(look(&state, &id).await["state"], "verifying");
}

/// The recovering intents are counted, with when the oldest became so: what
/// a pass reads into its gauges (`dagron_action_intents_recovering`,
/// `…_recovering_oldest_secs`).
#[tokio::test]
async fn the_recovering_intents_are_counted_for_the_gauges() {
    let Some(state) = test_state("action-recovering-gauge").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let none = dagron_core::db::recovering_now(&state.write_pool, Some(&wf))
        .await
        .unwrap();
    assert_eq!(none, (0, None));
    let (id, apply, _) = applying(&state, &wf).await;
    end_run(&state, &apply, "cancelled").await;
    assert_eq!(read(&state, &id).await["state"], "recovering");
    let (count, oldest) = dagron_core::db::recovering_now(&state.write_pool, Some(&wf))
        .await
        .unwrap();
    assert_eq!(count, 1);
    let secs = sweep::recovering_secs(oldest.as_deref(), chrono::Utc::now()).unwrap();
    assert!(secs < 60, "{secs}");
}

/// A backlog of one kind does not starve another: a pass takes each kind in
/// turn, so with room for two units, one proposed intent is settled and the
/// executed one moved, the other proposed ones left to the next pass.
#[tokio::test]
async fn a_backlog_of_proposals_does_not_starve_an_executed_intent() {
    let Some(state) = test_state("action-sweep-turns").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    // One executed: applied, so it moves to verifying.
    let (id, apply, _) = applying(&state, &wf).await;
    set_task(&state, &apply, "apply", "succeeded").await;
    // Then a backlog of proposals, each ready to settle.
    for _ in 0..3 {
        let (_, v) = propose_ok(&state, &wf, None, scale(&fresh("p"), json!(6))).await;
        end_run(&state, v["plan_run"].as_str().unwrap(), "cancelled").await;
    }
    let swept = sweep::sweep_units(&state, Some(&wf), 2).await.unwrap();
    assert_eq!((swept.settled, swept.moved), (1, 1), "{swept:?}");
    assert!(swept.cut_short, "{swept:?}");
    assert_eq!(look(&state, &id).await["state"], "verifying");
}

// ── Recovery, quarantine and rollback intents (A4.3b) ──────────────────────

/// An intent applied, verified and recorded `succeeded` by the sweeper:
/// `(intent, apply run, digest, its proposer)`.
async fn succeeded_intent(state: &AppState, wf: &str) -> (String, String, String, AuthUser) {
    let (id, apply, digest) = applying(state, wf).await;
    for task in ["apply", "verify"] {
        set_task(state, &apply, task, "succeeded").await;
    }
    recorded(state, &apply, &record_doc(&id, &digest, "succeeded", false)).await;
    end_run(state, &apply, "succeeded").await;
    assert_eq!(read(state, &id).await["state"], "succeeded");
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    (id, apply, digest, caller_named(&row.principal))
}

/// An intent `recovering`: applied, and its apply run cancelled.
async fn recovering_intent(state: &AppState, wf: &str) -> (String, String, String) {
    let (id, apply, digest) = applying(state, wf).await;
    end_run(state, &apply, "cancelled").await;
    assert_eq!(read(state, &id).await["state"], "recovering");
    (id, apply, digest)
}

/// What the recovery run left: `recover/verdict.json` as the step writes it.
fn recover_verdict(id: &str, digest: &str, outcome: &str, quarantine: bool) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": intents::RECOVER_SCHEMA,
        "intent": id,
        "plan_digest": digest,
        "outcome": outcome,
        "quarantine": quarantine,
        "reason": "found so",
        "nothing_written": false,
        "logs": { "apply": "uncertain", "rollback": "missing" },
        "recovered_at": "2026-12-13T12:00:00Z",
    }))
    .unwrap()
}

/// A clear's request URI for `target`, as a client sends it: the target
/// one path segment, its `/` escaped.
fn clear_uri(target: &str) -> axum::http::Uri {
    format!(
        "/api/actions/quarantine/{}/clear",
        target.replace('%', "%25").replace('/', "%2F")
    )
    .parse()
    .unwrap()
}

async fn quarantine_of(state: &AppState, target: &str) -> Option<(String, Option<String>)> {
    sqlx::query_as("SELECT intent_id, cleared_at FROM action_quarantine WHERE target = $1")
        .bind(target)
        .fetch_optional(&state.write_pool)
        .await
        .unwrap()
}

async fn target_of(state: &AppState, id: &str) -> String {
    dagron_core::db::action_intent(&state.write_pool, id)
        .await
        .unwrap()
        .unwrap()
        .target
}

/// An intent recovering has its recovery run made by the sweeper: compiled
/// from its action as proposed (`action-recover`), marked as the intent's
/// (so its task may run as the class's account), refused by the person
/// routes as the other action runs are, and made once.
#[tokio::test]
async fn a_recovering_intent_s_recovery_run_is_made_and_marked() {
    let Some(base) = test_state("action-recovery-run").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, digest) = recovering_intent(&state, &wf).await;
    let got = look(&state, &id).await;
    assert_eq!(got["recover_run"], Value::Null);
    // The next pass makes its recovery run.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
    let got = look(&state, &id).await;
    assert_eq!(got["state"], "recovering");
    let recover = got["recover_run"]
        .as_str()
        .expect("a recovery run")
        .to_string();
    // Made once: a second pass waits on it.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    assert_eq!(look(&state, &id).await["recover_run"], recover.as_str());
    let (name, mark): (String, Option<String>) = sqlx::query_as(
        "SELECT d.name, r.action_intent_id FROM workflow_runs r
           JOIN workflow_definitions d ON d.id = r.definition_id WHERE r.id = $1",
    )
    .bind(&recover)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(name, dagron_core::action::RECOVER_DAG);
    assert_eq!(mark.as_deref(), Some(id.as_str()));
    assert_eq!(
        dagron_core::db::action_run_intent(&state.write_pool, &recover)
            .await
            .unwrap()
            .as_deref(),
        Some(id.as_str()),
        "its task may run as the class's account"
    );
    let names: Vec<String> =
        sqlx::query_scalar("SELECT name FROM task_runs WHERE run_id = $1 ORDER BY name")
            .bind(&recover)
            .fetch_all(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(names, ["plan", "recover"]);
    assert_eq!(events(&state, &recover).await, ["action.recovery_started"]);
    // The person routes: another user's cancel is refused, as an apply
    // run's is; a rerun is no one's.
    let e = refuse_action_run_cancel(
        &state,
        &caller_named(&fresh("other")).0,
        &by_token(),
        &recover,
    )
    .await
    .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    // Nor the intent's proposer: a recovery run's cancel quarantines its
    // target, which is an admin's alone to do.
    let principal = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap()
        .principal;
    let e = refuse_action_run_cancel(&state, &caller_named(&principal).0, &by_token(), &recover)
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    assert!(e.1.contains("admin alone"), "{}", e.1);
    refuse_action_run_cancel(
        &state,
        &admin_named("recovery-admin").0,
        &by_token(),
        &recover,
    )
    .await
    .unwrap();
    assert!(dagron_core::action::is_reserved(&name));
    // Its readers: its `plan` task reads the intent's plan; its `recover`
    // task the apply run's logs; nothing else.
    put(&state, &apply, "apply", "touched.json", b"{\"writes\":[]}").await;
    let plan_run = got["plan_run"].as_str().unwrap().to_string();
    let plan_token = task_token(&state, &recover, "plan").await;
    let plan = plan_of_run(&state, &plan_token, &plan_run, "plan", "plan.json")
        .await
        .unwrap();
    assert_eq!(dagron_crypto::bundle::sha256_hex(&plan), digest);
    let rec_token = task_token(&state, &recover, "recover").await;
    assert_eq!(
        plan_of_run(&state, &rec_token, &apply, "apply", "touched.json")
            .await
            .unwrap(),
        b"{\"writes\":[]}"
    );
    // A replica with no store: the log is not known there, 503 (which the
    // step takes as unreadable), never 404 (missing).
    let blind = AppState {
        artifact_store: None,
        ..state.clone()
    };
    assert_eq!(
        plan_of_run(&blind, &rec_token, &apply, "apply", "touched.json")
            .await
            .unwrap_err()
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        plan_of_run(&state, &rec_token, &apply, "rollback", "touched.json")
            .await
            .unwrap_err()
            .0,
        StatusCode::NOT_FOUND,
        "a log not there is a 404, and the recovery judges by the cluster"
    );
    for (token, run, task, name) in [
        (&plan_token, &apply, "apply", "touched.json"),
        (&rec_token, &plan_run, "plan", "plan.json"),
        (&rec_token, &apply, "record", "action.json"),
        (&rec_token, &plan_run, "plan", "touched.json"),
    ] {
        let e = plan_of_run(&state, token, run, task, name)
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::FORBIDDEN, "{run}/{task}/{name}: {}", e.1);
    }
}

/// The recovery run's verdict, each to its end: rolled back, succeeded, and
/// what it could not tell, quarantined; a recovery run that failed or was
/// cancelled, quarantined too.
#[tokio::test]
async fn a_recovery_s_verdict_ends_its_intent() {
    let Some(base) = test_state("action-recovery-ends").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let ended = |outcome: Option<(&'static str, bool)>, status: &'static str| {
        let (state, wf) = (state.clone(), wf.clone());
        async move {
            let (id, _, digest) = recovering_intent(&state, &wf).await;
            assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
            let recover = look(&state, &id).await["recover_run"]
                .as_str()
                .unwrap()
                .to_string();
            if let Some((o, q)) = outcome {
                put(
                    &state,
                    &recover,
                    "recover",
                    "verdict.json",
                    &recover_verdict(&id, &digest, o, q),
                )
                .await;
            }
            end_run(&state, &recover, status).await;
            let got = read(&state, &id).await;
            (id, recover, got)
        }
    };
    let (id, recover, got) = ended(Some(("rolled_back", false)), "succeeded").await;
    assert_eq!(got["state"], "rolled_back", "{got}");
    assert_eq!(got["verdict"]["recovered"], true);
    assert_eq!(
        events(&state, &recover).await,
        ["action.recovery_started", "action.rolled_back"]
    );
    assert!(quarantine_of(&state, &target_of(&state, &id).await)
        .await
        .is_none());

    let (_, _, got) = ended(Some(("succeeded", false)), "succeeded").await;
    assert_eq!(got["state"], "succeeded", "{got}");

    for (outcome, status) in [
        (Some(("uncertain", true)), "failed"),
        (Some(("rollback_failed", true)), "failed"),
        (None, "cancelled"),
        (None, "failed"),
    ] {
        let (id, recover, got) = ended(outcome, status).await;
        assert_eq!(
            got["state"], "rollback_failed",
            "{outcome:?} {status}: {got}"
        );
        let target = target_of(&state, &id).await;
        let (by, cleared) = quarantine_of(&state, &target).await.expect("quarantined");
        assert_eq!(by, id);
        assert!(cleared.is_none());
        assert_eq!(
            events(&state, &recover).await,
            [
                "action.recovery_started",
                "action.rollback_failed",
                "action.quarantined"
            ]
        );
    }
}

/// A record that asks for quarantine with an end it knows ends its intent
/// so, the target quarantined with it.
#[tokio::test]
async fn an_apply_run_s_rollback_failed_quarantines_its_target() {
    let Some(base) = test_state("action-apply-quarantine").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, digest) = applying(&state, &wf).await;
    // Another, applying too, that will end so on the same target later.
    let (later, later_apply, later_digest) = applying(&state, &wf).await;
    set_task(&state, &apply, "apply", "failed").await;
    recorded(
        &state,
        &apply,
        &record_doc(&id, &digest, "rollback_failed", true),
    )
    .await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &id).await["state"], "rollback_failed");
    assert_eq!(
        events(&state, &apply).await,
        [
            "action.executed",
            "action.rollback_failed",
            "action.quarantined"
        ]
    );
    let target = target_of(&state, &id).await;
    assert_eq!(quarantine_of(&state, &target).await.unwrap().0, id);

    // The later one quarantines a target held already: the first quarantine
    // is kept (the one an admin reviews and clears), and the later one's
    // event names it.
    sqlx::query("UPDATE action_intents SET target = $2 WHERE id = $1")
        .bind(&later)
        .bind(&target)
        .execute(&state.write_pool)
        .await
        .unwrap();
    set_task(&state, &later_apply, "apply", "failed").await;
    recorded(
        &state,
        &later_apply,
        &record_doc(&later, &later_digest, "rollback_failed", true),
    )
    .await;
    end_run(&state, &later_apply, "failed").await;
    assert_eq!(read(&state, &later).await["state"], "rollback_failed");
    assert_eq!(
        quarantine_of(&state, &target).await.unwrap(),
        (id.clone(), None),
        "the first kept"
    );
    let payload: String = sqlx::query_scalar(
        "SELECT payload FROM event_outbox WHERE run_id = $1 AND event_type = 'action.quarantined'",
    )
    .bind(&later_apply)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    let payload: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["held_by"], id.as_str(), "{payload}");
    // And the quarantine's revision moved on: a clear of what was reviewed
    // before is refused.
    let revision: i64 =
        sqlx::query_scalar("SELECT revision FROM action_quarantine WHERE target = $1")
            .bind(&target)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(revision, 2);
}

/// An execute asks the quarantine under the target's lock: one being
/// written (its transaction holding the lock, not yet committed) is
/// waited for, and once committed refuses the execute, the intent left as
/// it was. Without the lock the execute would read no quarantine and go on.
#[tokio::test]
async fn an_execute_waits_for_a_quarantine_being_written() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-quarantine-race").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let state = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 0,
        },
        ..state
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (ready, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let target = target_of(&state, &ready).await;
    // A quarantine's writer, mid-transaction: the target's lock held (the
    // open-intent caps' class, "dgai"), its row written, not committed.
    let mut writer = state.write_pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext('target' || chr(31) || $2))")
        .bind(0x6467_6169_i32)
        .bind(&target)
        .execute(&mut *writer)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO action_quarantine (target, intent_id, reason, quarantined_at)
         VALUES ($1, 'race-holder', '{}', $2)",
    )
    .bind(&target)
    .bind(intents::stamp(chrono::Utc::now()))
    .execute(&mut *writer)
    .await
    .unwrap();
    let executing = {
        let (state, ready, digest) = (state.clone(), ready.clone(), digest.clone());
        tokio::spawn(async move { execute_as(&state, caller(), &ready, &digest).await })
    };
    // Until the execute is seen waiting on the target's lock (in
    // `pg_locks`, not granted), rather than after a guessed sleep.
    let waiting = || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
                       AND classid::bigint = $1
                       AND objid::bigint = (hashtext('target' || chr(31) || $2)::bigint & 4294967295))",
        )
        .bind(0x6467_6169_i64)
        .bind(&target)
        .fetch_one(&state.write_pool)
        .await
        .unwrap()
    };
    let started = std::time::Instant::now();
    while !waiting().await {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "the execute never waited on the target's lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !executing.is_finished(),
        "the execute waits on the target's lock"
    );
    writer.commit().await.unwrap();
    let e = executing.await.unwrap().unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "target_quarantined")
    );
    assert_eq!(intent_state(&state, &ready).await, "awaiting_execute");
}

/// An apply already executed, its gate asking, whose target is quarantined
/// since (another intent's recovery, say): its approval is refused
/// `409 target_quarantined`, the gate and the intent left waiting; a
/// rejection is still taken.
#[tokio::test]
async fn an_approval_on_a_target_quarantined_since_is_refused() {
    let Some(base) = test_state("action-gate-quarantined").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let approver = || {
        AuthUser(SessionClaims {
            sub: "gate-q-approver".into(),
            email: "gate-q-approver@example.com".into(),
            groups: vec!["sre-oncall".into()],
            ..caller().0
        })
    };
    let proposer = fresh("proposer");
    let (id, apply, digest) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    let target = target_of(&state, &id).await;
    sqlx::query(
        "INSERT INTO action_quarantine (target, intent_id, reason, quarantined_at)
         VALUES ($1, 'gate-q-holder', '{}', $2)",
    )
    .bind(&target)
    .bind(intents::stamp(chrono::Utc::now()))
    .execute(&state.write_pool)
    .await
    .unwrap();
    let Err((code, why)) = answer(&state, approver(), &apply, true, &digest, by_token()).await
    else {
        panic!("an approval on a quarantined target was taken");
    };
    assert_eq!(code, StatusCode::CONFLICT, "{why}");
    assert!(why.starts_with("target_quarantined"), "{why}");
    assert_eq!(intent_state(&state, &id).await, "awaiting_approval");
    let gate: String =
        sqlx::query_scalar("SELECT status FROM task_runs WHERE run_id = $1 AND name = 'approve'")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(gate, "awaiting_approval", "the gate waits");
    // A rejection is taken.
    answer(&state, approver(), &apply, false, &digest, by_token())
        .await
        .unwrap();
    assert_eq!(intent_state(&state, &id).await, "rejected");
}

/// A quarantined target: a proposal on it is refused, and an execute of an
/// intent on it is refused and leaves the intent as it is; the list shows
/// it to anyone; an admin alone clears it, with a reason, once, audited;
/// then the target takes intents again.
#[tokio::test]
async fn a_quarantined_target_is_refused_until_an_admin_clears_it() {
    use crate::auth::ActionLimits;
    let Some(base) = test_state("action-quarantine").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let state = AppState {
        action_limits: ActionLimits {
            open_per_proposer: 0,
            open_per_target: 0,
        },
        ..state
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    // An intent ready to execute on the target, and another quarantining it.
    let (ready, _, ready_digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let target = target_of(&state, &ready).await;
    let name = look(&state, &ready).await["inputs"]["name"]
        .as_str()
        .unwrap()
        .to_string();
    let (bad, apply, digest) = applying(&state, &wf).await;
    sqlx::query("UPDATE action_intents SET target = $2 WHERE id = $1")
        .bind(&bad)
        .bind(&target)
        .execute(&state.write_pool)
        .await
        .unwrap();
    set_task(&state, &apply, "apply", "failed").await;
    recorded(
        &state,
        &apply,
        &record_doc(&bad, &digest, "rollback_failed", true),
    )
    .await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &bad).await["state"], "rollback_failed");

    // Refused at propose.
    let (code, Json(e)) = propose_as(&state, caller(), &wf, None, scale(&name, json!(6)))
        .await
        .unwrap_err();
    assert_eq!(
        (code, code_of(&e)),
        (StatusCode::CONFLICT, "target_quarantined"),
        "{e}"
    );
    assert_eq!(e["refusal"]["detail"]["intent_id"], bad.as_str());
    // The reason's code and message alone: the verdict is the intent's.
    assert_eq!(
        e["refusal"]["detail"]["reason"]["code"],
        "target_quarantined"
    );
    assert!(
        e["refusal"]["detail"]["reason"].get("detail").is_none(),
        "{e}"
    );
    // Refused at execute, the intent left as it was.
    let e = execute_as(&state, caller(), &ready, &ready_digest)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "target_quarantined")
    );
    assert_eq!(intent_state(&state, &ready).await, "awaiting_execute");

    // Listed to an admin, and refused to anyone else (a viewer here).
    let e = recovery::list_quarantine(
        viewer(),
        State(state.clone()),
        axum::extract::Query(recovery::QuarantineQuery::default()),
    )
    .await
    .map_err(|(c, Json(e))| (c, e))
    .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "admin_only"));
    let Json(list) = recovery::list_quarantine(
        admin_named("quarantine-lister"),
        State(state.clone()),
        axum::extract::Query(recovery::QuarantineQuery::default()),
    )
    .await
    .unwrap();
    let row = list["quarantine"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["target"] == target.as_str())
        .cloned()
        .expect("listed");
    assert_eq!(row["intent_id"], bad.as_str());
    assert_eq!(row["reason"]["code"], "target_quarantined");
    assert_eq!(row["revision"], 1);
    assert_eq!(list["truncated"], false);
    // The reason's code and message alone: the verdict is the intent's.
    assert!(row["reason"]["message"].is_string(), "{row}");
    assert!(row["reason"].get("detail").is_none(), "{row}");

    // Cleared by an admin alone.
    let clear = |who: AuthUser, body: Value| {
        let (state, target) = (state.clone(), target.clone());
        async move {
            recovery::clear_quarantine(
                who,
                State(state),
                Path(target.clone()),
                headers(None),
                axum::extract::OriginalUri(clear_uri(&target)),
                axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
            )
            .await
            .map(|(_, Json(v))| v)
            .map_err(|(c, Json(e))| (c, e))
        }
    };
    let why = json!({ "intent_id": bad, "revision": 1, "reason": "looked at it: the deployment is as before" });
    for (who, want) in [
        (caller(), (StatusCode::FORBIDDEN, "admin_only")),
        (viewer(), (StatusCode::FORBIDDEN, "read_only")),
        (
            AuthUser(SessionClaims {
                sub: format!("{}x", crate::auth::AGENT_PREFIX),
                ..caller().0
            }),
            (StatusCode::FORBIDDEN, "agent_not_granted"),
        ),
    ] {
        let e = clear(who, why.clone()).await.unwrap_err();
        assert_eq!((e.0, code_of(&e.1)), want);
    }
    let admin = admin_named("quarantine-admin");
    let e = clear(
        AuthUser(admin.0.clone()),
        json!({ "intent_id": bad, "revision": 1, "reason": " " }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::BAD_REQUEST, "request_invalid")
    );
    // The quarantine reviewed is named by its quarantining intent: none, or
    // another than the one that holds the target now, clears nothing.
    let e = clear(
        AuthUser(admin.0.clone()),
        json!({ "reason": "looked at it: the deployment is as before" }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::BAD_REQUEST, "request_invalid")
    );
    for bad_id in ["x".repeat(129), "not an id!".to_string(), String::new()] {
        let e = clear(
            AuthUser(admin.0.clone()),
            json!({ "intent_id": bad_id, "revision": 1, "reason": "looked at it" }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (e.0, code_of(&e.1)),
            (StatusCode::BAD_REQUEST, "request_invalid"),
            "{bad_id}"
        );
    }
    let e = clear(
        AuthUser(admin.0.clone()),
        json!({ "intent_id": "another-intent", "revision": 1, "reason": "looked at another" }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::CONFLICT, "quarantine_changed")
    );
    assert_eq!(e.1["refusal"]["detail"]["intent_id"], bad.as_str());
    // Its intent, but a revision it is not at (another intent has said more
    // of the target since the one reviewed): nothing cleared.
    let e = clear(
        AuthUser(admin.0.clone()),
        json!({ "intent_id": bad, "revision": 2, "reason": "looked at an older one" }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::CONFLICT, "quarantine_changed")
    );
    assert_eq!(e.1["refusal"]["detail"]["revision"], 1);
    // A body that is no object.
    let e = clear(AuthUser(admin.0.clone()), json!(["intent_id", "reason"]))
        .await
        .unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::BAD_REQUEST, "request_invalid")
    );
    assert_eq!(
        quarantine_of(&state, &target).await.unwrap().1,
        None,
        "still held"
    );
    // The quarantining intent is final, so its plan run may be purged before
    // the clear: the clear does not need it (its event names the run by id,
    // and `event_outbox.run_id` has no foreign key). Deleted under the
    // override, as a teardown would.
    let gone = look(&state, &bad).await["plan_run"]
        .as_str()
        .unwrap()
        .to_string();
    let mut tx = state.write_pool.begin().await.unwrap();
    sqlx::query("SET LOCAL dagron.allow_open_intent_run_delete = 'on'")
        .execute(&mut *tx)
        .await
        .unwrap();
    for sql in [
        "DELETE FROM task_dependencies WHERE dependent_id IN
           (SELECT id FROM task_runs WHERE run_id = $1)",
        "DELETE FROM task_runs WHERE run_id = $1",
        "DELETE FROM workflow_runs WHERE id = $1",
    ] {
        sqlx::query(sql)
            .bind(&gone)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let done = clear(AuthUser(admin.0.clone()), why.clone()).await.unwrap();
    assert_eq!(done["target"], target.as_str());
    assert_eq!(
        done["clear_reason"],
        "looked at it: the deployment is as before"
    );
    let (_, cleared) = quarantine_of(&state, &target).await.unwrap();
    assert!(cleared.is_some(), "kept, as the record");
    // The clear answers with the time it wrote, not one of its own.
    assert_eq!(done["cleared_at"].as_str(), cleared.as_deref(), "{done}");
    let plan_run = look(&state, &bad).await["plan_run"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(events(&state, &plan_run)
        .await
        .contains(&"action.unquarantined".to_string()));
    let e = clear(AuthUser(admin.0.clone()), why).await.unwrap_err();
    assert_eq!(
        (e.0, code_of(&e.1)),
        (StatusCode::NOT_FOUND, "not_quarantined")
    );
    // Not listed once cleared, but with `?cleared=true`.
    let Json(list) = recovery::list_quarantine(
        admin_named("quarantine-lister"),
        State(state.clone()),
        axum::extract::Query(recovery::QuarantineQuery { cleared: false }),
    )
    .await
    .unwrap();
    assert!(!list["quarantine"]
        .as_array()
        .unwrap()
        .iter()
        .any(|q| q["target"] == target.as_str()));
    let Json(list) = recovery::list_quarantine(
        admin_named("quarantine-lister"),
        State(state.clone()),
        axum::extract::Query(recovery::QuarantineQuery { cleared: true }),
    )
    .await
    .unwrap();
    assert!(list["quarantine"]
        .as_array()
        .unwrap()
        .iter()
        .any(|q| q["target"] == target.as_str() && q["cleared_by"].is_string()));
    // Then it takes intents again.
    execute_as(&state, caller(), &ready, &ready_digest)
        .await
        .unwrap();
}

async fn rollback_as(
    state: &AppState,
    who: AuthUser,
    id: &str,
    body: Value,
) -> Result<(StatusCode, Value), (StatusCode, Value)> {
    recovery::rollback(
        who,
        State(state.clone()),
        Path(id.to_string()),
        headers(None),
        axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
    )
    .await
    .map(|(c, Json(v))| (c, v))
    .map_err(|(c, Json(e))| (c, e))
}

/// A rollback intent: of a succeeded intent, by its proposer or an admin,
/// with proposing on; a new intent of kind `rollback`, through the caps,
/// its plan run compiled with `plan-rollback` and marked, its plan task
/// reading the rolled back plan through the cross-run route.
#[tokio::test]
async fn a_succeeded_intent_is_rolled_back_by_a_new_intent() {
    let Some(base) = test_state("action-rollback-intent").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _, digest, proposer) = succeeded_intent(&state, &wf).await;
    let original_plan_run = look(&state, &id).await["plan_run"]
        .as_str()
        .unwrap()
        .to_string();
    let why = json!({ "reason": "the scale made it worse", "incident": "INC-9" });

    // Not the proposer, a viewer, an agent; inputs given.
    let e = rollback_as(&state, caller_named(&fresh("other")), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::FORBIDDEN, "not_the_proposer")
    );
    let e = rollback_as(&state, viewer(), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "read_only"));
    let mut with_inputs = why.clone();
    with_inputs["inputs"] = json!({ "replicas": 3 });
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &id, with_inputs)
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::BAD_REQUEST, "request_invalid")
    );
    // Proposing off: nobody, an admin neither.
    let off = AppState {
        action_proposers: crate::auth::ActionProposers::Off,
        ..state.clone()
    };
    let e = rollback_as(&off, admin_named(&fresh("rb-admin")), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::FORBIDDEN, "actions_disabled")
    );

    let (code, made) = rollback_as(&state, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap();
    assert_eq!(code, StatusCode::CREATED, "{made}");
    assert_eq!(made["kind"], "rollback");
    assert_eq!(made["rolls_back"], id.as_str());
    assert_eq!(made["state"], "proposed");
    assert_eq!(made["reason"], "the scale made it worse");
    assert_eq!(made["target"], look(&state, &id).await["target"]);
    let rb = made["intent_id"].as_str().unwrap().to_string();
    let rb_run = made["plan_run"].as_str().unwrap().to_string();
    assert_eq!(
        dagron_core::db::action_run_intent(&state.write_pool, &rb_run)
            .await
            .unwrap()
            .as_deref(),
        Some(rb.as_str())
    );
    let proposed: String = sqlx::query_scalar(
        "SELECT payload FROM event_outbox WHERE run_id = $1 AND event_type = 'action.proposed'",
    )
    .bind(&rb_run)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    let proposed: Value = serde_json::from_str(&proposed).unwrap();
    assert_eq!(proposed["kind"], "rollback");
    assert_eq!(proposed["rolls_back"], id.as_str());
    // It reads the rolled back plan through the cross-run route, and that
    // alone.
    let token = task_token(&state, &rb_run, "plan").await;
    let plan = plan_of_run(&state, &token, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap();
    assert_eq!(dagron_crypto::bundle::sha256_hex(&plan), digest);
    for (run, task, name) in [
        (original_plan_run.as_str(), "plan", "plan.sha256"),
        (original_plan_run.as_str(), "snapshot", "snapshot.json"),
        (rb_run.as_str(), "plan", "plan.json"),
    ] {
        let e = plan_of_run(&state, &token, run, task, name)
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::FORBIDDEN, "{run}/{task}/{name}: {}", e.1);
    }
    let snap = task_token(&state, &rb_run, "snapshot").await;
    let e = plan_of_run(&state, &snap, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    // A store that cannot be read: served from the decision's copy; with
    // none kept, 503 (try again), never 404, which would fail the plan for
    // good.
    let away = AppState {
        artifact_store: Some(Arc::new(Away)),
        ..state.clone()
    };
    let plan = plan_of_run(&away, &token, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap();
    assert_eq!(dagron_crypto::bundle::sha256_hex(&plan), digest);
    let kept: Option<String> =
        sqlx::query_scalar("SELECT plan FROM action_decisions WHERE intent_id = $1")
            .bind(&id)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    sqlx::query("UPDATE action_decisions SET plan = NULL WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = plan_of_run(&away, &token, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::SERVICE_UNAVAILABLE, "{}", e.1);
    // So does a replica with no store at all.
    let blind = AppState {
        artifact_store: None,
        ..state.clone()
    };
    let e = plan_of_run(&blind, &token, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::SERVICE_UNAVAILABLE, "{}", e.1);
    sqlx::query("UPDATE action_decisions SET plan = $2 WHERE intent_id = $1")
        .bind(&id)
        .bind(&kept)
        .execute(&state.write_pool)
        .await
        .unwrap();

    // A rollback intent is not rolled back in turn.
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &rb, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "not_rollbackable"));
    assert_eq!(e.1["refusal"]["detail"]["kind"], "rollback");

    // An admin may too; the target's cap (one open intent) holds it now.
    let capped = AppState {
        action_limits: crate::auth::ActionLimits::default(),
        ..state.clone()
    };
    let e = rollback_as(&capped, admin_named(&fresh("rb-admin")), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "target_has_open_intent")
    );
    // Without the caps, one rollback of an intent open at a time.
    let e = rollback_as(&state, admin_named(&fresh("rb-admin")), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "rollback_open"));
    assert_eq!(e.1["refusal"]["detail"]["rollback"], rb.as_str());

    // Withdrawn, its reader is closed (and the intent takes a rollback
    // again, below).
    withdraw_as(&state, AuthUser(proposer.0.clone()), &rb)
        .await
        .unwrap();
    let token = task_token(&state, &rb_run, "plan").await;
    let e = plan_of_run(&state, &token, &original_plan_run, "plan", "plan.json")
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::FORBIDDEN, "{}", e.1);
    let (code, _) = rollback_as(&state, admin_named(&fresh("rb-admin")), &id, why)
        .await
        .unwrap();
    assert_eq!(code, StatusCode::CREATED);
}

/// What a rollback is refused: an intent not succeeded, one whose plan is
/// gone from the store and its decision, one whose action renders another
/// target now, one on a quarantined target, and no intent.
#[tokio::test]
async fn a_rollback_is_refused_what_it_cannot_undo() {
    let Some(base) = test_state("action-rollback-refused").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let why = json!({ "reason": "undo it" });

    let e = rollback_as(&state, caller(), "no-such-intent", why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::NOT_FOUND, "intent_unknown"));

    // Not succeeded: awaiting execute, and rolled back.
    let (ready, ..) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    let e = rollback_as(&state, caller(), &ready, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "not_rollbackable"));
    assert_eq!(e.1["refusal"]["detail"]["state"], "awaiting_execute");
    let (id, apply, digest) = applying(&state, &wf).await;
    set_task(&state, &apply, "apply", "failed").await;
    recorded(
        &state,
        &apply,
        &record_doc(&id, &digest, "rolled_back", false),
    )
    .await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &id).await["state"], "rolled_back");
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let e = rollback_as(&state, caller_named(&row.principal), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "not_rollbackable"));

    // Its plan gone from the store and from its decision (retention).
    let (id, _, _, proposer) = succeeded_intent(&state, &wf).await;
    let plan_run = look(&state, &id).await["plan_run"]
        .as_str()
        .unwrap()
        .to_string();
    state
        .artifact_store
        .as_deref()
        .unwrap()
        .delete(&at(&plan_run, "plan", "plan.json"))
        .await
        .unwrap();
    sqlx::query("UPDATE action_decisions SET plan = NULL WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // A store that cannot answer is no answer: 503, never the refusal for
    // good, and nothing is made.
    let away = AppState {
        artifact_store: Some(Arc::new(Away)),
        ..state.clone()
    };
    let before = intents_of(&state, &wf).await;
    let e = rollback_as(&away, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::SERVICE_UNAVAILABLE, "{e:?}");
    assert!(e.1.get("refusal").is_none(), "{e:?}");
    assert_eq!(intents_of(&state, &wf).await, before);
    // A replica with no store at all, and no copy kept: not known here, 503.
    let blind = AppState {
        artifact_store: None,
        ..state.clone()
    };
    let e = rollback_as(&blind, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(e.0, StatusCode::SERVICE_UNAVAILABLE, "{e:?}");
    assert!(e.1["error"]
        .as_str()
        .unwrap()
        .contains("cannot see the artifact store"));
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "plan_unreadable"));
    assert_eq!(e.1["refusal"]["detail"]["retention"], true);

    // The action renders another target now.
    let (id, _, _, proposer) = succeeded_intent(&state, &wf).await;
    sqlx::query("UPDATE action_intents SET target = 'k8s:elsewhere' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "rollback_target_changed")
    );

    // A quarantined target.
    let (id, _, _, proposer) = succeeded_intent(&state, &wf).await;
    let target = target_of(&state, &id).await;
    sqlx::query(
        "INSERT INTO action_quarantine (target, intent_id, reason, quarantined_at)
         VALUES ($1, 'another', '{}', '2026-12-13T00:00:00Z')",
    )
    .bind(&target)
    .execute(&state.write_pool)
    .await
    .unwrap();
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "target_quarantined")
    );

    // A restart: putting its annotation back would restart the pods again.
    let (id, _, _, proposer) = succeeded_intent(&state, &wf).await;
    sqlx::query("UPDATE action_intents SET class = 'k8s.restart' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = rollback_as(&state, AuthUser(proposer.0.clone()), &id, why)
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "not_rollbackable"));
    assert_eq!(e.1["refusal"]["detail"]["class"], "k8s.restart");
}

/// The sweeper takes a recovery all the way: the record that cannot tell
/// what was done sends the intent to recovery, the recovery run is made,
/// and its verdict ends the intent; a recovery whose workflow is gone ends
/// it `rollback_failed`, quarantined, without a run.
#[tokio::test]
async fn a_recovery_whose_workflow_is_gone_is_quarantined() {
    let Some(base) = test_state("action-recovery-gone").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, digest) = applying(&state, &wf).await;
    recorded(&state, &apply, &record_doc(&id, &digest, "uncertain", true)).await;
    end_run(&state, &apply, "failed").await;
    assert_eq!(read(&state, &id).await["state"], "recovering");
    sqlx::query("UPDATE action_intents SET spec_sha256 = $2 WHERE id = $1")
        .bind(&id)
        .bind("0".repeat(64))
        .execute(&state.write_pool)
        .await
        .unwrap();
    let got = read(&state, &id).await;
    assert_eq!(got["state"], "rollback_failed", "{got}");
    assert_eq!(got["recover_run"], Value::Null);
    assert_eq!(got["verdict"]["recovered"], false);
    let target = target_of(&state, &id).await;
    assert!(quarantine_of(&state, &target).await.is_some());
}

/// A move for the gate's timeout holds the gate as it was read: one a retry
/// or a clear reset meanwhile is stale, and nothing is written.
#[tokio::test]
async fn a_gate_timeout_move_is_stale_once_the_gate_was_reset() {
    let Some(state) = test_state("action-gate-reset").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = fresh("proposer");
    let (id, apply, _) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let (status, finished): (String, Option<String>) =
        sqlx::query_as("SELECT status, finished_at FROM workflow_runs WHERE id = $1")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let timed_out = intents::ApplySettled {
        to: IntentState::ApprovalTimeout,
        refusal: None,
        verdict: Some(json!({ "reason": "nobody answered the gate in time" })),
        quarantine: false,
    };
    let held = Some((status.as_str(), finished.as_deref()));
    // The gate was reset (asking again): the timeout's move is stale.
    let moved = dagron_core::db::move_executed(&state.write_pool, &row, held, &timed_out, "test")
        .await
        .unwrap();
    assert!(!moved);
    assert_eq!(look(&state, &id).await["state"], "awaiting_approval");
    // Failed by its timeout: the move goes.
    sqlx::query(
        "UPDATE task_runs SET status = 'failed', decided_by = $2 WHERE run_id = $1 AND name = 'approve'",
    )
    .bind(&apply)
    .bind(dagron_core::models::APPROVAL_TIMEOUT_DECIDER)
    .execute(&state.write_pool)
    .await
    .unwrap();
    let moved = dagron_core::db::move_executed(&state.write_pool, &row, held, &timed_out, "test")
        .await
        .unwrap();
    assert!(moved);
    assert_eq!(look(&state, &id).await["state"], "approval_timeout");
}

/// Deleting an action workflow (as the operator's teardown of a workflow
/// does) reaches no run: a run refers to its definition, not its workflow,
/// so nothing cascades into the runs, and the plan run an open intent holds
/// stays (the database would refuse its delete in any case).
#[tokio::test]
async fn a_workflow_delete_leaves_the_runs_of_its_open_intents() {
    let Some(state) = test_state("action-workflow-delete").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, v) = propose_ok(&state, &wf, None, scale("kept", json!(6))).await;
    let run = v["plan_run"].as_str().unwrap();
    sqlx::query("DELETE FROM workflows WHERE name = $1")
        .bind(&wf)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs WHERE id = $1")
        .bind(run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(kept, 1);
    assert!(dagron_core::db::run_held_by_intent(&state.write_pool, run)
        .await
        .unwrap());
}

/// An executed intent with no apply run (a record that cannot be) fails
/// closed: moved to `recovering`, its verdict `intent_corrupt`, its event
/// written, rather than failing every pass; and as nothing can recover it,
/// the next pass ends it `rollback_failed` with its target quarantined
/// (an admin's clear is the way out), never leaving it to wait for good.
#[tokio::test]
async fn an_executed_intent_with_no_apply_run_is_recovering() {
    let Some(state) = test_state("action-corrupt-executed").await else {
        return;
    };
    let (state, _dir) = with_store(&state);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _apply, _) = applying(&state, &wf).await;
    sqlx::query("UPDATE action_intents SET apply_run_id = NULL WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Moved);
    let got = look(&state, &id).await;
    assert_eq!(got["state"], "recovering", "{got}");
    assert!(got["verdict"]["reason"]
        .as_str()
        .unwrap()
        .starts_with("intent_corrupt"));
    let plan_run = got["plan_run"].as_str().unwrap();
    assert_eq!(
        events(&state, plan_run).await.last().map(String::as_str),
        Some("action.recovering")
    );
    // The next pass ends it, failing closed.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Moved);
    let got = look(&state, &id).await;
    assert_eq!(got["state"], "rollback_failed", "{got}");
    assert_eq!(got["verdict"]["quarantine"], true, "{got}");
    assert!(got["verdict"]["reason"]
        .as_str()
        .unwrap()
        .starts_with("intent_corrupt"));
    let evs = events(&state, plan_run).await;
    assert_eq!(
        evs[evs.len() - 2..],
        ["action.rollback_failed", "action.quarantined"],
        "{evs:?}"
    );
    let target = target_of(&state, &id).await;
    assert_eq!(
        quarantine_of(&state, &target).await.unwrap(),
        (id.clone(), None)
    );
    // Then settled: the next pass leaves it.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
}

/// An admin's confirmation of a stop
/// (`POST /api/actions/intents/{id}/confirm-stopped`), as `who`.
async fn confirm_as(
    state: &AppState,
    who: AuthUser,
    id: &str,
    body: Value,
) -> Result<Value, (StatusCode, Value)> {
    recovery::confirm_stopped(
        who,
        State(state.clone()),
        Path(id.to_string()),
        headers(None),
        axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
    )
    .await
    .map(|(_, Json(v))| v)
    .map_err(|(c, Json(e))| (c, e))
}

/// An apply run cancelled with a stop its engine could not confirm (its
/// work maybe still writing) is not recovered: the sweeper waits, a wait
/// and no error; past STOP_UNCONFIRMED_LOUD after the run ended it is a
/// human's (an error, counted unsettleable at once), never quarantined; an
/// admin's confirmation of the stop (none else's, and only for an intent
/// that waits for one) lets the next pass make the recovery run.
#[tokio::test]
async fn an_apply_run_whose_stop_is_not_confirmed_is_not_recovered() {
    let Some(base) = test_state("action-recover-unconfirmed").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &id).await;
    sqlx::query(
        "UPDATE task_runs SET status = 'cancelled', output = $2 WHERE run_id = $1 AND name = 'apply'",
    )
    .bind(&apply)
    .bind(format!(
        "{}: its stop was not confirmed within 35 s",
        dagron_core::models::UNCONFIRMED_STOP_NOTE
    ))
    .execute(&state.write_pool)
    .await
    .unwrap();
    // Waits: no recovery run, no error.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.state.as_str(), row.recover_run_id),
        ("recovering", None)
    );
    // Past the bound: a human's, said as an error; still no recovery, and
    // no quarantine on a wait alone.
    end_run_ago(&state, &apply, "cancelled", 11 * 60).await;
    let e = sweep::settle_intent(&state, &id).await.unwrap_err();
    assert!(e.is::<sweep::NeedsHuman>(), "{e:#}");
    assert!(format!("{e:#}").contains("not confirmed"), "{e:#}");
    assert_eq!(intent_state(&state, &id).await, "recovering");
    assert!(quarantine_of(&state, &target).await.is_none());
    // Confirmed by an admin alone, with a reason.
    let why = json!({ "reason": "looked: the apply pods are gone" });
    let e = confirm_as(&state, caller(), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "admin_only"));
    let e = confirm_as(&state, viewer(), &id, why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "read_only"));
    let admin = || admin_named("stop-admin");
    let e = confirm_as(&state, admin(), &id, json!({}))
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::BAD_REQUEST, "request_invalid")
    );
    // An intent that waits for no stop: 409.
    let (other, _, _) = applying(&state, &wf).await;
    let e = confirm_as(&state, admin(), &other, why.clone())
        .await
        .unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "not_waiting_for_a_stop")
    );
    assert_eq!(e.1["refusal"]["detail"]["state"], "applying");
    let e = confirm_as(&state, admin(), "no-such-intent", why.clone())
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::NOT_FOUND, "intent_unknown"));
    // Confirmed: the task says who and why, and the event is written.
    let got = confirm_as(&state, admin(), &id, why.clone()).await.unwrap();
    assert_eq!(got["confirmed"], json!(["apply"]), "{got}");
    let output: String =
        sqlx::query_scalar("SELECT output FROM task_runs WHERE run_id = $1 AND name = 'apply'")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert!(
        output.starts_with(dagron_core::models::CONFIRMED_STOP_NOTE)
            && output.contains("actions@example.com")
            && output.contains("the apply pods are gone"),
        "{output}"
    );
    assert!(events(&state, &apply)
        .await
        .contains(&"action.stop_confirmed".to_string()));
    // Its audit row, written with the confirmation (the enterprise build),
    // once: the middleware writes none for a response so marked.
    #[cfg(feature = "enterprise")]
    {
        let rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_log WHERE path = $1 AND action = 'action.confirm_stopped'",
        )
        .bind(format!("/api/actions/intents/{id}/confirm-stopped"))
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
        assert_eq!(rows, 1);
    }
    // Then the next pass makes the recovery run, and a second confirmation
    // finds nothing waiting.
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
    let e = confirm_as(&state, admin(), &id, why).await.unwrap_err();
    assert_eq!(
        refused_code(&e),
        (StatusCode::CONFLICT, "not_waiting_for_a_stop")
    );
}

/// A target with more than one open intent (left from a cap above one) is
/// found, with them, as the caps count an open intent.
#[tokio::test]
async fn targets_with_more_than_one_open_intent_are_found() {
    let Some(state) = test_state("action-targets-shared").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let none = dagron_core::db::targets_shared(&state.write_pool, Some(&wf))
        .await
        .unwrap();
    assert!(none.is_empty());
    // The tests' state takes no cap per target: two on one target.
    let web = fresh("web");
    let (_, a) = propose_ok(&state, &wf, None, scale(&web, json!(6))).await;
    let (_, b) = propose_ok(&state, &wf, None, scale(&web, json!(7))).await;
    let shared = dagron_core::db::targets_shared(&state.write_pool, Some(&wf))
        .await
        .unwrap();
    assert_eq!(shared.len(), 1, "{shared:?}");
    let ids = &shared[0].1;
    for id in [&a, &b] {
        let id = id["intent_id"].as_str().unwrap();
        assert!(ids.iter().any(|i| i == id), "{shared:?}");
    }
    // One awaiting its execute whose plan's time has passed (the sweeper not
    // yet having refused it) is not open, as the caps count it: the target
    // is not shared.
    let b = b["intent_id"].as_str().unwrap();
    sqlx::query(
        "UPDATE action_intents SET state = 'awaiting_execute', plan_expires_at = $2 WHERE id = $1",
    )
    .bind(b)
    .bind("2000-01-01T00:00:00Z")
    .execute(&state.write_pool)
    .await
    .unwrap();
    let shared = dagron_core::db::targets_shared(&state.write_pool, Some(&wf))
        .await
        .unwrap();
    assert!(shared.is_empty(), "{shared:?}");
    let target = target_of(&state, b).await;
    let open = dagron_core::db::open_intents_on(&state.write_pool, &target)
        .await
        .unwrap();
    assert_eq!(open, vec![a["intent_id"].as_str().unwrap().to_string()]);
}

/// A target with more than one open intent (left from a cap above one)
/// withholds its own recovery run and execute alone, a human's (never a
/// quarantine); intents on other targets settle and recover as ever.
#[tokio::test]
async fn a_shared_target_holds_its_own_recovery_and_execute_alone() {
    let Some(base) = test_state("action-target-shared").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (shared, _, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &shared).await;
    // Another, ready to execute, moved onto the same target.
    let (ready, _, digest, _) = ready_as(&state, caller(), &wf, &fresh("web")).await;
    sqlx::query("UPDATE action_intents SET target = $2 WHERE id = $1")
        .bind(&ready)
        .bind(&target)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // Its recovery waits for a human, not quarantined.
    let e = sweep::settle_intent(&state, &shared).await.unwrap_err();
    assert!(e.is::<sweep::NeedsHuman>(), "{e:#}");
    assert!(
        format!("{e:#}").contains("more than one open intent"),
        "{e:#}"
    );
    assert_eq!(intent_state(&state, &shared).await, "recovering");
    assert!(quarantine_of(&state, &target).await.is_none());
    // The execute on it: 409 target_shared, the intent left as it was.
    let e = execute_as(&state, caller(), &ready, &digest)
        .await
        .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "target_shared"));
    assert_eq!(intent_state(&state, &ready).await, "awaiting_execute");
    // Another target's intent recovers as ever.
    let (other, _, _) = recovering_intent(&state, &wf).await;
    assert_eq!(sweep_one(&state, &other).await, sweep::Settled::Recovery);
}

/// Recovery runs that ended with their own stop not confirmed: their
/// intents end `rollback_failed` and quarantined as any failed recovery,
/// and no clear of the target is taken (`409 stop_unconfirmed`) while any
/// run of an intent on it (every one, not the first alone) has a stop not
/// confirmed; an admin confirms each, and then the clear is taken.
#[tokio::test]
async fn a_recovery_run_s_unconfirmed_stop_holds_its_quarantine_s_clear() {
    let Some(base) = test_state("action-recovery-run-unconfirmed").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    // A recovery run made for `id`, ended with its stop not confirmed.
    let recovered_unconfirmed = |id: String| {
        let state = state.clone();
        async move {
            assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
            let recover = look(&state, &id).await["recover_run"]
                .as_str()
                .unwrap()
                .to_string();
            sqlx::query(
                "UPDATE task_runs SET status = 'cancelled', output = $2 WHERE run_id = $1 AND name = 'recover'",
            )
            .bind(&recover)
            .bind(dagron_core::models::UNCONFIRMED_STOP_NOTE)
            .execute(&state.write_pool)
            .await
            .unwrap();
            end_run(&state, &recover, "cancelled").await;
            recover
        }
    };
    let (a, _, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &a).await;
    let a_run = recovered_unconfirmed(a.clone()).await;
    assert_eq!(sweep_one(&state, &a).await, sweep::Settled::Moved);
    assert_eq!(intent_state(&state, &a).await, "rollback_failed");
    // Another, on another target for its recovery run, then moved onto this
    // one (its first quarantine held: the revision moves on).
    let (b, _, _) = recovering_intent(&state, &wf).await;
    let b_run = recovered_unconfirmed(b.clone()).await;
    sqlx::query("UPDATE action_intents SET target = $2 WHERE id = $1")
        .bind(&b)
        .bind(&target)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(sweep_one(&state, &b).await, sweep::Settled::Moved);
    assert_eq!(intent_state(&state, &b).await, "rollback_failed");
    let admin = || admin_named("recovery-stop-admin");
    let clear = || {
        let (state, target, a) = (state.clone(), target.clone(), a.clone());
        async move {
            let body = json!({ "intent_id": a, "revision": 2, "reason": "looked at it" });
            recovery::clear_quarantine(
                admin(),
                State(state),
                Path(target.clone()),
                headers(None),
                axum::extract::OriginalUri(clear_uri(&target)),
                axum::body::Bytes::from(serde_json::to_vec(&body).unwrap()),
            )
            .await
            .map(|(_, Json(v))| v)
            .map_err(|(c, Json(e))| (c, e))
        }
    };
    let e = clear().await.unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "stop_unconfirmed"));
    // Every run that holds it, each with its intent, at once.
    let listed = e.1["refusal"]["detail"]["runs"].as_array().unwrap().clone();
    for (run, intent) in [(&a_run, &a), (&b_run, &b)] {
        assert!(
            listed.contains(&json!({ "run": run, "intent_id": intent })),
            "{listed:?}"
        );
    }
    let why = json!({ "reason": "looked: the recovery pod is gone" });
    // The first's confirmed: the second's still holds the clear.
    let got = confirm_as(&state, admin(), &a, why.clone()).await.unwrap();
    assert_eq!(got["confirmed"], json!(["recover"]), "{got}");
    let e = clear().await.unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::CONFLICT, "stop_unconfirmed"));
    assert_eq!(e.1["refusal"]["detail"]["run"], b_run.as_str());
    assert_ne!(a_run, b_run);
    // Both confirmed: cleared.
    confirm_as(&state, admin(), &b, why).await.unwrap();
    clear().await.unwrap();
    assert_ne!(
        quarantine_of(&state, &target).await.unwrap().1,
        None,
        "cleared"
    );
    // Its audit row, written with the clear (the enterprise build), once:
    // the middleware writes none for a response so marked.
    #[cfg(feature = "enterprise")]
    {
        let rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_log WHERE path = $1 AND action = 'action.unquarantine'",
        )
        .bind(clear_uri(&target).path())
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
        assert_eq!(rows, 1);
        // The path as sent (`k8s:shop%2FDeployment%2Fweb`), which the act is
        // read from: the target as the route read it.
        let path = clear_uri(&target).path().to_string();
        assert!(path.contains("%2FDeployment%2F"), "{path}");
        let act = crate::routes::audit::act_of("POST", &path);
        assert_eq!(act.action, "action.unquarantine");
        assert_eq!(act.target, Some(("target", target.clone())));
    }
}

/// A task of the apply run that failed with its process not seen to go
/// (the engine says so, as a stop not confirmed) holds the recovery off
/// too, whatever its status.
#[tokio::test]
async fn a_failed_task_not_seen_gone_holds_the_recovery_off() {
    let Some(base) = test_state("action-recover-failed-unconfirmed").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, _) = recovering_intent(&state, &wf).await;
    sqlx::query(
        "UPDATE task_runs SET status = 'failed', output = $2 WHERE run_id = $1 AND name = 'apply'",
    )
    .bind(&apply)
    .bind(format!(
        "{}: timed out after 30s: its process was not seen to stop",
        dagron_core::models::UNCONFIRMED_STOP_NOTE
    ))
    .execute(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.recover_run_id, None, "not recovered while it may run");
}

/// An apply run with a stop not confirmed and no end time written: the
/// wait counts from when the sweeper first saw it ended (stamped then, as
/// A4.3a's reads count), so it too is a human's past the bound, never a
/// wait for good.
#[tokio::test]
async fn an_unconfirmed_stop_with_no_end_time_counts_from_when_it_was_seen() {
    let Some(base) = test_state("action-recover-unconfirmed-no-end").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, apply, _) = recovering_intent(&state, &wf).await;
    sqlx::query(
        "UPDATE task_runs SET status = 'cancelled', output = $2 WHERE run_id = $1 AND name = 'apply'",
    )
    .bind(&apply)
    .bind(dagron_core::models::UNCONFIRMED_STOP_NOTE)
    .execute(&state.write_pool)
    .await
    .unwrap();
    sqlx::query("UPDATE workflow_runs SET finished_at = NULL WHERE id = $1")
        .bind(&apply)
        .execute(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE action_intents SET apply_run_ended_seen_at = NULL WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Nothing);
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        row.apply_run_ended_seen_at.is_some(),
        "stamped as first seen"
    );
    // Seen ended 11 minutes ago: a human's.
    let ago = intents::stamp(chrono::Utc::now() - chrono::TimeDelta::minutes(11));
    sqlx::query("UPDATE action_intents SET apply_run_ended_seen_at = $2 WHERE id = $1")
        .bind(&id)
        .bind(&ago)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let e = sweep::settle_intent(&state, &id).await.unwrap_err();
    assert!(e.is::<sweep::NeedsHuman>(), "{e:#}");
}

/// A recovering intent whose action workflow is there, as proposed, but
/// refused by this dagron's checks now (a setting changed since) is a
/// human's (an error, counted unsettleable), never quarantined; once it
/// passes again, it is recovered.
#[tokio::test]
async fn a_workflow_refused_by_the_checks_now_is_a_human_s_not_a_quarantine() {
    let Some(base) = test_state("action-recover-refused-wf").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _apply, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &id).await;
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let spec: String = sqlx::query_scalar("SELECT spec FROM workflows WHERE id = $1")
        .bind(&row.workflow_id)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    // The same spec as proposed (its sha256 the intent's), that the checks
    // refuse now: as a changed setting would have them.
    let refused = spec.replace("class: k8s.scale", "class: k8s.unknown");
    assert_ne!(refused, spec);
    let as_proposed = |spec: &str| {
        let (spec, sha) = (
            spec.to_string(),
            dagron_crypto::bundle::sha256_hex(spec.as_bytes()),
        );
        let (state, row) = (state.clone(), row.clone());
        async move {
            sqlx::query("UPDATE workflows SET spec = $2 WHERE id = $1")
                .bind(&row.workflow_id)
                .bind(&spec)
                .execute(&state.write_pool)
                .await
                .unwrap();
            sqlx::query("UPDATE action_intents SET spec_sha256 = $2 WHERE id = $1")
                .bind(&row.id)
                .bind(&sha)
                .execute(&state.write_pool)
                .await
                .unwrap();
        }
    };
    as_proposed(&refused).await;
    let e = sweep::settle_intent(&state, &id).await.unwrap_err();
    assert!(e.is::<sweep::NeedsHuman>(), "{e:#}");
    assert!(format!("{e:#}").contains("no longer passes"), "{e:#}");
    assert_eq!(intent_state(&state, &id).await, "recovering");
    assert!(
        quarantine_of(&state, &target).await.is_none(),
        "not quarantined"
    );
    // Put right: recovered.
    as_proposed(&spec).await;
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
}

/// A recovering intent whose inputs do not read can have no recovery run:
/// it ends `rollback_failed`, `intent_corrupt`, its target quarantined,
/// rather than failing every pass.
#[tokio::test]
async fn a_recovering_intent_whose_inputs_do_not_read_fails_closed() {
    let Some(base) = test_state("action-recovering-corrupt-inputs").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _apply, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &id).await;
    sqlx::query("UPDATE action_intents SET inputs = 'not json' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Moved);
    assert_eq!(intent_state(&state, &id).await, "rollback_failed");
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    let verdict: Value = serde_json::from_str(row.verdict.as_deref().unwrap()).unwrap();
    assert_eq!(verdict["reason"], "intent_corrupt: its inputs do not read");
    assert_eq!(verdict["quarantine"], true);
    assert_eq!(
        quarantine_of(&state, &target).await.unwrap(),
        (id.clone(), None)
    );
}

/// A recovery run the caps refuse now waits for a later pass (a cap
/// passes); one refused for good (a value its rules refuse) ends the
/// intent `rollback_failed`, quarantined, the refusal in its reason.
#[tokio::test]
async fn a_recovery_run_refused_waits_only_for_a_cap() {
    let Some(base) = test_state("action-recovery-refused").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _apply, _) = recovering_intent(&state, &wf).await;
    // Another apply runs: with room for one run in flight, none is left.
    let (_other, _other_apply, _) = applying(&state, &wf).await;
    let capped = AppState {
        inflight: dagron_core::inflight::Caps { runs: 1, tasks: 0 },
        ..state.clone()
    };
    assert_eq!(sweep_one(&capped, &id).await, sweep::Settled::Nothing);
    assert_eq!(intent_state(&state, &id).await, "recovering");
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.recover_run_id, None, "waits for a later pass");

    // An input value its rules refuse (an int that is not one): for good.
    let (bad, _bad_apply, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &bad).await;
    sqlx::query(
        "UPDATE action_intents
            SET inputs = jsonb_set(inputs::jsonb, '{replicas}', '\"lots\"')::text
          WHERE id = $1",
    )
    .bind(&bad)
    .execute(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(sweep_one(&state, &bad).await, sweep::Settled::Moved);
    assert_eq!(intent_state(&state, &bad).await, "rollback_failed");
    let row = dagron_core::db::action_intent(&state.write_pool, &bad)
        .await
        .unwrap()
        .unwrap();
    let verdict: Value = serde_json::from_str(row.verdict.as_deref().unwrap()).unwrap();
    assert!(
        verdict["reason"]
            .as_str()
            .unwrap()
            .starts_with("the recovery run was refused for good"),
        "{verdict}"
    );
    assert_eq!(quarantine_of(&state, &target).await.unwrap().0, bad);
}

/// A recovery run whose admission is refused other than for a cap or an
/// outage (a 403 of a policy, say: a setting changed since it was
/// proposed) is a human's: the intent stays `recovering`, unsettleable at
/// once, its target not quarantined; once the setting is put right, it is
/// recovered.
#[tokio::test]
async fn a_recovery_run_s_refused_admission_waits_for_a_human() {
    let Some(base) = test_state("action-recovery-admission").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (id, _apply, _) = recovering_intent(&state, &wf).await;
    let target = target_of(&state, &id).await;
    sweep::refuse_recovery_admission(&id, StatusCode::FORBIDDEN);
    let e = sweep::settle_intent(&state, &id).await.unwrap_err();
    assert!(e.is::<sweep::NeedsHuman>(), "{e:#}");
    assert!(
        format!("{e:#}").contains("admission was refused (403 Forbidden)"),
        "{e:#}"
    );
    assert_eq!(intent_state(&state, &id).await, "recovering");
    assert!(quarantine_of(&state, &target).await.is_none());
    let row = dagron_core::db::action_intent(&state.write_pool, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.recover_run_id, None);
}

/// An apply run that ended past its gate while the intent still read it is
/// `recovering`, and recovered as any interrupted apply: the next pass makes
/// its recovery run.
#[tokio::test]
async fn an_apply_run_ended_past_its_gate_is_recovered() {
    let Some(base) = test_state("action-gate-recovered").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = fresh("proposer");
    let (id, apply, _) = at_gate(
        &state,
        &wf,
        caller_named(&proposer),
        caller_named(&proposer),
    )
    .await;
    assert_eq!(look(&state, &id).await["state"], "awaiting_approval");
    // The gate passed and the run ended, the intent not moved off its gate.
    set_task(&state, &apply, "approve", "succeeded").await;
    end_run(&state, &apply, "failed").await;
    let got = read(&state, &id).await;
    assert_eq!(got["state"], "recovering", "{got}");
    assert!(got["verdict"]["reason"]
        .as_str()
        .unwrap()
        .contains("past its gate"));
    assert_eq!(sweep_one(&state, &id).await, sweep::Settled::Recovery);
    assert!(look(&state, &id).await["recover_run"].is_string());
}

// ── A4.4: who reads an intent, and the runs it made ─────────────────────────

/// Someone of their own: a subject and an email no other test shares.
fn person(prefix: &str, groups: &[&str]) -> AuthUser {
    let sub = fresh(prefix);
    AuthUser(SessionClaims {
        email: format!("{sub}@example.com"),
        sub,
        name: String::new(),
        groups: groups.iter().map(|g| g.to_string()).collect(),
        exp: 0,
    })
}

/// A bearer credential for `who`, as the router reads one.
fn bearer_of(state: &AppState, who: &AuthUser) -> String {
    let claims = SessionClaims {
        exp: (chrono::Utc::now() + chrono::TimeDelta::hours(1)).timestamp() as usize,
        ..who.0.clone()
    };
    let jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(state.jwt_secret.as_bytes()),
    )
    .unwrap();
    format!("Bearer {jwt}")
}

/// `who`'s read of the intent `id`: its body, or the refusal.
async fn get_as(state: &AppState, who: AuthUser, id: &str) -> Result<Value, (StatusCode, Value)> {
    get_intent(who, State(state.clone()), Path(id.to_string()))
        .await
        .map(|Json(v)| v)
        .map_err(|(c, Json(e))| (c, e))
}

/// The intents `who` lists, one page of `limit` from `cursor`.
async fn list_as(state: &AppState, who: AuthUser, limit: i64, cursor: Option<String>) -> Value {
    let Json(v) = list_intents(
        who,
        State(state.clone()),
        axum::extract::Query(IntentsQuery {
            state: None,
            cursor,
            limit: Some(limit),
        }),
    )
    .await
    .unwrap();
    v
}

fn lists(page: &Value, id: &str) -> bool {
    page["intents"]
        .as_array()
        .unwrap()
        .iter()
        .any(|i| i["intent_id"] == id)
}

/// An intent is read by an admin, its proposer and an approver its decision
/// names (who keeps the read once its gate has closed), and by no one else:
/// a stranger, a viewer and an agent who are none of those are answered
/// `404 intent_unknown`, as for one that is not there, by the read, the
/// list and a change route alike. What they may ask of it is the routes'.
#[tokio::test]
async fn an_intent_is_read_by_its_readers_alone() {
    let Some(base) = test_state("action-reads").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = person("proposer", &[]);
    let (id, ..) = ready_as(&state, AuthUser(proposer.0.clone()), &wf, &fresh("web")).await;
    let approver = person("approver", &[]);
    let group = fresh("oncall");
    let member = person("member", &[group.as_str()]);
    sqlx::query("UPDATE action_decisions SET approvers = $2 WHERE intent_id = $1")
        .bind(&id)
        .bind(json!([approver.0.email.to_uppercase(), format!("group:{group}")]).to_string())
        .execute(&state.write_pool)
        .await
        .unwrap();
    let admin = person("admin", &["admin"]);
    for who in [
        person("stranger", &[]),
        person("viewer", &["viewer"]),
        person("agent", &["agent"]),
    ] {
        let e = get_as(&state, AuthUser(who.0.clone()), &id)
            .await
            .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::NOT_FOUND, "intent_unknown"),
            "{:?}",
            who.0.groups
        );
        assert!(!lists(
            &list_as(&state, AuthUser(who.0.clone()), 200, None).await,
            &id
        ));
    }
    // A stranger's change of it: not there either.
    let e = withdraw(
        person("stranger", &[]),
        State(state.clone()),
        Path(id.clone()),
        by_token(),
    )
    .await
    .map_err(|(c, Json(e))| (c, e))
    .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::NOT_FOUND, "intent_unknown"));
    // Its readers: what each may ask of it, the routes' word.
    let mine = get_as(&state, AuthUser(proposer.0.clone()), &id)
        .await
        .unwrap();
    assert_eq!(mine["may"]["withdraw"], true, "{mine}");
    assert_eq!(mine["may"]["confirm_stopped"], false, "{mine}");
    let theirs = get_as(&state, AuthUser(approver.0.clone()), &id)
        .await
        .unwrap();
    assert_eq!(
        theirs["may"],
        json!({ "withdraw": false, "execute": false, "rollback": false, "confirm_stopped": false })
    );
    assert!(get_as(&state, AuthUser(admin.0.clone()), &id).await.is_ok());
    // Executed by its proposer, its decision's gate one someone answers;
    // not where it names no approvers, as the execute route refuses it.
    assert_eq!(mine["may"]["execute"], true, "{mine}");
    // Listed with its decision.
    let page = list_as(&state, AuthUser(proposer.0.clone()), 200, None).await;
    let entry = page["intents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["intent_id"] == id.as_str())
        .cloned()
        .unwrap();
    assert_eq!(entry["decision"]["decision"], "approve", "{entry}");
    // The plan its decision kept, to its readers alone.
    let plan_of = |who: AuthUser| {
        let (state, id) = (state.clone(), id.clone());
        async move {
            get_intent_plan(who, State(state), Path(id))
                .await
                .map(|r| r.status())
                .map_err(|(c, Json(e))| (c, e))
        }
    };
    assert_eq!(
        plan_of(AuthUser(member.0.clone())).await.unwrap(),
        StatusCode::OK
    );
    let e = plan_of(person("stranger", &[])).await.unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::NOT_FOUND, "intent_unknown"));
    let r = get_intent_plan(
        AuthUser(proposer.0.clone()),
        State(state.clone()),
        Path(id.clone()),
    )
    .await
    .unwrap();
    let digest = r.headers()["x-dagron-plan-digest"]
        .to_str()
        .unwrap()
        .to_string();
    let bytes = axum::body::to_bytes(r.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(dagron_crypto::bundle::sha256_hex(&bytes), digest);
    assert_eq!(Some(digest.as_str()), mine["plan_digest"].as_str());
    sqlx::query("UPDATE action_decisions SET approvers = '[]' WHERE intent_id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let mine = get_as(&state, AuthUser(proposer.0.clone()), &id)
        .await
        .unwrap();
    assert_eq!(mine["may"]["execute"], false, "{mine}");
    // Named again, for the reads below.
    sqlx::query("UPDATE action_decisions SET approvers = $2 WHERE intent_id = $1")
        .bind(&id)
        .bind(json!([approver.0.email.to_uppercase(), format!("group:{group}")]).to_string())
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert!(
        get_as(&state, AuthUser(member.0.clone()), &id)
            .await
            .is_ok(),
        "by group"
    );
    for who in [&proposer, &approver, &member, &admin] {
        assert!(lists(
            &list_as(&state, AuthUser(who.0.clone()), 200, None).await,
            &id
        ));
    }
    // A named approver keeps the read once the gate has closed.
    sqlx::query("UPDATE action_intents SET state = 'rejected' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert!(get_as(&state, AuthUser(approver.0.clone()), &id)
        .await
        .is_ok());
    // The list's SQL and a read's code say the same of who reads it, ASCII
    // case aside as the gate compares names, and nothing more.
    let (other, ..) = ready_as(&state, AuthUser(proposer.0.clone()), &wf, &fresh("web")).await;
    let named = json!([
        "Ops@Example.com",
        "group:SRE-Team",
        "Sub-Q",
        "Öps@example.com"
    ])
    .to_string();
    sqlx::query("UPDATE action_decisions SET approvers = $2 WHERE intent_id = $1")
        .bind(&other)
        .bind(&named)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let row = dagron_core::db::action_intent(&state.write_pool, &other)
        .await
        .unwrap()
        .unwrap();
    let as_one = |sub: &str, email: &str, groups: &[&str]| {
        AuthUser(SessionClaims {
            sub: sub.to_string(),
            email: email.to_string(),
            name: String::new(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            exp: 0,
        })
    };
    let proposer_email = row.proposed_by.to_uppercase();
    for who in [
        as_one(&fresh("a"), "ops@example.com", &[]),
        as_one(&fresh("a"), "OPS@EXAMPLE.COM", &[]),
        as_one(&fresh("a"), "", &["sre-team"]),
        as_one(&fresh("a"), "", &["SRE-TEAM"]),
        as_one(&fresh("a"), "", &["sre"]),
        as_one("sub-q", "", &[]),
        as_one("SUB-Q", "", &[]),
        as_one(&fresh("a"), "öps@example.com", &[]),
        as_one(&fresh("a"), "Öps@example.com", &[]),
        as_one(&fresh("a"), &proposer_email, &[]),
        as_one(&row.principal.to_uppercase(), "", &[]),
        as_one(&fresh("a"), "", &[]),
    ] {
        let code = crate::readscope::may_read_intent(
            &who.0,
            &row.principal,
            &row.proposed_by,
            Some(&named),
        );
        let listed = lists(
            &list_as(&state, AuthUser(who.0.clone()), 200, None).await,
            &other,
        );
        assert_eq!(
            listed, code,
            "{} {} {:?}",
            who.0.sub, who.0.email, who.0.groups
        );
    }
    // A proposer's stored email is trimmed of ASCII whitespace alike in
    // both (a tab), and of nothing else (a no-break space is kept).
    let plain = row.proposed_by.clone();
    for (stored, reads) in [
        (format!("\t{plain}\t"), true),
        (format!("\u{a0}{plain}"), false),
        (format!("{plain}\u{a0}"), false),
    ] {
        sqlx::query("UPDATE action_intents SET proposed_by = $2 WHERE id = $1")
            .bind(&other)
            .bind(&stored)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let who = as_one(&fresh("a"), &plain, &[]);
        let code = crate::readscope::may_read_intent(&who.0, &row.principal, &stored, Some(&named));
        assert_eq!(code, reads, "{stored:?}");
        let listed = lists(&list_as(&state, who, 200, None).await, &other);
        assert_eq!(listed, code, "{stored:?}");
    }
    sqlx::query("UPDATE action_intents SET proposed_by = $2 WHERE id = $1")
        .bind(&other)
        .bind(&plain)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // A decision whose approvers do not read fails no list: it names no one.
    sqlx::query("UPDATE action_decisions SET approvers = 'not json' WHERE intent_id = $1")
        .bind(&other)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // The stranger (of a group it named) is no reader now; the proposer
    // still is.
    assert!(!lists(
        &list_as(&state, person("stranger", &["sre-team"]), 200, None).await,
        &other
    ));
    assert!(lists(
        &list_as(&state, AuthUser(proposer.0.clone()), 200, None).await,
        &other
    ));
    // An array with anything but strings in it names no one either, as the
    // read in code (a `Vec<String>`) takes it: not even the one it names.
    let mixed = r#"["ops@example.com", 1]"#;
    sqlx::query("UPDATE action_decisions SET approvers = $2 WHERE intent_id = $1")
        .bind(&other)
        .bind(mixed)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let named_one = as_one(&fresh("a"), "ops@example.com", &[]);
    assert!(!crate::readscope::may_read_intent(
        &named_one.0,
        &row.principal,
        &row.proposed_by,
        Some(mixed),
    ));
    assert!(!lists(&list_as(&state, named_one, 200, None).await, &other));
    assert!(lists(
        &list_as(&state, AuthUser(proposer.0.clone()), 200, None).await,
        &other
    ));
    // What jsonb's input refuses besides text that is no JSON (an escape it
    // cannot hold, a number past numeric's range) fails no list either.
    for odd in [r#"["\u0000"]"#, "[1e1000000]"] {
        sqlx::query("UPDATE action_decisions SET approvers = $2 WHERE intent_id = $1")
            .bind(&other)
            .bind(odd)
            .execute(&state.write_pool)
            .await
            .unwrap();
        assert!(
            lists(
                &list_as(&state, AuthUser(proposer.0.clone()), 200, None).await,
                &other
            ),
            "{odd}"
        );
    }
    sqlx::query("UPDATE action_decisions SET approvers = '{\"a\": 1}' WHERE intent_id = $1")
        .bind(&other)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert!(!lists(
        &list_as(&state, person("stranger", &[]), 200, None).await,
        &other
    ));
    assert!(lists(
        &list_as(&state, AuthUser(proposer.0.clone()), 200, None).await,
        &other
    ));
    // The quarantine is an admin's to list.
    let e = recovery::list_quarantine(
        AuthUser(proposer.0.clone()),
        State(state.clone()),
        axum::extract::Query(recovery::QuarantineQuery { cleared: false }),
    )
    .await
    .map_err(|(c, Json(e))| (c, e))
    .unwrap_err();
    assert_eq!(refused_code(&e), (StatusCode::FORBIDDEN, "admin_only"));
}

/// The list pages newest first, the readers' alone, by the cursor it gives.
#[tokio::test]
async fn the_intents_list_pages_newest_first() {
    let Some(state) = test_state("action-list").await else {
        return;
    };
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let me = person("lister", &[]);
    let mut made = Vec::new();
    for _ in 0..3 {
        let (code, Json(v)) = propose_as(
            &state,
            AuthUser(me.0.clone()),
            &wf,
            None,
            scale(&fresh("web"), json!(6)),
        )
        .await
        .unwrap_or_else(|(c, Json(e))| panic!("refused {c}: {e}"));
        assert_eq!(code, StatusCode::CREATED);
        made.push(v["intent_id"].as_str().unwrap().to_string());
    }
    let first = list_as(&state, AuthUser(me.0.clone()), 2, None).await;
    let ids: Vec<&str> = first["intents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["intent_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [made[2].as_str(), made[1].as_str()], "{first}");
    let next = first["next"].as_str().unwrap().to_string();
    let second = list_as(&state, AuthUser(me.0.clone()), 2, Some(next)).await;
    assert_eq!(
        second["intents"][0]["intent_id"],
        made[0].as_str(),
        "{second}"
    );
    assert_eq!(second["next"], Value::Null, "{second}");
    // A cursor this list did not give, and a state that is none: 400.
    for q in [
        IntentsQuery {
            state: None,
            cursor: Some("nope".into()),
            limit: None,
        },
        IntentsQuery {
            state: None,
            cursor: Some("yesterday|i1".into()),
            limit: None,
        },
        IntentsQuery {
            state: None,
            cursor: Some("2026-12-13T00:00:00Z|a b".into()),
            limit: None,
        },
        IntentsQuery {
            state: Some("nowhere".into()),
            cursor: None,
            limit: None,
        },
    ] {
        let e = list_intents(
            AuthUser(me.0.clone()),
            State(state.clone()),
            axum::extract::Query(q),
        )
        .await
        .map_err(|(c, Json(e))| (c, e))
        .unwrap_err();
        assert_eq!(
            refused_code(&e),
            (StatusCode::BAD_REQUEST, "request_invalid")
        );
    }
}

/// Every route about one run by its id (under `/api/runs/{id}`, and
/// `/api/archive/runs/{id}`, as `main.rs` declares them: one added later is
/// walked too) answers a caller who does not read the intent of a run the
/// intent path made as it answers for a run that is not there, byte for
/// byte, a read and a change alike, its id escaped or not (an escape that
/// does not decode is a `400`), and lets its readers through; the list of runs leaves it out for them;
/// the live feed tells of it to its readers alone, and to no one it cannot
/// tell (failing closed).
#[tokio::test]
async fn an_intent_s_runs_are_read_by_its_readers_alone() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let Some(base) = test_state("action-run-reads").await else {
        return;
    };
    // A store, so that an artifact write is answered by its route, not
    // refused for want of one.
    let (state, _dir) = with_store(&base);
    let started = chrono::Utc::now().to_rfc3339();
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let proposer = person("proposer", &[]);
    let (_, v) = propose_as(
        &state,
        AuthUser(proposer.0.clone()),
        &wf,
        None,
        scale(&fresh("web"), json!(6)),
    )
    .await
    .map(|(c, Json(v))| (c, v))
    .unwrap_or_else(|(c, Json(e))| panic!("refused {c}: {e}"));
    let run = v["plan_run"].as_str().unwrap().to_string();
    let stranger = person("stranger", &["viewer"]);
    let admin = person("admin", &["admin"]);

    // The routes, from main.rs's own text.
    let src = include_str!("../../main.rs");
    let mut paths: Vec<String> = Vec::new();
    // A task name of this walk's own, so that what it could have written is
    // told from what any other test writes at once.
    let walk_task = fresh("walk");
    for start in ["\"/api/runs/{", "\"/api/archive/runs/{"] {
        let mut rest = src;
        while let Some(at) = rest.find(start) {
            let tail = &rest[at + 1..];
            let end = tail.find('"').unwrap();
            let path = &tail[..end];
            rest = &tail[end..];
            let path = path
                .replace("{id}", &run)
                .replace("{run_id}", &run)
                .replace("{tid}", "t")
                .replace("{task}", &walk_task)
                .replace("{name}", "plan.json")
                .replace("{*rest}", "x");
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
    }
    assert!(
        paths.len() >= 15,
        "fewer run routes read from main.rs than there are: has its route text changed form? {paths:?}"
    );
    let app = crate::build_app(state.clone(), "").unwrap();
    // An answer as the route gives it: status, content type and body (none
    // for a stream, whose body does not end). One that does not come at once
    // fails the walk: no run route here waits.
    let answer = |method: &'static str, path: String, who: AuthUser| {
        let (app, auth) = (app.clone(), bearer_of(&state, &who));
        async move {
            let asked = format!("{method} {path}");
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", auth)
                .body(Body::empty())
                .unwrap();
            let r = tokio::time::timeout(std::time::Duration::from_secs(3), app.oneshot(req))
                .await
                .unwrap_or_else(|_| panic!("no answer in time to {asked}"))
                .unwrap();
            let status = r.status();
            let kind = r
                .headers()
                .get("content-type")
                .map(|t| t.to_str().unwrap().to_string());
            if kind
                .as_deref()
                .is_some_and(|k| k.starts_with("text/event-stream"))
            {
                return Some((status, kind, None));
            }
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                axum::body::to_bytes(r.into_body(), usize::MAX),
            )
            .await
            .unwrap_or_else(|_| panic!("no whole body in time from {asked}"))
            .unwrap();
            Some((status, kind, Some(body.to_vec())))
        }
    };
    // A stranger's answer about the run, against one about a run that is
    // not there (its id said as the run's): the same, byte for byte, for a
    // read and for a change, its id escaped or not.
    let unknown = uuid::Uuid::new_v4().to_string();
    let escaped_once = format!("%{:02X}{}", run.as_bytes()[0], &run[1..]);
    let escaped_all: String = run.bytes().map(|b| format!("%{b:02X}")).collect();
    for path in &paths {
        for (method, asked) in [
            ("GET", path.clone()),
            ("POST", path.clone()),
            ("GET", path.replacen(&run, &escaped_once, 1)),
            ("GET", path.replacen(&run, &escaped_all, 1)),
            ("POST", path.replacen(&run, &escaped_all, 1)),
        ] {
            let theirs = answer(method, asked.clone(), AuthUser(stranger.0.clone())).await;
            let none = answer(
                method,
                path.replacen(&run, &unknown, 1),
                AuthUser(stranger.0.clone()),
            )
            .await
            .map(|(s, k, b)| {
                let b = b.map(|b| {
                    String::from_utf8_lossy(&b)
                        .replace(&unknown, &run)
                        .into_bytes()
                });
                (s, k, b)
            });
            assert_eq!(
                theirs, none,
                "a stranger's {method} {asked}, against an unknown run's"
            );
        }
        // Escaping that does not decode: refused, never let through.
        let bad = path.replacen(&run, "%ff", 1);
        for method in ["GET", "POST"] {
            let got = answer(method, bad.clone(), AuthUser(stranger.0.clone())).await;
            assert_eq!(
                got.map(|(s, ..)| s),
                Some(StatusCode::BAD_REQUEST),
                "{method} {bad}"
            );
        }
    }
    // A change by one who may change things (not a viewer), each method a
    // route answers, against an unknown run's answer: the same, and nothing
    // written, under the stand-in or to the run. So for a viewer and an
    // agent, whose changes the audit gates refuse before any route: refused
    // alike, whatever the run.
    let writer = person("writer", &[]);
    let viewer = person("viewer", &["viewer"]);
    let agent = AuthUser(SessionClaims {
        sub: format!("{}{}", crate::auth::AGENT_PREFIX, fresh("fixer")),
        email: String::new(),
        name: "fixer (an agent)".to_string(),
        groups: Vec::new(),
        exp: 0,
    });
    let before: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT status, triage_state,
                (SELECT COUNT(*) FROM artifacts WHERE run_id = $1) FROM workflow_runs WHERE id = $1",
    )
    .bind(&run)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    for (path, who) in paths
        .iter()
        .flat_map(|p| [(p, &writer), (p, &viewer), (p, &agent)])
    {
        for method in ["POST", "PUT", "DELETE"] {
            let theirs = answer(method, path.clone(), AuthUser(who.0.clone())).await;
            let none = answer(
                method,
                path.replacen(&run, &unknown, 1),
                AuthUser(who.0.clone()),
            )
            .await
            .map(|(s, k, b)| {
                let b = b.map(|b| {
                    String::from_utf8_lossy(&b)
                        .replace(&unknown, &run)
                        .into_bytes()
                });
                (s, k, b)
            });
            assert_eq!(
                theirs, none,
                "{}'s {method} {path}, against an unknown run's",
                who.0.sub
            );
        }
    }
    // No one at all: `401`, for the run as for a run that is not there,
    // every method, the same answer (asked of a stand-in, whatever the run).
    let anon = |method: &'static str, path: String| {
        let app = app.clone();
        async move {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            let r = tokio::time::timeout(std::time::Duration::from_secs(3), app.oneshot(req))
                .await
                .expect("an answer in time")
                .unwrap();
            let status = r.status();
            let kind = r
                .headers()
                .get("content-type")
                .map(|t| t.to_str().unwrap().to_string());
            let body = axum::body::to_bytes(r.into_body(), usize::MAX)
                .await
                .unwrap();
            (status, kind, body.to_vec())
        }
    };
    for path in &paths {
        let (mut refused, mut routed) = (false, false);
        for method in ["GET", "POST", "PUT", "DELETE"] {
            let theirs = anon(method, path.clone()).await;
            let (s, k, b) = anon(method, path.replacen(&run, &unknown, 1)).await;
            let none = (
                s,
                k,
                String::from_utf8_lossy(&b)
                    .replace(&unknown, &run)
                    .into_bytes(),
            );
            assert_eq!(theirs, none, "no one's {method} {path}");
            // `401`; `405` for a method the route does not take, and `404` for a
            // path no route matches (a catch-all's stand-in segment).
            assert!(
                [
                    StatusCode::UNAUTHORIZED,
                    StatusCode::METHOD_NOT_ALLOWED,
                    StatusCode::NOT_FOUND
                ]
                .contains(&theirs.0),
                "no one's {method} {path}: {}",
                theirs.0
            );
            refused |= theirs.0 == StatusCode::UNAUTHORIZED;
            routed |= theirs.0 != StatusCode::NOT_FOUND;
        }
        assert!(refused || !routed, "no one is refused {path}");
    }
    let after: (String, Option<String>, i64) = sqlx::query_as(
        "SELECT status, triage_state,
                (SELECT COUNT(*) FROM artifacts WHERE run_id = $1) FROM workflow_runs WHERE id = $1",
    )
    .bind(&run)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(before, after, "the run as it was");
    let orphans: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM artifacts a
          WHERE a.created_at >= $1 AND a.task_name = $2
            AND NOT EXISTS (SELECT 1 FROM workflow_runs r WHERE r.id = a.run_id)",
    )
    .bind(&started)
    .bind(&walk_task)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(orphans, 0, "nothing written under a stand-in");

    // Its readers read it.
    for who in [&proposer, &admin] {
        for path in [
            format!("/api/runs/{run}"),
            format!("/api/runs/{escaped_all}"),
        ] {
            let got = answer("GET", path.clone(), AuthUser(who.0.clone())).await;
            assert_eq!(got.map(|(s, ..)| s), Some(StatusCode::OK), "{path}");
        }
    }

    // A repository's runs and refs: theirs to its readers alone.
    let repo = fresh("acme/widgets");
    let marked = sqlx::query(
        "UPDATE run_triggers SET repo = $2, ref = 'refs/heads/main', sha = 'abc' WHERE run_id = $1",
    )
    .bind(&run)
    .bind(&repo)
    .execute(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(marked.rows_affected(), 1, "the plan run's trigger record");
    for (who, sees) in [(&stranger, false), (&proposer, true), (&admin, true)] {
        let (status, _, body) = answer(
            "GET",
            "/api/runs/sources?limit=500".into(),
            AuthUser(who.0.clone()),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::OK);
        let rows: Vec<Value> = serde_json::from_slice(body.as_deref().unwrap()).unwrap();
        assert_eq!(
            rows.iter()
                .any(|r| r["repo"].as_str().is_some_and(|r| r.ends_with(&repo))),
            sees,
            "sources"
        );
        let (status, _, body) = answer(
            "GET",
            format!("/api/runs/refs?repo={repo}"),
            AuthUser(who.0.clone()),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            String::from_utf8_lossy(body.as_deref().unwrap()).contains(&run),
            sees,
            "refs"
        );
    }

    // The list of runs: theirs to its readers alone.
    let listed = |who: AuthUser| {
        let (app, run) = (app.clone(), run.clone());
        let auth = bearer_of(&state, &who);
        async move {
            let r = app
                .oneshot(
                    Request::builder()
                        .uri("/api/runs?limit=500")
                        .header("authorization", auth)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            let body = axum::body::to_bytes(r.into_body(), usize::MAX)
                .await
                .unwrap();
            let rows: Vec<Value> = serde_json::from_slice(&body).unwrap();
            rows.iter().any(|r| r["id"] == run.as_str())
        }
    };
    assert!(!listed(AuthUser(stranger.0.clone())).await);
    assert!(listed(AuthUser(proposer.0.clone())).await);
    assert!(listed(AuthUser(admin.0.clone())).await);

    // The live feed: each reader asked once; one that cannot be told reads
    // no run the intent path made, and every other. The other is one no intent
    // names: a test beside this one clears the mark of an intent's own run.
    let other: Option<String> = sqlx::query_scalar(
        "SELECT r.id FROM workflow_runs r
          WHERE r.action_intent_id IS NULL
            AND NOT EXISTS (SELECT 1 FROM action_intents i
                             WHERE r.id IN (i.plan_run_id, i.apply_run_id, i.recover_run_id))
          LIMIT 1",
    )
    .fetch_optional(&state.write_pool)
    .await
    .unwrap();
    let mut feed = crate::readscope::RunReads::new(None);
    assert!(!feed.reads(&state.read_pool, &run).await);
    if let Some(other) = &other {
        assert!(feed.reads(&state.read_pool, other).await);
    }
    let mut feed = crate::readscope::RunReads::new(Some(stranger.0.clone()));
    // Before the denial is kept (its while counts from after this read).
    let denied_at = std::time::Instant::now();
    assert!(!feed.reads(&state.read_pool, &run).await);
    // Not read, and asked again: its intent made the stranger's (here by
    // hand), the next event is told of.
    let intent = v["intent_id"].as_str().unwrap();
    sqlx::query("UPDATE action_intents SET proposed_by = $2 WHERE id = $1")
        .bind(intent)
        .bind(&stranger.0.email)
        .execute(&state.write_pool)
        .await
        .unwrap();
    // Kept a few seconds, then asked again: told only where the update came
    // within the while (a datastore that stalls past it has the denial out).
    let kept = feed.reads(&state.read_pool, &run).await;
    if denied_at.elapsed() < crate::readscope::DENIAL_KEPT {
        assert!(!kept, "a denial kept a while");
    }
    tokio::time::sleep(crate::readscope::DENIAL_KEPT + std::time::Duration::from_millis(200)).await;
    assert!(
        feed.reads(&state.read_pool, &run).await,
        "a denial is asked again once its while is out"
    );
    let mut feed = crate::readscope::RunReads::new(Some(proposer.0.clone()));
    assert!(feed.reads(&state.read_pool, &run).await);
}

/// The runs a refusal at `max_active_runs` names are the runs of the
/// refused workflow's own name and key (`runs_holding`): a user workflow
/// that takes an action apply run's key is neither held by that apply run
/// nor told of it, and is refused by its own run alone, which it names.
#[tokio::test]
async fn a_key_an_apply_run_holds_names_it_to_no_other_workflow() {
    let Some(base) = test_state("action-key-holders").await else {
        return;
    };
    let (state, _dir) = with_store(&base);
    let wf = fresh("scale");
    save_action(&state, &wf).await;
    let (_, apply, _) = applying(&state, &wf).await;
    let key: Option<String> =
        sqlx::query_scalar("SELECT concurrency_key FROM workflow_runs WHERE id = $1")
            .bind(&apply)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let key = key.expect("an apply run holds its key");
    let yaml = format!(
        "name: {}\nmax_active_runs: 1\nconcurrency_key: '{}'\ntasks:\n  - name: a\n    command: [\"sleep\", \"3600\"]\n",
        fresh("keyed"),
        key.replace('\'', "''")
    );
    let first =
        crate::routes::control::submit_yaml_as(&state, &yaml, &yaml, &BTreeMap::new(), None)
            .await
            .expect("not held by the apply run");
    let (code, why) =
        crate::routes::control::submit_yaml_as(&state, &yaml, &yaml, &BTreeMap::new(), None)
            .await
            .expect_err("held by its own run");
    assert_eq!(code, StatusCode::TOO_MANY_REQUESTS, "{why}");
    assert!(why.contains(&first), "{why}");
    assert!(!why.contains(&apply), "{why}");
}

/// A token the datastore could not look up is refused (`503`), never let on
/// as a caller not authenticated: not past the run read scope, where the
/// route's own lookup could find it good and serve a run unchecked; not by
/// the extractor, as a `401`; and not past the gates of a mutation.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn a_token_that_could_not_be_looked_up_is_refused_not_let_on() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;
    let Some(mut state) = test_state("action-lookup-failed").await else {
        return;
    };
    // The seam: a read pool that answers nothing (nothing listens there).
    state.read_pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(300))
        .connect_lazy("postgres://nobody@127.0.0.1:9/none")
        .unwrap();
    let token = "dgp_0123456789abcdefghijklmnop";
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
    assert_eq!(
        crate::auth::authenticate(&headers, &state).await.err(),
        Some(crate::auth::LookupFailed),
        "told from no credential and a bad one"
    );
    let app = crate::build_app(state, "").unwrap();
    for (method, uri) in [
        ("GET", format!("/api/runs/{}", uuid::Uuid::new_v4())),
        ("GET", "/api/actions/intents".to_string()),
        ("POST", format!("/api/runs/{}/cancel", uuid::Uuid::new_v4())),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(&uri)
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let r = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            r.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {uri}"
        );
    }
}
