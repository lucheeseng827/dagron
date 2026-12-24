//! A one-node dagron-api, through the router it serves,
//! over a SQLite file the engine's own migrations made: what a person does on
//! a laptop or an edge site, request by request. Signing in, a token, a
//! workflow and its versions, runs submitted (once under an
//! `Idempotency-Key`), listed, read, their logs, cancelled and run again; the
//! routes the Postgres build alone serves answer 501, and an unknown one 404.
//! No engine runs here: `scripts/one-node-e2e.sh` runs the two together.

use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::state::AppState;

const EMAIL: &str = "admin@example.com";
const PASSWORD: &str = "one-node-password";

/// A fresh SQLite file, migrated as the engine migrates it, and the state a
/// one-node dagron-api serves from, with one admin in it.
pub(crate) async fn one_node() -> (Router, AppState) {
    // What a handler logs as it fails, on the test's output (`RUST_LOG`).
    static LOGS: std::sync::Once = std::sync::Once::new();
    LOGS.call_once(|| dagron_logging::init("one-node-test"));
    let dir = std::env::temp_dir().join(format!("dagron-api-one-node-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("workflow.db");
    let pool = crate::db::connect(&format!("sqlite://{}", path.display())).await.unwrap();
    let hash = crate::pwhash::hash(PASSWORD.to_string()).await.unwrap();
    sqlx::query("INSERT INTO users (id, email, name, pw_hash, groups, created_at) VALUES ($1, $2, $3, $4, $5, $6)")
        .bind("u-admin")
        .bind(EMAIL)
        .bind("Admin")
        .bind(hash)
        .bind(r#"["admin"]"#)
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&pool)
        .await
        .unwrap();
    let state = AppState {
        token_cache: Default::default(),
        read_pool: pool.clone(),
        write_pool: pool.clone(),
        reads: dagron_core::replica::Reads::primary(pool.clone()),
        tx: tokio::sync::broadcast::channel(16).0,
        jwt_secret: "one-node-test-secret-of-32-bytes!".to_string(),
        cookie_secure: false,
        identity: Arc::new(crate::identity::LocalIdentityProvider::new(pool)),
        artifact_store: None,
        log_store: None,
        rotation_lock: Arc::new(tokio::sync::Mutex::new(())),
        login_limiter: Arc::new(crate::ratelimit::RateLimiter::from_env()),
        listener_ready: Arc::new(AtomicBool::new(true)),
        oidc: None,
        relay: Arc::new(crate::relay::Relay::new(Default::default())),
        inflight: dagron_core::inflight::Caps::OFF,
        team_caps: Arc::new(dagron_core::inflight::TeamCaps::off()),
        action_proposers: Default::default(),
        action_limits: Default::default(),
        action_plan_ttl_secs: dagron_core::action_intent::DEFAULT_PLAN_TTL_SECS,
    };
    (crate::build_app(state.clone(), "").unwrap(), state)
}

/// One request: `(status, the Set-Cookie session if any, the JSON body or Null)`.
pub(crate) async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    session: Option<&str>,
    body: Option<Value>,
    extra: &[(&str, &str)],
) -> (StatusCode, Option<String>, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(s) = session {
        req = req.header(header::COOKIE, format!("{}={s}", crate::auth::SESSION_COOKIE));
        // As the console's browser sends it, from this API's own origin
        // (`csrf`), unless the call says where it came from itself.
        if !extra.iter().any(|(k, _)| k.eq_ignore_ascii_case("sec-fetch-site")) {
            req = req.header("sec-fetch-site", "same-origin");
        }
    }
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    let body = match body {
        Some(v) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let mut req = req.body(body).unwrap();
    // As `into_make_service_with_connect_info` gives each request its peer.
    req.extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 40000))));
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let cookie = resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find_map(|c| {
            c.strip_prefix(&format!("{}=", crate::auth::SESSION_COOKIE))
                .map(|rest| rest.split(';').next().unwrap_or("").to_string())
        });
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    // A handler's plain-text error is kept as text, so a failure says why.
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, cookie, json)
}

pub(crate) async fn signed_in(app: &Router) -> String {
    let (status, cookie, _) = call(
        app,
        "POST",
        "/api/login",
        None,
        Some(json!({ "email": EMAIL, "password": PASSWORD })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "sign-in");
    cookie.expect("a session cookie")
}

const SPEC: &str = "name: one-node\ntasks:\n  - name: a\n    command: [\"sh\", \"-c\", \"echo a\"]\n  - name: b\n    command: [\"sh\", \"-c\", \"echo b\"]\n    depends_on: [a]\n";

#[tokio::test]
async fn a_person_works_a_one_node_install() {
    let (app, state) = one_node().await;
    assert_eq!(call(&app, "GET", "/readyz", None, None, &[]).await.0, StatusCode::OK);

    // Sign-in, who I am, and a token for scripts.
    let (status, _, _) = call(&app, "POST", "/api/login", None,
        Some(json!({ "email": EMAIL, "password": "wrong" })), &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let s = signed_in(&app).await;
    let (status, _, me) = call(&app, "GET", "/api/me", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(me["email"], EMAIL);
    let (status, _, users) = call(&app, "GET", "/api/users", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{users}");
    assert_eq!(users.as_array().map(Vec::len), Some(1));
    let (status, _, token) = call(&app, "POST", "/api/tokens", Some(&s),
        Some(json!({ "name": "ci" })), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{token}");
    let bearer = format!("Bearer {}", token["token"].as_str().unwrap());
    let (status, _, me) = call(&app, "GET", "/api/me", None, None, &[("authorization", &bearer)]).await;
    assert_eq!(status, StatusCode::OK, "the token signs in: {me}");
    let (status, _, tokens) = call(&app, "GET", "/api/tokens", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{tokens}");

    // A workflow, changed once, its versions, paused and active again.
    let (status, _, wf) = call(&app, "POST", "/api/workflows", Some(&s),
        Some(json!({ "spec": SPEC, "description": "on one node" })), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{wf}");
    let id = wf["id"].as_str().unwrap().to_string();
    let (status, _, listed) = call(&app, "GET", "/api/workflows", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(listed.to_string().contains(&id), "{listed}");
    let (status, _, got) = call(&app, "GET", &format!("/api/workflows/{id}"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["description"], "on one node");
    let changed = SPEC.replace("echo b", "echo b2");
    let (status, _, put) = call(&app, "PUT", &format!("/api/workflows/{id}"), Some(&s),
        Some(json!({ "spec": changed })), &[]).await;
    assert_eq!(status, StatusCode::OK, "{put}");
    let (status, _, versions) = call(&app, "GET", &format!("/api/workflows/{id}/versions"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert!(!versions.to_string().is_empty());
    for wanted in ["paused", "active"] {
        let (status, _, body) = call(&app, "POST", &format!("/api/workflows/{id}/state"), Some(&s),
            Some(json!({ "state": wanted })), &[]).await;
        assert_eq!(status, StatusCode::OK, "{wanted}: {body}");
    }

    // Runs: of the workflow, and submitted as YAML, twice under one key.
    let (status, _, run) = call(&app, "POST", &format!("/api/workflows/{id}/run"), Some(&s),
        Some(json!({})), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    let run_id = run["run_id"].as_str().unwrap().to_string();
    let submit = json!({ "yaml": SPEC.replace("name: one-node", "name: submitted") });
    let (status, _, first) = call(&app, "POST", "/api/runs", Some(&s), Some(submit.clone()),
        &[("idempotency-key", "k-1")]).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, _, again) = call(&app, "POST", "/api/runs", Some(&s), Some(submit),
        &[("idempotency-key", "k-1")]).await;
    assert_eq!(status, StatusCode::OK, "a repeat of a key answers its run: {again}");
    assert_eq!(first["run_id"], again["run_id"]);

    let (status, _, runs) = call(&app, "GET", "/api/runs?status=running&limit=10", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{runs}");
    assert_eq!(runs.as_array().map(Vec::len), Some(2), "{runs}");
    let (status, _, runs) = call(&app, "GET", "/api/runs?name=submitted", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{runs}");
    assert_eq!(runs.as_array().map(Vec::len), Some(1), "{runs}");
    let (status, _, detail) = call(&app, "GET", &format!("/api/runs/{run_id}"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    let tasks = detail["tasks"].as_array().expect("tasks");
    assert_eq!(tasks.len(), 2, "{detail}");
    // No engine runs here, so no worker has claimed a task: none has started.
    assert!(
        tasks.iter().all(|t| t.get("started_at") == Some(&serde_json::Value::Null)),
        "{detail}"
    );
    let task_id = tasks[0]["id"].as_str().unwrap().to_string();
    let (status, _, _) = call(&app, "GET", &format!("/api/runs/{run_id}/logs"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = call(&app, "GET", &format!("/api/runs/{run_id}/tasks/{task_id}/logs"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = call(&app, "GET", &format!("/api/runs/{run_id}/spec"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, specs) = call(&app, "GET", &format!("/api/runs/specs?ids={run_id}"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{specs}");
    let (status, _, wf_runs) = call(&app, "GET", &format!("/api/workflows/{id}/runs"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{wf_runs}");
    let (status, _, refs) = call(&app, "GET", "/api/runs/refs?repo=github.com/acme/app", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{refs}");

    // Cancelled, then run again from where it broke.
    let (status, _, cancelled) = call(&app, "POST", &format!("/api/runs/{run_id}/cancel"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{cancelled}");
    let (status, _, rerun) = call(&app, "POST", &format!("/api/runs/{run_id}/rerun"), Some(&s),
        Some(json!({})), &[]).await;
    assert_eq!(status, StatusCode::OK, "{rerun}");

    // Over, as one that succeeded: none to rerun from its failed tasks, and
    // all of it to run whole again.
    for sql in [
        "UPDATE task_runs SET status = 'succeeded' WHERE run_id = $1",
        "UPDATE workflow_runs SET status = 'succeeded' WHERE id = $1",
    ] {
        sqlx::query(sql)
            .bind(&run_id)
            .execute(&state.write_pool)
            .await
            .unwrap();
    }
    let (status, _, refused) = call(
        &app,
        "POST",
        &format!("/api/runs/{run_id}/rerun"),
        Some(&s),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    let (status, _, whole) = call(
        &app,
        "POST",
        &format!("/api/runs/{run_id}/rerun"),
        Some(&s),
        Some(json!({ "from": "all" })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{whole}");
    assert_eq!(whole["rerun"], 2, "{whole}");

    let (status, _, health) = call(&app, "GET", "/api/health", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{health}");

    // What the Postgres build alone serves says so; what no build serves is 404.
    for uri in ["/api/schedules", &format!("/api/runs/{run_id}/graph")] {
        let (status, _, body) = call(&app, "GET", uri, Some(&s), None, &[]).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{uri}: {body}");
        assert!(body["error"].as_str().unwrap_or("").contains("SQLite"), "{uri}: {body}");
    }
    // An action is proposed only where it can be saved: the Postgres build.
    for (method, uri) in [
        ("POST", "/api/actions/k8s-scale/propose"),
        ("GET", "/api/actions/intents/some-intent"),
    ] {
        let body = (method == "POST").then(|| json!({ "reason": "r" }));
        let (status, _, body) = call(&app, method, uri, Some(&s), body, &[]).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{uri}: {body}");
    }
    assert_eq!(call(&app, "GET", "/api/no-such-thing", Some(&s), None, &[]).await.0, StatusCode::NOT_FOUND);

    let (status, _, _) = call(&app, "DELETE", &format!("/api/workflows/{id}"), Some(&s), None, &[]).await;
    assert!(status.is_success(), "delete: {status}");
}

/// The runs the file's triggers have named for the engine (migrations/079).
async fn wakes(state: &AppState) -> Vec<String> {
    sqlx::query_scalar("SELECT run_id FROM run_wakes ORDER BY run_id")
        .fetch_all(&state.read_pool)
        .await
        .unwrap()
}

/// What this process writes on the file is heard by the engine's reconcile
/// loop on the other side of it, whichever SQL wrote it: a
/// gate decided through the route, the run's last task, and a run
/// submitted with no task left in it, each wakes its run.
#[tokio::test]
async fn what_this_process_writes_wakes_the_engine_s_run() {
    let (app, state) = one_node().await;
    let s = signed_in(&app).await;

    let gate = json!({ "yaml": "name: gated\ntasks:\n  - { name: gate, type: approval }\n" });
    let (status, _, run) = call(&app, "POST", "/api/runs", Some(&s), Some(gate), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    let gated = run["run_id"].as_str().unwrap().to_string();
    // The engine's part: the gate parks, and it took the run's wake.
    dagron_core::db::advance_ready_tasks(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM run_wakes")
        .execute(&state.write_pool)
        .await
        .unwrap();
    let gate_id: String = sqlx::query_scalar(
        "SELECT id FROM task_runs WHERE run_id = $1 AND status = 'awaiting_approval'",
    )
    .bind(&gated)
    .fetch_one(&state.read_pool)
    .await
    .unwrap();
    let (status, _, decided) = call(
        &app,
        "POST",
        &format!("/api/runs/{gated}/tasks/{gate_id}/approve"),
        Some(&s),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{decided}");
    assert_eq!(
        wakes(&state).await,
        std::slice::from_ref(&gated),
        "the gate's decision"
    );

    let empty = json!({
        "yaml": "name: tags-only\nparameters: { event: push }\ntasks:\n  - { name: release, command: [\"true\"], when: \"{{ event }} == tag\" }\n"
    });
    let (status, _, run) = call(&app, "POST", "/api/runs", Some(&s), Some(empty), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    let none = run["run_id"].as_str().unwrap().to_string();
    let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_runs WHERE run_id = $1")
        .bind(&none)
        .fetch_one(&state.read_pool)
        .await
        .unwrap();
    assert_eq!(tasks, 0, "the when leaves its task out");
    let mut want = vec![gated, none];
    want.sort();
    assert_eq!(wakes(&state).await, want, "a run of no task");
}

/// The health count reads the partial index of the live runs on this
/// file (migrations/078), not every run.
#[tokio::test]
async fn health_count_plans_on_the_live_index() {
    let (_app, state) = one_node().await;
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(&format!(
        "EXPLAIN QUERY PLAN {}",
        dagron_core::db::LIVE_RUNS_COUNT
    ))
    .fetch_all(&state.read_pool)
    .await
    .unwrap();
    let lines: Vec<&str> = plan.iter().map(|row| row.3.as_str()).collect();
    assert!(
        lines.iter().any(
            |l| l.split_whitespace().any(|w| w == "idx_workflow_runs_live")
                || (cfg!(feature = "enterprise")
                    && l.split_whitespace()
                        .any(|w| w == "idx_workflow_runs_status_created_at"))
        ),
        "{lines:?}"
    );
    assert!(lines.iter().all(|l| !l.starts_with("SCAN")), "{lines:?}");
}

/// The run list a page at a time (SCALE_ROADMAP 0.2): a full page names the
/// next in `X-Next-Cursor`, the last names none, the pages together are
/// every run once, and bounds that do not read are a `400`.
#[tokio::test]
async fn the_run_list_pages_by_its_next_cursor() {
    let (app, _state) = one_node().await;
    let s = signed_in(&app).await;
    for _ in 0..3 {
        let (status, _, made) =
            call(&app, "POST", "/api/runs", Some(&s), Some(json!({ "yaml": SPEC })), &[]).await;
        assert_eq!(status, StatusCode::CREATED, "{made}");
    }
    // A GET, with the X-Next-Cursor it was answered with.
    let list = |uri: String| {
        let app = app.clone();
        let s = s.clone();
        async move {
            let mut req = Request::builder()
                .uri(uri)
                .header(header::COOKIE, format!("{}={s}", crate::auth::SESSION_COOKIE))
                .body(Body::empty())
                .unwrap();
            req.extensions_mut()
                .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 40000))));
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let next = resp
                .headers()
                .get("x-next-cursor")
                .map(|v| v.to_str().unwrap().to_string());
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            let body = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
            (status, next, body)
        }
    };
    let (status, next, first) = list("/api/runs?limit=2".into()).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first.as_array().unwrap().len(), 2);
    let next = next.expect("a full page names the next");
    let (status, after, second) = list(format!("/api/runs?limit=2&cursor={next}")).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second.as_array().unwrap().len(), 1);
    assert_eq!(after, None, "the last page names none");
    let mut ids: Vec<&str> = first
        .as_array()
        .unwrap()
        .iter()
        .chain(second.as_array().unwrap())
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 3, "each run once");

    let (status, _, bounded) = list("/api/runs?since=2000-01-01&until=2000-01-02".into()).await;
    assert_eq!((status, bounded), (StatusCode::OK, json!([])));
    for refused in [
        format!("/api/runs?cursor={next}&offset=2"),
        "/api/runs?since=tomorrow".to_string(),
        "/api/runs?cursor=zz".to_string(),
    ] {
        let (status, _, said) = list(refused.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}: {said}");
    }
}

/// The in-flight valve (SCALE_ROADMAP 0.6) holds a submit as the engine's
/// `POST /runs` holds one: a run whose tasks would take those in flight past
/// the cap is refused, 429, with nothing written, and the `Idempotency-Key`
/// it came with stays free, so the same submit is taken once there is room.
/// At the run cap, a run is refused however small.
#[tokio::test]
async fn a_submit_past_the_in_flight_caps_is_refused() {
    let (_app, state) = one_node().await;
    let capped = |runs: i64, tasks: i64| {
        let state = AppState {
            inflight: dagron_core::inflight::Caps { runs, tasks },
            ..state.clone()
        };
        crate::build_app(state, "").unwrap()
    };
    let runs = || async {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
            .fetch_one(&state.read_pool)
            .await
            .unwrap();
        n
    };
    let app = capped(0, 3);
    let s = signed_in(&app).await;
    // Two tasks each.
    let submit = json!({ "yaml": SPEC });
    let (status, _, first) = call(&app, "POST", "/api/runs", Some(&s), Some(submit.clone()), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "2 in flight of 3: {first}");
    let (status, _, said) = call(&app, "POST", "/api/runs", Some(&s), Some(submit.clone()),
        &[("idempotency-key", "k-1")]).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "2 and 2 more would pass 3: {said}");
    let said = said.as_str().unwrap_or_default();
    assert!(said.contains("2 in flight") && said.contains("MAX_INFLIGHT_TASKS"), "{said}");
    assert_eq!(runs().await, 1, "nothing was written");

    // Once the first has finished, the same submit under the same key is taken.
    for finish in [
        "UPDATE task_runs SET status = 'succeeded'",
        "UPDATE workflow_runs SET status = 'succeeded'",
    ] {
        sqlx::query(finish).execute(&state.write_pool).await.unwrap();
    }
    let (status, _, taken) = call(&app, "POST", "/api/runs", Some(&s), Some(submit.clone()),
        &[("idempotency-key", "k-1")]).await;
    assert_eq!(status, StatusCode::CREATED, "the key was left free: {taken}");

    // A run cap of one, and one in flight: refused however small the run.
    let app = capped(1, 0);
    let one = json!({ "yaml": "name: small\ntasks:\n  - { name: a, command: [\"true\"] }\n" });
    let (status, _, said) = call(&app, "POST", "/api/runs", Some(&s), Some(one), &[]).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{said}");
    assert!(said.as_str().unwrap_or_default().contains("MAX_INFLIGHT_RUNS"), "{said}");
    assert_eq!(runs().await, 2);
}

/// SCALE_ROADMAP 1.5: dagron-api holds a team to its cap as the engine's
/// `POST /runs` does: refused, 429, naming the team and the knob, with nothing
/// written, while another team's run is taken.
#[tokio::test]
async fn a_team_at_its_cap_is_refused_and_another_taken() {
    let (_app, state) = one_node().await;
    let team_caps = Arc::new(dagron_core::inflight::TeamCaps::parse("data:1").unwrap());
    let app = crate::build_app(AppState { team_caps, ..state.clone() }, "").unwrap();
    let s = signed_in(&app).await;
    let of = |team: &str| {
        json!({ "yaml": format!("name: t\nteam: {team}\ntasks:\n  - {{ name: a, command: [\"true\"] }}\n") })
    };
    let (status, _, first) = call(&app, "POST", "/api/runs", Some(&s), Some(of("data")), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, _, said) = call(&app, "POST", "/api/runs", Some(&s), Some(of("data")), &[]).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{said}");
    let said = said.as_str().unwrap_or_default();
    assert!(said.contains("team 'data'") && said.contains("MAX_INFLIGHT_RUNS_PER_TEAM"), "{said}");
    let (status, _, other) = call(&app, "POST", "/api/runs", Some(&s), Some(of("ml")), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "another team's room: {other}");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
        .fetch_one(&state.read_pool)
        .await
        .unwrap();
    assert_eq!(runs, 2, "the refused run wrote nothing");

    // Each run is listed with its team, `?team=` narrows the list to one
    // team's, and a run's detail names its team.
    let (status, _, all) = call(&app, "GET", "/api/runs", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    let mut teams: Vec<&str> = all.as_array().unwrap().iter().map(|r| r["team"].as_str().unwrap()).collect();
    teams.sort();
    assert_eq!(teams, ["data", "ml"]);
    let (status, _, data) = call(&app, "GET", "/api/runs?team=data", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{data}");
    let data = data.as_array().unwrap();
    assert_eq!(data.len(), 1);
    assert_eq!((&data[0]["id"], &data[0]["team"]), (&first["run_id"], &json!("data")));
    let (_, _, none) = call(&app, "GET", "/api/runs?team=other&status=running", Some(&s), None, &[]).await;
    assert_eq!(none, json!([]));
    let id = first["run_id"].as_str().unwrap();
    let (status, _, detail) = call(&app, "GET", &format!("/api/runs/{id}"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["team"], "data");
}

/// A plan submitted through the `state` component at a cap is refused as any
/// submit is, `429`, and not as the server's own fault (`500`): nothing was
/// made, and the same plan is taken once there is room.
#[tokio::test]
async fn a_plan_submitted_at_a_cap_is_told_to_come_back() {
    let (_app, state) = one_node().await;
    let inflight = dagron_core::inflight::Caps { runs: 1, tasks: 0 };
    let app = crate::build_app(AppState { inflight, ..state.clone() }, "").unwrap();
    let s = signed_in(&app).await;
    let plan = json!({
        "plan": { "models": [{ "name": "stg_orders", "reason": "directly_changed", "unit": "full_model" }] },
        "options": { "command_template": ["sh", "-c", "echo {{ model }}"] },
    });
    let submit = || call(&app, "POST", "/api/state/plans/submit", Some(&s), Some(plan.clone()), &[]);
    let (status, _, first) = submit().await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, _, said) = submit().await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "one run in flight of one: {said}");
    assert!(said.as_str().unwrap_or_default().contains("MAX_INFLIGHT_RUNS"), "{said}");

    for finish in [
        "UPDATE task_runs SET status = 'succeeded'",
        "UPDATE workflow_runs SET status = 'succeeded'",
    ] {
        sqlx::query(finish).execute(&state.write_pool).await.unwrap();
    }
    let (status, _, taken) = submit().await;
    assert_eq!(status, StatusCode::CREATED, "taken once there is room: {taken}");
}

/// `?source=` narrows the run list to the runs one kind of submitter made: every
/// rebuild a state plan made is recorded as the `plan` source's, which is how the
/// console's State plans → Applied finds them among everything else.
#[tokio::test]
async fn the_runs_a_state_plan_made_are_listed_by_their_source() {
    let (app, _state) = one_node().await;
    let s = signed_in(&app).await;
    let plan = json!({
        "plan": { "models": [{ "name": "stg_orders", "reason": "directly_changed", "unit": "full_model" }] },
        "options": { "command_template": ["sh", "-c", "echo {{ model }}"] },
    });
    let (status, _, made) =
        call(&app, "POST", "/api/state/plans/submit", Some(&s), Some(plan), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let yaml = json!({ "yaml": "name: by-hand\ntasks:\n  - { name: a, command: [\"true\"] }\n" });
    let (status, _, by_hand) = call(&app, "POST", "/api/runs", Some(&s), Some(yaml), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{by_hand}");

    let ids = |list: &serde_json::Value| -> Vec<String> {
        list.as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap().to_string()).collect()
    };
    let (status, _, plans) = call(&app, "GET", "/api/runs?source=plan", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{plans}");
    assert_eq!(ids(&plans), [made["run_id"].as_str().unwrap()], "the plan's run, and only it");
    let (_, _, none) = call(&app, "GET", "/api/runs?source=ci", Some(&s), None, &[]).await;
    assert_eq!(none, json!([]));
    // An empty `source=` filters nothing.
    let (_, _, all) = call(&app, "GET", "/api/runs?source=", Some(&s), None, &[]).await;
    assert_eq!(ids(&all).len(), 2, "{all}");
}

/// Conversations are served on one node, not answered 501: one made, written
/// to under an idempotency key, read back, and closed, through the router as a caller reaches it.
#[tokio::test]
async fn a_conversation_is_kept_on_one_node() {
    let (app, _state) = one_node().await;
    let s = signed_in(&app).await;
    let (status, _, c) = call(&app, "POST", "/api/conversations", Some(&s),
        Some(json!({ "agent": "triage", "key": "ticket-1" })), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{c}");
    let id = c["id"].as_str().unwrap().to_string();
    let events = format!("/api/conversations/{id}/events");

    let hello = json!({ "payload": { "text": "hello" }, "idempotency_key": "m-1" });
    let (status, _, first) = call(&app, "POST", &events, Some(&s), Some(hello.clone()), &[]).await;
    assert_eq!((status, first), (StatusCode::CREATED, json!({ "seq": 1, "duplicate": false })));
    let (status, _, again) = call(&app, "POST", &events, Some(&s), Some(hello), &[]).await;
    assert_eq!((status, again), (StatusCode::OK, json!({ "seq": 1, "duplicate": true })));

    let (status, _, inbox) = call(&app, "GET", &events, Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(inbox[0]["payload"], json!({ "text": "hello" }));
    assert_eq!(inbox[0]["kind"], "message");
    let (_, _, read) = call(&app, "GET", &format!("/api/conversations/{id}"), Some(&s), None, &[]).await;
    assert_eq!((read["event_seq"].as_i64(), read["status"].as_str()), (Some(1), Some("open")));

    let (status, _, _) = call(&app, "POST", &format!("/api/conversations/{id}/close"), Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = call(&app, "POST", &events, Some(&s), Some(json!({ "payload": 1 })), &[]).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _, _) = call(&app, "GET", "/api/conversations/nope", None, None, &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "signed in only");
}

/// A2: a worker serves a conversation on one node, over the runner
/// protocol, as on Postgres: registered with an admin's join token, its
/// session opened for its agent (one that serves none is refused: the engine
/// runs every task here), the conversation claimed under a fence, held by
/// its heartbeat, a step journaled once, and the activation completed.
#[tokio::test]
async fn a_worker_serves_a_conversation_on_one_node() {
    let (app, _state) = one_node().await;
    let s = signed_in(&app).await;
    let (status, _, about) = call(&app, "GET", "/runner/v1", None, None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{about}");

    let (status, _, minted) = call(&app, "POST", "/api/runners/join-tokens", Some(&s),
        Some(json!({ "labels": ["agent-triage"], "max_uses": 1 })), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{minted}");
    let (status, _, reg) = call(&app, "POST", "/runner/v1/register", None, Some(json!({
        "join_token": minted["token"], "name": "worker", "capacity": 2, "version": "0.14.0",
    })), &[]).await;
    assert_eq!(status, StatusCode::CREATED, "{reg}");
    assert_eq!(reg["labels"], json!(["agent-triage"]));
    let bearer = format!("Bearer {}", reg["token"].as_str().unwrap());
    let auth = [("authorization", bearer.as_str())];

    let open = |agents: Value| json!({
        "capacity": 2, "version": "0.14.0", "protocols": [0], "agents": agents,
    });
    let (status, _, refused) = call(&app, "POST", "/runner/v1/sessions", None, Some(open(json!([]))), &auth).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{refused}");
    assert!(refused["detail"].as_str().unwrap().contains("conversations alone"), "{refused}");
    let (status, _, session) =
        call(&app, "POST", "/runner/v1/sessions", None, Some(open(json!(["triage"]))), &auth).await;
    assert_eq!(status, StatusCode::CREATED, "{session}");
    assert_eq!(session["agents"], json!(["triage"]));
    let session_id = session["session_id"].as_str().unwrap().to_string();
    let claim = format!("/runner/v1/sessions/{session_id}/claim?wait=0");
    let heartbeat = format!("/runner/v1/sessions/{session_id}/heartbeat");

    // Nothing to do yet: an empty claim.
    let (status, _, empty) = call(&app, "POST", &claim, None, None, &auth).await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["activations"], Value::Null, "{empty}");

    let (_, _, c) = call(&app, "POST", "/api/conversations", Some(&s), Some(json!({ "agent": "triage" })), &[]).await;
    let id = c["id"].as_str().unwrap().to_string();
    let (status, _, _) = call(&app, "POST", &format!("/api/conversations/{id}/events"), Some(&s),
        Some(json!({ "payload": { "text": "the build is red" } })), &[]).await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, _, claimed) = call(&app, "POST", &claim, None, None, &auth).await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let activation = &claimed["activations"][0];
    assert_eq!(activation["conversation"]["id"], id.as_str(), "{claimed}");
    assert_eq!(activation["events"][0]["payload"]["text"], "the build is red");
    let fence = activation["conversation"]["version"].as_i64().unwrap();
    // Held: claimed again, it is not handed out twice.
    let (_, _, again) = call(&app, "POST", &claim, None, None, &auth).await;
    assert_eq!(again["activations"], Value::Null, "{again}");

    // The heartbeat keeps it; one under an old fence is said to be lost.
    let (status, _, ack) = call(&app, "POST", &heartbeat, None,
        Some(json!({ "activations": [{ "conversation_id": id, "fence": fence }] })), &auth).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert_eq!(ack["lost_activations"], Value::Null, "{ack}");
    let (_, _, ack) = call(&app, "POST", &heartbeat, None,
        Some(json!({ "activations": [{ "conversation_id": id, "fence": fence - 1 }] })), &auth).await;
    assert_eq!(ack["lost_activations"], json!([id]), "{ack}");

    let step = json!({ "fence": fence, "step": {
        "step_key": "1.0:classify", "turn": 1, "kind": "llm", "status": "succeeded",
        "output": { "label": "flaky" },
    }});
    let journal = format!("/runner/v1/conversations/{id}/journal");
    let (status, _, first) = call(&app, "POST", &journal, None, Some(step.clone()), &auth).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["recorded"], "written", "{first}");
    let (status, _, replay) = call(&app, "POST", &journal, None, Some(step), &auth).await;
    assert_eq!((status, replay["recorded"].as_str()), (StatusCode::OK, Some("existing")),
        "a step is recorded once: {replay}");

    let (status, _, done) = call(&app, "POST", &format!("/runner/v1/conversations/{id}/complete"), None,
        Some(json!({ "fence": fence, "completion": { "read_through": 1, "seen_through": 1 } })), &auth).await;
    assert_eq!((status, done), (StatusCode::OK, json!({ "completed": true })));
    let (_, _, read) = call(&app, "GET", &format!("/api/conversations/{id}"), Some(&s), None, &[]).await;
    assert_eq!((read["read_seq"].as_i64(), read["claimed_by"].as_str()), (Some(1), None), "{read}");
    let (_, _, steps) = call(&app, "GET", &format!("/api/conversations/{id}/journal"), Some(&s), None, &[]).await;
    assert_eq!(steps[0]["output"], json!({ "label": "flaky" }), "{steps}");

    // The runner and its session are listed, as on Postgres.
    let (status, _, runners) = call(&app, "GET", "/api/runners", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{runners}");
    assert_eq!(runners[0]["sessions"][0]["labels"], json!(["agent-triage"]), "{runners}");
    let (status, _, queue) = call(&app, "GET", "/api/runners/queue", Some(&s), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{queue}");
    assert_eq!(queue["labels"][0]["label"], "agent-triage", "{queue}");
    assert_eq!(queue["labels"][0]["sessions"], 1, "{queue}");
}

/// R8: the run-wide log view reads the end of a long log on SQLite, cut in
/// the query, and says so.
#[tokio::test]
async fn the_run_log_view_reads_the_end_of_a_long_log() {
    let (app, state) = one_node().await;
    let s = signed_in(&app).await;
    let spec = "name: long-log\ntasks:\n  - name: big\n    command: [\"true\"]\n  - name: small\n    command: [\"true\"]\n";
    let (status, _, run) = call(
        &app,
        "POST",
        "/api/runs",
        Some(&s),
        Some(json!({ "yaml": spec })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    let run = run["run_id"].as_str().unwrap().to_string();
    let mut ids = Vec::new();
    for name in ["big", "small"] {
        let id: String =
            sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1 AND name = $2")
                .bind(&run)
                .bind(name)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        ids.push(id);
    }
    crate::routes::logs::check_the_run_view_reads_each_log_s_end(&state, &run, &ids[0], &ids[1])
        .await;
    // Through the router: the new fields are on the wire.
    let (status, _, view) = call(
        &app,
        "GET",
        &format!("/api/runs/{run}/logs?limit=1"),
        Some(&s),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{view}");
    assert_eq!(view["cut"], true);
    let tasks = view["tasks"].as_array().unwrap();
    let big = tasks.iter().find(|t| t["name"] == "big").unwrap();
    assert_eq!(big["cut"], true);
    assert!(big["offset"].as_u64().unwrap() > 0);
    assert!(big["size"].as_u64().unwrap() > dagron_core::models::RUN_LOG_TAIL_CHARS as u64);
    let small = tasks.iter().find(|t| t["name"] == "small").unwrap();
    assert_eq!(
        (&small["cut"], &small["offset"], &small["size"]),
        (&json!(false), &json!(0), &json!(3))
    );
}

/// R8: the task view's window, cut in the query on SQLite, answers as the
/// window cut from the whole log.
#[tokio::test]
async fn the_task_log_window_is_cut_in_the_query() {
    let (app, state) = one_node().await;
    let s = signed_in(&app).await;
    let spec = "name: windowed\ntasks:\n  - name: one\n    command: [\"true\"]\n";
    let (status, _, run) = call(
        &app,
        "POST",
        "/api/runs",
        Some(&s),
        Some(json!({ "yaml": spec })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{run}");
    let run = run["run_id"].as_str().unwrap().to_string();
    let task: String = sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1")
        .bind(&run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    crate::routes::logs::check_the_task_window_is_cut_in_the_query(&state, &run, &task).await;
}
