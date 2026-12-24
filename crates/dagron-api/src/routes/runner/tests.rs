//! The runner protocol against a real database (`TEST_DATABASE_URL`; skipped
//! without one). Each test serves a runner class of its own, so that its
//! claims take its own rows of the shared database and no other test's.

use std::collections::BTreeMap;

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use serde_json::Value;

use dagron_core::db;
use dagron_core::runner::{Heartbeat, Held, LogSegment, OpenSession, Outcome, Report, Secrets, TokensReserve, TokensSettle};

use super::*;
use crate::auth::{AuthUser, SessionAuth, SessionClaims};
use crate::routes::control;
use crate::routes::ops::redrive_tests::test_state;

fn admin() -> SessionClaims {
    SessionClaims {
        sub: "admin-1".into(),
        email: "admin@example.com".into(),
        name: "Admin".into(),
        groups: vec!["admin".into()],
        exp: 0,
    }
}

async fn body(resp: Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

fn bearer(token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    h
}

fn class() -> String {
    format!("rr-{}", uuid::Uuid::new_v4().simple())
}

/// A join token for `labels`, as an admin mints it.
async fn join_token(state: &AppState, labels: &[&str], max_uses: i32) -> String {
    let (status, Json(view)) = admin::create_join_token(
        SessionAuth(admin()),
        State(state.clone()),
        Json(admin::NewJoinToken {
            labels: labels.iter().map(|l| l.to_string()).collect(),
            max_uses: Some(max_uses),
            ttl_secs: None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::CREATED);
    view.token.unwrap()
}

/// A runner registered for `label`: its id and credential.
async fn runner(state: &AppState, label: &str) -> (String, String) {
    let token = join_token(state, &[label], 1).await;
    let (status, reg) = body(
        register(
            State(state.clone()),
            Json(dagron_core::runner::RegisterRequest {
                join_token: token,
                name: Some("test-runner".into()),
                labels: vec![],
                os: Some("linux".into()),
                arch: Some("x86_64".into()),
                capacity: 4,
                version: Some("0.1.0".into()),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{reg}");
    (
        reg["runner_id"].as_str().unwrap().into(),
        reg["token"].as_str().unwrap().into(),
    )
}

async fn session(state: &AppState, token: &str, capacity: u32, secrets: Secrets) -> String {
    let (status, s) = body(
        open_session(
            State(state.clone()),
            bearer(token),
            Json(OpenSession {
                labels: vec![],
                capacity,
                version: "0.1.0".into(),
                protocols: vec![0],
                secrets,
                os: None,
                arch: None,
                agents: vec![],
            }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{s}");
    assert_eq!(s["protocol"], 0);
    s["session_id"].as_str().unwrap().into()
}

/// A run of `tasks` (YAML list items) in runner class `class`, its tasks
/// made ready as an engine's tick would.
async fn run_of(state: &AppState, class: &str, tasks: &str) -> String {
    let yaml = format!("name: {class}\nrunner_class: {class}\ntasks:\n{tasks}");
    let run = control::submit_yaml_as(state, &yaml, &yaml, &BTreeMap::new(), None)
        .await
        .unwrap();
    db::advance_ready_tasks(&state.write_pool).await.unwrap();
    run
}

async fn claim_now(state: &AppState, token: &str, session: &str) -> Value {
    let (status, claimed) = body(
        claim(
            State(state.clone()),
            Path(session.to_string()),
            Query(ClaimParams { wait: Some(0) }),
            bearer(token),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    claimed
}

async fn heartbeat_of(
    state: &AppState,
    token: &str,
    session: &str,
    running: Vec<Held>,
) -> (StatusCode, Value) {
    body(
        heartbeat(
            State(state.clone()),
            Path(session.to_string()),
            bearer(token),
            Json(Heartbeat { running, activations: vec![] }),
        )
        .await,
    )
    .await
}

async fn row(state: &AppState, task: &str) -> (String, Option<String>, Option<String>, i64, i64) {
    sqlx::query_as(
        "SELECT status, claimed_by, session_id, version, attempt FROM task_runs WHERE id = $1",
    )
    .bind(task)
    .fetch_one(&state.write_pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_join_token_enrols_once_and_a_session_speaks_a_protocol_both_ends_do() {
    let Some(state) = test_state("runner-register").await else {
        return;
    };
    let label = class();
    let token = join_token(&state, &[&label], 1).await;
    let request = |token: String, labels: Vec<String>| dagron_core::runner::RegisterRequest {
        join_token: token,
        name: None,
        labels,
        os: None,
        arch: None,
        capacity: 2,
        version: None,
    };
    // A label the token does not allow is refused, and spends nothing.
    let (status, _) = body(
        register(
            State(state.clone()),
            Json(request(token.clone(), vec!["other".into()])),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, reg) =
        body(register(State(state.clone()), Json(request(token.clone(), vec![]))).await).await;
    assert_eq!(status, StatusCode::CREATED, "{reg}");
    assert_eq!(reg["labels"], serde_json::json!([label]));
    assert!(reg["token"].as_str().unwrap().starts_with("dgr_"));
    // Used up.
    let (status, again) =
        body(register(State(state.clone()), Json(request(token, vec![]))).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{again}");

    let credential = reg["token"].as_str().unwrap().to_string();
    let open = |protocols: Vec<u32>, labels: Vec<String>| OpenSession {
        labels,
        capacity: 1,
        version: "0.1.0".into(),
        protocols,
        secrets: Secrets::Server,
        os: None,
        arch: None,
        agents: vec![],
    };
    let (status, p) = body(
        open_session(
            State(state.clone()),
            bearer(&credential),
            Json(open(vec![7, 8], vec![])),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UPGRADE_REQUIRED, "{p}");
    assert_eq!(p["title"], "No common protocol");
    let (status, _) = body(
        open_session(
            State(state.clone()),
            bearer(&credential),
            Json(open(vec![0], vec!["other".into()])),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, s) = body(
        open_session(
            State(state.clone()),
            bearer(&credential),
            Json(open(vec![0, 1], vec![])),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{s}");
    assert_eq!(
        (s["protocol"].as_u64(), s["heartbeat_secs"].as_i64()),
        (Some(0), Some(30))
    );
    // Not a credential.
    let (status, _) = body(
        open_session(
            State(state.clone()),
            bearer("dgr_nope_nope_nope"),
            Json(open(vec![0], vec![])),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_claim_takes_its_labels_ready_tasks_and_a_heartbeat_says_which_to_stop() {
    let Some(state) = test_state("runner-claim").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 2, Secrets::Server).await;
    let run = run_of(
        &state,
        &label,
        "  - name: a\n    command: [\"echo\", \"a\"]\n  - name: b\n    command: [\"echo\", \"b\"]\n  - name: c\n    command: [\"echo\", \"c\"]\n",
    )
    .await;

    // Two, as the session runs two at once.
    let claimed = claim_now(&state, &token, &session_id).await;
    let tasks = claimed["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2, "{claimed}");
    // Full: nothing more until one is over.
    assert!(claim_now(&state, &token, &session_id).await["tasks"]
        .as_array()
        .unwrap()
        .is_empty());

    let mut held = Vec::new();
    for job in tasks {
        let task = job["task_id"].as_str().unwrap();
        let (status, by, held_by, version, attempt) = row(&state, task).await;
        assert_eq!(status, "running");
        assert_eq!(held_by.as_deref(), Some(session_id.as_str()));
        assert!(by.unwrap().ends_with(&format!("/{session_id}")));
        assert_eq!(
            (job["fence"].as_i64(), attempt, job["attempt"].as_i64()),
            (Some(version), 1, Some(0))
        );
        let env = job["env"].as_array().unwrap();
        assert!(env
            .iter()
            .any(|e| e["name"] == "DAGRON_TASK_ID" && e["value"] == task));
        assert!(env
            .iter()
            .any(|e| e["name"] == "DAGRON_RUN_ID" && e["value"] == run.as_str()));
        // R6: the attempt's key, as an engine gives it.
        let key = format!("{run}:{task}:1");
        assert!(
            env.iter()
                .any(|e| e["name"] == "DAGRON_IDEMPOTENCY_KEY" && e["value"] == key.as_str()),
            "{env:?}"
        );
        held.push(Held {
            task_id: task.to_string(),
            fence: version,
        });
    }

    let (status, ack) = heartbeat_of(&state, &token, &session_id, held.clone()).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert!(ack["cancel"].as_array().unwrap().is_empty());
    assert_eq!(ack["drain"], false);

    // A cancel reaches the work at the next heartbeat, and so does a fence
    // that is not the task's.
    db::cancel_run(&state.write_pool, &run).await.unwrap();
    let mut stale = held.clone();
    stale[1].fence += 1;
    let (_, ack) = heartbeat_of(&state, &token, &session_id, stale).await;
    let mut cancel: Vec<String> = ack["cancel"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    cancel.sort();
    let mut want: Vec<String> = held.iter().map(|h| h.task_id.clone()).collect();
    want.sort();
    assert_eq!(cancel, want);
}

#[tokio::test]
async fn a_result_is_kept_once_under_its_fence_for_an_engine_to_apply() {
    let Some(state) = test_state("runner-result").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: t\n    command: [\"false\"]\n    max_attempts: 2\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let job = &claimed["tasks"][0];
    let task = job["task_id"].as_str().unwrap().to_string();
    let fence = job["fence"].as_i64().unwrap();
    let report = |fence: i64| Report {
        session_id: session_id.clone(),
        fence,
        outcome: Outcome::Failed,
        exit_code: Some(1),
        output: "it failed".into(),
        retryable: true,
        end_unconfirmed: Some(false),
    };

    let (status, _) = body(
        result(
            State(state.clone()),
            Path(task.clone()),
            bearer(&token),
            Json(report(fence + 1)),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, kept) = body(
        result(
            State(state.clone()),
            Path(task.clone()),
            bearer(&token),
            Json(report(fence)),
        )
        .await,
    )
    .await;
    assert_eq!(
        (status, kept["recorded"].as_bool()),
        (StatusCode::OK, Some(true))
    );
    let (status, again) = body(
        result(
            State(state.clone()),
            Path(task.clone()),
            bearer(&token),
            Json(report(fence)),
        )
        .await,
    )
    .await;
    assert_eq!(
        (status, again["duplicate"].as_bool()),
        (StatusCode::OK, Some(true))
    );

    // A session holding a task whose result waits holds it still: no new
    // claim, and the session sweep leaves it for its result.
    let taken = db::take_runner_results(&state.write_pool, "engine-test", 1000)
        .await
        .unwrap();
    let word = taken
        .into_iter()
        .find(|w| w.task_id == task)
        .expect("the result is taken");
    assert_eq!(
        (word.fence, word.attempt, word.outcome.as_str()),
        (fence, 0, "failed")
    );
    assert_eq!(word.output.as_deref(), Some("it failed"));
    assert!(word.retryable);
    assert!(word.claimed_by.ends_with(&session_id));
    // Taken: not taken again until a minute has gone by.
    let again = db::take_runner_results(&state.write_pool, "engine-other", 1000)
        .await
        .unwrap();
    assert!(again.iter().all(|w| w.task_id != task));
    db::drop_runner_results(&state.write_pool, &[(task.clone(), fence)])
        .await
        .unwrap();
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runner_results WHERE task_id = $1")
        .bind(&task)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

/// A runner's word that its timeout is not to be tried again (the task's
/// process was not seen to go) is kept as it was said, for the engine's retry
/// branch; a runner that does not say it is kept as one that may be retried.
#[tokio::test]
async fn a_result_s_word_on_whether_it_may_be_tried_again_is_kept() {
    let Some(state) = test_state("runner-result-retryable").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 2, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: a\n    command: [\"sleep\", \"600\"]\n    max_attempts: 3\n  - name: b\n    command: [\"sleep\", \"600\"]\n    max_attempts: 3\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let jobs = claimed["tasks"].as_array().unwrap();
    assert_eq!(jobs.len(), 2, "{claimed}");
    // As the wire carries them: one said not to be tried again, and one of a
    // runner that predates the word.
    let words = [(&jobs[0], Some(false)), (&jobs[1], None)];
    for (job, retryable) in words {
        let mut wire = json!({
            "session_id": session_id, "fence": job["fence"], "outcome": "timed_out",
            "output": "timed out",
        });
        if let Some(retryable) = retryable {
            wire["retryable"] = json!(retryable);
        }
        let report: Report = serde_json::from_value(wire).unwrap();
        let (status, kept) = body(
            result(
                State(state.clone()),
                Path(job["task_id"].as_str().unwrap().to_string()),
                bearer(&token),
                Json(report),
            )
            .await,
        )
        .await;
        assert_eq!(
            (status, kept["recorded"].as_bool()),
            (StatusCode::OK, Some(true))
        );
    }
    for (job, retryable) in words {
        let kept: bool =
            sqlx::query_scalar("SELECT retryable FROM runner_results WHERE task_id = $1")
                .bind(job["task_id"].as_str().unwrap())
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        assert_eq!(kept, retryable.unwrap_or(true), "{job}");
    }
    // The database is every live test's: what this one kept goes.
    let applied: Vec<(String, i64)> = words
        .iter()
        .map(|(job, _)| {
            (
                job["task_id"].as_str().unwrap().to_string(),
                job["fence"].as_i64().unwrap(),
            )
        })
        .collect();
    db::drop_runner_results(&state.write_pool, &applied)
        .await
        .unwrap();
    let left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM runner_results WHERE task_id = ANY($1)")
            .bind(applied.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>())
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_session_whose_lease_lapses_has_its_tasks_taken_back() {
    let Some(state) = test_state("runner-expiry").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: t\n    command: [\"sleep\", \"600\"]\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();

    // An engine's own expired-lease sweep passes a session's task by, however
    // old its lease: the session's lease is what holds it.
    sqlx::query(
        "UPDATE task_runs SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&task)
    .execute(&state.write_pool)
    .await
    .unwrap();
    db::recover_expired_leases(&state.write_pool).await.unwrap();
    assert_eq!(row(&state, &task).await.0, "running");

    // The runner is killed: its heartbeats stop, and its lease lapses.
    sqlx::query(
        "UPDATE runner_sessions SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&session_id)
    .execute(&state.write_pool)
    .await
    .unwrap();
    // Any engine's sweep takes it: another test's may have, already.
    db::recover_expired_sessions(&state.write_pool)
        .await
        .unwrap();
    let (status, by, held_by, _, _) = row(&state, &task).await;
    assert_eq!((status.as_str(), by, held_by), ("ready", None, None));
    let (status, _) = heartbeat_of(&state, &token, &session_id, vec![]).await;
    assert_eq!(status, StatusCode::GONE);

    // Another session of the runner completes it.
    let next = session(&state, &token, 1, Secrets::Server).await;
    let claimed = claim_now(&state, &token, &next).await;
    assert_eq!(claimed["tasks"][0]["task_id"].as_str(), Some(task.as_str()));
    assert_eq!(
        row(&state, &task).await.4,
        2,
        "the lapsed claim spent its attempt, as a lapsed lease does"
    );
}

/// A runner cut off from dagron-api fences itself and says nothing; its
/// session lapses unheard. The sweep hands the task on, counting a lost
/// worker, to the next session under the next fence, and a result sent late
/// under the first claim (one a runner without the fence would send) is
/// refused: the task is the second's.
#[tokio::test]
async fn a_lapsed_session_s_task_goes_on_under_a_new_fence_and_its_late_word_is_refused() {
    let Some(state) = test_state("runner-fenced").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let first = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: t\n    command: [\"sleep\", \"600\"]\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &first).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();
    let fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    let lost = |state: AppState, task: String| async move {
        sqlx::query_scalar::<_, i32>("SELECT lost_workers FROM task_runs WHERE id = $1")
            .bind(task)
            .fetch_one(&state.write_pool)
            .await
            .unwrap()
    };
    let before = lost(state.clone(), task.clone()).await;

    // Not a word from the runner: its session lapses, and is swept.
    sqlx::query(
        "UPDATE runner_sessions SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&first)
    .execute(&state.write_pool)
    .await
    .unwrap();
    db::recover_expired_sessions(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(row(&state, &task).await.0, "ready");
    assert_eq!(lost(state.clone(), task.clone()).await, before + 1, "a lost worker counted");

    let second = session(&state, &token, 1, Secrets::Server).await;
    let claimed = claim_now(&state, &token, &second).await;
    assert_eq!(claimed["tasks"][0]["task_id"].as_str(), Some(task.as_str()));
    let next_fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    assert!(next_fence > fence, "a fence past the first's: {fence} then {next_fence}");

    let late = |session_id: &str| Report {
        session_id: session_id.to_string(),
        fence,
        outcome: Outcome::Succeeded,
        exit_code: Some(0),
        output: "late".into(),
        retryable: true,
        end_unconfirmed: Some(false),
    };
    // In the lapsed session: gone. Under the old fence in the live one: not
    // the task's claim any more.
    for (session_id, refused) in [(&first, StatusCode::GONE), (&second, StatusCode::CONFLICT)] {
        let (status, said) = body(
            result(
                State(state.clone()),
                Path(task.clone()),
                bearer(&token),
                Json(late(session_id)),
            )
            .await,
        )
        .await;
        assert_eq!(status, refused, "{said}");
    }
    let (status, by, held_by, version, _) = row(&state, &task).await;
    assert_eq!(
        (status.as_str(), by.is_some(), held_by.as_deref(), version),
        ("running", true, Some(second.as_str()), next_fence),
        "still the second session's"
    );
}

/// R2: a task whose runner is lost every time it runs it is failed at
/// `DAGRON_LOST_WORKER_LIMIT`, saying why in its output and its log, instead
/// of handed out for ever.
#[tokio::test]
async fn a_task_whose_runner_is_lost_every_time_fails_at_the_limit() {
    let Some(state) = test_state("runner-poison").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    run_of(
        &state,
        &label,
        "  - name: t\n    command: [\"sleep\", \"600\"]\n",
    )
    .await;
    let limit = dagron_core::db::lost_worker_limit();
    let mut task = String::new();
    for lost in 1..=limit {
        let session_id = session(&state, &token, 1, Secrets::Server).await;
        let claimed = claim_now(&state, &token, &session_id).await;
        task = claimed["tasks"][0]["task_id"]
            .as_str()
            .unwrap_or_else(|| panic!("loss {lost}: the task is handed out again: {claimed}"))
            .to_string();
        // The runner streamed some of the task's log before it went.
        sqlx::query("UPDATE task_runs SET log = 'step 1 of 3\n' WHERE id = $1")
            .bind(&task)
            .execute(&state.write_pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE runner_sessions SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
        )
        .bind(&session_id)
        .execute(&state.write_pool)
        .await
        .unwrap();
        db::recover_expired_sessions(&state.write_pool)
            .await
            .unwrap();
    }
    let (status, output, lost): (String, Option<String>, i32) = sqlx::query_as(
        "SELECT status, output, lost_workers FROM task_runs WHERE id = $1",
    )
    .bind(&task)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!((status.as_str(), i64::from(lost)), ("failed", limit));
    assert!(
        output
            .unwrap_or_default()
            .contains(&format!("its worker was lost {limit} times")),
        "the task says why it failed"
    );
    let log: Option<String> = sqlx::query_scalar("SELECT log FROM task_runs WHERE id = $1")
        .bind(&task)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    let log = log.unwrap_or_default();
    assert!(
        log.starts_with("step 1 of 3\n") && log.contains(&format!("its worker was lost {limit} times")),
        "the log the views prefer says why too: {log:?}"
    );
    let next = session(&state, &token, 1, Secrets::Server).await;
    let claimed = claim_now(&state, &token, &next).await;
    assert!(
        claimed["tasks"]
            .as_array()
            .is_none_or(|tasks| tasks.iter().all(|t| t["task_id"].as_str() != Some(task.as_str()))),
        "nobody is handed it again: {claimed}"
    );
}

/// R2 against a late result: the sweep picks a lapsed session's task at its
/// last lost worker, and the runner's result comes in before the sweep fails
/// it (the route takes a lapsed session's word while its row exists). The
/// task is left for that result, not failed for a lost worker: the sweep is
/// held on the task's row while the result is kept, then let go.
#[tokio::test]
async fn a_result_kept_after_the_sweep_picked_the_task_keeps_it_from_failing() {
    let Some(state) = test_state("runner-late-result").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: t\n    command: [\"sleep\", \"600\"]\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();
    let fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    let limit = dagron_core::db::lost_worker_limit();
    let last = i32::try_from(limit - 1).unwrap();
    sqlx::query("UPDATE task_runs SET lost_workers = $2 WHERE id = $1")
        .bind(&task)
        .bind(last)
        .execute(&state.write_pool)
        .await
        .unwrap();

    // Hold the task's row first, so that no sweep, this test's or another's,
    // can fail it before the result is in.
    let mut hold = state.write_pool.begin().await.unwrap();
    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *hold)
        .await
        .unwrap();
    sqlx::query("SELECT 1 FROM task_runs WHERE id = $1 FOR UPDATE")
        .bind(&task)
        .execute(&mut *hold)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE runner_sessions SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&session_id)
    .execute(&state.write_pool)
    .await
    .unwrap();

    // The sweep picks the task (no result yet) and waits on its row.
    let sweep = tokio::spawn({
        let pool = state.write_pool.clone();
        async move { db::recover_expired_sessions(&pool).await }
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                             WHERE $1 = ANY (pg_blocking_pids(pid))
                               AND query LIKE '%RETURNING lost_workers%')",
        )
        .bind(holder)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline && !sweep.is_finished(),
            "the sweep never came to fail the task"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // The runner's result is kept meanwhile, as the route keeps it.
    sqlx::query(
        "INSERT INTO runner_results
             (task_id, fence, claimed_by, status, exit_code, output, created_at, retryable)
         SELECT id, version, claimed_by, 'succeeded', 0, 'done', $2, true
           FROM task_runs WHERE id = $1",
    )
    .bind(&task)
    .bind(chrono::Utc::now().to_rfc3339())
    .execute(&state.write_pool)
    .await
    .unwrap();
    hold.rollback().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), sweep)
        .await
        .expect("the sweep ends")
        .unwrap()
        .unwrap();

    let (status, output, lost): (String, Option<String>, i32) = sqlx::query_as(
        "SELECT status, output, lost_workers FROM task_runs WHERE id = $1",
    )
    .bind(&task)
    .fetch_one(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(
        (status.as_str(), lost),
        ("running", last),
        "left for its result, its loss not counted: {output:?}"
    );
    assert!(!output.unwrap_or_default().contains("its worker was lost"));
    let (_, by, held_by, version, _) = row(&state, &task).await;
    assert_eq!(
        (by.is_some(), held_by.as_deref(), version),
        (true, Some(session_id.as_str()), fence),
        "still held under the claim its result was kept for"
    );
}

#[tokio::test]
async fn a_claim_the_runner_never_heard_of_is_given_back_with_its_attempt() {
    let Some(state) = test_state("runner-orphan").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, "  - name: t\n    command: [\"true\"]\n").await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();

    // Not named, but claimed just now: a heartbeat on its way as the claim
    // was answered. Left alone.
    heartbeat_of(&state, &token, &session_id, vec![]).await;
    assert_eq!(row(&state, &task).await.0, "running");
    // Claimed long ago and still never named: the answer was lost.
    sqlx::query(
        "UPDATE task_runs SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&task)
    .execute(&state.write_pool)
    .await
    .unwrap();
    let (status, _) = heartbeat_of(&state, &token, &session_id, vec![]).await;
    assert_eq!(status, StatusCode::OK);
    let (status, by, held_by, _, attempt) = row(&state, &task).await;
    assert_eq!(
        (status.as_str(), by, held_by, attempt),
        ("ready", None, None, 0)
    );
}

#[tokio::test]
async fn a_draining_session_takes_nothing_and_ends_once_it_holds_nothing() {
    let Some(state) = test_state("runner-drain").await else {
        return;
    };
    let label = class();
    let (runner_id, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let job = &claimed["tasks"][0];
    let task = job["task_id"].as_str().unwrap().to_string();
    let fence = job["fence"].as_i64().unwrap();

    // An admin drains the runner: its session says so, and takes nothing.
    let Json(drained) = admin::drain_runner(
        AuthUser(admin()),
        State(state.clone()),
        Path(runner_id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(drained["draining"], 1);
    let (_, ack) = heartbeat_of(
        &state,
        &token,
        &session_id,
        vec![Held {
            task_id: task.clone(),
            fence,
        }],
    )
    .await;
    assert_eq!(ack["drain"], true);
    let claimed = claim_now(&state, &token, &session_id).await;
    assert_eq!(
        (
            claimed["drain"].as_bool(),
            claimed["tasks"].as_array().unwrap().len()
        ),
        (Some(true), 0)
    );

    // It still runs one: the session drains.
    let (status, closing) = body(
        close_session(
            State(state.clone()),
            Path(session_id.clone()),
            bearer(&token),
        )
        .await,
    )
    .await;
    assert_eq!(
        (status, closing["running"].as_i64()),
        (StatusCode::ACCEPTED, Some(1))
    );
    // Its result applied, as an engine applies it: the session ends.
    let holder: String = sqlx::query_scalar("SELECT holder FROM runner_sessions WHERE id = $1")
        .bind(&session_id)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert!(
        db::mark_task_succeeded(&state.write_pool, &task, &holder, fence, Some("ok".into()))
            .await
            .unwrap()
    );
    let (status, closed) = body(
        close_session(
            State(state.clone()),
            Path(session_id.clone()),
            bearer(&token),
        )
        .await,
    )
    .await;
    assert_eq!(
        (status, closed["ended"].as_bool()),
        (StatusCode::OK, Some(true))
    );
    let (status, _) = heartbeat_of(&state, &token, &session_id, vec![]).await;
    assert_eq!(status, StatusCode::GONE);
    // A new session of the runner is not drained.
    let next = session(&state, &token, 1, Secrets::Server).await;
    assert_eq!(
        claim_now(&state, &token, &next).await["tasks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_task_s_log_is_kept_while_its_claim_holds() {
    let Some(state) = test_state("runner-logs").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, "  - name: t\n    command: [\"true\"]\n").await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();
    let fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    let segment = |text: &str, fence: i64| LogSegment {
        session_id: session_id.clone(),
        fence,
        text: text.into(),
        reset: false,
    };
    for (seq, text) in [(0u64, "one\n"), (1, "two\n")] {
        let resp = logs(
            State(state.clone()),
            Path((task.clone(), seq)),
            bearer(&token),
            Json(segment(text, fence)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    }
    let log: Option<String> = sqlx::query_scalar("SELECT log FROM task_runs WHERE id = $1")
        .bind(&task)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(log.as_deref(), Some("one\ntwo\n"));
    let resp = logs(
        State(state.clone()),
        Path((task.clone(), 2)),
        bearer(&token),
        Json(segment("late\n", fence + 1)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
}

/// R5: a runner says a task's result only once its log is in, so a session
/// whose lease has lapsed has its task's log kept while the task is still
/// held under its claim, as its result is. Under a fence the task has moved
/// past the log is refused, and text Postgres will not store is refused for
/// good, with 422 and not 500.
#[tokio::test]
async fn a_lapsed_session_s_log_is_kept_while_its_claim_holds() {
    let Some(state) = test_state("runner-logs-lapsed").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, "  - name: t\n    command: [\"true\"]\n").await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();
    let fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    let send = |seq: u64, fence: i64, text: &'static str| {
        let (state, task, token, session_id) = (
            state.clone(),
            task.clone(),
            token.clone(),
            session_id.clone(),
        );
        async move {
            body(
                logs(
                    State(state),
                    Path((task, seq)),
                    bearer(&token),
                    Json(LogSegment {
                        session_id,
                        fence,
                        text: text.into(),
                        reset: false,
                    }),
                )
                .await,
            )
            .await
        }
    };
    let log = || async {
        sqlx::query_scalar::<_, Option<String>>("SELECT log FROM task_runs WHERE id = $1")
            .bind(&task)
            .fetch_one(&state.write_pool)
            .await
            .unwrap()
    };

    // The session's lease lapses before the sweep takes it. Other tests sweep
    // the same database, and a sweep takes back a lapsed session's task that
    // has no result: a result row that no engine applies keeps every sweep
    // away from this one, as a result that waits for its log would not.
    sqlx::query(
        "INSERT INTO runner_results (task_id, fence, claimed_by, status, created_at)
         SELECT id, version, claimed_by, 'succeeded', $2 FROM task_runs WHERE id = $1",
    )
    .bind(&task)
    .bind(chrono::Utc::now().to_rfc3339())
    .execute(&state.write_pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE runner_sessions SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1",
    )
    .bind(&session_id)
    .execute(&state.write_pool)
    .await
    .unwrap();
    let (status, said) = send(0, fence, "hello\n").await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{said}");
    assert_eq!(log().await.as_deref(), Some("hello\n"));

    // Text Postgres will not store: refused for good, the log as it was.
    let (status, said) = send(1, fence, "a\0b\n").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
    assert_eq!(said["title"], "Not storable");
    assert_eq!(log().await.as_deref(), Some("hello\n"));

    // The task moves on past the fence: the log is not the session's to add to.
    sqlx::query("UPDATE task_runs SET version = version + 1 WHERE id = $1")
        .bind(&task)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (status, said) = send(1, fence, "bye\n").await;
    assert_eq!(status, StatusCode::CONFLICT, "{said}");
    assert_eq!(log().await.as_deref(), Some("hello\n"));

    // Once the session's row is gone, so is the session.
    sqlx::query("DELETE FROM runner_sessions WHERE id = $1")
        .bind(&session_id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (status, said) = send(1, fence + 1, "bye\n").await;
    assert_eq!(status, StatusCode::GONE, "{said}");
    sqlx::query("DELETE FROM runner_results WHERE task_id = $1")
        .bind(&task)
        .execute(&state.write_pool)
        .await
        .unwrap();
}

/// A runner that did not hear the answer to a segment sends it again, and a
/// segment can be held up on its way past a later one: either is answered as
/// the first was, and written once.
#[tokio::test]
async fn a_log_segment_sent_again_is_written_once() {
    let Some(state) = test_state("runner-logs-again").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, "  - name: t\n    command: [\"true\"]\n").await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();
    let fence = claimed["tasks"][0]["fence"].as_i64().unwrap();
    let send = |seq: u64, reset: bool, text: &'static str| {
        let (state, task, token, session_id) = (
            state.clone(),
            task.clone(),
            token.clone(),
            session_id.clone(),
        );
        async move {
            logs(
                State(state),
                Path((task, seq)),
                bearer(&token),
                Json(LogSegment {
                    session_id,
                    fence,
                    text: text.into(),
                    reset,
                }),
            )
            .await
            .status()
        }
    };
    let log = || async {
        sqlx::query_scalar::<_, Option<String>>("SELECT log FROM task_runs WHERE id = $1")
            .bind(&task)
            .fetch_one(&state.write_pool)
            .await
            .unwrap()
            .unwrap_or_default()
    };
    for (seq, reset, text) in [
        (0, true, "one\n"),
        (0, true, "one\n"),
        (1, false, "two\n"),
        (1, false, "two\n"),
        (2, false, "three\n"),
    ] {
        assert_eq!(
            send(seq, reset, text).await,
            StatusCode::NO_CONTENT,
            "segment {seq}"
        );
    }
    assert_eq!(log().await, "one\ntwo\nthree\n");
    // Held up past later ones: the first, or one before the last.
    assert_eq!(send(0, true, "one\n").await, StatusCode::NO_CONTENT);
    assert_eq!(send(1, false, "two\n").await, StatusCode::NO_CONTENT);
    assert_eq!(log().await, "one\ntwo\nthree\n");

    // A seal replaces the log, numbered on from the last, and one sent before
    // it that comes after it is not added to what it sealed.
    assert_eq!(
        send(4, true, "sealed\n").await,
        StatusCode::NO_CONTENT,
        "the seal, past a segment 3 that was given up"
    );
    assert_eq!(
        send(3, false, "three and a half\n").await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(log().await, "sealed\n");
    for (seq, text) in [(5, "on\n"), (5, "on\n")] {
        assert_eq!(
            send(seq, false, text).await,
            StatusCode::NO_CONTENT,
            "segment {seq}"
        );
    }
    assert_eq!(log().await, "sealed\non\n");

    // One past the next is new text, and is written.
    assert_eq!(send(9, false, "nine\n").await, StatusCode::NO_CONTENT);
    assert_eq!(log().await, "sealed\non\nnine\n");
}

#[tokio::test]
async fn secrets_stay_home_or_come_from_the_run_s_environment_alone() {
    let Some(state) = test_state("runner-secrets").await else {
        return;
    };
    let tasks = "  - name: t\n    command: [\"true\"]\n    env:\n      - name: DEPLOY_KEY\n        value_from: { secret: deploy_key }\n";

    // Home: the name alone is sent, for the runner's own store.
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let home = session(&state, &token, 1, Secrets::Home).await;
    run_of(&state, &label, tasks).await;
    let claimed = claim_now(&state, &token, &home).await;
    let env = claimed["tasks"][0]["env"].as_array().unwrap().clone();
    let key = env.iter().find(|e| e["name"] == "DEPLOY_KEY").unwrap();
    assert_eq!(key["value"], "");
    assert_eq!(key["value_from"]["secret"], "deploy_key");

    // Server: a run with no environment has nothing dagron-api may read for
    // it, and the task fails saying where the secret can be put.
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let server = session(&state, &token, 1, Secrets::Server).await;
    let run = run_of(&state, &label, tasks).await;
    let claimed = claim_now(&state, &token, &server).await;
    assert!(claimed["tasks"].as_array().unwrap().is_empty(), "{claimed}");
    let (status, output): (String, Option<String>) =
        sqlx::query_as("SELECT status, output FROM task_runs WHERE run_id = $1")
            .bind(&run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(status, "failed");
    let output = output.unwrap();
    assert!(output.contains("DAGRON_RUNNER_SECRETS=home"), "{output}");
}

#[tokio::test]
async fn a_task_an_engine_alone_can_run_is_failed_and_not_given_out() {
    let Some(state) = test_state("runner-refused").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    let run = run_of(
        &state,
        &label,
        "  - name: w\n    type: wait\n    wait: { for: 1h }\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    assert!(claimed["tasks"].as_array().unwrap().is_empty());
    let (status, output): (String, Option<String>) =
        sqlx::query_as("SELECT status, output FROM task_runs WHERE run_id = $1")
            .bind(&run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(status, "failed");
    assert!(output.unwrap().contains("remote runner"));
    // Failed here, not by an engine: queued for an engine to count, once.
    let queued: Vec<bool> = sqlx::query_scalar(
        "SELECT f.succeeded FROM task_finishes f JOIN task_runs t ON t.id = f.task_id WHERE t.run_id = $1",
    )
    .bind(&run)
    .fetch_all(&state.write_pool)
    .await
    .unwrap();
    assert_eq!(queued, vec![false]);
}

/// T1, a remote runner's half: a job is handed out with the envelope it goes
/// out under recorded, fenced on its claim, as an engine records a task's at
/// dispatch: what its run's attestation digests.
#[tokio::test]
async fn a_job_s_envelope_is_recorded_as_it_is_handed_out() {
    let Some(state) = test_state("runner-envelope").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: sealed\n    command: [\"true\"]\n    isolation: { read_only_root_fs: true, drop_all_capabilities: true }\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let jobs = claimed["tasks"].as_array().unwrap();
    assert_eq!(jobs.len(), 1, "{claimed}");
    let task_id = jobs[0]["task_id"].as_str().unwrap();
    let want = dagron_core::isolation::IsolationSpec {
        read_only_root_fs: Some(true),
        drop_all_capabilities: Some(true),
        ..Default::default()
    }
    .canonical();
    assert_eq!(
        db::dispatched_isolation(&state.write_pool, task_id).await.unwrap().as_deref(),
        Some(want.as_str())
    );
}

/// A task that reserves of a token budget is given out while the budget has
/// room for it, handed back to wait while a reservation is out, and failed,
/// saying why, once what was spent leaves it none.
#[cfg(feature = "enterprise")]
#[tokio::test]
async fn a_task_s_token_reservation_is_made_before_it_is_given_out() {
    let Some(state) = test_state("runner-tokens").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 2, Secrets::Server).await;
    let yaml = format!(
        "name: {label}\nrunner_class: {label}\nbudget: {{ tokens: 300 }}\ntasks:\n  \
         - {{ name: a, command: [\"true\"], tokens: 200 }}\n  \
         - {{ name: b, command: [\"true\"], tokens: 200 }}\n"
    );
    let run = control::submit_yaml_as(&state, &yaml, &yaml, &BTreeMap::new(), None)
        .await
        .unwrap();
    db::advance_ready_tasks(&state.write_pool).await.unwrap();

    let claimed = claim_now(&state, &token, &session_id).await;
    let jobs = claimed["tasks"].as_array().unwrap();
    assert_eq!(jobs.len(), 1, "one fits the budget: {claimed}");
    let given = jobs[0]["task_id"].as_str().unwrap().to_string();
    let fence = jobs[0]["fence"].as_i64().unwrap();
    let other: String =
        sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1 AND id <> $2")
            .bind(&run)
            .bind(&given)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    let (status, claimed_by, _, _, attempt) = row(&state, &other).await;
    assert_eq!((status.as_str(), claimed_by, attempt), ("ready", None, 0));
    let tokens = dagron_core::tokens::of_run(&state.read_pool, &run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((tokens.spent, tokens.reserved), (0, 200));

    // The one given out spent 150, as an engine applies its result: 150 and
    // 200 more pass 300, and nothing out can give room back.
    dagron_core::tokens::settle(&state.write_pool, &given, fence, true, Some(150))
        .await
        .unwrap();
    sqlx::query("UPDATE task_runs SET scheduled_at = $1 WHERE id = $2")
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(&other)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let claimed = claim_now(&state, &token, &session_id).await;
    assert!(claimed["tasks"].as_array().unwrap().is_empty(), "{claimed}");
    let (status, output): (String, Option<String>) =
        sqlx::query_as("SELECT status, output FROM task_runs WHERE id = $1")
            .bind(&other)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(status, "failed");
    assert!(output.unwrap().contains("token budget exhausted"));
}

#[tokio::test]
async fn a_revoked_runner_is_refused_and_its_sessions_end() {
    let Some(state) = test_state("runner-revoke").await else {
        return;
    };
    let label = class();
    let (runner_id, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, "  - name: t\n    command: [\"true\"]\n").await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let task = claimed["tasks"][0]["task_id"].as_str().unwrap().to_string();

    let Json(revoked) =
        admin::revoke_runner(AuthUser(admin()), State(state.clone()), Path(runner_id))
            .await
            .unwrap();
    assert_eq!(revoked["sessions_ended"], 1);
    let (status, _) = heartbeat_of(&state, &token, &session_id, vec![]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    db::recover_expired_sessions(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(row(&state, &task).await.0, "ready");
}

#[tokio::test]
async fn the_queue_says_the_work_there_is_for_each_label() {
    let Some(state) = test_state("runner-queue").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 2, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n  - name: c\n    command: [\"true\"]\n",
    )
    .await;
    let (status, q) = body(
        queue(
            State(state.clone()),
            Query(QueueParams { labels: None }),
            bearer(&token),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{q}");
    assert_eq!(
        q["labels"][0],
        serde_json::json!({"label": label, "ready": 3, "running": 0, "sessions": 1, "capacity": 2})
    );
    claim_now(&state, &token, &session_id).await;
    let (_, q) = body(
        queue(
            State(state.clone()),
            Query(QueueParams {
                labels: Some(label.clone()),
            }),
            bearer(&token),
        )
        .await,
    )
    .await;
    assert_eq!(
        (
            q["labels"][0]["ready"].as_i64(),
            q["labels"][0]["running"].as_i64()
        ),
        (Some(1), Some(2))
    );
    // Only what the runner serves.
    let (status, _) = body(
        queue(
            State(state.clone()),
            Query(QueueParams {
                labels: Some("other".into()),
            }),
            bearer(&token),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_heartbeat_renews_the_session_and_writes_no_task_row() {
    let Some(state) = test_state("runner-sc4").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 4, Secrets::Server).await;
    run_of(
        &state,
        &label,
        "  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n  - name: c\n    command: [\"true\"]\n  - name: d\n    command: [\"true\"]\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let held: Vec<Held> = claimed["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|job| Held {
            task_id: job["task_id"].as_str().unwrap().to_string(),
            fence: job["fence"].as_i64().unwrap(),
        })
        .collect();
    assert_eq!(held.len(), 4);
    let ids: Vec<String> = held.iter().map(|h| h.task_id.clone()).collect();
    // A row's xmin is the transaction that last wrote it.
    let written = |ids: Vec<String>| {
        let pool = state.write_pool.clone();
        async move {
            let rows: Vec<String> = sqlx::query_scalar(
                "SELECT xmin::text FROM task_runs WHERE id = ANY($1) ORDER BY id",
            )
            .bind(&ids)
            .fetch_all(&pool)
            .await
            .unwrap();
            rows
        }
    };
    let lease = |id: String| {
        let pool = state.write_pool.clone();
        async move {
            let lease: String =
                sqlx::query_scalar("SELECT lease_expires_at FROM runner_sessions WHERE id = $1")
                    .bind(&id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            lease
        }
    };
    let rows_before = written(ids.clone()).await;
    let lease_before = lease(session_id.clone()).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (status, ack) = heartbeat_of(&state, &token, &session_id, held).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert!(ack["cancel"].as_array().unwrap().is_empty());
    assert!(
        lease(session_id).await > lease_before,
        "the session is renewed"
    );
    assert_eq!(
        written(ids).await,
        rows_before,
        "and no task row is written"
    );
}

/// A task that asks for an identity is given a request credential of
/// its own, minted here, which dagron-api's issuer takes while the task runs;
/// by a dagron-api that is no issuer, the task is failed saying so.
/// A task that asks for its run's artifacts is given a credential of its
/// attempt's own with its job, which names it while it runs.
#[tokio::test]
async fn a_task_s_artifact_credential_is_minted_for_its_runner() {
    let Some(state) = test_state("runner-artifact-api").await else {
        return;
    };
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 2, Secrets::Server).await;
    let run = run_of(
        &state,
        &label,
        "  - { name: fix, command: [\"true\"], artifact_api: true }\n  - { name: plain, command: [\"true\"] }\n",
    )
    .await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let jobs = claimed["tasks"].as_array().unwrap();
    assert_eq!(jobs.len(), 2, "{claimed}");
    let job = |name: &str| jobs.iter().find(|j| j["name"] == name).unwrap();
    assert!(job("plain").get("artifact_api").is_none(), "{claimed}");
    let credential = job("fix")["artifact_api"]["token"]
        .as_str()
        .unwrap()
        .to_string();
    let (holder, status) = dagron_core::artifact_api::holder(&state.read_pool, &credential)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (holder.run_id.as_str(), holder.task_name.as_str()),
        (run.as_str(), "fix")
    );
    assert_eq!(status.as_deref(), Some("running"));
}

#[tokio::test]
async fn a_task_s_identity_is_minted_for_its_runner_and_trades_for_a_token() {
    let Some(state) = test_state("runner-identity").await else {
        return;
    };
    let tasks = "  - name: deploy\n    command: [\"true\"]\n    identity:\n      oidc:\n        audience: [sts.amazonaws.com, https://iam.example]\n";

    // No issuer: failed, saying why.
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    let run = run_of(&state, &label, tasks).await;
    let claimed = claim_now(&state, &token, &session_id).await;
    assert!(claimed["tasks"].as_array().unwrap().is_empty(), "{claimed}");
    let (status, output): (String, Option<String>) =
        sqlx::query_as("SELECT status, output FROM task_runs WHERE run_id = $1")
            .bind(&run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!(status, "failed");
    assert!(output.unwrap().contains("DAGRON_OIDC_ISSUER"));

    // An issuer: the job carries the credential and the task's first audience.
    let pem = {
        use rsa::pkcs8::EncodePrivateKey;
        rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048)
            .unwrap()
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap()
            .to_string()
    };
    let mut state = state;
    state.oidc = Some(std::sync::Arc::new(
        crate::oidc::Issuer::new(
            "https://ci.example.com",
            vec![crate::oidc::key_of(&pem).unwrap()],
            600,
        )
        .unwrap(),
    ));
    let label = class();
    let (_, token) = runner(&state, &label).await;
    let session_id = session(&state, &token, 1, Secrets::Server).await;
    run_of(&state, &label, tasks).await;
    let claimed = claim_now(&state, &token, &session_id).await;
    let job = &claimed["tasks"][0];
    assert_eq!(job["name"], "deploy", "{claimed}");
    assert_eq!(job["identity"]["audience"], "sts.amazonaws.com");
    let credential = job["identity"]["token"].as_str().unwrap();
    assert!(credential.starts_with("dgo_"));
    let asked = |audience: &str| {
        let state = state.clone();
        let headers = bearer(credential);
        let query = serde_json::from_value(serde_json::json!({ "audience": audience })).unwrap();
        async move { crate::oidc::token(State(state), headers, Query(query)).await }
    };
    let Json(answer) = asked("https://iam.example").await.unwrap();
    let jwt = answer["value"].as_str().unwrap();
    let claims: Value = {
        use base64::Engine as _;
        let part = jwt.split('.').nth(1).unwrap();
        serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(part)
                .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(claims["aud"], "https://iam.example");
    assert_eq!(claims["task"], "deploy");
    assert_eq!(claims["attempt"], 1);
    assert_eq!(
        asked("another").await.unwrap_err().0,
        StatusCode::FORBIDDEN,
        "an audience the task was not given"
    );
}


// ── conversations: the second claim kind ────────────────────────────────────

/// An agent's name of the test's own: its claims take only its own
/// conversations of the shared database.
fn agent() -> String {
    format!("a{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
}

/// A runner an admin let serve `agent` (the label `agent-<agent>`) beside a
/// task class of its own: its credential.
async fn agent_runner(state: &AppState, agent: &str) -> String {
    let grant = format!("{}{agent}", dagron_core::runner::AGENT_LABEL_PREFIX);
    let token = join_token(state, &[&class(), &grant], 1).await;
    let (status, reg) = body(
        register(
            State(state.clone()),
            Json(dagron_core::runner::RegisterRequest {
                join_token: token,
                name: Some("agent-worker".into()),
                labels: vec![],
                os: None,
                arch: None,
                capacity: 4,
                version: Some("0.1.0".into()),
            }),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{reg}");
    reg["token"].as_str().unwrap().into()
}

async fn open_for(state: &AppState, token: &str, agents: &[&str]) -> (StatusCode, Value) {
    body(
        open_session(
            State(state.clone()),
            bearer(token),
            Json(OpenSession {
                labels: vec![],
                capacity: 4,
                version: "0.1.0".into(),
                protocols: vec![0],
                secrets: Secrets::Server,
                os: None,
                arch: None,
                agents: agents.iter().map(|a| a.to_string()).collect(),
            }),
        )
        .await,
    )
    .await
}

/// A conversation of `agent` with one event in its inbox: its id.
async fn waiting(state: &AppState, agent: &str) -> String {
    let (c, _) = db::create_conversation(&state.write_pool, agent, None, None, None).await.unwrap();
    db::append_event(&state.write_pool, &c.id, "message", &serde_json::json!({"text": "hi"}), None, None)
        .await
        .unwrap();
    c.id
}

async fn journal(state: &AppState, token: &str, id: &str, fence: i64, key: &str, out: Value) -> (StatusCode, Value) {
    let step = dagron_core::conversation::NewStep {
        step_key: key.into(),
        turn: 1,
        kind: "tool".into(),
        status: dagron_core::conversation::StepStatus::Succeeded,
        input_hash: None,
        output: Some(out),
        error: None,
    };
    body(
        record_conversation_step(
            State(state.clone()),
            Path(id.to_string()),
            bearer(token),
            Json(dagron_core::runner::StepReport { fence, step }),
        )
        .await,
    )
    .await
}

async fn beat(state: &AppState, token: &str, session: &str, held: &[(&str, i64)]) -> (StatusCode, Value) {
    let activations = held
        .iter()
        .map(|(id, fence)| dagron_core::runner::HeldActivation { conversation_id: id.to_string(), fence: *fence })
        .collect();
    body(
        heartbeat(
            State(state.clone()),
            Path(session.to_string()),
            bearer(token),
            Json(Heartbeat { running: vec![], activations }),
        )
        .await,
    )
    .await
}

/// C9: an agent is served only where an admin let the runner serve it, and
/// a session that names none (as every older runner's) is given no
/// conversation.
#[tokio::test]
async fn c9_a_session_serves_only_the_agents_its_runner_was_let_serve() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let (mine, other) = (agent(), agent());
    let token = agent_runner(&state, &mine).await;

    let (status, refused) = open_for(&state, &token, &[&other]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(refused["detail"].as_str().unwrap().contains(&format!("agent-{other}")), "{refused}");
    let (status, _) = open_for(&state, &token, &["Not-An-Agent"]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let id = waiting(&state, &mine).await;
    let (_, plain) = open_for(&state, &token, &[]).await;
    assert_eq!(plain["agents"], serde_json::json!([]));
    let plain = plain["session_id"].as_str().unwrap();
    let claimed = claim_now(&state, &token, plain).await;
    assert!(claimed.get("activations").is_none(), "{claimed}");

    let (status, s) = open_for(&state, &token, &[&mine]).await;
    assert_eq!((status, s["agents"].clone()), (StatusCode::CREATED, serde_json::json!([mine])));
    let claimed = claim_now(&state, &token, s["session_id"].as_str().unwrap()).await;
    let got = &claimed["activations"][0];
    assert_eq!(got["conversation"]["id"], id.as_str(), "{claimed}");
    assert_eq!(got["events"][0]["payload"]["text"], "hi");
    assert_eq!(claimed["tasks"], serde_json::json!([]));
}

/// C9: the holder writes under its fence through the routes; a step is
/// recorded once; another runner's word is refused; and the activation ends.
#[tokio::test]
async fn c9_the_holder_records_and_completes_under_its_fence() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let a = agent();
    let token = agent_runner(&state, &a).await;
    let intruder = agent_runner(&state, &a).await;
    let id = waiting(&state, &a).await;
    let (_, s) = open_for(&state, &token, &[&a]).await;
    let session = s["session_id"].as_str().unwrap().to_string();
    let claimed = claim_now(&state, &token, &session).await;
    let fence = claimed["activations"][0]["conversation"]["version"].as_i64().unwrap();

    let (status, first) = journal(&state, &token, &id, fence, "1.0:fetch", serde_json::json!({"rows": 2})).await;
    assert_eq!((status, first["recorded"].as_str()), (StatusCode::OK, Some("written")), "{first}");
    let (_, again) = journal(&state, &token, &id, fence, "1.0:fetch", serde_json::json!("other")).await;
    assert_eq!(again["recorded"], "existing");
    assert_eq!(again["entry"]["output"], serde_json::json!({"rows": 2}), "the first word wins");
    let (status, _) = journal(&state, &token, &id, fence, "nonsense", serde_json::json!(1)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = journal(&state, &intruder, &id, fence, "1.1:sneak", serde_json::json!(1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "not that runner's conversation");
    let (status, _) = journal(&state, &token, &id, fence - 1, "1.1:old", serde_json::json!(1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "an old fence");

    let end = |fence| dagron_core::runner::ActivationEnd {
        fence,
        completion: dagron_core::conversation::Completion {
            read_through: 1,
            seen_through: 1,
            wake_at: None,
            state: Some(serde_json::json!({"done": 1})),
            answers: Vec::new(),
        },
    };
    let (status, done) = body(
        complete_conversation(State(state.clone()), Path(id.clone()), bearer(&token), Json(end(fence))).await,
    )
    .await;
    assert_eq!((status, done), (StatusCode::OK, serde_json::json!({"completed": true})));
    let (status, _) = body(
        complete_conversation(State(state.clone()), Path(id.clone()), bearer(&token), Json(end(fence))).await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "let go already");
    assert!(claim_now(&state, &token, &session).await.get("activations").is_none(), "finished");
    let c = db::get_conversation(&state.write_pool, &id).await.unwrap().unwrap();
    assert_eq!((c.read_seq, c.state, c.claimed_by), (1, serde_json::json!({"done": 1}), None));
}

/// C9: the session's heartbeat keeps its conversations' leases with its own;
/// one taken over after its lease lapsed is said lost, and its old holder's
/// word refused. A release hands it to the next claim as it was.
#[tokio::test]
async fn c9_a_heartbeat_keeps_its_conversations_and_says_which_it_lost() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let a = agent();
    let token = agent_runner(&state, &a).await;
    let id = waiting(&state, &a).await;
    let (_, s1) = open_for(&state, &token, &[&a]).await;
    let s1 = s1["session_id"].as_str().unwrap().to_string();
    let claimed = claim_now(&state, &token, &s1).await;
    let fence = claimed["activations"][0]["conversation"]["version"].as_i64().unwrap();

    let (status, ack) = beat(&state, &token, &s1, &[(&id, fence)]).await;
    assert_eq!(status, StatusCode::OK, "{ack}");
    assert!(ack.get("lost_activations").is_none(), "{ack}");
    let lease: String = sqlx::query_scalar("SELECT lease_expires_at FROM conversations WHERE id = $1")
        .bind(&id)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(lease, ack["lease_expires_at"].as_str().unwrap(), "the session's lease");

    // Its worker stops heartbeating it; the lease lapses; another session
    // takes it over.
    sqlx::query("UPDATE conversations SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (_, s2) = open_for(&state, &token, &[&a]).await;
    let s2 = s2["session_id"].as_str().unwrap().to_string();
    let taken = claim_now(&state, &token, &s2).await;
    let new_fence = taken["activations"][0]["conversation"]["version"].as_i64().unwrap();
    assert_eq!(new_fence, fence + 1);

    let (_, ack) = beat(&state, &token, &s1, &[(&id, fence)]).await;
    assert_eq!(ack["lost_activations"], serde_json::json!([id]));
    let (status, _) = journal(&state, &token, &id, fence, "1.0:late", serde_json::json!(1)).await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, released) = body(
        release_conversation(
            State(state.clone()),
            Path(id.clone()),
            bearer(&token),
            Json(dagron_core::runner::ActivationRelease { fence: new_fence }),
        )
        .await,
    )
    .await;
    assert_eq!((status, released), (StatusCode::OK, serde_json::json!({"released": true})));
    let back = claim_now(&state, &token, &s1).await;
    assert_eq!(back["activations"][0]["events"].as_array().unwrap().len(), 1, "nothing was consumed");
}

/// C9: a claim waiting on a session that serves an agent wakes when an
/// event arrives in a conversation of it, not at its next recheck.
#[tokio::test]
async fn c9_an_event_wakes_a_waiting_claim() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    crate::stream::spawn_listener(state.write_pool.clone(), state.tx.clone(), ready.clone());
    for _ in 0..100 {
        if ready.load(std::sync::atomic::Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(ready.load(std::sync::atomic::Ordering::Acquire), "the listener subscribed");

    let a = agent();
    let token = agent_runner(&state, &a).await;
    let (c, _) = db::create_conversation(&state.write_pool, &a, None, None, None).await.unwrap();
    let (_, s) = open_for(&state, &token, &[&a]).await;
    let session = s["session_id"].as_str().unwrap().to_string();

    let waiter = {
        let (state, token, session) = (state.clone(), token.clone(), session.clone());
        tokio::spawn(async move {
            body(
                claim(State(state), Path(session), Query(ClaimParams { wait: Some(20) }), bearer(&token)).await,
            )
            .await
        })
    };
    // Let it look, find nothing, and wait.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let sent = std::time::Instant::now();
    db::append_event(&state.write_pool, &c.id, "message", &serde_json::json!("now"), None, None)
        .await
        .unwrap();
    let (status, claimed) = waiter.await.unwrap();
    let took = sent.elapsed();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(claimed["activations"][0]["conversation"]["id"], c.id.as_str(), "{claimed}");
    // The recheck is a second; a wake comes as the event commits.
    assert!(took < std::time::Duration::from_millis(700), "woken in {took:?}");
}

async fn start_run(state: &AppState, token: &str, id: &str, request: ConversationRun) -> (StatusCode, Value) {
    body(start_conversation_run(State(state.clone()), Path(id.to_string()), bearer(token), Json(request)).await).await
}

/// A3 and A4: a held conversation of a registered agent starts a stored
/// workflow's run and a spec of its own, each once per step key, recorded as
/// the agent's; an unregistered agent's, a stale fence's and another
/// runner's word start nothing. A5: the run's end reaches the conversation.
#[tokio::test]
async fn a3_a_held_conversation_starts_one_run_per_step() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let a = agent();
    let token = agent_runner(&state, &a).await;
    let intruder = agent_runner(&state, &a).await;
    let id = waiting(&state, &a).await;
    let (_, s) = open_for(&state, &token, &[&a]).await;
    let session = s["session_id"].as_str().unwrap().to_string();
    let claimed = claim_now(&state, &token, &session).await;
    let fence = claimed["activations"][0]["conversation"]["version"].as_i64().unwrap();

    let workflow = format!("wf-{a}");
    // Asked for by its name: its id is a UUID, as a stored one's is.
    sqlx::query("INSERT INTO workflows (id, name, spec, created_at, updated_at) VALUES ($1, $2, $3, 'now', 'now')")
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(&workflow)
        .bind(format!("name: {workflow}\ntasks:\n  - name: a\n    command: [echo, hi]\n"))
        .execute(&state.write_pool)
        .await
        .unwrap();
    let ask = |step: &str| ConversationRun {
        fence,
        step_key: step.to_string(),
        workflow: Some(workflow.clone()),
        ..Default::default()
    };

    // A2: not registered, so no run.
    let (status, refused) = start_run(&state, &token, &id, ask("1.0:workflow")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    assert!(refused["detail"].as_str().unwrap().contains("PUT /api/agents/"), "{refused}");

    db::put_agent(&state.write_pool, &a, &dagron_core::agent::AgentSpec::default(), Some("user:admin"))
        .await
        .unwrap();
    let (status, made) = start_run(&state, &token, &id, ask("1.0:workflow")).await;
    assert_eq!((status, made["created"].as_bool()), (StatusCode::CREATED, Some(true)), "{made}");
    let run = made["run_id"].as_str().unwrap().to_string();
    let (status, again) = start_run(&state, &token, &id, ask("1.0:workflow")).await;
    assert_eq!((status, again["created"].as_bool()), (StatusCode::OK, Some(false)));
    assert_eq!(again["run_id"], run.as_str(), "one run per step");

    let (kind, principal, trust, source): (String, String, Option<String>, Option<String>) =
        sqlx::query_as("SELECT kind, principal, trust, source FROM run_triggers WHERE run_id = $1")
            .bind(&run)
            .fetch_one(&state.write_pool)
            .await
            .unwrap();
    assert_eq!((kind.as_str(), principal.as_str()), ("conversation", format!("agent:{a}").as_str()));
    assert_eq!(trust, None, "a stored workflow's run is the installation's own");
    assert_eq!(source, Some(format!("conversation:{id}/1.0:workflow")));

    // A spec of the step's own is the agent's, and runs confined.
    let own = ConversationRun {
        fence,
        step_key: "1.1:task".into(),
        yaml: Some(r#"{"name": "own", "tasks": [{"name": "t", "command": ["echo", "x"]}]}"#.into()),
        ..Default::default()
    };
    let (status, made) = start_run(&state, &token, &id, own).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let trust: Option<String> = sqlx::query_scalar("SELECT trust FROM run_triggers WHERE run_id = $1")
        .bind(made["run_id"].as_str().unwrap())
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(trust.as_deref(), Some("agent"));

    // What the request gets wrong is refused, and starts nothing.
    let (status, _) = start_run(&state, &token, &id, ConversationRun { fence, step_key: "1.2:x".into(), ..Default::default() }).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "neither a workflow nor a spec");
    let both = ConversationRun { yaml: Some("name: x".into()), ..ask("1.2:x") };
    assert_eq!(start_run(&state, &token, &id, both).await.0, StatusCode::BAD_REQUEST);
    let (status, _) = start_run(&state, &token, &id, ConversationRun { workflow: Some("no-such".into()), ..ask("1.2:x") }).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(start_run(&state, &token, &id, ask("nonsense")).await.0, StatusCode::BAD_REQUEST);
    let (status, _) = start_run(&state, &token, &id, ConversationRun { fence: fence - 1, ..ask("1.2:x") }).await;
    assert_eq!(status, StatusCode::CONFLICT, "an old fence");
    assert_eq!(start_run(&state, &intruder, &id, ask("1.2:x")).await.0, StatusCode::CONFLICT, "another runner's");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM run_triggers WHERE source LIKE $1")
        .bind(format!("conversation:{id}/%"))
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(runs, 2);

    // A5: the run's end is put in the conversation's inbox, once.
    let appended = db::report_run_to_conversation(&state.write_pool, &run, "succeeded").await.unwrap();
    let Some(dagron_core::conversation::Appended::New { seq }) = appended else { panic!("{appended:?}") };
    let events = db::list_conversation_events(&state.write_pool, &id, 0, 10).await.unwrap();
    let ended = events.iter().find(|e| e.seq == seq).unwrap();
    assert_eq!((ended.kind.as_str(), ended.payload["run_id"].as_str()), ("run.ended", Some(run.as_str())));
    assert_eq!(ended.payload["workflow"], workflow.as_str());
}

/// A conversation's own spec is the agent's, and is refused as it is asked
/// for, 422 with what to set, where engines are up and none runs work that is
/// not trusted; once one that does is up, the same step makes its run. On a
/// database of its own, as an engine's row there would refuse other tests'.
#[tokio::test]
async fn a_conversation_s_own_run_is_refused_where_no_engine_up_confines() {
    use crate::routes::control::isolation_floor_tests::{engine_up, OwnState};
    let Some(own) = OwnState::new("runner-floor").await else { return };
    let state = &own.state;
    let a = agent();
    let token = agent_runner(state, &a).await;
    let id = waiting(state, &a).await;
    let (_, s) = open_for(state, &token, &[&a]).await;
    let session = s["session_id"].as_str().unwrap().to_string();
    let claimed = claim_now(state, &token, &session).await;
    let fence = claimed["activations"][0]["conversation"]["version"].as_i64().unwrap();
    db::put_agent(&state.write_pool, &a, &dagron_core::agent::AgentSpec::default(), Some("user:admin"))
        .await
        .unwrap();
    let own_spec = ConversationRun {
        fence,
        step_key: "1.0:task".into(),
        yaml: Some(r#"{"name": "own", "tasks": [{"name": "t", "command": ["echo", "x"]}]}"#.into()),
        ..Default::default()
    };

    engine_up(state, "e1", false).await;
    let (status, refused) = start_run(state, &token, &id, own_spec.clone()).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
    assert_eq!(refused["title"], "Run refused", "{refused}");
    let detail = refused["detail"].as_str().unwrap();
    assert!(detail.contains("DAGRON_UNTRUSTED_ISOLATION_FLOOR") && detail.contains("agent"), "{detail}");

    engine_up(state, "e2", true).await;
    let (status, made) = start_run(state, &token, &id, own_spec).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    own.drop_database().await;
}

/// A8 through the runner: a held conversation's step asks its budget, is
/// refused past it with a reason, and gives back what it spent; a stale
/// fence asks nothing. An open build meters nothing, and says so.
#[tokio::test]
async fn a8_a_step_asks_its_conversations_budget_through_the_runner() {
    let Some(state) = test_state("runner-conversations").await else { return };
    let a = agent();
    let token = agent_runner(&state, &a).await;
    let id = waiting(&state, &a).await;
    let (_, s) = open_for(&state, &token, &[&a]).await;
    let session = s["session_id"].as_str().unwrap().to_string();
    let claimed = claim_now(&state, &token, &session).await;
    let fence = claimed["activations"][0]["conversation"]["version"].as_i64().unwrap();
    let ask = |step: &str, tokens: u64, fence: i64| TokensReserve { fence, step_key: step.into(), tokens };
    let reserve = |asked: TokensReserve| {
        let (state, id, token) = (state.clone(), id.clone(), token.clone());
        async move { body(reserve_conversation_tokens(State(state), Path(id), bearer(&token), Json(asked)).await).await }
    };

    let (status, _) = reserve(ask("1.0:llm", 10, fence - 1)).await;
    assert_eq!(status, StatusCode::CONFLICT, "a stale fence asks nothing");

    if cfg!(feature = "enterprise") {
        let spec = dagron_core::agent::AgentSpec {
            budget: Some(dagron_core::agent::AgentBudget { tokens: 1000 }),
            ..Default::default()
        };
        db::put_agent(&state.write_pool, &a, &spec, None).await.unwrap();
        let (status, given) = reserve(ask("1.0:llm", 800, fence)).await;
        assert_eq!((status, given.clone()), (StatusCode::OK, serde_json::json!({"metered": true})), "{given}");
        let (_, refused) = reserve(ask("1.1:llm", 300, fence)).await;
        assert_eq!(refused["refused"]["asked"], 300, "{refused}");
        assert!(refused["refused"]["reason"].as_str().unwrap().starts_with("token budget exhausted"));
        let settle = TokensSettle { fence, step_key: "1.0:llm".into(), spent: Some(100) };
        let (status, settled) = body(
            settle_conversation_tokens(State(state.clone()), Path(id.clone()), bearer(&token), Json(settle)).await,
        )
        .await;
        assert_eq!((status, settled), (StatusCode::OK, serde_json::json!({"settled": true})));
        let (_, again) = reserve(ask("1.1:llm", 300, fence)).await;
        assert_eq!(again, serde_json::json!({"metered": true}), "room again once it gave back");
    } else {
        let (status, open) = reserve(ask("1.0:llm", 800, fence)).await;
        assert_eq!((status, open), (StatusCode::OK, serde_json::json!({"metered": false})));
    }
}

/// R4: what a scaler asks the queue for is stamped (`runner_class_asks`),
/// so its classes count as served while it asks; but only once its
/// credential is accepted, and only for labels it is registered for.
#[tokio::test]
async fn a_scaler_s_queue_ask_is_stamped_for_the_classes_it_asked() {
    use crate::routes::control::isolation_floor_tests::OwnState;
    let Some(own) = OwnState::new("runner-asks").await else { return };
    let state = &own.state;
    let label = class();
    let (runner_id, token) = runner(state, &label).await;
    let ask = |labels: Option<String>| {
        let (state, token) = (state.clone(), token.clone());
        async move { body(queue(State(state), Query(QueueParams { labels }), bearer(&token)).await).await }
    };
    let asked_at = |class: String| {
        let pool = state.write_pool.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT asked_at FROM runner_class_asks WHERE runner_class = $1")
                .bind(class)
                .fetch_optional(&pool)
                .await
                .unwrap()
        }
    };

    let (status, q) = ask(None).await;
    assert_eq!(status, StatusCode::OK, "{q}");
    assert!(asked_at(label.clone()).await.is_some(), "the runner's own label is stamped");

    let other = class();
    let (status, _) = ask(Some(other.clone())).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(asked_at(other).await.is_none(), "a label it is not registered for is not stamped");

    const LONG_AGO: &str = "2000-01-01T00:00:00+00:00";
    sqlx::query("UPDATE runner_class_asks SET asked_at = $1 WHERE runner_class = $2")
        .bind(LONG_AGO)
        .bind(&label)
        .execute(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE runners SET revoked_at = $1 WHERE id = $2")
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(&runner_id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    let (status, _) = ask(None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(asked_at(label).await.as_deref(), Some(LONG_AGO), "a revoked runner stamps nothing");
    own.drop_database().await;
}

/// A run of one task in `class`, ready since long ago: the task's id.
async fn unserved_task(state: &AppState, class: &str) -> String {
    let run = run_of(state, class, "  - name: t\n    command: [\"true\"]\n").await;
    let id: String = sqlx::query_scalar("SELECT id FROM task_runs WHERE run_id = $1")
        .bind(&run)
        .fetch_one(&state.write_pool)
        .await
        .unwrap();
    sqlx::query("UPDATE task_runs SET scheduled_at = '2000-01-01T00:00:00+00:00' WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    id
}

/// Fail what of `class` has been ready for 900 s, as the leader would once
/// the class had been unserved that long.
async fn fail_unserved(state: &AppState, class: &str) -> Vec<String> {
    let cutoff = (chrono::Utc::now() - chrono::TimeDelta::seconds(900)).to_rfc3339();
    db::fail_unserved_ready(&state.write_pool, class, &cutoff, "x", 900).await.unwrap().done
}

async fn finish_of(state: &AppState, task: &str) -> Vec<bool> {
    sqlx::query_scalar("SELECT succeeded FROM task_finishes WHERE task_id = $1")
        .bind(task)
        .fetch_all(&state.write_pool)
        .await
        .unwrap()
}

/// R4: a scale-from-zero pool has no session while its VMs boot, and its
/// scaler's asks keep its class served; once the asks stop, the class's
/// ready task is failed, and its end queued.
#[tokio::test]
async fn a_class_a_scaler_asks_for_is_not_failed_until_its_asks_stop() {
    use crate::routes::control::isolation_floor_tests::OwnState;
    let Some(own) = OwnState::new("runner-unserved-asks").await else { return };
    let state = &own.state;
    let label = class();
    let (_, token) = runner(state, &label).await;
    let task = unserved_task(state, &label).await;
    let (status, _) =
        body(queue(State(state.clone()), Query(QueueParams { labels: None }), bearer(&token)).await).await;
    assert_eq!(status, StatusCode::OK);
    assert!(fail_unserved(state, &label).await.is_empty(), "a scaler asking serves");
    assert_eq!(row(state, &task).await.0, "ready");

    sqlx::query("UPDATE runner_class_asks SET asked_at = '2000-01-01T00:00:00+00:00' WHERE runner_class = $1")
        .bind(&label)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(fail_unserved(state, &label).await, [task.clone()]);
    assert_eq!(row(state, &task).await.0, "failed");
    assert_eq!(finish_of(state, &task).await, [false]);
    own.drop_database().await;
}

/// R4: a live session labelled with the class serves it; a draining one
/// does not.
#[tokio::test]
async fn a_class_a_live_session_serves_is_not_failed_and_a_draining_one_does_not_serve() {
    use crate::routes::control::isolation_floor_tests::OwnState;
    let Some(own) = OwnState::new("runner-unserved-session").await else { return };
    let state = &own.state;
    let label = class();
    let (_, token) = runner(state, &label).await;
    let session_id = session(state, &token, 1, Secrets::Server).await;
    let task = unserved_task(state, &label).await;
    assert!(fail_unserved(state, &label).await.is_empty(), "a live session serves");

    sqlx::query("UPDATE runner_sessions SET draining_at = $1 WHERE id = $2")
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(&session_id)
        .execute(&state.write_pool)
        .await
        .unwrap();
    assert_eq!(fail_unserved(state, &label).await, [task.clone()]);
    assert_eq!(finish_of(state, &task).await, [false]);
    own.drop_database().await;
}
