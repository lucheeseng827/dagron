//! A task's door into its run's artifacts, for a task
//! that does not see the store's directory: `GET` and `PUT
//! /task/v1/artifacts/{task}/{name}`, with the credential of its attempt
//! (`Authorization: Bearer $DAGRON_ARTIFACTS_TOKEN`), which the engine, or
//! dagron-api for a remote runner, minted as it dispatched the task
//! ([`dagron_core::artifact_api`]). No session.
//!
//! - A credential is taken while its task runs and it has not expired: `401`
//!   for none, one that is no task's or one past its time, `403` once its
//!   task is not running.
//! - `GET` reads an artifact of the credential's run, of any of its tasks.
//! - `PUT` writes one under the credential's own task's name, and no other
//!   (`403`): no task writes what another's approval binds, nor the digests
//!   an approval publishes under its gate's.
//!
//! What is written is what a person's `PUT /api/runs/{run_id}/artifacts/…`
//! writes, in the same store and index, with the default retention, and
//! within the same body limit (`DAGRON_ARTIFACT_MAX_BYTES`).

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use dagron_artifact::ArtifactKey;
use dagron_core::artifact_api::{self, Holder};

use crate::routes::artifacts;
use crate::state::AppState;

type Refusal = (StatusCode, String);

/// The holder of the request's credential, while it may act; or why not.
async fn holder(state: &AppState, headers: &HeaderMap) -> Result<Holder, Refusal> {
    let refused = |code: StatusCode, why: &str| (code, why.to_string());
    let credential = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            refused(
                StatusCode::UNAUTHORIZED,
                "send the task's credential: Authorization: Bearer $DAGRON_ARTIFACTS_TOKEN",
            )
        })?;
    let found = artifact_api::holder(&state.read_pool, credential)
        .await
        .map_err(|e| {
            tracing::error!(error = %format!("{e:#}"), "a task's artifact credential could not be read");
            refused(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
        })?;
    let Some((holder, status)) = found else {
        return Err(refused(
            StatusCode::UNAUTHORIZED,
            "not the artifact credential of a task",
        ));
    };
    match artifact_api::refusal(&holder, status.as_deref(), chrono::Utc::now()) {
        None => Ok(holder),
        Some(why @ "its task is not running") => Err(refused(StatusCode::FORBIDDEN, why)),
        Some(why) => Err(refused(StatusCode::UNAUTHORIZED, why)),
    }
}

/// `GET /task/v1/artifacts/{task}/{name}`: an artifact of the credential's run.
pub async fn get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((task, name)): Path<(String, String)>,
) -> Result<Response, Refusal> {
    let holder = holder(&state, &headers).await?;
    artifacts::get_body(&state, ArtifactKey::new(holder.run_id, task, name)).await
}

/// `GET /task/v1/artifacts/runs/{run}/{task}/{name}`: another run's
/// artifact, which is served for one thing alone: an action's apply run's
/// `plan` task (`load-plan`) reading its own intent's plan, `plan/plan.json`
/// of the intent's plan run. Anything else is `403`: another task of the
/// apply run, a task of any other run, another run's artifact, another
/// file. The bytes are served only where their sha256 is the plan's digest
/// as the intent was decided on (`409` otherwise); where the artifact is
/// gone (its retention, a store that does not have it), the decision's own
/// copy of them is served, so a plan run's retention cannot strand an
/// approval.
pub async fn get_from_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((run, task, name)): Path<(String, String, String)>,
) -> Result<Response, Refusal> {
    let holder = holder(&state, &headers).await?;
    let refused = |why: String| (StatusCode::FORBIDDEN, why);
    let intent = dagron_core::db::action_intent_of_apply_run(&state.write_pool, &holder.run_id)
        .await
        .map_err(|e| {
            tracing::error!(error = %format!("{e:#}"), "an apply run's intent could not be read");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?
        .map(|(intent, _)| intent);
    let Some(intent) = intent else {
        // A4.3b's readers: a recovery run's (its intent's plan, its apply
        // run's write logs) and a rollback intent's plan task (the plan it
        // rolls back).
        let reader = crate::routes::actions::recovery::cross_run_reader(
            &state,
            &holder.run_id,
            &holder.task_name,
            &run,
            &task,
            &name,
        )
        .await
        .map_err(|e| {
            tracing::error!(error = %format!("{e:#}"), "a run's intent could not be read");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?;
        let Some((intent_id, digest)) = reader else {
            return Err(refused(
                "another run's artifact is read by an action's apply run, recovery run, or \
                 rollback plan, for its own intent alone"
                    .to_string(),
            ));
        };
        return serve_other(&state, &holder.run_id, &intent_id, run, task, name, digest).await;
    };
    let plan_task = dagron_core::action_intent::PLAN_TASK;
    if holder.task_name != plan_task {
        return Err(refused(format!(
            "the apply run's '{plan_task}' task alone reads its plan run's plan, not '{}'",
            holder.task_name
        )));
    }
    if run != intent.plan_run_id || task != plan_task || name != "plan.json" {
        return Err(refused(format!(
            "an apply run reads its own intent's plan alone: run {}'s {}",
            intent.plan_run_id,
            dagron_core::action::PLAN_ARTIFACT
        )));
    }
    // Only while the apply can still go ahead: at its gate, applying, or
    // verifying. An intent withdrawn, rejected, timed out or ended has no
    // apply to bring a plan in for.
    use dagron_core::action_intent::IntentState;
    let live = matches!(
        IntentState::parse(&intent.state),
        Some(IntentState::AwaitingApproval | IntentState::Applying | IntentState::Verifying)
    );
    if !live {
        return Err((
            StatusCode::CONFLICT,
            format!(
                "intent {} is {}: its plan is served to its apply run only while the apply may \
                 go ahead (awaiting_approval, applying, verifying)",
                intent.id, intent.state
            ),
        ));
    }
    let decided = dagron_core::db::action_decision_plan(&state.write_pool, &intent.id)
        .await
        .map_err(|e| {
            tracing::error!(error = %format!("{e:#}"), "an intent's decision could not be read");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })?;
    let Some((digest, kept)) = decided else {
        return Err((
            StatusCode::NOT_FOUND,
            "the intent has no decision, and so no plan to apply".to_string(),
        ));
    };
    let key = ArtifactKey::new(run, task, name);
    let found = match artifacts::read_capped(
        &state,
        &key,
        dagron_core::action_intent::PLAN_MAX_BYTES,
    )
    .await
    {
        Ok(found) => found,
        // No store here, or not the bytes: the decision's copy, below.
        Err(artifacts::ReadError::NoStore) => None,
        Err(e) => {
            // A store that failed (or a plan past the cap), not one without
            // it: said at error, and the decision's copy served.
            tracing::error!(?e, intent = %intent.id, "an intent's plan could not be read from the store");
            None
        }
    };
    let from_store = found.is_some();
    let bytes = match found.or(kept.map(String::into_bytes)) {
        Some(bytes) => bytes,
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                "the plan is neither in the store nor kept with its decision".to_string(),
            ))
        }
    };
    let sha = dagron_crypto::bundle::sha256_hex(&bytes);
    if sha != digest.to_ascii_lowercase() {
        // Only the run's own tasks write a compiled run's artifacts: other
        // bytes under the plan say something is wrong, and are not served
        // (nor is the decision's copy instead).
        tracing::error!(
            intent = %intent.id, plan_run = %intent.plan_run_id, %sha, decided = %digest,
            "an intent's plan in the store is not the plan decided on: not served"
        );
        return Err((
            StatusCode::CONFLICT,
            format!(
                "run {}'s plan/plan.json has sha256 {sha}, not the digest the intent was \
                 decided on ({digest})",
                intent.plan_run_id
            ),
        ));
    }
    // `dagron_action_plan_served_total{source}`: how often the decision's
    // copy stood in for a store that did not have the plan.
    // The Postgres build's alone, as the actions are.
    #[cfg(feature = "postgres")]
    {
        let metrics = crate::routes::actions::sweep::metrics();
        let served = if from_store {
            &metrics.plan_served_store
        } else {
            &metrics.plan_served_decision
        };
        served.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let source = if from_store { "store" } else { "decision" };
    tracing::info!(
        run_id = %holder.run_id, intent = %intent.id, plan_run = %intent.plan_run_id, source,
        "an apply run reads its plan"
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .map_err(|e| {
            tracing::error!(error = %e, "a plan's response could not be built");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error".to_string(),
            )
        })
}

/// `PUT /task/v1/artifacts/{task}/{name}`: one of the credential's own task.
pub async fn put(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((task, name)): Path<(String, String)>,
    body: Body,
) -> Result<(StatusCode, String), Refusal> {
    let holder = holder(&state, &headers).await?;
    if task != holder.task_name {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "a task writes its own artifacts alone: this credential is task '{}''s, not '{task}''s",
                holder.task_name
            ),
        ));
    }
    tracing::info!(
        run_id = %holder.run_id, task = %holder.task_name, attempt = holder.attempt, %name,
        "a task writes an artifact"
    );
    artifacts::put_body(
        &state,
        ArtifactKey::new(holder.run_id, task, name),
        None,
        body,
    )
    .await
}

/// The most a write log read through the cross-run route may be: twice
/// the step's own bound on one it writes (`dagron-step-kube`'s
/// `LOG_MAX_BYTES`, 4 MiB), which is what the step reads one up to
/// (`FETCH_MAX_BYTES`). A log past it was not written by the step.
const LOG_READ_MAX: usize = 8 * 1024 * 1024;

/// Serve run `run`'s `task/name` to a reader `cross_run_reader` let through,
/// for the intent `intent_id`. A plan (`digest` given) is held to it, and
/// served from the decision's copy where the store does not have it, as the
/// apply run's plan is; a write log is served as the store has it, and is a
/// `404` where it does not (the recovery judges a missing log by the
/// cluster).
async fn serve_other(
    state: &AppState,
    reader: &str,
    intent_id: &str,
    run: String,
    task: String,
    name: String,
    digest: Option<String>,
) -> Result<Response, Refusal> {
    let internal = |what: &str, e: String| {
        tracing::error!(error = %e, "{what}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal error".to_string(),
        )
    };
    let key = ArtifactKey::new(run.clone(), task.clone(), name.clone());
    let cap = if digest.is_some() {
        dagron_core::action_intent::PLAN_MAX_BYTES
    } else {
        LOG_READ_MAX
    };
    // Whether the store failed to answer for a plan: then, with no copy
    // kept with its decision, nothing is known of it, and the reader is told
    // to try again (503), never that it is not there (404), which would end
    // a recovery or refuse a rollback for good over a blip of the store.
    let mut store_failed = false;
    let found = match artifacts::read_capped(state, &key, cap).await {
        Ok(found) => found,
        // No store on this replica: for a plan, as unknown as a store that
        // failed (its decision's copy, or a 503, below).
        // A write log with none: not known here, so not "not there" (a 404,
        // which a recovery takes as a log that is missing): 503, which the
        // step tries again, and then takes as unreadable.
        Err(artifacts::ReadError::NoStore) if digest.is_none() => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "this replica has no artifact store to read the write log from: try again"
                    .to_string(),
            ))
        }
        Err(artifacts::ReadError::NoStore) => {
            store_failed = true;
            None
        }
        Err(e) if digest.is_some() => {
            tracing::error!(?e, intent = %intent_id, "a plan could not be read from the store");
            store_failed = true;
            None
        }
        // A log that could not be read is not a missing one: the reader is
        // told it failed, and takes it as not known.
        Err(e) => {
            tracing::error!(error = ?e, intent = %intent_id, "a write log could not be read from the store");
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "the store could not be read for the write log: try again".to_string(),
            ));
        }
    };
    let from_store = found.is_some();
    let bytes = match (found, &digest) {
        (Some(b), _) => b,
        (None, Some(_)) => {
            let kept = dagron_core::db::action_decision_plan(&state.write_pool, intent_id)
                .await
                .map_err(|e| internal("an intent's decision could not be read", format!("{e:#}")))?
                .and_then(|(_, plan)| plan);
            match kept {
                Some(p) => p.into_bytes(),
                None if store_failed => {
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        "the store could not be read for the plan (or this replica has none), and no copy is kept with its decision: try again".to_string(),
                    ))
                }
                None => {
                    return Err((
                        StatusCode::NOT_FOUND,
                        "the plan is neither in the store nor kept with its decision".to_string(),
                    ))
                }
            }
        }
        (None, None) => {
            return Err((
                StatusCode::NOT_FOUND,
                format!("run {run} has no {task}/{name}"),
            ))
        }
    };
    if let Some(d) = &digest {
        let sha = dagron_crypto::bundle::sha256_hex(&bytes);
        if sha != d.to_ascii_lowercase() {
            tracing::error!(intent = %intent_id, %run, %sha, decided = %d, "a plan in the store is not the plan decided on: not served");
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "run {run}'s {task}/{name} has sha256 {sha}, not the digest decided on ({d})"
                ),
            ));
        }
        let metrics = crate::routes::actions::sweep::metrics();
        let counter = if from_store {
            &metrics.plan_served_store
        } else {
            &metrics.plan_served_decision
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    tracing::info!(reader, intent = %intent_id, %run, %task, %name, "a run reads another run's artifact");
    Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .map_err(|e| internal("a response could not be built", e.to_string()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use axum::body::to_bytes;
    use axum::http::HeaderValue;
    use axum::Json;
    use dagron_artifact::LocalFsStore;
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::auth::{AuthUser, SessionClaims};
    use crate::routes::control;
    use crate::routes::ops::redrive_tests::test_state;

    fn bearer(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        headers
    }

    async fn task(state: &AppState, run: &str, name: &str) -> dagron_core::models::TaskRun {
        sqlx::query_as("SELECT * FROM task_runs WHERE run_id = $1 AND name = $2")
            .bind(run)
            .bind(name)
            .fetch_one(&state.write_pool)
            .await
            .unwrap()
    }

    async fn set_status(state: &AppState, task: &str, status: &str) {
        sqlx::query("UPDATE task_runs SET status = $1 WHERE id = $2")
            .bind(status)
            .bind(task)
            .execute(&state.write_pool)
            .await
            .unwrap();
    }

    async fn read(
        state: &AppState,
        token: &str,
        task: &str,
        name: &str,
    ) -> Result<Vec<u8>, Refusal> {
        let got = get(
            State(state.clone()),
            bearer(token),
            Path((task.to_string(), name.to_string())),
        )
        .await?;
        Ok(to_bytes(got.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec())
    }

    async fn write(
        state: &AppState,
        token: &str,
        task: &str,
        name: &str,
        bytes: &'static [u8],
    ) -> Result<StatusCode, Refusal> {
        put(
            State(state.clone()),
            bearer(token),
            Path((task.to_string(), name.to_string())),
            Body::from(bytes),
        )
        .await
        .map(|(code, _)| code)
    }

    /// The fix loop's bytes, from containers that see no directory of the
    /// store's: `fix` writes its patch through the door, a person approves
    /// those bytes, and `open-pr` reads the digests the approval published
    /// and the patch they name. Each only while it runs, and `fix` alone
    /// writes `fix`'s.
    #[tokio::test]
    async fn a_task_writes_its_own_artifacts_and_reads_its_run_s_while_it_runs() {
        let Some(mut state) = test_state("task-artifacts").await else {
            return;
        };
        let dir =
            std::env::temp_dir().join(format!("dagron-task-artifacts-{}", uuid::Uuid::new_v4()));
        state.artifact_store = Some(std::sync::Arc::new(LocalFsStore::new(&dir)));
        let yaml = format!(
            "name: door-{}\ntasks:\n  - {{ name: fix, command: [\"true\"], artifact_api: true }}\n  \
             - {{ name: review, type: approval, approvers: [\"ops@example.com\"], binds: [\"fix/patch.diff\"], depends_on: [fix] }}\n  \
             - {{ name: open-pr, command: [\"true\"], artifact_api: true, depends_on: [review] }}\n",
            uuid::Uuid::new_v4()
        );
        let run = control::submit_yaml_as(&state, &yaml, &yaml, &BTreeMap::new(), None)
            .await
            .unwrap();

        let fix = task(&state, &run, "fix").await;
        let fix_token = dagron_core::artifact_api::credential(&state.write_pool, &fix, Some(60))
            .await
            .unwrap();
        // Not yet running: refused.
        let e = write(&state, &fix_token, "fix", "patch.diff", b"x")
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::FORBIDDEN, "{e:?}");
        set_status(&state, &fix.id, "running").await;

        let patch: &'static [u8] = b"diff --git a/x b/x\n+fixed\n";
        assert_eq!(
            write(&state, &fix_token, "fix", "patch.diff", patch)
                .await
                .unwrap(),
            StatusCode::CREATED
        );
        assert_eq!(
            read(&state, &fix_token, "fix", "patch.diff").await.unwrap(),
            patch
        );
        // Its own task's alone; and the gate's digests above all.
        for other in ["review", "open-pr"] {
            let e = write(&state, &fix_token, other, "approved.sha256", b"0")
                .await
                .unwrap_err();
            assert_eq!(e.0, StatusCode::FORBIDDEN, "{e:?}");
            assert!(e.1.contains("writes its own artifacts alone"), "{}", e.1);
        }
        assert_eq!(
            read(&state, &fix_token, "fix", "absent")
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        for bad in ["", "dga_nobody", "dgo_another_kind"] {
            let mut headers = bearer(bad);
            if bad.is_empty() {
                headers.clear();
            }
            let e = get(
                State(state.clone()),
                headers,
                Path(("fix".into(), "patch.diff".into())),
            )
            .await
            .unwrap_err();
            assert_eq!(e.0, StatusCode::UNAUTHORIZED, "{bad}: {e:?}");
        }
        set_status(&state, &fix.id, "succeeded").await;
        assert_eq!(
            read(&state, &fix_token, "fix", "patch.diff")
                .await
                .unwrap_err()
                .0,
            StatusCode::FORBIDDEN,
            "its task is over"
        );

        // A person approves the bytes the task wrote.
        let review = task(&state, &run, "review").await;
        set_status(&state, &review.id, "awaiting_approval").await;
        let digest = format!("{:x}", Sha256::digest(patch));
        let ops = AuthUser(SessionClaims {
            sub: "sub-ops".into(),
            email: "ops@example.com".into(),
            name: String::new(),
            groups: vec![],
            exp: 0,
        });
        let _approved = control::approve_task(
            ops,
            State(state.clone()),
            Path((run.clone(), review.id.clone())),
            HeaderMap::new(),
            Some(Json(control::DecisionBody {
                comment: None,
                digests: [("fix/patch.diff".to_string(), digest.clone())].into(),
            })),
        )
        .await
        .unwrap();

        // `open-pr` reads what was approved, and the patch it names.
        let open = task(&state, &run, "open-pr").await;
        set_status(&state, &open.id, "running").await;
        let open_token = dagron_core::artifact_api::credential(&state.write_pool, &open, None)
            .await
            .unwrap();
        let approved = String::from_utf8(
            read(&state, &open_token, "review", "approved.sha256")
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(approved, format!("{digest}  fix/patch.diff\n"));
        assert_eq!(
            read(&state, &open_token, "fix", "patch.diff")
                .await
                .unwrap(),
            patch
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
