//! The agents registry (`dagron_core::agent`): an admin registers, changes
//! and unregisters an agent; anyone signed in reads it. Registering an agent
//! is the grant that lets its conversations start runs
//! (`POST /runner/v1/conversations/{id}/runs`). Served by both builds.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};

use dagron_core::agent::{Agent, AgentSpec};
use dagron_core::conversation::Invalid;

use crate::auth::AuthUser;
use crate::routes::control::caller_identity;
use crate::state::AppState;

type ApiError = (StatusCode, Json<Value>);

fn err(status: StatusCode, msg: impl Into<String>) -> ApiError {
    (status, Json(json!({ "error": msg.into() })))
}

fn from_core(e: anyhow::Error) -> ApiError {
    if let Some(Invalid(msg)) = e.downcast_ref::<Invalid>() {
        return err(StatusCode::BAD_REQUEST, msg.clone());
    }
    tracing::error!(error = %e, "agents: a database call failed");
    err(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
}

fn require_admin(claims: &crate::auth::SessionClaims) -> Result<(), ApiError> {
    if crate::auth::is_admin(claims) {
        Ok(())
    } else {
        Err(err(StatusCode::FORBIDDEN, "admin group required: an agent is registered by an admin"))
    }
}

/// The most agents one read lists.
const LIST_MAX: i64 = 1000;

/// `PUT /api/agents/{name}`: register an agent (201) or change it (200). A
/// field this build does not enforce is refused by name (400), never
/// dropped. A spec that changes nothing is 200, with the version it had.
pub async fn put_agent(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Agent>), ApiError> {
    require_admin(&claims)?;
    let spec: AgentSpec = serde_json::from_value(body)
        .map_err(|e| err(StatusCode::BAD_REQUEST, format!("an agent's spec: {e}")))?;
    let who = format!("user:{}", caller_identity(&claims));
    let (agent, created) = dagron_core::db::put_agent(&state.write_pool, &name, &spec, Some(&who))
        .await
        .map_err(from_core)?;
    Ok((if created { StatusCode::CREATED } else { StatusCode::OK }, Json(agent)))
}

/// `GET /api/agents`: the registered agents, by name.
pub async fn list_agents(_auth: AuthUser, State(state): State<AppState>) -> Result<Json<Vec<Agent>>, ApiError> {
    dagron_core::db::list_agents(&state.read_pool, LIST_MAX).await.map(Json).map_err(from_core)
}

/// `GET /api/agents/{name}`.
pub async fn get_agent(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Agent>, ApiError> {
    dagron_core::db::get_agent(&state.read_pool, &name)
        .await
        .map_err(from_core)?
        .map(Json)
        .ok_or_else(|| err(StatusCode::NOT_FOUND, format!("agent {name} is not registered")))
}

/// `DELETE /api/agents/{name}`: unregister it. Its conversations start no more
/// runs; they, and the runs they started, are left as they are.
pub async fn delete_agent(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(&claims)?;
    if dagron_core::db::delete_agent(&state.write_pool, &name).await.map_err(from_core)? {
        Ok(Json(json!({ "deleted": true })))
    } else {
        Err(err(StatusCode::NOT_FOUND, format!("agent {name} is not registered")))
    }
}

/// The routes against a real datastore. Skipped without `TEST_DATABASE_URL`.
#[cfg(all(test, feature = "postgres"))]
mod live_tests {
    use super::*;
    use crate::auth::SessionClaims;
    use crate::routes::ops::redrive_tests::test_state;

    fn user(groups: &[&str]) -> AuthUser {
        AuthUser(SessionClaims {
            sub: uuid::Uuid::new_v4().to_string(),
            email: "someone@example.com".into(),
            name: "Someone".into(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            exp: 0,
        })
    }

    /// A name of this test's own, so that tests on the shared database do
    /// not meet.
    fn name() -> String {
        format!("a1-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
    }

    async fn put(state: &AppState, who: AuthUser, name: &str, body: Value) -> Result<(StatusCode, Agent), ApiError> {
        put_agent(who, State(state.clone()), Path(name.to_string()), Json(body)).await.map(|(s, Json(a))| (s, a))
    }

    /// A1: an admin registers, changes and unregisters; others read, and are
    /// refused writes; a field this build does not know is a 400 that names it.
    #[tokio::test]
    async fn a1_an_admin_registers_and_anyone_reads() {
        let Some(state) = test_state("agents").await else { return };
        let name = name();
        let (status, made) = put(&state, user(&["admin"]), &name, json!({"description": "triage"})).await.unwrap();
        assert_eq!((status, made.version), (StatusCode::CREATED, 1));
        assert_eq!(made.created_by.as_deref(), Some("user:someone@example.com"));
        let (status, same) = put(&state, user(&["admin"]), &name, json!({"description": "triage"})).await.unwrap();
        assert_eq!((status, same.version), (StatusCode::OK, 1));
        let (status, changed) = put(&state, user(&["admin"]), &name, json!({"description": "v2"})).await.unwrap();
        assert_eq!((status, changed.version), (StatusCode::OK, 2));

        // Not an admin: refused, and nothing changed.
        let (status, _) = put(&state, user(&[]), &name, json!({"description": "mine"})).await.unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) =
            delete_agent(user(&[]), State(state.clone()), Path(name.clone())).await.unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);

        let Json(read) = get_agent(user(&[]), State(state.clone()), Path(name.clone())).await.unwrap();
        assert_eq!((read.version, read.description.as_str()), (2, "v2"));
        let Json(all) = list_agents(user(&[]), State(state.clone())).await.unwrap();
        assert!(all.iter().any(|a| a.name == name));

        // What no build knows is refused by name; what this build does not
        // enforce, likewise, with where it is enforced.
        let (status, Json(body)) =
            put(&state, user(&["admin"]), &name, json!({"tools": ["github"]})).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("unknown field `tools`"), "{body}");
        let metered = put(&state, user(&["admin"]), &name, json!({"description": "v2", "budget": {"tokens": 1000}})).await;
        if cfg!(feature = "enterprise") {
            let (_, agent) = metered.unwrap();
            assert_eq!((agent.version, agent.budget_tokens), (3, Some(1000)), "a policy change is a change");
        } else {
            let (status, Json(body)) = metered.unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(body["error"].as_str().unwrap().contains("budget.tokens is the enterprise build's"), "{body}");
        }
        let (status, _) = put(&state, user(&["admin"]), "Not-A-Name", json!({})).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let Json(gone) = delete_agent(user(&["admin"]), State(state.clone()), Path(name.clone())).await.unwrap();
        assert_eq!(gone, json!({"deleted": true}));
        let (status, _) = get_agent(user(&[]), State(state.clone()), Path(name.clone())).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) =
            delete_agent(user(&["admin"]), State(state.clone()), Path(name.clone())).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
