//! Conversations: make one, read it, append to its inbox, read its inbox and
//! its journal, close it (`dagron_core::conversation`). The engine
//! semantics are dagron-core's (`dagron_core::db`), as a run's cancel is; this
//! is their HTTP face, served by both builds.
//!
//! A worker does not use these to take or answer a conversation: that is the
//! runner protocol's (slice 2). These are for whoever talks to it.

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use dagron_core::conversation::{Appended, Conversation, Event, Invalid, JournalEntry};

use crate::auth::AuthUser;
use crate::routes::control::caller_identity;
use crate::state::AppState;

type ApiError = (StatusCode, Json<Value>);

fn err(status: StatusCode, msg: impl Into<String>) -> ApiError {
    (status, Json(json!({ "error": msg.into() })))
}

/// A core error: the caller's to fix (400), or ours (500, logged).
fn from_core(e: anyhow::Error) -> ApiError {
    if let Some(Invalid(msg)) = e.downcast_ref::<Invalid>() {
        return err(StatusCode::BAD_REQUEST, msg.clone());
    }
    tracing::error!(error = %e, "conversations: a database call failed");
    err(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
}

fn missing(id: &str) -> ApiError {
    err(StatusCode::NOT_FOUND, format!("no conversation {id}"))
}

#[derive(Debug, Deserialize)]
pub struct CreateConversation {
    /// The handler's name: a worker serving it takes the conversation.
    pub agent: String,
    /// The caller's own key: a second create with it answers with the first
    /// conversation (200), unchanged.
    #[serde(default)]
    pub key: Option<String>,
    /// The state document it starts with; `{}` when absent.
    #[serde(default)]
    pub state: Option<Value>,
}

/// `POST /api/conversations`: 201 with the conversation made, or 200 with the
/// one the agent already has under `key`.
pub async fn create_conversation(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Json(body): Json<CreateConversation>,
) -> Result<(StatusCode, Json<Conversation>), ApiError> {
    let who = caller_identity(&claims);
    let (conversation, made) = dagron_core::db::create_conversation(
        &state.write_pool,
        &body.agent,
        body.key.as_deref(),
        body.state.as_ref(),
        Some(&who),
    )
    .await
    .map_err(from_core)?;
    Ok((if made { StatusCode::CREATED } else { StatusCode::OK }, Json(conversation)))
}

/// `GET /api/conversations/{id}`.
pub async fn get_conversation(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Conversation>, ApiError> {
    dagron_core::db::get_conversation(&state.read_pool, &id)
        .await
        .map_err(from_core)?
        .map(Json)
        .ok_or_else(|| missing(&id))
}

fn message() -> String {
    "message".to_string()
}

#[derive(Debug, Deserialize)]
pub struct AppendEvent {
    /// What the event is: `message` unless said, or a name a handler waits
    /// for (`ctx.wait_for_event`).
    #[serde(default = "message")]
    pub kind: String,
    pub payload: Value,
    /// Appended once under this key: a repeat answers 200 with the first
    /// event's `seq` and `duplicate: true`.
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

/// `POST /api/conversations/{id}/events`: 201 `{seq, duplicate: false}`, or
/// 200 `{seq, duplicate: true}` for a key seen before; 404 for no such
/// conversation, 409 for a closed one.
pub async fn append_event(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<AppendEvent>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let who = caller_identity(&claims);
    let appended = dagron_core::db::append_event(
        &state.write_pool,
        &id,
        &body.kind,
        &body.payload,
        body.idempotency_key.as_deref(),
        Some(&who),
    )
    .await
    .map_err(from_core)?;
    match appended {
        Appended::New { seq } => Ok((StatusCode::CREATED, Json(json!({ "seq": seq, "duplicate": false })))),
        Appended::Duplicate { seq } => Ok((StatusCode::OK, Json(json!({ "seq": seq, "duplicate": true })))),
        Appended::Closed => Err(err(StatusCode::CONFLICT, format!("conversation {id} is closed"))),
        Appended::Missing => Err(missing(&id)),
    }
}

#[derive(Debug, Deserialize)]
pub struct Page {
    /// Entries after this sequence number; 0 from the start.
    #[serde(default)]
    pub after: i64,
    /// At most this many: 100 unless said, 1 to 1000.
    #[serde(default)]
    pub limit: Option<i64>,
}

impl Page {
    fn limit(&self) -> i64 {
        self.limit.unwrap_or(100).clamp(1, 1000)
    }
}

/// 404 unless the conversation exists: an empty page of a conversation that
/// does not is a wrong id, not an empty inbox.
async fn exists(state: &AppState, id: &str) -> Result<(), ApiError> {
    dagron_core::db::get_conversation(&state.read_pool, id)
        .await
        .map_err(from_core)?
        .map(|_| ())
        .ok_or_else(|| missing(id))
}

/// `GET /api/conversations/{id}/events?after=&limit=`: its inbox, oldest
/// first.
pub async fn list_events(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(page): Query<Page>,
) -> Result<Json<Vec<Event>>, ApiError> {
    exists(&state, &id).await?;
    dagron_core::db::list_conversation_events(&state.read_pool, &id, page.after, page.limit())
        .await
        .map(Json)
        .map_err(from_core)
}

/// `GET /api/conversations/{id}/journal?after=&limit=`: its steps, in order.
pub async fn list_journal(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(page): Query<Page>,
) -> Result<Json<Vec<JournalEntry>>, ApiError> {
    exists(&state, &id).await?;
    dagron_core::db::list_conversation_journal(&state.read_pool, &id, page.after, page.limit())
        .await
        .map(Json)
        .map_err(from_core)
}

/// `POST /api/conversations/{id}/close`: it takes no more events and is not
/// taken again. 409 when it is closed already.
pub async fn close_conversation(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if dagron_core::db::close_conversation(&state.write_pool, &id).await.map_err(from_core)? {
        return Ok(Json(json!({ "closed": true })));
    }
    exists(&state, &id).await?;
    Err(err(StatusCode::CONFLICT, format!("conversation {id} is closed already")))
}

/// The routes against a real datastore. Skipped without `TEST_DATABASE_URL`.
#[cfg(all(test, feature = "postgres"))]
mod live_tests {
    use super::*;
    use crate::auth::SessionClaims;
    use crate::routes::ops::redrive_tests::test_state;

    fn someone() -> AuthUser {
        AuthUser(SessionClaims {
            sub: uuid::Uuid::new_v4().to_string(),
            email: "someone@example.com".into(),
            name: "Someone".into(),
            groups: vec![],
            exp: 0,
        })
    }

    /// An agent's name of this test's own, so that tests on the shared
    /// database do not meet.
    fn agent() -> String {
        format!("agent-{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
    }

    async fn make(state: &AppState, agent: &str, key: Option<&str>) -> (StatusCode, Conversation) {
        let body = CreateConversation { agent: agent.into(), key: key.map(str::to_string), state: None };
        let (status, Json(c)) = create_conversation(someone(), State(state.clone()), Json(body)).await.unwrap();
        (status, c)
    }

    async fn send(state: &AppState, id: &str, key: Option<&str>) -> Result<(StatusCode, Value), ApiError> {
        let body = AppendEvent { kind: message(), payload: json!({"text": "hi"}), idempotency_key: key.map(str::to_string) };
        append_event(someone(), State(state.clone()), Path(id.to_string()), Json(body))
            .await
            .map(|(s, Json(v))| (s, v))
    }

    #[tokio::test]
    async fn a_conversation_is_made_once_per_key_read_and_written_to() {
        let Some(state) = test_state("conversations").await else { return };
        let agent = agent();
        let (status, c) = make(&state, &agent, Some("ticket-1")).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(c.created_by.as_deref(), Some("someone@example.com"));
        let (status, again) = make(&state, &agent, Some("ticket-1")).await;
        assert_eq!((status, again.id.as_str()), (StatusCode::OK, c.id.as_str()));

        assert_eq!(send(&state, &c.id, Some("m-1")).await.unwrap(), (StatusCode::CREATED, json!({"seq": 1, "duplicate": false})));
        assert_eq!(send(&state, &c.id, Some("m-1")).await.unwrap(), (StatusCode::OK, json!({"seq": 1, "duplicate": true})));
        assert_eq!(send(&state, &c.id, None).await.unwrap().1["seq"], 2);

        let Json(read) = get_conversation(someone(), State(state.clone()), Path(c.id.clone())).await.unwrap();
        assert_eq!((read.event_seq, read.read_seq), (2, 0));
        let page = Page { after: 1, limit: None };
        let Json(events) = list_events(someone(), State(state.clone()), Path(c.id.clone()), Query(page)).await.unwrap();
        assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![2]);
        let page = Page { after: 0, limit: Some(5) };
        let Json(journal) = list_journal(someone(), State(state.clone()), Path(c.id.clone()), Query(page)).await.unwrap();
        assert!(journal.is_empty());
    }

    #[tokio::test]
    async fn the_callers_mistakes_are_400_a_wrong_id_404_and_a_closed_one_409() {
        let Some(state) = test_state("conversations").await else { return };
        let body = CreateConversation { agent: "has space".into(), key: None, state: None };
        let (status, _) = create_conversation(someone(), State(state.clone()), Json(body)).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (_, c) = make(&state, &agent(), None).await;
        let huge = AppendEvent {
            kind: message(),
            payload: json!("x".repeat(dagron_core::conversation::PAYLOAD_MAX_BYTES)),
            idempotency_key: None,
        };
        let (status, _) = append_event(someone(), State(state.clone()), Path(c.id.clone()), Json(huge)).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);

        assert_eq!(send(&state, "no-such-conversation", None).await.unwrap_err().0, StatusCode::NOT_FOUND);
        let (status, _) =
            get_conversation(someone(), State(state.clone()), Path("no-such-conversation".into())).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);
        let page = Page { after: 0, limit: None };
        let (status, _) =
            list_events(someone(), State(state.clone()), Path("no-such-conversation".into()), Query(page)).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);

        let Json(closed) = close_conversation(someone(), State(state.clone()), Path(c.id.clone())).await.unwrap();
        assert_eq!(closed, json!({"closed": true}));
        assert_eq!(send(&state, &c.id, None).await.unwrap_err().0, StatusCode::CONFLICT);
        let (status, _) = close_conversation(someone(), State(state.clone()), Path(c.id.clone())).await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        let (status, _) =
            close_conversation(someone(), State(state.clone()), Path("no-such-conversation".into())).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
