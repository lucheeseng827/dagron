//! The remote runner protocol: `/runner/v1`.
//!
//! A runner (`dagron-runner`) dials in here; it holds no database
//! credentials. It registers once with a join token an admin minted
//! (`admin`), and is `runner:<id>` from then on, with a credential of its own
//! (`dgr_…`) that is stored as an API token is: its prefix to find it by and
//! its SHA-256 to compare. Each process of it opens a session, long-polls it
//! for tasks, heartbeats it, streams each task's log, and says how each came
//! out. The wire types are [`dagron_core::runner`]'s.
//!
//! - **The claim is the engine's own** ([`db::claim_for_session`]): the same
//!   SQL, priorities and pool budgets, under the session's holder
//!   (`runner:<id>/<session>`), so a task's fence is what an engine's would
//!   be. An engine whose `RUNNER_CLASSES` leaves out a runner's labels never
//!   claims those tasks.
//! - **One statement a heartbeat** renews the session, and with it every task
//!   it holds: task rows are not rewritten. A session whose lease
//!   lapses has its tasks taken back by the engine's session sweep.
//! - **A result is kept, not applied** ([`db::record_runner_result`]): an
//!   engine takes it and applies it as its own workers' results are applied,
//!   so retries, `repeat:`, `defer:`, the cache and dead letters are the
//!   engine's, for a remote task as for a local one. A word under a fence that
//!   is not the task's any more gets 409.
//!
//! - **On one node (SQLite)** a session serves agents alone: it must name
//!   `agents` ([`open_session`]), and is given their conversations, never a
//!   task, which the engine on the file runs (`db::claim_for_session` and
//!   its kin there hold no task).
//!
//! Errors are RFC 9457 problem documents.

pub mod admin;
pub(crate) mod jobs;

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rand::RngCore;
use serde::Deserialize;
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::sync::broadcast;

use dagron_core::db;
use dagron_core::conversation::{Ended, Invalid, Recorded};
use dagron_core::runner::{
    self as proto, ActivationEnd, ActivationRelease, Claimed, ConversationRun, ConversationRunStarted,
    HeartbeatAck, LogSegment, OpenSession, Outcome, RegisterRequest, Registered, Report, Secrets, Session,
    StepRecorded, StepReport, TokensReserve, TokensReserved, TokensSettle,
};

use crate::db::{self as api_db, items, list, list_col, ListCol};
use crate::routes::tokens::hash_token;
use crate::state::AppState;

/// The most tasks one session or runner runs at once.
pub const MAX_CAPACITY: u32 = 256;

/// How long a claim long-polls where it does not say, and the longest it may.
/// Under a minute, so that a proxy's idle timeout does not cut it.
const CLAIM_WAIT_DEFAULT_SECS: u64 = 30;
const CLAIM_WAIT_MAX_SECS: u64 = 55;

/// The most labels a runner serves.
const MAX_LABELS: usize = 32;

/// How much of a credential is its lookup prefix, as an API token's.
const PREFIX_LEN: usize = 10;

/// What the routes are set with, read once as dagron-api starts
/// ([`settings_from_env`]).
pub struct Settings {
    /// The engine's pools (`POOLS`), which a session's claims count against.
    pub pool_caps: BTreeMap<String, i64>,
    /// The oldest runner release a session is opened for
    /// (`DAGRON_RUNNER_MIN_VERSION`).
    pub min_version: Option<String>,
    /// How often a waiting claim looks for work it was not told of
    /// (`DAGRON_RUNNER_CLAIM_RECHECK_MS`): a task made ready by an engine's
    /// tick sends no notification.
    pub recheck: Duration,
    /// The most a runner's request may carry (`DAGRON_RUNNER_BODY_LIMIT`).
    pub body_limit: usize,
    /// The most of a task's log that is kept (`DAGRON_LOG_TASK_CAP_BYTES`, as
    /// the engine reads it).
    pub log_cap: usize,
}

static SETTINGS: OnceLock<Settings> = OnceLock::new();

/// Read the routes' settings from the environment, once. A setting that
/// cannot be read is an error, so that dagron-api does not start with it:
/// `POOLS` above all, whose limits would otherwise not hold for remote work.
pub fn settings_from_env() -> anyhow::Result<&'static Settings> {
    if let Some(settings) = SETTINGS.get() {
        return Ok(settings);
    }
    let pool_caps = dagron_core::dag::parse_pools(&std::env::var("POOLS").unwrap_or_default())?;
    let min_version = std::env::var("DAGRON_RUNNER_MIN_VERSION")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());
    if let Some(min) = &min_version {
        if proto::version_at_least(min, min).is_none() {
            anyhow::bail!(
                "DAGRON_RUNNER_MIN_VERSION is not a release (MAJOR.MINOR.PATCH): '{min}'"
            );
        }
    }
    let number = |name: &str, default: u64| -> anyhow::Result<u64> {
        match std::env::var(name) {
            Ok(raw) if !raw.trim().is_empty() => raw
                .trim()
                .parse::<u64>()
                .map_err(|_| anyhow::anyhow!("{name} is not a whole number: '{raw}'")),
            _ => Ok(default),
        }
    };
    let recheck = Duration::from_millis(number("DAGRON_RUNNER_CLAIM_RECHECK_MS", 1000)?.max(100));
    let body_limit = number("DAGRON_RUNNER_BODY_LIMIT", 16 * 1024 * 1024)?.max(64 * 1024) as usize;
    let log_cap = number("DAGRON_LOG_TASK_CAP_BYTES", 64 * 1024 * 1024)?.max(1) as usize;
    Ok(SETTINGS.get_or_init(|| Settings {
        pool_caps,
        min_version,
        recheck,
        body_limit,
        log_cap,
    }))
}

fn settings() -> &'static Settings {
    settings_from_env().unwrap_or_else(|e| panic!("runner settings: {e:#}"))
}

/// An RFC 9457 problem document.
pub(crate) fn problem(status: StatusCode, title: &str, detail: impl Into<String>) -> Response {
    let body = json!({
        "type": "about:blank",
        "title": title,
        "status": status.as_u16(),
        "detail": detail.into(),
    });
    (
        status,
        [(header::CONTENT_TYPE, "application/problem+json")],
        body.to_string(),
    )
        .into_response()
}

fn internal(e: impl std::fmt::Display) -> Response {
    tracing::error!(error = %e, "runner protocol: a database call failed");
    problem(
        StatusCode::INTERNAL_SERVER_ERROR,
        "Internal error",
        "internal server error",
    )
}

fn unauthorized() -> Response {
    let mut r = problem(
        StatusCode::UNAUTHORIZED,
        "Unauthorized",
        "a runner credential is required (Authorization: Bearer dgr_…)",
    );
    r.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        header::HeaderValue::from_static("Bearer"),
    );
    r
}

fn session_gone() -> Response {
    problem(
        StatusCode::GONE,
        "Session gone",
        "the session has expired or was closed: stop its tasks and open another",
    )
}

fn bad_request(detail: impl Into<String>) -> Response {
    problem(StatusCode::BAD_REQUEST, "Bad request", detail)
}

/// A newly minted credential (`prefix_tag` is `dgr_` or `dgrj_`): what the
/// caller sees once, its lookup prefix and its hash.
pub(crate) fn mint(prefix_tag: &str) -> (String, String, String) {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let secret = URL_SAFE_NO_PAD.encode(bytes);
    let plaintext = format!("{prefix_tag}{secret}");
    let prefix = secret[..PREFIX_LEN].to_string();
    let hash = hash_token(&plaintext);
    (plaintext, prefix, hash)
}

/// The lookup prefix of a presented credential of this kind, if it is one.
pub(crate) fn prefix_of<'a>(presented: &'a str, prefix_tag: &str) -> Option<&'a str> {
    let secret = presented.strip_prefix(prefix_tag)?;
    (secret.len() >= PREFIX_LEN).then(|| &secret[..PREFIX_LEN])
}

/// Whether a presented credential is the one stored as `hash`, compared in
/// constant time.
pub(crate) fn matches(presented: &str, hash: &str) -> bool {
    bool::from(hash_token(presented).as_bytes().ct_eq(hash.as_bytes()))
}

/// Labels as a runner gives them: each a runner class, none twice, at least
/// one, and at most [`MAX_LABELS`]. `allowed` empty allows any.
pub(crate) fn valid_labels(asked: &[String], allowed: &[String]) -> Result<Vec<String>, String> {
    let asked: Vec<String> = if asked.is_empty() {
        allowed.to_vec()
    } else {
        asked.to_vec()
    };
    if asked.is_empty() {
        return Err("a runner serves at least one label".into());
    }
    if asked.len() > MAX_LABELS {
        return Err(format!("a runner serves at most {MAX_LABELS} labels"));
    }
    let mut out: Vec<String> = Vec::with_capacity(asked.len());
    for label in asked {
        let label = label.trim().to_string();
        dagron_core::dag::validate_runner_class(&label).map_err(|e| format!("label: {e}"))?;
        if !allowed.is_empty() && !allowed.contains(&label) {
            return Err(format!("label '{label}' is not one this runner may serve"));
        }
        if !out.contains(&label) {
            out.push(label);
        }
    }
    Ok(out)
}

fn valid_capacity(capacity: u32) -> Result<i32, String> {
    if capacity == 0 || capacity > MAX_CAPACITY {
        return Err(format!("capacity is 1 to {MAX_CAPACITY}"));
    }
    Ok(capacity as i32)
}

/// A short, printable text a runner says of itself (a name, an OS, a
/// release), or `None`.
fn short(text: Option<&str>, max: usize) -> Option<String> {
    text.map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|t| t.chars().filter(|c| !c.is_control()).take(max).collect())
}

/// The runner a request is from.
pub(crate) struct Caller {
    pub id: String,
    pub labels: Vec<String>,
}

async fn caller(headers: &HeaderMap, state: &AppState) -> Result<Caller, Response> {
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(crate::auth::extract_bearer)
        .ok_or_else(unauthorized)?;
    let prefix = prefix_of(presented, proto::CREDENTIAL_PREFIX).ok_or_else(unauthorized)?;
    let row: Option<(String, String, ListCol, Option<String>)> = sqlx::query_as(&format!(
        "SELECT id, token_hash, {}, revoked_at FROM runners WHERE prefix = $1",
        list_col("labels")
    ))
    .bind(prefix)
            .fetch_optional(&state.read_pool)
            .await
            .map_err(internal)?;
    match row {
        Some((id, hash, labels, None)) if matches(presented, &hash) => Ok(Caller {
            id,
            labels: items(labels),
        }),
        _ => Err(unauthorized()),
    }
}

/// A session of the caller's, as its routes read it.
struct SessionRow {
    holder: String,
    labels: Vec<String>,
    capacity: i32,
    secrets: String,
    draining: bool,
    /// The agents whose conversations it takes; empty for a session that
    /// takes none.
    agents: Vec<String>,
}

async fn session_of(state: &AppState, runner: &Caller, id: &str) -> Result<SessionRow, Response> {
    #[allow(clippy::type_complexity)]
    let row: Option<(String, ListCol, i32, String, String, Option<String>, ListCol)> = sqlx::query_as(&format!(
        "SELECT holder, {}, capacity, secrets, lease_expires_at, draining_at, {}
         FROM runner_sessions WHERE id = $1 AND runner_id = $2",
        list_col("labels"),
        list_col("agents"),
    ))
    .bind(id)
    .bind(&runner.id)
    .fetch_optional(&state.read_pool)
    .await
    .map_err(internal)?;
    let Some((holder, labels, capacity, secrets, lease_expires_at, draining_at, agents)) = row else {
        return Err(session_gone());
    };
    if lease_expires_at < chrono::Utc::now().to_rfc3339() {
        return Err(session_gone());
    }
    Ok(SessionRow {
        holder,
        labels: items(labels),
        capacity,
        secrets,
        draining: draining_at.is_some(),
        agents: items(agents),
    })
}

/// The holder of a session of the caller's, its lease lapsed or not: what a
/// task's log and result are taken under while the task is still held under
/// its claim. Its row is there until the sweep takes it, and the fence says
/// whether the word is in time. 410 once the row is gone.
async fn holder_of(state: &AppState, runner: &Caller, id: &str) -> Result<String, Response> {
    let holder: Option<String> =
        sqlx::query_scalar("SELECT holder FROM runner_sessions WHERE id = $1 AND runner_id = $2")
            .bind(id)
            .bind(&runner.id)
            .fetch_optional(&state.read_pool)
            .await
            .map_err(internal)?;
    holder.ok_or_else(session_gone)
}

/// Whether `e` is a value Postgres will not store (SQLSTATE class 22, a data
/// exception: a NUL in a text value is 22021). Sending it again changes
/// nothing.
fn is_data_exception(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|cause| cause.downcast_ref::<sqlx::Error>())
        .filter_map(|e| e.as_database_error())
        .any(|db| db.code().is_some_and(|code| code.starts_with("22")))
}

/// The agents a session asks to serve: each a valid agent's name the runner
/// was given the label `agent-<name>` for. Repeats are dropped.
pub(crate) fn valid_agents(asked: &[String], runner_labels: &[String]) -> Result<Vec<String>, String> {
    if asked.len() > MAX_LABELS {
        return Err(format!("a session serves at most {MAX_LABELS} agents"));
    }
    let mut out: Vec<String> = Vec::with_capacity(asked.len());
    for agent in asked {
        let agent = agent.trim().to_string();
        dagron_core::conversation::check_agent(&agent).map_err(|e| e.to_string())?;
        let grant = format!("{}{agent}", proto::AGENT_LABEL_PREFIX);
        if !runner_labels.contains(&grant) {
            return Err(format!(
                "agent '{agent}' is not one this runner may serve: an admin gives it the label '{grant}'"
            ));
        }
        if !out.contains(&agent) {
            out.push(agent);
        }
    }
    Ok(out)
}

// ── routes ───────────────────────────────────────────────────────────────────

/// `GET /runner/v1`: what this dagron-api speaks, asked before anything else
/// and with no credential.
pub async fn about() -> Response {
    Json(json!({
        "protocols": proto::PROTOCOLS,
        "min_version": settings().min_version,
    }))
    .into_response()
}

/// `POST /runner/v1/register`: a join token exchanged for a runner's own
/// credential, shown this once.
pub async fn register(
    State(state): State<AppState>,
    Json(body): Json<RegisterRequest>,
) -> Response {
    let capacity = match valid_capacity(body.capacity) {
        Ok(c) => c,
        Err(e) => return bad_request(e),
    };
    let refused = || {
        problem(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "the join token is not valid: it is unknown, revoked, expired or used up",
        )
    };
    let Some(prefix) = prefix_of(&body.join_token, proto::JOIN_TOKEN_PREFIX) else {
        return refused();
    };
    let mut tx = match state.write_pool.begin().await {
        Ok(tx) => tx,
        Err(e) => return internal(e),
    };
    #[allow(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        ListCol,
        i32,
        i32,
        String,
        Option<String>,
    )> = match sqlx::query_as(&format!(
        "SELECT id, token_hash, {}, max_uses, uses, expires_at, revoked_at
             FROM runner_join_tokens WHERE prefix = $1{}",
        list_col("labels"),
        api_db::FOR_UPDATE,
    ))
    .bind(prefix)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(row) => row,
        Err(e) => return internal(e),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let Some((token_id, hash, allowed, max_uses, uses, expires_at, None)) = row else {
        return refused();
    };
    if !matches(&body.join_token, &hash) || uses >= max_uses || expires_at < now {
        return refused();
    }
    let allowed = items(allowed);
    let labels = match valid_labels(&body.labels, &allowed) {
        Ok(labels) => labels,
        Err(e) => return bad_request(e),
    };
    let runner_id = uuid::Uuid::new_v4().to_string();
    let name =
        short(body.name.as_deref(), 128).unwrap_or_else(|| format!("runner-{}", &runner_id[..8]));
    let (token, token_prefix, token_hash) = mint(proto::CREDENTIAL_PREFIX);
    let inserted = sqlx::query(
        "INSERT INTO runners
             (id, name, prefix, token_hash, labels, os, arch, capacity, version,
              join_token_id, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(&runner_id)
    .bind(&name)
    .bind(&token_prefix)
    .bind(&token_hash)
    .bind(list(&labels))
    .bind(short(body.os.as_deref(), 32))
    .bind(short(body.arch.as_deref(), 32))
    .bind(capacity)
    .bind(short(body.version.as_deref(), 64))
    .bind(&token_id)
    .bind(&now)
    .execute(&mut *tx)
    .await;
    if let Err(e) = inserted {
        return internal(e);
    }
    if let Err(e) = sqlx::query("UPDATE runner_join_tokens SET uses = uses + 1 WHERE id = $1")
        .bind(&token_id)
        .execute(&mut *tx)
        .await
    {
        return internal(e);
    }
    if let Err(e) = tx.commit().await {
        return internal(e);
    }
    tracing::info!(runner = %format!("runner:{runner_id}"), %name, labels = ?labels, "a runner registered");
    (
        StatusCode::CREATED,
        Json(Registered {
            runner_id,
            token,
            labels,
        }),
    )
        .into_response()
}

/// `POST /runner/v1/sessions`: a runner process opens its hold on the tasks
/// it takes, in the newest protocol both ends speak.
pub async fn open_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<OpenSession>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let Some(protocol) = proto::negotiate(proto::PROTOCOLS, &body.protocols) else {
        return problem(
            StatusCode::UPGRADE_REQUIRED,
            "No common protocol",
            format!(
                "this dagron-api speaks runner protocols {:?}, and the runner {:?}: upgrade the \
                 older of the two",
                proto::PROTOCOLS,
                body.protocols
            ),
        );
    };
    if let Some(min) = &settings().min_version {
        if proto::version_at_least(&body.version, min) != Some(true) {
            return problem(
                StatusCode::UPGRADE_REQUIRED,
                "Runner too old",
                format!(
                    "this dagron-api takes runners of release {min} or later, and this one is '{}'",
                    body.version
                ),
            );
        }
    }
    let labels = match valid_labels(&body.labels, &runner.labels) {
        Ok(labels) => labels,
        Err(e) => return bad_request(e),
    };
    let capacity = match valid_capacity(body.capacity) {
        Ok(c) => c,
        Err(e) => return bad_request(e),
    };
    let agents = match valid_agents(&body.agents, &runner.labels) {
        Ok(agents) => agents,
        Err(e) => return bad_request(e),
    };
    // One node's engine runs every task on the file: a session here takes
    // conversations alone, so one that serves no agent would take nothing.
    if cfg!(feature = "sqlite") && agents.is_empty() {
        return problem(
            StatusCode::NOT_IMPLEMENTED,
            "Not served on one node",
            "a one-node (SQLite) dagron-api gives a runner conversations alone, and its engine \
             runs every task: open the session with the `agents` it serves, or run tasks on \
             remote runners against a Postgres dagron-api",
        );
    }
    let session_id = uuid::Uuid::new_v4().to_string();
    let holder = format!("runner:{}/{session_id}", runner.id);
    let lease_secs = proto::session_lease_secs();
    let now_dt = chrono::Utc::now();
    let now = now_dt.to_rfc3339();
    let lease_expires_at = (now_dt + chrono::TimeDelta::seconds(lease_secs)).to_rfc3339();
    let version = short(Some(&body.version), 64);
    let os = short(body.os.as_deref(), 32);
    let arch = short(body.arch.as_deref(), 32);
    let opened = sqlx::query(
        "INSERT INTO runner_sessions
             (id, runner_id, holder, labels, capacity, version, protocol, secrets, os, arch,
              lease_expires_at, started_at, agents)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(&session_id)
    .bind(&runner.id)
    .bind(&holder)
    .bind(list(&labels))
    .bind(capacity)
    .bind(&version)
    .bind(protocol as i32)
    .bind(body.secrets.as_str())
    .bind(&os)
    .bind(&arch)
    .bind(&lease_expires_at)
    .bind(&now)
    .bind(list(&agents))
    .execute(&state.write_pool)
    .await;
    if let Err(e) = opened {
        return internal(e);
    }
    // Best-effort: what the runner said of itself last, for its listing.
    let _ = sqlx::query(
        "UPDATE runners SET last_seen_at = $2, version = COALESCE($3, version),
                os = COALESCE($4, os), arch = COALESCE($5, arch)
         WHERE id = $1",
    )
    .bind(&runner.id)
    .bind(&now)
    .bind(&version)
    .bind(&os)
    .bind(&arch)
    .execute(&state.write_pool)
    .await;
    tracing::info!(
        runner = %format!("runner:{}", runner.id), session_id = %session_id, protocol,
        labels = ?labels, agents = ?agents, capacity, secrets = body.secrets.as_str(),
        "a runner opened a session"
    );
    (
        StatusCode::CREATED,
        Json(Session {
            session_id,
            protocol,
            labels,
            capacity: capacity as u32,
            lease_secs,
            heartbeat_secs: proto::heartbeat_secs(lease_secs),
            lease_expires_at,
            agents,
        }),
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ClaimParams {
    pub wait: Option<u64>,
}

/// `POST /runner/v1/sessions/{id}/claim?wait=30`: up to the session's free
/// capacity of ready tasks of the classes it serves, waiting up to `wait`
/// seconds for one. A task this protocol cannot carry is failed with why,
/// and not given out.
pub async fn claim(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<ClaimParams>,
    headers: HeaderMap,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let session = match session_of(&state, &runner, &id).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    if session.draining {
        return Json(Claimed {
            drain: true,
            ..Claimed::default()
        })
        .into_response();
    }
    let secrets_mode = Secrets::parse(&session.secrets).unwrap_or_default();
    let wait = Duration::from_secs(
        params
            .wait
            .unwrap_or(CLAIM_WAIT_DEFAULT_SECS)
            .min(CLAIM_WAIT_MAX_SECS),
    );
    let deadline = tokio::time::Instant::now() + wait;
    // Subscribed before the first look, so that a task made ready between
    // the look and the wait still wakes it.
    let mut events = state.tx.subscribe();
    let pool = &state.write_pool;
    loop {
        // Is there work, then is there room for it: a waiting claim reads,
        // and writes only when it claims.
        let ready = match db::ready_for_classes(pool, &session.labels).await {
            Ok(ready) => ready,
            Err(e) => return internal(e),
        };
        // Conversations, for a session that serves agents: a read too.
        let conversations = match db::conversations_ready(pool, &session.agents).await {
            Ok(ready) => ready,
            Err(e) => return internal(e),
        };
        // Its tasks and its conversations share its capacity.
        let free = if ready || conversations {
            let tasks = match db::session_running(pool, &id, &session.holder).await {
                Ok(held) => held,
                Err(e) => return internal(e),
            };
            let held = if session.agents.is_empty() {
                0
            } else {
                match db::held_activations(pool, &session.holder).await {
                    Ok(held) => held,
                    Err(e) => return internal(e),
                }
            };
            i64::from(session.capacity) - tasks - held
        } else {
            0
        };
        if free > 0 && ready {
            let claimed = match db::claim_for_session(
                pool,
                &id,
                &session.holder,
                free,
                &session.labels,
                &settings().pool_caps,
            )
            .await
            {
                Ok(claimed) => claimed,
                Err(e) => return internal(e),
            };
            let mut tasks = Vec::with_capacity(claimed.len());
            let any = !claimed.is_empty();
            for task in claimed {
                let fence = task.version.saturating_add(1);
                match jobs::prepare(pool, &task, secrets_mode, state.oidc.is_some()).await {
                    Ok(jobs::Prepared::Job(job)) => {
                        // The envelope it is handed out under, raised to the
                        // floors dagron-api applies (an agent's): what its run's
                        // attestation digests. The runner's host may raise it
                        // further, never lower it.
                        if let Some(iso) = &job.isolation {
                            if let Err(e) =
                                db::record_dispatched_isolation(pool, &task.id, fence, &iso.canonical()).await
                            {
                                return internal(e);
                            }
                        }
                        tasks.push(*job)
                    }
                    Ok(jobs::Prepared::Refused(why)) => {
                        tracing::warn!(
                            task = %task.name, task_id = %task.id, reason = %why,
                            "a task cannot run on a remote runner — marking task failed"
                        );
                        // Failed here, not by an engine: queued for an engine
                        // to count, in the fail's own transaction.
                        if let Err(e) =
                            db::mark_task_failed_counted(pool, &task.id, &session.holder, fence, Some(why))
                                .await
                        {
                            tracing::error!(task_id = %task.id, error = %e, "marking a refused task failed");
                        }
                    }
                    #[cfg(feature = "enterprise")]
                    Ok(jobs::Prepared::Wait(why)) => {
                        tracing::info!(task = %task.name, task_id = %task.id, reason = %why, "waiting for a token budget");
                        if let Err(e) =
                            dagron_core::tokens::wait_for_room(pool, &task.id, fence).await
                        {
                            tracing::error!(task_id = %task.id, error = %e, "handing back a task that waits for a token budget");
                        }
                    }
                    // Left held by the session, which its runner never
                    // names: the session's next heartbeat gives it back.
                    Err(e) => tracing::error!(
                        task_id = %task.id, error = %e,
                        "a claimed task could not be made ready for its runner"
                    ),
                }
            }
            if !tasks.is_empty() {
                return Json(Claimed {
                    tasks,
                    ..Claimed::default()
                })
                .into_response();
            }
            if any {
                // Every one was refused: there may be more behind them.
                continue;
            }
        }
        if free > 0 && conversations {
            // A lease of the session's length from now; its heartbeat, which
            // names it from here on, keeps it with the session's.
            let lease = (chrono::Utc::now() + chrono::TimeDelta::seconds(proto::session_lease_secs())).to_rfc3339();
            let activations = match db::claim_activations_for_session(
                pool,
                &id,
                &session.holder,
                &session.agents,
                free,
                &lease,
            )
            .await
            {
                Ok(claimed) => claimed,
                Err(e) => return internal(e),
            };
            if !activations.is_empty() {
                return Json(Claimed {
                    activations,
                    ..Claimed::default()
                })
                .into_response();
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Json(Claimed::default()).into_response();
        }
        let recheck = deadline.min(now + settings().recheck);
        tokio::select! {
            event = events.recv() => {
                if matches!(event, Err(broadcast::error::RecvError::Closed)) {
                    tokio::time::sleep_until(recheck).await;
                }
            }
            _ = tokio::time::sleep_until(recheck) => {}
        }
    }
}

/// `POST /runner/v1/sessions/{id}/heartbeat`: the session renewed, and every
/// task it holds with it; the answer names those to stop.
pub async fn heartbeat(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<proto::Heartbeat>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let held: Vec<(String, i64)> = body
        .running
        .into_iter()
        .map(|h| (h.task_id, h.fence))
        .collect();
    let renewed = match db::renew_session(&state.write_pool, &id, &runner.id, &held).await {
        Ok(Some(renewed)) => renewed,
        Ok(None) => return session_gone(),
        Err(e) => return internal(e),
    };
    // Its conversations' leases go with the session's; one it names that is
    // not its own any more is said to be lost.
    let conversations: Vec<(String, i64)> = body
        .activations
        .into_iter()
        .map(|h| (h.conversation_id, h.fence))
        .collect();
    let holder = format!("runner:{}/{id}", runner.id);
    let lost_activations = match db::renew_session_activations(
        &state.write_pool,
        &id,
        &holder,
        &conversations,
        &renewed.lease_expires_at,
    )
    .await
    {
        Ok(lost) => lost,
        Err(e) => return internal(e),
    };
    Json(HeartbeatAck {
        lease_expires_at: renewed.lease_expires_at,
        cancel: renewed.cancel,
        drain: renewed.drain,
        lost_activations,
    })
    .into_response()
}

fn stale_activation() -> Response {
    problem(
        StatusCode::CONFLICT,
        "Stale fence",
        "the conversation is not this runner's under that fence any more: it changes nothing; \
         stop working on it",
    )
}

/// The holder a conversation's claim is the caller's under: its session's,
/// whichever of the runner's sessions took it. 409 when it is not the
/// caller's at all (or not held).
async fn held_by_caller(state: &AppState, runner: &Caller, conversation_id: &str) -> Result<String, Response> {
    let holder = db::activation_holder(&state.write_pool, conversation_id).await.map_err(internal)?;
    match holder {
        Some(h) if h.starts_with(&format!("runner:{}/", runner.id)) => Ok(h),
        _ => Err(stale_activation()),
    }
}

fn from_conversation_error(e: anyhow::Error) -> Response {
    match e.downcast_ref::<Invalid>() {
        Some(Invalid(msg)) => bad_request(msg.clone()),
        None => internal(e),
    }
}

/// `POST /runner/v1/conversations/{id}/journal`: a step the holder ran,
/// under its fence. `written`, or `existing` with the entry recorded first
/// (the result to use); 409 where the fence is not the holder's any more.
pub async fn record_conversation_step(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<StepReport>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let holder = match held_by_caller(&state, &runner, &id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    match db::record_step(&state.write_pool, &id, &holder, body.fence, &body.step).await {
        Ok(Recorded::Written { seq }) => Json(StepRecorded {
            recorded: "written".into(),
            seq,
            entry: None,
        })
        .into_response(),
        Ok(Recorded::Existing(entry)) => Json(StepRecorded {
            recorded: "existing".into(),
            seq: entry.seq,
            entry: Some(entry),
        })
        .into_response(),
        Ok(Recorded::Stale) => stale_activation(),
        Err(e) => from_conversation_error(e),
    }
}

/// `POST /runner/v1/conversations/{id}/complete`: how far the activation got,
/// and the claim let go. 409 where the fence is not the holder's any more.
pub async fn complete_conversation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ActivationEnd>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let holder = match held_by_caller(&state, &runner, &id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    match db::complete_activation(&state.write_pool, &id, &holder, body.fence, &body.completion).await {
        Ok(Ended::Done) => Json(json!({ "completed": true })).into_response(),
        Ok(Ended::Stale) => stale_activation(),
        Err(e) => from_conversation_error(e),
    }
}

/// `POST /runner/v1/conversations/{id}/release`: the claim let go, nothing
/// consumed, for the next claim to take as it was.
pub async fn release_conversation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ActivationRelease>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let holder = match held_by_caller(&state, &runner, &id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    match db::release_activation(&state.write_pool, &id, &holder, body.fence).await {
        Ok(true) => Json(json!({ "released": true })).into_response(),
        Ok(false) => stale_activation(),
        Err(e) => internal(e),
    }
}

/// `POST /runner/v1/conversations/{id}/runs`: the holder's handler starts a
/// run for one of its steps (`ctx.workflow`, `ctx.task`;
/// `dagron_core::agent`). 201 with the run made, or 200 with the one the step
/// started before: one run per step key. Its end comes back to the
/// conversation as a `run.ended` event.
///
/// 409 where the claim or the fence is not the caller's, and for nothing
/// else; 403 where the agent is not registered (registering it is the
/// grant); 400 for a request with neither or both of `workflow` and `yaml`;
/// a stored workflow that is not there or not runnable, 404 or 422. The run
/// is made by the gateway's own writer, so a spec it refuses is refused here
/// with its reason, and 429 where the installation is at its cap.
///
/// A stored workflow's run is the installation's own. A spec of the
/// handler's own is the agent's (`trust: agent`), and runs confined
/// (`dagron_core::confine`).
pub async fn start_conversation_run(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<ConversationRun>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let holder = match held_by_caller(&state, &runner, &id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    let turn = body.step_key.split('.').next().and_then(|t| t.parse::<i64>().ok()).unwrap_or(-1);
    if let Err(e) = dagron_core::conversation::check_step_key(&body.step_key, turn) {
        return from_conversation_error(e);
    }
    match db::holds_activation(&state.write_pool, &id, &holder, body.fence).await {
        Ok(true) => {}
        Ok(false) => return stale_activation(),
        Err(e) => return internal(e),
    }
    let conversation = match db::get_conversation(&state.write_pool, &id).await {
        Ok(Some(c)) => c,
        Ok(None) => return stale_activation(),
        Err(e) => return internal(e),
    };
    match db::get_agent(&state.write_pool, &conversation.agent).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return problem(
                StatusCode::FORBIDDEN,
                "Agent not registered",
                format!(
                    "agent {name} is not registered, so its conversations start no runs: \
                     an admin registers it (PUT /api/agents/{name})",
                    name = conversation.agent
                ),
            )
        }
        Err(e) => return internal(e),
    }
    // Asked again (a worker that died between the run and its journal
    // write): the step's run, as it was.
    match db::conversation_step_run(&state.write_pool, &id, &body.step_key).await {
        Ok(Some(run_id)) => return Json(ConversationRunStarted { run_id, created: false }).into_response(),
        Ok(None) => {}
        Err(e) => return internal(e),
    }
    let (yaml, own) = match (&body.workflow, &body.yaml) {
        (Some(name), None) => match stored_workflow(&state, name).await {
            Ok(yaml) => (yaml, false),
            Err(r) => return r,
        },
        (None, Some(yaml)) => (yaml.clone(), true),
        _ => return bad_request("name a stored `workflow`, or give a spec of the step's own as `yaml`: one of the two"),
    };
    if let Err((status, why)) = crate::routes::control::parse_and_validate(&yaml) {
        let status = if status == StatusCode::CONFLICT { StatusCode::UNPROCESSABLE_ENTITY } else { status };
        return problem(status, "Spec refused", why);
    }
    let principal = dagron_core::agent::principal(&conversation.agent);
    let trigger = dagron_core::models::RunTrigger {
        kind: dagron_core::models::trigger_kind::CONVERSATION.to_string(),
        principal: principal.clone(),
        actor: conversation.created_by.clone(),
        trust: own.then(|| dagron_core::envpolicy::AGENT.to_string()),
        source: Some(dagron_core::agent::run_source(&id, &body.step_key)),
        ..Default::default()
    };
    let made = crate::routes::control::submit_yaml_recorded(
        &state,
        &yaml,
        &yaml,
        &body.parameters,
        Some(&principal),
        &trigger,
    )
    .await;
    match made {
        Ok(run_id) => (StatusCode::CREATED, Json(ConversationRunStarted { run_id, created: true })).into_response(),
        // Refused, or beaten to the step's run by a submit of the same step
        // (the unique index on its source): the step's run, if there is one.
        Err((status, why)) => match db::conversation_step_run(&state.write_pool, &id, &body.step_key).await {
            Ok(Some(run_id)) => Json(ConversationRunStarted { run_id, created: false }).into_response(),
            // 409 is this protocol's "the claim is lost": a refusal is not.
            Ok(None) if status == StatusCode::CONFLICT => problem(StatusCode::UNPROCESSABLE_ENTITY, "Run refused", why),
            Ok(None) => problem(status, "Run refused", why),
            Err(e) => internal(e),
        },
    }
}

/// The holder of conversation `id` under `fence`, for a step of `step_key`:
/// the claim checked as every runner write is. 409 where it is not the
/// caller's.
async fn step_holder(state: &AppState, headers: &HeaderMap, id: &str, fence: i64, step_key: &str) -> Result<(), Response> {
    let runner = caller(headers, state).await?;
    let holder = held_by_caller(state, &runner, id).await?;
    let turn = step_key.split('.').next().and_then(|t| t.parse::<i64>().ok()).unwrap_or(-1);
    dagron_core::conversation::check_step_key(step_key, turn).map_err(from_conversation_error)?;
    match db::holds_activation(&state.write_pool, id, &holder, fence).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(stale_activation()),
        Err(e) => Err(internal(e)),
    }
}

/// `POST /runner/v1/conversations/{id}/tokens/reserve`: a step asks tokens of
/// its conversation's budget before it spends them, once per step key. A
/// refusal is a 200 with `refused` and its reason: the handler hands it to
/// the model. A build that meters no tokens answers `metered: false`.
pub async fn reserve_conversation_tokens(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<TokensReserve>,
) -> Response {
    if let Err(r) = step_holder(&state, &headers, &id, body.fence, &body.step_key).await {
        return r;
    }
    #[cfg(feature = "enterprise")]
    {
        match dagron_core::tokens::reserve_for_step(&state.write_pool, &id, &body.step_key, body.tokens).await {
            Ok(Ok(())) => Json(TokensReserved { metered: true, refused: None }).into_response(),
            Ok(Err(no)) => Json(TokensReserved {
                metered: true,
                refused: Some(proto::TokensRefused {
                    budget: no.budget,
                    spent: no.spent,
                    reserved: no.reserved,
                    asked: no.asked,
                    reason: no.reason,
                }),
            })
            .into_response(),
            Err(e) => internal(e),
        }
    }
    #[cfg(not(feature = "enterprise"))]
    {
        let _ = body.tokens;
        Json(TokensReserved::default()).into_response()
    }
}

/// `POST /runner/v1/conversations/{id}/tokens/settle`: what a step spent, its
/// reservation given back as that, once: `{settled}`, false where it held
/// none (settled before, or a build that meters no tokens).
pub async fn settle_conversation_tokens(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<TokensSettle>,
) -> Response {
    if let Err(r) = step_holder(&state, &headers, &id, body.fence, &body.step_key).await {
        return r;
    }
    #[cfg(feature = "enterprise")]
    {
        match dagron_core::tokens::settle_step(&state.write_pool, &id, &body.step_key, body.spent).await {
            Ok(settled) => Json(json!({ "settled": settled })).into_response(),
            Err(e) => internal(e),
        }
    }
    #[cfg(not(feature = "enterprise"))]
    {
        let _ = body.spent;
        Json(json!({ "settled": false })).into_response()
    }
}

/// A stored workflow's spec, where it may be run now: named by its name
/// (unique) or its id. 404 where there is none, 422 where it is paused or
/// retired: not 409, which on this protocol says the claim is lost.
async fn stored_workflow(state: &AppState, name: &str) -> Result<String, Response> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT spec, state FROM workflows WHERE name = $1 OR id = $1 ORDER BY name = $1 DESC LIMIT 1",
    )
    .bind(name)
    .fetch_optional(&state.read_pool)
    .await
    .map_err(internal)?;
    match row {
        None => Err(problem(StatusCode::NOT_FOUND, "Not found", format!("no workflow {name}"))),
        Some((_, wf_state)) if !crate::routes::lifecycle::is_runnable(&wf_state) => Err(problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Not runnable",
            format!("workflow {name} is {wf_state}: it runs once it is set active"),
        )),
        Some((spec, _)) => Ok(spec),
    }
}

/// `DELETE /runner/v1/sessions/{id}`: the session drains. It takes no
/// more tasks; what it runs runs on, and the session ends once it holds
/// nothing. `200 {"ended": true}` where it holds nothing now, `202` with how
/// many it still runs otherwise: the runner says so again once they are over.
pub async fn close_session(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let now = chrono::Utc::now().to_rfc3339();
    let holder: Option<String> = match sqlx::query_scalar(
        "UPDATE runner_sessions SET draining_at = COALESCE(draining_at, $3)
         WHERE id = $1 AND runner_id = $2
         RETURNING holder",
    )
    .bind(&id)
    .bind(&runner.id)
    .bind(&now)
    .fetch_optional(&state.write_pool)
    .await
    {
        Ok(h) => h,
        Err(e) => return internal(e),
    };
    let Some(holder) = holder else {
        // Gone already: nothing is left to drain.
        return Json(json!({ "ended": true })).into_response();
    };
    let running = match db::session_running(&state.write_pool, &id, &holder).await {
        Ok(n) => n,
        Err(e) => return internal(e),
    };
    if running > 0 {
        return (
            StatusCode::ACCEPTED,
            Json(json!({ "draining": true, "running": running })),
        )
            .into_response();
    }
    let ended = sqlx::query(
        "DELETE FROM runner_sessions AS s WHERE s.id = $1 AND s.runner_id = $2
           AND NOT EXISTS (
               SELECT 1 FROM task_runs t
               WHERE t.session_id = s.id AND t.status = 'running' AND t.claimed_by = s.holder
           )",
    )
    .bind(&id)
    .bind(&runner.id)
    .execute(&state.write_pool)
    .await;
    match ended {
        Ok(r) if r.rows_affected() > 0 => {
            tracing::info!(session_id = %id, "a runner's session ended");
            Json(json!({ "ended": true })).into_response()
        }
        // A task came to be held in between: it drains.
        Ok(_) => (StatusCode::ACCEPTED, Json(json!({ "draining": true }))).into_response(),
        Err(e) => internal(e),
    }
}

/// `POST /runner/v1/tasks/{id}/logs/{seq}`: what a task wrote since its last
/// segment, kept as its live log. Segment 0, and a `reset` one (a seal),
/// replace the attempt's log. A segment written already, sent again with its
/// answer lost or held up past a later one, is answered as the first was and
/// not written twice ([`db::append_session_log`]). Kept up to twice the cap
/// and a MiB ([`dagron_core::runner::session_log_most`]): a log past its cap
/// is its beginning, of the cap, and its end, of at most the cap, whatever
/// the runner's host keeps of it.
///
/// Taken from a session whose lease has lapsed, as its result is, while the
/// task is still held under its claim and that fence: a runner says a task's
/// result only once its log is in, and its log should not be lost for the
/// lease alone. 422 for text Postgres will not store, a NUL in it, say: sent
/// again it is refused again, so the runner gives the log up and says the
/// result without the rest.
pub async fn logs(
    State(state): State<AppState>,
    Path((task_id, seq)): Path<(String, u64)>,
    headers: HeaderMap,
    Json(body): Json<LogSegment>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let holder = match holder_of(&state, &runner, &body.session_id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    match db::append_session_log(
        &state.write_pool,
        &task_id,
        &holder,
        body.fence,
        seq,
        body.reset,
        &body.text,
        dagron_core::runner::session_log_most(settings().log_cap),
    )
    .await
    {
        Ok(db::SessionLogKept::Appended(run_id)) => {
            let _ = db::notify_runs(&state.write_pool, &[run_id]).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(db::SessionLogKept::Duplicate) => StatusCode::NO_CONTENT.into_response(),
        Ok(db::SessionLogKept::NotKept) => problem(
            StatusCode::CONFLICT,
            "Not kept",
            "the task is not this session's under that fence, or its log is past what dagron-api \
             keeps of one (twice DAGRON_LOG_TASK_CAP_BYTES and 1 MiB)",
        ),
        Err(e) if is_data_exception(&e) => {
            tracing::warn!(task_id = %task_id, seq, error = %e, "a runner sent a log segment Postgres will not store");
            problem(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Not storable",
                "the segment's text is not one Postgres stores (a NUL in it, say): it is refused \
                 again if sent again",
            )
        }
        Err(e) => internal(e),
    }
}

/// `POST /runner/v1/tasks/{id}/result`: how a task came out, kept for an
/// engine to apply. 409 where the session's claim on it, under that fence, is
/// gone: the word changes nothing, and the runner is done with the task.
/// Taken from a session whose lease has lapsed while the task is still held
/// under its claim, as its log is ([`logs`]).
pub async fn result(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Report>,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    // A session that has expired may still say how a task came out, while the
    // task is still held under its claim.
    let holder = match holder_of(&state, &runner, &body.session_id).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    let output = tail(&body.output, settings().log_cap);
    match db::record_runner_result(
        &state.write_pool,
        &task_id,
        &holder,
        body.fence,
        body.outcome,
        body.exit_code,
        output,
        body.retryable,
        body.unconfirmed_end(),
    )
    .await
    {
        Ok(db::RunnerResultRecorded::Recorded(_)) => {
            if body.outcome != Outcome::Succeeded {
                tracing::info!(task_id = %task_id, outcome = body.outcome.as_str(), exit_code = ?body.exit_code, retryable = body.retryable, "a runner said how a task came out");
            }
            Json(json!({ "recorded": true })).into_response()
        }
        Ok(db::RunnerResultRecorded::Duplicate) => {
            Json(json!({ "recorded": true, "duplicate": true })).into_response()
        }
        Ok(db::RunnerResultRecorded::Stale) => problem(
            StatusCode::CONFLICT,
            "Stale fence",
            "the task is not this session's under that fence any more: the result changes nothing",
        ),
        Err(e) => internal(e),
    }
}

/// The end of `text`, at most `cap` bytes of it, cut on a character.
fn tail(text: &str, cap: usize) -> &str {
    if text.len() <= cap {
        return text;
    }
    let mut start = text.len() - cap;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

#[derive(Debug, Deserialize)]
pub struct QueueParams {
    /// Comma-separated. Unset: every label the runner serves.
    pub labels: Option<String>,
}

/// `GET /runner/v1/queue?labels=a,b`: the work there is for some of the
/// labels the runner serves, for whatever sizes the runners that serve them:
/// an autoscaler that is itself a runner.
pub async fn queue(
    State(state): State<AppState>,
    Query(params): Query<QueueParams>,
    headers: HeaderMap,
) -> Response {
    let runner = match caller(&headers, &state).await {
        Ok(r) => r,
        Err(r) => return r,
    };
    let asked: Vec<String> = params
        .labels
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    let labels = match valid_labels(&asked, &runner.labels) {
        Ok(labels) => labels,
        Err(e) => return bad_request(e),
    };
    // What a scaler asks for is served while it asks: a pool scaled to zero
    // boots its runners with no session yet, and its classes must not be
    // failed as unserved (`DAGRON_UNSERVED_SECS`). Only after the runner's
    // credential is accepted, and only labels it is registered for. Best
    // effort: a stamp that fails does not keep the scaler from its answer.
    if let Err(e) = db::stamp_class_asks(&state.write_pool, &labels).await {
        tracing::warn!(error = %e, "could not record the classes asked for (runner_class_asks)");
    }
    match db::runner_queue(&state.read_pool, &labels).await {
        Ok(labels) => Json(proto::Queue { labels }).into_response(),
        Err(e) => internal(e),
    }
}

/// Anything else under `/runner/v1`: a 404 problem, never the console.
pub async fn not_found() -> Response {
    problem(
        StatusCode::NOT_FOUND,
        "Not found",
        "no such runner protocol route",
    )
}

// Against a Postgres database; one node's are in `one_node_tests`.
#[cfg(all(test, feature = "postgres"))]
mod tests;
