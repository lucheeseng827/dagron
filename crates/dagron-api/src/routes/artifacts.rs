//! Programmatic artifact store API (the live G-C2 path): PUT/GET/exists artifacts
//! by `(run_id, task, name)`, plus the two admin sweeps (key rotation, tier sync).
//! What is put is recorded in an index, which is what lists, deletes and
//! expires it, and which says where bytes may go straight to the store: see
//! `artifact_index`.
//!
//! Bytes are **envelope-encrypted at rest** when a KEK provider is configured —
//! transparently, via `dagron_artifact::store_from_env` (see `AppState`). This is
//! the sealed checkpoint/output channel a confidential task uses to persist state
//! the operator cannot read. Disabled (503) when `DAGRON_ARTIFACT_DIR` is unset.
//!
//! With `DAGRON_ARTIFACT_TIER=1` the store is tiered: writes land on the local
//! tier and move to `DAGRON_ARTIFACT_URL` under the daily uplink budget when the
//! store is drained — periodically from `main.rs` (`DAGRON_ARTIFACT_SYNC_SECS`)
//! or on demand through `POST /api/artifacts/sync`. Reads fall back to the remote
//! tier; a key missing from both is still a `404` (the tier preserves the local
//! `NotFound`).

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::TryStreamExt;
use serde_json::json;
use tokio_util::io::{ReaderStream, StreamReader};

use dagron_artifact::{ArtifactKey, ArtifactStore};

use crate::auth::AuthUser;
use crate::routes::artifact_index::{self, Keep, Measured};
use crate::state::AppState;

/// The configured store, or a 503 when artifacts are off.
fn store(state: &AppState) -> Result<&dyn ArtifactStore, (StatusCode, String)> {
    state.artifact_store.as_deref().ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "artifact store not configured (set DAGRON_ARTIFACT_DIR)".to_string(),
    ))
}

/// Log the real store error server-side and return a generic 500 — store errors
/// can carry filesystem paths / internals that must not reach the client.
fn internal(what: &str, e: impl std::fmt::Display) -> (StatusCode, String) {
    tracing::error!(error = %e, "{what}");
    (StatusCode::INTERNAL_SERVER_ERROR, "internal error".to_string())
}

/// True when a store error is an underlying filesystem "not found" (→ 404, not
/// 500) — works through the `EncryptedStore` and `TieredStore` decorators since
/// both propagate the (local) inner error unchanged; the tier returns exactly the
/// local `io::Error` when the remote tier misses too.
fn is_not_found(e: &anyhow::Error) -> bool {
    e.downcast_ref::<std::io::Error>()
        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
}

/// Why a digest could not be taken.
pub(crate) enum DigestError {
    /// No artifact store is configured (`DAGRON_ARTIFACT_DIR` unset).
    NoStore,
    Failed,
}

/// Hex sha256 of the (decrypted) bytes stored under `key`, streamed in constant
/// memory. `Ok(None)` when the artifact does not exist.
pub(crate) async fn artifact_sha256(
    state: &AppState,
    key: &ArtifactKey,
) -> Result<Option<String>, DigestError> {
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;

    let s = state.artifact_store.as_deref().ok_or(DigestError::NoStore)?;
    let mut reader = match s.get_stream(key).await {
        Ok(r) => r,
        Err(e) if is_not_found(&e) => return Ok(None),
        Err(e) => {
            tracing::error!(error = %e, "artifact digest: open failed");
            return Err(DigestError::Failed);
        }
    };
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]),
            Err(e) => {
                tracing::error!(error = %e, "artifact digest: read failed");
                return Err(DigestError::Failed);
            }
        }
    }
    Ok(Some(format!("{:x}", hasher.finalize())))
}

/// Refuse a person's (or a token's) write to the artifacts of a run
/// compiled from an action workflow (`dagron_core::action::is_reserved`
/// names it): `PUT`, `DELETE`, and a direct upload begun or completed. Such
/// a run's artifacts are its own tasks' to write, each under its own name
/// (`/task/v1/artifacts`), and dagron-api's own (an approval's digests):
/// the plan an intent is decided and approved on is the plan its task
/// wrote, and no one may put another in its place. `403`, before anything is
/// touched. A run that is not there is let through, as before: the write
/// answers for itself.
pub(crate) async fn refuse_action_run_write(
    state: &AppState,
    run_id: &str,
) -> Result<(), (StatusCode, String)> {
    if is_compiled_action_run(state, run_id).await? {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "run '{run_id}' is a run compiled from an action workflow: its artifacts are \
                 written by its own tasks alone"
            ),
        ));
    }
    Ok(())
}

/// `404` for a run that is not there: an artifact is written (`PUT`, a
/// direct upload begun or completed) to a run there is, asked before a byte
/// of the body is read or anything is written. So a request about a run its
/// caller may not read, which the read scope asks of a stand-in that names
/// no run (`crate::readscope`), writes nothing.
pub(crate) async fn refuse_unknown_run(
    state: &AppState,
    run_id: &str,
) -> Result<(), (StatusCode, String)> {
    let there: Option<i64> =
        sqlx::query_scalar("SELECT CAST(1 AS BIGINT) FROM workflow_runs WHERE id = $1")
            .bind(run_id)
            .fetch_optional(&state.write_pool)
            .await
            .map_err(|e| internal("a run could not be read", e))?;
    if there.is_none() {
        return Err((StatusCode::NOT_FOUND, format!("run '{run_id}' not found")));
    }
    Ok(())
}

/// Whether run `run_id` is a run compiled from an action workflow (its
/// workflow's name is `action-plan` or `action-apply`); `false` for a run
/// that is not there. Read from the database written to, so a run just
/// made is seen, and kept ([`CompiledRuns`]) once read: what the artifact
/// writes and the person routes that would run one again
/// (`routes::control`'s rerun, retry and clear) ask.
///
/// Postgres's alone: this module is compiled only with the `postgres`
/// feature (`routes/mod.rs`), so a SQLite build neither serves these
/// artifact routes nor asks this; `routes::control::refuse_action_run_again`,
/// which a SQLite build compiles, answers "not an action run" there without
/// a read.
pub(crate) async fn is_compiled_action_run(
    state: &AppState,
    run_id: &str,
) -> Result<bool, (StatusCode, String)> {
    Ok(match compiled_runs().get(run_id) {
        Some(reserved) => reserved,
        None => {
            // From the database written to: the gate must see a run just
            // made.
            let name: Option<String> = sqlx::query_scalar(
                "SELECT d.name FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
                  WHERE r.id = $1",
            )
            .bind(run_id)
            .fetch_optional(&state.write_pool)
            .await
            .map_err(|e| internal("a run's workflow could not be read", e))?;
            // A run's definition never changes, so what one is is kept;
            // a run not there (yet) is not, and is asked again.
            match name {
                Some(name) => {
                    let reserved = dagron_core::action::is_reserved(&name);
                    compiled_runs().put(run_id, reserved);
                    reserved
                }
                None => false,
            }
        }
    })
}

/// How many runs [`CompiledRuns`] keeps the answer for.
const COMPILED_RUNS_KEPT: usize = 4096;

/// Whether each run is a compiled action run, as the database answered it
/// ([`refuse_action_run_write`]): a run's definition never changes, so an
/// answer stays true for the run's life. At most [`COMPILED_RUNS_KEPT`],
/// the oldest let go first. Per process.
#[derive(Default)]
struct CompiledRuns {
    kept: std::collections::HashMap<String, bool>,
    order: std::collections::VecDeque<String>,
}

/// The one [`CompiledRuns`] of this process, behind its lock.
fn compiled_runs() -> &'static CompiledRunsLock {
    static RUNS: std::sync::OnceLock<CompiledRunsLock> = std::sync::OnceLock::new();
    RUNS.get_or_init(CompiledRunsLock::default)
}

#[derive(Default)]
struct CompiledRunsLock(std::sync::Mutex<CompiledRuns>);

impl CompiledRunsLock {
    // A poisoned lock is taken all the same: what it guards is a cache of
    // answers that never change, whole after every insert, so a panic
    // elsewhere must not turn the cache off for good.
    fn get(&self, run_id: &str) -> Option<bool> {
        let runs = self.0.lock().unwrap_or_else(|e| e.into_inner());
        runs.kept.get(run_id).copied()
    }

    fn put(&self, run_id: &str, reserved: bool) {
        let mut runs = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if runs.kept.insert(run_id.to_string(), reserved).is_none() {
            runs.order.push_back(run_id.to_string());
            while runs.order.len() > COMPILED_RUNS_KEPT {
                if let Some(oldest) = runs.order.pop_front() {
                    runs.kept.remove(&oldest);
                }
            }
        }
    }
}

/// What the artifact index recorded of `key`: `None` where it has no row,
/// `Some(None)` where the row has no digest (an upload begun, not yet
/// recorded), `Some(Some(sha256))` once recorded.
pub(crate) async fn indexed_sha256(
    state: &AppState,
    key: &ArtifactKey,
) -> Result<Option<Option<String>>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT sha256 FROM artifacts WHERE run_id = $1 AND task_name = $2 AND name = $3",
    )
    .bind(&key.run_id)
    .bind(&key.task)
    .bind(&key.name)
    .fetch_optional(&state.write_pool)
    .await
}

/// Why an artifact's bytes could not be read whole ([`read_capped`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadError {
    /// No artifact store is configured (`DAGRON_ARTIFACT_DIR` unset).
    NoStore,
    /// It is past the bytes the reader takes.
    TooLarge,
    /// The store could not be read (logged).
    Failed,
}

/// The (decrypted) bytes stored under `key`, read whole up to `cap`; past
/// it, [`ReadError::TooLarge`], having read no more than one byte past it.
/// `Ok(None)` where there is no such artifact.
pub(crate) async fn read_capped(
    state: &AppState,
    key: &ArtifactKey,
    cap: usize,
) -> Result<Option<Vec<u8>>, ReadError> {
    use tokio::io::AsyncReadExt;

    let s = state.artifact_store.as_deref().ok_or(ReadError::NoStore)?;
    let reader = match s.get_stream(key).await {
        Ok(r) => r,
        Err(e) if is_not_found(&e) => return Ok(None),
        Err(e) => {
            tracing::error!(error = %e, "artifact read: open failed");
            return Err(ReadError::Failed);
        }
    };
    let mut bytes = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    if let Err(e) = reader.take(limit).read_to_end(&mut bytes).await {
        tracing::error!(error = %e, "artifact read: read failed");
        return Err(ReadError::Failed);
    }
    if bytes.len() > cap {
        return Err(ReadError::TooLarge);
    }
    Ok(Some(bytes))
}

/// `PUT /api/runs/{run_id}/artifacts/{task}/{name}` — store the request body under
/// the key (encrypted at rest when a KEK provider is configured), and record it
/// in the artifact index: its size, its sha256 and when it expires
/// (`?retention_days=N`, no longer than `DAGRON_ARTIFACT_RETENTION_DAYS`).
pub async fn put_artifact(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((run_id, task, name)): Path<(String, String, String)>,
    Query(keep): Query<Keep>,
    body: Body,
) -> Result<(StatusCode, String), (StatusCode, String)> {
    // What is refused without a read is refused first: no store (503); a
    // body past its limit, by the route's layer before this runs.
    store(&state)?;
    refuse_unknown_run(&state, &run_id).await?;
    refuse_action_run_write(&state, &run_id).await?;
    put_body(
        &state,
        ArtifactKey::new(run_id, task, name),
        keep.retention_days,
        body,
    )
    .await
}

/// Write `body` under `key`, recorded in the index, kept `retention_days`
/// (the default where `None`): what a `PUT` of an artifact is, through either
/// door, a person's or a task's ([`crate::routes::task_artifacts`]).
pub(crate) async fn put_body(
    state: &AppState,
    key: ArtifactKey,
    retention_days: Option<u32>,
    body: Body,
) -> Result<(StatusCode, String), (StatusCode, String)> {
    let s = store(state)?;
    let now = chrono::Utc::now();
    let expires = artifact_index::expires_at(&state.artifacts, retention_days, now)?;
    // Said before a byte is written: the row loses its expiry, so the sweep
    // cannot delete under this upload, and its size and digest, which were of
    // the bytes this replaces.
    artifact_index::begin(&state.write_pool, &key, now, &state.artifacts)
        .await
        .map_err(|e| internal("artifact index: begin failed", e))?;
    // Stream the request body straight into the store (encrypted per-chunk when a
    // KEK provider is configured) — the artifact is never fully buffered in memory.
    // The body size is still bounded by the route's RequestBodyLimitLayer.
    let reader = StreamReader::new(body.into_data_stream().map_err(std::io::Error::other));
    // Counted and hashed as they pass: a store that seals what it is given
    // could not say afterwards what that was.
    let (reader, tally) = Measured::new(reader);
    let loc = s
        .put_stream(&key, Box::new(reader))
        .await
        .map_err(|e| internal("artifact put failed", e))?;
    let (size, sha256) = tally.read();
    artifact_index::record(&state.write_pool, &key, size, Some(&sha256), expires.as_deref(), now)
        .await
        .map_err(|e| internal("artifact index: record failed", e))?;
    Ok((StatusCode::CREATED, loc))
}

/// `GET /api/runs/{run_id}/artifacts/{task}/{name}` — stream the (decrypted) bytes.
///
/// The response body streams straight from the store's decrypting reader, so a
/// large streamed artifact never fully buffers server-side. A missing artifact is
/// a clean 404 (detected before any bytes are sent); any other error before the
/// first byte is a logged, generic 500. A decryption/IO error *mid-stream*
/// (tamper/truncation) aborts the connection rather than a clean status — a
/// necessary consequence of streaming.
pub async fn get_artifact(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((run_id, task, name)): Path<(String, String, String)>,
) -> Result<Response, (StatusCode, String)> {
    get_body(&state, ArtifactKey::new(run_id, task, name)).await
}

/// The bytes under `key`, streamed: what a `GET` of an artifact is, through
/// either door.
pub(crate) async fn get_body(
    state: &AppState,
    key: ArtifactKey,
) -> Result<Response, (StatusCode, String)> {
    let s = store(state)?;
    // Open the reader first (not exists()-then-open, which races): a missing
    // artifact is a clean 404, any other open error a logged 500.
    let reader = match s.get_stream(&key).await {
        Ok(r) => r,
        Err(e) if is_not_found(&e) => {
            return Err((StatusCode::NOT_FOUND, "artifact not found".to_string()))
        }
        Err(e) => return Err(internal("artifact get failed", e)),
    };
    let body = Body::from_stream(ReaderStream::new(reader));
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response())
}

/// `POST /api/artifacts/rotate` (admin) — re-key every stored artifact from the
/// previous KEK (`*_OLD` env) to the current one. Rewraps the per-object data key
/// only (no payload re-encryption). Returns `{ "rotated": N }`.
#[cfg(feature = "enterprise")]
pub async fn rotate_artifacts(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if !claims.groups.iter().any(|g| g == "admin") {
        return Err((StatusCode::FORBIDDEN, "admin group required".to_string()));
    }
    let s = store(&state)?;
    // Single-flight: refuse a second rotation while one is running — overlapping
    // sweeps widen the write-vs-rotate window and double the work.
    let _guard = state.rotation_lock.try_lock().map_err(|_| {
        (StatusCode::CONFLICT, "a key rotation is already in progress".to_string())
    })?;
    // Reuse the already-built store rather than re-resolving it (which would
    // reconstruct the KEK provider — a network round-trip for a KMS backend). Only
    // the retiring KEK is read here, from the `*_OLD` env vars.
    let old = dagron_crypto::old_provider_from_env()
        .map_err(|e| internal("resolving previous KEK (DAGRON_ENV_KEK_PROVIDER_OLD)", e))?
        .ok_or((
            StatusCode::BAD_REQUEST,
            "no previous KEK configured (set DAGRON_ENV_KEK_PROVIDER_OLD and its *_OLD vars)"
                .to_string(),
        ))?;
    let rotated = s
        .rotate_from(old.as_ref())
        .await
        .map_err(|e| internal("artifact key rotation failed", e))?;
    Ok(Json(json!({ "rotated": rotated })))
}

/// `GET /api/runs/{run_id}/artifacts/{task}/{name}/exists` — presence check.
pub async fn artifact_exists(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((run_id, task, name)): Path<(String, String, String)>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let s = store(&state)?;
    let key = ArtifactKey::new(run_id, task, name);
    let exists = s.exists(&key).await.map_err(|e| internal("artifact exists check failed", e))?;
    Ok(Json(json!({ "exists": exists })))
}

/// `POST /api/artifacts/sync` (admin) — drain the tiered store now: scan the
/// local tier for task-written files, then move pending artifacts to the remote
/// tier under today's uplink budget. The periodic loop in `main.rs`
/// (`DAGRON_ARTIFACT_SYNC_SECS`) is the default; this is the on-demand path for a
/// unit that just docked. Returns `{ "moved": N }` — uploads plus dedup aliases;
/// `{ "moved": 0 }` on a store that is not tiered (the trait default).
///
/// Shares `rotation_lock` with key rotation on purpose (single-flight across both
/// sweeps → `409`): a drain overlapping a re-key would upload objects still
/// wrapped under the retiring KEK. A remote-tier fault mid-drain is a logged
/// `500`; what already moved stays ledgered and the next drain resumes from
/// there — the tier is resume-safe, so retrying is always correct.
pub async fn sync_artifacts(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if !claims.groups.iter().any(|g| g == "admin") {
        return Err((StatusCode::FORBIDDEN, "admin group required".to_string()));
    }
    let s = store(&state)?;
    let _guard = state.rotation_lock.try_lock().map_err(|_| {
        (StatusCode::CONFLICT, "a store-wide sweep is already in progress".to_string())
    })?;
    let moved = s
        .sync()
        .await
        .map_err(|e| internal("artifact tier sync failed", e))?;
    tracing::info!(moved, "artifact tier sync (on demand)");
    Ok(Json(json!({ "moved": moved })))
}

#[cfg(test)]
mod compiled_runs_tests {
    use super::*;

    /// What is kept is the database's answer, at most so many, the oldest
    /// let go first; a second answer for one run does not count twice.
    #[test]
    fn a_run_s_answer_is_kept_and_the_oldest_let_go() {
        let runs = CompiledRunsLock::default();
        assert_eq!(runs.get("r0"), None);
        runs.put("r0", true);
        runs.put("r0", true);
        assert_eq!(runs.get("r0"), Some(true));
        for i in 1..=COMPILED_RUNS_KEPT {
            runs.put(&format!("r{i}"), false);
        }
        assert_eq!(runs.get("r0"), None, "the oldest is let go");
        assert_eq!(runs.get("r1"), Some(false));
        assert_eq!(runs.get(&format!("r{COMPILED_RUNS_KEPT}")), Some(false));
        assert_eq!(runs.0.lock().unwrap().kept.len(), COMPILED_RUNS_KEPT);
    }
}
