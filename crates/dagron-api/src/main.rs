//! dagron management API — read-mostly axum service over the dagron Postgres.
//!
//! Stateless and horizontally scalable: it reads the same database the
//! schedulers write, plus issues control mutations (cancel/retry/submit) and
//! bridges Postgres `LISTEN/NOTIFY` to browser SSE for live updates.
//!
//! Built with `sqlite` instead, it is one process beside
//! one engine on the same SQLite file: sign-in, users, tokens, workflows, runs
//! and their logs, and live updates by polling; the rest of `/api` answers 501
//! (`one_node_not_served`).
//!
//! Auth is self-contained: dagron-api owns login (`POST /api/login`) and both
//! signs and validates its own HS256 session JWT (`DAGRON_JWT_SECRET`) — no
//! external IdP.
//! The token is delivered to browsers as an HttpOnly `dagron_session` cookie;
//! non-browser clients may instead send it as `Authorization: Bearer <jwt>`.

// The one-node build compiles the helpers of routes it does not serve; the
// Postgres build serves them all, so its lint is the one that finds dead code.
#![cfg_attr(feature = "sqlite", allow(dead_code, unused_imports))]

mod auth;
// Settings governance (LOW_LATENCY §5): the knob registry, effective-config
// startup log, and the fleet-drift fingerprint (also surfaced by /api/health).
mod config;
// The one guard against a cross-site write with the session cookie.
mod csrf;
// The datastore: Postgres, or SQLite for one node.
mod db;
mod expand;
mod identity;
// `{{ }}` templating mirror for the submit path (core semantics, no core dep).
mod tmpl;
// Cloud archive URL → object_store dispatch (s3/gs/az) for /api/archive fetches.
#[cfg(feature = "archive-cloud")]
mod objstore;
mod oidc;
// The one-node (SQLite) build's HTTP surface, end to end.
#[cfg(all(test, feature = "sqlite"))]
mod one_node_tests;
// The live log relay, through its routes, on the one-node build.
#[cfg(all(test, feature = "sqlite"))]
mod relay_tests;
mod pwhash;
mod ratelimit;
mod readscope;
mod relay;
mod routes;
mod state;
mod state_plane;
mod stream;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::{
    routing::{any, get, post},
    Json, Router,
};
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::info;

use auth::AuthUser;
use state::{AppState, TaskEvent};

/// Serve the exported console, or nothing when it was not built in.
///
/// The console is a fully static site (`frontend/`, `output: "export"`): 47 of its
/// 65 sources are `"use client"`, it uses no server-only Next API, and every call
/// goes through `BASE = "/api"` — a *relative* path. Serving it from this process
/// makes that path same-origin for real, which removes the Next `rewrites()` proxy
/// entirely. That proxy is why live updates were broken: it buffers responses and
/// never flushes headers for an infinite `text/event-stream`, so `/api/events/stream`
/// hung and the console showed "Offline" against a healthy API.
///
/// Mounted as a FALLBACK, so it can never shadow an API route: axum tries every
/// `/api/...` route first and only unmatched paths reach the file server. A path
/// that is not a file falls through to `index.html`, because Next's client router
/// owns navigation once the app has booted (deep links, and the `?id=` detail
/// routes that replaced the old dynamic segments).
///
/// `DAGRON_CONSOLE_DIR` (default `/usr/share/dagron/console`) is where the image
/// puts it. When the directory is absent this is a 404-only service and the API
/// behaves exactly as it did before — a `cargo run` on a dev box does not need a
/// Node build to serve JSON.
fn console_router() -> ServeDir<ServeFile> {
    let dir = std::env::var("DAGRON_CONSOLE_DIR")
        .unwrap_or_else(|_| "/usr/share/dagron/console".to_string());
    let index = std::path::Path::new(&dir).join("index.html");
    if index.is_file() {
        info!(console_dir = %dir, "serving embedded console at /");
    } else {
        info!(console_dir = %dir, "no console build found; serving API only");
    }
    ServeDir::new(&dir).fallback(ServeFile::new(index))
}

/// Unmatched `/api/...` is an API error, not a console page.
///
/// The console is the router's fallback, and `ServeDir`'s own fallback serves
/// `index.html` — with a `200`, since `fallback` (unlike `not_found_service`)
/// leaves the status alone. So a mistyped or retired endpoint answered
/// `200 text/html`, and a client that asked for JSON got a web page to parse.
/// Claiming the namespace keeps that contained: axum matches a static segment
/// ahead of a catch-all, so every real `/api/...` route still wins, and only
/// what none of them matched arrives here.
async fn api_not_found() -> (axum::http::StatusCode, Json<serde_json::Value>) {
    (
        axum::http::StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "error": "not found" })),
    )
}

/// What a one-node (SQLite) build does not serve. It
/// serves sign-in, users, tokens, workflows, runs, their logs and live updates;
/// each family of routes below is the Postgres build's, and answers 501 here,
/// saying so, rather than a 404 that reads as no such route.
#[cfg(feature = "sqlite")]
fn one_node_not_served(app: Router<AppState>) -> Router<AppState> {
    const POSTGRES_ONLY: &[&str] = &[
        "/api/actions/{*rest}",
        "/api/search",
        "/api/outbox/{*rest}",
        "/api/settings/{*rest}",
        "/api/environments",
        "/api/environments/{*rest}",
        "/api/runs/{id}/graph",
        "/api/runs/{id}/triage",
        "/api/runs/{id}/archive",
        "/api/runs/{id}/workflow-artifacts",
        "/api/runs/{id}/workflow-artifacts/{*rest}",
        "/api/runs/{id}/artifacts",
        "/api/runs/{id}/artifacts/{*rest}",
        "/api/workflow-artifacts/{*rest}",
        "/api/archive/{*rest}",
        "/api/metrics",
        "/api/metrics/{*rest}",
        "/api/approvals",
        "/api/datasets",
        "/api/datasets/{*rest}",
        "/api/dead-letters",
        "/api/dead-letters/{*rest}",
        "/api/workflows/bundle",
        "/api/workflows/{id}/sync-to-git",
        "/api/badges/{*rest}",
        "/api/git-repos",
        "/api/git-repos/{*rest}",
        "/api/schedules",
        "/api/schedules/{*rest}",
        "/api/backfills",
        "/api/backfills/{*rest}",
        "/api/fleet",
        "/api/link",
        "/api/link/{*rest}",
        "/api/artifacts/{*rest}",
        "/api/audit",
        "/task/v1/{*rest}",
    ];
    POSTGRES_ONLY
        .iter()
        .fold(app, |app, path| app.route(path, any(not_served_on_one_node)))
}

#[cfg(feature = "sqlite")]
async fn not_served_on_one_node() -> (axum::http::StatusCode, Json<serde_json::Value>) {
    (
        axum::http::StatusCode::NOT_IMPLEMENTED,
        Json(serde_json::json!({
            "error": "not served by a one-node (SQLite) dagron-api: this route is its Postgres build's"
        })),
    )
}

/// Body cap for the core API surface (submit YAML and friends). Shared by the
/// blanket layer and by any router nested after it, which the layer cannot reach.
const CORE_BODY_LIMIT: usize = 1024 * 1024;

#[tokio::main]
async fn main() -> Result<()> {
    // `--version` first: for it nothing is read and nothing is started.
    if dagron_logging::version_requested("dagron-api") {
        return Ok(());
    }
    // Tunable, structured logging (RUST_LOG / LOG_LEVEL / LOG_FORMAT / …); see
    // the shared `dagron_logging` crate for the full env knob list.
    dagron_logging::init("api");
    // One effective-config record per boot: every explicitly-set knob
    // (secrets redacted) plus the fleet-drift fingerprint (LOW_LATENCY §5).
    config::log_effective();

    let database_url = std::env::var("DATABASE_URL")
        .context("DATABASE_URL must be set (a Postgres connection string, or the SQLite file of a one-node build)")?;
    // dagron-api signs and validates its own session JWT — no external IdP.
    // Require a present, non-empty secret of at least 32 bytes (256-bit) so HS256
    // session tokens can't be signed with a trivially brute-forceable key.
    let jwt_secret = std::env::var("DAGRON_JWT_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| s.len() >= 32)
        .context("DAGRON_JWT_SECRET must be set and at least 32 characters")?;
    // Session cookie is marked `Secure` (HTTPS-only) by default; set
    // DAGRON_COOKIE_SECURE=false for plain-HTTP local dev (e.g. podman compose).
    let cookie_secure = std::env::var("DAGRON_COOKIE_SECURE")
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"))
        .unwrap_or(true);
    // Where it listens: DAGRON_API_ADDR, or every interface at PORT. One that
    // does not parse stops the start here, before anything is opened.
    let api_addr = config::api_addr_var(std::env::var("DAGRON_API_ADDR"))?;
    let port = std::env::var("PORT").ok();
    let addr = config::listen_addr(api_addr.as_deref(), port.as_deref())?;
    if api_addr.is_some_and(|a| !a.trim().is_empty()) && port.is_some() {
        tracing::warn!(
            %addr,
            "PORT is set, and DAGRON_API_ADDR says where dagron-api listens: PORT is not read"
        );
    }

    // Programmatic artifact store (put/get by key), transparently envelope-
    // encrypted when a KEK provider is configured (a misconfigured provider
    // fails startup here rather than silently storing plaintext). Read before
    // the pool is opened: the action sweeper runs only where there is one,
    // and the pool is sized for the sweeper only where it runs.
    let artifact_store = dagron_artifact::store_from_env()
        .context("configuring the artifact store (DAGRON_ARTIFACT_DIR / KEK provider)")?;
    if artifact_store.is_some() {
        let encrypted = matches!(dagron_crypto::provider_from_env(), Ok(Some(_)));
        info!(encrypted, "artifact API enabled (PUT/GET /api/runs/*/artifacts/*)");
    }
    // The action sweeper's settings (`DAGRON_ACTIONS_SWEEP_SECS`,
    // `DAGRON_ACTIONS_PLAN_RETENTION_DAYS`): a setting that does not read
    // stops the start.
    #[cfg(feature = "postgres")]
    let sweep_settings = routes::actions::sweep::Settings::from_env()?;
    // One pool serves both read and write roles: the primary's. Its knobs,
    // and the SQLite build's single connection, are `db::connect`'s. Its
    // floor is raised for the sweeper only where the sweeper will run: an
    // interval above 0 and an artifact store.
    #[cfg(feature = "postgres")]
    let pool = db::connect(
        &database_url,
        sweep_settings.secs > 0 && artifact_store.is_some(),
    )
    .await?;
    #[cfg(not(feature = "postgres"))]
    let pool = db::connect(&database_url).await?;
    // History read from a read replica where `DATABASE_REPLICA_URL` names one
    // (SCALE_ROADMAP 1.2), chosen read by read (`AppState::reads`). Its lag is
    // sampled from now on.
    let reads = dagron_core::replica::from_env(pool.clone())?;
    reads.spawn_lag_check();
    // The limits over this replica's sessions: read now and every few
    // minutes after, answered by `GET /api/metrics`, and said where its pool
    // and LISTEN are past one, or half of one. Never a stop.
    #[cfg(feature = "postgres")]
    let db_connections = Arc::new(db::ConnectionGauge::default());
    #[cfg(feature = "postgres")]
    db::spawn_connection_check(pool.clone(), Arc::clone(&db_connections));

    // Broadcast channel for live task events; the listener that feeds it is added in 01-04.
    let (tx, _rx) = broadcast::channel::<TaskEvent>(1024);

    // Local identity: verify credentials against the local users table. An
    // alternate provider can swap an SSO backend in behind the same seam.
    let identity: Arc<dyn dagron_identity::IdentityProvider> =
        Arc::new(identity::LocalIdentityProvider::new(pool.clone()));

    // Where the engine keeps task logs: the same setting as its.
    let log_store = dagron_artifact::log_segments::from_env()
        .context("configuring the log store (DAGRON_LOG_STORE)")?
        .map(|(store, _)| Arc::new(store));
    if let Some(store) = &log_store {
        info!(store = ?store, "task logs are read from the log store");
    }
    // The live log relay's knobs: one that cannot be what it means stops the
    // start.
    let relay = Arc::new(relay::Relay::new(
        relay::Settings::from_env().map_err(|why| anyhow::anyhow!(why))?,
    ));
    // A knob of these that cannot be what it means stops the start: a
    // retention that was mistyped must not read as "keep everything".
    #[cfg(feature = "postgres")]
    let artifact_settings = routes::artifact_index::Settings::from_env()
        .map_err(|why| anyhow::anyhow!(why))
        .context("configuring the artifact routes")?;
    // How long an action's plan may be executed after it was proposed: read
    // and checked once, here, so that a mistyped one stops the start, and
    // kept in the state the proposals read.
    #[cfg(feature = "postgres")]
    let action_plan_ttl_secs = dagron_core::action_intent::plan_ttl_secs(
        auth::env_setting("DAGRON_ACTION_PLAN_TTL_SECS")?.as_deref(),
    )?;
    #[cfg(not(feature = "postgres"))]
    let action_plan_ttl_secs = dagron_core::action_intent::DEFAULT_PLAN_TTL_SECS;
    // Tiered store drain: move locally-captured artifacts to the remote tier
    // under the daily uplink budget. A no-op (`Ok(0)`) for every other store, so
    // the loop is harmless when tiering is off; `DAGRON_ARTIFACT_SYNC_SECS=0`
    // disables it outright (an operator may prefer `POST /api/artifacts/sync`).
    // Shared with the rotation and on-demand-sync routes: a drain that overlaps
    // a re-key would stream objects still wrapped under the retiring KEK, and
    // `LocalFsStore::put` truncates before it writes, so a reader can catch a
    // half-written blob mid-rotation. The periodic drain must take the same lock
    // the routes do, which means building it here rather than with `AppState`.
    let rotation_lock = Arc::new(tokio::sync::Mutex::new(()));
    if let Some(store) = artifact_store.clone() {
        let lock = Arc::clone(&rotation_lock);
        let secs: u64 = std::env::var("DAGRON_ARTIFACT_SYNC_SECS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(60);
        if secs > 0 {
            tokio::spawn(async move {
                let mut ticks = tokio::time::interval(std::time::Duration::from_secs(secs));
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticks.tick().await;
                    // Skip the tick rather than queue behind a sweep: the drain
                    // is periodic, so the next one is along shortly, and waiting
                    // would only pile ticks up behind a long rotation.
                    let Ok(_guard) = lock.try_lock() else {
                        info!("artifact tier sync skipped — a store-wide sweep holds the lock");
                        continue;
                    };
                    match store.sync().await {
                        Ok(0) => {}
                        Ok(moved) => info!(moved, "artifact tier sync"),
                        Err(e) => tracing::warn!(error = %e, "artifact tier sync failed"),
                    }
                }
            });
        }
    }

    // Task identity: the OIDC issuer, where DAGRON_OIDC_ISSUER is set.
    let oidc_issuer = oidc::Issuer::from_env()?.map(Arc::new);
    if let Some(issuer) = &oidc_issuer {
        info!(issuer = %issuer.issuer, token_secs = issuer.token_secs, "OIDC issuer enabled");
    }
    let oidc_path = oidc_issuer
        .as_ref()
        .map(|i| i.path.clone())
        .unwrap_or_default();
    let listener_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // The central audit sink, resolved now: one refused as configured (a
    // bearer to plain http off this machine, say) says so at the start.
    #[cfg(feature = "enterprise")]
    routes::audit::init_audit_sink();
    let state = AppState {
        token_cache: Default::default(),
        read_pool: pool.clone(),
        write_pool: pool.clone(),
        reads,
        tx: tx.clone(),
        jwt_secret,
        cookie_secure,
        identity,
        artifact_store,
        log_store,
        #[cfg(feature = "postgres")]
        artifacts: artifact_settings,
        rotation_lock: Arc::clone(&rotation_lock),
        login_limiter: Arc::new(ratelimit::RateLimiter::from_env()),
        listener_ready: Arc::clone(&listener_ready),
        oidc: oidc_issuer,
        relay: Arc::clone(&relay),
        // Off unless set: the engine's default of 64 runs is the engine's, and
        // a gateway that began refusing at it would refuse what it took before.
        inflight: dagron_core::inflight::Caps::from_lookup(|key| std::env::var(key).ok(), 0),
        // A malformed entry stops the start, as the engine's does.
        team_caps: Arc::new(dagron_core::inflight::TeamCaps::from_lookup(|key| {
            std::env::var(key).ok()
        })?),
        // Off unless set; a value that is not on or off stops the start.
        // Read on the Postgres build alone, which serves the action routes;
        // a one-node build neither reads nor needs them.
        #[cfg(feature = "postgres")]
        action_proposers: auth::ActionProposers::from_env()?,
        #[cfg(not(feature = "postgres"))]
        action_proposers: Default::default(),
        #[cfg(feature = "postgres")]
        action_limits: auth::ActionLimits::from_env()?,
        #[cfg(not(feature = "postgres"))]
        action_limits: Default::default(),
        action_plan_ttl_secs,
        #[cfg(feature = "postgres")]
        metrics_cache: Arc::new(routes::ops::metrics_cache_from_env()),
        #[cfg(feature = "postgres")]
        db_connections: Arc::clone(&db_connections),
    };

    // Bring the tables dagron-api owns into existence, tolerating a concurrent
    // migrator creating the same ones (see `ensure_schemas`).
    // On SQLite they are migrations of the engine's (dagron-core
    // migrations/069), which `db::connect` has applied.
    #[cfg(feature = "postgres")]
    ensure_schemas(&pool).await?;
    // The licence's cap on runs at once, held on one node as on Postgres:
    // the engine and dagron-api share the file, and
    // its table is the engine's enterprise migration, which `db::connect` has
    // applied. (On Postgres, `ensure_schemas` holds it.)
    #[cfg(all(feature = "enterprise", feature = "sqlite"))]
    routes::link::hold_licence_cap(&pool)
        .await
        .context("holding the licence's cap on concurrent runs")?;
    // Artifacts that have expired, and uploads that never finished, are
    // deleted on a timer (`DAGRON_ARTIFACT_SWEEP_SECS`): after the table is there.
    #[cfg(feature = "postgres")]
    routes::artifact_index::spawn_sweep(state.clone());
    // The action sweeper (`DAGRON_ACTIONS_SWEEP_SECS`): settles every
    // intent, moves an executed one on its apply run, and drops decided
    // plans past `DAGRON_ACTIONS_PLAN_RETENTION_DAYS`. A setting that does
    // not read stops the start.
    #[cfg(feature = "postgres")]
    routes::actions::sweep::spawn(state.clone(), sweep_settings);
    // Seed a first admin from env (idempotent) so the first login needs no manual
    // DB step. No-op when DAGRON_ADMIN_EMAIL / DAGRON_ADMIN_PASSWORD are unset.
    if let Err(e) = routes::login::bootstrap_admin(&pool).await {
        tracing::warn!(error = ?e, "admin bootstrap failed (continuing)");
    }

    // One shared listener fans task_events NOTIFY out to all SSE clients.
    stream::spawn_listener(pool, tx, listener_ready);

    let app = build_app(state, &oidc_path)?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding listener on {addr}"))?;
    info!(%addr, "dagron-api listening");
    // It expands workflows when they are saved and run, as the engine does.
    dagron_core::steps::log_default_images();
    // Rolling restarts drain: on SIGTERM/ctrl-c axum stops accepting and lets
    // in-flight requests finish instead of severing them mid-response
    // (LOW_LATENCY R-1). The drain is BOUNDED (DAGRON_SHUTDOWN_DRAIN_MS,
    // default 15 s): open SSE streams and long-polls never finish on their
    // own, so an unbounded graceful shutdown would hang every rollout until
    // the kubelet's SIGKILL — better to close the stragglers ourselves,
    // on our schedule, after the real requests have drained. Keep the knob
    // under the pod's terminationGracePeriodSeconds (default 30 s) so the
    // orderly path always wins over the SIGKILL.
    let drain_ms: u64 = env_parse("DAGRON_SHUTDOWN_DRAIN_MS", 15_000);
    let (drained_tx, drained_rx) = tokio::sync::oneshot::channel::<()>();
    // with_connect_info so the login limiter can key on the socket peer — the
    // one client identifier a caller cannot forge (see `ratelimit::client_key`).
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal().await;
        // Log streams end now, not at the drain's end: each client goes on
        // from its cursor, with another replica.
        relay.stop();
        let _ = drained_tx.send(());
    });
    let served = tokio::select! {
        res = server => res.context("serving"),
        _ = async {
            // Arms only once the signal has fired; dropping the server future
            // closes the connections the drain window could not flush.
            let _ = drained_rx.await;
            tokio::time::sleep(Duration::from_millis(drain_ms)).await;
        } => {
            tracing::warn!(
                drain_ms,
                "shutdown drain deadline reached — closing remaining connections \
                 (long-lived SSE/long-poll clients reconnect to the next replica)"
            );
            Ok(())
        }
    };
    // An `otel` build's exporter holds spans between exports, so without this
    // the last of them die with the process: the ones about the shutdown.
    // Nothing to do in any other build, or with no collector named.
    dagron_logging::shutdown();
    served
}

/// The whole HTTP surface over `state`: the API, the runner protocol, the
/// state plane and the console. `oidc_path` is where the OIDC issuer's
/// documents are served (`DAGRON_OIDC_ISSUER`'s path), or empty.
fn build_app(state: AppState, oidc_path: &str) -> Result<Router> {
    let app = Router::new()
        .route("/healthz", get(healthz))
        // The OIDC issuer: its two documents at its own path, and the
        // token a task asks for with its request credential. No session.
        .route(
            &format!("{oidc_path}/.well-known/openid-configuration"),
            get(oidc::discovery),
        )
        .route(&format!("{oidc_path}/.well-known/jwks"), get(oidc::jwks))
        .route("/oidc/token", get(oidc::token))
        // Readiness: unlike /healthz (static liveness), 200 here means the
        // pool answers within a bounded budget AND the SSE listener is
        // subscribed. Point the orchestrator's readinessProbe at this
        // (LOW_LATENCY R-1); keep /healthz for liveness.
        .route("/readyz", get(readyz))
        // Self-contained auth: login + logout (public) + user management (admin-only).
        .route("/api/logout", post(routes::login::logout))
        .route(
            "/api/users",
            get(routes::login::list_users).post(routes::login::create_user),
        )
        .route("/api/me", get(me))
        // Rich health (DB + scheduler leadership + attention counters) for the
        // sidebar widget; /healthz below stays the bare liveness probe.
        .route("/api/health", get(routes::health::health))
        .route("/api/runs", get(routes::runs::list_runs))
        .route("/api/runs/{id}", get(routes::runs::get_run))
        // Static, so it must be declared alongside `/api/runs/{id}` rather than
        // under it: axum matches a literal segment ahead of a parameter, and
        // run ids are uuids, so nothing can be shadowed by it. Covered by
        // `specs_route_is_not_shadowed_by_the_run_id_route` in `routes::runs`.
        .route("/api/runs/specs", get(routes::runs::get_run_specs))
        // The repositories runs came from, and one's refs with their latest
        // runs: what a console's repository pages are made of.
        .route("/api/runs/sources", get(routes::runs::list_sources))
        .route("/api/runs/refs", get(routes::runs::list_refs))
        .route("/api/runs/{id}/spec", get(routes::runs::get_run_spec))
        // A run's attestations (`dagron_crypto::attest`), checked where this
        // server is given the keys to trust; a key's whole chain, an admin's.
        .route("/api/runs/{id}/attestation", get(routes::attestations::run_attestation))
        .route("/api/attestations", get(routes::attestations::attestation_chain))
        .route("/api/runs/{id}/wait", get(routes::runs::wait_run))
        // Log views: the whole run's output as one filtered stream, and one
        // task's output (live-tailable) under the same filter grammar.
        .route("/api/runs/{id}/logs", get(routes::logs::get_run_logs))
        .route("/api/runs/{id}/tasks/{tid}/logs", get(routes::logs::get_task_logs))
        .route("/api/runs/{id}/tasks/{tid}/output", get(routes::logs::get_task_output))
        // Followed live, from a cursor: the run's, or one task's.
        .route("/api/runs/{id}/logs/stream", get(routes::logstream::run_log_stream))
        .route("/api/runs/{id}/tasks/{tid}/logs/stream", get(routes::logstream::task_log_stream))
        .route("/api/runs/{id}/tasks/{tid}/attempts", get(routes::logs::get_task_attempts))
        .route("/api/runs/{id}/stream", get(routes::stream::stream_run))
        // Account-wide activity stream: feeds the list pages' live-updates mode.
        .route("/api/events/stream", get(routes::stream::stream_events))
        .route("/api/runs", post(routes::control::submit_run))
        // A run of a repository's pipelines, by way of dagron-ci (DAGRON_CI_URL).
        .route("/api/ci/runs", post(routes::ci_runs::request_run))
        .route("/api/ci/pipelines", get(routes::ci_runs::pipelines))
        .route("/api/runs/{id}/cancel", post(routes::control::cancel_run))
        .route("/api/runs/{id}/rerun", post(routes::control::rerun_run))
        .route("/api/runs/{id}/resubmit", post(routes::control::resubmit_run))
        .route("/api/runs/{id}/tasks/{tid}/retry", post(routes::control::retry_task))
        .route("/api/runs/{id}/tasks/{tid}/clear", post(routes::control::clear_task))
        .route("/api/runs/{id}/tasks/{tid}/approve", post(routes::control::approve_task))
        .route("/api/runs/{id}/tasks/{tid}/reject", post(routes::control::reject_task))
        // Personal access tokens: long-lived credentials for CI and the SDKs,
        // so automation never has to store a password. Managing them requires a
        // password session (see auth::SessionAuth).
        .route(
            "/api/tokens",
            get(routes::tokens::list_tokens).post(routes::tokens::create_token),
        )
        .route("/api/tokens/{id}", axum::routing::delete(routes::tokens::revoke_token))
        // Conversations: one, its inbox and its journal (`dagron_core::conversation`).
        // A worker takes them on the runner protocol, not here.
        .route("/api/conversations", post(routes::conversations::create_conversation))
        .route("/api/conversations/{id}", get(routes::conversations::get_conversation))
        .route(
            "/api/conversations/{id}/events",
            get(routes::conversations::list_events).post(routes::conversations::append_event),
        )
        .route("/api/conversations/{id}/journal", get(routes::conversations::list_journal))
        .route("/api/conversations/{id}/close", post(routes::conversations::close_conversation))
        // The agents registry (`dagron_core::agent`): an admin's grant that
        // lets an agent's conversations start runs.
        .route("/api/agents", get(routes::agents::list_agents))
        .route(
            "/api/agents/{name}",
            get(routes::agents::get_agent)
                .put(routes::agents::put_agent)
                .delete(routes::agents::delete_agent),
        )
        // First-class workflows (named, reusable DAG definitions).
        .route(
            "/api/workflows",
            get(routes::workflows::list_workflows).post(routes::workflows::create_workflow),
        )
        .route(
            "/api/workflows/{id}",
            get(routes::workflows::get_workflow)
                .put(routes::workflows::update_workflow)
                .delete(routes::workflows::delete_workflow),
        )
        .route("/api/workflows/{id}/run", post(routes::workflows::run_workflow))
        // Lifecycle: version history, and a state that is not deletion. Pausing
        // leaves the workflow's schedules intact — that is the whole difference
        // from DELETE, which cascades them away.
        .route("/api/workflows/{id}/versions", get(routes::lifecycle::list_versions))
        .route("/api/workflows/{id}/state", post(routes::lifecycle::set_state))
        .route("/api/workflows/{id}/runs", get(routes::workflows::workflow_runs))
        // The steps dagron knows (`step: csv-clean`): their recipe schemas, and
        // a check of a `with:` by the step's own rules before it is saved.
        .route("/api/steps", get(routes::steps::list_steps))
        .route("/api/steps/check", post(routes::steps::check_step));

    // Everything else a Postgres build serves. A one-node (SQLite) build
    // answers 501 for it instead (`one_node_not_served`, below).
    #[cfg(feature = "postgres")]
    let app = app
        // Action intents (docs/AGENT-ACTUATOR.md §8.4): an action workflow
        // proposed, planned and decided. Only this build saves one. Every
        // answer is `Cache-Control: no-store` (an intent moves), set by the
        // outermost layer below (`no_store_on_actions`), so a refusal from a
        // layer (the body limit, the read-only guard) carries it too.
        .route(
            "/api/actions/{name}/propose",
            post(routes::actions::propose),
        )
        .route("/api/actions/intents", get(routes::actions::list_intents))
        .route(
            "/api/actions/intents/{id}/plan",
            get(routes::actions::get_intent_plan),
        )
        .route(
            "/api/actions/intents/{id}",
            get(routes::actions::get_intent),
        )
        .route(
            "/api/actions/intents/{id}/execute",
            post(routes::actions::execute),
        )
        .route(
            "/api/actions/intents/{id}/withdraw",
            post(routes::actions::withdraw),
        )
        // A4.3b: a rollback intent, and the quarantine.
        .route(
            "/api/actions/intents/{id}/rollback",
            post(routes::actions::recovery::rollback),
        )
        .route(
            "/api/actions/intents/{id}/confirm-stopped",
            post(routes::actions::recovery::confirm_stopped),
        )
        .route(
            "/api/actions/quarantine",
            get(routes::actions::recovery::list_quarantine),
        )
        .route(
            "/api/actions/quarantine/{target}/clear",
            post(routes::actions::recovery::clear_quarantine),
        )
        // Global search behind the ⌘K palette (capped, parameterized).
        .route("/api/search", get(routes::search::search))
        // The engine's outbox, handed to dagron-ci.
        .route("/api/outbox/ci/claim", post(routes::outbox::claim))
        .route("/api/outbox/ci/ack", post(routes::outbox::ack))
        // Instance-wide notification defaults (engine merges them per run).
        .route(
            "/api/settings/notifications",
            get(routes::settings::get_notifications).put(routes::settings::put_notifications),
        )
        .route(
            "/api/settings/notifications/test",
            post(routes::settings::test_notifications),
        )
        // Environments: named variable sets + write-only encrypted secrets.
        .route(
            "/api/environments",
            get(routes::environments::list).post(routes::environments::create),
        )
        .route(
            "/api/environments/{id}",
            axum::routing::put(routes::environments::update)
                .delete(routes::environments::delete),
        )
        .route(
            "/api/environments/{id}/policy",
            axum::routing::put(routes::environments::put_policy)
                .delete(routes::environments::delete_policy),
        )
        .route(
            "/api/environments/{id}/secrets/{name}",
            axum::routing::put(routes::environments::put_secret)
                .delete(routes::environments::delete_secret),
        )
        // A GitHub workflow's artifacts, which the engine's results service
        // keeps: listed, and each one's zip and signed provenance.
        .route(
            "/api/runs/{run_id}/workflow-artifacts",
            get(routes::workflow_artifacts::list),
        )
        .route(
            "/api/runs/{run_id}/workflow-artifacts/{name}",
            get(routes::workflow_artifacts::download),
        )
        .route(
            "/api/runs/{run_id}/workflow-artifacts/{name}/provenance",
            get(routes::workflow_artifacts::provenance),
        )
        .route(
            "/api/workflow-artifacts/{id}",
            get(routes::workflow_artifacts::by_number),
        )
        .route("/api/runs/{id}/graph", get(routes::graph::get_graph))
        // Failure triage: what a *human* decided about a failed run, which
        // `status` (what the engine did) cannot express.
        .route(
            "/api/runs/{id}/triage",
            post(routes::triage::set_triage).delete(routes::triage::clear_triage),
        )
        // Observability + dead-letter queue (authed UI edge over engine ops surface).
        .route("/api/archive/runs", get(routes::archive::list_archived_runs))
        .route("/api/archive/runs/{id}", get(routes::archive::get_archived_run))
        // Archive one terminal run now rather than waiting for retention.
        // Destructive and admin-only — it purges the run from the hot store
        // once the document is durably in the sink.
        .route("/api/runs/{id}/archive", post(routes::archive::archive_run))
        .route("/api/metrics", get(routes::ops::metrics))
        .route("/api/metrics/timeseries", get(routes::ops::metrics_timeseries))
        // Human-in-the-loop worklist: every gate parked in awaiting_approval.
        .route("/api/approvals", get(routes::ops::list_approvals))
        // Data-aware scheduling: the dataset registry + its lineage ledger. Read
        // -only here — updates come from `produces:` tasks (or the feature-gated
        // external-events route on the engine).
        .route("/api/datasets", get(routes::datasets::list_datasets))
        .route("/api/datasets/events", get(routes::datasets::list_dataset_events))
        .route("/api/dead-letters", get(routes::ops::list_dead_letters))
        .route("/api/dead-letters/{id}/redrive", post(routes::ops::redrive_dead_letter))
        .route("/api/dead-letters/{id}", axum::routing::delete(routes::ops::delete_dead_letter))
        // Dead-letter policy. Only the retry count: STREAM_DLQ_PATH is a path
        // on the engine's host and belongs in deployment config, not a form.
        .route(
            "/api/settings/dead-letters",
            get(routes::settings::get_dead_letters).put(routes::settings::put_dead_letters),
        )
        // Signed bundle apply (verification is open; staged rollout by cohort is
        // not in this build - the handler signposts it). Static segment, so it
        // sits before the `{id}` routes to keep the ordering obvious.
        .route("/api/workflows/bundle", post(routes::bundles::apply_bundle))
        .route("/api/workflows/{id}/sync-to-git", post(routes::gitsync::sync_to_git))
        // Public run-status badge (embeds in READMEs; status label only, no auth).
        .route("/api/badges/{name}", get(routes::badge::workflow_badge))
        // GitOps repository registry (connect / list / sync / disconnect).
        .route(
            "/api/git-repos",
            get(routes::gitrepos::list_repos).post(routes::gitrepos::connect_repo),
        )
        .route("/api/git-repos/{id}", axum::routing::delete(routes::gitrepos::delete_repo))
        .route("/api/git-repos/{id}/sync", post(routes::gitrepos::sync_repo))
        // Per-repository credential (HTTPS token or SSH key), write-only: set or
        // rotate it here, clear it with DELETE. It is never readable back.
        .route(
            "/api/git-repos/{id}/auth",
            axum::routing::put(routes::gitrepos::put_auth)
                .delete(routes::gitrepos::delete_auth),
        )
        // Workflow schedules (UI schedule drawer; engine fires them).
        .route(
            "/api/schedules",
            get(routes::schedules::list_schedules).post(routes::schedules::create_schedule),
        )
        .route(
            "/api/schedules/{id}",
            axum::routing::put(routes::schedules::update_schedule)
                .delete(routes::schedules::delete_schedule),
        )
        .route("/api/schedules/{id}/backfill", post(routes::schedules::backfill))
        // First-class paced backfill jobs (#18): create/list/monitor/cancel.
        .route(
            "/api/backfills",
            post(routes::backfills::create).get(routes::backfills::list),
        )
        .route("/api/backfills/{id}", get(routes::backfills::get))
        .route("/api/backfills/{id}/cancel", post(routes::backfills::cancel));

    // Admin: store-wide artifact key rotation (KEK_OLD → current KEK). Rotation
    // only means anything where a KEK exists, and KEKs need the `enterprise` feature
    // (`dagron_crypto::build_provider`) — so the route is absent from an open
    // build rather than present and guaranteed to fail.
    #[cfg(all(feature = "enterprise", feature = "postgres"))]
    let app = app.route("/api/artifacts/rotate", post(routes::artifacts::rotate_artifacts));

    // Feature-gated routes: the audit trail read.
    // OSS builds answer 404 here, matching the feature being absent.
    #[cfg(all(feature = "enterprise", feature = "postgres"))]
    let app = app.route("/api/audit", get(routes::audit::list_audit));

    // Fleet plane (unit registry, cohorts, fan-out). Registered in EVERY build:
    // the open build answers with a signpost naming the edition, not a 404 —
    // the user hits it at the exact moment they feel the need.
    #[cfg(feature = "postgres")]
    let app = app.route("/api/fleet", get(routes::fleet::list_fleet));
    // Fleet link (enrol this instance as a unit; licence state). Same shape as
    // /api/fleet: registered everywhere, signposted on the open build.
    #[cfg(feature = "postgres")]
    let app = app
        .route("/api/link", get(routes::link::get_link))
        .route("/api/link/enrol", post(routes::link::enrol));
    // Tiered artifact drain on demand (the periodic loop below is the default).
    #[cfg(feature = "postgres")]
    let app = app.route("/api/artifacts/sync", post(routes::artifacts::sync_artifacts));
    // Remote runners: join tokens, the runners and their sessions,
    // drain and revoke, and the work there is for each label.
    let app = app
        .route("/api/runners", get(routes::runner::admin::list_runners))
        .route("/api/runners/queue", get(routes::runner::admin::queue))
        .route(
            "/api/runners/join-tokens",
            get(routes::runner::admin::list_join_tokens)
                .post(routes::runner::admin::create_join_token),
        )
        .route(
            "/api/runners/join-tokens/{id}/revoke",
            post(routes::runner::admin::revoke_join_token),
        )
        .route("/api/runners/{id}/drain", post(routes::runner::admin::drain_runner))
        .route("/api/runners/{id}/revoke", post(routes::runner::admin::revoke_runner));

    // Core routes keep the tight 1 MiB body cap (submit YAML etc.) to resist abuse.
    let app = app.layer(tower_http::limit::RequestBodyLimitLayer::new(CORE_BODY_LIMIT));

    // Artifact PUT carries data blobs (checkpoints/outputs) that legitimately
    // exceed the core cap, so its routes get a larger, separately-configured limit
    // (`DAGRON_ARTIFACT_MAX_BYTES`, default 128 MiB). NOTE: bodies are buffered in
    // memory — streaming very large artifacts is a follow-up.
    #[cfg(feature = "postgres")]
    let artifact_max = std::env::var("DAGRON_ARTIFACT_MAX_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(128 * 1024 * 1024);
    #[cfg(feature = "postgres")]
    let artifacts = Router::new()
        .route(
            "/api/runs/{run_id}/artifacts/{task}/{name}",
            axum::routing::put(routes::artifacts::put_artifact)
                .get(routes::artifacts::get_artifact)
                .delete(routes::artifact_index::delete_artifact),
        )
        .route(
            "/api/runs/{run_id}/artifacts/{task}/{name}/exists",
            get(routes::artifacts::artifact_exists),
        )
        // The index: what the run has, and where an artifact's bytes go when
        // the store can take them itself.
        .route("/api/runs/{run_id}/artifacts", get(routes::artifact_index::list_artifacts))
        .route(
            "/api/runs/{run_id}/artifacts/{task}/{name}/upload",
            post(routes::artifact_index::artifact_upload),
        )
        .route(
            "/api/runs/{run_id}/artifacts/{task}/{name}/complete",
            post(routes::artifact_index::artifact_complete),
        )
        .route(
            "/api/runs/{run_id}/artifacts/{task}/{name}/download",
            get(routes::artifact_index::artifact_download),
        )
        // A task's door into its run's artifacts, with its attempt's
        // credential and no session, under the same body ceiling.
        .route(
            "/task/v1/artifacts/{task}/{name}",
            axum::routing::put(routes::task_artifacts::put).get(routes::task_artifacts::get),
        )
        // An action's apply run's `plan` task reading its intent's plan,
        // and nothing else of another run.
        .route(
            "/task/v1/artifacts/runs/{run}/{task}/{name}",
            get(routes::task_artifacts::get_from_run),
        )
        // Before the console fallback, as /api's: an unknown route here (a
        // name with a `/` in it, say) is a 404 a task can read, never the
        // console's index page taken for an artifact's bytes.
        .route("/task/v1/{*rest}", any(api_not_found))
        // Disable the extractor's default 2 MiB cap so the tower limit below is the
        // single, explicit body ceiling for artifacts.
        .layer(axum::extract::DefaultBodyLimit::disable())
        .layer(tower_http::limit::RequestBodyLimitLayer::new(artifact_max));

    // The remote runner protocol: what a `dagron-runner` dials, outside
    // /api, with its own body ceiling (a task's result carries the end of its
    // output) and RFC 9457 errors. Read as dagron-api starts, so that a
    // setting it cannot read (POOLS above all) stops it here.
    let runner_settings =
        routes::runner::settings_from_env().context("reading the runner protocol's settings")?;
    let runner = Router::new()
        .route("/runner/v1", get(routes::runner::about))
        .route("/runner/v1/register", post(routes::runner::register))
        .route("/runner/v1/sessions", post(routes::runner::open_session))
        .route("/runner/v1/sessions/{id}", axum::routing::delete(routes::runner::close_session))
        .route("/runner/v1/sessions/{id}/claim", post(routes::runner::claim))
        .route("/runner/v1/sessions/{id}/heartbeat", post(routes::runner::heartbeat))
        .route("/runner/v1/tasks/{id}/logs/{seq}", post(routes::runner::logs))
        .route("/runner/v1/tasks/{id}/result", post(routes::runner::result))
        // A session that serves agents: what it says of a conversation it
        // holds, each under the claim's fence.
        .route(
            "/runner/v1/conversations/{id}/journal",
            post(routes::runner::record_conversation_step),
        )
        .route("/runner/v1/conversations/{id}/complete", post(routes::runner::complete_conversation))
        .route("/runner/v1/conversations/{id}/release", post(routes::runner::release_conversation))
        .route("/runner/v1/conversations/{id}/runs", post(routes::runner::start_conversation_run))
        .route(
            "/runner/v1/conversations/{id}/tokens/reserve",
            post(routes::runner::reserve_conversation_tokens),
        )
        .route(
            "/runner/v1/conversations/{id}/tokens/settle",
            post(routes::runner::settle_conversation_tokens),
        )
        .route("/runner/v1/queue", get(routes::runner::queue))
        // Before the console fallback, as /api's: an unknown route here is a
        // 404 a runner can read, never the console's index page.
        .route("/runner/v1/{*rest}", any(routes::runner::not_found))
        .layer(axum::extract::DefaultBodyLimit::disable())
        .layer(tower_http::limit::RequestBodyLimitLayer::new(runner_settings.body_limit));

    // Login is the one unauthenticated route that costs an Argon2 verify per
    // call, so it carries a per-client budget the other routes don't need. Its
    // own Router keeps the middleware off everything else.
    let login = Router::new()
        .route("/api/login", post(routes::login::login))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ratelimit::login_rate_limit,
        ));

    let app = app.merge(login);
    #[cfg(feature = "postgres")]
    let app = app.merge(artifacts);
    let app = app.merge(runner);
    // What a one-node (SQLite) build does not serve: a 501 that says so,
    // ahead of the not-found catch-all below, for each family of routes.
    #[cfg(feature = "sqlite")]
    let app = one_node_not_served(app);
    let app = app
        // The `state` noun (dagron-state): compile a backfill planner's state plan
        // into a run graph. Nested as a service, not merged, because the component
        // owns mount-relative paths and its own state — the two lines here plus
        // `state_plane.rs` are its entire coupling to dagron, so it can be split
        // into its own service without touching the rest of this file.
        // See crates/dagron-state/README.md.
        // The core body cap is layered ABOVE (before this router is built), and a
        // `layer` only wraps routes registered before it — so this nested service
        // would otherwise fall back to the Json extractor's own default. Carry the
        // same cap in explicitly: a plan submission is YAML-shaped, exactly what
        // that cap exists to bound.
        .nest_service(
            dagron_state::MOUNT_PREFIX,
            state_plane::router(state.clone())
                .layer(tower_http::limit::RequestBodyLimitLayer::new(CORE_BODY_LIMIT)),
        )
        // Before the console fallback: /api is the API's namespace even where no
        // route matched. See `api_not_found`. Three routes, not one: an axum
        // wildcard will not match an empty capture, so `/api/{*rest}` covers
        // neither `/api` nor `/api/` and both would reach the console.
        .route("/api", any(api_not_found))
        .route("/api/", any(api_not_found))
        .route("/api/{*rest}", any(api_not_found))
        .fallback_service(console_router())
        // Viewer read-only enforcement + audit trail for successful mutations
        // (a passthrough on OSS builds — see routes/audit.rs). Applies to both.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            routes::audit::audit_mutations,
        ))
        .layer(TraceLayer::new_for_http())
        // Dev CORS: permissive. Tighten to the frontend origin in production.
        .layer(CorsLayer::permissive())
        // Outermost: every answer of the action routes is never cached,
        // whichever layer gave it.
        .layer(axum::middleware::from_fn(no_store_on_actions))
        .with_state(state.clone());
    // Outside the router, before it matches anything: a request about a run
    // the intent path made, by its id, by a caller who does not read its
    // intent, is asked of a stand-in that names no run, so that the router
    // and the route answer it as for a run that is not there (`readscope`,
    // `auth::ACTION_READS_SCOPED`).
    // The router is this one's fallback, so the layer runs before it routes.
    // Outermost, before even that: a write the session cookie authenticates
    // from another site is refused before any route, or any read of who
    // asks, sees it (`csrf`). Read as dagron-api starts, so a list of
    // trusted origins that does not parse stops it here.
    let csrf_policy = csrf::Policy::from_env()
        .with_context(|| format!("reading {}", csrf::TRUSTED_ORIGINS_SETTING))?;
    Ok(Router::new()
        .fallback_service(app)
        .layer(axum::middleware::from_fn_with_state(
            state,
            readscope::scope_run_reads,
        ))
        .layer(axum::middleware::from_fn_with_state(
            Arc::new(csrf_policy),
            csrf::guard,
        )))
}

/// `Cache-Control: no-store` on every answer under `/api/actions/`, a
/// refusal from any layer included (an intent moves). A one-node build
/// serves no action route, and its 501 for them is marked the same.
async fn no_store_on_actions(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let action = req.uri().path().starts_with("/api/actions/");
    let mut res = next.run(req).await;
    if action {
        res.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
    }
    res
}

/// Create the tables dagron-api owns, retrying past a concurrent migrator.
///
/// `CREATE TABLE IF NOT EXISTS` is not atomic against another session running
/// the *same* statement: both check the catalog, both find nothing, and both
/// create. The loser does not get the no-op the `IF NOT EXISTS` implies — it
/// fails on a catalog constraint, because creating a table also inserts its row
/// type into `pg_type`:
///
/// ```text
/// Error: ensuring users schema
/// Caused by: duplicate key value violates unique constraint "pg_type_typname_nsp_index"
/// ```
///
/// That is reachable in the shipped quickstart: `users` is created both here and
/// by the engine's sqlx migrator (dagron-core/migrations_pg/008_users.sql), and
/// compose starts both processes the moment Postgres reports healthy. The
/// migrator holds sqlx's own advisory lock, which serializes migrator against
/// migrator but knows nothing about these statements — so on a clean volume the
/// two collide and dagron-api exits before it ever listens.
///
/// The other collision is a deadlock. `ALTER TABLE workflow_runs` here queues
/// for an exclusive lock behind the migrator's `CREATE INDEX CONCURRENTLY` on the
/// same table (migrations_pg 047, 048, 069, 071, 075 and 083), and the index
/// build in turn waits out every transaction with an older snapshot — including
/// that queued ALTER.
/// Postgres breaks the cycle by failing one side with `deadlock_detected`: the
/// one whose own check, a `deadlock_timeout` (1 s) into its wait, finds the
/// cycle closed. That is this one when the build reaches its snapshot wait
/// within that second, as over a fresh install's empty table:
///
/// ```text
/// Error: ensuring environments schema
/// Caused by: deadlock detected
/// ```
///
/// Over a populated table the build is still scanning when this one checks,
/// and the build is the victim, which leaves its index INVALID. So the ALTER is
/// run only where its column is missing (`routes::environments::ensure_schema`),
/// as it is not on an upgrade (migration 026 added it).
///
/// Every step below is idempotent, so the whole sequence is simply replayed: by
/// the retry the other side has committed, `IF NOT EXISTS` sees the object and
/// the no-op path is taken. Retries are bounded. A duplicate or a deadlock
/// clears once the migration behind it commits, which the next attempt finds
/// done. With the ALTER run only where the column is missing, it meets one of
/// those index builds only if migration 026 and a build after it come in the
/// moment between its check and the ALTER; the four attempts are kept.
/// Anything still failing after that is a real error worth dying on.
#[cfg(feature = "postgres")]
async fn ensure_schemas(pool: &sqlx::postgres::PgPool) -> Result<()> {
    const MAX_ATTEMPTS: u32 = 4;
    let mut attempt = 1;
    loop {
        match ensure_schemas_once(pool).await {
            Ok(()) => return Ok(()),
            Err(e) if attempt < MAX_ATTEMPTS && is_concurrent_ddl_race(&e) => {
                tracing::warn!(
                    attempt,
                    error = format!("{e:#}"),
                    "schema bootstrap raced a concurrent migrator; retrying"
                );
                tokio::time::sleep(Duration::from_millis(250 * u64::from(attempt))).await;
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// One pass of the schema bootstrap. Every statement is idempotent so the caller
/// can replay it wholesale.
#[cfg(feature = "postgres")]
async fn ensure_schemas_once(pool: &sqlx::postgres::PgPool) -> Result<()> {
    // dagron-api owns the users table; ensure it exists before serving login.
    routes::login::ensure_schema(pool)
        .await
        .context("ensuring users schema")?;
    // dagron-api also owns the GitOps repo registry.
    routes::gitrepos::ensure_schema(pool)
        .await
        .context("ensuring git_repos schema")?;
    // … and, on enterprise builds, the audit trail for control-plane mutations.
    #[cfg(feature = "enterprise")]
    routes::audit::ensure_schema(pool)
        .await
        .context("ensuring audit_log schema")?;
    // … and the licence's cap on runs running at once, which every submit
    // path holds.
    #[cfg(feature = "enterprise")]
    routes::link::hold_licence_cap(pool)
        .await
        .context("holding the licence's cap on concurrent runs")?;
    // … and the UI-configurable instance settings (notification defaults).
    routes::settings::ensure_schema(pool)
        .await
        .context("ensuring ui_settings schema")?;
    // … and environments (variable sets + encrypted secrets).
    routes::environments::ensure_schema(pool)
        .await
        .context("ensuring environments schema")?;
    // … and the index of the artifacts it takes.
    routes::artifact_index::ensure_schema(pool)
        .await
        .context("ensuring artifacts schema")?;
    // Additive `description` column on the engine-owned `workflows` table (the UI
    // owns this field). Idempotent + tolerant of the table not existing yet (the
    // engine creates it on first migrate); mirrors migrations_pg/010.
    sqlx::query("ALTER TABLE IF EXISTS workflows ADD COLUMN IF NOT EXISTS description TEXT")
        .execute(pool)
        .await
        .context("ensuring workflows.description column")?;
    Ok(())
}

/// Does this error mean "the migrator got there first", so a replay succeeds?
///
/// Scoped deliberately to the schema bootstrap. `23505` is an ordinary
/// application error elsewhere (a duplicate email on signup); what makes it a
/// race *here* is that the only inserts in that path are Postgres' own catalog
/// writes. Next are the DDL-specific codes Postgres raises when an object
/// appears between the existence check and the create. Last is the deadlock
/// with a concurrent index build described on [`ensure_schemas`].
#[cfg(feature = "postgres")]
fn is_concurrent_ddl_race(err: &anyhow::Error) -> bool {
    err.chain()
        .filter_map(|cause| cause.downcast_ref::<sqlx::Error>())
        .filter_map(|e| e.as_database_error())
        .any(|db| {
            matches!(
                db.code().as_deref(),
                // unique_violation on a pg_catalog index (e.g. pg_type_typname_nsp_index)
                Some("23505")
                // duplicate_table / duplicate_object / duplicate_column
                    | Some("42P07")
                    | Some("42710")
                    | Some("42701")
                // deadlock_detected: an ALTER TABLE here against the migrator's
                // CREATE INDEX CONCURRENTLY on the same table
                    | Some("40P01")
            )
        })
}

/// Resolves on SIGTERM (Kubernetes stop) or ctrl-c (local dev).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
    }
    tracing::info!("shutdown signal received — draining");
}

/// Parse a numeric env var with a default (invalid values fall back).
fn env_parse<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok()).unwrap_or(default)
}

/// Liveness probe — no auth, no DB.
async fn healthz() -> &'static str {
    "ok"
}

/// Readiness probe — no auth, one bounded DB round trip. 503 with a reason
/// when the database is unreachable or the pool is exhausted, so an
/// orchestrator stops routing to that replica (LOW_LATENCY R-1). The probe
/// budget is its own knob (memoized: the environment is boot-immutable) so a
/// long DAGRON_DB_ACQUIRE_TIMEOUT_MS never makes the probe itself hang past
/// the kubelet's patience.
///
/// The SSE listener flag is ADVISORY by default — reported in the body and in
/// `/api/health`, but not a 503. The listener watches one shared direct
/// Postgres endpoint (`DATABASE_LISTEN_URL`), so its failure is correlated
/// across every replica at once: gating readiness on it cannot route around
/// the problem (no replica has a listener either), it can only empty the
/// Service and take down every endpoint that still worked — login, listings,
/// submits. Live events are a degradable feature (`/wait` falls back to its
/// 5 s recheck; SSE clients reconnect), so degraded beats down.
/// `DAGRON_READY_REQUIRE_LISTENER=1` opts into strict gating for deployments
/// with per-replica listen endpoints, where eviction genuinely reroutes.
async fn readyz(
    axum::extract::State(state): axum::extract::State<AppState>,
) -> axum::response::Response {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    static BUDGET: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    static REQUIRE_LISTENER: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let budget = *BUDGET
        .get_or_init(|| Duration::from_millis(env_parse("DAGRON_READY_TIMEOUT_MS", 500).max(50)));
    let probe = sqlx::query("SELECT 1").execute(&state.read_pool);
    match tokio::time::timeout(budget, probe).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => {
            tracing::warn!(error = ?e, "readiness probe: db query failed");
            return (StatusCode::SERVICE_UNAVAILABLE, "database unreachable").into_response();
        }
        Err(_) => {
            tracing::warn!(budget_ms = budget.as_millis() as u64, "readiness probe: acquire timed out");
            return (StatusCode::SERVICE_UNAVAILABLE, "pool acquire timed out").into_response();
        }
    }
    if !state.listener_ready.load(std::sync::atomic::Ordering::Acquire) {
        let strict = *REQUIRE_LISTENER.get_or_init(|| {
            std::env::var("DAGRON_READY_REQUIRE_LISTENER")
                .map(|v| { let v = v.trim(); v == "1" || v.eq_ignore_ascii_case("true") })
                .unwrap_or(false)
        });
        if strict {
            return (StatusCode::SERVICE_UNAVAILABLE, "event listener not subscribed")
                .into_response();
        }
        return (StatusCode::OK, "ready (event listener degraded)").into_response();
    }
    (StatusCode::OK, "ready").into_response()
}

/// Auth probe — returns the validated session claims, proving the shared-token
/// contract works end-to-end. Gated by the `AuthUser` extractor.
async fn me(AuthUser(claims): AuthUser) -> Json<auth::SessionClaims> {
    Json(claims)
}

#[cfg(all(test, feature = "postgres"))]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    /// The server `TEST_DATABASE_URL` names, or `None` (with a note) so a live test skips.
    fn test_database_url() -> Option<String> {
        let url = std::env::var("TEST_DATABASE_URL").ok();
        if url.is_none() {
            eprintln!("TEST_DATABASE_URL unset - skipping a live-datastore test");
        }
        url
    }

    /// Wait until `workflow_runs` in `schema` has a lock in `mode`, granted or queued.
    async fn wait_for_lock(pool: &sqlx::PgPool, schema: &str, mode: &str, granted: bool) {
        for _ in 0..500 {
            let n: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks l
                   JOIN pg_class c ON c.oid = l.relation
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1 AND c.relname = 'workflow_runs'
                    AND l.mode = $2 AND l.granted = $3",
            )
            .bind(schema)
            .bind(mode)
            .bind(granted)
            .fetch_one(pool)
            .await
            .unwrap();
            if n > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no {mode} (granted: {granted}) on {schema}.workflow_runs after 5 s");
    }

    /// The lock cycle a fresh install hits when the engine migrates while dagron-api boots. The
    /// migrator's `CREATE INDEX CONCURRENTLY` on `workflow_runs` (migrations_pg 047, 048) waits out
    /// every transaction with an older snapshot, and that includes this bootstrap's
    /// `ALTER TABLE workflow_runs`, which is itself queued behind the index build's lock. Postgres
    /// fails one side with deadlock_detected; the bootstrap waited first, so it is the one. It must
    /// replay and succeed, and the index build must still finish.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_bootstrap_replays_past_a_deadlock_with_a_concurrent_index_build() {
        let Some(url) = test_database_url() else {
            return;
        };
        // A private schema: the bootstrap's tables land here and shadow nothing another test uses.
        let schema = format!("bootstrap_deadlock_{}", uuid::Uuid::new_v4().simple());
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options.options([("search_path", schema.as_str())]))
            .await
            .unwrap();
        // The engine-owned table, as much of it as this needs.
        sqlx::query("CREATE TABLE workflow_runs (id TEXT PRIMARY KEY, created_at TEXT)")
            .execute(&pool)
            .await
            .unwrap();

        // An open write holds the index build at its first wait, so the ALTER queues behind it.
        let mut writer = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO workflow_runs VALUES ('r1', 'now')")
            .execute(&mut *writer)
            .await
            .unwrap();
        let index = tokio::spawn({
            let pool = pool.clone();
            async move {
                sqlx::query(
                    "CREATE INDEX CONCURRENTLY idx_runs_created ON workflow_runs (created_at)",
                )
                .execute(&pool)
                .await
            }
        });
        wait_for_lock(&pool, &schema, "ShareUpdateExclusiveLock", true).await;
        let bootstrap = tokio::spawn({
            let pool = pool.clone();
            async move { ensure_schemas(&pool).await }
        });
        wait_for_lock(&pool, &schema, "AccessExclusiveLock", false).await;
        // Released, the index build reaches its snapshot wait, which closes the cycle.
        writer.commit().await.unwrap();

        let bootstrapped = bootstrap.await.unwrap();
        let indexed = index.await.unwrap();
        pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&admin)
            .await
            .unwrap();
        bootstrapped.expect("the bootstrap replays past the deadlock");
        indexed.expect("the index build finishes");
    }

    /// The same start over a `workflow_runs` that has its `environment` column, as on an upgrade:
    /// the bootstrap queues for no lock on the table, so it finishes while the index build waits,
    /// and the build, which a queued ALTER makes the victim once it outlasts deadlock_timeout,
    /// meets no cycle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_bootstrap_takes_no_lock_on_workflow_runs_where_its_column_is_there() {
        let Some(url) = test_database_url() else {
            return;
        };
        let schema = format!("bootstrap_no_alter_{}", uuid::Uuid::new_v4().simple());
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options.options([("search_path", schema.as_str())]))
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE workflow_runs (id TEXT PRIMARY KEY, created_at TEXT, environment TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap();

        // An open write holds the index build at its first wait, its lock on the table taken.
        let mut writer = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO workflow_runs (id, created_at) VALUES ('r1', 'now')")
            .execute(&mut *writer)
            .await
            .unwrap();
        let index = tokio::spawn({
            let pool = pool.clone();
            async move {
                sqlx::query(
                    "CREATE INDEX CONCURRENTLY idx_runs_created ON workflow_runs (created_at)",
                )
                .execute(&pool)
                .await
            }
        });
        wait_for_lock(&pool, &schema, "ShareUpdateExclusiveLock", true).await;
        let bootstrapped =
            tokio::time::timeout(Duration::from_secs(10), ensure_schemas(&pool)).await;
        writer.commit().await.unwrap();

        let indexed = index.await.unwrap();
        pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&admin)
            .await
            .unwrap();
        bootstrapped
            .expect("the bootstrap finishes while the index build waits")
            .expect("the bootstrap succeeds");
        indexed.expect("the index build finishes");
    }

    /// `url` with its connections' `search_path` set to `schema`, other parameters kept.
    fn with_search_path(url: &str, schema: &str) -> String {
        let sep = if url.contains('?') { '&' } else { '?' };
        format!("{url}{sep}options%5Bsearch_path%5D={schema}")
    }

    /// The engine's side of the same start. Its migrator creates `users` in migration 008, as this
    /// bootstrap does. When the bootstrap's `CREATE TABLE` commits first, the migration fails on a
    /// catalog constraint instead of taking the `IF NOT EXISTS` no-op, and the engine exited before
    /// it served. `init_pool` must replay the migration and finish, and leave no migration lock
    /// held behind it: a second migrator, started while the first pool is still open, must not
    /// wait on one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_engines_migrations_replay_past_a_table_the_bootstrap_made_first() {
        let Some(url) = test_database_url() else {
            return;
        };
        // A private schema: the engine's tables and its `_sqlx_migrations` land here.
        let schema = format!("migrate_race_{}", uuid::Uuid::new_v4().simple());
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let schema_url = with_search_path(&url, &schema);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&schema_url)
            .await
            .unwrap();

        // The bootstrap's `users`, created and not yet committed.
        let mut bootstrap = pool.begin().await.unwrap();
        let bootstrap_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *bootstrap)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS users (
                id          TEXT PRIMARY KEY NOT NULL,
                email       TEXT NOT NULL UNIQUE,
                name        TEXT NOT NULL,
                pw_hash     TEXT NOT NULL,
                groups      TEXT NOT NULL DEFAULT '[]',
                created_at  TEXT NOT NULL
            )",
        )
        .execute(&mut *bootstrap)
        .await
        .unwrap();
        let engine = tokio::spawn({
            let url = schema_url.clone();
            async move { dagron_core::db::init_pool(&url).await }
        });
        // Migration 008 queues behind the uncommitted table; then the bootstrap commits.
        let mut queued = false;
        for _ in 0..1000 {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(bootstrap_pid)
            .fetch_one(&admin)
            .await
            .unwrap();
            if blocked > 0 {
                queued = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        bootstrap.commit().await.unwrap();

        let migrated = engine.await.unwrap();
        let again = match &migrated {
            Ok(_) => Some(
                tokio::time::timeout(
                    Duration::from_secs(10),
                    dagron_core::db::init_pool(&schema_url),
                )
                .await,
            ),
            Err(_) => None,
        };
        if let Ok(engine_pool) = &migrated {
            engine_pool.close().await;
        }
        if let Some(Ok(Ok(second))) = &again {
            second.close().await;
        }
        pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&admin)
            .await
            .unwrap();
        assert!(
            queued,
            "migration 008 never queued behind the uncommitted table"
        );
        migrated.expect("the engine replays migration 008 and finishes");
        let again = again.unwrap();
        assert!(
            again.is_ok(),
            "a second migrator waited on a lock the first left behind"
        );
        again
            .unwrap()
            .expect("a second migrator finds every migration applied");
    }
}
