//! HTTP management API (v5).
//!
//! A read/write control surface over the datastore — list runs, inspect a run's
//! task state, submit a new DAG, cancel a run, and scrape metrics. Built on
//! `axum`. Every handler is a thin shell over the same `db` facade the reconcile
//! loop uses: the API never holds scheduler state of its own, so it works
//! unchanged whether it runs in-process beside the loop or as a standalone
//! read-only sidecar against the shared Postgres backend.
//!
//! | Method & path        | Purpose                                            |
//! |----------------------|----------------------------------------------------|
//! | `GET  /healthz`      | liveness probe (static)                            |
//! | `GET  /readyz`       | readiness probe (datastore round trip)             |
//! | `GET  /config`       | effective configuration + fleet fingerprint        |
//! | `GET  /metrics`      | Prometheus exposition (process counters + DB gauges)|
//! | `GET  /runs`         | list runs (`?status=`, `?team=`, `?limit=`)        |
//! | `POST /runs`         | submit a DAG (YAML/JSON body) → `{ run_id }`        |
//! | `GET  /runs/{id}`    | run detail + its task rows                          |
//! | `POST /runs/{id}/cancel` | cancel a running run                           |
//! | `GET  /dead-letters` | list parked poison submissions                     |
//! | `POST /dead-letters/{id}/redrive` | re-attempt a dead letter as a run     |
//! | `DELETE /dead-letters/{id}` | discard a dead letter                       |
//! | `GET  /openapi.yaml` | this API's OpenAPI 3.0 spec (YAML)                 |
//! | `GET  /openapi.json` | the same spec as JSON                              |
//! | `GET  /docs`         | Swagger UI rendering the spec                      |
//!
//! The OpenAPI document (`openapi.yaml`, embedded at build time) is the source of
//! truth for request/response shapes — keep it in sync when changing an endpoint.

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::Result;
use axum::{
    extract::{Path, Query, RawQuery, State},
    http::{header, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
// The log filter grammar, shared with dagron-api so a filter typed against one
// HTTP surface means the same thing on the other.
use dagron_logging::logfilter::{self, LogFilter};
use serde::Deserialize;
use serde_json::json;
use tracing::{error, info};

/// The OpenAPI spec, embedded at compile time so the binary is self-describing.
const OPENAPI_YAML: &str = include_str!("../openapi.yaml");

/// The operator console, embedded so `dagron` stays ONE static binary with a UI.
///
/// This is the deployment the full console cannot reach: it needs `dagron-api`,
/// Postgres, and a Node build. Here there is no second process and no network
/// fetch, so it works air-gapped and against SQLite on a gateway.
///
/// One dependency-free file (~19 KB) rather than the dagron-api console trimmed
/// down, because that app speaks a different dialect — `/api/runs` returns a bare
/// `RunSummary[]` with `definition_id`/`trigger_kind`/triage fields, this API
/// returns `{"runs": [...]}` — and assumes an auth surface the engine has none of.
/// Its Monaco editor alone is 14 MB; authoring is not what an operator needs here.
const CONSOLE_HTML: &str = include_str!("../assets/console/index.html");

/// Swagger UI assets, vendored and embedded so `/docs` renders with no outbound
/// internet (air-gap). Pinned version in `assets/swagger-ui/VERSION`.
const SWAGGER_UI_CSS: &[u8] = include_bytes!("../assets/swagger-ui/swagger-ui.css");
const SWAGGER_UI_JS: &[u8] = include_bytes!("../assets/swagger-ui/swagger-ui-bundle.js");

use crate::dag::DagGraph;
use crate::db;
use crate::metrics::Metrics;
use crate::models::RunStatus;
use dagron_core::gauges::GaugeCache;

/// Shared handler state. `Pool` and `Arc<Metrics>` are both cheap to clone, so
/// the whole struct is `Clone` as axum requires.
#[derive(Clone)]
pub struct ApiState {
    pub pool: db::Pool,
    /// Where history is read from: a read replica where `DATABASE_REPLICA_URL`
    /// names one and it is within the horizon of the primary, else `pool`
    /// (`dagron_core::replica`, SCALE_ROADMAP 1.2). Everything else this API
    /// reads is read from `pool`.
    pub reads: dagron_core::replica::Reads,
    pub metrics: Arc<Metrics>,
    /// Admission cap for `POST /runs`: when the datastore already holds this many
    /// active (pending/running) runs, the submit path sheds load with `429 Too
    /// Many Requests` + `Retry-After` instead of growing an unbounded backlog.
    /// `0` disables the cap (the historical "accept everything" behaviour).
    pub max_inflight_runs: i64,
    /// Admission cap for `POST /runs` on the dimension that costs something: a
    /// 100k-task run and a 4-task run are both one *run*, so the run cap alone
    /// does not bound the work admitted. Counted against the task ROWS the
    /// submission will create, including gang expansion. `0` disables it.
    pub max_inflight_tasks: i64,
    /// Each team's cap on its runs in flight (`MAX_INFLIGHT_RUNS_PER_TEAM`,
    /// SCALE_ROADMAP 1.5), asked of a run once it is built and its team known.
    pub team_caps: Arc<dagron_core::inflight::TeamCaps>,
    /// External run-admission gate (`DAGRON_ADMISSION_FILE`). While it reads
    /// closed, `POST /runs` answers `503` and creates nothing. Unset = always
    /// open, which is every deployment that has not opted in.
    pub admission: crate::pressure::AdmissionGate,
    /// The `/metrics` DB gauges in two tiers (SCALE_ROADMAP 0.3, plan
    /// 10.10): what has not finished, cached for `METRICS_CACHE_SECS`, and
    /// the history, for `METRICS_HISTORY_CACHE_SECS`. Process counters and
    /// pool stats stay live. One cache for the API and the OTLP export, so a
    /// fleet of scrapers and the export together cost one read a TTL.
    pub gauges: Arc<GaugeCache>,
}

/// The default for `METRICS_CACHE_SECS`: how long the gauges of what has not
/// finished may be served before they are read again.
pub const GAUGE_CACHE_TTL: Duration = Duration::from_secs(10);

/// The default for `METRICS_HISTORY_CACHE_SECS`: how long the counts of what
/// has finished, and the recent runs that have, may be served before they are
/// read again. They grow with every run, and change little in a scrape
/// interval. 0 where `METRICS_CACHE_SECS` is 0.
pub const HISTORY_CACHE_TTL: Duration = Duration::from_secs(300);

/// `METRICS_CACHE_SECS`: whole seconds, `0` for off; unset or unparseable is
/// the default.
pub fn parse_gauge_cache_ttl(raw: Option<String>) -> Duration {
    dagron_core::gauges::ttl_from(raw, GAUGE_CACHE_TTL)
}

/// The TTLs `METRICS_CACHE_SECS` and `METRICS_HISTORY_CACHE_SECS` give: with
/// the first 0 and the second not set, both are 0, as `METRICS_CACHE_SECS=0`
/// alone turned the cache off before it had two tiers.
pub fn gauge_cache_ttls(live: Option<String>, history: Option<String>) -> (Duration, Duration) {
    let live = parse_gauge_cache_ttl(live);
    (
        live,
        dagron_core::gauges::history_ttl_from(history, live, HISTORY_CACHE_TTL),
    )
}

/// The engine's gauge cache, as `METRICS_CACHE_SECS` and
/// `METRICS_HISTORY_CACHE_SECS` set it.
pub fn gauge_cache_from_env() -> GaugeCache {
    let (live, history) = gauge_cache_ttls(
        std::env::var("METRICS_CACHE_SECS").ok(),
        std::env::var("METRICS_HISTORY_CACHE_SECS").ok(),
    );
    GaugeCache::new(live, history)
}

/// The management API's state and the OTLP export's, made with one gauge
/// cache between them: what one has read the other serves, so a fleet of
/// scrapers and the export together cost one read a TTL. The engine makes
/// both here and nowhere else.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub struct Served {
    pub api: ApiState,
    pub export: ApiState,
}

/// [`Served`], from what the engine read of its settings.
#[allow(clippy::too_many_arguments)]
pub fn served(
    pool: db::Pool,
    reads: dagron_core::replica::Reads,
    metrics: Arc<Metrics>,
    max_inflight_runs: i64,
    max_inflight_tasks: i64,
    team_caps: Arc<dagron_core::inflight::TeamCaps>,
    admission: crate::pressure::AdmissionGate,
    gauges: GaugeCache,
) -> Served {
    let api = ApiState {
        pool,
        reads,
        metrics,
        max_inflight_runs,
        max_inflight_tasks,
        team_caps,
        admission,
        gauges: Arc::new(gauges),
    };
    let export = api.clone();
    Served { api, export }
}

/// The DB gauges for `/metrics`, from [`ApiState::gauges`]: what has not
/// finished read once its TTL is past, by one scrape while the rest wait for
/// it, and the history served as it is and read again behind the scrape that
/// found it stale.
///
/// A failed read of what has not finished is never cached, and nothing stale
/// is served for it, because `/metrics` answering 500 while the datastore is
/// down is the signal an operator alerts on.
async fn db_gauges(state: &ApiState) -> Result<crate::models::MetricsSnapshot, ApiError> {
    let pool = &state.pool;
    // The history tier is history whatever it finds: what has finished.
    let history = state.reads.history().clone();
    Ok(state
        .gauges
        .read(
            || db::status_counts_live(pool),
            move || async move { db::status_counts_history(&history).await },
        )
        .await?)
}

/// Bind `addr` and serve the management API until the process exits.
///
/// The exposure warning is not about the console. **This API has never had
/// authentication** — `/runs/{id}/cancel`, `/rerun`, the task `clear`/`approve`
/// endpoints and dead-letter redrive are all reachable by anyone who can reach the
/// socket, and always have been. `API_ADDR` is expected to be a loopback or private
/// address with authentication in front of it if it is published.
///
/// What the console changes is *discoverability*: the same capability is now one
/// browser tab away rather than behind reading the OpenAPI. That is a good reason to
/// say so out loud on a non-loopback bind, and a reason for `DAGRON_CONSOLE=off` —
/// which hides the UI, and hides nothing else. An operator who needs the API closed
/// needs a network boundary, not that switch.
pub async fn serve(addr: SocketAddr, state: ApiState) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    if !addr.ip().is_loopback() {
        tracing::warn!(
            %addr,
            "management API bound to a non-loopback address and has NO authentication: anyone who can reach it can cancel, rerun and approve work. Put a network boundary in front of it, or bind 127.0.0.1."
        );
    }
    info!(%addr, console = console_enabled(), "management API listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}

/// Whether to serve the console. Opt *out* (`DAGRON_CONSOLE=off|false|0`), because
/// the API it drives is already served here — hiding the UI does not reduce what the
/// socket can do, so defaulting it off would trade a real convenience for the
/// appearance of safety.
fn console_enabled() -> bool {
    !matches!(
        std::env::var("DAGRON_CONSOLE").unwrap_or_default().to_ascii_lowercase().as_str(),
        "off" | "false" | "0" | "no"
    )
}

/// Build the router. Split out so tests can exercise handlers without a socket.
pub fn router(state: ApiState) -> Router {
    let r = Router::new();
    // The console owns `/` and `/console`; every API path below is unchanged, so an
    // existing client sees no difference whether it is mounted or not.
    let r = if console_enabled() {
        r.route("/", get(console)).route("/console", get(console))
    } else {
        r
    };
    r.route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/config", get(config_effective))
        .route("/metrics", get(metrics))
        .route("/openapi.yaml", get(openapi_yaml))
        .route("/openapi.json", get(openapi_json))
        .route("/docs", get(docs))
        .route("/docs/swagger-ui.css", get(swagger_ui_css))
        .route("/docs/swagger-ui-bundle.js", get(swagger_ui_js))
        .route("/runs", get(list_runs).post(submit_run))
        .route("/runs/{id}", get(get_run))
        .route("/runs/{id}/wait", get(wait_run))
        // Log views: the whole run's output as one filtered stream, and one
        // task's output (live-tailable) under the same filter grammar.
        .route("/runs/{id}/logs", get(run_logs))
        .route("/runs/{id}/tasks/{task_id}/logs", get(task_logs))
        .route("/runs/{id}/tasks/{task_id}/attempts", get(task_attempts))
        .route("/runs/{id}/cancel", post(cancel_run))
        .route("/runs/{id}/rerun", post(rerun_run))
        .route("/runs/{id}/tasks/{task_id}/retry", post(retry_task))
        .route("/runs/{id}/tasks/{task_id}/clear", post(clear_task))
        .route("/runs/{id}/tasks/{task_id}/approve", post(approve_task))
        .route("/runs/{id}/tasks/{task_id}/reject", post(reject_task))
        .route("/runs/{id}/tasks/{task_id}/checkpoint", post(checkpoint_task))
        .route("/dead-letters", get(list_dead_letters))
        .route("/dead-letters/{id}/redrive", post(redrive_dead_letter))
        .route("/dead-letters/{id}", axum::routing::delete(delete_dead_letter))
        .route("/datasets", get(list_datasets))
        .route("/datasets/events", get(list_dataset_events).post(post_dataset_event))
        .with_state(state)
}

// ── Handlers ────────────────────────────────────────────────────────────────

async fn healthz() -> &'static str {
    "ok"
}

/// Effective configuration: every registered knob's value (secrets redacted),
/// its source (env / file / profile / default), and the fleet-drift
/// fingerprint — the same view `dagron config` prints, served where a fleet
/// dashboard can diff replicas (LOW_LATENCY S-2/S-4). Cluster-private like the
/// rest of this API.
async fn config_effective() -> Json<serde_json::Value> {
    let knobs: Vec<serde_json::Value> = crate::config::effective()
        .into_iter()
        .map(|(name, value, source)| {
            serde_json::json!({ "name": name, "value": value, "source": source.as_str() })
        })
        .collect();
    let (config_file, profile) = crate::config::layer_info();
    Json(serde_json::json!({
        "fingerprint": crate::config::fingerprint(),
        "config_file": config_file,
        "profile": profile,
        "knobs": knobs,
    }))
}

/// Readiness probe — unlike `/healthz` (pure liveness), this answers 200 only
/// when the datastore actually responds, so an orchestrator stops routing to a
/// process whose pool or database is gone instead of trusting a static "ok"
/// (LOW_LATENCY R-1). The probe carries its own budget
/// (`DAGRON_READY_TIMEOUT_MS`, floor 50 ms) so a wedged pool acquire makes the
/// probe answer 503 inside the kubelet's `timeoutSeconds` instead of hanging
/// past it — an unanswered probe and a truthful 503 are the same verdict, but
/// only one of them shows up in the logs with a reason. Kept unauthenticated
/// like `/healthz`: this API is cluster-private by contract.
async fn readyz(State(st): State<ApiState>) -> Response {
    static BUDGET: OnceLock<std::time::Duration> = OnceLock::new();
    let budget = *BUDGET.get_or_init(|| {
        let ms: u64 = std::env::var("DAGRON_READY_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(500);
        std::time::Duration::from_millis(ms.max(50))
    });
    match tokio::time::timeout(budget, crate::db::ping(&st.pool)).await {
        Ok(Ok(())) => (StatusCode::OK, "ready").into_response(),
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "readiness probe failed");
            (StatusCode::SERVICE_UNAVAILABLE, "datastore unreachable").into_response()
        }
        Err(_) => {
            tracing::warn!(
                budget_ms = budget.as_millis() as u64,
                "readiness probe timed out"
            );
            (StatusCode::SERVICE_UNAVAILABLE, "datastore probe timed out").into_response()
        }
    }
}

/// Serve the embedded OpenAPI document as YAML.
async fn openapi_yaml() -> Response {
    ([(header::CONTENT_TYPE, "application/yaml")], OPENAPI_YAML).into_response()
}

/// Serve the same spec as JSON. Parsed once from the embedded YAML (YAML is a
/// JSON superset) and cached, so the YAML file stays the single source of truth.
async fn openapi_json() -> Result<Json<&'static serde_json::Value>, ApiError> {
    static SPEC: OnceLock<serde_json::Value> = OnceLock::new();
    // `get_or_init` can't fail, so parse eagerly here and surface any error as 500
    // (only reachable if the embedded spec is malformed — caught by the unit test).
    if SPEC.get().is_none() {
        let parsed: serde_json::Value = serde_yaml::from_str(OPENAPI_YAML)
            .map_err(|e| anyhow::anyhow!("embedded openapi.yaml is not valid: {e}"))?;
        let _ = SPEC.set(parsed);
    }
    Ok(Json(SPEC.get().expect("spec initialized above")))
}

/// A self-contained Swagger UI page pointing at `/openapi.yaml`. Assets are
/// served from this binary (`/docs/swagger-ui.*`, vendored), so the page works
/// with no outbound internet — same air-gap posture as the rest of the engine.
async fn docs() -> Html<&'static str> {
    Html(
        r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>dagron scheduler — API docs</title>
  <link rel="stylesheet" href="/docs/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="/docs/swagger-ui-bundle.js"></script>
  <script>
    window.ui = SwaggerUIBundle({ url: "/openapi.yaml", dom_id: "#swagger-ui" });
  </script>
</body>
</html>"##,
    )
}

/// The operator console (`CONSOLE_HTML`), served at `/` and `/console`.
async fn console() -> Response {
    ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], CONSOLE_HTML).into_response()
}

/// Vendored Swagger UI assets, served locally so `/docs` needs no CDN (air-gap).
async fn swagger_ui_css() -> Response {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], SWAGGER_UI_CSS).into_response()
}

async fn swagger_ui_js() -> Response {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        SWAGGER_UI_JS,
    )
        .into_response()
}

/// The exposition `GET /metrics` serves, and the OTLP export sends.
async fn render_metrics(st: &ApiState) -> Result<String, ApiError> {
    let snap = db_gauges(st).await?;
    let pool_stats = crate::metrics::DbPoolStats {
        connections: st.pool.size(),
        idle: st.pool.num_idle() as u32,
        max: st.pool.options().get_max_connections(),
    };
    let mut text = st.metrics.render(&snap, Some(&pool_stats));
    replica_gauges(&mut text, &st.reads);
    Ok(text)
}

/// The read replica's gauges, where one is named: how far behind its primary
/// it was when last sampled, while that could be read, and whether history
/// is read from it now.
fn replica_gauges(out: &mut String, reads: &dagron_core::replica::Reads) {
    use std::fmt::Write;
    if !reads.named() {
        return;
    }
    if let Some(lag) = reads.lag() {
        let _ = writeln!(out, "# HELP scheduler_db_replica_lag_seconds How far the read replica (DATABASE_REPLICA_URL) was behind its primary when last sampled; absent while that cannot be read.");
        let _ = writeln!(out, "# TYPE scheduler_db_replica_lag_seconds gauge");
        let _ = writeln!(out, "scheduler_db_replica_lag_seconds {}", lag.as_secs_f64());
    }
    let _ = writeln!(out, "# HELP scheduler_db_replica_serving_history 1 while history is read from the read replica, 0 while it is read from the primary: the replica is past DAGRON_REPLICA_HORIZON_SECS behind it, or its lag cannot be read.");
    let _ = writeln!(out, "# TYPE scheduler_db_replica_serving_history gauge");
    let _ = writeln!(out, "scheduler_db_replica_serving_history {}", u8::from(reads.serving_history()));
}

async fn metrics(State(st): State<ApiState>) -> Result<Response, ApiError> {
    let body = render_metrics(&st).await?;
    Ok((
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
        .into_response())
}

/// Send what `GET /metrics` serves to an OTLP collector each
/// `OTEL_METRIC_EXPORT_INTERVAL`, when the environment names one
/// ([`dagron_logging::otlp_metrics`]). Independent of `API_ADDR`: a scheduler
/// that serves no API still has metrics to send. The DB gauges come through
/// the same cache a scrape's do, so an export costs no more than a scrape.
#[cfg(feature = "otel")]
pub(crate) fn spawn_otlp_metrics(state: ApiState) {
    let Some(export) = dagron_logging::otlp_metrics::MetricsExport::from_env("controller") else {
        return;
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(export.interval());
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // A read is given up after this, so that the next tick goes on: the
        // cache bounds its own reads, and this the whole of a render.
        let most = export.interval().max(Duration::from_secs(30));
        loop {
            tick.tick().await;
            match tokio::time::timeout(most, render_metrics(&state)).await {
                Ok(Ok(text)) => export.send(text),
                Ok(Err(ApiError(_, e))) => {
                    tracing::warn!(error = %e, "metrics could not be read for the OTLP export")
                }
                Err(_) => tracing::warn!(
                    after_secs = most.as_secs(),
                    "metrics were not read for the OTLP export in time, and this export is skipped"
                ),
            }
        }
    });
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    status: Option<String>,
    /// One team's runs (SCALE_ROADMAP 1.5): the workflow's `team:`, or
    /// `default`. Empty is every team's.
    team: Option<String>,
    limit: Option<i64>,
    /// Runs made at or after this instant (RFC 3339, or a date).
    since: Option<String>,
    /// Runs made before this instant.
    until: Option<String>,
    /// The `next_cursor` of the page before.
    cursor: Option<String>,
}

/// `GET /runs?status=&team=&limit=&since=&until=&cursor=`: runs newest
/// first, a page at a time (SCALE_ROADMAP 0.2), each with its team, and of
/// one team where `team` names it (SCALE_ROADMAP 1.5). A full page carries `next_cursor`,
/// which asked for again reads the page after it from where this one ended;
/// the last carries `null`. Bounds that do not read, or that reach back past
/// `DAGRON_RUN_LIST_MAX_DAYS`, are a `400`.
async fn list_runs(
    State(st): State<ApiState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    // Cap the page size so a hostile/typo'd `limit` can't ask for the whole table.
    let limit = q.limit.unwrap_or(50).clamp(1, 1000);
    let now = chrono::Utc::now();
    let window = dagron_core::runlist::Window::read(
        q.since.as_deref(),
        q.until.as_deref(),
        q.cursor.as_deref(),
        q.status.as_deref(),
        dagron_core::runlist::max_days(),
        now,
    )
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;
    // A page that can hold only runs made before the replica's horizon is
    // history, and read from the replica where one is named; the first page,
    // which holds the runs being made now, is the primary's.
    let pool = st.reads.made_by(window.newest(), now);
    let team = q.team.as_deref().map(str::trim).filter(|t| !t.is_empty());
    let runs = db::list_runs(pool, q.status.as_deref(), team, limit, &window).await?;
    let last = runs.last().map(|r| (r.created_at.as_str(), r.id.as_str()));
    let next_cursor = dagron_core::runlist::Window::next(limit, runs.len(), last);
    Ok(Json(json!({ "runs": runs, "next_cursor": next_cursor })))
}

async fn get_run(
    State(st): State<ApiState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Some(run) = db::get_run(&st.pool, &id).await? else {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    };
    let tasks = db::list_tasks(&st.pool, &id).await?;
    // What started it, as it was recorded when the run was made: `null` for
    // a run from before every run had a record.
    let trigger = db::run_trigger(&st.pool, &id).await?;
    Ok(Json(
        json!({ "run": run, "tasks": bounded_tasks(tasks).map_err(|e| {
            ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("a task row did not serialise: {e}"))
        })?, "trigger": trigger }),
    ))
}

/// A run's task rows as its detail shows them: each `output` cut to its last
/// [`dagron_core::models::TASK_OUTPUT_TAIL_CHARS`] characters after its
/// trailing whitespace ([`dagron_core::models::output_tail`]), with the whole
/// length (`output_chars`) and whether it was cut (`output_truncated`), as
/// dagron-api's run detail has them.
/// The cut is made on the row before it is serialised, so the whole output is
/// never copied into the response; it is still read whole from the datastore,
/// which dagron-api's query does not do.
fn bounded_tasks(
    tasks: Vec<dagron_core::models::TaskRun>,
) -> Result<Vec<serde_json::Value>, serde_json::Error> {
    use dagron_core::models::output_tail;
    tasks
        .into_iter()
        .map(|mut t| {
            let whole = t.output.as_deref().map(|o| o.chars().count());
            let mut truncated = false;
            if let Some(o) = t.output.as_mut() {
                let (tail, cut) = output_tail(o);
                if cut {
                    *o = tail.to_owned();
                    truncated = true;
                }
            }
            let mut v = serde_json::to_value(&t)?;
            if let Some(obj) = v.as_object_mut() {
                obj.insert("output_chars".into(), json!(whole));
                obj.insert("output_truncated".into(), json!(truncated));
            }
            Ok(v)
        })
        .collect()
}

/// Query for `POST /runs`. `wait=true` turns the submit into a **synchronous
/// invocation** (fast-win #15): the handler blocks until the run reaches a
/// terminal state (or `timeout_secs` elapses) and returns its status + result,
/// so dagron is callable as a durable function. Default (`wait` absent) keeps
/// the fire-and-forget `201 {run_id}` behaviour.
#[derive(Debug, Deserialize)]
struct SubmitQuery {
    #[serde(default)]
    wait: bool,
    timeout_secs: Option<u64>,
}

/// Query for `GET /runs/{id}/wait` — long-poll an existing run to terminal.
#[derive(Debug, Deserialize)]
struct WaitQuery {
    timeout_secs: Option<u64>,
}

/// Default / clamp for a wait's budget: 30s default, 1s..=600s allowed.
fn wait_timeout(secs: Option<u64>) -> std::time::Duration {
    std::time::Duration::from_secs(secs.unwrap_or(30).clamp(1, 600))
}

/// Poll a run until it reaches a terminal state or the deadline elapses. Returns
/// `None` if the run doesn't exist, else the last-observed run row. The reconcile
/// loop drives the run concurrently; a short DB poll keeps this backend-agnostic
/// (no `LISTEN` dependency) and correct against both the in-process dev loop and
/// a shared-Postgres engine elsewhere.
async fn wait_for_run(
    pool: &db::Pool,
    run_id: &str,
    timeout: std::time::Duration,
) -> Result<Option<crate::models::WorkflowRun>, ApiError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let Some(run) = db::get_run(pool, run_id).await? else {
            return Ok(None);
        };
        if run.status.is_terminal() || tokio::time::Instant::now() >= deadline {
            return Ok(Some(run));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// The synchronous-invocation response body: run id, current status, whether it
/// finished, and its result (the `result_from` task's output on success, else
/// null). A timed-out wait returns `finished: false` with the live status so the
/// caller can re-poll — not an error.
fn run_result_json(run: &crate::models::WorkflowRun) -> serde_json::Value {
    // `result` is the run output only on success; a failed/cancelled run's output
    // is an error message, not a result.
    let result = if run.status == RunStatus::Succeeded {
        run.output.clone()
    } else {
        None
    };
    json!({
        "run_id": run.id,
        "status": run.status.to_string(),
        "finished": run.status.is_terminal(),
        "result": result,
    })
}

/// Map an admission refusal from `db::create_run` to the status + body it
/// answers with, or `None` for any other error (which keeps the default 500).
///
/// Two capacity conditions, two codes, one `Retry-After: 1`: `429` for the
/// per-workflow concurrency cap (#21) and `507 Insufficient Storage` for the
/// datastore's free-disk floor (`DAGRON_MIN_FREE_BYTES`). A full flash device
/// is a storage condition, not a rate one — a client that reads 429 as "slow
/// down" would keep offering work to a unit whose disk is what needs relief,
/// while 507 tells it (and any fleet plane behind it) exactly what to wait
/// for. Pure, so the mapping is testable without a full disk.
fn admission_refusal(e: &anyhow::Error) -> Option<(StatusCode, serde_json::Value)> {
    if let Some(m) = e.downcast_ref::<dagron_core::models::MaxActiveRunsReached>() {
        return Some((
            StatusCode::TOO_MANY_REQUESTS,
            json!({
                "error": "max_active_runs reached",
                "workflow": m.name,
                "active": m.active,
                // How many of them wait for a turn: more than none where the
                // workflow queues its runs and as many wait as may.
                "waiting": m.waiting,
                "max_active_runs": m.max,
                "concurrency_key": m.key,
            }),
        ));
    }
    if let Some(d) = e.downcast_ref::<dagron_core::models::DatastoreLowOnDisk>() {
        return Some((
            StatusCode::INSUFFICIENT_STORAGE,
            json!({
                "error": "datastore low on disk",
                "free_bytes": d.free,
                "min_free_bytes": d.floor,
            }),
        ));
    }
    None
}

/// The `429` for a run [`dagron_core::inflight`] refused, counted, with
/// what is in flight and the cap it would pass.
fn inflight_refusal(st: &ApiState, refused: &dagron_core::inflight::Refused) -> Response {
    use dagron_core::inflight::Refused;
    st.metrics.inc_admission_refused_inflight(refused);
    let body = match refused {
        Refused::Runs { active, cap } => {
            info!(active, cap, "run rejected — at inflight cap");
            json!({
                "error": "too many in-flight runs",
                "active": active,
                "max_inflight_runs": cap,
            })
        }
        Refused::Tasks {
            active,
            incoming,
            cap,
        } => {
            info!(
                active_tasks = active, incoming, cap,
                "run rejected — would exceed the inflight task cap"
            );
            json!({
                "error": "too many in-flight tasks",
                "active_tasks": active,
                "run_tasks": incoming,
                "max_inflight_tasks": cap,
            })
        }
        Refused::TeamRuns { team, active, cap } => {
            info!(team, active, cap, "run rejected — at its team's inflight cap");
            json!({
                "error": "too many in-flight runs of this team",
                "team": team,
                "active": active,
                "max_inflight_runs_per_team": cap,
            })
        }
        // Refused while it was expanded: how many tasks it has is not known,
        // only that they are more than the cap leaves room for.
        Refused::TasksPastRoom { active, cap } => {
            info!(
                active_tasks = active, cap,
                "run rejected — expands past the room the inflight task cap leaves"
            );
            json!({
                "error": "too many in-flight tasks",
                "active_tasks": active,
                "max_inflight_tasks": cap,
            })
        }
    };
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, "1")],
        Json(body),
    )
        .into_response()
}

/// `POST /runs`: a run made from the YAML body. Refused before anything is
/// written where admission is closed (`503`), the DAG is invalid (`400`), or
/// the in-flight caps are reached (`429`, the check `dagron_core::inflight`
/// makes for dagron-api's submits too); a capacity condition met while the run
/// is made is answered `429` or `507`. `?wait=true` holds the answer until the
/// run ends or `timeout_secs` passes ([`SubmitQuery`]).
async fn submit_run(
    State(st): State<ApiState>,
    Query(q): Query<SubmitQuery>,
    body: String,
) -> Result<Response, ApiError> {
    // Checked before the body is even parsed: a closed gate is a property of the
    // installation, not of this submission, so there is nothing about the request
    // worth validating first.
    //
    // `503`, not the `429` the capacity valves below use. The existing codes are
    // chosen to tell a client WHAT to wait for — 429 for a rate condition, 507
    // for storage — and this is neither. Nothing the submitter does differently,
    // and no amount of slowing down, will get this run admitted; the installation
    // itself is not currently taking new work. `Retry-After: 60` rather than the
    // valves' `1` for the same reason: whatever closed the gate is not resolving
    // inside a second.
    if st.admission.is_closed() {
        st.metrics.inc_admission_refused_gate();
        info!("run rejected — admission gate closed");
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "60")],
            Json(json!({
                "error": "admission closed",
                "detail": "this installation is not currently accepting new runs;                            in-flight runs are unaffected",
            })),
        )
            .into_response());
    }

    // Admission control: shed load before it becomes an unbounded backlog. This
    // is the API-path counterpart to the ingest source's MAX_INFLIGHT_RUNS valve
    // — without it, `POST /runs` accepts faster than the engine can drain (a
    // load-test finding). A 429 + Retry-After tells clients to back off. The
    // same check as dagron-api's submits ([`dagron_core::inflight`]), on runs
    // and then on tasks: a run is a poor unit for admission, as one submission
    // can expand to 100k tasks and still count as 1, so the incoming run's own
    // rows are added before the task cap is compared. What is in flight is
    // read before the spec is: the run cap, or a task cap with no room left,
    // refuses before the spec is parsed, and the room the task cap leaves
    // bounds the expansion, which stops as soon as the run passes it.
    let caps = dagron_core::inflight::Caps {
        runs: st.max_inflight_runs,
        tasks: st.max_inflight_tasks,
    };
    let room = match dagron_core::inflight::room(&st.pool, caps).await? {
        Ok(room) => room,
        Err(refused) => return Ok(inflight_refusal(&st, &refused)),
    };

    // `{{ env.* }}` variables from the spec's declared environment; an unknown
    // environment is a 400, not a run without its variables.
    let env_params = crate::environments::template_params(&st.pool, &body)
        .await
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, format!("{e}")))?;
    let dag = match DagGraph::from_yaml_with_params_within(&body, &env_params, room.rows()) {
        Ok(dag) => dag,
        Err(e) if e.is::<dagron_core::expand::PastTheRoom>() => {
            return Ok(inflight_refusal(&st, &room.past()));
        }
        Err(e) => return Err(ApiError(StatusCode::BAD_REQUEST, format!("invalid DAG: {e}"))),
    };
    // The run as built, counted as the datastore will hold it. Expansion
    // within the room counted the same rows, so this refuses nothing it let
    // through; it is the count of record should the two ever part.
    if let Some(refused) = room.admit(&dag) {
        return Ok(inflight_refusal(&st, &refused));
    }
    // Made within its team's cap on runs in flight (SCALE_ROADMAP 1.5), which
    // the write below holds it to.
    let dag = dag.within_team_caps(st.team_caps.clone());

    // This API has no login, so the record names nobody: that the run was
    // asked of it is all there is to say.
    let trigger = dagron_core::models::RunTrigger::ops_api();
    let run_id = match db::create_run_triggered(&st.pool, &dag, &body, &trigger).await {
        Ok(id) => id,
        Err(e) => {
            // The team's cap, as the valve above answers its own.
            if let Some(refused) = e.downcast_ref::<dagron_core::inflight::Refused>() {
                return Ok(inflight_refusal(&st, refused));
            }
            // Capacity conditions — the per-workflow cap (#21) and the
            // free-disk floor — are answered with a retryable status +
            // Retry-After (like the inflight valve above), never 500. Any
            // other error keeps the default 500 mapping.
            if let Some((status, refusal)) = admission_refusal(&e) {
                if status == StatusCode::INSUFFICIENT_STORAGE {
                    st.metrics.inc_admission_refused_disk();
                }
                info!(status = status.as_u16(), reason = %e, "run rejected — admission refused");
                return Ok((status, [(header::RETRY_AFTER, "1")], Json(refusal)).into_response());
            }
            return Err(e.into());
        }
    };
    st.metrics.inc_runs_created();
    info!(%run_id, name = %dag.spec.name, wait = q.wait, "run submitted via API");

    // Synchronous invocation (#15): block until the run finishes (or the wait
    // budget elapses) and return its result inline, instead of just the id.
    if q.wait {
        let Some(run) = wait_for_run(&st.pool, &run_id, wait_timeout(q.timeout_secs)).await? else {
            // The run existed a line ago; only a concurrent GC could remove it.
            return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{run_id}' not found")));
        };
        // 200 (not 201) — the resource was created *and* awaited; the body is the
        // outcome. A timed-out wait still returns 200 with `finished: false`.
        return Ok((StatusCode::OK, Json(run_result_json(&run))).into_response());
    }

    Ok((StatusCode::CREATED, Json(json!({ "run_id": run_id }))).into_response())
}

/// `GET /runs/{id}/wait` — long-poll an existing run until it reaches a terminal
/// state (or `?timeout_secs=` elapses) and return its status + result. 404 if the
/// run is unknown; a timed-out wait is 200 with `finished: false` so the caller
/// re-polls. This is the "await an already-submitted run" half of #15.
async fn wait_run(
    State(st): State<ApiState>,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Some(run) = wait_for_run(&st.pool, &id, wait_timeout(q.timeout_secs)).await? else {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    };
    Ok(Json(run_result_json(&run)))
}

/// Is this task status terminal (no further output will arrive)?
fn task_is_terminal(status: &str) -> bool {
    matches!(status, "succeeded" | "failed" | "skipped" | "cancelled")
}

/// Parse the shared log filter out of a raw query string, mapping a parse
/// failure to a 400 that names the reason. A bad regex is the caller's typo, and
/// silently ignoring it would hand them an unfiltered wall of text they'd read
/// as "nothing was filtered out".
///
/// Uses the same parser as `dagron-api` ([`dagron_logging::logfilter`]) so a
/// filter means one thing across both HTTP surfaces.
type ParsedLogQuery = (LogFilter, bool, Vec<(String, String)>);

fn parse_log_filter(raw: Option<&str>) -> Result<ParsedLogQuery, ApiError> {
    let raw = raw.unwrap_or("");
    let pairs = logfilter::parse_pairs(raw);
    let filter = LogFilter::from_pairs(&pairs)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;
    let filtering = logfilter::pairs_have_filter(&pairs);
    // Hand the split pairs back so the caller reads its own params out of the
    // same pass — parsing the query a second time is both wasted work and a
    // chance for the two passes to disagree.
    Ok((filter, filtering, pairs))
}

/// Read `offset=` (the tail cursor) out of an already-split query.
fn log_offset(pairs: &[(String, String)]) -> Result<Option<usize>, ApiError> {
    // Last wins on a repeated `offset=`, matching dagron-api's `Scope::from_pairs`
    // — one grammar must not give two answers depending on which surface you ask.
    match pairs.iter().rev().find(|(k, _)| k == "offset") {
        None => Ok(None),
        Some((_, v)) => v
            .trim()
            .parse::<usize>()
            .map(Some)
            .map_err(|_| ApiError(StatusCode::BAD_REQUEST, format!("offset must be a number, got {v:?}"))),
    }
}

/// Render a [`FilterResult`]'s lines as JSON.
fn filter_lines_json(res: &dagron_logging::logfilter::FilterResult) -> serde_json::Value {
    json!(res
        .lines
        .iter()
        .map(|l| json!({
            "n": l.n, "level": l.level.as_str(), "ts": l.ts,
            "text": l.text, "matched": l.matched,
        }))
        .collect::<Vec<_>>())
}

/// `GET /runs/{id}/tasks/{task_id}/logs[?offset=N][&<filter>]` — one task's
/// output for live tailing. With `?offset=` returns only the output past that
/// char offset plus a `next_offset` to resume from and `eof` (the task is
/// terminal); poll until `eof`. 404 if the run or task is unknown.
///
/// The filter grammar (`q`/`exclude`/`regex`/`level`/`case`/`context`/`limit`/
/// `tail`) applies *within* the returned slice, while `next_offset` keeps
/// counting the raw text — so tailing and filtering compose.
async fn task_logs(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (filter, filtering, pairs) = parse_log_filter(raw.as_deref())?;
    let offset = log_offset(&pairs)?;

    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    let tasks = db::list_tasks(&st.pool, &id).await?;
    let Some(task) = tasks.into_iter().find(|t| t.id == task_id) else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("task '{task_id}' not found in run '{id}'"),
        ));
    };

    // With `?offset=`, the log from there on, cut in the query where the row
    // holds it; else (no offset, or a log store) the whole log, cut here.
    let from_offset = match offset {
        Some(off) => crate::logs::task_log_from(&st.pool, &id, &task.id, off).await?,
        None => None,
    };
    let (slice, total) = match from_offset {
        Some(read) => read.unwrap_or_default(),
        None => {
            let full = crate::logs::task_log(&st.pool, &id, &task.id)
                .await?
                .unwrap_or_default();
            let total = full.chars().count();
            // Char-boundary slice — never splits a multibyte scalar.
            let slice = match offset {
                Some(off) if off < total => full.chars().skip(off).collect::<String>(),
                Some(_) => String::new(),
                None => full,
            };
            (slice, total)
        }
    };
    let eof = task_is_terminal(&task.status.to_string());
    let mut body = json!({
        "task_id": task.id,
        "name": task.name,
        "status": task.status.to_string(),
        "attempt": task.attempt,
        "offset": offset.unwrap_or(0).min(total),
        "next_offset": total,
        "eof": eof,
        "filtered": filtering,
        // A line with no stamp of its own was printed somewhere in this window.
        "started_at": task.scheduled_at,
        "finished_at": task.finished_at,
    });
    let obj = body.as_object_mut().expect("json! built an object");
    if filtering {
        let res = filter.apply(&slice);
        obj.insert("output".into(), json!(res.to_text()));
        obj.insert("lines".into(), filter_lines_json(&res));
        obj.insert("total".into(), json!(res.total));
        obj.insert("matched".into(), json!(res.matched));
        obj.insert("truncated".into(), json!(res.truncated));
    } else {
        // No filter asked for: the slice goes back untouched, byte for byte.
        let lines = slice.lines().count();
        obj.insert("output".into(), json!(slice));
        obj.insert("total".into(), json!(lines));
        obj.insert("matched".into(), json!(lines));
        obj.insert("truncated".into(), json!(false));
    }
    Ok(Json(body))
}

/// `GET /runs/{id}/tasks/{task_id}/attempts[?<filter>]` — the iterations
/// `task_logs` cannot show.
///
/// `task_runs.output` is singular, so a `repeat:` loop's log has only ever held
/// its most recent pass and a retried task only the attempt that passed. The
/// superseded ones are retained as a bounded tail
/// ([`dagron_core::attempt_log`]) and read here.
///
/// Separate from `task_logs` because that one polls: a reader tailing a running
/// task asks for it once a second, and a history — capped, but real — attached
/// to every poll would multiply the hot path by the size of the history.
///
/// An empty list is an answer, not a 404: a task that ran once has no
/// superseded attempts. `evicted` says whether earlier ones existed and fell
/// out of the retention window, so a history that starts at iteration 51 never
/// passes itself off as starting at 1.
async fn task_attempts(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (filter, filtering, _pairs) = parse_log_filter(raw.as_deref())?;

    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    let tasks = db::list_tasks(&st.pool, &id).await?;
    let Some(task) = tasks.into_iter().find(|t| t.id == task_id) else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("task '{task_id}' not found in run '{id}'"),
        ));
    };

    let history = db::list_task_attempts(&st.pool, &task_id).await?;
    // Numbered by the task's life: a rerun or a clear starts its attempts
    // from 1 again, and the ones before stay under the numbers they had. A
    // task one of them put back that has not started again reads the number
    // its next attempt will have, one past the last that is kept.
    let current_attempt = db::task_attempt_base(&st.pool, &task_id).await? + task.attempt.max(1);
    let evicted = history.first().is_some_and(|a| a.attempt > 1);
    let attempts = history
        .into_iter()
        .map(|a| {
            let text = a.output.unwrap_or_default();
            let mut obj = json!({
                "attempt": a.attempt,
                "reason": a.reason,
                // How the attempt had ended and when it was queued, for one a
                // rerun, a retry or a clear replaced; null for a worker's own.
                "status": a.status,
                "scheduled_at": a.scheduled_at,
                "retention_truncated": a.truncated,
                "finished_at": a.finished_at,
            });
            let o = obj.as_object_mut().expect("json! built an object");
            if filtering {
                let res = filter.apply(&text);
                o.insert("output".into(), json!(res.to_text()));
                o.insert("lines".into(), filter_lines_json(&res));
                o.insert("total".into(), json!(res.total));
                o.insert("matched".into(), json!(res.matched));
                o.insert("truncated".into(), json!(res.truncated));
            } else {
                let lines = text.lines().count();
                o.insert("total".into(), json!(lines));
                o.insert("matched".into(), json!(lines));
                o.insert("truncated".into(), json!(false));
                o.insert("output".into(), json!(text));
            }
            obj
        })
        .collect::<Vec<_>>();

    Ok(Json(json!({
        "task_id": task.id,
        "name": task.name,
        // The attempt on the row. Deliberately not in `attempts`: its output is
        // in `task_runs.output`, whole, where `task_logs` reads it.
        "current_attempt": current_attempt,
        "attempts": attempts,
        "evicted": evicted,
        "filtered": filtering,
    })))
}

/// `GET /runs/{id}/logs[?<filter>][&task=&status=]` — the **whole run's** output
/// as one attributed stream, filtered server-side.
///
/// The view for "this run failed and I don't know which task did it": one call
/// instead of one per task. `task=`/`status=` choose which task output is read;
/// the filter then chooses which of those lines survive.
///
/// Each task's log is read to at most its last
/// [`dagron_core::models::RUN_LOG_TAIL_CHARS`] characters, cut in the query and
/// starting on a line; a task read from past its start says so (`cut`, with
/// `offset` and `size` where they are known), and its lines' `n` count from
/// there. The whole of it is the task's own view.
async fn run_logs(
    State(st): State<ApiState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<serde_json::Value>, ApiError> {
    let raw = raw.unwrap_or_default();
    let (filter, filtering, pairs) = parse_log_filter(Some(&raw))?;
    let csv = |key: &str, alt: &str| -> Vec<String> {
        pairs
            .iter()
            .filter(|(k, _)| k == key || k == alt)
            .flat_map(|(_, v)| v.split(','))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };
    let want_tasks = csv("task", "tasks");
    let want_statuses = csv("status", "statuses");

    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    let limit = filter.effective_limit();
    let mut task_rollup = Vec::new();
    let mut lines: Vec<serde_json::Value> = Vec::new();
    let (mut total, mut matched, mut truncated, mut eof) = (0usize, 0usize, false, true);

    // The tasks first, without their output, then the logs of those
    // selected alone: an unselected task's log is not read. A selected
    // task's status and attempt are those read with its log, so a rerun
    // between the two reads never shows one attempt's log as another's, nor
    // ends a view (`eof`) on a status its log is not of.
    let tasks: Vec<_> = db::list_task_heads(&st.pool, &id)
        .await?
        .into_iter()
        .map(|task| {
            let status = task.status.to_string();
            let selected = (want_tasks.is_empty()
                || want_tasks
                    .iter()
                    .any(|t| *t == task.id || t.eq_ignore_ascii_case(&task.name)))
                && (want_statuses.is_empty()
                    || want_statuses.iter().any(|s| s.eq_ignore_ascii_case(&status)));
            (task, status, selected)
        })
        .collect();
    let only: Option<Vec<String>> = (!want_tasks.is_empty() || !want_statuses.is_empty()).then(|| {
        tasks
            .iter()
            .filter(|(_, _, selected)| *selected)
            .map(|(task, _, _)| task.id.clone())
            .collect()
    });
    let mut logs = crate::logs::run_logs(
        &st.pool,
        &id,
        only.as_deref(),
        dagron_core::models::RUN_LOG_TAIL_CHARS,
    )
    .await?;
    let mut any_cut = false;
    for (task, status, selected) in tasks {
        if !selected {
            task_rollup.push(json!({
                "id": task.id, "name": task.name, "status": status,
                "attempt": task.attempt, "selected": false, "total": 0, "matched": 0,
                // Reported even when unselected: the picker shows when each
                // task ran, which is half of choosing one.
                "started_at": task.scheduled_at, "finished_at": task.finished_at,
            }));
            continue;
        }
        // A task with no row by the time its log was read: nothing, whole.
        let (status, attempt, log) = match logs.remove(&task.id) {
            Some(end) => (end.status, end.attempt, end.log),
            None => (status, task.attempt, dagron_core::models::LogTail::whole(String::new())),
        };
        if !task_is_terminal(&status) {
            eof = false;
        }
        let res = filter.apply(&log.text);
        total += res.total;
        matched += res.matched;
        truncated |= res.truncated;
        any_cut |= log.cut;
        let mut rollup = json!({
            "id": task.id, "name": task.name, "status": status,
            "attempt": attempt, "selected": true,
            "total": res.total, "matched": res.matched,
            // Read from past its start: its lines before `offset` are not here.
            "cut": log.cut,
            // Most output carries no time of its own, so this window bounds
            // every line the task printed — as tight as the task was short.
            "started_at": task.scheduled_at, "finished_at": task.finished_at,
        });
        let o = rollup.as_object_mut().expect("json! built an object");
        if let Some(offset) = log.offset {
            o.insert("offset".into(), json!(offset));
        }
        if let Some(size) = log.size {
            o.insert("size".into(), json!(size));
        }
        task_rollup.push(rollup);
        // Where each line starts in the whole log: its key, where `n`,
        // counted from `offset` for a cut log, moves on as the log grows.
        let ats = log.offset.map(|from| {
            let ns: Vec<usize> = res.lines.iter().map(|l| l.n).collect();
            dagron_core::models::line_starts(&log.text, from, &ns)
        });
        for (i, l) in res.lines.iter().enumerate() {
            let mut line = json!({
                "task_id": task.id, "task": task.name, "attempt": attempt,
                "n": l.n, "level": l.level.as_str(), "ts": l.ts,
                "text": l.text, "matched": l.matched,
            });
            if let Some(ats) = &ats {
                line.as_object_mut()
                    .expect("json! built an object")
                    .insert("at".into(), json!(ats[i]));
            }
            lines.push(line);
        }
    }

    // Merge-level cap. `tail` keeps the end of the run — where a failure is.
    if lines.len() > limit {
        truncated = true;
        if filter.is_tail() {
            lines.drain(..lines.len() - limit);
        } else {
            lines.truncate(limit);
        }
    }

    Ok(Json(json!({
        "run_id": id,
        "tasks": task_rollup,
        "lines": lines,
        "total": total,
        "matched": matched,
        "truncated": truncated,
        "cut": any_cut,
        "eof": eof,
        "filtered": filtering,
        "limit": limit,
    })))
}

async fn cancel_run(
    State(st): State<ApiState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Some(did) = db::cancel_run(&st.pool, &id).await? else {
        // Either the run does not exist or it is already terminal — both are
        // "nothing to cancel" from the caller's view.
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!("run '{id}' is not running (missing or already terminal)"),
        ));
    };
    info!(
        run_id = %id, cancelled = did.cancelled, stopping = did.stopping,
        "run cancelled via API"
    );
    // `stopping`: tasks a worker holds, asked to stop. While it is not zero
    // the run reads `running`, and ends `cancelled` when their work is gone.
    Ok(Json(json!({ "run_id": id, "cancelled": true, "stopping": did.stopping })))
}

/// Optional body for `POST /runs/{id}/rerun`. `from` selects the rerun mode:
/// `"failed"` (the default), from the failed tasks; or `"all"`, the run whole,
/// what succeeded included. Task-anchored rerun (`task:<id>`) is reserved.
/// Parameter override (`params`) is offered by the dagron-api gateway, not
/// this single-binary surface.
#[derive(Debug, Deserialize, Default)]
struct RerunBody {
    #[serde(default)]
    from: Option<String>,
}

/// `POST /runs/{id}/rerun` — cascade rerun a failed/cancelled run from its
/// failure frontier: every failed/cancelled task is reset to pending and the run
/// re-armed, while succeeded tasks are left intact. With `{"from": "all"}`, an
/// ended run, one that succeeded too, is rerun whole (`db::rerun_all`), the
/// implementation dagron-api's route calls. 404 if the run is unknown, 409 if
/// it is not in a rerunnable state, or is rerun whole while a task of it still
/// owes the teardown of a remote job, 400 for an unsupported `from` mode.
async fn rerun_run(
    State(st): State<ApiState>,
    Path(id): Path<String>,
    body: Option<Json<RerunBody>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let whole = match body.as_ref().and_then(|Json(b)| b.from.as_deref()) {
        None | Some("failed") => false,
        Some("all") => true,
        Some(from) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unsupported rerun mode '{from}'; 'failed' and 'all' are supported"),
            ));
        }
    };
    let not_rerunnable = || {
        let states = if whole {
            "succeeded/failed/cancelled"
        } else {
            "failed/cancelled"
        };
        ApiError(
            StatusCode::CONFLICT,
            format!("run '{id}' is not in a rerunnable state ({states})"),
        )
    };

    let Some(run) = db::get_run(&st.pool, &id).await? else {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    };
    refuse_action_run_again(&st, &id).await?;
    let ended = matches!(run.status, RunStatus::Failed | RunStatus::Cancelled)
        || (whole && run.status == RunStatus::Succeeded);
    if !ended {
        return Err(not_rerunnable());
    }

    // The pre-check above is best-effort; `rerun_from_failed` re-checks atomically.
    // `None` means the run lost its rerunnable state in a concurrent race, so honor
    // the route contract with a 409 rather than reporting a false success.
    let reset = if whole {
        db::rerun_all(&st.pool, &id).await
    } else {
        db::rerun_from_failed(&st.pool, &id).await
    };
    let Some(reset) = reset.map_err(run_again_refusal)? else {
        return Err(not_rerunnable());
    };
    if whole {
        info!(run_id = %id, reset, "run reran whole via API");
    } else {
        info!(run_id = %id, reset, "run reran from failure via API");
    }
    Ok(Json(json!({ "run_id": id, "rerun": reset })))
}

/// Refuse running again a run compiled from an action workflow
/// (`action-plan`, `action-apply`): `409`, the body starting `action_run:`,
/// as dagron-api's run routes answer. Such a run is moved by its intent
/// alone: run again here it would read the target and dry-run (or apply)
/// under the action's ServiceAccount after its intent was withdrawn or its
/// plan's time passed. The engine's own recovery calls `db` directly and is
/// not asked. A run that is not there is let through, for the route's 404.
async fn refuse_action_run_again(st: &ApiState, id: &str) -> Result<(), ApiError> {
    let name = db::workflow_name_for_run(&st.pool, id).await?;
    if name.as_deref().is_some_and(dagron_core::action::is_reserved) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            dagron_core::action::action_run_refusal(id),
        ));
    }
    Ok(())
}

/// Refuse an approve or a reject of a gate of a run compiled from an action
/// workflow: `409`, the body starting `action_run:`. Its gate is answered
/// through its intent, by the approvers its decision named, at dagron-api,
/// which knows who asks; this API knows no caller to hold to them. A run
/// that is not there is let through, for the route's 404.
async fn refuse_action_run_gate(st: &ApiState, id: &str) -> Result<(), ApiError> {
    let name = db::workflow_name_for_run(&st.pool, id).await?;
    if name.as_deref().is_some_and(dagron_core::action::is_reserved) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            dagron_core::action::engine_action_gate_refusal(id),
        ));
    }
    Ok(())
}

/// The answer for a rerun, a retry or a clear that the datastore refused. A
/// run that had ended asks its concurrency key before it runs again, as a new
/// run does, and a full key is a `429` that says so; so is the installation's
/// cap on runs at once, where a build holds one. A run rerun whole while a
/// task of it still owes the teardown of a remote job is a `409`: it can be
/// rerun once the engine has torn the job down. Anything else is the `500` it
/// always was.
fn run_again_refusal(e: anyhow::Error) -> ApiError {
    run_again_refusal_naming(e, may_name_holders())
}

/// Whether this API's refusals at `max_active_runs` may name the runs that
/// hold the cap (`MaxActiveRunsReached::held_by`; the error's `Display`
/// never does). The engine's twin of dagron-api's `auth::may_name_holders`:
/// true while this API scopes no run reads (its callers are the
/// installation's own, and `GET /runs/{id}` answers any of them for every
/// run). Scoping its reads must decide here too.
fn may_name_holders() -> bool {
    true
}

/// [`run_again_refusal`], naming the holders or not.
fn run_again_refusal_naming(e: anyhow::Error, name_holders: bool) -> ApiError {
    if let Some(t) = e.downcast_ref::<dagron_core::models::TeardownOwed>() {
        return ApiError(StatusCode::CONFLICT, t.to_string());
    }
    if let Some(full) = e.downcast_ref::<dagron_core::models::InstallationFull>() {
        return ApiError(
            StatusCode::TOO_MANY_REQUESTS,
            format!("{full}: the run was not set running again"),
        );
    }
    match e.downcast_ref::<dagron_core::models::MaxActiveRunsReached>() {
        Some(m) => {
            let scope = m
                .key
                .as_deref()
                .map(|k| format!(" and concurrency_key '{k}'"))
                .unwrap_or_default();
            ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                format!(
                    "max_active_runs reached for workflow '{}'{scope} ({} active, cap {}){}: \
                     the run was not set running again",
                    m.name,
                    m.active,
                    m.max,
                    if name_holders { m.held_by() } else { String::new() }
                ),
            )
        }
        None => e.into(),
    }
}

/// `POST /runs/{id}/tasks/{task_id}/retry` — put one failed or cancelled task
/// back to run again. Only that task: what its failure cancelled downstream is
/// a rerun's or a clear's to bring back. Its run is set running again if it had
/// ended. 404 if the run or task is unknown, 409 if the task is not failed or
/// cancelled, 429 if the run had ended and its concurrency key is full.
async fn retry_task(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    refuse_action_run_again(&st, &id).await?;
    if !db::task_exists(&st.pool, &id, &task_id).await? {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("task '{task_id}' not found in run '{id}'"),
        ));
    }
    if !db::retry_task_from_ui(&st.pool, &task_id).await.map_err(run_again_refusal)? {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!("task '{task_id}' is not in a retryable (failed/cancelled) state"),
        ));
    }
    info!(run_id = %id, task_id = %task_id, "task retried via API");
    Ok(Json(json!({ "run_id": id, "task_id": task_id, "retried": true })))
}

/// `POST /runs/{id}/tasks/{task_id}/clear` — clear a single completed task and
/// re-run it together with its transitive downstream cone ("clear +
/// downstream"). The target and every terminal task that depends on it are reset
/// to pending and the run re-armed; already-succeeded tasks outside the cone are
/// left intact. 404 if the run or task is unknown, 409 if the task is not in a
/// terminal state (a running/pending task can't be cleared).
async fn clear_task(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    refuse_action_run_again(&st, &id).await?;
    // `None` distinguishes "unknown task" from "task not terminal"; the DB op
    // guards both under one query, so re-check the task's existence for the 404.
    match db::clear_task_with_downstream(&st.pool, &id, &task_id).await.map_err(run_again_refusal)? {
        Some(reset) => {
            info!(run_id = %id, task_id = %task_id, reset, "task cleared with downstream via API");
            Ok(Json(json!({ "run_id": id, "task_id": task_id, "cleared": reset })))
        }
        None => {
            // Disambiguate: a missing task is 404, an existing-but-active task is 409.
            let known = db::task_exists(&st.pool, &id, &task_id).await?;
            if known {
                Err(ApiError(
                    StatusCode::CONFLICT,
                    format!("task '{task_id}' is not in a clearable (completed) state"),
                ))
            } else {
                Err(ApiError(
                    StatusCode::NOT_FOUND,
                    format!("task '{task_id}' not found in run '{id}'"),
                ))
            }
        }
    }
}

/// `POST /runs/{id}/tasks/{task_id}/approve` — approve a human approval gate
/// (#19): the task succeeds and its dependents advance. 404 if the run/task is
/// unknown, 409 if the task is not awaiting approval.
async fn approve_task(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
    body: Option<Json<DecisionBody>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    resolve_approval_gate(&st, &id, &task_id, true, body.map(|b| b.0)).await
}

/// Optional body of the approve / reject endpoints. A missing body is a
/// decision with no comment, so every existing caller keeps working.
#[derive(serde::Deserialize, Default)]
struct DecisionBody {
    #[serde(default)]
    comment: Option<String>,
}

/// Body of `POST /runs/{id}/tasks/{task_id}/checkpoint`.
#[derive(serde::Deserialize)]
struct CheckpointBody {
    /// Where the task just committed its checkpoint (any URI/path the *next*
    /// attempt can read — a `DAGRON_CHECKPOINT_DIR` file, an s3:// object, …).
    uri: String,
    /// Optional progress marker (e.g. `epoch=7`, an offset) surfaced back as
    /// `DAGRON_RESUME_MARKER`.
    #[serde(default)]
    marker: Option<String>,
}

/// `POST /runs/{id}/tasks/{task_id}/checkpoint` — checkpoint-aware resume: a
/// **running** task reports the checkpoint it just committed (typically using
/// its injected `DAGRON_RUN_ID` / `DAGRON_TASK_ID` env). The pointer survives
/// retries; the next attempt is dispatched with `DAGRON_RESUME_FROM[_MARKER]`
/// so it resumes instead of restarting from zero. 404 unknown run/task, 409 if
/// the task is not running (a parked attempt cannot overwrite a newer one's
/// progress), 400 on an empty uri.
async fn checkpoint_task(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
    Json(body): Json<CheckpointBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if body.uri.trim().is_empty() {
        return Err(ApiError(StatusCode::BAD_REQUEST, "checkpoint uri must not be empty".into()));
    }
    if db::get_run(&st.pool, &id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    if db::record_task_checkpoint(&st.pool, &id, &task_id, body.uri.trim(), body.marker.as_deref())
        .await?
    {
        return Ok(Json(json!({
            "run_id": id,
            "task_id": task_id,
            "checkpoint_uri": body.uri.trim(),
            "marker": body.marker,
        })));
    }
    if db::task_exists(&st.pool, &id, &task_id).await? {
        Err(ApiError(
            StatusCode::CONFLICT,
            format!("task '{task_id}' is not running — only a live attempt may report a checkpoint"),
        ))
    } else {
        Err(ApiError(StatusCode::NOT_FOUND, format!("task '{task_id}' not found in run '{id}'")))
    }
}

/// `POST /runs/{id}/tasks/{task_id}/reject` — reject a human approval gate: the
/// task fails and its `all_success` dependents skip. Same status codes as approve.
async fn reject_task(
    State(st): State<ApiState>,
    Path((id, task_id)): Path<(String, String)>,
    body: Option<Json<DecisionBody>>,
) -> Result<Json<serde_json::Value>, ApiError> {
    resolve_approval_gate(&st, &id, &task_id, false, body.map(|b| b.0)).await
}

/// The gate rules in a stored task spec that this unauthenticated API cannot
/// honour, mirroring what the gateway checks: `approvers` limits approve and
/// reject alike; `not_triggerer` and `binds` only limit approving.
fn identity_bound_rules(input: Option<&str>, approve: bool) -> Vec<&'static str> {
    #[derive(serde::Deserialize, Default)]
    struct Gate {
        #[serde(default)]
        approvers: Vec<String>,
        #[serde(default)]
        not_triggerer: bool,
        #[serde(default)]
        binds: Vec<String>,
    }
    let g: Gate = match input.map(serde_json::from_str) {
        None => Gate::default(),
        Some(Ok(g)) => g,
        // Fail closed: rules we cannot read may be rules we would skip.
        Some(Err(_)) => return vec!["rules this API cannot read"],
    };
    let mut needs = Vec::new();
    if !g.approvers.is_empty() {
        needs.push("`approvers`");
    }
    if approve && g.not_triggerer {
        needs.push("`not_triggerer`");
    }
    if approve && !g.binds.is_empty() {
        needs.push("`binds`");
    }
    needs
}

/// This management API carries no caller identity (see the bind warning above),
/// so the decision is recorded without a `decided_by`; the authenticated
/// `dagron-api` gateway is the surface that names the approver.
async fn resolve_approval_gate(
    st: &ApiState,
    id: &str,
    task_id: &str,
    approve: bool,
    body: Option<DecisionBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    refuse_action_run_gate(st, id).await?;
    let comment = body
        .and_then(|b| b.comment)
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty());
    if let Some(c) = &comment {
        if c.chars().count() > dagron_core::dag::APPROVAL_TEXT_MAX {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("comment exceeds {} characters", dagron_core::dag::APPROVAL_TEXT_MAX),
            ));
        }
    }
    if db::get_run(&st.pool, id).await?.is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("run '{id}' not found")));
    }
    if let Some(task) = db::list_tasks(&st.pool, id).await?.into_iter().find(|t| t.id == task_id) {
        let needs = identity_bound_rules(task.input.as_deref(), approve);
        if !needs.is_empty() {
            return Err(ApiError(
                StatusCode::FORBIDDEN,
                format!(
                    "this gate sets {}, which need to know who is deciding; this API has no caller \
                     identity, so decide it through the dagron-api gateway (the console's Approvals \
                     page, or POST /api/runs/{{id}}/tasks/{{tid}}/{})",
                    needs.join(" and "),
                    if approve { "approve" } else { "reject" }
                ),
            ));
        }
    }
    if db::resolve_approval(&st.pool, id, task_id, approve, None, comment.as_deref()).await? {
        let resolution = if approve { "approved" } else { "rejected" };
        info!(run_id = %id, task_id = %task_id, resolution, "approval gate resolved via API");
        return Ok(Json(json!({
            "run_id": id, "task_id": task_id, "resolution": resolution, "comment": comment,
        })));
    }
    // Disambiguate: unknown task → 404, existing-but-not-awaiting → 409.
    if db::task_exists(&st.pool, id, task_id).await? {
        Err(ApiError(
            StatusCode::CONFLICT,
            format!("task '{task_id}' is not awaiting approval"),
        ))
    } else {
        Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("task '{task_id}' not found in run '{id}'"),
        ))
    }
}

async fn list_dead_letters(
    State(st): State<ApiState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let limit = q.limit.unwrap_or(50).clamp(1, 1000);
    let dead_letters = db::list_dead_letters(&st.pool, limit).await?;
    Ok(Json(json!({ "dead_letters": dead_letters })))
}

/// The dataset registry (data-aware scheduling): every dataset ever produced,
/// with its latest update. Feeds "what data exists and how fresh is it".
async fn list_datasets(
    State(st): State<ApiState>,
    Query(q): Query<ListQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let rows = db::list_datasets(&st.pool, limit).await?;
    let datasets: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(uri, updated_at, last_run_id, last_task, updates)| {
            json!({
                "uri": uri, "updated_at": updated_at, "last_run_id": last_run_id,
                "last_task": last_task, "updates": updates,
            })
        })
        .collect();
    Ok(Json(json!({ "datasets": datasets })))
}

/// Query for the dataset-event lineage read (`?uri=` narrows to one dataset).
#[derive(serde::Deserialize)]
struct DatasetEventsQuery {
    uri: Option<String>,
    limit: Option<i64>,
}

/// The dataset lineage ledger, newest first: which run/task updated which
/// dataset when — the cross-workflow update trail sensors and triggers key off.
async fn list_dataset_events(
    State(st): State<ApiState>,
    Query(q): Query<DatasetEventsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let rows = db::list_dataset_events(&st.pool, q.uri.as_deref(), limit).await?;
    let events: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(id, uri, workflow, run_id, task_name, source, at)| {
            json!({
                "id": id, "uri": uri, "workflow": workflow, "run_id": run_id,
                "task_name": task_name, "source": source, "at": at,
            })
        })
        .collect();
    Ok(Json(json!({ "events": events })))
}

/// Body for the external dataset-event POST (not in this build).
#[derive(serde::Deserialize)]
struct DatasetEventBody {
    uri: String,
}

/// Record an **external** dataset event — a producer outside dagron (CDC, an
/// object-store notification, another orchestrator) declaring "this dataset
/// updated", waking dataset sensors and firing `on_datasets:` triggers.
/// Not in this build, which answers with a signpost
/// (the SOURCE-connector funnel pattern) — its datasets update via `produces:`.
async fn post_dataset_event(
    State(st): State<ApiState>,
    Json(body): Json<DatasetEventBody>,
) -> Result<Json<serde_json::Value>, ApiError> {
    dagron_core::dag::validate_dataset_uri(&body.uri)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.to_string()))?;
    if !cfg!(feature = "enterprise") {
        dagron_core::metrics::record_signpost_hit(
            dagron_core::metrics::SignpostGate::ExternalDatasetEvents,
        );
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "external dataset events are not in this build — \
             https://github.com/lucheeseng827/dagron#what-this-build-does-not-do. This build \
             records dataset updates from `produces:` tasks; to signal external data, \
             run a small task that produces the dataset (see docs/DATASETS.md)."
                .to_string(),
        ));
    }
    db::record_external_dataset_event(&st.pool, &body.uri).await?;
    st.metrics.inc_dataset_updates();
    Ok(Json(json!({ "recorded": body.uri })))
}

/// Re-attempt a dead letter as a fresh run, all or nothing: the run is created
/// and the dead letter deleted in one transaction
/// (`db::create_run_from_dead_letter`), so a redrive that fails leaves the row
/// exactly as it was, with the same id and history, to redrive again. A
/// still-invalid payload is a `400`, a capacity refusal a `503`/`507` with
/// `Retry-After`, and anything else a `500`; none of them loses the row.
async fn redrive_dead_letter(
    State(st): State<ApiState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let Some(dl) = db::get_dead_letter(&st.pool, &id).await? else {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("dead letter '{id}' not found")));
    };
    // A payload named as a compiled action run is made by its intent alone:
    // `409 action_run`, as dagron-api's redrive answers (the parse below
    // would refuse the name too, as a `400` that says less). The row stays.
    if let Some(refusal) = dagron_core::action::dead_letter_action_run_refusal(&id, &dl.payload) {
        return Err(ApiError(StatusCode::CONFLICT, refusal));
    }
    // Parse before claiming so an invalid payload keeps the row for inspection.
    let dag = DagGraph::from_yaml(&dl.payload).map_err(|e| {
        ApiError(StatusCode::BAD_REQUEST, format!("dead letter still invalid: {e}"))
    })?;
    // The claim and the run commit together. Rows are never updated in place,
    // so the payload read above is the one being claimed.
    let trigger =
        dagron_core::models::RunTrigger::ops_api().from_source(format!("dead-letter:{id}"));
    let made =
        db::create_run_from_dead_letter(&st.pool, &dag, &dl.payload, &id, Some(&trigger)).await;
    let run_id = match made {
        Ok(Some(run_id)) => run_id,
        // Another redrive, or a discard, took the row first. No run here.
        Ok(None) => {
            return Err(ApiError(
                StatusCode::CONFLICT,
                format!("dead letter '{id}' was already redriven or discarded"),
            ));
        }
        Err(e) => {
            // The two capacity refusals keep their codes: 507 for the free-disk
            // floor, 503 for the workflow's run cap (concurrency, not storage).
            // Both roll the claim back, so the dead letter is still there under
            // the id that was sent. `dead_letter_id` stays in the body, and a
            // client that retries "the returned id" retries the right one.
            if let Some(low) = e.downcast_ref::<dagron_core::models::DatastoreLowOnDisk>() {
                st.metrics.inc_admission_refused_disk();
                tracing::warn!(
                    dead_letter_id = %id, free = low.free, floor = low.floor,
                    "redrive refused — datastore low on disk; dead letter kept"
                );
                return Ok((
                    StatusCode::INSUFFICIENT_STORAGE,
                    [(header::RETRY_AFTER, "1")],
                    Json(json!({
                        "error": "datastore low on disk — dead letter kept",
                        "dead_letter_id": id,
                        "free_bytes": low.free,
                        "min_free_bytes": low.floor,
                    })),
                )
                    .into_response());
            }
            if let Some(cap) = e.downcast_ref::<dagron_core::models::MaxActiveRunsReached>() {
                tracing::warn!(
                    dead_letter_id = %id, workflow = %cap.name, max = cap.max, active = cap.active,
                    "redrive refused — workflow at its active-run cap; dead letter kept"
                );
                return Ok((
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(header::RETRY_AFTER, "1")],
                    Json(json!({
                        "error": "workflow at its active-run cap — dead letter kept",
                        "dead_letter_id": id,
                        "workflow": cap.name,
                        "max_active_runs": cap.max,
                        "active_runs": cap.active,
                    })),
                )
                    .into_response());
            }
            return Err(e.into());
        }
    };
    st.metrics.inc_runs_created();
    // The row and its failure history are gone with the claim; the run keeps
    // only the payload, so the history is logged here.
    info!(
        dead_letter_id = %id, %run_id, source = %dl.source, failures = dl.failures,
        first_seen_at = %dl.first_seen_at, last_error_at = %dl.last_error_at, error = %dl.error,
        "dead letter redriven into a run"
    );
    Ok(Json(json!({ "run_id": run_id, "redriven_from": id })).into_response())
}

async fn delete_dead_letter(
    State(st): State<ApiState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !db::delete_dead_letter(&st.pool, &id).await? {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("dead letter '{id}' not found")));
    }
    info!(dead_letter_id = %id, "dead letter discarded");
    Ok(Json(json!({ "id": id, "deleted": true })))
}

// ── Error type ──────────────────────────────────────────────────────────────

/// Handler error carrying an HTTP status + message. `anyhow::Error` (e.g. a DB
/// failure) maps to `500` via `From`, so handlers can `?` their db calls and
/// only spell out the deliberate 4xx cases.
#[derive(Debug)]
struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        // Log the real cause server-side; never leak backend/infra details (SQLx,
        // IO, connection strings) to the caller.
        error!(error = ?e, "management API request failed");
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "internal server error".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The holders of a full cap are named in this API's answer only where
    /// [`may_name_holders`] says so, and never in the error as displayed (a
    /// log, an error column).
    #[test]
    fn a_refusal_names_its_holders_only_through_the_gate() {
        let refusal = || {
            let (name, max, active, waiting, key) = ("w".to_string(), 1, 1, 0, Some("k".to_string()));
            let holders = vec!["r1".to_string()];
            anyhow::Error::new(dagron_core::models::MaxActiveRunsReached::new(
                name, max, active, waiting, key, holders,
            ))
        };
        assert!(!refusal().to_string().contains("held by"), "{}", refusal());
        assert!(!format!("{:#}", refusal()).contains("r1"));
        let ApiError(code, said) = run_again_refusal_naming(refusal(), true);
        assert_eq!(code, StatusCode::TOO_MANY_REQUESTS);
        assert!(said.contains("cap 1); held by run r1: the run was not set running again"), "{said}");
        let ApiError(_, said) = run_again_refusal_naming(refusal(), false);
        assert!(!said.contains("r1"), "{said}");
        assert!(may_name_holders());
    }

    /// The embedded spec must parse and describe every route the router exposes,
    /// so `/openapi.json` can't 500 and the docs can't silently drift from the API.
    #[test]
    fn embedded_openapi_is_valid_and_covers_all_routes() {
        let spec: serde_json::Value =
            serde_yaml::from_str(OPENAPI_YAML).expect("openapi.yaml parses");
        assert_eq!(spec["openapi"], "3.0.3");
        let paths = spec["paths"].as_object().expect("paths object");
        for route in [
            "/healthz",
            "/readyz",
            "/config",
            "/metrics",
            "/openapi.yaml",
            "/openapi.json",
            "/docs",
            "/runs",
            "/runs/{id}",
            "/runs/{id}/wait",
            "/runs/{id}/logs",
            "/runs/{id}/tasks/{task_id}/logs",
            "/runs/{id}/tasks/{task_id}/attempts",
            "/runs/{id}/cancel",
            "/runs/{id}/rerun",
            "/runs/{id}/tasks/{task_id}/retry",
            "/runs/{id}/tasks/{task_id}/clear",
            "/runs/{id}/tasks/{task_id}/approve",
            "/runs/{id}/tasks/{task_id}/reject",
            "/dead-letters",
            "/dead-letters/{id}/redrive",
            "/dead-letters/{id}",
        ] {
            assert!(paths.contains_key(route), "spec missing path {route}");
        }
        // Both run mutations are documented.
        assert!(spec["paths"]["/runs"].get("post").is_some());
        assert!(spec["paths"]["/runs/{id}/cancel"].get("post").is_some());
    }

    /// Air-gap guard: `/docs` must render with no CDN, so the Swagger UI assets
    /// are served from this binary with the right content types and non-empty
    /// bodies. A regression here would silently re-break the offline docs page.
    #[tokio::test]
    async fn swagger_ui_assets_are_served_locally() {
        for (resp, want_ct) in [
            (swagger_ui_css().await, "text/css"),
            (swagger_ui_js().await, "application/javascript"),
        ] {
            assert_eq!(resp.status(), StatusCode::OK);
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            assert!(ct.starts_with(want_ct), "unexpected content-type {ct:?}");
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            assert!(!body.is_empty(), "vendored asset body is empty");
        }
    }

    /// Per-test SQLite database in a unique temp file.
    async fn temp_state(max_inflight_runs: i64) -> (ApiState, std::path::PathBuf) {
        temp_state_with(max_inflight_runs, 0).await
    }

    /// As `temp_state`, with the task cap set too.
    async fn temp_state_with(
        max_inflight_runs: i64,
        max_inflight_tasks: i64,
    ) -> (ApiState, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!("module54_api_{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        let state = ApiState {
            reads: dagron_core::replica::Reads::primary(pool.clone()),
            pool,
            metrics: Arc::new(Metrics::new()),
            max_inflight_runs,
            max_inflight_tasks,
            team_caps: Arc::new(dagron_core::inflight::TeamCaps::off()),
            admission: crate::pressure::AdmissionGate::default(),
            gauges: Arc::new(GaugeCache::new(GAUGE_CACHE_TTL, HISTORY_CACHE_TTL)),
        };
        (state, path)
    }

    /// As `temp_state`, with the gauge cache's two TTLs.
    async fn temp_state_ttls(live: Duration, history: Duration) -> (ApiState, std::path::PathBuf) {
        let (mut state, path) = temp_state(0).await;
        state.gauges = Arc::new(GaugeCache::new(live, history));
        (state, path)
    }

    const ONE_TASK_DAG: &str = "name: t\ntasks:\n  - name: a\n    command: [\"true\"]\n";

    /// SCALE_ROADMAP 0.3: the DB gauges behind `/metrics` are cached for
    /// their TTL, so a fleet of scrapers cannot turn every poll into
    /// aggregate queries. Within the TTL the cached snapshot is served even
    /// when it is not what the DB holds (proof it did not come from the DB);
    /// once the entry is older than the TTL the next call re-reads the DB.
    #[tokio::test]
    async fn metrics_snapshot_is_cached_within_ttl_and_refreshed_after() {
        let (state, path) = temp_state(0).await;

        // Poison the cache: a value no database here can produce.
        poison_cache(&state, 999).await;
        let cached = db_gauges(&state).await.unwrap();
        assert_eq!(
            cached.dead_letters, 999,
            "within the TTL the cache is served"
        );

        // Let the entry outlive a short TTL: the next call must re-read the DB.
        let (state, path2) = temp_state_ttls(Duration::from_millis(1), HISTORY_CACHE_TTL).await;
        poison_cache(&state, 999).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let fresh = db_gauges(&state).await.unwrap();
        assert_eq!(
            fresh.dead_letters, 0,
            "after the TTL the snapshot is refreshed"
        );

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&path2);
    }

    /// Both TTLs at 0, which `METRICS_CACHE_SECS=0` alone gives where
    /// `METRICS_HISTORY_CACHE_SECS` is not set (`gauge_cache_ttls`), is how
    /// a harness that changes state and then scrapes asks for fresh gauges:
    /// nothing is cached, nothing is served stale.
    #[tokio::test]
    async fn a_zero_ttl_turns_the_gauge_cache_off() {
        let (state, path) = temp_state_ttls(Duration::ZERO, Duration::ZERO).await;

        poison_cache(&state, 999).await;
        let read = db_gauges(&state).await.unwrap();
        assert_eq!(
            read.dead_letters, 0,
            "nothing may be cached when the TTL is 0"
        );

        let _ = std::fs::remove_file(&path);
    }

    /// The handler itself reads through the cache: reverting `metrics()` to a
    /// direct `status_counts` call would leave the `db_gauges` tests green but
    /// fails this one. Process counters and pool stats stay live around it,
    /// and the age of the history is said beside them.
    #[tokio::test]
    async fn the_metrics_handler_serves_the_cached_gauges() {
        let (state, path) = temp_state(0).await;

        poison_cache(&state, 999).await;

        let resp = metrics(State(state.clone())).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("\nscheduler_dead_letters 999\n"), "handler bypassed the cache:\n{text}");
        assert!(text.contains("scheduler_db_pool"), "pool stats are rendered live around the cached gauges");
        assert!(
            text.contains("\nscheduler_metrics_history_age_seconds "),
            "{text}"
        );

        let _ = std::fs::remove_file(&path);
    }

    /// The API's state and the OTLP export's, as the engine makes them
    /// ([`served`]), read one cache: what one has read the other serves,
    /// each way.
    #[tokio::test]
    async fn the_api_and_the_otlp_export_share_one_cache() {
        let (state, path) = temp_state(0).await;
        let Served { api, export } = served(
            state.pool.clone(),
            dagron_core::replica::Reads::primary(state.pool.clone()),
            Arc::new(Metrics::new()),
            0,
            0,
            Arc::new(dagron_core::inflight::TeamCaps::off()),
            crate::pressure::AdmissionGate::default(),
            GaugeCache::new(HISTORY_CACHE_TTL, HISTORY_CACHE_TTL),
        );

        poison_cache(&export, 999).await;
        assert_eq!(db_gauges(&api).await.unwrap().dead_letters, 999);
        let text = render_metrics(&export).await.unwrap();
        assert!(text.contains("\nscheduler_dead_letters 999\n"), "{text}");

        let (state, path2) = temp_state(0).await;
        let Served { api, export } = served(
            state.pool.clone(),
            dagron_core::replica::Reads::primary(state.pool.clone()),
            Arc::new(Metrics::new()),
            0,
            0,
            Arc::new(dagron_core::inflight::TeamCaps::off()),
            crate::pressure::AdmissionGate::default(),
            GaugeCache::new(HISTORY_CACHE_TTL, HISTORY_CACHE_TTL),
        );
        poison_cache(&api, 998).await;
        assert_eq!(db_gauges(&export).await.unwrap().dead_letters, 998);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&path2);
    }

    /// The gauges of what has not finished are read again once their TTL is
    /// past, while the history is served from its own cache.
    #[tokio::test]
    async fn live_gauges_refresh_while_history_is_cached() {
        let (state, path) = temp_state_ttls(Duration::from_millis(1), HISTORY_CACHE_TTL).await;
        let history = dagron_core::models::MetricsHistory {
            runs_by_status: vec![("succeeded".to_string(), 41)],
            ..Default::default()
        };
        state
            .gauges
            .read(
                || async {
                    Ok(crate::models::MetricsSnapshot {
                        dead_letters: 999,
                        ..Default::default()
                    })
                },
                || async { Ok(history) },
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;

        let read = db_gauges(&state).await.unwrap();
        assert_eq!(read.dead_letters, 0, "the live tier was read from the DB");
        assert!(
            read.runs_by_status.contains(&("succeeded".to_string(), 41)),
            "the history was served from its cache: {:?}",
            read.runs_by_status
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn metrics_cache_secs_parses_whole_seconds_with_zero_meaning_off() {
        assert_eq!(parse_gauge_cache_ttl(None), GAUGE_CACHE_TTL);
        assert_eq!(parse_gauge_cache_ttl(Some(" 30 ".into())), Duration::from_secs(30));
        assert_eq!(parse_gauge_cache_ttl(Some("0".into())), Duration::ZERO);
        assert_eq!(parse_gauge_cache_ttl(Some("soon".into())), GAUGE_CACHE_TTL);
        assert_eq!(parse_gauge_cache_ttl(Some("-1".into())), GAUGE_CACHE_TTL);
    }

    /// `METRICS_CACHE_SECS=0` alone, as `loadtest/ci/run.sh` sets it, turns
    /// both tiers off; `METRICS_HISTORY_CACHE_SECS` set is its own.
    #[test]
    fn a_zero_metrics_cache_secs_alone_turns_the_history_cache_off_too() {
        let zero = || Some("0".to_string());
        assert_eq!(
            gauge_cache_ttls(zero(), None),
            (Duration::ZERO, Duration::ZERO)
        );
        assert_eq!(
            gauge_cache_ttls(zero(), Some("300".into())),
            (Duration::ZERO, Duration::from_secs(300))
        );
        assert_eq!(
            gauge_cache_ttls(Some("10".into()), None),
            (Duration::from_secs(10), HISTORY_CACHE_TTL)
        );
        assert_eq!(
            gauge_cache_ttls(None, None),
            (GAUGE_CACHE_TTL, HISTORY_CACHE_TTL)
        );
    }

    /// Fill an empty cache with a dead-letter count the datastore cannot
    /// produce, to tell a cache hit from a re-read.
    async fn poison_cache(state: &ApiState, dead_letters: i64) {
        state
            .gauges
            .read(
                || async {
                    Ok(crate::models::MetricsSnapshot {
                        dead_letters,
                        ..Default::default()
                    })
                },
                || async { Ok(dagron_core::models::MetricsHistory::default()) },
            )
            .await
            .unwrap();
    }

    /// The fire-and-forget submit query (no synchronous wait), for tests that
    /// exercise the plain `POST /runs` path.
    fn no_wait() -> Query<SubmitQuery> {
        Query(SubmitQuery { wait: false, timeout_secs: None })
    }

    /// The admission cap sheds load with 429 once the datastore is at the
    /// in-flight ceiling, and accepts again once it drops below.
    /// A closed admission gate refuses the run with `503` and creates nothing,
    /// while an open one is invisible. The two assertions that matter are the
    /// status (a submitter must be told, not silently queued) and the run count
    /// (a refusal must not leave a half-created run behind).
    #[tokio::test]
    async fn submit_run_refuses_when_the_admission_gate_is_closed() {
        let dir = std::env::temp_dir().join(format!("module54_gate_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let gate_file = dir.join("admission");

        let (mut state, path) = temp_state(0).await;
        state.admission = crate::pressure::AdmissionGate::new(Some(gate_file.clone()));

        // No file yet → open, and the gate is invisible.
        let open = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(open.status(), StatusCode::CREATED);

        // Close it.
        std::fs::write(&gate_file, "metering_degraded").unwrap();
        let closed = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(closed.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(closed.headers().get(header::RETRY_AFTER).unwrap(), "60");
        assert_eq!(
            db::count_active_runs(&state.pool).await.unwrap(),
            1,
            "a refused submission must not create a run"
        );

        // Re-opening takes effect on the very next submission — no TTL to wait out.
        std::fs::write(&gate_file, "0").unwrap();
        let reopened = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(reopened.status(), StatusCode::CREATED);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// SCALE_ROADMAP 1.2: a page that can hold only runs made before the
    /// horizon is read from the replica while it is within it; the first
    /// page, a page that may hold a run made since, and every page while the
    /// replica is behind or its lag unknown, from the primary. `/metrics`
    /// says which, and says nothing of a replica where none is named.
    #[tokio::test]
    async fn a_page_of_old_runs_is_read_from_the_replica() {
        let (primary, path) = temp_state(0).await;
        let (replica, path2) = temp_state(0).await;
        // A run the replica holds and the primary does not, made an hour ago:
        // which pool a page was read from is whether it lists the run.
        let made = submit_run(State(replica.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(made.status(), StatusCode::CREATED);
        sqlx::query("UPDATE workflow_runs SET created_at = ?")
            .bind((chrono::Utc::now() - chrono::TimeDelta::hours(1)).to_rfc3339())
            .execute(&replica.pool)
            .await
            .unwrap();
        let state = ApiState {
            reads: dagron_core::replica::Reads::with_replica(
                primary.pool.clone(),
                replica.pool.clone(),
                Duration::from_secs(300),
            ),
            ..primary.clone()
        };
        let listed = |until: Option<String>| {
            let state = state.clone();
            async move {
                let q = ListQuery { status: None, team: None, limit: Some(10), since: None, until, cursor: None };
                let Json(page) = list_runs(State(state), Query(q)).await.unwrap();
                page["runs"].as_array().unwrap().len()
            }
        };
        let old = || Some((chrono::Utc::now() - chrono::TimeDelta::minutes(30)).to_rfc3339());

        assert_eq!(listed(old()).await, 0, "no lag sampled yet: the primary");
        state.reads.observe(Ok(Duration::from_secs(1)));
        assert_eq!(listed(old()).await, 1, "made before the horizon: the replica");
        assert_eq!(listed(None).await, 0, "the first page holds what is being made: the primary");
        let recent = Some((chrono::Utc::now() - chrono::TimeDelta::minutes(1)).to_rfc3339());
        assert_eq!(listed(recent).await, 0, "may hold a run made since the horizon: the primary");
        let text = render_metrics(&state).await.unwrap();
        assert!(text.contains("\nscheduler_db_replica_serving_history 1\n"), "{text}");
        assert!(text.contains("\nscheduler_db_replica_lag_seconds 1\n"), "{text}");

        state.reads.observe(Ok(Duration::from_secs(600)));
        assert_eq!(listed(old()).await, 0, "the replica is past the horizon: the primary");
        let text = render_metrics(&state).await.unwrap();
        assert!(text.contains("\nscheduler_db_replica_serving_history 0\n"), "{text}");
        let alone = render_metrics(&primary).await.unwrap();
        assert!(!alone.contains("scheduler_db_replica_"), "no replica named, no gauges");

        primary.pool.close().await;
        replica.pool.close().await;
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&path2);
    }

    /// `GET /runs` a page at a time: a full page names the next, the last
    /// names none, the pages together are every run once, and bounds that do
    /// not read are a `400`.
    #[tokio::test]
    async fn list_runs_pages_by_next_cursor() {
        let (state, path) = temp_state(0).await;
        for _ in 0..3 {
            let made = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
                .await
                .unwrap()
                .into_response();
            assert_eq!(made.status(), StatusCode::CREATED);
        }
        let page = |cursor: Option<String>, since: Option<&str>| ListQuery {
            status: None,
            team: None,
            limit: Some(2),
            since: since.map(str::to_string),
            until: None,
            cursor,
        };
        let Json(first) = list_runs(State(state.clone()), Query(page(None, None)))
            .await
            .unwrap();
        assert_eq!(first["runs"].as_array().unwrap().len(), 2);
        let next = first["next_cursor"].as_str().unwrap().to_string();
        let Json(second) = list_runs(State(state.clone()), Query(page(Some(next), None)))
            .await
            .unwrap();
        assert_eq!(second["runs"].as_array().unwrap().len(), 1);
        assert!(second["next_cursor"].is_null(), "{second}");
        let mut ids: Vec<&str> = first["runs"]
            .as_array()
            .unwrap()
            .iter()
            .chain(second["runs"].as_array().unwrap())
            .map(|r| r["id"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 3, "each run once");

        for (cursor, since) in [(Some("not-a-cursor".to_string()), None), (None, Some("soon"))] {
            let refused = list_runs(State(state.clone()), Query(page(cursor, since)))
                .await
                .unwrap_err();
            assert_eq!(refused.0, StatusCode::BAD_REQUEST, "{}", refused.1);
        }
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// At `MAX_INFLIGHT_RUNS` in flight the next submit is a `429` with
    /// `Retry-After: 1`, says what is in flight and which cap, and is counted.
    #[tokio::test]
    async fn submit_run_sheds_load_at_inflight_cap() {
        let (state, path) = temp_state(1).await;

        // First submit is under the cap (0 active) → 201 Created.
        let first = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(first.status(), StatusCode::CREATED);

        // That run is now active (1 >= cap of 1) → next submit is rejected 429.
        let second = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(second.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let said: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(second.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            (&said["error"], &said["active"], &said["max_inflight_runs"]),
            (&json!("too many in-flight runs"), &json!(1), &json!(1))
        );
        assert_eq!(
            state
                .metrics
                .admission_refused_inflight_runs
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A workflow that says a run over its cap waits answers `201` where it
    /// answered `429`: the run is made, reads `running` with `queued_at`,
    /// and none of its tasks advances. It is let in when the run before it
    /// has ended, and a cancel of one that waits ends it at once. A workflow
    /// that says nothing still answers `429`, and says how many are active.
    #[tokio::test]
    async fn a_run_over_a_queueing_workflow_s_cap_is_made_and_waits() {
        let (state, path) = temp_state(0).await;
        let queues = "name: deploy\nmax_active_runs: 1\nwhen_full: queue\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        let made = |yaml: &'static str| {
            let state = state.clone();
            async move {
                let resp = submit_run(State(state), no_wait(), yaml.to_string())
                    .await
                    .unwrap()
                    .into_response();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                (status, serde_json::from_slice::<serde_json::Value>(&body).unwrap())
            }
        };
        let seen = |id: String| {
            let state = state.clone();
            async move { get_run(State(state), Path(id)).await.unwrap().0 }
        };
        let (status, first) = made(queues).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, second) = made(queues).await;
        assert_eq!(status, StatusCode::CREATED, "made, where it was refused: {second}");
        let (first, second) = (
            first["run_id"].as_str().unwrap().to_string(),
            second["run_id"].as_str().unwrap().to_string(),
        );

        let waits = seen(second.clone()).await;
        assert_eq!(waits["run"]["status"], "running");
        assert!(waits["run"]["queued_at"].is_string() && waits["run"]["admitted_at"].is_null(), "{waits}");
        assert!(seen(first.clone()).await["run"]["queued_at"].is_null());
        db::advance_ready_tasks(&state.pool).await.unwrap();
        assert_eq!(seen(second.clone()).await["tasks"][0]["status"], "pending", "its task is held");
        assert_eq!(seen(first.clone()).await["tasks"][0]["status"], "ready");

        // The first is cancelled: the second is let in, and its task advances.
        let Json(did) = cancel_run(State(state.clone()), Path(first.clone())).await.unwrap();
        assert_eq!(did["cancelled"], true);
        assert_eq!(db::admit_waiting_runs(&state.pool).await.unwrap(), vec![second.clone()]);
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let let_in = seen(second.clone()).await;
        assert!(let_in["run"]["admitted_at"].is_string(), "{let_in}");
        assert_eq!(let_in["tasks"][0]["status"], "ready");

        // A third waits behind it, and a cancel of it is over at once.
        let (_, third) = made(queues).await;
        let third = third["run_id"].as_str().unwrap().to_string();
        let Json(did) = cancel_run(State(state.clone()), Path(third.clone())).await.unwrap();
        assert_eq!(did["stopping"], 0);
        assert_eq!(seen(third).await["run"]["status"], "cancelled");

        // A workflow that says nothing of a full cap refuses as it did.
        let refuses = "name: serial\nmax_active_runs: 1\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        assert_eq!(made(refuses).await.0, StatusCode::CREATED);
        let (status, said) = made(refuses).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!((&said["active"], &said["waiting"], &said["max_active_runs"]), (&json!(1), &json!(0), &json!(1)));

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The task cap bounds the dimension that costs something. `MAX_INFLIGHT_TASKS`
    /// used to reach only the IngestActor, so this path — the engine's own ops
    /// API — was capped on runs alone and a single wide submission sailed past.
    #[tokio::test]
    async fn submit_run_sheds_load_at_inflight_task_cap() {
        // Runs uncapped, tasks capped at 3.
        let (state, path) = temp_state_with(0, 3).await;
        let three = "name: wide\ntasks:\n  - name: a\n    command: [\"true\"]\n  \
                     - name: b\n    command: [\"true\"]\n  - name: c\n    command: [\"true\"]\n";

        // 0 active + 3 incoming == cap → admitted.
        let first = submit_run(State(state.clone()), no_wait(), three.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(first.status(), StatusCode::CREATED);

        // 3 active + 1 incoming > cap → rejected, even though the RUN cap is off
        // and the datastore holds only one run. No room is left, so it is
        // refused before its spec is read: how many tasks it has is not said.
        let second = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(second.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let said: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(second.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            (&said["active_tasks"], &said["run_tasks"], &said["max_inflight_tasks"]),
            (&json!(3), &json!(null), &json!(3))
        );
        let counted = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            (
                counted(&state.metrics.admission_refused_inflight_tasks),
                counted(&state.metrics.admission_refused_inflight_runs)
            ),
            (1, 0),
            "counted as a task-cap refusal"
        );

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A submission wider than the whole cap is refused on its own, rather than
    /// admitted because the datastore happened to be empty when it arrived.
    #[tokio::test]
    async fn a_single_oversized_run_cannot_slip_past_the_task_cap() {
        let (state, path) = temp_state_with(0, 2).await;
        let three = "name: wide\ntasks:\n  - name: a\n    command: [\"true\"]\n  \
                     - name: b\n    command: [\"true\"]\n  - name: c\n    command: [\"true\"]\n";
        let r = submit_run(State(state.clone()), no_wait(), three.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS, "0 active + 3 > cap of 2");
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A run far wider than the room the task cap leaves is refused while it
    /// is expanded, before it is built whole: `429`, counted as a task-cap
    /// refusal, and nothing written. A spec sent at the run cap is refused
    /// before it is read at all, so even one that would not parse is a `429`.
    #[tokio::test]
    async fn a_run_wider_than_the_room_is_refused_while_it_is_expanded() {
        let (state, path) = temp_state_with(0, 5).await;
        let items: Vec<String> = (0..1000).map(|i| format!("\"i{i}\"")).collect();
        let wide = format!(
            "name: wide\ntasks:\n  - name: t\n    command: [\"true\"]\n    with_items: [{}]\n",
            items.join(", ")
        );
        let r = submit_run(State(state.clone()), no_wait(), wide)
            .await
            .unwrap()
            .into_response();
        assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(r.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let said: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            (&said["active_tasks"], &said["run_tasks"], &said["max_inflight_tasks"]),
            (&json!(0), &json!(null), &json!(5))
        );
        let counted = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(counted(&state.metrics.admission_refused_inflight_tasks), 1);
        let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
            .fetch_one(&state.pool)
            .await
            .unwrap();
        assert_eq!(runs, 0, "nothing written");
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);

        let (state, path) = temp_state_with(1, 0).await;
        let first = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(first.status(), StatusCode::CREATED);
        let r = submit_run(State(state.clone()), no_wait(), "not: [a dag".to_string())
            .await
            .unwrap()
            .into_response();
        assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS, "at the run cap, unread");
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// SCALE_ROADMAP 1.5: a team at its cap is refused, `429`, counted, with
    /// nothing written, while another team's run is taken; a run is stored
    /// with its team, and one that names none is `default`'s.
    #[tokio::test]
    async fn a_team_at_its_cap_waits_and_another_team_does_not() {
        let (base, path) = temp_state_with(0, 0).await;
        let state = ApiState {
            team_caps: Arc::new(dagron_core::inflight::TeamCaps::parse("data:1,*:5").unwrap()),
            ..base.clone()
        };
        let of = |team: &str| format!("name: t\nteam: {team}\ntasks:\n  - name: a\n    command: [\"true\"]\n");
        let submit = |yaml: String| {
            let state = state.clone();
            async move { submit_run(State(state), no_wait(), yaml).await.unwrap().into_response() }
        };
        assert_eq!(submit(of("data")).await.status(), StatusCode::CREATED);
        let refused = submit(of("data")).await;
        assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(refused.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let said: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(refused.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            (&said["team"], &said["active"], &said["max_inflight_runs_per_team"]),
            (&json!("data"), &json!(1), &json!(1))
        );
        assert_eq!(submit(of("ml")).await.status(), StatusCode::CREATED, "another team's room");
        assert_eq!(submit(ONE_TASK_DAG.to_string()).await.status(), StatusCode::CREATED);
        assert_eq!(
            state.metrics.admission_refused_inflight_team_runs.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        let mut teams: Vec<String> = sqlx::query_scalar("SELECT team FROM workflow_runs")
            .fetch_all(&state.pool)
            .await
            .unwrap();
        teams.sort();
        assert_eq!(teams, ["data", "default", "ml"], "the refused run wrote nothing");

        // Each run is listed with its team, and the list narrows to one
        // team's; a run's detail names its team too.
        let list = |team: Option<&str>| ListQuery {
            status: None,
            team: team.map(str::to_string),
            limit: Some(10),
            since: None,
            until: None,
            cursor: None,
        };
        let Json(all) = list_runs(State(state.clone()), Query(list(None))).await.unwrap();
        let mut listed: Vec<&str> = all["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["team"].as_str().unwrap())
            .collect();
        listed.sort();
        assert_eq!(listed, ["data", "default", "ml"]);
        let Json(blank) = list_runs(State(state.clone()), Query(list(Some(" ")))).await.unwrap();
        assert_eq!(blank["runs"].as_array().unwrap().len(), 3, "an empty team is every team's");
        let Json(data) = list_runs(State(state.clone()), Query(list(Some("data")))).await.unwrap();
        let data = data["runs"].as_array().unwrap();
        assert_eq!(data.len(), 1);
        assert_eq!(data[0]["team"], "data");
        let id = data[0]["id"].as_str().unwrap().to_string();
        let Json(detail) = get_run(State(state.clone()), Path(id)).await.unwrap();
        assert_eq!(detail["run"]["team"], "data");
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A cap of 0 disables admission control — submits always pass.
    #[tokio::test]
    async fn submit_run_uncapped_when_zero() {
        let (state, path) = temp_state(0).await;
        for _ in 0..3 {
            let r = submit_run(State(state.clone()), no_wait(), ONE_TASK_DAG.to_string())
                .await
                .unwrap()
                .into_response();
            assert_eq!(r.status(), StatusCode::CREATED);
        }
        // Each is recorded as asked of this API, which has no login to name
        // anyone by.
        let records: Vec<(String, String, Option<String>, Option<String>)> =
            sqlx::query_as("SELECT kind, principal, actor, source FROM run_triggers")
                .fetch_all(&state.pool)
                .await
                .unwrap();
        assert_eq!(records.len(), 3, "a record for each run");
        for record in records {
            assert_eq!(
                record,
                ("api".to_string(), "ops-api".to_string(), None, None)
            );
        }
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A run's detail says what started it, in the gateway's own words for
    /// the record's fields; a run with no record reads `null`.
    #[tokio::test]
    async fn a_run_s_detail_says_what_started_it() {
        let (state, path) = temp_state(0).await;
        let dag = DagGraph::from_yaml(ONE_TASK_DAG).unwrap();
        let fire = dagron_core::models::RunTrigger::engine("schedule", "schedule:s1")
            .of_event("2026-01-01T00:00:00+00:00");
        let fired = db::create_run_triggered(&state.pool, &dag, ONE_TASK_DAG, &fire)
            .await
            .unwrap();
        let Json(detail) = get_run(State(state.clone()), Path(fired)).await.unwrap();
        assert_eq!(
            detail["trigger"],
            json!({
                "kind": "schedule", "principal": "engine", "actor": null, "trust": null,
                "source": "schedule:s1", "forge_host": null, "repo": null, "ref": null,
                "sha": null, "base_sha": null, "pr": null,
                "event_id": "2026-01-01T00:00:00+00:00",
            })
        );

        let old = db::create_run(&state.pool, &dag, ONE_TASK_DAG)
            .await
            .unwrap();
        let Json(detail) = get_run(State(state.clone()), Path(old)).await.unwrap();
        assert!(detail["trigger"].is_null(), "{detail}");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// `POST /runs/{id}/tasks/{tid}/clear`: clears a completed task's cone (200),
    /// and disambiguates unknown-run/unknown-task (404) from not-terminal (409).
    #[tokio::test]
    async fn clear_task_handler_paths() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: chain\ntasks:\n  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n    depends_on: [\"a\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        let tasks = db::list_tasks(&state.pool, &run_id).await.unwrap();
        let a = tasks.iter().find(|t| t.name == "a").unwrap();

        // Unknown run → 404.
        let e = clear_task(State(state.clone()), Path(("nope".into(), a.id.clone())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // Known run, unknown task → 404.
        let e = clear_task(State(state.clone()), Path((run_id.clone(), "nope".into())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // Task 'a' is pending (non-terminal) → 409.
        let e = clear_task(State(state.clone()), Path((run_id.clone(), a.id.clone())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::CONFLICT);

        // Drive the run to success, then clearing 'a' resets a + downstream b → 200.
        sqlx::query("UPDATE task_runs SET status = 'succeeded' WHERE run_id = ?")
            .bind(&run_id)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE workflow_runs SET status = 'succeeded', finished_at = '2026-01-01T00:00:00Z' WHERE id = ?")
            .bind(&run_id)
            .execute(&state.pool)
            .await
            .unwrap();
        let ok = clear_task(State(state.clone()), Path((run_id.clone(), a.id.clone())))
            .await
            .unwrap();
        assert_eq!(ok.0["cleared"], 2, "a and its downstream b are reset");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// `POST /runs/{id}/tasks/{tid}/retry`: puts a failed task back and sets its
    /// ended run running (200), tells an unknown run or task (404) from a task
    /// that is not failed (409), and keeps the attempt it replaces, numbered
    /// as the task view's `current_attempt` is.
    #[tokio::test]
    async fn retry_task_handler_paths() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: chain
tasks:
  - name: a
    command: [\"true\"]
  - name: b
    command: [\"true\"]
    depends_on: [\"a\"]
";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        let tasks = db::list_tasks(&state.pool, &run_id).await.unwrap();
        let a = tasks.iter().find(|t| t.name == "a").unwrap();

        let e = retry_task(State(state.clone()), Path(("nope".into(), a.id.clone())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);
        let e = retry_task(State(state.clone()), Path((run_id.clone(), "nope".into())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);
        // 'a' is pending → 409.
        let e = retry_task(State(state.clone()), Path((run_id.clone(), a.id.clone())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::CONFLICT);

        sqlx::query("UPDATE task_runs SET status = 'failed', attempt = 1, output = 'boom' WHERE id = ?")
            .bind(&a.id)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE workflow_runs SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' WHERE id = ?")
            .bind(&run_id)
            .execute(&state.pool)
            .await
            .unwrap();
        let ok = retry_task(State(state.clone()), Path((run_id.clone(), a.id.clone())))
            .await
            .unwrap();
        assert_eq!(ok.0["retried"], true);
        let run = db::get_run(&state.pool, &run_id).await.unwrap().unwrap();
        assert_eq!(run.status.to_string(), "running");

        let history = task_attempts(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(None),
        )
        .await
        .unwrap();
        assert_eq!(history.0["current_attempt"], 1);
        assert_eq!(history.0["attempts"][0]["reason"], "retry");
        assert_eq!(history.0["attempts"][0]["status"], "failed");
        assert_eq!(history.0["attempts"][0]["output"], "boom");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A rerun of an ended run whose concurrency key is full is a 429 that
    /// names the workflow, as a new run of the key is refused, and not a 500.
    #[tokio::test]
    async fn a_rerun_of_a_full_concurrency_key_is_a_429() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: serial
max_active_runs: 1
tasks:
  - name: a
    command: [\"true\"]
";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let older = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        sqlx::query("UPDATE task_runs SET status = 'failed', attempt = 1 WHERE run_id = ?")
            .bind(&older)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE workflow_runs SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' WHERE id = ?")
            .bind(&older)
            .execute(&state.pool)
            .await
            .unwrap();
        // The key's next run holds it.
        db::create_run(&state.pool, &dag, yaml).await.unwrap();

        let e = rerun_run(State(state.clone()), Path(older.clone()), None).await.unwrap_err();
        assert_eq!(e.0, StatusCode::TOO_MANY_REQUESTS, "{}", e.1);
        assert!(e.1.contains("serial"), "{}", e.1);
        let all = || {
            Some(Json(RerunBody {
                from: Some("all".into()),
            }))
        };
        let e = rerun_run(State(state.clone()), Path(older.clone()), all())
            .await
            .unwrap_err();
        assert_eq!(
            e.0,
            StatusCode::TOO_MANY_REQUESTS,
            "a whole rerun too: {}",
            e.1
        );
        let run = db::get_run(&state.pool, &older).await.unwrap().unwrap();
        assert_eq!(run.status.to_string(), "failed", "nothing was written");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// `{"from": "all"}` reruns a run whole, one that succeeded too, through
    /// the implementation dagron-api's route calls. Without it, a run that
    /// succeeded is none to rerun; with a mode there is not, the answer is a
    /// 400.
    #[tokio::test]
    async fn a_whole_rerun_reruns_a_run_that_succeeded() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: twice
tasks:
  - name: a
    command: [\"true\"]
  - name: b
    command: [\"true\"]
    depends_on: [a]
";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        sqlx::query("UPDATE task_runs SET status = 'succeeded', attempt = 1 WHERE run_id = ?")
            .bind(&run_id)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE workflow_runs SET status = 'succeeded', finished_at = '2026-01-01T00:00:00Z' WHERE id = ?")
            .bind(&run_id)
            .execute(&state.pool)
            .await
            .unwrap();
        let mode = |from: &str| {
            Some(Json(RerunBody {
                from: Some(from.into()),
            }))
        };

        let e = rerun_run(State(state.clone()), Path(run_id.clone()), None)
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::CONFLICT, "{}", e.1);
        let e = rerun_run(State(state.clone()), Path(run_id.clone()), mode("task:a"))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::BAD_REQUEST, "{}", e.1);

        let ok = rerun_run(State(state.clone()), Path(run_id.clone()), mode("all"))
            .await
            .unwrap();
        assert_eq!(ok.0["rerun"], 2);
        let run = db::get_run(&state.pool, &run_id).await.unwrap().unwrap();
        assert_eq!(run.status.to_string(), "running");
        let statuses: Vec<String> = db::list_tasks(&state.pool, &run_id)
            .await
            .unwrap()
            .iter()
            .map(|t| t.status.to_string())
            .collect();
        assert_eq!(statuses, ["pending", "pending"]);

        let e = rerun_run(State(state.clone()), Path(run_id.clone()), mode("all"))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::CONFLICT, "running: {}", e.1);
        assert!(e.1.ends_with("(succeeded/failed/cancelled)"), "{}", e.1);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Synchronous invocation (#15): `GET /runs/{id}/wait` returns the run's
    /// result once terminal (result = the `result_from` task's output), 404s on an
    /// unknown run, and returns `finished:false` on a timed-out wait.
    #[tokio::test]
    async fn wait_run_returns_result_and_times_out() {
        let (state, path) = temp_state(0).await;

        // Unknown run → 404.
        let e = wait_run(
            State(state.clone()),
            Path("nope".into()),
            Query(WaitQuery { timeout_secs: Some(1) }),
        )
        .await
        .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // A run whose result_from task succeeded returns that task's output.
        let yaml = "name: fn\nresult_from: a\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        // Drive it: task a succeeds with an output, reap finalizes → run output set.
        db::advance_ready_tasks(&state.pool).await.unwrap();
        for t in db::claim_ready(&state.pool, "w", 10).await.unwrap() {
            db::mark_task_succeeded(&state.pool, &t.id, "w", t.version + 1, Some("42".into()))
                .await
                .unwrap();
        }
        db::reap_completed_runs(&state.pool).await.unwrap();

        let done = wait_run(
            State(state.clone()),
            Path(run_id.clone()),
            Query(WaitQuery { timeout_secs: Some(2) }),
        )
        .await
        .unwrap();
        assert_eq!(done.0["status"], "succeeded");
        assert_eq!(done.0["finished"], true);
        assert_eq!(done.0["result"], "42");

        // A still-running run times out with finished:false (not an error).
        let run2 = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        let pending = wait_run(
            State(state.clone()),
            Path(run2.clone()),
            Query(WaitQuery { timeout_secs: Some(1) }),
        )
        .await
        .unwrap();
        assert_eq!(pending.0["finished"], false);
        assert_eq!(pending.0["status"], "running");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Live-log tail (#17): `GET /runs/{id}/tasks/{tid}/logs` returns the full
    /// output, an `?offset=` slice with a `next_offset` to resume from, `eof`
    /// tracking terminality, and 404 for unknown run/task.
    #[tokio::test]
    async fn task_logs_tails_from_offset() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();

        // Unknown run → 404.
        let e = task_logs(
            State(state.clone()),
            Path(("nope".into(), "x".into())),
            RawQuery(None),
        )
        .await
        .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // Claim task a (→ running) and stream two chunks.
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let claimed = db::claim_ready(&state.pool, "w", 10).await.unwrap();
        let a = &claimed[0];
        let fence = a.version + 1; // claim bumped the row's version
        db::append_task_output(&state.pool, &a.id, fence, "hello\n", true).await.unwrap();
        db::append_task_output(&state.pool, &a.id, fence, "world\n", false).await.unwrap();

        // Unknown task → 404.
        let e = task_logs(
            State(state.clone()),
            Path((run_id.clone(), "nope".into())),
            RawQuery(None),
        )
        .await
        .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // No offset → full output; running task → eof false.
        let full = task_logs(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(None),
        )
        .await
        .unwrap();
        assert_eq!(full.0["output"], "hello\nworld\n");
        assert_eq!(full.0["eof"], false);
        let total = full.0["next_offset"].as_u64().unwrap();
        assert_eq!(total, 12);

        // Resume from the first line's length → only the tail is returned.
        let tail = task_logs(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(Some("offset=6".into())),
        )
        .await
        .unwrap();
        assert_eq!(tail.0["output"], "world\n");
        assert_eq!(tail.0["offset"], 6);

        // Finalize → eof true.
        assert!(db::mark_task_succeeded(&state.pool, &a.id, "w", fence, Some("done".into()))
            .await
            .unwrap());
        let done = task_logs(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(None),
        )
        .await
        .unwrap();
        assert_eq!(done.0["eof"], true);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// R8: a tail from `?offset=`, cut in the query, is the whole log's
    /// characters from there, multi-byte ones included, with the same
    /// offsets as a read of the whole log, and nothing past the end.
    #[tokio::test]
    async fn task_logs_from_an_offset_are_cut_in_the_query() {
        let (state, path) = temp_state(0).await;
        let dag = DagGraph::from_yaml(ONE_TASK_DAG).unwrap();
        let run_id = db::create_run(&state.pool, &dag, ONE_TASK_DAG)
            .await
            .unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let a = db::claim_ready(&state.pool, "w", 10)
            .await
            .unwrap()
            .remove(0);
        let log = "héllo wörld\n日本語のログ ✓\nERROR end é";
        db::append_task_output(&state.pool, &a.id, a.version + 1, log, true)
            .await
            .unwrap();
        let size = log.chars().count();
        for off in [0, 1, 2, 5, 12, 13, size - 1, size, size + 10] {
            let got = task_logs(
                State(state.clone()),
                Path((run_id.clone(), a.id.clone())),
                RawQuery(Some(format!("offset={off}"))),
            )
            .await
            .unwrap()
            .0;
            let want: String = log.chars().skip(off).collect();
            assert_eq!(got["output"], want, "{off}");
            assert_eq!(got["offset"], off.min(size), "{off}");
            assert_eq!(got["next_offset"], size, "{off}");
            assert_eq!(got["total"], want.lines().count(), "{off}");
        }
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The iteration history: three passes of a loop, all three readable,
    /// numbered, and labelled as loop passes rather than failures.
    ///
    /// The end-to-end version of what `db::sqlite`'s retention tests prove in
    /// the datastore — this one proves the route actually serves them, and that
    /// the pass still running is reported as `current_attempt` rather than
    /// being duplicated into the list.
    #[tokio::test]
    async fn task_attempts_serves_every_iteration_not_just_the_last() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: poll\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();

        db::advance_ready_tasks(&state.pool).await.unwrap();
        let task_id = db::claim_ready(&state.pool, "w", 10).await.unwrap()[0].id.clone();

        // Three loop passes, each superseding the last — the shape the engine
        // drives when `repeat.until` has not held yet.
        for i in 1..=3 {
            let fence: i64 =
                sqlx::query_scalar("SELECT version FROM task_runs WHERE id = ?")
                    .bind(&task_id)
                    .fetch_one(&state.pool)
                    .await
                    .unwrap();
            assert!(db::retry_task(
                &state.pool,
                &task_id,
                "w",
                fence,
                Some(format!("pass {i}\n")),
                chrono::Utc::now().to_rfc3339(),
                dagron_core::attempt_log::AttemptEnd::Iteration,
            )
            .await
            .unwrap());
            sqlx::query("UPDATE task_runs SET scheduled_at = NULL WHERE id = ?")
                .bind(&task_id)
                .execute(&state.pool)
                .await
                .unwrap();
            db::advance_ready_tasks(&state.pool).await.unwrap();
            db::claim_ready(&state.pool, "w", 10).await.unwrap();
        }

        // Unknown run / unknown task still 404 rather than an empty history.
        assert_eq!(
            task_attempts(State(state.clone()), Path(("nope".into(), task_id.clone())), RawQuery(None))
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            task_attempts(State(state.clone()), Path((run_id.clone(), "nope".into())), RawQuery(None))
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );

        let body = task_attempts(
            State(state.clone()),
            Path((run_id.clone(), task_id.clone())),
            RawQuery(None),
        )
        .await
        .unwrap();
        let attempts = body.0["attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 3, "every superseded pass, not just the last");
        for (i, a) in attempts.iter().enumerate() {
            assert_eq!(a["attempt"], (i + 1) as i64);
            assert_eq!(a["output"], format!("pass {}\n", i + 1));
            assert_eq!(a["reason"], "iteration", "a loop pass, not a failure");
        }
        assert_eq!(body.0["current_attempt"], 4, "the pass now running is not in the list");
        assert_eq!(body.0["evicted"], false, "nothing fell out of the window");
        assert_eq!(body.0["filtered"], false);

        // The filter grammar means the same thing here as on the log views.
        let filtered = task_attempts(
            State(state.clone()),
            Path((run_id.clone(), task_id.clone())),
            RawQuery(Some("q=pass 2".into())),
        )
        .await
        .unwrap();
        assert_eq!(filtered.0["filtered"], true);
        let matched: i64 = filtered.0["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["matched"].as_i64().unwrap())
            .sum();
        assert_eq!(matched, 1, "one pass matched, and the others still report zero");

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// N1: the engine's run detail carries the end of each task's output, as
    /// dagron-api's does, with its whole length and whether it was cut.
    #[tokio::test]
    async fn run_detail_carries_the_end_of_a_long_output() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let tail = dagron_core::models::TASK_OUTPUT_TAIL_CHARS;
        let long = "é".repeat(tail + 10) + "END";
        // A task's `output` is set as it ends; written here as it would be.
        for t in db::claim_ready(&state.pool, "w", 10).await.unwrap() {
            let body = if t.name == "a" { long.as_str() } else { "ok" };
            sqlx::query("UPDATE task_runs SET output = ? WHERE id = ?")
                .bind(body)
                .bind(&t.id)
                .execute(&state.pool)
                .await
                .unwrap();
        }
        let detail = get_run(State(state.clone()), Path(run_id)).await.unwrap().0;
        let task = |name: &str| {
            detail["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"] == name)
                .unwrap()
                .clone()
        };
        let a = task("a");
        let shown = a["output"].as_str().unwrap();
        assert_eq!(shown.chars().count(), tail);
        assert!(shown.ends_with("END") && long.ends_with(shown));
        assert_eq!(a["output_chars"], tail + 13);
        assert_eq!(a["output_truncated"], true);
        let b = task("b");
        assert_eq!(
            (
                b["output"].as_str(),
                b["output_chars"].as_u64(),
                b["output_truncated"].as_bool()
            ),
            (Some("ok"), Some(2), Some(false))
        );
        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The **workflow** log view: `GET /runs/{id}/logs` merges every task's
    /// output into one attributed stream, and the shared filter grammar narrows
    /// it. This is the end-to-end check that the filter, the per-task rollup and
    /// the merge-level cap agree with each other over real datastore rows.
    #[tokio::test]
    async fn run_logs_merges_and_filters_every_task() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: a\n    command: [\"true\"]\n  - name: b\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();

        // Unknown run → 404 (not an empty stream, which would read as "quiet run").
        let e = run_logs(State(state.clone()), Path("nope".into()), RawQuery(None))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::NOT_FOUND);

        // Give both tasks output: one clean, one with an error line.
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let claimed = db::claim_ready(&state.pool, "w", 10).await.unwrap();
        assert_eq!(claimed.len(), 2, "both tasks are independent and ready");
        for t in &claimed {
            let fence = t.version + 1;
            let body = if t.name == "a" {
                "starting a\nrows=10\n"
            } else {
                "starting b\nERROR upstream timeout\n"
            };
            db::append_task_output(&state.pool, &t.id, fence, body, true).await.unwrap();
        }

        // Unfiltered: every line from every task, attributed, and `filtered` false.
        let all = run_logs(State(state.clone()), Path(run_id.clone()), RawQuery(None))
            .await
            .unwrap();
        assert_eq!(all.0["total"], 4);
        assert_eq!(all.0["lines"].as_array().unwrap().len(), 4);
        assert_eq!(all.0["filtered"], false);
        assert_eq!(all.0["eof"], false, "both tasks are still running");
        assert_eq!(all.0["tasks"].as_array().unwrap().len(), 2);
        let names: Vec<&str> =
            all.0["lines"].as_array().unwrap().iter().map(|l| l["task"].as_str().unwrap()).collect();
        assert!(names.contains(&"a") && names.contains(&"b"), "both tasks contribute lines");

        // Filtered by inferred level: only the error line survives, and `total`
        // still reports every raw line so the view can say what it hid.
        let errs = run_logs(
            State(state.clone()),
            Path(run_id.clone()),
            RawQuery(Some("level=error".into())),
        )
        .await
        .unwrap();
        assert_eq!(errs.0["filtered"], true);
        assert_eq!(errs.0["matched"], 1);
        assert_eq!(errs.0["total"], 4);
        let lines = errs.0["lines"].as_array().unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["task"], "b");
        assert_eq!(lines[0]["level"], "error");

        // Scoping to a task excludes the other entirely — its output isn't even
        // read, which is why its rollup reports zero rather than its real count.
        let only_a =
            run_logs(State(state.clone()), Path(run_id.clone()), RawQuery(Some("task=a".into())))
                .await
                .unwrap();
        assert_eq!(only_a.0["total"], 2);
        let rollup = only_a.0["tasks"].as_array().unwrap();
        let b = rollup.iter().find(|t| t["name"] == "b").unwrap();
        assert_eq!(b["selected"], false);
        assert_eq!(b["total"], 0);

        // A bad regex is the caller's typo → 400 naming the reason, never a
        // silently-unfiltered response.
        let e = run_logs(State(state.clone()), Path(run_id.clone()), RawQuery(Some("regex=%5B".into())))
            .await
            .unwrap_err();
        assert_eq!(e.0, StatusCode::BAD_REQUEST);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// R8: the run-wide view reads the end of a long log, cut in the query,
    /// from a line's start, and says so (`cut`, `offset`, `size`); a short
    /// log whole. Its lines count from where the read began.
    #[tokio::test]
    async fn run_logs_reads_the_end_of_a_long_log_and_says_so() {
        use dagron_core::models::RUN_LOG_TAIL_CHARS as N;
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: big\n    command: [\"true\"]\n  - name: small\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let claimed = db::claim_ready(&state.pool, "w", 10).await.unwrap();
        // 13 characters a line, 14 bytes.
        let line = |i: usize| format!("lïne {i:07}");
        let lines = N / 13 + 9000;
        let long: String = (0..lines).map(|i| line(i) + "\n").collect();
        let size = long.chars().count();
        for t in &claimed {
            let body = if t.name == "big" {
                long.as_str()
            } else {
                "ok\n"
            };
            db::append_task_output(&state.pool, &t.id, t.version + 1, body, true)
                .await
                .unwrap();
        }

        let all = run_logs(State(state.clone()), Path(run_id.clone()), RawQuery(None))
            .await
            .unwrap()
            .0;
        assert_eq!(all["cut"], true);
        let tasks = all["tasks"].as_array().unwrap();
        let big = tasks.iter().find(|t| t["name"] == "big").unwrap();
        let offset = big["offset"].as_u64().unwrap() as usize;
        assert_eq!(big["cut"], true);
        assert_eq!(big["size"], size);
        assert!(offset > 0 && size - offset <= N);
        assert_eq!(offset % 13, 0, "a line's start");
        assert_eq!(big["total"], (size - offset) / 13);
        let small = tasks.iter().find(|t| t["name"] == "small").unwrap();
        assert_eq!(
            (&small["cut"], &small["offset"], &small["size"]),
            (&json!(false), &json!(0), &json!(3))
        );
        let first = all["lines"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["task"] == "big")
            .unwrap();
        assert_eq!(first["text"], line(offset / 13));
        assert_eq!(first["n"], 1);
        // Its key: where it starts in the whole log.
        assert_eq!(first["at"], offset);

        // The end, through the filter; a line before it is not read.
        let end = run_logs(
            State(state.clone()),
            Path(run_id.clone()),
            RawQuery(Some("task=big&tail=true&limit=1".into())),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(end["lines"][0]["text"], line(lines - 1));
        assert_eq!(end["lines"][0]["at"], (lines - 1) * 13);
        let before = run_logs(
            State(state.clone()),
            Path(run_id.clone()),
            RawQuery(Some(format!("q={}", &line(1)[6..]))),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(before["matched"], 0);

        // A view of the small task alone reads its log and not the big one's.
        let small_id = claimed.iter().find(|t| t.name == "small").unwrap().id.clone();
        let only = [small_id.clone()];
        let read = crate::logs::run_logs(&state.pool, &run_id, Some(&only), N)
            .await
            .unwrap();
        assert_eq!(read.keys().collect::<Vec<_>>(), vec![&small_id]);
        let one = run_logs(
            State(state.clone()),
            Path(run_id.clone()),
            RawQuery(Some("task=small".into())),
        )
        .await
        .unwrap()
        .0;
        assert_eq!((&one["cut"], &one["total"]), (&json!(false), &json!(1)));
        let big = one["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "big")
            .unwrap();
        assert_eq!((&big["selected"], &big["total"]), (&json!(false), &json!(0)));

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Tailing and filtering compose: the filter applies *within* the `?offset=`
    /// slice while `next_offset` keeps counting the raw text, so a filtered tail
    /// neither loses nor repeats output.
    #[tokio::test]
    async fn task_logs_filter_applies_within_the_tailed_slice() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: t\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let claimed = db::claim_ready(&state.pool, "w", 10).await.unwrap();
        let a = &claimed[0];
        let fence = a.version + 1;
        db::append_task_output(&state.pool, &a.id, fence, "line one\nERROR first\n", true)
            .await
            .unwrap();

        let first = task_logs(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(Some("level=error".into())),
        )
        .await
        .unwrap();
        assert_eq!(first.0["output"], "ERROR first\n");
        assert_eq!(first.0["matched"], 1);
        assert_eq!(first.0["total"], 2, "total counts the raw slice, not the matches");
        // The cursor advances over the RAW text — all 21 chars, not the 12 kept.
        let cursor = first.0["next_offset"].as_u64().unwrap();
        assert_eq!(cursor, 21);

        // More output arrives; tailing from the cursor with the filter still set
        // returns only the new matching line.
        db::append_task_output(&state.pool, &a.id, fence, "line three\nERROR second\n", false)
            .await
            .unwrap();
        let tail = task_logs(
            State(state.clone()),
            Path((run_id.clone(), a.id.clone())),
            RawQuery(Some(format!("offset={cursor}&level=error"))),
        )
        .await
        .unwrap();
        assert_eq!(tail.0["output"], "ERROR second\n");
        assert_eq!(tail.0["lines"].as_array().unwrap().len(), 1);
        // Line numbers are positions in the slice, and the cursor keeps climbing.
        assert!(tail.0["next_offset"].as_u64().unwrap() > cursor);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Approval gate handlers (#19): approve resolves an `awaiting_approval` gate
    /// (200), and unknown run/task (404) and not-awaiting (409) are disambiguated.
    #[tokio::test]
    async fn approve_reject_handler_paths() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: appr\ntasks:\n  - name: build\n    command: [\"true\"]\n  - name: gate\n    type: approval\n    depends_on: [build]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        let gate_id = db::list_tasks(&state.pool, &run_id)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.name == "gate")
            .unwrap()
            .id;

        // Unknown run → 404.
        assert_eq!(
            approve_task(State(state.clone()), Path(("nope".into(), gate_id.clone())), None)
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        // Unknown task → 404.
        assert_eq!(
            approve_task(State(state.clone()), Path((run_id.clone(), "nope".into())), None)
                .await
                .unwrap_err()
                .0,
            StatusCode::NOT_FOUND
        );
        // The gate is still `pending` (build hasn't run) → not awaiting → 409.
        assert_eq!(
            approve_task(State(state.clone()), Path((run_id.clone(), gate_id.clone())), None)
                .await
                .unwrap_err()
                .0,
            StatusCode::CONFLICT
        );

        // Drive build to success and advance so the gate parks in awaiting_approval.
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let build = db::claim_ready(&state.pool, "w", 10).await.unwrap();
        db::mark_task_succeeded(&state.pool, &build[0].id, "w", build[0].version + 1, None)
            .await
            .unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();

        // Oversized comment → 400 before anything is written.
        let long = Some(Json(DecisionBody { comment: Some("x".repeat(dagron_core::dag::APPROVAL_TEXT_MAX + 1)) }));
        assert_eq!(
            approve_task(State(state.clone()), Path((run_id.clone(), gate_id.clone())), long)
                .await
                .unwrap_err()
                .0,
            StatusCode::BAD_REQUEST
        );

        // Approve with a comment → 200, and the reason is stored on the gate.
        let with_comment = Some(Json(DecisionBody { comment: Some("  plan reviewed  ".into()) }));
        let ok = approve_task(State(state.clone()), Path((run_id.clone(), gate_id.clone())), with_comment)
            .await
            .unwrap();
        assert_eq!(ok.0["comment"], "plan reviewed");
        let gate = db::list_tasks(&state.pool, &run_id)
            .await
            .unwrap()
            .into_iter()
            .find(|t| t.id == gate_id)
            .unwrap();
        assert_eq!(gate.decision_comment.as_deref(), Some("plan reviewed"));
        assert_eq!(gate.decided_by, None, "the unauthenticated engine API records no identity");
        // Re-approving is now 409 (already resolved).
        assert_eq!(
            approve_task(State(state.clone()), Path((run_id.clone(), gate_id.clone())), None)
                .await
                .unwrap_err()
                .0,
            StatusCode::CONFLICT
        );

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A gate that names who may decide it cannot be decided here: this API has
    /// no caller identity. `approvers` blocks both decisions, `not_triggerer`
    /// and `binds` only approving; a plain gate is unaffected.
    #[tokio::test]
    async fn identity_bound_gates_are_refused_without_an_identity() {
        let (state, path) = temp_state(0).await;
        let yaml = "name: guarded\ntasks:\n  \
            - { name: listed, type: approval, approvers: [\"ops@example.com\"] }\n  \
            - { name: own, type: approval, not_triggerer: true }\n  \
            - { name: pinned, type: approval, binds: [\"plan/tfplan\"] }\n  \
            - { name: plain, type: approval }\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let run_id = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        db::advance_ready_tasks(&state.pool).await.unwrap();
        let ids: std::collections::HashMap<String, String> = db::list_tasks(&state.pool, &run_id)
            .await
            .unwrap()
            .into_iter()
            .map(|t| (t.name, t.id))
            .collect();
        let decide = |name: &str, approve: bool| {
            let p = Path((run_id.clone(), ids[name].clone()));
            let st = State(state.clone());
            async move {
                if approve { approve_task(st, p, None).await } else { reject_task(st, p, None).await }
            }
        };

        let e = decide("listed", true).await.unwrap_err();
        assert_eq!(e.0, StatusCode::FORBIDDEN);
        assert!(e.1.contains("`approvers`") && e.1.contains("dagron-api gateway"), "{}", e.1);
        assert_eq!(decide("listed", false).await.unwrap_err().0, StatusCode::FORBIDDEN);

        let e = decide("own", true).await.unwrap_err();
        assert!(e.1.contains("`not_triggerer`"), "{}", e.1);
        let e = decide("pinned", true).await.unwrap_err();
        assert!(e.1.contains("`binds`"), "{}", e.1);

        // Refused gates stay parked for the gateway to decide.
        let parked = db::list_tasks(&state.pool, &run_id).await.unwrap();
        for name in ["listed", "own", "pinned"] {
            let t = parked.iter().find(|t| t.name == name).unwrap();
            assert_eq!(t.status, dagron_core::models::TaskStatus::AwaitingApproval, "{name}");
        }

        // Rejecting is not what `not_triggerer` or `binds` guard, and a plain gate is untouched.
        assert!(decide("own", false).await.is_ok());
        assert!(decide("pinned", false).await.is_ok());
        assert!(decide("plain", true).await.is_ok());

        assert_eq!(identity_bound_rules(Some("{not json"), false), vec!["rules this API cannot read"]);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Every run in the test's datastore.
    async fn run_count(state: &ApiState) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
            .fetch_one(&state.pool)
            .await
            .unwrap()
    }

    /// A redrive refused inside the claiming transaction (the workflow's run
    /// cap) leaves the dead letter exactly as it was and answers with the same
    /// id to retry. The old handler deleted the row first and re-parked the
    /// payload under a new id, with the refusal as its error and fresh
    /// timestamps. Once the slot frees, the same id redrives, and a repeat is
    /// a `404` with no second run.
    #[tokio::test]
    async fn a_refused_redrive_keeps_the_dead_letter() {
        let (state, path) = temp_state(0).await;
        let yaml =
            "name: capped\nmax_active_runs: 1\ntasks:\n  - name: a\n    command: [\"true\"]\n";
        let dag = DagGraph::from_yaml(yaml).unwrap();
        let blocker = db::create_run(&state.pool, &dag, yaml).await.unwrap();
        let id = db::record_dead_letter(&state.pool, yaml, "transient", "redis", 3).await.unwrap();
        let parked =
            serde_json::to_value(db::get_dead_letter(&state.pool, &id).await.unwrap()).unwrap();

        let Ok(refused) = redrive_dead_letter(State(state.clone()), Path(id.clone())).await else {
            panic!("a run-cap refusal is an answer, not an error");
        };
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let body = axum::body::to_bytes(refused.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["dead_letter_id"], id, "the id to retry is the one that was sent");
        assert_eq!(
            serde_json::to_value(db::get_dead_letter(&state.pool, &id).await.unwrap()).unwrap(),
            parked,
            "the claim rolled back: same row, same history"
        );
        assert_eq!(run_count(&state).await, 1, "only the blocker");

        sqlx::query("UPDATE workflow_runs SET status = 'succeeded' WHERE id = ?")
            .bind(&blocker)
            .execute(&state.pool)
            .await
            .unwrap();
        let Ok(done) = redrive_dead_letter(State(state.clone()), Path(id.clone())).await else {
            panic!("the slot is free, so the same id must redrive");
        };
        assert_eq!(done.status(), StatusCode::OK);
        let body = axum::body::to_bytes(done.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["redriven_from"], id);
        assert!(db::get_dead_letter(&state.pool, &id).await.unwrap().is_none());

        let Err(ApiError(status, _)) =
            redrive_dead_letter(State(state.clone()), Path(id.clone())).await
        else {
            panic!("a consumed dead letter must not redrive twice");
        };
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(run_count(&state).await, 2);

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// Redrives racing on one id make one run. SQLite serializes them on its
    /// single connection, so each loser either loses the claim (`409`) or finds
    /// the row already gone (`404`); exactly one wins either way.
    #[tokio::test]
    async fn concurrent_redrives_make_one_run() {
        let (state, path) = temp_state(0).await;
        let id = db::record_dead_letter(&state.pool, ONE_TASK_DAG, "transient", "redis", 1)
            .await
            .unwrap();
        let racers: Vec<_> = (0..8)
            .map(|_| {
                let (state, id) = (state.clone(), id.clone());
                tokio::spawn(async move { redrive_dead_letter(State(state), Path(id)).await })
            })
            .collect();
        let mut won = 0;
        for racer in racers {
            match racer.await.unwrap() {
                Ok(resp) => {
                    assert_eq!(resp.status(), StatusCode::OK);
                    won += 1;
                }
                Err(ApiError(status, msg)) => assert!(
                    matches!(status, StatusCode::CONFLICT | StatusCode::NOT_FOUND),
                    "{status}: {msg}"
                ),
            }
        }
        assert_eq!(won, 1, "exactly one redrive wins the claim");
        assert_eq!(run_count(&state).await, 1);
        assert!(db::get_dead_letter(&state.pool, &id).await.unwrap().is_none());
        // The one run is recorded as a redrive of that dead letter.
        let record: (String, String, Option<String>) =
            sqlx::query_as("SELECT kind, principal, source FROM run_triggers")
                .fetch_one(&state.pool)
                .await
                .unwrap();
        assert_eq!(
            record,
            (
                "api".to_string(),
                "ops-api".to_string(),
                Some(format!("dead-letter:{id}"))
            )
        );

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }
    /// A run compiled from an action workflow is not run again through this
    /// API: a rerun (either mode), a retry and a clear are `409`, the body
    /// starting `action_run:` as dagron-api's run routes answer, and nothing
    /// is put back; a dead letter holding one is not redriven, and stays;
    /// its gate is neither approved nor rejected here (`409` too). An
    /// ordinary run still reruns. The engine's own run-again (`db`) is not
    /// asked.
    #[tokio::test]
    async fn a_compiled_action_run_is_not_run_again_through_the_api() {
        let (state, path) = temp_state(0).await;
        let wf = dagron_core::action::parse(include_str!("../../../examples/actions/k8s_scale.yaml"))
            .unwrap()
            .unwrap();
        let compiled = wf.plan_run().unwrap();
        let yaml = compiled.yaml().to_string();
        let params: std::collections::BTreeMap<String, String> = [
            ("namespace", "shop"),
            ("kind", "Deployment"),
            ("name", "web"),
            ("replicas", "6"),
            (dagron_core::action::INTENT_PARAM, "int-1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let dag =
            dagron_core::dag::DagGraph::from_compiled_yaml_with_params(&compiled, &params).unwrap();
        let run_id = db::create_run(&state.pool, &dag, &yaml).await.unwrap();
        let tasks = db::list_tasks(&state.pool, &run_id).await.unwrap();
        let plan = tasks.iter().find(|t| t.name == "plan").unwrap().id.clone();
        sqlx::query("UPDATE task_runs SET status = 'failed', attempt = 1 WHERE id = ?")
            .bind(&plan)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE workflow_runs SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' \
             WHERE id = ?",
        )
        .bind(&run_id)
        .execute(&state.pool)
        .await
        .unwrap();
        let action_run = |e: ApiError| {
            assert_eq!(e.0, StatusCode::CONFLICT, "{}", e.1);
            assert!(e.1.starts_with(dagron_core::action::ACTION_RUN_PREFIX), "{}", e.1);
            assert!(e.1.contains("driven by its intent"), "{}", e.1);
        };

        for from in [None, Some("all")] {
            let body = from.map(|f| {
                Json(RerunBody {
                    from: Some(f.to_string()),
                })
            });
            action_run(
                rerun_run(State(state.clone()), Path(run_id.clone()), body)
                    .await
                    .unwrap_err(),
            );
        }
        action_run(
            retry_task(State(state.clone()), Path((run_id.clone(), plan.clone())))
                .await
                .unwrap_err(),
        );
        action_run(
            clear_task(State(state.clone()), Path((run_id.clone(), plan.clone())))
                .await
                .unwrap_err(),
        );
        let (status, attempt): (String, i64) =
            sqlx::query_as("SELECT status, attempt FROM task_runs WHERE id = ?")
                .bind(&plan)
                .fetch_one(&state.pool)
                .await
                .unwrap();
        assert_eq!((status.as_str(), attempt), ("failed", 1), "nothing put back");
        let run = db::get_run(&state.pool, &run_id).await.unwrap().unwrap();
        assert_eq!(run.status, RunStatus::Failed, "nothing set running");

        // A dead letter holding a compiled run: refused, and kept.
        let dl = db::record_dead_letter(&state.pool, &yaml, "transient", "redis", 1)
            .await
            .unwrap();
        let Err(e) = redrive_dead_letter(State(state.clone()), Path(dl.clone())).await else {
            panic!("a dead letter holding an action run is not redriven");
        };
        action_run(e);
        assert!(db::get_dead_letter(&state.pool, &dl).await.unwrap().is_some());

        // Its gate is not answered here either: an approve and a reject
        // are `409 action_run:` until A4.2 binds them to the decision.
        for approve in [true, false] {
            let path = Path((run_id.clone(), plan.clone()));
            let got = if approve {
                approve_task(State(state.clone()), path, None).await
            } else {
                reject_task(State(state.clone()), path, None).await
            };
            let Err(e) = got else {
                panic!("an action run's gate is answered through its intent");
            };
            assert_eq!(e.0, StatusCode::CONFLICT, "{}", e.1);
            assert!(e.1.starts_with(dagron_core::action::ACTION_RUN_PREFIX), "{}", e.1);
            assert!(e.1.contains("answered through its intent"), "{}", e.1);
        }

        // An ordinary run still reruns, and the engine's own retry still
        // puts the action run's task back.
        let plain = DagGraph::from_yaml(ONE_TASK_DAG).unwrap();
        let other = db::create_run(&state.pool, &plain, ONE_TASK_DAG).await.unwrap();
        sqlx::query("UPDATE task_runs SET status = 'failed', attempt = 1 WHERE run_id = ?")
            .bind(&other)
            .execute(&state.pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE workflow_runs SET status = 'failed', finished_at = '2026-01-01T00:00:00Z' \
             WHERE id = ?",
        )
        .bind(&other)
        .execute(&state.pool)
        .await
        .unwrap();
        let ok = rerun_run(State(state.clone()), Path(other.clone()), None)
            .await
            .unwrap();
        assert_eq!(ok.0["rerun"], 1, "{}", ok.0);
        assert!(db::retry_task_from_ui(&state.pool, &plan).await.unwrap());

        state.pool.close().await;
        let _ = std::fs::remove_file(&path);
    }
}
