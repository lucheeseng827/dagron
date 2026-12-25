//! Workflow schedules — the UI "schedule drawer" backend.
//!
//! Manages rows in the `schedules` table (workflow + cron expression). The engine
//! (leadership-gated `schedule.rs`) is what actually fires due rows; dagron-api
//! only validates the cron expression and computes `next_fire_at`. `enabled` is
//! stored as INTEGER (0/1) for SQLite/Postgres portability and exposed as bool.

use std::str::FromStr;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use cron::Schedule as CronSchedule;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::AuthUser;
use crate::state::AppState;

#[derive(Serialize, sqlx::FromRow)]
struct ScheduleRow {
    id: String,
    workflow_id: String,
    workflow_name: String,
    cron_expr: String,
    /// IANA timezone the cron expression is evaluated in (default `UTC`).
    timezone: String,
    /// Per-fire `when:` gate expression (`None` = always fire).
    when_expr: Option<String>,
    /// `stopStrategy` auto-stop expression (`None` = never auto-stop).
    stop_expr: Option<String>,
    /// When the schedule auto-stopped (`stopStrategy` tripped), if it did.
    stopped_at: Option<String>,
    /// The expression + counts that tripped the auto-stop, if it did.
    stop_reason: Option<String>,
    enabled: i64,
    // QW3 auto-catchup policy (read by the engine's auto-backfill loop).
    catchup: i64,
    catchup_window_secs: Option<i64>,
    catchup_max_runs: Option<i64>,
    next_fire_at: Option<String>,
    last_fired_at: Option<String>,
    created_at: String,
    updated_at: String,
}

#[derive(Serialize)]
pub struct Schedule {
    pub id: String,
    pub workflow_id: String,
    pub workflow_name: String,
    pub cron_expr: String,
    /// IANA timezone the cron expression is evaluated in (default `UTC`).
    pub timezone: String,
    /// Per-fire `when:` gate expression (`None` = always fire).
    pub when_expr: Option<String>,
    /// `stopStrategy` auto-stop expression (`None` = never auto-stop).
    pub stop_expr: Option<String>,
    /// When the schedule auto-stopped (`stopStrategy` tripped); read-only.
    pub stopped_at: Option<String>,
    /// The expression + counts that tripped the auto-stop; read-only.
    pub stop_reason: Option<String>,
    pub enabled: bool,
    /// Opt this schedule into automatic catch-up of missed fires.
    pub catchup: bool,
    /// Catch-up look-back override (seconds); `None` → engine default.
    pub catchup_window_secs: Option<i64>,
    /// Per-sweep run-cap override; `None` → engine default.
    pub catchup_max_runs: Option<i64>,
    pub next_fire_at: Option<String>,
    pub last_fired_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl From<ScheduleRow> for Schedule {
    fn from(r: ScheduleRow) -> Self {
        Schedule {
            id: r.id,
            workflow_id: r.workflow_id,
            workflow_name: r.workflow_name,
            cron_expr: r.cron_expr,
            timezone: r.timezone,
            when_expr: r.when_expr,
            stop_expr: r.stop_expr,
            stopped_at: r.stopped_at,
            stop_reason: r.stop_reason,
            enabled: r.enabled != 0,
            catchup: r.catchup != 0,
            catchup_window_secs: r.catchup_window_secs,
            catchup_max_runs: r.catchup_max_runs,
            next_fire_at: r.next_fire_at,
            last_fired_at: r.last_fired_at,
            created_at: r.created_at,
            updated_at: r.updated_at,
        }
    }
}

const SELECT: &str = "SELECT s.id AS id, s.workflow_id AS workflow_id, w.name AS workflow_name,
        s.cron_expr AS cron_expr, s.timezone AS timezone,
        s.when_expr AS when_expr, s.stop_expr AS stop_expr,
        s.stopped_at AS stopped_at, s.stop_reason AS stop_reason, s.enabled AS enabled,
        s.catchup AS catchup, s.catchup_window_secs AS catchup_window_secs,
        s.catchup_max_runs AS catchup_max_runs, s.next_fire_at AS next_fire_at,
        s.last_fired_at AS last_fired_at, s.created_at AS created_at, s.updated_at AS updated_at
 FROM schedules s JOIN workflows w ON w.id = s.workflow_id";

#[derive(Deserialize)]
pub struct ListParams {
    pub workflow_id: Option<String>,
}

/// `GET /api/schedules?workflow_id=` — all schedules, or one workflow's.
pub async fn list_schedules(
    _auth: AuthUser,
    State(state): State<AppState>,
    Query(params): Query<ListParams>,
) -> Result<Json<Vec<Schedule>>, StatusCode> {
    let rows = if let Some(wid) = params.workflow_id {
        sqlx::query_as::<_, ScheduleRow>(&format!("{SELECT} WHERE s.workflow_id = $1 ORDER BY s.created_at"))
            .bind(wid)
            .fetch_all(&state.read_pool)
            .await
    } else {
        sqlx::query_as::<_, ScheduleRow>(&format!("{SELECT} ORDER BY s.created_at"))
            .fetch_all(&state.read_pool)
            .await
    }
    .map_err(internal)?;
    Ok(Json(rows.into_iter().map(Schedule::from).collect()))
}

#[derive(Deserialize)]
pub struct CreateBody {
    pub workflow_id: String,
    pub cron_expr: String,
    /// IANA timezone the cron expression is evaluated in (e.g.
    /// `America/New_York`). Omit or `UTC` for UTC.
    pub timezone: Option<String>,
    /// Optional per-fire `when:` gate, e.g. `"{{ weekday }} <= 5"` (weekdays
    /// only). Empty/omitted = always fire.
    pub when_expr: Option<String>,
    /// Optional `stopStrategy` expression over `{{ succeeded }}`/`{{ failed }}`/
    /// `{{ total }}`, e.g. `"{{ failed }} >= 3"`. Empty/omitted = never stop.
    pub stop_expr: Option<String>,
    pub enabled: Option<bool>,
    /// Opt into automatic catch-up of missed fires (QW3 auto-catchup). Default false.
    pub catchup: Option<bool>,
    /// Catch-up look-back override (seconds); omit to use the engine default.
    pub catchup_window_secs: Option<i64>,
    /// Per-sweep run-cap override; omit to use the engine default.
    pub catchup_max_runs: Option<i64>,
}

/// Reject negative catch-up limits before they reach the DB or the engine config.
fn validate_catchup_policy(
    catchup_window_secs: Option<i64>,
    catchup_max_runs: Option<i64>,
) -> Result<(), (StatusCode, String)> {
    if matches!(catchup_window_secs, Some(v) if v < 0) {
        return Err((StatusCode::BAD_REQUEST, "catchup_window_secs must be non-negative".to_string()));
    }
    if matches!(catchup_max_runs, Some(v) if v < 0) {
        return Err((StatusCode::BAD_REQUEST, "catchup_max_runs must be non-negative".to_string()));
    }
    Ok(())
}

/// An action workflow (`action:`) runs only for an intent, as its compiled
/// plan and apply runs: a schedule of it would have every fire refused. So
/// one is not made (`400`), and a backfill of one makes no run.
/// [`crate::routes::workflows::refuse_action_with_schedules`] keeps a
/// scheduled workflow from becoming one.
fn refuse_action_schedule(spec: &str) -> Result<(), (StatusCode, String)> {
    if dagron_core::action::declares_action(spec) {
        return Err((
            StatusCode::BAD_REQUEST,
            "this is an action workflow, which runs only for an intent (planned, approved \
             where its policy asks, applied), never on a schedule"
                .to_string(),
        ));
    }
    Ok(())
}

/// Lock workflow `workflow_id`'s row (`FOR UPDATE` on Postgres; SQLite's one
/// writer serializes the same) and refuse a schedule of it if it is an action
/// workflow. `404` if there is no such workflow (clearer than an FK
/// violation). The caller inserts the schedule in the same transaction.
async fn lock_schedulable_workflow(
    conn: &mut <crate::db::Db as sqlx::Database>::Connection,
    workflow_id: &str,
) -> Result<(), (StatusCode, String)> {
    let sql = format!(
        "SELECT spec FROM workflows WHERE id = $1{}",
        crate::db::FOR_UPDATE
    );
    let spec: Option<String> = sqlx::query_scalar(&sql)
        .bind(workflow_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal_msg)?;
    let Some(spec) = spec else {
        return Err((
            StatusCode::NOT_FOUND,
            format!("workflow '{workflow_id}' not found"),
        ));
    };
    refuse_action_schedule(&spec)
}

/// `POST /api/schedules` — validate the cron expr, compute the first fire, insert.
pub async fn create_schedule(
    _auth: AuthUser,
    State(state): State<AppState>,
    Json(body): Json<CreateBody>,
) -> Result<(StatusCode, Json<Schedule>), (StatusCode, String)> {
    validate_catchup_policy(body.catchup_window_secs, body.catchup_max_runs)?;
    let timezone = body.timezone.as_deref().unwrap_or("UTC").trim().to_string();
    let timezone = if timezone.is_empty() { "UTC".to_string() } else { timezone };
    let next = next_fire(&body.cron_expr, &timezone)?;

    // The spec is read, and the schedule inserted, under the workflow row's
    // lock, which an edit (`PUT /api/workflows/{id}`) and a bundle take
    // before they count its schedules: an edit that makes the workflow an
    // action workflow either sees this schedule, or this sees its spec.
    let mut tx = state.write_pool.begin().await.map_err(internal_msg)?;
    lock_schedulable_workflow(&mut tx, &body.workflow_id).await?;

    let id = Uuid::new_v4().to_string();
    let now = chrono::Utc::now().to_rfc3339();
    let enabled: i64 = if body.enabled.unwrap_or(true) { 1 } else { 0 };
    let catchup: i64 = if body.catchup.unwrap_or(false) { 1 } else { 0 };
    // Empty gate strings normalize to NULL (= no gate).
    let when_expr = normalize_gate(body.when_expr);
    let stop_expr = normalize_gate(body.stop_expr);

    sqlx::query(
        "INSERT INTO schedules
           (id, workflow_id, cron_expr, timezone, when_expr, stop_expr, enabled, catchup,
            catchup_window_secs, catchup_max_runs, next_fire_at, created_at, updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$12)",
    )
    .bind(&id)
    .bind(&body.workflow_id)
    .bind(&body.cron_expr)
    .bind(&timezone)
    .bind(&when_expr)
    .bind(&stop_expr)
    .bind(enabled)
    .bind(catchup)
    .bind(body.catchup_window_secs)
    .bind(body.catchup_max_runs)
    .bind(&next)
    .bind(&now)
    .execute(&mut *tx)
    .await
    .map_err(internal_msg)?;
    tx.commit().await.map_err(internal_msg)?;

    let row = fetch_one(&state, &id).await?;
    Ok((StatusCode::CREATED, Json(row)))
}

#[derive(Deserialize)]
pub struct UpdateBody {
    pub cron_expr: Option<String>,
    /// Change the IANA timezone; omit to keep the stored zone.
    pub timezone: Option<String>,
    /// Change the `when:` gate; omit to keep, send `""` to clear.
    pub when_expr: Option<String>,
    /// Change the `stopStrategy` expression; omit to keep, send `""` to clear.
    pub stop_expr: Option<String>,
    pub enabled: Option<bool>,
    /// Toggle automatic catch-up. Re-enabling catch-up after a pause is the
    /// canonical moment this matters — the engine then heals the paused window.
    pub catchup: Option<bool>,
    pub catchup_window_secs: Option<i64>,
    pub catchup_max_runs: Option<i64>,
}

/// `PUT /api/schedules/:id` — change cron / enabled / catch-up policy; recompute
/// next fire when the expression changes or the schedule is (re)enabled. Each
/// catch-up field is left unchanged when its key is omitted from the body.
pub async fn update_schedule(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<UpdateBody>,
) -> Result<Json<Schedule>, (StatusCode, String)> {
    let current = sqlx::query_as::<_, ScheduleRow>(&format!("{SELECT} WHERE s.id = $1"))
        .bind(&id)
        .fetch_optional(&state.read_pool)
        .await
        .map_err(internal_msg)?
        .ok_or((StatusCode::NOT_FOUND, format!("schedule '{id}' not found")))?;

    let was_enabled = current.enabled != 0;
    let cron_changed = body.cron_expr.as_ref().is_some_and(|e| e != &current.cron_expr);
    let cron_expr = body.cron_expr.unwrap_or_else(|| current.cron_expr.clone());
    // Timezone: a present key overrides (normalized, empty → UTC); absent keeps
    // the stored zone. A zone change moves the wall-clock fire, so it recomputes
    // next_fire_at just like a cron change.
    let tz_changed = body.timezone.as_ref().is_some_and(|t| {
        let t = t.trim();
        let t = if t.is_empty() { "UTC" } else { t };
        t != current.timezone
    });
    let timezone = match body.timezone {
        Some(t) => {
            let t = t.trim().to_string();
            if t.is_empty() { "UTC".to_string() } else { t }
        }
        None => current.timezone.clone(),
    };
    let enabled = body.enabled.unwrap_or(was_enabled);
    let catchup = body.catchup.unwrap_or(current.catchup != 0);
    // A present key overrides; an absent one keeps the stored value.
    let catchup_window_secs = body.catchup_window_secs.or(current.catchup_window_secs);
    let catchup_max_runs = body.catchup_max_runs.or(current.catchup_max_runs);
    validate_catchup_policy(catchup_window_secs, catchup_max_runs)?;
    // Gate expressions: a present key sets (empty string clears to NULL), an
    // absent key keeps the stored value.
    let when_expr = match body.when_expr {
        Some(v) => normalize_gate(Some(v)),
        None => current.when_expr.clone(),
    };
    let stop_expr = match body.stop_expr {
        Some(v) => normalize_gate(Some(v)),
        None => current.stop_expr.clone(),
    };
    // Enabling (or staying enabled) clears any prior auto-stop record — this is
    // how a stopStrategy-stopped schedule is resumed. Staying disabled keeps the
    // stopped_at/stop_reason so the UI still shows why it stopped.
    let (stopped_at, stop_reason) = if enabled {
        (None, None)
    } else {
        (current.stopped_at.clone(), current.stop_reason.clone())
    };
    // Recompute next_fire_at only when the cron expression or timezone changed,
    // the schedule transitions from disabled to enabled, or the stored value is
    // missing — so a catchup-only update does not move an already-scheduled slot.
    let next = if !enabled {
        None
    } else if cron_changed || tz_changed || (!was_enabled && enabled) || current.next_fire_at.is_none() {
        Some(next_fire(&cron_expr, &timezone)?)
    } else {
        current.next_fire_at.clone()
    };
    let now = chrono::Utc::now().to_rfc3339();

    sqlx::query(
        "UPDATE schedules
         SET cron_expr=$2, timezone=$3, when_expr=$4, stop_expr=$5, stopped_at=$6,
             stop_reason=$7, enabled=$8, catchup=$9, catchup_window_secs=$10,
             catchup_max_runs=$11, next_fire_at=$12, updated_at=$13
         WHERE id=$1",
    )
    .bind(&id)
    .bind(&cron_expr)
    .bind(&timezone)
    .bind(&when_expr)
    .bind(&stop_expr)
    .bind(&stopped_at)
    .bind(&stop_reason)
    .bind(if enabled { 1i64 } else { 0 })
    .bind(if catchup { 1i64 } else { 0 })
    .bind(catchup_window_secs)
    .bind(catchup_max_runs)
    .bind(&next)
    .bind(&now)
    .execute(&state.write_pool)
    .await
    .map_err(internal_msg)?;

    Ok(Json(fetch_one(&state, &id).await?))
}

/// `DELETE /api/schedules/:id`.
pub async fn delete_schedule(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    let n = sqlx::query("DELETE FROM schedules WHERE id = $1")
        .bind(&id)
        .execute(&state.write_pool)
        .await
        .map_err(internal)?
        .rows_affected();
    if n == 0 { Err(StatusCode::NOT_FOUND) } else { Ok(StatusCode::NO_CONTENT) }
}

// ── Backfill (QW3) ─────────────────────────────────────────────────────────────

/// Hard ceiling on runs materialized by a single backfill call — the bound that
/// keeps a wide range from stampeding the cluster. `max_runs` may lower it but
/// never raise it past this.
const BACKFILL_HARD_CAP: usize = 1000;

#[derive(Deserialize)]
pub struct BackfillBody {
    /// Inclusive lower bound (RFC3339); fire-times strictly after this are used.
    pub from: String,
    /// Inclusive upper bound (RFC3339).
    pub to: String,
    /// Cap on runs created this call (clamped to `[1, BACKFILL_HARD_CAP]`).
    pub max_runs: Option<usize>,
}

#[derive(Serialize)]
pub struct BackfillResponse {
    /// Runs newly created this call.
    pub scheduled: usize,
    /// Fire-times already materialized by a prior backfill (deduped, not re-run).
    pub skipped: usize,
    pub from: String,
    pub to: String,
    pub run_ids: Vec<String>,
}

/// `POST /api/schedules/:id/backfill` — materialize the schedule's missed runs
/// across `[from, to]` (QW3). Enumerates the cron fire-times in range, **caps the
/// count** (`max_runs`, hard ceiling [`BACKFILL_HARD_CAP`]) so a wide window can't
/// stampede, then submits one run per fire-time through the same create_run path
/// as a normal submit, with that fire's `{{ scheduled_time }}`, `{{ ds }}` and
/// `{{ ds_nodash }}` bound as the engine binds them.
///
/// Re-issuing the same window is safe: each fire-time is a slot in the
/// `schedule_backfills` ledger, claimed with `INSERT ... ON CONFLICT DO NOTHING`,
/// so a slot already materialized by a prior call is skipped (reported in
/// `skipped`) rather than double-run.
///
/// NOTE (MVP scope): runs are created directly rather than enqueued through the
/// engine's `MAX_INFLIGHT_RUNS` admission valve, so actual concurrency is bounded
/// by the engine's `WORKER_COUNT` and this per-call cap, not the valve. A durable
/// queue-backed backfill (survives a restart mid-call) is the remaining beta
/// follow-up documented in the roadmap.
pub async fn backfill(
    auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<BackfillBody>,
) -> Result<Json<BackfillResponse>, (StatusCode, String)> {
    use chrono::{DateTime, Utc};

    // Each run is this caller's backfill of the schedule, and says so.
    let who = crate::routes::control::caller_identity(&auth.0);

    let from = DateTime::parse_from_rfc3339(&body.from)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid 'from' (RFC3339): {e}")))?
        .with_timezone(&Utc);
    let to = DateTime::parse_from_rfc3339(&body.to)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid 'to' (RFC3339): {e}")))?
        .with_timezone(&Utc);
    if from >= to {
        return Err((StatusCode::BAD_REQUEST, "'from' must be before 'to'".to_string()));
    }
    let cap = body.max_runs.unwrap_or(BACKFILL_HARD_CAP).clamp(1, BACKFILL_HARD_CAP);

    // Load the schedule's cron + timezone + its workflow spec (404 if gone).
    let row: Option<(String, String, String)> = sqlx::query_as(
        "SELECT s.cron_expr, s.timezone, w.spec
         FROM schedules s JOIN workflows w ON w.id = s.workflow_id
         WHERE s.id = $1",
    )
    .bind(&id)
    .fetch_optional(&state.read_pool)
    .await
    .map_err(internal_msg)?;
    let Some((cron_expr, timezone, spec_yaml)) = row else {
        return Err((StatusCode::NOT_FOUND, format!("schedule '{id}' not found")));
    };

    let sched = CronSchedule::from_str(&cron_expr)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid cron '{cron_expr}': {e}")))?;
    let tz = parse_tz(&timezone)?;

    // Enumerate fire-times in (from, to], evaluated in the schedule's timezone so
    // a DST boundary inside the window lands each fire on the right wall clock.
    // Bound the (infinite) cron iterator at cap+1 so we can detect — and reject —
    // an over-wide range without looping.
    let fires: Vec<DateTime<Utc>> = sched
        .after(&from.with_timezone(&tz))
        .map(|d| d.with_timezone(&Utc))
        .take_while(|d| *d <= to)
        .take(cap + 1)
        .collect();
    if fires.len() > cap {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "backfill range yields more than {cap} runs; narrow the range or raise \
                 max_runs (hard cap {BACKFILL_HARD_CAP})"
            ),
        ));
    }

    // Validate the spec once up front, then create one run per *newly-claimed*
    // fire-time — workflow_ref chains, task_defaults, environment variables, and
    // submit-time conditionals are resolved per-fire inside submit_yaml below,
    // since params/`when:` can vary by logical_date.
    //
    // No row lock: a backfill makes no schedule, and each run is built from
    // this text, which `DagGraph` refuses as a run if it is an action
    // workflow. An edit after this read leaves the backfill running the
    // version it read, as one that finished first would have.
    refuse_action_schedule(&spec_yaml)?;
    crate::routes::control::parse_and_validate(&spec_yaml)?;
    let mut run_ids = Vec::new();
    let mut skipped = 0usize;
    for fire in &fires {
        let logical_date = fire.to_rfc3339();
        // The time of this claim: many dates take a while, and catch-up takes a
        // claim that is old for one left behind.
        let now = Utc::now().to_rfc3339();
        // Claim the slot; ON CONFLICT means a prior backfill already ran it, or
        // the engine's catch-up did. One that catch-up only marked as skipped
        // (`db::skip_missed_slot`) never ran, and is taken.
        let claimed = sqlx::query(
            "INSERT INTO schedule_backfills (schedule_id, logical_date, created_at)
             VALUES ($1, $2, $3) ON CONFLICT (schedule_id, logical_date) DO UPDATE
                SET run_id = 'retried', created_at = excluded.created_at
              WHERE schedule_backfills.run_id = 'skipped'",
        )
        .bind(&id)
        .bind(&logical_date)
        .bind(&now)
        .execute(&state.write_pool)
        .await
        .map_err(internal_msg)?
        .rows_affected();
        if claimed == 0 {
            skipped += 1;
            continue;
        }

        // create_run is its own transaction, so the claim and the run can't share
        // one. If it fails, release the claim so the slot stays reclaimable
        // instead of being permanently counted as `skipped` on a later retry.
        let trigger = dagron_core::models::RunTrigger {
            kind: dagron_core::models::trigger_kind::BACKFILL.to_string(),
            source: Some(format!("schedule:{id}")),
            event_id: Some(logical_date.clone()),
            ..crate::routes::control::manual_trigger(&who)
        };
        // Which fire this run is for. Without it `{{ ds }}` reaches the task as
        // written, and the run succeeds having processed no date at all.
        let mut params = std::collections::BTreeMap::new();
        dagron_core::logical_date::insert_logical_date(&mut params, &logical_date);
        let submitted = crate::routes::control::submit_yaml_recorded(
            &state,
            &spec_yaml,
            &spec_yaml,
            &params,
            Some(&who),
            &trigger,
        )
        .await;
        let run_id = match submitted {
            Ok(run_id) => run_id,
            Err(e) => {
                // One that was skipped when it was claimed is skipped again.
                for sql in [
                    "UPDATE schedule_backfills SET run_id = 'skipped'
                      WHERE schedule_id = $1 AND logical_date = $2 AND run_id = 'retried'",
                    "DELETE FROM schedule_backfills WHERE schedule_id = $1 AND logical_date = $2 AND run_id IS NULL",
                ] {
                    let _ = sqlx::query(sql).bind(&id).bind(&logical_date).execute(&state.write_pool).await;
                }
                // Propagate the submit error verbatim — it already carries the
                // right status (400 for a bad spec, 429 at max_active_runs).
                return Err(e);
            }
        };
        // Record which run filled the slot (best-effort; the slot is already claimed).
        sqlx::query(
            "UPDATE schedule_backfills SET run_id = $1 WHERE schedule_id = $2 AND logical_date = $3",
        )
        .bind(&run_id)
        .bind(&id)
        .bind(&logical_date)
        .execute(&state.write_pool)
        .await
        .map_err(internal_msg)?;
        run_ids.push(run_id);
    }

    tracing::info!(schedule_id = %id, scheduled = run_ids.len(), skipped, from = %body.from, to = %body.to, "backfill submitted");
    Ok(Json(BackfillResponse {
        scheduled: run_ids.len(),
        skipped,
        from: body.from,
        to: body.to,
        run_ids,
    }))
}

// ── helpers ──────────────────────────────────────────────────────────────────

/// Normalize a gate expression from a request body: trim, and treat an empty
/// string as "no gate" (NULL). Whitespace-only input clears the gate.
fn normalize_gate(expr: Option<String>) -> Option<String> {
    expr.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Strictly parse an IANA timezone (empty/whitespace → UTC); 400 on an unknown
/// name. Mirrors the engine's `schedule_time::validate_tz` so a schedule the UI
/// accepts is one the engine fire loop can evaluate.
fn parse_tz(tz: &str) -> Result<chrono_tz::Tz, (StatusCode, String)> {
    let name = tz.trim();
    if name.is_empty() {
        return Ok(chrono_tz::Tz::UTC);
    }
    name.parse::<chrono_tz::Tz>().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            format!("unknown timezone '{tz}' (use an IANA name like 'America/New_York')"),
        )
    })
}

/// Validate a cron expression + timezone and return its next fire time (RFC3339,
/// in UTC), evaluated in `tz` so the wall-clock fire is DST-stable. 400 on a bad
/// expression/zone or one with no upcoming fire.
fn next_fire(expr: &str, tz: &str) -> Result<String, (StatusCode, String)> {
    let sched = CronSchedule::from_str(expr)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid cron '{expr}': {e}")))?;
    let tz = parse_tz(tz)?;
    let now = chrono::Utc::now().with_timezone(&tz);
    sched
        .after(&now)
        .next()
        .map(|d| d.with_timezone(&chrono::Utc).to_rfc3339())
        .ok_or((StatusCode::BAD_REQUEST, format!("cron '{expr}' has no upcoming fire time")))
}

async fn fetch_one(state: &AppState, id: &str) -> Result<Schedule, (StatusCode, String)> {
    sqlx::query_as::<_, ScheduleRow>(&format!("{SELECT} WHERE s.id = $1"))
        .bind(id)
        .fetch_one(&state.read_pool)
        .await
        .map(Schedule::from)
        .map_err(internal_msg)
}

fn internal(err: sqlx::Error) -> StatusCode {
    tracing::error!(error = ?err, "db query failed");
    StatusCode::INTERNAL_SERVER_ERROR
}

fn internal_msg(err: sqlx::Error) -> (StatusCode, String) {
    tracing::error!(error = ?err, "db query failed");
    (StatusCode::INTERNAL_SERVER_ERROR, "internal error".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timezone_validation_mirrors_the_engine() {
        // Empty/whitespace/UTC → UTC; unknown → 400 (must match the engine's
        // schedule_time::validate_tz so a schedule the UI accepts is one the
        // engine fire loop can evaluate).
        assert_eq!(parse_tz("").unwrap(), chrono_tz::Tz::UTC);
        assert_eq!(parse_tz("  ").unwrap(), chrono_tz::Tz::UTC);
        assert_eq!(parse_tz("America/New_York").unwrap(), chrono_tz::Tz::America__New_York);
        let (code, _) = parse_tz("Middle/Earth").unwrap_err();
        assert_eq!(code, StatusCode::BAD_REQUEST);
    }

    /// A schedule (or a backfill) of an action workflow is refused: it runs
    /// only for an intent.
    #[test]
    fn an_action_workflow_is_not_scheduled() {
        let action = include_str!("../../../../examples/actions/k8s_scale.yaml");
        let (code, msg) = refuse_action_schedule(action).unwrap_err();
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(msg.contains("never on a schedule"), "{msg}");
        refuse_action_schedule("name: w\nparameters: { action: plan }\ntasks: []\n").unwrap();
    }

    /// Live (`TEST_DATABASE_URL`; this module is the Postgres build's): the
    /// helper `create_schedule` takes the workflow's lock with: `404` for no
    /// workflow, `400` for an action workflow, and on for one of tasks. The
    /// rows are made in a transaction that is rolled back.
    #[tokio::test]
    async fn the_schedule_lock_refuses_an_action_workflow() {
        let Some(state) = crate::routes::ops::redrive_tests::test_state("schedules").await else {
            return;
        };
        let action = include_str!("../../../../examples/actions/k8s_scale.yaml");
        let tag = Uuid::new_v4().simple().to_string();
        let (tasks_id, action_id) = (format!("wf-tasks-{tag}"), format!("wf-action-{tag}"));
        let mut tx = state.write_pool.begin().await.unwrap();
        for (id, spec) in [(&tasks_id, "name: w\ntasks: []\n"), (&action_id, action)] {
            sqlx::query("INSERT INTO workflows (id, name, spec, created_at, updated_at) VALUES ($1, $1, $2, 't', 't')")
                .bind(id)
                .bind(spec)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        lock_schedulable_workflow(&mut tx, &tasks_id).await.unwrap();
        let (code, msg) = lock_schedulable_workflow(&mut tx, &action_id)
            .await
            .unwrap_err();
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(msg.contains("never on a schedule"), "{msg}");
        let (code, _) = lock_schedulable_workflow(&mut tx, &format!("wf-none-{tag}"))
            .await
            .unwrap_err();
        assert_eq!(code, StatusCode::NOT_FOUND);
        tx.rollback().await.unwrap();
    }

    /// Live (`TEST_DATABASE_URL`): a schedule made while an edit holds the
    /// workflow's row waits for it, and is refused when the edit made the
    /// workflow an action workflow, rather than inserted beside it.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn a_schedule_waits_for_an_edit_that_makes_an_action_workflow() {
        use crate::auth::SessionClaims;
        let Some(state) = crate::routes::ops::redrive_tests::test_state("schedules").await else {
            return;
        };
        let id = format!("sched-race-{}", Uuid::new_v4().simple());
        sqlx::query("INSERT INTO workflows (id, name, spec, created_at, updated_at) VALUES ($1, $1, $2, 't', 't')")
            .bind(&id)
            .bind("name: w\ntasks: []\n")
            .execute(&state.write_pool)
            .await
            .unwrap();
        // The edit: the row's lock, as `update_workflow` takes it.
        let mut edit = state.write_pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM workflows WHERE id = $1 FOR UPDATE")
            .bind(&id)
            .execute(&mut *edit)
            .await
            .unwrap();
        let auth = AuthUser(SessionClaims {
            sub: Uuid::new_v4().to_string(),
            email: "someone@example.com".into(),
            name: "Someone".into(),
            groups: vec![],
            exp: 0,
        });
        let body = CreateBody {
            workflow_id: id.clone(),
            cron_expr: "0 0 * * * *".into(),
            timezone: None,
            when_expr: None,
            stop_expr: None,
            enabled: None,
            catchup: None,
            catchup_window_secs: None,
            catchup_max_runs: None,
        };
        let create = tokio::spawn(create_schedule(auth, State(state.clone()), Json(body)));
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(
            !create.is_finished(),
            "the schedule waits for the edit's lock"
        );
        sqlx::query("UPDATE workflows SET spec = $1 WHERE id = $2")
            .bind(include_str!("../../../../examples/actions/k8s_scale.yaml"))
            .bind(&id)
            .execute(&mut *edit)
            .await
            .unwrap();
        edit.commit().await.unwrap();
        let (code, msg) = create.await.unwrap().err().expect("refused");
        assert_eq!(code, StatusCode::BAD_REQUEST, "{msg}");
        let schedules: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM schedules WHERE workflow_id = $1")
                .bind(&id)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        assert_eq!(schedules, 0);
        sqlx::query("DELETE FROM workflows WHERE id = $1")
            .bind(&id)
            .execute(&state.write_pool)
            .await
            .unwrap();
    }

    #[test]
    fn next_fire_validates_cron_and_timezone() {
        // Valid combo yields a parseable RFC-3339 UTC instant.
        let s = next_fire("0 30 2 * * *", "America/New_York").unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(&s).is_ok(), "got: {s}");
        // Bad cron and bad timezone are both 400s.
        assert_eq!(next_fire("not a cron", "UTC").unwrap_err().0, StatusCode::BAD_REQUEST);
        assert_eq!(next_fire("0 30 2 * * *", "Middle/Earth").unwrap_err().0, StatusCode::BAD_REQUEST);
    }

    /// Live (`TEST_DATABASE_URL`): each run of a backfill is given its own
    /// fire's date, over the workflow's default for it, and a second call for
    /// the same days makes none.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn a_backfilled_run_is_given_its_own_date() {
        use crate::auth::SessionClaims;
        let Some(state) = crate::routes::ops::redrive_tests::test_state("schedules").await else {
            return;
        };
        let id = format!("sched-backfill-{}", Uuid::new_v4().simple());
        // A class no engine serves, so nothing picks the runs up.
        let spec = format!(
            "name: {id}\nparameters: {{ ds: unset }}\ntasks:\n  - name: a\n    runner_class: {id}\n    \
             command: [echo, \"{{{{ ds }}}} {{{{ ds_nodash }}}} {{{{ scheduled_time }}}}\"]\n    \
             produces: [\"s3://lake/sales/{{{{ ds }}}}\"]\n"
        );
        sqlx::query("INSERT INTO workflows (id, name, spec, created_at, updated_at) VALUES ($1, $1, $2, 't', 't')")
            .bind(&id)
            .bind(&spec)
            .execute(&state.write_pool)
            .await
            .unwrap();
        let claims = SessionClaims {
            sub: Uuid::new_v4().to_string(),
            email: "someone@example.com".into(),
            name: "Someone".into(),
            groups: vec![],
            exp: 0,
        };
        // 22:30 in New York is the next day in UTC, which is the day `ds` names.
        let body = CreateBody {
            workflow_id: id.clone(),
            cron_expr: "0 30 22 * * *".into(),
            timezone: Some("America/New_York".into()),
            when_expr: None,
            stop_expr: None,
            enabled: Some(false),
            catchup: None,
            catchup_window_secs: None,
            catchup_max_runs: None,
        };
        let _ = create_schedule(AuthUser(claims.clone()), State(state.clone()), Json(body))
            .await
            .unwrap();
        let schedule: String =
            sqlx::query_scalar("SELECT id FROM schedules WHERE workflow_id = $1")
                .bind(&id)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
        let call = || {
            let body = BackfillBody {
                from: "2026-01-10T00:00:00Z".into(),
                to: "2026-01-12T00:00:00Z".into(),
                max_runs: None,
            };
            backfill(
                AuthUser(claims.clone()),
                State(state.clone()),
                Path(schedule.clone()),
                Json(body),
            )
        };
        let first = call().await.unwrap().0;
        let second = call().await.unwrap().0;

        let mut inputs = Vec::new();
        for run in &first.run_ids {
            let input: String = sqlx::query_scalar("SELECT input FROM task_runs WHERE run_id = $1")
                .bind(run)
                .fetch_one(&state.write_pool)
                .await
                .unwrap();
            inputs.push(input);
        }
        // Gone before anything is asserted: the database is shared.
        for run in &first.run_ids {
            for sql in [
                "DELETE FROM task_runs WHERE run_id = $1",
                "DELETE FROM workflow_runs WHERE id = $1",
            ] {
                sqlx::query(sql)
                    .bind(run)
                    .execute(&state.write_pool)
                    .await
                    .unwrap();
            }
        }
        sqlx::query("DELETE FROM workflows WHERE id = $1")
            .bind(&id)
            .execute(&state.write_pool)
            .await
            .unwrap();

        assert_eq!((first.scheduled, first.skipped), (2, 0));
        assert_eq!(
            (second.scheduled, second.skipped),
            (0, 2),
            "the days are claimed"
        );
        for (input, want) in inputs.iter().zip([
            "2026-01-10 20260110 2026-01-10T03:30:00+00:00",
            "2026-01-11 20260111 2026-01-11T03:30:00+00:00",
        ]) {
            assert!(input.contains(want), "wanted {want} in {input}");
            assert!(!input.contains("{{"), "{input}");
        }
    }
}
