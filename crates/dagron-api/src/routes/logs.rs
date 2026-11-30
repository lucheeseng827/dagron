//! Workflow + task **log read** endpoints, with an explicit, adjustable filter.
//!
//! Two views over the same stored text: each task's log (`task_runs.log`, stdout
//! and stderr as streamed), else its `output` for rows with no streamed log:
//!
//! - `GET /api/runs/{id}/logs` — the **workflow** view: every task's output in
//!   the run merged into one attributed stream. This is the view you want when
//!   you don't yet know which task failed, which is most of the time — clicking
//!   through fourteen task panels to find the one that printed the stack trace
//!   is the workflow-log problem, not a missing feature on any single task.
//! - `GET /api/runs/{id}/tasks/{tid}/logs` — the **task** view, with live
//!   tailing (`?offset=`). Unchanged when no filter is asked for.
//! - `GET /api/runs/{id}/tasks/{tid}/attempts` — the **iteration history**: the
//!   attempts this task's output used to be overwritten by. A `repeat:` loop
//!   shows one iteration in the two views above because `task_runs.output` is
//!   singular; the superseded ones are retained as a bounded tail
//!   (`dagron_core::attempt_log`) and read here.
//!
//! The history is a **separate** endpoint on purpose. The task view polls, once
//! a second, for as long as someone is watching a running task; attaching a
//! capped-but-real history to every one of those polls would multiply the cost
//! of the hot path by the size of the history. This is fetched when a reader
//! asks for it, which is the same bargain the run-history diff card makes.
//!
//! Both accept the same filter grammar
//! ([`dagron_logging::logfilter`]) — `q` / `exclude` / `regex` / `level` /
//! `case` / `context` / `limit` / `tail` — so a filter typed on one view means
//! the same thing on the other, and in a shared link. The filter is applied
//! **server-side**: shipping 400MB of output to a browser so it can grep it is
//! not a filter, it's a download.
//!
//! Filtering never mutates stored output. Every response reports `total`
//! (unfiltered lines) and `matched` (lines the filter selected, before the line
//! cap), so a view that hides most of a run always says so.

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::Json;
use dagron_logging::logfilter::{self, FilterResult, LogFilter};
use serde::Serialize;

use crate::auth::AuthUser;
use crate::state::AppState;

/// A task's statuses that mean "no further output will arrive".
const TERMINAL: [&str; 4] = ["succeeded", "failed", "skipped", "cancelled"];

fn is_terminal(status: &str) -> bool {
    TERMINAL.contains(&status)
}

// ── request scoping ──────────────────────────────────────────────────────────

/// The endpoint's own params, read from the same query string as the filter.
///
/// These are *not* part of the filter grammar: they choose which task output is
/// read at all, whereas the filter chooses which lines survive. Keeping them
/// separate is what lets a filter be stored and replayed without also pinning
/// itself to one task.
#[derive(Debug, Default)]
struct Scope {
    /// Restrict to these tasks, by name or task-run id (repeatable or CSV).
    tasks: Vec<String>,
    /// Restrict to tasks in these statuses (repeatable or CSV).
    statuses: Vec<String>,
    /// Task view only: resume tailing from this char offset.
    offset: Option<usize>,
    /// Task view only (`?window=`): at most this many characters from
    /// `offset`, so a long log is read a window at a time. Capped at
    /// [`MAX_WINDOW_CHARS`]. Not the filter's `limit`, which caps lines.
    window: Option<usize>,
}

/// The largest window `?window=` takes, in characters: 4 Mi, a page's worth of
/// a log many times over, and a bound on one response however it is asked.
pub const MAX_WINDOW_CHARS: usize = 4 * 1024 * 1024;

impl Scope {
    fn from_pairs(pairs: &[(String, String)]) -> Result<Scope, String> {
        let mut s = Scope::default();
        for (k, v) in pairs {
            match k.as_str() {
                "task" | "tasks" => s.tasks.extend(csv(v)),
                "status" | "statuses" => s.statuses.extend(csv(v)),
                "offset" => {
                    s.offset = Some(
                        v.trim()
                            .parse::<usize>()
                            .map_err(|_| format!("offset must be a number, got {v:?}"))?,
                    )
                }
                "window" => {
                    let n = v
                        .trim()
                        .parse::<usize>()
                        .map_err(|_| format!("{k} must be a number, got {v:?}"))?;
                    if n == 0 {
                        return Err(format!("{k} must be at least 1"));
                    }
                    s.window = Some(n.min(MAX_WINDOW_CHARS));
                }
                _ => {}
            }
        }
        Ok(s)
    }

    /// Does this task belong to the requested scope? An empty scope selects all.
    fn selects(&self, id: &str, name: &str, status: &str) -> bool {
        let by_task = self.tasks.is_empty()
            || self.tasks.iter().any(|t| t == id || t.eq_ignore_ascii_case(name));
        let by_status =
            self.statuses.is_empty() || self.statuses.iter().any(|s| s.eq_ignore_ascii_case(status));
        by_task && by_status
    }
}

/// Split a repeatable/CSV param value into non-empty trimmed items.
fn csv(v: &str) -> Vec<String> {
    v.split(',').map(|p| p.trim()).filter(|p| !p.is_empty()).map(|p| p.to_string()).collect()
}

/// Parse the filter + scope out of a raw query string, mapping every parse
/// failure to a 400 with the reason. A bad regex is the caller's typo, not a
/// server error, and silently ignoring it would show them an unfiltered wall of
/// text they'd read as "no matches were filtered out".
fn parse_request(raw: Option<String>) -> Result<(LogFilter, Scope, bool), (StatusCode, String)> {
    let raw = raw.unwrap_or_default();
    let pairs = logfilter::parse_pairs(&raw);
    let filter = LogFilter::from_pairs(&pairs).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let scope = Scope::from_pairs(&pairs).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let filtering = logfilter::pairs_have_filter(&pairs);
    Ok((filter, scope, filtering))
}

// ── wire types ───────────────────────────────────────────────────────────────

/// One line of a filtered view.
#[derive(Debug, Serialize)]
pub struct LogLine {
    /// 1-based line number within the owning task's **unfiltered** output, so a
    /// filtered line can still be located in the raw log.
    pub n: usize,
    /// Level inferred from the line's head — best-effort, see
    /// [`dagron_logging::logfilter::Level::infer`].
    pub level: &'static str,
    /// The RFC3339 stamp the line itself carried, if any. Absent for ordinary
    /// output, which is most output; a reader wanting a time for every line
    /// falls back to the owning task's `started_at`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    pub text: String,
    /// False for a neighbour kept only by `context=N`, so the UI can dim it.
    pub matched: bool,
}

/// A line in the merged **workflow** view, attributed to its task.
#[derive(Debug, Serialize)]
pub struct RunLogLine {
    pub task_id: String,
    /// Task name (what a human recognizes; ids are opaque).
    pub task: String,
    pub attempt: i64,
    pub n: usize,
    pub level: &'static str,
    /// The RFC3339 stamp the line itself carried, if any. Absent for ordinary
    /// output; fall back to the owning task's `started_at` in the rollup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    pub text: String,
    pub matched: bool,
}

/// Per-task rollup returned alongside the merged stream: every task in the run,
/// selected or not, so the UI can render the task picker without a second call
/// and show which tasks the current filter actually hits.
#[derive(Debug, Serialize)]
pub struct RunLogTask {
    pub id: String,
    pub name: String,
    pub status: String,
    pub attempt: i64,
    /// True when this task is inside the request's `task=`/`status=` scope.
    pub selected: bool,
    /// Lines in this task's raw output (0 for an unselected task — its output
    /// isn't read).
    pub total: usize,
    /// Lines the filter matched in this task.
    pub matched: usize,
    /// When the task started and finished (RFC3339, as stored). Most output
    /// carries no time of its own, so these bound every line the task printed:
    /// a line is known to have been emitted inside this window, and the window
    /// is as tight as the task was short. The UI uses `started_at` as the
    /// per-line time when the line has no `ts`, and shows the window so the
    /// uncertainty is visible rather than implied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

/// `GET /api/runs/{id}/logs` response.
#[derive(Debug, Serialize)]
pub struct RunLogs {
    pub run_id: String,
    /// Every task in the run, in execution order (the picker + per-task counts).
    pub tasks: Vec<RunLogTask>,
    /// The merged, filtered lines, in execution order then line order.
    pub lines: Vec<RunLogLine>,
    /// Raw lines across the selected tasks.
    pub total: usize,
    /// Lines matched across the selected tasks, **before** the line cap.
    pub matched: usize,
    /// True when the line cap dropped lines that matched.
    pub truncated: bool,
    /// True once every selected task is terminal: this view is final.
    pub eof: bool,
    /// Whether any filter grammar was in effect (an unfiltered view still caps).
    pub filtered: bool,
    /// The effective line cap, echoed so the UI can offer "raise the limit".
    pub limit: usize,
}

/// `GET /api/runs/{id}/tasks/{tid}/logs` response.
///
/// `output` is the full output when no `offset` is given (back-compat), or the
/// slice from `offset` when tailing; with a filter active it is the filtered
/// text. A client polls with `?offset=next_offset` until `eof`. Offsets are
/// Unicode-scalar counts, so they never split a multibyte character.
#[derive(Debug, Serialize)]
pub struct TaskLogs {
    pub task_id: String,
    pub name: String,
    pub status: String,
    /// The task's attempts so far, counted through its life: a rerun or a
    /// clear starts the row's own count again and does not set this back.
    pub attempt: i64,
    /// How many of them are behind the one this response shows: the attempts
    /// `GET …/attempts` has, less any its window dropped. Not `attempt - 1`
    /// for a task a rerun put back that has not started again: every attempt
    /// it made is behind it then.
    pub earlier_attempts: i64,
    /// When this task started and finished (RFC3339, as stored). A line with no
    /// `ts` of its own was printed somewhere inside this window; the window is
    /// as tight as the task was short, so a caller can show the time and say
    /// how much to trust it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    pub output: Option<String>,
    /// Offset (char count) this response starts at.
    pub offset: usize,
    /// Resume point for the next poll: the char length of the full output, or
    /// with `?window=`, where this window ends. Always counted on the **raw**
    /// text, so a filter can't desync tailing.
    pub next_offset: usize,
    /// The whole output's length in characters, so a client reading it a
    /// window at a time knows how much is left.
    pub size: usize,
    /// Where this read of the whole log ends, for a stream to go on from
    /// (`…/logs/stream?cursor=`): the log's attempt, its writing,
    /// and its bytes. At 0 for a running attempt with no log yet, whose
    /// `output` is the last attempt's.
    pub cursor: String,
    /// True once the task is terminal: no more output will arrive.
    pub eof: bool,
    /// The filtered lines. `None` when no filter was requested, which keeps the
    /// unfiltered response exactly as it was before filtering existed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lines: Option<Vec<LogLine>>,
    /// Raw lines in the slice this response covers.
    pub total: usize,
    /// Lines the filter matched in that slice, before the line cap.
    pub matched: usize,
    pub truncated: bool,
    pub filtered: bool,
}

// ── db rows ──────────────────────────────────────────────────────────────────

#[derive(Debug, sqlx::FromRow)]
struct TaskLogRow {
    task_id: String,
    name: String,
    status: String,
    attempt: i64,
    /// Read by the one-task view. The run's view fills it too: both queries
    /// decode into this row, and one that left it out would fail the route.
    earlier_attempts: i64,
    scheduled_at: Option<String>,
    finished_at: Option<String>,
    output: Option<String>,
    /// The attempt the row's log is of, which writing of it, and the row's
    /// own `log`: what a log kept in the log store is found by and ends with.
    fence: i64,
    gen: i64,
    row_log: Option<String>,
    /// How many closed segments the attempt has, read with the row.
    segments: i64,
    /// `output` is the log as the log store keeps it, put together.
    #[sqlx(skip)]
    kept: bool,
}

/// Each of `rows`' `output` replaced by its log as the log store keeps it,
/// where it keeps it: its closed segments and its open part.
/// A row whose log is not kept there keeps what it read. Only the rows
/// `wanted` are put together: the others are not the request's. `false`
/// where a log moved on while it was read: the rows are to be read again.
async fn with_kept_logs(
    state: &AppState,
    rows: &mut [TaskLogRow],
    wanted: impl Fn(&TaskLogRow) -> bool,
) -> Result<bool, (StatusCode, String)> {
    let Some(store) = &state.log_store else {
        return Ok(true);
    };
    // The segments were counted in the statement that read the rows: what is
    // put together is of one moment.
    let tasks: Vec<dagron_artifact::log_segments::TaskRow<'_>> = rows
        .iter()
        .filter(|r| wanted(r))
        .map(|r| dagron_artifact::log_segments::TaskRow {
            task_id: &r.task_id,
            fence: r.fence,
            gen: r.gen,
            log: r.row_log.as_deref(),
            segments: r.segments,
        })
        .collect();
    let mut kept = match dagron_artifact::log_segments::kept_logs(store, &tasks).await {
        Ok(kept) => kept,
        Err(e) if dagron_artifact::log_segments::is_moved(&e) => return Ok(false),
        Err(e) => {
            // The store's own words can name its paths: they are the log's,
            // not the caller's.
            tracing::error!(error = %format!("{e:#}"), "a task's log could not be read from the log store");
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "the log store could not be read".to_string(),
            ));
        }
    };
    for row in rows.iter_mut() {
        if let Some(text) = kept.remove(&row.task_id) {
            row.output = Some(text);
            row.kept = true;
        }
    }
    Ok(true)
}

/// A log that moved on under every read of it, said so.
fn moved_on() -> (StatusCode, String) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "the log moved on each time it was read: ask again".to_string(),
    )
}

/// One superseded attempt, as the history endpoint returns it.
#[derive(Debug, Serialize)]
pub struct TaskAttemptLog {
    /// 1-based, the same counter the task view reports as `attempt`: one
    /// count for the task's life, which a rerun or a clear does not set back.
    pub attempt: i64,
    /// `iteration` — a `repeat:` pass whose `until` had not held yet — or
    /// `failed`, an attempt that errored and was retried. The distinction is
    /// the difference between "this loop is working" and "this keeps crashing".
    /// `rerun`, `retry` or `clear`: an attempt a person replaced, by that.
    pub reason: String,
    /// How the attempt had ended, for one a rerun, a retry or a clear
    /// replaced: `failed`, `cancelled`, `succeeded`, `skipped`. Absent for
    /// a worker's own retry, whose task was not terminal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// When the attempt was queued. Absent as `status` is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_at: Option<String>,
    pub output: String,
    /// Whether output was dropped to fit `DAGRON_ATTEMPT_LOG_BYTES`. Stored on
    /// the row, not inferred here: the cap may have changed since.
    pub retention_truncated: bool,
    pub finished_at: String,
    /// Lines the filter selected, when one was asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lines: Option<Vec<LogLine>>,
    pub total: usize,
    pub matched: usize,
    pub truncated: bool,
}

/// `GET /api/runs/{id}/tasks/{tid}/attempts` response.
#[derive(Debug, Serialize)]
pub struct TaskAttempts {
    pub task_id: String,
    pub name: String,
    /// The attempt currently on the task row. It is **not** in `attempts` —
    /// its output lives in `task_runs.output`, whole, and the task view reads
    /// it there. A client showing "iteration N of M" gets M from here. For a
    /// task a rerun or a clear put back that has not started again, it is the
    /// number its next attempt will have: one past the last in `attempts`.
    pub current_attempt: i64,
    /// Oldest first.
    pub attempts: Vec<TaskAttemptLog>,
    /// True when the history does not start at attempt 1 — earlier attempts
    /// existed and are not here. Two causes, and the field deliberately does
    /// not distinguish them because the reader's question is the same: the
    /// retention window dropped them (`DAGRON_ATTEMPT_LOG_KEEP`), or this
    /// response hit its own read cap. A history that silently starts at
    /// iteration 51 is a lie either way.
    pub evicted: bool,
    pub filtered: bool,
}

#[derive(Debug, sqlx::FromRow)]
struct TaskAttemptRow {
    attempt: i64,
    reason: String,
    status: Option<String>,
    scheduled_at: Option<String>,
    output: Option<String>,
    truncated: bool,
    finished_at: String,
}

/// Task rows for one run, in execution order. `scheduled_at` is NULL for a task
/// that never started, which must sort *after* the ones that did — otherwise a
/// run's log view opens on the tasks that produced no output.
const RUN_TASKS_SQL: &str = "SELECT task_id, name, status, attempt, earlier_attempts, scheduled_at, finished_at,
            output, fence, gen, row_log,
            (SELECT COUNT(*) FROM log_segments s WHERE s.task_id = t.task_id AND s.fence = t.fence) AS segments
     FROM (SELECT id AS task_id, name, status, attempt_base + attempt AS attempt,
                  attempt_base + CASE WHEN attempt > 1 THEN attempt - 1 ELSE 0 END AS earlier_attempts,
                  scheduled_at, finished_at, COALESCE(NULLIF(log, ''), output) AS output,
                  (CASE WHEN log IS NULL THEN version ELSE COALESCE(log_fence, version) END) AS fence,
                  COALESCE(log_gen, 0) AS gen, log AS row_log
           FROM task_runs WHERE run_id = $1) t
     ORDER BY scheduled_at IS NULL, scheduled_at, name";

// ── handlers ─────────────────────────────────────────────────────────────────

/// `GET /api/runs/{id}/logs[?q=&exclude=&regex=&level=&case=&context=&limit=&tail=&task=&status=]`
///
/// The whole run's task output as one attributed, filtered stream. Returns an
/// empty `lines` array (not 404) for a real run whose tasks produced nothing —
/// "this run logged nothing" is an answer, and a 404 would read as "wrong id".
pub async fn get_run_logs(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<RunLogs>, (StatusCode, String)> {
    let (filter, scope, filtered) = parse_request(raw)?;

    // Read again where a log moved on while it was read (a segment closed
    // twice, or the attempt begun again, between the count and the read).
    let mut reads = 0;
    let rows = loop {
        let mut rows = sqlx::query_as::<_, TaskLogRow>(RUN_TASKS_SQL)
            .bind(&id)
            .fetch_all(&state.read_pool)
            .await
            .map_err(internal)?;
        if with_kept_logs(&state, &mut rows, |r| {
            scope.selects(&r.task_id, &r.name, &r.status)
        })
        .await?
        {
            break rows;
        }
        reads += 1;
        if reads >= dagron_artifact::log_segments::READS {
            return Err(moved_on());
        }
    };

    // A run id that matches no task rows is either unknown or has no tasks yet.
    // Distinguish the two so a mistyped id doesn't look like a quiet run.
    if rows.is_empty() {
        // `CAST(1 AS BIGINT)` — a bare literal is INT4 and will not decode into i64, so
        // a run that exists but has no task rows would 500 instead of returning
        // the empty log list.
        let exists = sqlx::query_scalar::<_, i64>("SELECT CAST(1 AS BIGINT) FROM workflow_runs WHERE id = $1")
            .bind(&id)
            .fetch_optional(&state.read_pool)
            .await
            .map_err(internal)?
            .is_some();
        if !exists {
            return Err((StatusCode::NOT_FOUND, "run not found".into()));
        }
    }

    let limit = filter.effective_limit();
    let mut tasks = Vec::with_capacity(rows.len());
    let mut lines: Vec<RunLogLine> = Vec::new();
    let (mut total, mut matched, mut truncated, mut eof) = (0usize, 0usize, false, true);

    for row in &rows {
        let selected = scope.selects(&row.task_id, &row.name, &row.status);
        if !selected {
            tasks.push(RunLogTask {
                id: row.task_id.clone(),
                name: row.name.clone(),
                status: row.status.clone(),
                attempt: row.attempt,
                selected: false,
                total: 0,
                matched: 0,
                // Reported even for an unselected task: the picker shows when
                // each task ran, which is half of choosing one.
                started_at: row.scheduled_at.clone(),
                finished_at: row.finished_at.clone(),
            });
            continue;
        }
        if !is_terminal(&row.status) {
            eof = false;
        }
        // NOTE: only the *returned* lines are capped. `RUN_TASKS_SQL` has already
        // pulled this task's entire `output` into memory and the filter scans all
        // of it, so a 500MB task costs 500MB per request — and the run page polls
        // this. Bounding the read itself (scope pushed into the WHERE clause,
        // SQL-side slicing, per-task streaming) is tracked as known follow-up
        // work.
        let res = filter.apply(row.output.as_deref().unwrap_or_default());
        total += res.total;
        matched += res.matched;
        truncated |= res.truncated;
        tasks.push(RunLogTask {
            id: row.task_id.clone(),
            name: row.name.clone(),
            status: row.status.clone(),
            attempt: row.attempt,
            selected: true,
            total: res.total,
            matched: res.matched,
            started_at: row.scheduled_at.clone(),
            finished_at: row.finished_at.clone(),
        });
        lines.extend(res.lines.into_iter().map(|l| RunLogLine {
            task_id: row.task_id.clone(),
            task: row.name.clone(),
            attempt: row.attempt,
            n: l.n,
            level: l.level.as_str(),
            ts: l.ts,
            text: l.text,
            matched: l.matched,
        }));
    }

    // Merge-level cap. `tail` keeps the end of the run (the failure), which is
    // what a truncated log view should show by default.
    if lines.len() > limit {
        truncated = true;
        if filter.is_tail() {
            lines.drain(..lines.len() - limit);
        } else {
            lines.truncate(limit);
        }
    }

    Ok(Json(RunLogs {
        run_id: id,
        tasks,
        lines,
        total,
        matched,
        truncated,
        eof,
        filtered,
        limit,
    }))
}

/// `GET /api/runs/{id}/tasks/{tid}/logs[?offset=N][&<filter>]` — one task's
/// output, scoped to the run (so a task id can't be probed against the wrong
/// run). 404 if not found.
///
/// With `?offset=` it returns only the output past that char offset for live
/// tailing (#17): poll with `?offset=next_offset` until `eof`. With
/// `?window=N` it returns at most N characters from there (up to
/// [`MAX_WINDOW_CHARS`]), so a long log is read a window at a time: `size` is
/// the whole length, and `eof` waits for the last window of a finished task. A filter applies
/// **within** that slice, so a tailing client with `level=error` set appends
/// only the new error lines — while `next_offset` keeps advancing over the raw
/// text, so toggling the filter mid-tail never loses or repeats output.
pub async fn get_task_logs(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((id, tid)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
) -> Result<Json<TaskLogs>, (StatusCode, String)> {
    let (filter, scope, filtered) = parse_request(raw)?;

    let mut reads = 0;
    let row = loop {
        let row = sqlx::query_as::<_, TaskLogRow>(
            "SELECT task_id, name, status, attempt, earlier_attempts, scheduled_at, finished_at, output, fence, gen, row_log,
                    (SELECT COUNT(*) FROM log_segments s WHERE s.task_id = t.task_id AND s.fence = t.fence) AS segments
             FROM (SELECT id AS task_id, name, status, attempt_base + attempt AS attempt,
                          attempt_base + CASE WHEN attempt > 1 THEN attempt - 1 ELSE 0 END AS earlier_attempts,
                          scheduled_at, finished_at, COALESCE(NULLIF(log, ''), output) AS output,
                          (CASE WHEN log IS NULL THEN version ELSE COALESCE(log_fence, version) END) AS fence,
                          COALESCE(log_gen, 0) AS gen, log AS row_log
                   FROM task_runs WHERE id = $1 AND run_id = $2) t",
        )
        .bind(&tid)
        .bind(&id)
        .fetch_optional(&state.read_pool)
        .await
        .map_err(internal)?
        .ok_or((StatusCode::NOT_FOUND, "task not found in this run".to_string()))?;
        let mut one = [row];
        if with_kept_logs(&state, &mut one, |_| true).await? {
            let [row] = one;
            break row;
        }
        reads += 1;
        if reads >= dagron_artifact::log_segments::READS {
            return Err(moved_on());
        }
    };

    // A task that is not over and has no log of its own yet shows its last
    // attempt's `output`, which is not its log: a stream goes on from its
    // start.
    let unlogged = !row.kept
        && row.row_log.as_deref().unwrap_or_default().is_empty()
        && !is_terminal(&row.status);
    let full = row.output.unwrap_or_default();
    // No window asked for: the whole log, moved rather than copied.
    let (slice, offset, next_offset, size, end_byte) =
        if scope.offset.is_none() && scope.window.is_none() {
            let (chars, bytes) = (full.chars().count(), full.len());
            (full, 0, chars, chars, bytes)
        } else {
            window(&full, scope.offset, scope.window)
        };
    // Over once the task is, and the window reached the end of what it wrote.
    let eof = is_terminal(&row.status) && next_offset >= size;
    let cursor = format!(
        "{}:{}:{}:{}",
        row.task_id,
        row.fence,
        row.gen,
        if unlogged { 0 } else { end_byte }
    );

    let (output, lines, res) = if filtered {
        let res = filter.apply(&slice);
        let lines = res
            .lines
            .iter()
            .map(|l| LogLine {
                n: l.n,
                level: l.level.as_str(),
                ts: l.ts.clone(),
                text: l.text.clone(),
                matched: l.matched,
            })
            .collect();
        (res.to_text(), Some(lines), res)
    } else {
        // No filter asked for: return the slice untouched, byte for byte.
        let total = slice.lines().count();
        (slice, None, FilterResult { lines: Vec::new(), total, matched: total, truncated: false })
    };

    Ok(Json(TaskLogs {
        task_id: row.task_id,
        name: row.name,
        status: row.status,
        attempt: row.attempt,
        earlier_attempts: row.earlier_attempts,
        started_at: row.scheduled_at,
        finished_at: row.finished_at,
        output: Some(output),
        offset,
        next_offset,
        size,
        cursor,
        eof,
        lines,
        total: res.total,
        matched: res.matched,
        truncated: res.truncated,
        filtered,
    }))
}

/// The part of `full` a task view returns: from `offset` (in characters, the
/// start when absent) for at most `limit` characters (to the end when
/// absent). A window that stops short of the end stops after its last whole
/// line where it holds one, so a filter, which reads lines, never judges half
/// of one; a window with no line end in it is cut where its size says.
/// Returns the text, where it starts and ends in characters, the whole length
/// in characters, and the byte at which it ends. Slices on char boundaries
/// only, so it never panics on UTF-8, and walks the text once.
fn window(
    full: &str,
    offset: Option<usize>,
    limit: Option<usize>,
) -> (String, usize, usize, usize, usize) {
    let want_start = offset.unwrap_or(0);
    let want_end = limit.map(|n| want_start.saturating_add(n));
    // One walk: the bytes at the window's start and end, the last line end
    // inside it, and the whole length.
    let (mut from, mut to) = (None, None);
    let mut last_nl: Option<(usize, usize)> = None; // (chars, byte) just past a '\n'
    for (i, (b, c)) in full.char_indices().enumerate() {
        if i == want_start {
            from = Some(b);
        }
        if Some(i) == want_end {
            to = Some((i, b));
            break; // the rest is past the window: only counted, below
        }
        if c == '\n' && i >= want_start && want_end.is_none_or(|e| i < e) {
            last_nl = Some((i + 1, b + 1));
        }
    }
    // `chars().count()` counts without decoding, so the length is cheap
    // beside the walk, which stops at the window's end.
    let size = full.chars().count();
    let start = want_start.min(size);
    let from = from.unwrap_or(full.len());
    let (end, to) = match to {
        // Short of the end: back to the last line end in the window, if any.
        Some(cut) => last_nl.filter(|&(n, _)| n > start).unwrap_or(cut),
        None => (size, full.len()),
    };
    (full[from..to].to_string(), start, end, size, to)
}

/// `GET /api/runs/{id}/tasks/{tid}/output` response: a window of the task's
/// `output`, its stdout, the value `when:` and `{{ tasks.x.output }}` read.
#[derive(Debug, Serialize)]
pub struct TaskOutput {
    pub task_id: String,
    pub name: String,
    pub status: String,
    /// This window's text; `null` for a task with no output.
    pub output: Option<String>,
    /// Where this window starts and ends, in characters.
    pub offset: usize,
    pub next_offset: usize,
    /// The whole output's length in characters.
    pub size: usize,
    /// The task is over and this window reached the end of its output.
    pub eof: bool,
}

/// `GET /api/runs/{id}/tasks/{tid}/output[?offset=N][&window=M]` — a task's
/// `output` (its stdout, as it ended), `M` characters from `N` at a time (up
/// to and by default [`MAX_WINDOW_CHARS`]).
///
/// The run detail carries only the end of each task's output; this is the
/// whole of it, and the same text, so `output_chars` there is `size` here. It
/// is not the task's log (`…/logs`), which is stdout and stderr together.
/// The window is cut in the query, so the database sends no more than it.
pub async fn get_task_output(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((id, tid)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
) -> Result<Json<TaskOutput>, (StatusCode, String)> {
    let pairs = logfilter::parse_pairs(raw.as_deref().unwrap_or(""));
    let scope = Scope::from_pairs(&pairs).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let offset = scope.offset.unwrap_or(0);
    let window = scope.window.unwrap_or(MAX_WINDOW_CHARS);
    // `substr` counts from 1, in characters, on Postgres and SQLite alike.
    // id, name, status, the whole length, the window.
    type OutputRow = (String, String, String, Option<i64>, Option<String>);
    let row: Option<OutputRow> = sqlx::query_as(
        "SELECT id, name, status, CAST(length(output) AS BIGINT),
                substr(output, CAST($3 AS INTEGER), CAST($4 AS INTEGER))
         FROM task_runs WHERE id = $1 AND run_id = $2",
    )
    .bind(&tid)
    .bind(&id)
    .bind(
        i64::try_from(offset.saturating_add(1))
            .unwrap_or(i64::MAX)
            .min(i64::from(i32::MAX)),
    )
    .bind(i64::try_from(window).unwrap_or(i64::MAX))
    .fetch_optional(&state.read_pool)
    .await
    .map_err(internal)?;
    let (task_id, name, status, size, text) = row.ok_or((
        StatusCode::NOT_FOUND,
        "task not found in this run".to_string(),
    ))?;
    let size = usize::try_from(size.unwrap_or(0)).unwrap_or(0);
    let start = offset.min(size);
    let next_offset = start + text.as_deref().map_or(0, |t| t.chars().count());
    let eof = is_terminal(&status) && next_offset >= size;
    Ok(Json(TaskOutput {
        task_id,
        name,
        status,
        output: text,
        offset: start,
        next_offset,
        size,
        eof,
    }))
}

/// `GET /api/runs/{id}/tasks/{tid}/attempts[?<filter>]` — the iterations the
/// task view cannot show.
///
/// Scoped to the run like the task view, so a task id cannot be probed against
/// the wrong run. Takes the same filter grammar, so a filter typed on the log
/// view means the same thing here.
///
/// An empty `attempts` list is a real answer, not an error: a task that ran
/// once has no superseded attempts, and so does one that looped while retention
/// was off. `evicted` distinguishes "there were none" from "there were more
/// than we kept".
pub async fn get_task_attempts(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path((id, tid)): Path<(String, String)>,
    RawQuery(raw): RawQuery,
) -> Result<Json<TaskAttempts>, (StatusCode, String)> {
    let (filter, _scope, filtered) = parse_request(raw)?;

    let (name, current_attempt) =
        sqlx::query_as::<_, (String, i64)>(
            "SELECT name, attempt_base + CASE WHEN attempt > 1 THEN attempt ELSE 1 END FROM task_runs WHERE id = $1 AND run_id = $2",
        )
        .bind(&tid)
        .bind(&id)
        .fetch_optional(&state.read_pool)
        .await
        .map_err(internal)?
        .ok_or((StatusCode::NOT_FOUND, "task not found in this run".to_string()))?;

    // Newest first with a hard cap, then reversed. `DAGRON_ATTEMPT_LOG_KEEP=0`
    // disables eviction, and an unbounded retention policy must not imply an
    // unbounded response — this endpoint loads, filters and serializes every
    // row it reads. The rows stay on disk; `evicted` below reports that the
    // history shown does not start at the beginning, whether the cause was the
    // retention window or this cap.
    let mut rows = sqlx::query_as::<_, TaskAttemptRow>(
        "SELECT attempt, reason, status, scheduled_at, output, truncated, finished_at
         FROM task_attempts WHERE task_id = $1 ORDER BY attempt DESC LIMIT $2",
    )
    .bind(&tid)
    .bind(i64::try_from(dagron_core::attempt_log::MAX_READ).unwrap_or(i64::MAX))
    .fetch_all(&state.read_pool)
    .await
    .map_err(internal)?;
    rows.reverse();

    // The window keeps the newest; anything before the oldest retained row is
    // gone. Attempt numbering starts at 1, so a history that starts above it
    // has lost its beginning and must say so.
    let evicted = rows.first().is_some_and(|r| r.attempt > 1);

    let attempts = rows
        .into_iter()
        .map(|r| {
            let text = r.output.unwrap_or_default();
            let (output, lines, res) = if filtered {
                let res = filter.apply(&text);
                let lines = res
                    .lines
                    .iter()
                    .map(|l| LogLine {
                        n: l.n,
                        level: l.level.as_str(),
                        ts: l.ts.clone(),
                        text: l.text.clone(),
                        matched: l.matched,
                    })
                    .collect();
                (res.to_text(), Some(lines), res)
            } else {
                let total = text.lines().count();
                let res =
                    FilterResult { lines: Vec::new(), total, matched: total, truncated: false };
                (text, None, res)
            };
            TaskAttemptLog {
                attempt: r.attempt,
                reason: r.reason,
                status: r.status,
                scheduled_at: r.scheduled_at,
                output,
                retention_truncated: r.truncated,
                finished_at: r.finished_at,
                lines,
                total: res.total,
                matched: res.matched,
                truncated: res.truncated,
            }
        })
        .collect();

    Ok(Json(TaskAttempts {
        task_id: tid,
        name,
        current_attempt,
        attempts,
        evicted,
        filtered,
    }))
}

fn internal(err: sqlx::Error) -> (StatusCode, String) {
    tracing::error!(error = ?err, "db query failed");
    (StatusCode::INTERNAL_SERVER_ERROR, "database error".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_defaults_to_everything() {
        let s = Scope::from_pairs(&logfilter::parse_pairs("")).unwrap();
        assert!(s.selects("t1", "extract", "succeeded"));
        assert_eq!(s.offset, None);
    }

    #[test]
    fn scope_matches_task_by_name_or_id() {
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=extract")).unwrap();
        assert!(s.selects("t1", "extract", "succeeded"));
        assert!(!s.selects("t2", "load", "succeeded"));
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=t2")).unwrap();
        assert!(s.selects("t2", "load", "succeeded"));
        // Ids are opaque and exact; names are what humans type, so those are
        // matched case-insensitively.
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=EXTRACT")).unwrap();
        assert!(s.selects("t1", "extract", "succeeded"));
        assert!(!Scope::from_pairs(&logfilter::parse_pairs("task=T2")).unwrap().selects("t2", "load", "ok"));
    }

    #[test]
    fn scope_accepts_csv_and_repeats() {
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=extract,load")).unwrap();
        assert!(s.selects("t1", "extract", "succeeded"));
        assert!(s.selects("t2", "load", "succeeded"));
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=extract&task=load")).unwrap();
        assert!(s.selects("t2", "load", "succeeded"));
    }

    #[test]
    fn scope_ands_task_and_status() {
        let s = Scope::from_pairs(&logfilter::parse_pairs("task=extract&status=failed")).unwrap();
        assert!(s.selects("t1", "extract", "failed"));
        assert!(!s.selects("t1", "extract", "succeeded"), "status must also match");
        assert!(!s.selects("t2", "load", "failed"), "task must also match");
    }

    #[test]
    fn scope_rejects_a_non_numeric_offset() {
        assert!(Scope::from_pairs(&logfilter::parse_pairs("offset=soon")).is_err());
        assert_eq!(Scope::from_pairs(&logfilter::parse_pairs("offset=12")).unwrap().offset, Some(12));
    }

    /// `window` is the endpoint's own, not the filter's `limit` (a line cap):
    /// a number of at least one, held to the cap.
    #[test]
    fn a_window_is_a_positive_number_held_to_its_cap() {
        let scope = |q: &str| Scope::from_pairs(&logfilter::parse_pairs(q));
        assert_eq!(scope("window=100").unwrap().window, Some(100));
        assert_eq!(
            scope(&format!("window={}", MAX_WINDOW_CHARS + 1))
                .unwrap()
                .window,
            Some(MAX_WINDOW_CHARS)
        );
        assert!(scope("window=0").is_err());
        assert!(scope("window=lots").is_err());
        assert_eq!(
            scope("limit=5").unwrap().window,
            None,
            "limit stays the filter's"
        );
        let (_, _, filtering) = parse_request(Some("window=10".into())).unwrap();
        assert!(!filtering, "a window is not a filter");
    }

    /// A window short of the end stops after its last whole line, so a filter
    /// never judges half of one; with no line end in it, it is cut by size.
    #[test]
    fn a_window_ends_on_a_line_where_it_holds_one() {
        let full = "one\ntwo\nthree\n";
        assert_eq!(window(full, Some(0), Some(6)).0, "one\n", "not 'one\ntw'");
        assert_eq!(
            window(full, Some(4), Some(20)).0,
            "two\nthree\n",
            "the end is the end"
        );
        assert_eq!(
            window(full, Some(4), Some(2)).0,
            "tw",
            "no line end in it: by size"
        );
        assert_eq!(
            window(full, Some(0), Some(4)).0,
            "one\n",
            "a window that ends on one"
        );
    }

    /// A log read a window at a time comes back whole, each window ending
    /// where the next begins, on characters, not bytes.
    #[test]
    fn windows_tile_the_log_on_character_boundaries() {
        let full = "héllo wörld — ünïcode ✓\nsecond line\n";
        let size = full.chars().count();
        let mut read = String::new();
        let mut at = 0;
        while at < size {
            let (text, start, end, whole, end_byte) = window(full, Some(at), Some(4));
            assert_eq!((start, whole), (at, size));
            assert_eq!(&full[..end_byte], format!("{read}{text}"));
            read.push_str(&text);
            at = end;
        }
        assert_eq!(read, full);
        // No window: from the offset to the end, as before.
        assert_eq!(
            window(full, Some(2), None).0,
            full.chars().skip(2).collect::<String>()
        );
        assert_eq!(
            window(full, None, None),
            (full.to_string(), 0, size, size, full.len())
        );
        // Past the end: nothing, at the end.
        assert_eq!(
            window(full, Some(size + 9), Some(3)),
            (String::new(), size, size, size, full.len())
        );
    }

    #[test]
    fn parse_request_flags_filtering_only_when_asked() {
        let (_, _, filtering) = parse_request(Some("offset=10".into())).unwrap();
        assert!(!filtering, "tailing alone is not filtering");
        let (_, _, filtering) = parse_request(Some("offset=10&level=error".into())).unwrap();
        assert!(filtering);
        let (_, _, filtering) = parse_request(None).unwrap();
        assert!(!filtering);
    }

    #[test]
    fn parse_request_rejects_a_bad_filter_with_400() {
        let (code, msg) = parse_request(Some("regex=%5B".into())).unwrap_err();
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert!(msg.contains("invalid regex"), "the reason must reach the caller: {msg}");
        let (code, _) = parse_request(Some("level=loud".into())).unwrap_err();
        assert_eq!(code, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn csv_trims_and_drops_empties() {
        assert_eq!(csv(" a , ,b "), vec!["a".to_string(), "b".to_string()]);
        assert!(csv(",,").is_empty());
    }

    #[test]
    fn terminal_statuses_are_eof() {
        assert!(is_terminal("succeeded") && is_terminal("cancelled"));
        assert!(!is_terminal("running") && !is_terminal("awaiting_approval"));
    }
}
