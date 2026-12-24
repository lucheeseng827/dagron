//! A task's log as the engine's own views read it: from the log
//! store where one keeps it ([`dagron_artifact::log_segments`]), else from
//! its row, as before.

use std::collections::HashMap;
use std::sync::OnceLock;

use dagron_artifact::log_segments::{is_moved, kept_logs, Moved, SegmentStore, TaskRow, READS};
#[cfg(feature = "ops")]
use {
    dagron_artifact::log_segments::kept_tails,
    dagron_core::models::{LogTail, TaskLogEnd},
};

use crate::db;

static STORE: OnceLock<Option<SegmentStore>> = OnceLock::new();

/// The log store this engine keeps logs in, set once as it starts.
pub(crate) fn keep_in(store: Option<SegmentStore>) {
    let _ = STORE.set(store);
}

fn store() -> Option<&'static SegmentStore> {
    STORE.get().and_then(Option::as_ref)
}

/// `rows`' logs: each its log as the store keeps it, else its row's `log`,
/// else its `output`. The rows were read with their segments counted, in one
/// statement, so what is put together is of one moment.
async fn logs_of(
    store: &SegmentStore,
    rows: Vec<db::TaskLogRow>,
) -> anyhow::Result<HashMap<String, String>> {
    let tasks: Vec<TaskRow<'_>> = rows
        .iter()
        .map(|(id, fence, gen, log, _, segments)| TaskRow {
            task_id: id,
            fence: *fence,
            gen: *gen,
            log: log.as_deref(),
            segments: *segments,
        })
        .collect();
    let mut kept = kept_logs(store, &tasks).await?;
    Ok(rows
        .into_iter()
        .map(|(id, _, _, log, output, _)| {
            let text = kept
                .remove(&id)
                .or(log.filter(|l| !l.is_empty()))
                .or(output)
                .unwrap_or_default();
            (id, text)
        })
        .collect())
}

/// Each task's log of `run_id`, by task id, for the run-wide view: its
/// streamed log, else its `output`, or what the store keeps of it; whole
/// where it is at most `max_chars` characters, else its end, starting on a
/// line ([`dagron_core::models::LogTail`]). Cut in the query, and of a kept
/// log only the segments its end reaches are read, so no task's log is held
/// whole. Of the tasks `only` names where it names some: the others' logs
/// are not read, and are not in the map.
#[cfg(feature = "ops")]
pub(crate) async fn run_logs(
    pool: &db::Pool,
    run_id: &str,
    only: Option<&[String]>,
    max_chars: usize,
) -> anyhow::Result<HashMap<String, TaskLogEnd>> {
    let Some(store) = store() else {
        return db::task_log_tails(pool, run_id, only, max_chars).await;
    };
    // Read again where a log moved on while it was read.
    for _ in 0..READS {
        let rows = db::task_log_tail_rows(pool, run_id, only, max_chars).await?;
        match tails_of(store, rows, max_chars).await {
            Err(e) if is_moved(&e) => continue,
            done => return done,
        }
    }
    Err(Moved.into())
}

/// `rows`' logs' ends, as [`run_logs`] reads them where a store keeps logs:
/// each the end of its log as the store keeps it, else of its row, with the
/// status and attempt of the row it was read with.
#[cfg(feature = "ops")]
async fn tails_of(
    store: &SegmentStore,
    rows: Vec<db::TaskLogTailRow>,
    max_chars: usize,
) -> anyhow::Result<HashMap<String, TaskLogEnd>> {
    let tasks: Vec<TaskRow<'_>> = rows
        .iter()
        .map(|(id, fence, gen, log_state, shown, segments, ..)| TaskRow {
            task_id: id,
            fence: *fence,
            gen: *gen,
            // The row's `log`, whose end is the end shown where it has one.
            log: dagron_core::models::row_log_of(*log_state, shown.as_deref()),
            segments: *segments,
        })
        .collect();
    let mut kept = kept_tails(store, &tasks, max_chars).await?;
    Ok(rows
        .into_iter()
        .map(|(id, _, _, _, shown, _, size, status, attempt)| {
            let log = match kept.remove(&id) {
                Some((text, cut)) => LogTail::from_end(text, cut, None),
                None => {
                    let size = size.and_then(|n| usize::try_from(n).ok()).unwrap_or(0);
                    LogTail::from_end(shown.unwrap_or_default(), size > max_chars, Some(size))
                }
            };
            (id, TaskLogEnd { status, attempt, log })
        })
        .collect())
}

/// One task's log of `run_id`, as [`run_logs`] reads it, and of that task
/// alone; `None` where the run has no such task.
#[cfg(feature = "ops")]
pub(crate) async fn task_log(
    pool: &db::Pool,
    run_id: &str,
    task_id: &str,
) -> anyhow::Result<Option<String>> {
    let Some(store) = store() else {
        return db::task_log(pool, run_id, task_id).await;
    };
    for _ in 0..READS {
        let Some(row) = db::task_log_row(pool, run_id, task_id).await? else {
            return Ok(None);
        };
        match logs_of(store, vec![row]).await {
            Err(e) if is_moved(&e) => continue,
            done => return Ok(done?.remove(task_id)),
        }
    }
    Err(Moved.into())
}

/// One task's log of `run_id` from the character `offset` on, and the whole
/// log's length in characters, cut in the query where the row holds the log
/// ([`db::task_log_from`]). `Ok(None)` where a log store is kept: the caller
/// reads the log whole ([`task_log`]). `Ok(Some(None))` where the run has no
/// such task.
#[cfg(feature = "ops")]
pub(crate) async fn task_log_from(
    pool: &db::Pool,
    run_id: &str,
    task_id: &str,
    offset: usize,
) -> anyhow::Result<Option<Option<(String, usize)>>> {
    if store().is_some() {
        return Ok(None);
    }
    Ok(Some(
        db::task_log_from(pool, run_id, task_id, offset).await?,
    ))
}
