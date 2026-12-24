//! A run's end-of-run work, through the transactional outbox.
//!
//! Every path that ends a run writes its `run.completed` event in the
//! transaction that ends it. The work its end owes the world — the run sink,
//! OpenLineage's terminal event, the `notify.git` commit status and
//! `notify.webhook` / `notify.slack`, and CDEvents ([`crate::cdevents`]) — is
//! done from that event, each part by a
//! worker of its own draining its own sink of the outbox
//! ([`dagron_core::db::OutboxSink`]). None is done in the reconcile loop, so a
//! forge or a lineage backend that is down or slow holds back nothing but its
//! own part: runs end, and dispatch goes on, as fast as when it is up. And
//! none is lost to a crash between a run's end and its work, as it was where
//! the loop did it after committing the end.
//!
//! A part is retried with backoff while its backend fails, and given up after
//! [`MAX_ATTEMPTS`] (its row `dead`, with why). Delivery is at least once: a
//! worker that dies mid-part leaves its lease to lapse, and the part is done
//! again. Each part is safe to repeat — a commit status, a lineage event of
//! the same run, a run sink that keeps a ledger of each run — but for a
//! notification, which an operator may then read twice.
//!
//! An end is done only while it is still the run's: a run cancelled and rerun
//! before the cancel's end was done ends again, and that end is the one owed.
//! An end older than [`STALE_SECS`] when its part first reaches it is let go:
//! that is a part that was switched off, now on again, and not a slow one.

use std::sync::Arc;
use std::time::Duration;

use dagron_core::db::{self, OutboxSink};
use dagron_core::models::OutboxEvent;
use tokio::sync::{watch, Notify};
use tracing::{debug, info, warn};

use crate::hooks::RunSink;

/// The run sink's part ([`RunSink`]).
pub(crate) const RUN_SINK: OutboxSink<'static> = OutboxSink {
    name: "engine.run_sink",
    event_types: &["run.completed"],
    adopts_legacy: false,
};
/// OpenLineage's terminal event.
pub(crate) const LINEAGE: OutboxSink<'static> = OutboxSink {
    name: "engine.lineage",
    event_types: &["run.completed"],
    adopts_legacy: false,
};
/// The `notify.git` commit status.
pub(crate) const FORGE: OutboxSink<'static> = OutboxSink {
    name: "engine.forge",
    event_types: &["run.completed"],
    adopts_legacy: false,
};
/// `notify.webhook` / `notify.slack`, and the global notification defaults.
pub(crate) const NOTIFY: OutboxSink<'static> = OutboxSink {
    name: "engine.notify",
    event_types: &["run.completed"],
    adopts_legacy: false,
};

/// The inbox of the conversation that started the run (`ctx.workflow`,
/// `ctx.task`): its end, as a `run.ended` event (`dagron_core::agent`).
pub(crate) const CONVERSATIONS: OutboxSink<'static> = OutboxSink {
    name: "engine.conversations",
    event_types: &["run.completed"],
    adopts_legacy: false,
};

/// The run's attestation ([`crate::attest`]), where a signing key is given.
pub(crate) const ATTEST: OutboxSink<'static> = OutboxSink {
    name: "engine.attest",
    event_types: &["run.completed"],
    adopts_legacy: false,
};

/// The run's CDEvents ([`crate::cdevents`]).
#[cfg(feature = "ops")]
pub(crate) const CDEVENTS: OutboxSink<'static> = OutboxSink {
    name: "engine.cdevents",
    event_types: &["run.completed"],
    adopts_legacy: false,
};

/// Ends a worker claims at once, and does side by side.
const BATCH: i64 = 16;
/// The lease on a claimed end: longer than any part's own timeout.
const LEASE_SECS: i64 = 120;
/// How long a worker with nothing to do waits before it looks again, unless
/// the loop tells it a run has ended first.
const IDLE: Duration = Duration::from_secs(2);
/// Tries of one part of one end before it is given up.
pub(crate) const MAX_ATTEMPTS: i64 = 8;
/// The first retry's delay; each after doubles it, to [`MAX_BACKOFF_SECS`].
const BACKOFF_SECS: i64 = 5;
const MAX_BACKOFF_SECS: i64 = 3600;
/// An end this old when its part first reaches it is not done.
pub(crate) const STALE_SECS: i64 = 24 * 3600;
/// The longest a lineage post may take.
const LINEAGE_TIMEOUT: Duration = Duration::from_secs(15);
/// The longest any part may take, its own timeouts within it: well inside
/// [`LEASE_SECS`], so that a hung part is a failed try, retried, and not
/// one another replica starts again while it still runs.
pub(crate) const PART_TIMEOUT: Duration = Duration::from_secs(60);

/// One part of the end-of-run work, with what it needs.
#[derive(Clone)]
pub(crate) enum Part {
    RunSink(Arc<dyn RunSink>),
    Lineage(Arc<dagron_lineage::OpenLineageClient>),
    Forge(Arc<dagron_forge::ForgeClient>),
    Notify,
    Conversations,
    Attest(Arc<crate::attest::Attester>),
    #[cfg(feature = "ops")]
    CdEvents(Arc<crate::cdevents::CdEvents>),
}

impl Part {
    /// The lease on a claimed end of this part: past the longest it may
    /// take ([`Part::timeout`]).
    fn lease_secs(&self) -> i64 {
        match self {
            #[cfg(feature = "ops")]
            Part::CdEvents(_) => crate::cdevents::LEASE_SECS,
            _ => LEASE_SECS,
        }
    }

    /// The longest this part of an end may take. CDEvents keeps its own
    /// budget within this, by the number of events a run has.
    fn timeout(&self) -> Duration {
        match self {
            #[cfg(feature = "ops")]
            Part::CdEvents(_) => crate::cdevents::MAX_BUDGET,
            _ => PART_TIMEOUT,
        }
    }

    /// Whether an end older than [`STALE_SECS`] is let go. Not a
    /// conversation's: a handler parked on its run waits for the end however
    /// late it comes, where a commit status or a notification a day late is
    /// one nobody wants. Nor an attestation: a record of what ran is wanted
    /// however late, and a chain with a run missing from it is one an auditor
    /// asks about.
    fn lets_stale_go(&self) -> bool {
        !matches!(self, Part::Conversations | Part::Attest(_))
    }

    /// Whether an end this part no longer owes is given up, dead and saying
    /// why, rather than let go as done. An attestation's: it is a record of
    /// each end, and an end left unattested (its run rerun or gone before it
    /// was done) is a gap in it to be seen, not passed over.
    fn keeps_what_it_did_not_do(&self) -> bool {
        matches!(self, Part::Attest(_))
    }

    pub(crate) fn sink(&self) -> &'static OutboxSink<'static> {
        match self {
            Part::RunSink(_) => &RUN_SINK,
            Part::Lineage(_) => &LINEAGE,
            Part::Forge(_) => &FORGE,
            Part::Notify => &NOTIFY,
            Part::Conversations => &CONVERSATIONS,
            Part::Attest(_) => &ATTEST,
            #[cfg(feature = "ops")]
            Part::CdEvents(_) => &CDEVENTS,
        }
    }

    /// Do this part of `run_id`'s end in `status`, of the outbox row `end`,
    /// written as the run ended at `ended_at` (`None` for an end no event
    /// carries).
    async fn run(
        &self,
        pool: &db::Pool,
        end: &str,
        ended_at: Option<&str>,
        run_id: &str,
        status: &str,
    ) -> Result<(), Undone> {
        match self {
            Part::RunSink(sink) => {
                sink.on_run_completed(run_id, status).await;
                Ok(())
            }
            Part::Lineage(ol) => {
                let job = db::workflow_name_for_run(pool, run_id)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| run_id.to_string());
                let datasets = super::run_lineage_datasets(pool, run_id).await;
                let outcome = dagron_lineage::RunOutcome::from_run_status(status);
                match tokio::time::timeout(
                    LINEAGE_TIMEOUT,
                    ol.emit_run_completed(run_id, &job, outcome, &datasets),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(Undone::Failed(format!("OpenLineage emit failed: {e:#}"))),
                    Err(_) => Err(Undone::Failed(format!(
                        "OpenLineage emit took longer than {}s",
                        LINEAGE_TIMEOUT.as_secs()
                    ))),
                }
            }
            Part::Forge(forge) => super::forge_status(forge, pool, run_id, status).await.map_err(Undone::Failed),
            Part::Notify => {
                crate::notify::notify_run_event(pool, run_id, status).await;
                Ok(())
            }
            // A run no conversation started is nothing to do: one read.
            Part::Conversations => db::report_run_to_conversation(pool, run_id, status)
                .await
                .map(|_| ())
                .map_err(|e| Undone::Failed(format!("putting the run's end in its conversation's inbox: {e:#}"))),
            Part::Attest(attester) => attester.attest(pool, end, ended_at, run_id, status).await.map(|_| ()),
            #[cfg(feature = "ops")]
            Part::CdEvents(cd) => cd.send_run_end(pool, end, run_id).await.map_err(Undone::Failed),
        }
    }
}

/// The parts this engine does: the run sink where its build has one, lineage,
/// the forge, the attestation and CDEvents where they are configured, and
/// notifications and conversations' inboxes always.
pub(crate) fn parts(
    run_sink: Arc<dyn RunSink>,
    lineage: Option<dagron_lineage::OpenLineageClient>,
    forge: Option<Arc<dagron_forge::ForgeClient>>,
    attester: Option<Arc<crate::attest::Attester>>,
) -> Vec<Part> {
    let mut parts = Vec::new();
    if run_sink.delivers() {
        parts.push(Part::RunSink(run_sink));
    }
    if let Some(ol) = lineage {
        parts.push(Part::Lineage(Arc::new(ol)));
    }
    if let Some(forge) = forge {
        parts.push(Part::Forge(forge));
    }
    parts.push(Part::Notify);
    parts.push(Part::Conversations);
    if let Some(attester) = attester {
        parts.push(Part::Attest(attester));
    }
    #[cfg(feature = "ops")]
    if let Some(cd) = crate::cdevents::CdEvents::from_env() {
        info!("CDEvents enabled (DAGRON_CDEVENTS_URL)");
        parts.push(Part::CdEvents(Arc::new(cd)));
    }
    parts
}

/// Say that every end written from now on is owed each of `parts`, before
/// any run of this engine can end.
pub(crate) async fn register(pool: &db::Pool, parts: &[Part]) -> anyhow::Result<()> {
    for part in parts {
        db::register_outbox_sink(pool, part.sink()).await?;
    }
    Ok(())
}

/// A worker for each of `parts`, until the engine stops ([`Workers::finish`]).
/// `ended` is how the reconcile loop says that a run has ended, so that its
/// end is done at once rather than at the next look.
pub(crate) fn spawn(pool: db::Pool, parts: Vec<Part>, ended: Arc<Notify>) -> Workers {
    let (stop, stopping) = watch::channel(false);
    let mut handles = Vec::with_capacity(parts.len());
    for part in parts {
        let (pool, ended, stopping) = (pool.clone(), Arc::clone(&ended), stopping.clone());
        info!(sink = part.sink().name, "end-of-run worker started");
        handles.push(tokio::spawn(async move {
            work(pool, part, ended, stopping).await
        }));
    }
    Workers { stop, handles }
}

/// The workers [`spawn`] started. An engine that stops asks them to finish
/// ([`Workers::finish`]) before it closes its pool: a one-shot run's ends are
/// done by the engine that ran it, not left owed to one that may never come,
/// and no worker is still draining when the pool is closed under it.
pub(crate) struct Workers {
    stop: watch::Sender<bool>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Workers {
    /// Ask each worker to stop once it has done what its part owes now, and
    /// wait for that up to `within`. As it finishes, each worker is the only
    /// drainer of its part in this engine, so no end is claimed by a drainer
    /// that is going away and left to its lease. Returns whether every worker
    /// finished in time; any that did not are stopped where they are, and the
    /// ends they held are done by the next engine once their leases lapse.
    pub(crate) async fn finish(self, within: Duration) -> bool {
        let _ = self.stop.send(true);
        let deadline = tokio::time::Instant::now() + within;
        let mut finished = true;
        for mut handle in self.handles {
            if finished && tokio::time::timeout_at(deadline, &mut handle).await.is_ok() {
                continue;
            }
            finished = false;
            handle.abort();
        }
        finished
    }
}

async fn work(pool: db::Pool, part: Part, ended: Arc<Notify>, mut stopping: watch::Receiver<bool>) {
    let sink = part.sink();
    // Until the engine asks it to stop, or is gone without asking.
    while !*stopping.borrow() {
        // Asked for before the claim, so that an end committed while it runs
        // wakes the wait after it.
        let woken = ended.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let n = match drain_once(&pool, &part).await {
            Ok(n) => n,
            Err(e) => {
                warn!(error = %e, sink = sink.name, "end-of-run drain failed");
                0
            }
        };
        if n == 0 {
            tokio::select! {
                _ = &mut woken => {}
                _ = tokio::time::sleep(IDLE) => {}
                changed = stopping.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
        }
    }
    // The engine is stopping: what this part owes now is done before it goes.
    // An end that fails is tried again after a backoff, so not again here.
    match drain_all(&pool, &part).await {
        Ok(0) => {}
        Ok(n) => info!(
            sink = sink.name,
            ends = n,
            "end-of-run work done as the engine stops"
        ),
        Err(e) => {
            warn!(error = %e, sink = sink.name, "end-of-run drain failed as the engine stops")
        }
    }
}

/// [`drain_once`] until nothing of `part`'s is left to claim now. Returns how
/// many were claimed in all.
pub(crate) async fn drain_all(pool: &db::Pool, part: &Part) -> anyhow::Result<usize> {
    let mut total = 0;
    loop {
        match drain_once(pool, part).await? {
            0 => return Ok(total),
            n => total += n,
        }
    }
}

/// Do each of `parts` for `run_id`'s end in `status`, once, each spawned:
/// a run a release before the outbox left its end to the loop for
/// (`completion_pending_at`), whose event is no part's.
pub(crate) fn spawn_once(pool: &db::Pool, parts: &[Part], run_id: &str, status: &str) {
    for part in parts {
        let (pool, part) = (pool.clone(), part.clone());
        let (run_id, status) = (run_id.to_string(), status.to_string());
        tokio::spawn(async move {
            let end = format!("before-10.7/{run_id}");
            if let Err(e) = part.run(&pool, &end, None, &run_id, &status).await {
                warn!(sink = part.sink().name, %run_id, error = %e, "an end-of-run part failed");
            }
        });
    }
}

/// Claim a batch of `part`'s ends and do them side by side. Returns how many
/// were claimed.
pub(crate) async fn drain_once(pool: &db::Pool, part: &Part) -> anyhow::Result<usize> {
    let sink = part.sink();
    // The claim that carries when each event was written, which is what an
    // end is too old by.
    let rows = db::claim_outbox_batch_for_uplink(pool, sink, BATCH, part.lease_secs()).await?;
    let n = rows.len();
    let mut done = tokio::task::JoinSet::new();
    for row in rows {
        let (pool, part) = (pool.clone(), part.clone());
        done.spawn(async move { deliver(&pool, &part, row).await });
    }
    while let Some(result) = done.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                warn!(error = %e, sink = sink.name, "recording an end-of-run part failed")
            }
            Err(e) => warn!(error = %e, sink = sink.name, "an end-of-run part panicked"),
        }
    }
    Ok(n)
}

/// Why a part did not do an end.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Undone {
    /// It failed: tried again after a backoff, to [`MAX_ATTEMPTS`].
    Failed(String),
    /// It can never be done: given up now, and why kept with it.
    Never(String),
}

impl std::fmt::Display for Undone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Undone::Failed(why) | Undone::Never(why) => f.write_str(why),
        }
    }
}

/// What an end's part is to do, by its event and what the run is now.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Owed {
    /// Do it, for this run in this status.
    Do { run_id: String, status: String },
    /// Nothing, and why.
    Nothing(&'static str),
}

/// Whether the end `ev` is still owed: its run is in the status it ended in,
/// and it is not older than [`STALE_SECS`] (`age_secs`, where its time
/// parsed). `now` is the run's status as read now, `None` for a run gone.
pub(crate) fn owed(ev: &OutboxEvent, age_secs: Option<i64>, now: Option<&str>) -> Owed {
    #[derive(serde::Deserialize)]
    struct Ended {
        run_id: String,
        status: String,
    }
    let Ok(ended) = serde_json::from_str::<Ended>(&ev.payload) else {
        return Owed::Nothing("its payload names no run and status");
    };
    if age_secs.is_some_and(|a| a > STALE_SECS) {
        return Owed::Nothing("older than a day");
    }
    match now {
        None => Owed::Nothing("its run is gone"),
        Some(s) if s != ended.status => Owed::Nothing("its run has been rerun since"),
        Some(_) => Owed::Do {
            run_id: ended.run_id,
            status: ended.status,
        },
    }
}

async fn deliver(pool: &db::Pool, part: &Part, row: db::OutboxUplinkRow) -> anyhow::Result<()> {
    let sink = part.sink().name;
    let age = chrono::DateTime::parse_from_rfc3339(&row.created_at)
        .ok()
        .map(|at| (chrono::Utc::now() - at.with_timezone(&chrono::Utc)).num_seconds());
    let age = if part.lets_stale_go() { age } else { None };
    // Written in the transaction that ended the run, with the time it stamped
    // on the run as it ended (`finished_at`): which end this is.
    let ended_at = row.created_at;
    let ev = row.event;
    let status = match db::run_status(pool, &ev.run_id).await {
        Ok(s) => s.map(|s| s.to_string()),
        // Not knowing is no reason to give the end up: as a failed try.
        Err(e) => return fail(pool, sink, &ev, &format!("reading the run: {e:#}")).await,
    };
    let (run_id, st) = match owed(&ev, age, status.as_deref()) {
        Owed::Do { run_id, status } => (run_id, status),
        Owed::Nothing(why) if part.keeps_what_it_did_not_do() => {
            return give_up(pool, sink, &ev, &format!("not done: {why}")).await;
        }
        Owed::Nothing(why) => {
            debug!(sink, event_id = %ev.id, run_id = %ev.run_id, why, "an end that is no longer owed");
            db::mark_outbox_delivered(pool, sink, &ev.id).await?;
            return Ok(());
        }
    };
    let timeout = part.timeout();
    match tokio::time::timeout(timeout, part.run(pool, &ev.id, Some(&ended_at), &run_id, &st)).await {
        Ok(Ok(())) => db::mark_outbox_delivered(pool, sink, &ev.id).await?,
        Ok(Err(Undone::Failed(e))) => fail(pool, sink, &ev, &e).await?,
        Ok(Err(Undone::Never(why))) => give_up(pool, sink, &ev, &why).await?,
        Err(_) => {
            let e = format!("took longer than {}s", timeout.as_secs());
            fail(pool, sink, &ev, &e).await?
        }
    }
    Ok(())
}

/// `ev`'s part given up now, as it can never be done: dead, `why` kept with it
/// (`outbox_deliveries.last_error`) and counted among the sink's dead.
async fn give_up(pool: &db::Pool, sink: &str, ev: &OutboxEvent, why: &str) -> anyhow::Result<()> {
    warn!(sink, event_id = %ev.id, run_id = %ev.run_id, why, "an end-of-run part can never be done: given up");
    db::mark_outbox_dead(pool, sink, &ev.id, why).await?;
    Ok(())
}

/// One failed try of `ev`'s part: again after a backoff, or given up.
async fn fail(pool: &db::Pool, sink: &str, ev: &OutboxEvent, error: &str) -> anyhow::Result<()> {
    let attempt = ev.attempts + 1;
    if attempt >= MAX_ATTEMPTS {
        warn!(sink, run_id = %ev.run_id, attempts = attempt, %error, "an end-of-run part is given up");
        db::mark_outbox_dead(pool, sink, &ev.id, error).await?;
        return Ok(());
    }
    let delay = backoff_secs(ev.attempts);
    let retry_at = (chrono::Utc::now() + chrono::TimeDelta::seconds(delay)).to_rfc3339();
    warn!(sink, run_id = %ev.run_id, attempt, retry_in_secs = delay, %error, "an end-of-run part failed; it is tried again");
    db::mark_outbox_failed(pool, sink, &ev.id, error, &retry_at).await?;
    Ok(())
}

/// [`BACKOFF_SECS`] doubled `attempts` times, to [`MAX_BACKOFF_SECS`].
pub(crate) fn backoff_secs(attempts: i64) -> i64 {
    let shift = attempts.clamp(0, 16) as u32;
    BACKOFF_SECS
        .saturating_mul(1i64 << shift)
        .min(MAX_BACKOFF_SECS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(payload: &str) -> OutboxEvent {
        OutboxEvent {
            id: "e".into(),
            run_id: "r".into(),
            event_type: "run.completed".into(),
            payload: payload.into(),
            attempts: 0,
            created_at: "2026-10-19T00:00:00+00:00".into(),
        }
    }

    #[test]
    fn a_conversations_inbox_is_owed_its_runs_end_however_late() {
        // A handler parked on its run waits however long that run took to be
        // reported; a commit status or a notification a day late is let go.
        assert!(!Part::Conversations.lets_stale_go());
        assert!(Part::Notify.lets_stale_go());
        assert_eq!(Part::Conversations.sink().name, "engine.conversations");
        let sinks: Vec<&str> = parts(Arc::new(crate::hooks::NoopRunSink), None, None, None)
            .iter()
            .map(|p| p.sink().name)
            .collect();
        assert!(sinks.contains(&"engine.conversations"), "{sinks:?}");
        assert!(!sinks.contains(&"engine.attest"), "no key, no attestation: {sinks:?}");
    }

    /// An attestation is owed its run's end however late, as a conversation
    /// is; and it is a part only where a key is given.
    #[test]
    fn an_attestation_is_owed_its_runs_end_however_late() {
        let attester = Arc::new(crate::attest::Attester::new(
            dagron_crypto::bundle::SigningKey::from_bytes(&[5u8; 32]),
            "local",
        ));
        let part = Part::Attest(Arc::clone(&attester));
        assert!(part.keeps_what_it_did_not_do(), "an end it cannot attest is a gap to be seen");
        assert!(!Part::Conversations.keeps_what_it_did_not_do() && !Part::Notify.keeps_what_it_did_not_do());
        assert!(!part.lets_stale_go());
        assert_eq!(part.sink().name, "engine.attest");
        let sinks: Vec<&str> = parts(Arc::new(crate::hooks::NoopRunSink), None, None, Some(attester))
            .iter()
            .map(|p| p.sink().name)
            .collect();
        assert!(sinks.contains(&"engine.attest"), "{sinks:?}");
    }

    #[test]
    fn an_end_is_owed_while_it_is_still_the_runs() {
        let ev = event(r#"{"run_id":"r","status":"cancelled"}"#);
        assert_eq!(
            owed(&ev, Some(5), Some("cancelled")),
            Owed::Do {
                run_id: "r".into(),
                status: "cancelled".into()
            }
        );
        assert_eq!(
            owed(&ev, None, Some("cancelled")),
            Owed::Do {
                run_id: "r".into(),
                status: "cancelled".into()
            },
            "an unparseable time is no reason to let it go"
        );
        assert_eq!(
            owed(&ev, Some(5), Some("running")),
            Owed::Nothing("its run has been rerun since")
        );
        assert_eq!(
            owed(&ev, Some(5), Some("succeeded")),
            Owed::Nothing("its run has been rerun since")
        );
        assert_eq!(owed(&ev, Some(5), None), Owed::Nothing("its run is gone"));
        assert_eq!(
            owed(&ev, Some(STALE_SECS + 1), Some("cancelled")),
            Owed::Nothing("older than a day")
        );
        assert_eq!(
            owed(&event("{}"), Some(5), Some("cancelled")),
            Owed::Nothing("its payload names no run and status")
        );
    }

    /// A forge that answers every request `201` and records each body's
    /// `state`, in arrival order.
    #[cfg(feature = "ops")]
    async fn stub_forge() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let states = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = states.clone();
        tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.ends_with(b"}") {
                    match conn.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let text = String::from_utf8_lossy(&buf);
                if let Some(at) = text.find("\"state\":\"") {
                    let state = text[at + 9..].split('"').next().unwrap_or("").to_string();
                    seen.lock().unwrap().push(state);
                }
                let _ = conn
                    .write_all(
                        b"HTTP/1.1 201 Created\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                    )
                    .await;
            }
        });
        (base, states)
    }

    #[cfg(feature = "ops")]
    const NOTIFY_GIT: &str = "name: ci\n\
        parameters: { commit_sha: 4b4708e725f29891d22b4c96af9f0a403ff51c7c }\n\
        notify:\n  git: { provider: github, repo: acme/etl, sha: \"{{ commit_sha }}\" }\n\
        tasks:\n- name: a\n  command: [\"true\"]\n";

    #[cfg(feature = "ops")]
    async fn temp_pool() -> (db::Pool, std::path::PathBuf) {
        let path =
            std::env::temp_dir().join(format!("module54_run_end_{}.db", uuid::Uuid::new_v4()));
        (db::init_pool(path.to_str().unwrap()).await.unwrap(), path)
    }

    /// The status of `sink`'s row of each end of `run_id`, and its tries.
    #[cfg(feature = "ops")]
    async fn rows(pool: &db::Pool, sink: &str, run_id: &str) -> Vec<(String, i64)> {
        sqlx::query_as(
            "SELECT d.status, d.attempts FROM outbox_deliveries d JOIN event_outbox e ON e.id = d.outbox_id
             WHERE d.sink = ? AND e.run_id = ? ORDER BY e.created_at",
        )
        .bind(sink)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    /// A cancelled run's commit status is posted by the forge's part, from its
    /// event, once; and an end superseded before its part reached it (the run
    /// rerun) is never posted.
    #[tokio::test]
    #[cfg(feature = "ops")]
    async fn an_end_is_posted_by_its_part_once_and_a_superseded_one_never() {
        let (pool, path) = temp_pool().await;
        let (base, states) = stub_forge().await;
        let forge = Part::Forge(Arc::new(dagron_forge::ForgeClient::github("token", base)));
        register(&pool, std::slice::from_ref(&forge)).await.unwrap();
        let dag = crate::dag::DagGraph::from_yaml(NOTIFY_GIT).unwrap();

        let run = db::create_run(&pool, &dag, NOTIFY_GIT).await.unwrap();
        assert!(db::cancel_run(&pool, &run).await.unwrap().is_some());
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 1);
        assert_eq!(
            *states.lock().unwrap(),
            ["error"],
            "a cancelled run's check"
        );
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 0, "once");
        assert_eq!(
            rows(&pool, FORGE.name, &run).await,
            [("delivered".to_string(), 0)]
        );

        states.lock().unwrap().clear();
        let rerun = db::create_run(&pool, &dag, NOTIFY_GIT).await.unwrap();
        assert!(db::cancel_run(&pool, &rerun).await.unwrap().is_some());
        assert!(db::rerun_from_failed(&pool, &rerun)
            .await
            .unwrap()
            .is_some());
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 1);
        assert!(
            states.lock().unwrap().is_empty(),
            "the superseded cancel is not posted"
        );
        assert_eq!(
            rows(&pool, FORGE.name, &rerun).await,
            [("delivered".to_string(), 0)]
        );

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The status, tries and last error of `sink`'s row of each end of
    /// `run_id`, in the order the ends were written.
    #[cfg(feature = "ops")]
    async fn rows_why(pool: &db::Pool, sink: &str, run_id: &str) -> Vec<(String, i64, Option<String>)> {
        sqlx::query_as(
            "SELECT d.status, d.attempts, d.last_error FROM outbox_deliveries d JOIN event_outbox e ON e.id = d.outbox_id
             WHERE d.sink = ? AND e.run_id = ? ORDER BY e.created_at",
        )
        .bind(sink)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    /// An attestation is of the end it is owed, or of none. An end the run is
    /// still in is attested once. An end superseded before the part reached it
    /// is not signed with the rows of what ran after it, whether the run is
    /// running again or has ended again in the same status: it is given up,
    /// dead and saying why, and the end after it is attested as its own.
    #[tokio::test]
    #[cfg(feature = "ops")]
    async fn an_attestation_is_of_its_own_end_or_given_up_saying_why() {
        const SEALED: &str = "name: sealed\ntasks:\n- name: a\n  command: [\"true\"]\n";
        let (pool, path) = temp_pool().await;
        let attest = Part::Attest(Arc::new(crate::attest::Attester::new(
            dagron_crypto::bundle::SigningKey::from_bytes(&[5u8; 32]),
            "local",
        )));
        register(&pool, std::slice::from_ref(&attest)).await.unwrap();
        let dag = crate::dag::DagGraph::from_yaml(SEALED).unwrap();
        let ends = |run: String| {
            let pool = pool.clone();
            async move {
                let mut ids: Vec<String> = db::run_attestations(&pool, &run).await.unwrap().into_iter().map(|a| a.end_id).collect();
                ids.sort();
                ids
            }
        };
        let end_ids = |run: String| {
            let pool = pool.clone();
            async move {
                let ids: Vec<String> = sqlx::query_scalar(
                    "SELECT id FROM event_outbox WHERE run_id = ? AND event_type = 'run.completed' ORDER BY created_at",
                )
                    .bind(&run)
                    .fetch_all(&pool)
                    .await
                    .unwrap();
                ids
            }
        };

        // The end the run is still in.
        let run = db::create_run(&pool, &dag, SEALED).await.unwrap();
        assert!(db::cancel_run(&pool, &run).await.unwrap().is_some());
        assert_eq!(drain_once(&pool, &attest).await.unwrap(), 1);
        assert_eq!(rows(&pool, ATTEST.name, &run).await, [("delivered".to_string(), 0)]);
        assert_eq!(ends(run.clone()).await, end_ids(run.clone()).await);

        // Rerun before the part reached its end: running again.
        let running = db::create_run(&pool, &dag, SEALED).await.unwrap();
        assert!(db::cancel_run(&pool, &running).await.unwrap().is_some());
        assert!(db::rerun_from_failed(&pool, &running).await.unwrap().is_some());
        assert_eq!(drain_once(&pool, &attest).await.unwrap(), 1);
        let got = rows_why(&pool, ATTEST.name, &running).await;
        assert_eq!((got[0].0.as_str(), got[0].1), ("dead", 1), "{got:?}");
        assert!(got[0].2.as_deref().is_some_and(|why| why.contains("rerun")), "{got:?}");
        assert!(ends(running.clone()).await.is_empty(), "nothing signed as that end");

        // Rerun and ended again, in the same status, before the part reached
        // the first end: the rows are the second end's, and are signed as its
        // alone.
        let again = db::create_run(&pool, &dag, SEALED).await.unwrap();
        assert!(db::cancel_run(&pool, &again).await.unwrap().is_some());
        assert!(db::rerun_from_failed(&pool, &again).await.unwrap().is_some());
        assert!(db::cancel_run(&pool, &again).await.unwrap().is_some());
        assert_eq!(drain_once(&pool, &attest).await.unwrap(), 2);
        let got = rows_why(&pool, ATTEST.name, &again).await;
        assert_eq!(got.iter().map(|r| (r.0.as_str(), r.1)).collect::<Vec<_>>(), [("dead", 1), ("delivered", 0)], "{got:?}");
        assert!(got[0].2.as_deref().is_some_and(|why| why.contains("was rerun before this end was attested")), "{got:?}");
        let ids = end_ids(again.clone()).await;
        assert_eq!(ends(again.clone()).await, [ids[1].clone()], "the second end's, as its own");

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A forge that is down costs its own part a try, again after a backoff,
    /// and nothing else: the run has ended, and the notification part of the
    /// same end is done.
    #[tokio::test]
    #[cfg(feature = "ops")]
    async fn a_forge_that_is_down_is_tried_again_and_holds_back_no_other_part() {
        let (pool, path) = temp_pool().await;
        // A port nothing listens on.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let forge = Part::Forge(Arc::new(dagron_forge::ForgeClient::github("token", base)));
        let parts = [forge.clone(), Part::Notify];
        register(&pool, &parts).await.unwrap();
        let dag = crate::dag::DagGraph::from_yaml(NOTIFY_GIT).unwrap();

        let run = db::create_run(&pool, &dag, NOTIFY_GIT).await.unwrap();
        assert!(db::cancel_run(&pool, &run).await.unwrap().is_some());
        assert_eq!(
            db::run_status(&pool, &run).await.unwrap(),
            Some(crate::models::RunStatus::Cancelled)
        );

        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 1);
        assert_eq!(
            rows(&pool, FORGE.name, &run).await,
            [("pending".to_string(), 1)]
        );
        let (error, next): (Option<String>, String) = sqlx::query_as(
            "SELECT last_error, next_attempt_at FROM outbox_deliveries WHERE sink = ?",
        )
        .bind(FORGE.name)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(error
            .unwrap_or_default()
            .contains("forge commit status post failed"));
        assert!(
            next > chrono::Utc::now().to_rfc3339(),
            "again after a backoff: {next}"
        );
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 0, "not before");

        assert_eq!(drain_once(&pool, &Part::Notify).await.unwrap(), 1);
        assert_eq!(
            rows(&pool, NOTIFY.name, &run).await,
            [("delivered".to_string(), 0)]
        );

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// An end whose part has failed its last try is given up, with why.
    #[tokio::test]
    #[cfg(feature = "ops")]
    async fn an_end_whose_part_fails_its_last_try_is_given_up() {
        let (pool, path) = temp_pool().await;
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let forge = Part::Forge(Arc::new(dagron_forge::ForgeClient::github("token", base)));
        register(&pool, std::slice::from_ref(&forge)).await.unwrap();
        let dag = crate::dag::DagGraph::from_yaml(NOTIFY_GIT).unwrap();
        let run = db::create_run(&pool, &dag, NOTIFY_GIT).await.unwrap();
        assert!(db::cancel_run(&pool, &run).await.unwrap().is_some());
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 1, "enrolled");

        // As though it had been tried all but once, and was due now.
        sqlx::query("UPDATE outbox_deliveries SET attempts = ?, next_attempt_at = '2020-01-01T00:00:00+00:00'")
            .bind(MAX_ATTEMPTS - 1)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(drain_once(&pool, &forge).await.unwrap(), 1);
        assert_eq!(
            rows(&pool, FORGE.name, &run).await,
            [("dead".to_string(), MAX_ATTEMPTS)]
        );

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The ends written while every worker waits idle are done by the workers
    /// finishing as the engine stops, not left owed: each finishes its own
    /// part, and none is left draining once `finish` returns.
    #[tokio::test]
    #[cfg(feature = "ops")]
    async fn a_stopping_engine_s_workers_do_what_is_owed_before_they_go() {
        const QUICK: &str = "name: quick\ntasks:\n- name: a\n  command: [\"true\"]\n";
        let (pool, path) = temp_pool().await;
        let parts = vec![Part::Notify, Part::Conversations];
        register(&pool, &parts).await.unwrap();
        // Never told a run has ended: what the workers do is their first look
        // (nothing yet), then the stop.
        let workers = spawn(pool.clone(), parts, Arc::new(Notify::new()));
        tokio::time::sleep(Duration::from_millis(200)).await;

        let dag = crate::dag::DagGraph::from_yaml(QUICK).unwrap();
        let mut runs = Vec::new();
        for _ in 0..(BATCH + 3) {
            let run = db::create_run(&pool, &dag, QUICK).await.unwrap();
            assert!(db::cancel_run(&pool, &run).await.unwrap().is_some());
            runs.push(run);
        }

        let asked = std::time::Instant::now();
        assert!(workers.finish(Duration::from_secs(10)).await, "in time");
        assert!(
            asked.elapsed() < IDLE,
            "at once, not at the next look: {:?}",
            asked.elapsed()
        );
        for run in &runs {
            for sink in [NOTIFY.name, CONVERSATIONS.name] {
                assert_eq!(
                    rows(&pool, sink, run).await,
                    [("delivered".to_string(), 0)],
                    "{sink}"
                );
            }
        }

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A worker that cannot finish in time is stopped where it is, and said so.
    #[tokio::test]
    async fn workers_that_do_not_finish_in_time_are_stopped() {
        let (stop, _) = watch::channel(false);
        let hung = tokio::spawn(std::future::pending::<()>());
        let workers = Workers {
            stop,
            handles: vec![hung],
        };
        assert!(!workers.finish(Duration::from_millis(50)).await);
    }

    #[test]
    fn backoff_doubles_to_an_hour() {
        assert_eq!(backoff_secs(0), 5);
        assert_eq!(backoff_secs(1), 10);
        assert_eq!(backoff_secs(6), 320);
        assert_eq!(backoff_secs(10), 3600);
        assert_eq!(backoff_secs(i64::MAX), 3600);
        assert_eq!(backoff_secs(-3), 5);
    }
}
