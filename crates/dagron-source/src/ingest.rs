//! Queue-ingestion actor (v4).
//!
//! A `ractor` actor that turns a [`WorkflowSource`] stream into workflow runs.
//! It is the ingestion counterpart to the `WorkerPool` (dagron-executor):
//! where the worker actors pull *tasks* and execute them, the `IngestActor`
//! pulls *workflows* and persists them with `dagron_core::db::create_run`.
//!
//! It drives itself with a self-`cast` loop (`pre_start` kicks the first `Poll`;
//! each `handle` re-`cast`s the next), so a single submission is processed at a
//! time and run creation is naturally serialized.
//!
//! **Backpressure / influx absorption.** Before consuming a message, the actor
//! asks [`dagron_core::inflight::room`] what is in flight against
//! `max_inflight_runs` and `max_inflight_tasks`. While at the run cap, or with
//! no task room left, it sleeps briefly and re-polls *without* taking a
//! message — so under a large influx the messages pile up in the queue
//! (SQS/Kafka/Redis), not in the scheduler, and admission proceeds only as the
//! reconcile loop drains runs to terminal. The queue is the buffer; this
//! counter is the valve.
//!
//! The run a message holds is then counted by its own tasks, as every other
//! door counts it. It is expanded within the whole task cap: one that passes
//! it could never be admitted, however much finished, and is dead-lettered as
//! such. One that fits the cap but not the room left now is nacked for later
//! and not counted toward dead-lettering, as a capacity refusal is not; so
//! is one whose team is at its cap (`MAX_INFLIGHT_RUNS_PER_TEAM`), which the
//! write that would make it refuses.
//!
//! A source is read in order, and a message put back is the next one it
//! gives: so a run held at its team's cap holds the source behind it, as one
//! held for room does. Its position is committed with each run it becomes,
//! and cannot pass a message not yet made one. Teams that are not to wait on
//! each other here are given a shard each of a sharded stream, which takes
//! its shards in turn, so that a shard held holds only itself; or a source
//! each, read by an engine each.
//!
//! **Dead-letter routing (v4).** A submission can fail two ways: it doesn't parse
//! into a DAG (a *validation* failure — deterministic, so redelivering the same
//! bytes can never help; a run past the whole task cap is the same), or
//! `create_run` fails (possibly transient — a DB blip).
//! A parse failure is parked in the dead-letter store immediately; a `create_run`
//! failure is nacked for redelivery and only dead-lettered once it has failed
//! `max_validation_attempts` times (tracked per-payload in memory). Either way,
//! once a message is dead-lettered it is **acked** so it leaves the broker
//! instead of nack-looping forever. The poison message becomes a durable
//! `dead_letters` row an operator can inspect, redrive, or discard.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tracing::{info, warn};

use dagron_core::dag::DagGraph;
use dagron_core::db;
use dagron_core::expand::PastTheRoom;
use dagron_core::inflight::{self, Caps, TeamCaps};
use dagron_core::models::{trigger_kind, RunTrigger};
use dagron_core::metrics::Metrics;
use crate::source::{WorkflowMessage, WorkflowSource};

/// Sole message: advance the ingestion loop by one step.
pub enum IngestMsg {
    Poll,
}

/// Spawn arguments for [`IngestActor`].
pub struct IngestArgs {
    pub pool: db::Pool,
    pub source: Box<dyn WorkflowSource>,
    /// Admission cap — the actor will not create a new run while
    /// `count_active_runs() >= max_inflight_runs`. `0` (or less) disables the
    /// cap entirely.
    pub max_inflight_runs: i64,
    /// Second admission cap, on TASKS rather than runs, the incoming run's
    /// own counted with those in flight. `0` (or less) disables it. Runs
    /// alone are the wrong unit: a run of 100,000 tasks and one of four both
    /// count as one, so a fleet well under `MAX_INFLIGHT_RUNS` can be far
    /// past what the scheduler and the datastore can carry.
    pub max_inflight_tasks: i64,
    /// Each team's cap on its runs in flight (`MAX_INFLIGHT_RUNS_PER_TEAM`,
    /// SCALE_ROADMAP 1.5): a run of a team at its cap is put back for later,
    /// as one that does not fit the task cap yet is.
    pub team_caps: Arc<TeamCaps>,
    /// Set true once the source is permanently exhausted (one-shot file). The
    /// reconcile loop reads this to decide when draining is complete.
    pub exhausted: Arc<AtomicBool>,
    /// Process counters; the actor bumps `runs_created` on each persisted run.
    pub metrics: Arc<Metrics>,
    /// Name of the configured source (e.g. `file`/`redis`), stored on each
    /// dead-letter row so an operator knows which broker produced the poison.
    pub source_name: String,
    /// How many times a `create_run` failure for the same payload is retried
    /// (nacked) before the submission is dead-lettered. `1` = dead-letter on the
    /// first transient failure. Parse failures dead-letter immediately regardless.
    pub max_validation_attempts: i64,
}

pub struct IngestState {
    pool: db::Pool,
    source: Box<dyn WorkflowSource>,
    max_inflight_runs: i64,
    max_inflight_tasks: i64,
    team_caps: Arc<TeamCaps>,
    exhausted: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
    source_name: String,
    max_validation_attempts: i64,
    /// Per-payload `create_run` failure counter, so a transient failure is
    /// retried but a persistently-failing payload is eventually dead-lettered.
    /// Cleared when a payload finally succeeds or is dead-lettered, so it only
    /// ever holds the handful of currently-failing submissions.
    failures: HashMap<String, i64>,
}

/// How long to wait before re-checking admission while at the in-flight cap.
const THROTTLE: Duration = Duration::from_millis(250);
/// Backoff after a transient source error before retrying.
const ERROR_BACKOFF: Duration = Duration::from_secs(1);

pub struct IngestActor;

#[async_trait]
impl Actor for IngestActor {
    type Msg = IngestMsg;
    type State = IngestState;
    type Arguments = IngestArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<IngestMsg>,
        mut args: IngestArgs,
    ) -> Result<IngestState, ActorProcessingErr> {
        // Exactly-once resume: hand the source its durably-committed cursor
        // (written in the same transaction as the runs it accounts for) before
        // the first recv, so a redelivered position is never re-run. Failures
        // here degrade to at-least-once (the source's own checkpoint), never
        // block ingestion.
        match db::source_offset(&args.pool, &args.source_name).await {
            Ok(committed) => {
                if let Err(e) = args.source.set_committed_position(committed).await {
                    warn!(error = %e, "source rejected committed position — resuming from its own checkpoint");
                }
            }
            Err(e) => {
                warn!(error = %e, "committed-position lookup failed — resuming from the source's own checkpoint");
            }
        }
        myself.cast(IngestMsg::Poll)?;
        Ok(IngestState {
            pool: args.pool,
            source: args.source,
            max_inflight_runs: args.max_inflight_runs,
            max_inflight_tasks: args.max_inflight_tasks,
            team_caps: args.team_caps,
            exhausted: args.exhausted,
            metrics: args.metrics,
            source_name: args.source_name,
            max_validation_attempts: args.max_validation_attempts.max(1),
            failures: HashMap::new(),
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<IngestMsg>,
        msg: IngestMsg,
        state: &mut IngestState,
    ) -> Result<(), ActorProcessingErr> {
        let IngestMsg::Poll = msg;

        // ── Admission control: hold at the in-flight cap ───────────────────────
        // The check every door asks (`dagron_core::inflight`): a cap of `0` or
        // less is off, as the chart documents, and the task cap is counted
        // only where one is set, so the default path pays no extra round trip.
        let caps = Caps {
            runs: state.max_inflight_runs,
            tasks: state.max_inflight_tasks,
        };
        let room = match inflight::room(&state.pool, caps).await {
            Ok(Ok(room)) => room,
            // At the run cap, or no task room left: the message stays in the
            // source until there is.
            Ok(Err(_)) => {
                // SAFETY: ractor runs actors on tokio tasks; this sleep yields.
                tokio::time::sleep(THROTTLE).await;
                myself.cast(IngestMsg::Poll)?;
                return Ok(());
            }
            // A transient DB error must not kill the actor — it is the
            // admission valve for all ingestion. Back off and re-poll,
            // mirroring the source.recv error path below.
            Err(e) => {
                warn!(error = %e, "counting what is in flight failed — retrying after backoff");
                // SAFETY: ractor runs actors on tokio tasks, so sleeping here
                // yields cooperatively rather than blocking a thread.
                tokio::time::sleep(ERROR_BACKOFF).await;
                myself.cast(IngestMsg::Poll)?;
                return Ok(());
            }
        };

        // ── Pull one submission and turn it into a run ─────────────────────────
        match state.source.recv().await {
            Ok(Some(message)) => {
                // Exactly-once: a source with a resumable coordinate commits it
                // in the same transaction as the run (or the dead letter) —
                // `None` keeps the plain at-least-once path. Partitioned
                // sources namespace their cursor row per shard.
                let position = state
                    .source
                    .pending_position()
                    .map(|pp| (pp.offset_key(&state.source_name), pp.position));
                // The source the message came from, and where in it.
                let mut trigger = RunTrigger::engine(
                    trigger_kind::SOURCE,
                    format!("source:{}", state.source_name),
                );
                if let Some((_, at)) = &position {
                    trigger = trigger.of_event(at.clone());
                }
                // Expanded within the whole task cap, not the room left now: a
                // run past the whole cap could never be admitted, and is
                // dead-lettered below rather than put back for ever.
                let whole = usize::try_from(caps.tasks).ok().filter(|&cap| cap > 0);
                let built = DagGraph::from_yaml_within(&message.payload, whole);
                // One that fits the cap but not the room read before the
                // message was is put back for later, as a capacity refusal is.
                // The room is as old as the wait for the message: where that
                // was long, tasks have more likely finished than started, and
                // the next poll reads it afresh.
                if let Some(refused) = built.as_ref().ok().and_then(|dag| room.admit(dag)) {
                    info!(reason = %refused, "run does not fit the in-flight task cap yet — nacking for later redelivery");
                    if let Err(e) = state.source.nack(&message.handle).await {
                        warn!(error = %e, "nack failed — message redelivers after timeout");
                    }
                    tokio::time::sleep(THROTTLE).await;
                    myself.cast(IngestMsg::Poll)?;
                    return Ok(());
                }
                // Made within its team's cap on runs in flight (SCALE_ROADMAP
                // 1.5), which the write holds it to, as the APIs' writes do.
                // One at its cap is a capacity refusal, put back below.
                let built = built.map(|dag| dag.within_team_caps(state.team_caps.clone()));
                match built {
                    Ok(dag) => match create_run_at(
                        &state.pool,
                        &dag,
                        &message.payload,
                        &position,
                        &trigger,
                    )
                    .await
                    {
                        Ok(run_id) => {
                            state.metrics.inc_runs_created();
                            state.failures.remove(&message.payload); // clear any prior transient failures
                            info!(
                                %run_id,
                                name = %dag.spec.name,
                                tasks = dag.spec.tasks.len(),
                                "run created from queue"
                            );
                            // The run is already durably persisted; an ack
                            // failure must not kill the actor (that would both
                            // stop all ingestion and risk a duplicate run on
                            // redelivery). Log and keep going.
                            if let Err(e) = state.source.ack(&message.handle).await {
                                warn!(error = %e, %run_id, "ack failed — run persisted, message may redeliver");
                            }
                        }
                        // create_run can fail transiently (a DB blip), so retry
                        // via nack up to the threshold before giving up.
                        Err(e) => {
                            // A capacity refusal (#21 concurrency cap, a team's
                            // cap on runs in flight, or the constrained-host
                            // free-disk floor) is a "try later",
                            // not a poison: requeue without counting toward the
                            // dead-letter threshold, so a valid workflow submitted
                            // while the unit is full is never dead-lettered — it
                            // redelivers and starts once a run slot or some disk
                            // frees. Both conditions arrive in bursts and affect
                            // every message equally, which is exactly when
                            // dead-lettering would consume the whole backlog.
                            if dagron_core::models::is_capacity_refusal(&e) {
                                info!(error = %e, "datastore at capacity — nacking for later redelivery");
                                if let Err(e) = state.source.nack(&message.handle).await {
                                    warn!(error = %e, "nack failed — message redelivers after timeout");
                                }
                                // Same pacing as the in-flight valve above: on a
                                // source that redelivers promptly this would
                                // otherwise spin recv→refuse→nack until a slot frees.
                                tokio::time::sleep(THROTTLE).await;
                            } else {
                                // Copy the count out before the await below: the
                                // map entry is a live borrow of `state`, and
                                // holding it across a suspension point both
                                // conflicts with reading the setting and makes
                                // the future non-Send.
                                let count = {
                                    let c = state
                                        .failures
                                        .entry(message.payload.clone())
                                        .or_insert(0);
                                    *c += 1;
                                    *c
                                };
                                let max_attempts = effective_max_attempts(
                                    state.pool.clone(),
                                    state.max_validation_attempts,
                                )
                                .await;
                                if count >= max_attempts {
                                    let failures = count;
                                    state.failures.remove(&message.payload);
                                    dead_letter(
                                        state,
                                        &message,
                                        &e.to_string(),
                                        failures,
                                        &position,
                                    )
                                    .await;
                                } else {
                                    warn!(error = %e, attempt = count, "create_run failed — nacking for redelivery");
                                    if let Err(e) = state.source.nack(&message.handle).await {
                                        warn!(error = %e, "nack failed — message redelivers after timeout");
                                    }
                                }
                            }
                        }
                    },
                    // A parse failure is deterministic — redelivering the same
                    // bytes can never succeed, so dead-letter it immediately.
                    // So is a run with more task rows than may ever be in
                    // flight at once, until the cap is raised and it is
                    // redriven.
                    Err(e) => {
                        let why = if e.is::<PastTheRoom>() {
                            format!(
                                "the run expands past the {} task rows MAX_INFLIGHT_TASKS lets be \
                                 in flight at once, so it could never be admitted",
                                caps.tasks
                            )
                        } else {
                            format!("invalid workflow spec: {e}")
                        };
                        dead_letter(state, &message, &why, 1, &position).await;
                    }
                }
                myself.cast(IngestMsg::Poll)?;
            }
            Ok(None) => {
                info!("workflow source exhausted — ingestion stopping");
                state.exhausted.store(true, Ordering::SeqCst);
                myself.stop(Some("source exhausted".to_string()));
            }
            Err(e) => {
                // `{:#}` (not `%e`): print the whole anyhow chain. A source's
                // outermost context ("peek logical replication changes") names
                // the operation but not the cause, and the driver error under
                // it is the only thing that tells an operator whether the feed
                // is misconfigured, unauthorized, or fighting for a lock.
                warn!(error = format!("{e:#}"), "source recv error — retrying after backoff");
                tokio::time::sleep(ERROR_BACKOFF).await;
                myself.cast(IngestMsg::Poll)?;
            }
        }

        Ok(())
    }
}

/// Create the run, committing the source's coordinate in the same transaction
/// when one is pending (exactly-once); without a coordinate this is a plain
/// create (at-least-once). Either way the run is recorded as the source's.
async fn create_run_at(
    pool: &db::Pool,
    dag: &DagGraph,
    payload: &str,
    position: &Option<(String, String)>,
    trigger: &RunTrigger,
) -> anyhow::Result<String> {
    match position {
        Some((key, pos)) => {
            db::create_run_with_offset(pool, dag, payload, key, pos, Some(trigger)).await
        }
        None => db::create_run_triggered(pool, dag, payload, trigger).await,
    }
}

/// Attempts before a submission is parked, as configured *now*.
///
/// Read on the failure path rather than cached at startup, so changing the
/// policy in the console takes effect without restarting the engine. That costs
/// one indexed row read per ingestion failure — and ingestion failures are, by
/// construction, the uncommon case. Caching it would mean the console showing a
/// number the running process is not actually using, which is worse than the
/// read.
///
/// Falls back to the value the process started with (`DEAD_LETTER_MAX_ATTEMPTS`)
/// whenever the setting is unset, malformed, or the table is absent — a
/// standalone SQLite engine with no dagron-api alongside it has no `ui_settings`
/// table at all, and has to keep working exactly as before.
/// Takes the pool by value rather than `&IngestState`: the state owns a
/// `Box<dyn WorkflowSource>`, which is not `Sync`, so borrowing any part of it
/// across an await would make the actor's whole future non-`Send`. The pool is
/// an `Arc` internally, so cloning it costs a refcount.
async fn effective_max_attempts(pool: db::Pool, fallback: i64) -> i64 {
    #[derive(serde::Deserialize)]
    struct Stored {
        max_attempts: i64,
    }
    match db::ui_setting(&pool, "dead_letters").await {
        Ok(Some(raw)) => serde_json::from_str::<Stored>(&raw)
            .map(|s| s.max_attempts.max(1))
            .unwrap_or(fallback),
        _ => fallback,
    }
}

/// Park a poison submission in the dead-letter store — advancing the source's
/// committed coordinate in the same transaction when one is pending, so a
/// restart never re-parks the same event — then ack it off the source so it
/// stops redelivering. A failure to persist or ack must not kill the actor
/// (that would stall all ingestion); the worst case on a persist failure is the
/// message redelivers and is retried, so log and carry on.
async fn dead_letter(
    state: &mut IngestState,
    message: &WorkflowMessage,
    error: &str,
    failures: i64,
    position: &Option<(String, String)>,
) {
    let recorded = match position {
        Some((key, pos)) => {
            db::record_dead_letter_with_offset(&state.pool, &message.payload, error, key, failures, pos)
                .await
        }
        None => {
            db::record_dead_letter(&state.pool, &message.payload, error, &state.source_name, failures)
                .await
        }
    };
    match recorded {
        Ok(id) => {
            state.metrics.inc_dead_letters();
            warn!(dead_letter_id = %id, failures, %error, "submission dead-lettered");
            // Mirror to the broker's native DLQ (SQS DLQ / Kafka DLT / Redis DLQ
            // list / NATS DLQ subject) if one is configured. Best-effort: the
            // durable Postgres row above is the source of truth, so a broker
            // publish failure must not stall ingestion — log and continue to ack.
            if let Err(e) = state.source.dead_letter(&message.payload, error).await {
                warn!(error = %e, "broker dead-letter routing failed (Postgres row recorded)");
            }
            // The poison is now durably recorded; drop it from the broker.
            if let Err(e) = state.source.ack(&message.handle).await {
                warn!(error = %e, "ack of dead-lettered message failed — it may redeliver");
            }
        }
        Err(e) => {
            // Couldn't park it — nack so it isn't silently lost; it'll be retried.
            warn!(error = %e, "failed to record dead letter — nacking for redelivery");
            if let Err(e) = state.source.nack(&message.handle).await {
                warn!(error = %e, "nack failed — message redelivers after timeout");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::ChannelSource;

    /// End-to-end ingest routing: an unparseable submission is dead-lettered (and
    /// acked off the source), while a valid one alongside it still becomes a run.
    #[tokio::test]
    async fn invalid_payload_is_dead_lettered_valid_one_runs() {
        let path = std::env::temp_dir().join(format!("m54-ingest-{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        // Parses as YAML but not as a DagSpec → DagGraph::from_yaml errors.
        tx.send("just a string, not a dag".to_string()).await.unwrap();
        tx.send(
            "name: ok\ntasks:\n  - name: a\n    command: [\"true\"]\n".to_string(),
        )
        .await
        .unwrap();
        drop(tx); // sender closed → recv eventually yields None → actor stops

        let metrics = Arc::new(Metrics::new());
        let (_actor, handle) = IngestActor::spawn(
            None,
            IngestActor,
            IngestArgs {
                pool: pool.clone(),
                source: Box::new(ChannelSource::new(rx)),
                max_inflight_runs: 64,
                max_inflight_tasks: 0,
                team_caps: Arc::new(TeamCaps::off()),
                exhausted: Arc::new(AtomicBool::new(false)),
                metrics: Arc::clone(&metrics),
                source_name: "channel".to_string(),
                max_validation_attempts: 3,
            },
        )
        .await
        .unwrap();
        handle.await.unwrap(); // runs until the source drains, then stops

        let dead: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dead_letters")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(dead, 1, "the invalid payload is dead-lettered");
        let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(runs, 1, "the valid payload still became a run");
        // And is recorded as a message of this source. A channel has no
        // position to say where in it.
        let record: (String, String, Option<String>, Option<String>) =
            sqlx::query_as("SELECT kind, principal, source, event_id FROM run_triggers")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            record,
            (
                "source".to_string(),
                "engine".to_string(),
                Some("source:channel".to_string()),
                None
            )
        );

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A source that hands out its messages in turn and keeps those it was
    /// asked to put back, so a test can see what was nacked.
    struct NackingSource {
        messages: std::collections::VecDeque<String>,
        out: Option<String>,
        nacked: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl crate::source::WorkflowSource for NackingSource {
        async fn recv(&mut self) -> anyhow::Result<Option<WorkflowMessage>> {
            self.out = self.messages.pop_front();
            Ok(self.out.clone().map(|payload| WorkflowMessage {
                payload,
                handle: crate::source::AckHandle::None,
            }))
        }
        async fn nack(&mut self, _handle: &crate::source::AckHandle) -> anyhow::Result<()> {
            self.nacked.lock().unwrap().extend(self.out.take());
            Ok(())
        }
    }

    /// A run read from the source is counted by its own tasks against the
    /// task cap: one with more than the whole cap could never be admitted
    /// and is dead-lettered as such; one that fits the cap but not the room
    /// left is put back, neither a run nor a dead letter; one that fits is
    /// made. A run cap below zero is no cap.
    #[tokio::test]
    async fn a_run_is_counted_by_its_own_tasks_as_it_comes_in() {
        let path = std::env::temp_dir().join(format!("m54-room-{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        let wide = |n: usize| {
            let tasks: String = (0..n)
                .map(|i| format!("  - name: t{i}\n    command: [\"true\"]\n"))
                .collect();
            format!("name: w{n}\ntasks:\n{tasks}")
        };
        // Two tasks in flight, of a cap of four.
        let two = DagGraph::from_yaml(&wide(2)).unwrap();
        db::create_run(&pool, &two, &wide(2)).await.unwrap();

        let nacked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = NackingSource {
            messages: [wide(5), wide(3), wide(1)].into(),
            out: None,
            nacked: Arc::clone(&nacked),
        };
        let metrics = Arc::new(Metrics::new());
        let (_actor, handle) = IngestActor::spawn(
            None,
            IngestActor,
            IngestArgs {
                pool: pool.clone(),
                source: Box::new(source),
                max_inflight_runs: -1,
                max_inflight_tasks: 4,
                team_caps: Arc::new(TeamCaps::off()),
                exhausted: Arc::new(AtomicBool::new(false)),
                metrics: Arc::clone(&metrics),
                source_name: "room".to_string(),
                max_validation_attempts: 3,
            },
        )
        .await
        .unwrap();
        handle.await.unwrap();

        let dead: Vec<(String, String)> = sqlx::query_as("SELECT payload, error FROM dead_letters")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].0, wide(5), "five tasks pass a cap of four, whatever finishes");
        assert!(
            dead[0].1.contains("MAX_INFLIGHT_TASKS") && dead[0].1.contains("never be admitted"),
            "{}",
            dead[0].1
        );
        assert_eq!(
            *nacked.lock().unwrap(),
            vec![wide(3)],
            "two in flight and three more pass four: put back for later"
        );
        let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(runs, 2, "the one that fits is made beside the one in flight");
        assert_eq!(metrics.runs_created.load(Ordering::Relaxed), 1);

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// SCALE_ROADMAP 1.5: a run whose team is at its cap is put back for
    /// later, neither a run nor a dead letter, while another team's is made.
    #[tokio::test]
    async fn a_team_at_its_cap_is_put_back() {
        let path = std::env::temp_dir().join(format!("m54-team-{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        let of = |team: &str| {
            format!("name: w\nteam: {team}\ntasks:\n  - name: a\n    command: [\"true\"]\n")
        };
        // One of data's runs in flight, of a cap of one.
        db::create_run(&pool, &DagGraph::from_yaml(&of("data")).unwrap(), &of("data"))
            .await
            .unwrap();

        let nacked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let source = NackingSource {
            messages: [of("data"), of("ml")].into(),
            out: None,
            nacked: Arc::clone(&nacked),
        };
        let (_actor, handle) = IngestActor::spawn(
            None,
            IngestActor,
            IngestArgs {
                pool: pool.clone(),
                source: Box::new(source),
                max_inflight_runs: 0,
                max_inflight_tasks: 0,
                team_caps: Arc::new(TeamCaps::parse("data:1").unwrap()),
                exhausted: Arc::new(AtomicBool::new(false)),
                metrics: Arc::new(Metrics::new()),
                source_name: "team".to_string(),
                max_validation_attempts: 3,
            },
        )
        .await
        .unwrap();
        handle.await.unwrap();

        assert_eq!(*nacked.lock().unwrap(), vec![of("data")], "data at its cap: put back");
        let made: Vec<String> = sqlx::query_scalar("SELECT team FROM workflow_runs ORDER BY team")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(made, ["data", "ml"], "ml's run made beside data's one in flight");
        let dead: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dead_letters")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(dead, 0, "a team at its cap is not a poison");
        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// A positioned source for the exactly-once contract: every event carries a
    /// monotonically increasing coordinate; a fresh instance replays everything
    /// (a "restarted broker consumer" whose own acks were lost) until the actor
    /// hands it the datastore-committed cursor.
    struct CursorSource {
        events: Vec<(String, u64)>,
        committed: u64,
        idx: usize,
    }

    impl CursorSource {
        fn new(events: Vec<(String, u64)>) -> Self {
            Self { events, committed: 0, idx: 0 }
        }
    }

    #[async_trait]
    impl crate::source::WorkflowSource for CursorSource {
        async fn recv(&mut self) -> anyhow::Result<Option<WorkflowMessage>> {
            while let Some((_, pos)) = self.events.get(self.idx) {
                if *pos > self.committed {
                    let (payload, _) = &self.events[self.idx];
                    return Ok(Some(WorkflowMessage {
                        payload: payload.clone(),
                        handle: crate::source::AckHandle::None,
                    }));
                }
                self.idx += 1; // already committed — the replayed prefix
            }
            Ok(None) // drained
        }
        async fn ack(&mut self, _handle: &crate::source::AckHandle) -> anyhow::Result<()> {
            self.idx += 1;
            Ok(())
        }
        fn pending_position(&self) -> Option<crate::source::PendingPosition> {
            self.events
                .get(self.idx)
                .map(|(_, pos)| crate::source::PendingPosition::whole(pos.to_string()))
        }
        async fn set_committed_position(&mut self, position: Option<String>) -> anyhow::Result<()> {
            if let Some(p) = position {
                self.committed = p.parse().unwrap_or(0);
            }
            Ok(())
        }
    }

    /// Exactly-once: run + cursor commit atomically, so a full replay of the
    /// stream (the crash-redelivery case) creates zero duplicate runs and zero
    /// duplicate dead letters — the position table repositions the source past
    /// everything it already accounted for, poison included.
    #[tokio::test]
    async fn transactional_offsets_survive_full_replay_without_duplicates() {
        let path = std::env::temp_dir().join(format!("m54-eo-{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        let events = || {
            vec![
                ("name: a\ntasks:\n  - name: t\n    command: [\"true\"]\n".to_string(), 1),
                ("torn line, not a workflow".to_string(), 2),
                ("name: b\ntasks:\n  - name: t\n    command: [\"true\"]\n".to_string(), 3),
            ]
        };
        let run_actor = |src: CursorSource| {
            let pool = pool.clone();
            async move {
                let (_a, handle) = IngestActor::spawn(
                    None,
                    IngestActor,
                    IngestArgs {
                        pool,
                        source: Box::new(src),
                        max_inflight_runs: 64,
                        max_inflight_tasks: 0,
                        team_caps: Arc::new(TeamCaps::off()),
                        exhausted: Arc::new(AtomicBool::new(false)),
                        metrics: Arc::new(Metrics::new()),
                        source_name: "cursor-test".to_string(),
                        max_validation_attempts: 3,
                    },
                )
                .await
                .unwrap();
                handle.await.unwrap();
            }
        };

        // First pass: both runs land, the poison parks, the cursor reaches 3.
        run_actor(CursorSource::new(events())).await;
        let runs: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs").fetch_one(&pool).await.unwrap();
        let dead: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM dead_letters").fetch_one(&pool).await.unwrap();
        assert_eq!((runs, dead), (2, 1));
        assert_eq!(
            db::source_offset(&pool, "cursor-test").await.unwrap().as_deref(),
            Some("3"),
            "cursor committed with the work it accounts for"
        );

        // "Crash" replay: a fresh source re-offers the entire stream. The actor
        // hands it the committed cursor; nothing is re-created or re-parked.
        run_actor(CursorSource::new(events())).await;
        let runs2: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs").fetch_one(&pool).await.unwrap();
        let dead2: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM dead_letters").fetch_one(&pool).await.unwrap();
        assert_eq!((runs2, dead2), (2, 1), "full replay creates no duplicates — exactly-once");

        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }
}
