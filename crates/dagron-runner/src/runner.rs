//! The run loop: a session at a time, its tasks run on this host's executor.
//!
//! A task is run by dagron-executor's own [`WorkerPool`], as the engine runs
//! its own: the same redaction, caps, teardown of work whose claim is gone,
//! and the same result. What the engine's database does for it is dagron-api's
//! here, over the protocol:
//!
//! - **One heartbeat a session.** The pool's per-task lease renewal is asked
//!   of a [`Keeper`] that answers from what the session's last heartbeat said
//!   ([`State::cancel`]), and makes no call: a task told to stop is stopped
//!   within a second of the heartbeat that said so.
//! - **Logs and results** go up from the uplink ([`uplink`]): a task's log in
//!   segments, a second at a time, and its result once its log is up. The end
//!   of its log is held for its answer while dagron-api cannot be reached,
//!   within the result's own give-up; one dagron-api refuses for good is
//!   dropped, and the result goes at once.
//! - **A session that is gone** (its lease lapsed while this host was cut
//!   off) has its tasks stopped: dagron-api has taken them back already. The
//!   runner opens another and goes on.
//! - **A session cut off** (no heartbeat answered for half its lease, with
//!   [`Config::self_fence`] on) is fenced: its tasks are stopped within a
//!   budget that has them gone before the lease can lapse, and nothing more
//!   is said of them. dagron-api's sweep hands them on once the lease has
//!   lapsed, so that a task never runs here and elsewhere at once. A result
//!   whose work ended before the fence is still said, also one that was
//!   still waiting for the uplink when the fence came.
//! - **A task that succeeded while dagron-api was out of reach**, and that was
//!   taken back before that could be said, may come to this runner again. It is
//!   not run a second time: how it came out is said of the new attempt
//!   ([`Shared::succeeded_unheard`]).
//! - **Drain**: on a signal, or when dagron-api says so, the runner takes
//!   nothing more, lets what it runs finish, closes its session and exits. A
//!   second signal stops the tasks now.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use dagron_core::runner::{Held, Job, LogSegment, OpenSession, Outcome, RegisterRequest, Report};
use dagron_executor::executor::LogChunk;
use dagron_executor::fence;
use dagron_executor::worker::{DispatchPayload, LeaseKeeper, Stopped, TaskResult, WorkerPool};
use tokio::sync::{mpsc, watch, Notify};

use crate::client::{Backoff, CallError, Client};
use crate::config::Config;
use crate::host::Host;

/// How long a claim long-polls.
const CLAIM_WAIT_SECS: u64 = 30;

/// How often the pool asks the [`Keeper`] of a running task: locally, so as
/// often as a stop should be heard.
const KEEPER_EVERY: Duration = Duration::from_secs(1);

/// How long a log waits to be sent with what follows it.
const LOG_HOLD: Duration = Duration::from_secs(1);

/// The most of a log sent at once: well under dagron-api's body limit.
const LOG_SEGMENT_MAX: usize = 1024 * 1024;

/// The most of a task's output a result carries: its end.
const OUTPUT_MAX: usize = 4 * 1024 * 1024;

/// How long a result is tried before it is given up, from when it reaches the
/// uplink, the end of its log held for its answer first: by then the session
/// has lapsed, and the task been taken back.
const RESULT_GIVE_UP: Duration = Duration::from_secs(15 * 60);

/// How long a success that was not taken is kept for when its task comes back:
/// longer than a line is cut for a night, or a weekend's start.
const UNHEARD_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// The most of them kept, the newest: each holds the end of a task's output.
const UNHEARD_MOST: usize = 64;

/// The first line of the log of an attempt that ran nothing, since the one
/// before it had succeeded: what follows is what that one printed.
const SAID_AGAIN: &str = "dagron-runner: not run again. The attempt before this one succeeded while dagron \
    could not be reached; this is what it printed:";

/// Whether, and how, the runner is asked to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Shutdown {
    /// Run.
    No,
    /// Drain: take nothing more, finish what runs, exit.
    Drain,
    /// Stop what runs, say so, exit.
    Now,
}

/// A watch the run loop reads its [`Shutdown`] from: SIGTERM or Ctrl-C drain,
/// and a second one stops now.
pub fn shutdown_on_signals() -> watch::Receiver<Shutdown> {
    let (tx, rx) = watch::channel(Shutdown::No);
    tokio::spawn(async move {
        for next in [Shutdown::Drain, Shutdown::Now] {
            wait_for_signal().await;
            match next {
                Shutdown::Drain => tracing::info!(
                    "asked to stop: draining (no new tasks; a second signal stops the running ones)"
                ),
                _ => tracing::warn!("asked again: stopping the running tasks"),
            }
            if tx.send(next).is_err() {
                return;
            }
        }
    });
    rx
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// What this process holds: each task it runs, or has yet to say the result
/// of, and those it is to stop.
#[derive(Default)]
pub(crate) struct State {
    held: HashMap<String, Holding>,
    /// Each `(task, fence)` whose work is to stop.
    cancel: HashSet<(String, i64)>,
    /// Each session's fence, where the runner fences: from when the last
    /// heartbeat that was answered (or the open) was sent.
    sessions: HashMap<String, SessionLease>,
    /// Each `(task, fence)` given up on its session's fence, with the budget
    /// its work is to be gone within: stopped, and nothing more said of it.
    fenced: HashMap<(String, i64), Duration>,
    /// Each task that succeeded here and whose success dagron-api has not
    /// taken: it has not been heard, or it came too late.
    unheard: HashMap<String, Unheard>,
}

/// A success dagron-api has not taken, and the attempt it was of.
#[derive(Debug, Clone)]
struct Unheard {
    fence: i64,
    attempt: i64,
    /// Its `DAGRON_IDEMPOTENCY_KEY`.
    key: Option<String>,
    output: String,
    at: Instant,
}

struct SessionLease {
    clock: fence::Clock,
    /// The session's run loop is over: its clock goes once it holds nothing.
    over: bool,
}

#[derive(Debug, Clone)]
struct Holding {
    fence: i64,
    /// The attempt's `DAGRON_IDEMPOTENCY_KEY`: the next claim's too where this
    /// one's session is lost, and another where the task is run again.
    key: Option<String>,
    session_id: String,
    /// Its result reached the uplink and is being said: a fence after that
    /// does not take it back. It ended before the fence, and dagron-api
    /// refuses it anyway if the task is no longer the session's.
    saying: bool,
}

#[derive(Default)]
pub(crate) struct Shared {
    state: Mutex<State>,
    /// A task's result was said: a full runner may claim again, and a
    /// draining one may be done.
    freed: Notify,
    /// [`Config::self_fence`].
    self_fence: bool,
    /// How many tasks this runner gave up on a fence.
    self_fenced: AtomicU64,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn held(&self) -> usize {
        self.lock().held.len()
    }

    fn held_by(&self, session_id: &str) -> Vec<Held> {
        self.lock()
            .held
            .iter()
            .filter(|(_, h)| h.session_id == session_id)
            .map(|(id, h)| Held {
                task_id: id.clone(),
                fence: h.fence,
            })
            .collect()
    }

    fn session_of(&self, task_id: &str) -> Option<Holding> {
        self.lock().held.get(task_id).cloned()
    }

    /// Stop the work of `tasks` of `session_id`.
    fn cancel(&self, session_id: &str, tasks: &[String]) {
        let mut state = self.lock();
        let stop: Vec<(String, i64)> = tasks
            .iter()
            .filter_map(|id| {
                state
                    .held
                    .get(id)
                    .filter(|h| h.session_id == session_id)
                    .map(|h| (id.clone(), h.fence))
            })
            .collect();
        state.cancel.extend(stop);
    }

    /// Stop the work of every task of `session_id`, or of every task.
    fn cancel_all(&self, session_id: Option<&str>) {
        let mut state = self.lock();
        let stop: Vec<(String, i64)> = state
            .held
            .iter()
            .filter(|(_, h)| session_id.is_none_or(|s| h.session_id == s))
            .map(|(id, h)| (id.clone(), h.fence))
            .collect();
        state.cancel.extend(stop);
    }

    /// The task's result was said, or will never be: it holds nothing now.
    fn forget(&self, task_id: &str, fence: i64) {
        let mut state = self.lock();
        let session = match state.held.get(task_id) {
            Some(h) if h.fence == fence => state.held.remove(task_id).map(|h| h.session_id),
            _ => None,
        };
        let pair = (task_id.to_string(), fence);
        state.cancel.remove(&pair);
        state.fenced.remove(&pair);
        if let Some(sid) = session {
            state.drop_clock_if_done(&sid);
        }
        drop(state);
        self.freed.notify_waiters();
    }

    /// A session was opened, by a request sent at `sent`, for `lease`: its
    /// fence counts from there.
    fn lease_opened(&self, session_id: &str, sent: tokio::time::Instant, lease: Duration) {
        if !self.self_fence {
            return;
        }
        self.lock().sessions.insert(
            session_id.to_string(),
            SessionLease {
                clock: fence::Clock::new(sent, lease),
                over: false,
            },
        );
    }

    /// A heartbeat sent at `sent` was answered: the session's lease runs
    /// from there.
    fn renewed(&self, session_id: &str, sent: tokio::time::Instant) {
        if let Some(lease) = self.lock().sessions.get_mut(session_id) {
            lease.clock.renewed(sent);
        }
    }

    /// When the session's fence trips, if no heartbeat is answered before
    /// then: now, where it has no clock.
    fn fence_deadline(&self, session_id: &str) -> tokio::time::Instant {
        self.lock()
            .sessions
            .get(session_id)
            .map(|l| l.clock.deadline())
            .unwrap_or_else(tokio::time::Instant::now)
    }

    /// Whether the session is fenced, or is due to be: its fence tripped,
    /// or half its lease went by without a heartbeat answered, or it has no
    /// clock (fail closed). Never where the runner does not fence.
    fn session_fenced(&self, session_id: &str) -> bool {
        self.self_fence && self.lock().session_fenced(session_id)
    }

    /// Fence the session: its clock tripped for good, and each task it holds
    /// whose result is not on its way up stopped within the fence's budget
    /// and said nothing more of. Asking again fences only what was not yet.
    /// How many tasks were fenced now.
    fn fence_session(&self, session_id: &str) -> usize {
        let mut state = self.lock();
        let (budget, first) = match state.sessions.get_mut(session_id) {
            Some(lease) => {
                let first = !lease.clock.tripped();
                lease.clock.trip();
                (lease.clock.budget(), first)
            }
            None => (Duration::ZERO, false),
        };
        let pairs: Vec<(String, i64)> = state
            .held
            .iter()
            .filter(|(_, h)| h.session_id == session_id && !h.saying)
            .map(|(id, h)| (id.clone(), h.fence))
            .filter(|pair| !state.fenced.contains_key(pair))
            .collect();
        for pair in &pairs {
            state.fenced.insert(pair.clone(), budget);
            state.cancel.insert(pair.clone());
        }
        state.drop_clock_if_done(session_id);
        drop(state);
        if first || !pairs.is_empty() {
            tracing::warn!(
                session_id = %session_id, tasks = ?pairs.iter().map(|(t, _)| t).collect::<Vec<_>>(),
                budget_secs = budget.as_secs(),
                "self-fenced: no heartbeat answered for half the session's lease; \
                 stopping its tasks, saying nothing more of them"
            );
        }
        self.self_fenced
            .fetch_add(pairs.len() as u64, Ordering::Relaxed);
        self.freed.notify_waiters();
        pairs.len()
    }

    fn is_fenced(&self, task_id: &str, fence: i64) -> bool {
        self.lock()
            .fenced
            .contains_key(&(task_id.to_string(), fence))
    }

    /// A task's result (`fenced` where its worker gave it up on the fence)
    /// reached the uplink: the session to say it in, or `None` where it is
    /// not to be said, for a task that is not held, or whose work was given
    /// up on the fence. Once taken up, a fence no longer takes it back.
    ///
    /// Only the worker's word decides whether a result is fenced: one whose
    /// work ended by itself is said, even where the session's fence tripped
    /// while it waited here (the uplink held up by a slow call). It ended
    /// before the fence stopped anything, and dagron-api refuses it anyway
    /// if the task is no longer the session's. Its task is then no longer
    /// counted as fenced.
    ///
    /// Where the runner fences, a result of an attempt that is no longer the
    /// one held (the task was claimed again, under another fence) is not
    /// said either, and leaves the attempt held as it is: marked as being
    /// said, that one would no longer be fenced. Where it does not, it is
    /// said as it always was, and refused.
    fn take_up(&self, task_id: &str, fence: i64, fenced: bool) -> Option<Holding> {
        let mut state = self.lock();
        let holding = state.held.get_mut(task_id)?;
        if holding.fence != fence {
            return (!self.self_fence).then(|| holding.clone());
        }
        if fenced {
            return None;
        }
        holding.saying = true;
        let holding = holding.clone();
        let pair = (task_id.to_string(), fence);
        if state.fenced.remove(&pair).is_some() {
            state.cancel.remove(&pair);
            self.self_fenced.fetch_sub(1, Ordering::Relaxed);
        }
        Some(holding)
    }

    /// Keep that `task_id` succeeded, until dagron-api has taken it.
    fn keep_unheard(&self, task_id: &str, said: Unheard) {
        let mut state = self.lock();
        state.unheard.retain(|_, u| u.at.elapsed() < UNHEARD_FOR);
        // An attempt that ended after a later one of its task says nothing new.
        if state.unheard.get(task_id).is_some_and(|u| u.fence > said.fence) {
            return;
        }
        if state.unheard.len() >= UNHEARD_MOST {
            let oldest = state.unheard.iter().min_by_key(|(_, u)| u.at).map(|(id, _)| id.clone());
            oldest.and_then(|id| state.unheard.remove(&id));
        }
        state.unheard.insert(task_id.to_string(), said);
    }

    /// dagron-api has it.
    fn heard(&self, task_id: &str, fence: i64) {
        let mut state = self.lock();
        if state.unheard.get(task_id).is_some_and(|u| u.fence == fence) {
            state.unheard.remove(task_id);
        }
    }

    /// What `task_id` printed, where the attempt just before this one succeeded
    /// here and dagron-api never heard: the session lapsed with the line down,
    /// and the task was handed on, to this runner as it happens.
    ///
    /// Only the very next claim is answered so. The fence goes up by one with a
    /// claim and with nothing else, so nobody ran the task in between; and a task
    /// that somebody cleared, to have it run again, counts its attempts from the
    /// start. Its idempotency key is the lost attempt's, too: a success that
    /// dagron-api did record, with only the answer lost, may be followed by the
    /// task's next iteration (`repeat:`), which is another. A failure is not
    /// kept: another try is what a failure may be given.
    fn succeeded_unheard(&self, task_id: &str, fence: i64, attempt: i64, key: Option<&str>) -> Option<String> {
        let unheard = self.lock().unheard.remove(task_id)?;
        (unheard.fence + 1 == fence
            && unheard.attempt + 1 == attempt
            && key.is_some()
            && unheard.key.as_deref() == key
            && unheard.at.elapsed() < UNHEARD_FOR)
            .then_some(unheard.output)
    }

    /// The session's run loop is over: its clock goes once it holds nothing.
    fn session_over(&self, session_id: &str) {
        let mut state = self.lock();
        if let Some(lease) = state.sessions.get_mut(session_id) {
            lease.over = true;
        }
        state.drop_clock_if_done(session_id);
    }
}

impl State {
    fn session_fenced(&self, session_id: &str) -> bool {
        self.sessions.get(session_id).is_none_or(|l| {
            l.clock.tripped() || l.clock.due(tokio::time::Instant::now())
        })
    }

    /// A session's clock is kept while the session runs, and after while it
    /// holds a task: a tripped or ended session that holds nothing has no
    /// more use for it (and one with no clock reads as fenced).
    fn drop_clock_if_done(&mut self, session_id: &str) {
        let done = self
            .sessions
            .get(session_id)
            .is_some_and(|l| l.over || l.clock.tripped());
        if done && !self.held.values().any(|h| h.session_id == session_id) {
            self.sessions.remove(session_id);
        }
    }
}

/// The pool's per-task lease renewal, answered from what the session's
/// heartbeat said: no call is made for it. Where the runner fences, it is
/// also where a session whose heartbeats have gone unanswered too long is
/// fenced, a second at a time, whatever its heartbeat is doing.
struct Keeper(Arc<Shared>);

#[async_trait]
impl LeaseKeeper for Keeper {
    async fn renew(&self, task_id: &str, _worker_id: &str, fence: i64) -> Result<bool> {
        let pair = (task_id.to_string(), fence);
        if self.0.self_fence {
            let due = {
                let state = self.0.lock();
                state
                    .held
                    .get(task_id)
                    .filter(|h| h.fence == fence && !h.saying && !state.fenced.contains_key(&pair))
                    .filter(|h| state.session_fenced(&h.session_id))
                    .map(|h| h.session_id.clone())
            };
            if let Some(sid) = due {
                self.0.fence_session(&sid);
            }
        }
        let state = self.0.lock();
        Ok(!(state.cancel.contains(&pair) || state.fenced.contains_key(&pair)))
    }

    /// A task fenced here: gone within the fence's budget, and its result
    /// marked so, to be dropped by the uplink.
    fn fenced(&self, task_id: &str, fence: i64) -> Option<Duration> {
        self.0
            .lock()
            .fenced
            .get(&(task_id.to_string(), fence))
            .copied()
    }
}

/// A task that does not run here, and why: said as its result.
struct Refused {
    task_id: String,
    fence: i64,
    why: String,
}

/// How a session ended.
enum SessionEnd {
    /// Drained: the runner is done.
    Drained,
    /// Gone (its lease lapsed): open another.
    Lost,
    /// Fenced (no heartbeat answered for half its lease): its tasks are
    /// stopping; open another.
    Fenced,
}

pub struct Runner {
    cfg: Config,
    client: Client,
    host: Arc<Host>,
    shared: Arc<Shared>,
    /// `None` once stopped, as `run` ends.
    pool: Option<WorkerPool>,
    results_tx: mpsc::UnboundedSender<TaskResult>,
    logs_tx: mpsc::UnboundedSender<LogChunk>,
    refused_tx: mpsc::UnboundedSender<Refused>,
    /// Set when dagron-api refuses the credential: nothing more can be said.
    revoked: Arc<AtomicBool>,
}

impl Runner {
    /// A runner of `host`, speaking to dagron-api with `client` (which holds
    /// the runner's credential). Starts its uplink.
    pub async fn new(cfg: Config, client: Client, host: Host) -> Result<Runner> {
        let shared = Arc::new(Shared {
            self_fence: cfg.self_fence,
            ..Shared::default()
        });
        if cfg.self_fence {
            tracing::info!(
                "self-fencing on ({}): a session whose heartbeats go unanswered for half its lease has its tasks stopped",
                crate::config::ENV_SELF_FENCE
            );
        }
        let pool = WorkerPool::with_lease_keeper(
            cfg.capacity as usize,
            Arc::clone(&host.executor),
            Arc::clone(&host.metrics),
            Some(Arc::new(Keeper(Arc::clone(&shared)))),
            KEEPER_EVERY,
        )
        .await
        .context("starting the worker pool")?;
        let (results_tx, results_rx) = mpsc::unbounded_channel();
        let (logs_tx, logs_rx) = mpsc::unbounded_channel();
        let (refused_tx, refused_rx) = mpsc::unbounded_channel();
        let revoked = Arc::new(AtomicBool::new(false));
        tokio::spawn(uplink(
            client.clone(),
            Arc::clone(&shared),
            Arc::clone(&revoked),
            results_rx,
            logs_rx,
            refused_rx,
        ));
        Ok(Runner {
            cfg,
            client,
            host: Arc::new(host),
            shared,
            pool: Some(pool),
            results_tx,
            logs_tx,
            refused_tx,
            revoked,
        })
    }

    /// Run until drained, a session at a time. An error is one asking again
    /// would not change: a refused credential, or no protocol in common.
    pub async fn run(mut self, shutdown: watch::Receiver<Shutdown>) -> Result<()> {
        let outcome = self.sessions(shutdown).await;
        if outcome.is_err() {
            // Nothing more can be said: what still runs is stopped.
            self.shared.cancel_all(None);
        }
        let pool = self.pool.take();
        if let Some(pool) = pool {
            pool.stop().await;
        }
        outcome
    }

    async fn sessions(&self, mut shutdown: watch::Receiver<Shutdown>) -> Result<()> {
        let mut backoff = Backoff::default();
        loop {
            if *shutdown.borrow() != Shutdown::No {
                self.wind_down(&mut shutdown, None).await;
                return Ok(());
            }
            let request = OpenSession {
                labels: self.cfg.labels.clone(),
                capacity: self.cfg.capacity,
                version: dagron_logging::VERSION.to_string(),
                protocols: dagron_core::runner::PROTOCOLS.to_vec(),
                secrets: self.cfg.secrets,
                os: Some(std::env::consts::OS.to_string()),
                arch: Some(std::env::consts::ARCH.to_string()),
                // This runner runs tasks, not an agent's handler: it takes no
                // conversations.
                agents: Vec::new(),
            };
            // Taken before the request: dagron-api stamps the lease somewhere
            // between it and its answer, so the fence counts from no later.
            let opened = tokio::time::Instant::now();
            let session = match self.client.open_session(&request).await {
                Ok(s) => s,
                Err(CallError::Unauthorized(d)) => {
                    bail!("dagron-api refused this runner's credential: {d}")
                }
                Err(CallError::Upgrade(d)) => bail!("dagron-api will not take this runner: {d}"),
                Err(e) => {
                    tracing::warn!(error = %e, "could not open a session; trying again");
                    tokio::select! {
                        _ = backoff.wait() => {}
                        _ = shutdown.changed() => {}
                    }
                    continue;
                }
            };
            backoff.reset();
            tracing::info!(
                session_id = %session.session_id, protocol = session.protocol,
                labels = ?session.labels, capacity = session.capacity,
                executor = ?self.host.kind, secrets = self.cfg.secrets.as_str(),
                "session open"
            );
            self.shared.lease_opened(
                &session.session_id,
                opened,
                Duration::from_secs(session.lease_secs.max(1) as u64),
            );
            let end = self.serve(&session, &mut shutdown).await;
            self.shared.session_over(&session.session_id);
            match end? {
                SessionEnd::Drained => return Ok(()),
                SessionEnd::Lost | SessionEnd::Fenced => continue,
            }
        }
    }

    /// One session: claim while there is room, heartbeat it, and end it.
    async fn serve(
        &self,
        session: &dagron_core::runner::Session,
        shutdown: &mut watch::Receiver<Shutdown>,
    ) -> Result<SessionEnd> {
        let sid = session.session_id.clone();
        let draining = Arc::new(AtomicBool::new(false));
        let lost = Arc::new(AtomicBool::new(false));
        let fenced = Arc::new(AtomicBool::new(false));
        let changed = Arc::new(Notify::new());
        let (stop_beat, beat_stopped) = watch::channel(false);
        let beat = tokio::spawn(heartbeat_loop(
            self.client.clone(),
            Arc::clone(&self.shared),
            sid.clone(),
            Duration::from_secs(session.heartbeat_secs.max(1) as u64),
            Duration::from_secs(session.lease_secs.max(1) as u64),
            Arc::clone(&draining),
            Arc::clone(&lost),
            Arc::clone(&fenced),
            Arc::clone(&self.revoked),
            Arc::clone(&changed),
            beat_stopped,
        ));
        let mut backoff = Backoff::default();
        let capacity = self.cfg.capacity as usize;

        loop {
            if self.revoked.load(Ordering::SeqCst) {
                let _ = stop_beat.send(true);
                self.shared.cancel_all(None);
                bail!("dagron-api refused this runner's credential: it was revoked");
            }
            // Fenced: its tasks are stopping already (`fence_session`), and
            // are not to be said. Before `lost`: a session cut off for long
            // enough is both, and the fence says the less.
            if fenced.load(Ordering::SeqCst) || self.shared.session_fenced(&sid) {
                self.shared.fence_session(&sid);
                tracing::warn!(session_id = %sid, "the session is fenced: opening another");
                let _ = stop_beat.send(true);
                return Ok(SessionEnd::Fenced);
            }
            if lost.load(Ordering::SeqCst) {
                tracing::warn!(session_id = %sid, "the session is gone: stopping its tasks, and opening another");
                self.shared.cancel_all(Some(&sid));
                let _ = stop_beat.send(true);
                return Ok(SessionEnd::Lost);
            }
            if draining.load(Ordering::SeqCst) || *shutdown.borrow() != Shutdown::No {
                break;
            }
            if self.shared.held() >= capacity {
                let freed = self.shared.freed.notified();
                tokio::select! {
                    _ = freed => {}
                    _ = changed.notified() => {}
                    _ = shutdown.changed() => {}
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                continue;
            }
            tokio::select! {
                claimed = self.client.claim(&sid, CLAIM_WAIT_SECS) => match claimed {
                    Ok(claimed) => {
                        backoff.reset();
                        for job in claimed.tasks {
                            self.dispatch(job, &sid);
                        }
                        if claimed.drain {
                            tracing::info!(session_id = %sid, "dagron-api asked this runner to drain");
                            draining.store(true, Ordering::SeqCst);
                        }
                    }
                    Err(CallError::Gone) => lost.store(true, Ordering::SeqCst),
                    Err(CallError::Unauthorized(_)) => self.revoked.store(true, Ordering::SeqCst),
                    Err(e) => {
                        tracing::warn!(error = %e, "claim failed; trying again");
                        tokio::select! {
                            _ = backoff.wait() => {}
                            _ = shutdown.changed() => {}
                            _ = changed.notified() => {}
                        }
                    }
                },
                // A signal or a heartbeat's word ends the wait for work at
                // once; a claim abandoned mid-poll is given back by
                // dagron-api once the session's heartbeats do not name it.
                _ = shutdown.changed() => {}
                _ = changed.notified() => {}
            }
        }

        // Drain: no new tasks; the session is told, and ends once what it
        // runs is over.
        tracing::info!(session_id = %sid, running = self.shared.held_by(&sid).len(), "draining");
        match self.client.close_session(&sid).await {
            Ok(_) | Err(CallError::Gone) => {}
            Err(e) => tracing::warn!(error = %e, "could not tell dagron-api the session drains"),
        }
        self.wind_down(shutdown, Some((&sid, &*lost))).await;
        match self.client.close_session(&sid).await {
            Ok(true) | Err(CallError::Gone) => tracing::info!(session_id = %sid, "session ended"),
            Ok(false) => {
                tracing::warn!(session_id = %sid, "the session still holds tasks; its lease will lapse")
            }
            Err(e) => tracing::warn!(error = %e, "could not end the session; its lease will lapse"),
        }
        let _ = stop_beat.send(true);
        let _ = beat.await;
        Ok(SessionEnd::Drained)
    }

    /// Wait for what runs to be over and said: as long as it takes, or until
    /// the drain timeout or a second signal, when it is stopped. A draining
    /// session's tasks are stopped too once the session is `lost`: dagron-api
    /// has given them to other runners, so they are no longer this one's.
    /// A session fenced while it drains needs nothing here: its fence has
    /// stopped its tasks already, and their results are dropped as they come.
    async fn wind_down(
        &self,
        shutdown: &mut watch::Receiver<Shutdown>,
        session: Option<(&str, &AtomicBool)>,
    ) {
        let started = Instant::now();
        let mut stopping = false;
        let mut given_back = false;
        loop {
            if self.shared.held() == 0 {
                return;
            }
            if let Some((sid, lost)) = session {
                if !given_back && lost.load(Ordering::SeqCst) {
                    tracing::warn!(session_id = %sid, "the draining session is gone: stopping its tasks");
                    self.shared.cancel_all(Some(sid));
                    given_back = true;
                }
            }
            let timed_out = self
                .cfg
                .drain_timeout
                .is_some_and(|t| started.elapsed() >= t);
            if !stopping && (*shutdown.borrow() == Shutdown::Now || timed_out) {
                tracing::warn!(running = self.shared.held(), "stopping the running tasks");
                self.shared.cancel_all(None);
                stopping = true;
            }
            let freed = self.shared.freed.notified();
            tokio::select! {
                _ = freed => {}
                _ = shutdown.changed() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }

    /// Say of this attempt how the one before it came out, which dagron-api did
    /// not hear: its log says so, with what the task had printed.
    fn say_again(&self, task_id: String, session_id: &str, fence: i64, attempt: i64, output: String) {
        let result = TaskResult {
            task_id: task_id.clone(),
            worker_id: session_id.to_string(),
            success: true,
            timed_out: false,
            backpressure: false,
            output: Some(output.clone()),
            attempt,
            max_attempts: 1,
            retry_delay_secs: 0,
            retry_max_delay_secs: None,
            retry_on_timeout: true,
            retryable: true,
            end_unconfirmed: false,
            fence,
            finished: Instant::now(),
            spec: None,
            stopped: Stopped::No,
            teardown: false,
            fenced: false,
            confined: false,
            fault: None,
        };
        // Through the uplink like any other: its log first, then its result.
        let _ = self.logs_tx.send(LogChunk {
            task_id,
            fence,
            first: true,
            chunk: format!("{SAID_AGAIN}\n{output}"),
        });
        let _ = self.results_tx.send(result);
    }

    /// Run `job` on the pool, or say why it does not run here.
    fn dispatch(&self, job: Job, session_id: &str) {
        let task_id = job.task_id.clone();
        let fence = job.fence;
        let attempt = job.attempt;
        // The last of the name, as the task gets it: dagron-api adds its own
        // after what the task sets.
        let key = job.env.iter().rfind(|v| v.name == dagron_core::models::IDEMPOTENCY_KEY_ENV).map(|v| v.value.clone());
        // A claim answered after the session's fence: the lease may lapse
        // before the work could be stopped, so it does not start. Nothing is
        // said of it; dagron-api's sweep hands it on with the session's other
        // tasks.
        if self.shared.session_fenced(session_id) {
            tracing::warn!(%task_id, fence, session_id, "self-fenced: a task claimed after the session's fence is not run");
            return;
        }
        self.shared.lock().held.insert(
            task_id.clone(),
            Holding {
                fence,
                key: key.clone(),
                session_id: session_id.to_string(),
                saying: false,
            },
        );
        if let Some(output) = self.shared.succeeded_unheard(&task_id, fence, attempt, key.as_deref()) {
            tracing::info!(
                %task_id, fence, attempt = attempt + 1,
                "not run again: it succeeded here while dagron-api could not be reached, and that is said now"
            );
            self.say_again(task_id, session_id, fence, attempt, output);
            return;
        }
        let refuse = |why: String| {
            tracing::warn!(%task_id, reason = %why, "the task does not run here");
            let _ = self.refused_tx.send(Refused {
                task_id: task_id.clone(),
                fence,
                why,
            });
        };
        match self.host.prepare(job) {
            Ok(ctx) => {
                tracing::info!(%task_id, fence, attempt = attempt + 1, "running a task");
                let Some(pool) = self.pool.as_ref() else {
                    refuse("the runner is stopping".into());
                    return;
                };
                let dispatched = pool.dispatch(DispatchPayload {
                    task_id: task_id.clone(),
                    worker_id: session_id.to_string(),
                    ctx,
                    attempt,
                    // The engine decides what follows a result: these are not
                    // read here.
                    max_attempts: 1,
                    retry_delay_secs: 0,
                    retry_max_delay_secs: None,
                    retry_on_timeout: true,
                    fence,
                    lease_from: None,
                    spec: None,
                    teardown: false,
                    result_tx: self.results_tx.clone(),
                    log_tx: Some(self.logs_tx.clone()),
                });
                if let Err(e) = dispatched {
                    refuse(format!("the runner could not start it: {e:#}"));
                }
            }
            Err(why) => refuse(why),
        }
    }
}

/// A session's heartbeat, every `told` (what dagron-api asked for), until
/// told to stop or the session is gone.
///
/// Where the runner fences, the beat is no slower than a sixth of the lease
/// (`lease`), a call is given up after a few seconds, and one that failed is
/// tried again in [`fence::RENEW_RETRY`]: a blip shorter than the fence's
/// window does not trip it. The fence itself is raced against the beat, so
/// that a call that hangs does not hold it off: half the lease after the
/// last heartbeat answered was sent, the session is fenced and the loop
/// ends.
#[allow(clippy::too_many_arguments)]
async fn heartbeat_loop(
    client: Client,
    shared: Arc<Shared>,
    sid: String,
    told: Duration,
    lease: Duration,
    draining: Arc<AtomicBool>,
    lost: Arc<AtomicBool>,
    fenced: Arc<AtomicBool>,
    revoked: Arc<AtomicBool>,
    changed: Arc<Notify>,
    mut stop: watch::Receiver<bool>,
) {
    let on = shared.self_fence;
    let every = fence::beat_every(lease, Some(told), on);
    let call_timeout = every.min(Duration::from_secs(5));
    let mut next_wait = every;
    let fence_now = || {
        shared.fence_session(&sid);
        fenced.store(true, Ordering::SeqCst);
        changed.notify_waiters();
    };
    loop {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(shared.fence_deadline(&sid)), if on => {
                fence_now();
                return;
            }
            _ = stop.changed() => return,
            _ = tokio::time::sleep(next_wait) => {}
        }
        let running = shared.held_by(&sid);
        let sent = tokio::time::Instant::now();
        let answered = if on {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(shared.fence_deadline(&sid)) => {
                    fence_now();
                    return;
                }
                answered = client.heartbeat_within(&sid, running, call_timeout) => answered,
            }
        } else {
            client.heartbeat(&sid, running).await
        };
        next_wait = every;
        match answered {
            Ok(ack) => {
                shared.renewed(&sid, sent);
                if !ack.cancel.is_empty() {
                    tracing::info!(session_id = %sid, tasks = ?ack.cancel, "stopping tasks dagron-api says are to stop");
                    shared.cancel(&sid, &ack.cancel);
                }
                if ack.drain && !draining.swap(true, Ordering::SeqCst) {
                    tracing::info!(session_id = %sid, "dagron-api asked this runner to drain");
                    changed.notify_waiters();
                }
            }
            Err(CallError::Gone) => {
                lost.store(true, Ordering::SeqCst);
                changed.notify_waiters();
                return;
            }
            Err(CallError::Unauthorized(_)) => {
                revoked.store(true, Ordering::SeqCst);
                changed.notify_waiters();
                return;
            }
            // Off, the lease is three heartbeats long: one that is lost is
            // not one that lapses it, and the next goes at its time. On, the
            // fence counts from the last one answered: tried again soon.
            Err(e) if on => {
                tracing::warn!(error = %e, "heartbeat failed; trying again shortly");
                next_wait = fence::RENEW_RETRY;
            }
            Err(e) => tracing::warn!(error = %e, "heartbeat failed; trying at the next"),
        }
    }
}

/// One task's log on its way up.
struct LogBuf {
    fence: i64,
    /// The next segment's number. The numbers only rise through the attempt,
    /// a seal's among them: dagron-api reads one at or below the last it
    /// wrote as written already.
    seq: u64,
    pending: String,
    /// The next segment replaces the log: the attempt's first, or a seal.
    reset: bool,
    /// How much of `pending` the segment sent last carried, while it waits
    /// for an answer it did not get. It is sent again as it was, since
    /// dagron-api may have written it; or, where a seal supersedes it, its
    /// number is given up.
    unanswered: Option<usize>,
    since: Option<Instant>,
    /// dagron-api keeps no more of it: the claim is gone, or the log is full.
    dead: bool,
}

/// Logs and results, on their way up. A task's result goes once its log is
/// up, since dagron-api keeps no log of a task an engine has ended: the end of
/// its log is held for its answer through a passing failure, within
/// [`RESULT_GIVE_UP`]. A log dagron-api keeps no more of, or will not take,
/// does not hold it.
async fn uplink(
    client: Client,
    shared: Arc<Shared>,
    revoked: Arc<AtomicBool>,
    mut results: mpsc::UnboundedReceiver<TaskResult>,
    mut logs: mpsc::UnboundedReceiver<LogChunk>,
    mut refused: mpsc::UnboundedReceiver<Refused>,
) {
    let mut bufs: HashMap<String, LogBuf> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            chunk = logs.recv() => match chunk {
                Some(chunk) => keep(&mut bufs, chunk),
                None => return,
            },
            result = results.recv() => {
                let Some(result) = result else { return };
                while let Ok(chunk) = logs.try_recv() {
                    keep(&mut bufs, chunk);
                }
                // Fenced: its work was given up on the session's fence, and
                // the task may be another runner's by now. Neither its log
                // nor its result goes up; dagron-api's sweep hands it on.
                // The worker's word: a result whose work ended by itself
                // before the fence is said, whenever the fence came.
                let fenced = result.fenced;
                let Some(holding) = shared.take_up(&result.task_id, result.fence, fenced) else {
                    if fenced {
                        tracing::info!(task_id = %result.task_id, fence = result.fence, "self-fenced: the task's result is not said");
                    }
                    // Fenced, or an attempt no longer held where the runner
                    // fences: its log goes no further, and it holds nothing.
                    // A log of the attempt now held is kept.
                    if fenced || shared.self_fence {
                        if bufs.get(&result.task_id).is_some_and(|b| b.fence == result.fence) {
                            bufs.remove(&result.task_id);
                        }
                        shared.forget(&result.task_id, result.fence);
                    }
                    continue;
                };
                // What waits of its log goes up, then its result, from a task
                // of their own: a log's end comes at once, and a large one
                // would hold up every other task's log and result here.
                let buf = bufs.remove(&result.task_id);
                if result.success && result.stopped == Stopped::No {
                    let output = result.output.clone().unwrap_or_default();
                    shared.keep_unheard(
                        &result.task_id,
                        Unheard {
                            fence: result.fence,
                            attempt: result.attempt,
                            key: holding.key.clone(),
                            output: dagron_executor::executor::cap_output(output, OUTPUT_MAX),
                            at: Instant::now(),
                        },
                    );
                }
                let (task_id, report) = report_of(&holding.session_id, result);
                let (client, shared, revoked) = (client.clone(), Arc::clone(&shared), Arc::clone(&revoked));
                // One give-up for the two: the log's end is held for as long
                // as the result would be tried, and the result has what is
                // left of it.
                let until = Instant::now() + RESULT_GIVE_UP;
                tokio::spawn(async move {
                    if let Some(mut buf) = buf {
                        flush_last(&client, &holding.session_id, &task_id, &mut buf, until).await;
                    }
                    say(client, shared, revoked, task_id, report, until).await;
                });
            }
            r = refused.recv() => {
                let Some(r) = r else { return };
                // A fenced task's refusal is not said either.
                let fenced = shared.is_fenced(&r.task_id, r.fence);
                let Some(holding) = shared.take_up(&r.task_id, r.fence, fenced) else {
                    if shared.self_fence {
                        shared.forget(&r.task_id, r.fence);
                    }
                    continue;
                };
                let report = Report {
                    session_id: holding.session_id,
                    fence: r.fence,
                    outcome: Outcome::Failed,
                    exit_code: None,
                    output: r.why,
                    // Nothing ran, so nothing is left to run beside.
                    retryable: true,
                    end_unconfirmed: Some(false),
                };
                tokio::spawn(say(
                    client.clone(),
                    Arc::clone(&shared),
                    Arc::clone(&revoked),
                    r.task_id,
                    report,
                    Instant::now() + RESULT_GIVE_UP,
                ));
            }
            _ = tick.tick() => {
                let due: Vec<String> = bufs
                    .iter()
                    .filter(|(_, b)| !b.dead && b.since.is_some_and(|s| s.elapsed() >= LOG_HOLD))
                    .map(|(id, _)| id.clone())
                    .collect();
                for task_id in due {
                    let Some(holding) = shared.session_of(&task_id) else {
                        bufs.remove(&task_id);
                        continue;
                    };
                    // A fenced task's log goes no further for now. It is
                    // kept, not dropped: its result may be on its way, one
                    // that ended by itself before the fence, and that goes
                    // up with its log. Its result drops it where it is not
                    // said.
                    if bufs.get(&task_id).is_some_and(|b| shared.is_fenced(&task_id, b.fence)) {
                        continue;
                    }
                    // A segment a task each tick: a log's end comes in one
                    // piece, many segments long, and goes up with its result,
                    // from a task of its own, holding up no other here.
                    if let Some(buf) = bufs.get_mut(&task_id) {
                        flush(&client, &holding.session_id, &task_id, buf, 1).await;
                    }
                }
            }
        }
    }
}

fn keep(bufs: &mut HashMap<String, LogBuf>, chunk: LogChunk) {
    let buf = bufs.entry(chunk.task_id).or_insert_with(|| LogBuf {
        fence: chunk.fence,
        seq: 0,
        pending: String::new(),
        reset: true,
        unanswered: None,
        since: None,
        dead: false,
    });
    if buf.fence != chunk.fence {
        *buf = LogBuf {
            fence: chunk.fence,
            seq: 0,
            pending: String::new(),
            reset: true,
            unanswered: None,
            since: None,
            dead: false,
        };
    }
    if buf.dead {
        return;
    }
    if chunk.first {
        // The attempt's first, or the whole log over again (a seal): what
        // waited is in it, or superseded by it. It replaces the log, and so
        // whatever an unanswered segment wrote; that segment's number, which
        // dagron-api may have written, is given up, and the seal goes past it.
        buf.pending.clear();
        buf.reset = true;
        if buf.unanswered.take().is_some() {
            buf.seq += 1;
        }
    }
    buf.pending.push_str(&chunk.chunk);
    buf.since.get_or_insert_with(Instant::now);
}

/// Send what of a task's log waits, in segments numbered on from the last,
/// up to `most` of them; what is left waits for the next. What could not be
/// sent for a passing reason (no answer, a 5xx, 429 or 408) waits too, and
/// goes then as the same segment, number and text: that reason is returned.
/// A log dagron-api keeps no more of (409, 410, 401), or will not take at
/// all (any other refusal, such as 400, 413, 422 or 426), is dropped.
async fn flush(
    client: &Client,
    session_id: &str,
    task_id: &str,
    buf: &mut LogBuf,
    most: usize,
) -> Option<CallError> {
    let mut sent = 0;
    let mut failed = None;
    while !buf.dead && !buf.pending.is_empty() && sent < most {
        let cut = match buf.unanswered {
            // `pending` has only grown at its end since.
            Some(cut) => cut,
            None => {
                let mut cut = buf.pending.len().min(LOG_SEGMENT_MAX);
                while !buf.pending.is_char_boundary(cut) {
                    cut -= 1;
                }
                cut
            }
        };
        let seq = buf.seq;
        let segment = LogSegment {
            session_id: session_id.to_string(),
            fence: buf.fence,
            text: buf.pending[..cut].to_string(),
            reset: buf.reset,
        };
        match client.log(task_id, seq, &segment).await {
            Ok(()) => {
                buf.pending.drain(..cut);
                buf.reset = false;
                buf.unanswered = None;
                buf.seq = seq + 1;
                sent += 1;
            }
            Err(CallError::Conflict(_))
            | Err(CallError::Gone)
            | Err(CallError::Unauthorized(_)) => {
                buf.dead = true;
                buf.pending.clear();
                buf.unanswered = None;
            }
            // Asking again would be answered the same: held for it, a
            // result would wait for nothing.
            Err(e) if !e.is_transient() => {
                tracing::warn!(
                    %task_id, fence = buf.fence, error = %e,
                    "dagron-api will not take the task's log; its result goes without the rest"
                );
                buf.dead = true;
                buf.pending.clear();
                buf.unanswered = None;
            }
            Err(e) => {
                tracing::debug!(%task_id, error = %e, "a log segment could not be sent; trying again");
                buf.unanswered = Some(cut);
                failed = Some(e);
                break;
            }
        }
    }
    if buf.dead || buf.pending.is_empty() {
        buf.since = None;
    }
    failed
}

/// How long the end of a task's log is held for its answer before that is
/// said, at info: a quick recovery goes unremarked.
const LAST_FLUSH_TOLD: Duration = Duration::from_secs(4);

/// How often a hold that goes on is said again, at warn.
const LAST_FLUSH_TOLD_AGAIN: Duration = Duration::from_secs(60);

/// The longest wait between two tries of the end of a task's log.
const LAST_FLUSH_WAIT_MOST: Duration = Duration::from_secs(60);

/// Send what waits of a task's log once its attempt is over, before its
/// result: tried again where it could not be sent for a passing reason, as
/// [`flush`] tries a segment again, after 250 ms and then twice as long each
/// time, up to a minute, until `until`. A log dagron-api keeps no more of, or
/// will not take, ends it at once. At `until` it is given up, and the result
/// goes without it. A call already made when `until` comes is let finish, so
/// it may run past `until` by a call's timeout.
async fn flush_last(
    client: &Client,
    session_id: &str,
    task_id: &str,
    buf: &mut LogBuf,
    until: Instant,
) {
    let held = Instant::now();
    let mut told: Option<Instant> = None;
    let mut wait = Duration::from_millis(250);
    let mut failed = flush(client, session_id, task_id, buf, usize::MAX).await;
    while !buf.dead && !buf.pending.is_empty() {
        let now = Instant::now();
        let error = failed.as_ref().map(ToString::to_string).unwrap_or_default();
        if now >= until {
            tracing::warn!(
                %task_id, fence = buf.fence, pending_bytes = buf.pending.len(), %error,
                "the end of a task's log was not taken before its result was given up; its result is said without it"
            );
            return;
        }
        if now.duration_since(held) >= LAST_FLUSH_TOLD {
            match told {
                None => {
                    tracing::info!(
                        %task_id, fence = buf.fence, pending_bytes = buf.pending.len(), %error,
                        "the end of a task's log is held for its answer"
                    );
                    told = Some(now);
                }
                Some(at) if now.duration_since(at) >= LAST_FLUSH_TOLD_AGAIN => {
                    tracing::warn!(
                        %task_id, fence = buf.fence, pending_bytes = buf.pending.len(), %error,
                        held_secs = now.duration_since(held).as_secs(),
                        "the end of a task's log is still held for its answer"
                    );
                    told = Some(now);
                }
                Some(_) => {}
            }
        }
        tokio::time::sleep(wait.min(until - now)).await;
        wait = (wait * 2).min(LAST_FLUSH_WAIT_MOST);
        failed = flush(client, session_id, task_id, buf, usize::MAX).await;
    }
}

/// A task's result, as the protocol says it. Whether a failure may be tried
/// again is the worker's word ([`TaskResult::retryable`]), as the engine's
/// own workers give it: `false` for a timeout or a failure whose process was
/// not seen to go. A process not seen to go, a stop not seen through
/// (`Stopped::Unseen`) too, is said in `end_unconfirmed`, and is never to be
/// tried again: the engine says so in the task's output.
fn report_of(session_id: &str, r: TaskResult) -> (String, Report) {
    let end_unconfirmed = r.end_unconfirmed || r.stopped == Stopped::Unseen;
    let outcome = match r.stopped {
        Stopped::Gone => Outcome::Cancelled,
        Stopped::Unseen => {
            tracing::warn!(task_id = %r.task_id, "the task was stopped, and its work was not seen gone");
            Outcome::Cancelled
        }
        Stopped::No if r.success => Outcome::Succeeded,
        Stopped::No if r.backpressure => Outcome::Backpressure,
        Stopped::No if r.timed_out => Outcome::TimedOut,
        Stopped::No => Outcome::Failed,
    };
    let output = dagron_executor::executor::cap_output(r.output.unwrap_or_default(), OUTPUT_MAX);
    (
        r.task_id,
        Report {
            session_id: session_id.to_string(),
            fence: r.fence,
            outcome,
            exit_code: None,
            output,
            retryable: r.retryable && !end_unconfirmed,
            end_unconfirmed: Some(end_unconfirmed),
        },
    )
}

/// Say how a task came out, until dagron-api has it, or says it is too late,
/// or `until` has passed. It is tried once whatever `until` says: a result
/// whose log took all the time there was still has that try.
async fn say(
    client: Client,
    shared: Arc<Shared>,
    revoked: Arc<AtomicBool>,
    task_id: String,
    report: Report,
    until: Instant,
) {
    let mut backoff = Backoff::default();
    loop {
        match client.result(&task_id, &report).await {
            Ok(()) => {
                tracing::info!(%task_id, outcome = report.outcome.as_str(), "result said");
                shared.heard(&task_id, report.fence);
                break;
            }
            Err(CallError::Conflict(_)) | Err(CallError::Gone) => {
                tracing::info!(%task_id, "the result came too late: the task is not this session's any more");
                break;
            }
            Err(CallError::Unauthorized(_)) => {
                revoked.store(true, Ordering::SeqCst);
                break;
            }
            Err(e) if e.is_transient() && Instant::now() < until => {
                tracing::warn!(%task_id, error = %e, "the result could not be said; trying again");
                backoff.wait().await;
            }
            Err(e) => {
                // `until` is the give-up from when the result reached the
                // uplink.
                let waited_secs = until
                    .checked_sub(RESULT_GIVE_UP)
                    .map(|at| at.elapsed().as_secs());
                tracing::error!(%task_id, error = %e, ?waited_secs, "the result could not be said; giving it up");
                break;
            }
        }
    }
    shared.forget(&task_id, report.fence);
}

/// The runner's credential: the one kept from its registration, or one it is
/// given, or a new one, for the join token it was given for its first start.
pub async fn credential(cfg: &Config, client: &Client) -> Result<String> {
    if let Ok(text) = tokio::fs::read_to_string(&cfg.token_file).await {
        let token = text.trim();
        if !token.is_empty() {
            return Ok(token.to_string());
        }
    }
    let Some(join_file) = &cfg.join_token_file else {
        bail!(
            "no credential at {}: set {} for the runner's first start",
            cfg.token_file.display(),
            crate::config::ENV_JOIN_TOKEN_FILE
        );
    };
    let join_token = tokio::fs::read_to_string(join_file)
        .await
        .with_context(|| format!("reading the join token at {}", join_file.display()))?;
    let registered = register(cfg, client, join_token.trim()).await?;
    store_credential(&cfg.token_file, &registered.token).await?;
    tracing::info!(
        runner = %format!("runner:{}", registered.runner_id), labels = ?registered.labels,
        credential = %cfg.token_file.display(), "registered"
    );
    Ok(registered.token)
}

/// Exchange a join token for a credential.
pub async fn register(
    cfg: &Config,
    client: &Client,
    join_token: &str,
) -> Result<dagron_core::runner::Registered> {
    let request = RegisterRequest {
        join_token: join_token.to_string(),
        name: cfg.name.clone().or_else(host_name),
        labels: cfg.labels.clone(),
        os: Some(std::env::consts::OS.to_string()),
        arch: Some(std::env::consts::ARCH.to_string()),
        capacity: cfg.capacity,
        version: Some(dagron_logging::VERSION.to_string()),
    };
    let mut backoff = Backoff::default();
    loop {
        match client.register(&request).await {
            Ok(r) => return Ok(r),
            Err(e) if e.is_transient() => {
                tracing::warn!(error = %e, "could not register; trying again");
                backoff.wait().await;
            }
            Err(e) => bail!("registering: {e}"),
        }
    }
}

/// Keep the credential where it is read from next time, readable by this
/// user alone.
pub async fn store_credential(path: &std::path::Path, token: &str) -> Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(dir)
            .await
            .with_context(|| format!("making {}", dir.display()))?;
    }
    tokio::fs::write(path, format!("{token}\n"))
        .await
        .with_context(|| format!("writing the credential to {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    Ok(())
}

fn host_name() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
}

#[cfg(test)]
mod tests;
