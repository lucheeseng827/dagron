//! Stopping: what the step does when dagron cancels the run.
//!
//! dagron stops a task by sending it SIGTERM and, once a grace period has passed
//! (10 s by default, `CI_STEP_GRACE_SECS`), SIGKILL: `docker stop`, a pod's deletion
//! and the local executor alike. A step that died of the SIGTERM would leave its
//! statement running on the store, and a warehouse would go on executing, and
//! charging for, a query nobody is waiting for.
//!
//! So the step catches SIGTERM, and SIGINT for a person at a terminal. A transport
//! that holds something it can cancel registers how, with [`on_stop`], before it
//! waits: a statement API's handle, a Postgres backend's pid, a MySQL connection id,
//! a ClickHouse query id. When the signal comes, the signal's own task sends every
//! registered cancel, all at once and each bounded by [`CANCEL_BOUND`], and only
//! then wakes the transports waiting in [`requested`]. They return [`Stopped`], and
//! the process exits `128 + signal`.
//!
//! The cancels belong to the signal's task, not to the transports, because a
//! transport's future can be dropped part-way: `parity` runs two under one
//! `try_join!`, which drops the second as soon as the first returns. A cancel that
//! lived in the dropped future would never be sent.
//!
//! A second signal exits at once.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use tokio::sync::watch;

/// The longest one cancel may take. They run at once, so this is about the longest
/// a stop takes, and `parity` may take 2 s more to send its report: inside dagron's
/// default grace of 10 s. One stopped as it sends its receipt has no statement to cancel,
/// and takes 2 s for each of four things: the receipt, its signature, the word that there
/// is none, and the report.
pub const CANCEL_BOUND: Duration = Duration::from_secs(5);

type Cancel = Pin<Box<dyn Future<Output = ()> + Send>>;
type CancelFn = Box<dyn FnOnce() -> Cancel + Send>;

/// A stop signal, by name and number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Signal {
    pub name: &'static str,
    pub number: i32,
}

impl Signal {
    const TERM: Signal = Signal { name: "SIGTERM", number: 15 };
    #[cfg_attr(not(unix), allow(dead_code))]
    const INT: Signal = Signal { name: "SIGINT", number: 2 };

    /// What a shell reports for a process the signal ended.
    pub fn exit_code(self) -> i32 {
        128 + self.number
    }
}

/// The step was stopped: the error every transport returns once it is.
#[derive(Debug)]
pub struct Stopped {
    pub signal: Signal,
    pub what: String,
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stopped by {}: {}", self.signal.name, self.what)
    }
}

impl std::error::Error for Stopped {}

/// The [`Stopped`] error, saying what became of the work that was running.
pub fn stopped(signal: Signal, what: impl Into<String>) -> anyhow::Error {
    Stopped { signal, what: what.into() }.into()
}

struct Registry {
    /// Set, under the lock, before the registered cancels are taken, so a cancel
    /// registered afterwards sees it and runs itself.
    stopping: Option<Signal>,
    next: u64,
    cancels: BTreeMap<u64, CancelFn>,
}

static REGISTRY: Mutex<Registry> = Mutex::new(Registry { stopping: None, next: 0, cancels: BTreeMap::new() });
static STOPPED: OnceLock<watch::Receiver<Option<Signal>>> = OnceLock::new();

fn registry() -> MutexGuard<'static, Registry> {
    REGISTRY.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Catch the stop signals from here on. Called once, before anything runs.
pub fn install() {
    let (tx, rx) = watch::channel(None);
    if STOPPED.set(rx).is_err() {
        return;
    }
    tokio::spawn(async move {
        let Some(mut signals) = Signals::new() else {
            tracing::warn!("could not catch SIGTERM: a stopped run will not cancel its statement");
            return;
        };
        let signal = signals.next().await;
        let cancels = {
            let mut r = registry();
            r.stopping = Some(signal);
            std::mem::take(&mut r.cancels)
        };
        tracing::warn!(signal = signal.name, cancels = cancels.len(), "stopping");
        futures_util::future::join_all(cancels.into_values().map(|c| tokio::time::timeout(CANCEL_BOUND, c())))
            .await;
        let _ = tx.send(Some(signal));
        let again = signals.next().await;
        eprintln!("stopped by a second {}, at once", again.name);
        std::process::exit(again.exit_code());
    });
}

/// The signal, once a stop is under way: from before its cancels are sent.
pub fn stopping() -> Option<Signal> {
    registry().stopping
}

/// Resolves once the step is stopped and every registered cancel has been sent.
/// Never, if it is not stopped.
pub async fn requested() -> Signal {
    let Some(rx) = STOPPED.get() else { return std::future::pending().await };
    let mut rx = rx.clone();
    let signal = match rx.wait_for(Option::is_some).await {
        Ok(seen) => *seen,
        Err(_) => None,
    };
    match signal {
        Some(signal) => signal,
        None => std::future::pending().await,
    }
}

/// Have `cancel` sent if the step is stopped while the returned guard lives.
///
/// If the step is already stopping, what was registered has already been taken, so
/// `cancel` runs here and now, and the signal is the error.
pub async fn on_stop<F, Fut>(cancel: F) -> Result<Guard, Signal>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let boxed: CancelFn = Box::new(move || Box::pin(cancel()));
    let signal = {
        let mut r = registry();
        match r.stopping {
            Some(signal) => signal,
            None => {
                let id = r.next;
                r.next += 1;
                r.cancels.insert(id, boxed);
                return Ok(Guard(id));
            }
        }
    };
    let _ = tokio::time::timeout(CANCEL_BOUND, boxed()).await;
    Err(signal)
}

/// A name for one statement of this process, unique enough to find it by on the
/// store: `dagron-step-sql/<pid>-<nanos>-<n>`. Under 63 characters, Postgres's
/// limit on an `application_name`, and only letters, digits, `/` and `-`, so it
/// needs no quoting anywhere it goes.
pub fn unique_name() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static N: AtomicU32 = AtomicU32::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("dagron-step-sql/{:x}-{nanos:x}-{:x}", std::process::id(), N.fetch_add(1, Ordering::Relaxed))
}

/// Keeps a cancel registered. Dropped when what it cancels has finished.
#[must_use = "the cancel is unregistered as soon as the guard is dropped"]
pub struct Guard(u64);

impl Drop for Guard {
    fn drop(&mut self) {
        registry().cancels.remove(&self.0);
    }
}

#[cfg(unix)]
struct Signals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn new() -> Option<Signals> {
        use tokio::signal::unix::{signal, SignalKind};
        Some(Signals { term: signal(SignalKind::terminate()).ok()?, int: signal(SignalKind::interrupt()).ok()? })
    }

    async fn next(&mut self) -> Signal {
        tokio::select! {
            _ = self.term.recv() => Signal::TERM,
            _ = self.int.recv() => Signal::INT,
        }
    }
}

/// Elsewhere, Ctrl-C is the one stop there is, reported as what dagron would send.
#[cfg(not(unix))]
struct Signals;

#[cfg(not(unix))]
impl Signals {
    fn new() -> Option<Signals> {
        Some(Signals)
    }

    async fn next(&mut self) -> Signal {
        let _ = tokio::signal::ctrl_c().await;
        Signal::TERM
    }
}
