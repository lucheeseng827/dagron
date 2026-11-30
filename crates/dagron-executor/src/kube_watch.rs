//! One watch of the namespace's task pods, for every task an executor runs.
//!
//! A task's pod was waited for by asking the API server for it twice a
//! second, for as long as the task ran: a thousand jobs were two thousand
//! requests a second that mostly answered "still running". One watch tells
//! of every change to every task pod, and a task that waits is told of its
//! own.
//!
//! **What a waiter may take from it.** A pod's status as the watch last saw
//! it, once the watch has seen the pod at all, and for as long as the watch
//! is following the namespace ([`PodWatch::live`]). In every other case the
//! waiter asks for the pod itself, as it always did: where the watch is not
//! following (it could not list, it was refused, its connection went quiet),
//! where it has seen nothing of the pod yet, and where it saw the pod go. So
//! a watch that fails costs nothing but what it was saving, and a pod it
//! never tells of (one made without the label it selects on) is found by
//! asking.
//!
//! **How the watch keeps following.** It lists the task pods, then watches
//! from where the list ended. The server ends a watch after
//! [`WATCH_SECS`], and it is begun again from the last change seen. A watch
//! that says nothing for [`QUIET`] is taken for dead, which bounds what a
//! connection that hangs can cost: the waiters go back to asking, and the
//! pods are listed again. Any error does the same.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::TryStreamExt;
use k8s_openapi::api::core::v1::{Pod, PodStatus};
use kube::api::{Api, ListParams, WatchEvent, WatchParams};
use tokio::sync::watch;
use tokio::time::timeout;

/// The label every task pod is made with, as a selector: what the watch
/// follows. `build_pod` sets it, and a test there holds the two together.
pub(crate) const TASK_PODS: &str = "app=module-54-scheduler";

/// How long the server is asked to keep one watch open. Short, so that a
/// connection that has died is found out soon: the next is begun from the
/// last change seen, and costs the server one request.
const WATCH_SECS: u32 = 10;

/// How long a watch may say nothing before it is taken for dead. Longer
/// than [`WATCH_SECS`], within which the server ends a quiet one itself.
const QUIET: Duration = Duration::from_secs(15);

/// How long the watch waits before it lists again after a failure, at
/// first and at most. It doubles between.
const RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(30);

/// What the watch has seen of one pod.
#[derive(Debug, Clone, Default)]
pub(crate) enum Seen {
    /// Nothing yet: it has not been listed, and no change to it has come.
    #[default]
    Nothing,
    /// Its status as of the last change, and whether it was being deleted
    /// then (its `deletionTimestamp` set).
    Status(Option<Box<PodStatus>>, bool),
    /// It was seen, and then was deleted, or was not there when the
    /// namespace was listed again.
    Gone,
}

struct Inner {
    /// The pods a task is waiting for, each with what was last seen of it.
    /// A pod nobody waits for is not kept: the map is as large as the work
    /// in flight.
    pods: Mutex<HashMap<String, watch::Sender<Seen>>>,
    /// Whether the watch is following the namespace now.
    live: AtomicBool,
}

impl Inner {
    fn pods(&self) -> std::sync::MutexGuard<'_, HashMap<String, watch::Sender<Seen>>> {
        self.pods.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A pod as the watch now has it, told to whoever waits for it.
    fn saw(&self, pod: Pod) {
        let Some(name) = pod.metadata.name else {
            return;
        };
        if let Some(waiter) = self.pods().get(&name) {
            let deleting = pod.metadata.deletion_timestamp.is_some();
            waiter.send_replace(Seen::Status(pod.status.map(Box::new), deleting));
        }
    }

    fn gone(&self, name: &str) {
        if let Some(waiter) = self.pods().get(name) {
            waiter.send_replace(Seen::Gone);
        }
    }

    /// The namespace as it was listed. A pod that was seen before and is not
    /// in the list has gone. One that was never seen is left as it is: it
    /// may not have been made yet.
    fn listed(&self, pods: Vec<Pod>) {
        let mut there: HashMap<String, (Option<Box<PodStatus>>, bool)> = HashMap::new();
        let waited_for = self.pods();
        for pod in pods {
            if let Some(name) = pod.metadata.name {
                if waited_for.contains_key(&name) {
                    let deleting = pod.metadata.deletion_timestamp.is_some();
                    there.insert(name, (pod.status.map(Box::new), deleting));
                }
            }
        }
        for (name, waiter) in waited_for.iter() {
            match there.remove(name) {
                Some((status, deleting)) => {
                    waiter.send_replace(Seen::Status(status, deleting));
                }
                None => {
                    waiter.send_if_modified(|seen| {
                        let was_seen = matches!(seen, Seen::Status(..));
                        if was_seen {
                            *seen = Seen::Gone;
                        }
                        was_seen
                    });
                }
            }
        }
    }
}

/// The watch, and the task that keeps it. Dropped, the task is stopped.
pub(crate) struct PodWatch {
    inner: Arc<Inner>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for PodWatch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl PodWatch {
    /// Begin watching the task pods `api` reaches.
    pub(crate) fn start(api: Api<Pod>) -> Self {
        let inner = Arc::new(Inner {
            pods: Mutex::new(HashMap::new()),
            live: AtomicBool::new(false),
        });
        let task = tokio::spawn(keep_following(api, Arc::clone(&inner)));
        PodWatch { inner, task }
    }

    /// Whether the watch is following the namespace now.
    pub(crate) fn live(&self) -> bool {
        self.inner.live.load(Ordering::SeqCst)
    }

    /// Wait for `name`, from before it is made: what the watch sees of it
    /// from here on is kept for the waiter, and forgotten when the waiter
    /// is done.
    pub(crate) fn follow(&self, name: &str) -> Following {
        let (tx, rx) = watch::channel(Seen::Nothing);
        self.inner.pods().insert(name.to_string(), tx);
        Following {
            inner: Arc::clone(&self.inner),
            name: name.to_string(),
            rx,
        }
    }
}

/// One task's wait for its pod.
pub(crate) struct Following {
    inner: Arc<Inner>,
    name: String,
    rx: watch::Receiver<Seen>,
}

impl Drop for Following {
    fn drop(&mut self) {
        self.inner.pods().remove(&self.name);
    }
}

impl Following {
    /// The pod's status as the watch has it, where the waiter may take it
    /// from there: the watch is following, and has seen the pod. `None`
    /// where the waiter must ask for the pod itself.
    pub(crate) fn status(&mut self) -> Option<Option<PodStatus>> {
        if !self.inner.live.load(Ordering::SeqCst) {
            return None;
        }
        match &*self.rx.borrow_and_update() {
            Seen::Status(status, _) => Some(status.as_deref().cloned()),
            Seen::Nothing | Seen::Gone => None,
        }
    }

    /// Wait until the watch sees the pod change, or `at_most` has passed.
    pub(crate) async fn changed(&mut self, at_most: Duration) {
        let _ = timeout(at_most, self.rx.changed()).await;
    }

    /// What the watch can say of a pod that was deleted, for
    /// [`see_pod_gone`]: that it is gone, that it is watching it go, or
    /// nothing a waiter may take (it is not following, or has not seen the
    /// pod), and the waiter must ask.
    pub(crate) fn look(&mut self) -> Look {
        if !self.inner.live.load(Ordering::SeqCst) {
            return Look::Ask;
        }
        match &*self.rx.borrow_and_update() {
            Seen::Gone => Look::Gone,
            // Being deleted: the watch tells of its end. One that is not
            // was made after its delete, by a create that was in flight,
            // and is asked for, which deletes it again.
            Seen::Status(_, true) => Look::Watching,
            Seen::Status(_, false) => Look::Ask,
            Seen::Nothing => Look::Ask,
        }
    }
}

/// See [`Following::look`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Look {
    Gone,
    Watching,
    Ask,
}

/// What asking the API server for a deleted pod found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Asked {
    /// Not there.
    Gone,
    /// There still: `Terminating`, or not known.
    There,
}

/// How long a waiter the watch is telling of waits for a change before it
/// looks again at whether the watch still follows. No request is made at a
/// look.
const LOOK_AGAIN: Duration = Duration::from_secs(5);

/// Wait until a pod that was deleted is gone: as the watch tells of it, with
/// no request made, where the watch is following and has seen the pod; and
/// otherwise by `ask`ing the API server, `every` so often, as a pod was
/// waited for before there was a watch. A change the watch sees wakes the
/// waiter either way. Returns once the pod is gone; the caller bounds it.
pub(crate) async fn see_pod_gone<A, F>(
    mut following: Option<&mut Following>,
    every: Duration,
    mut ask: A,
) where
    A: FnMut() -> F,
    F: std::future::Future<Output = Asked>,
{
    loop {
        match following.as_deref_mut().map(Following::look) {
            Some(Look::Gone) => return,
            Some(Look::Watching) => {
                if let Some(watch) = following.as_deref_mut() {
                    watch.changed(LOOK_AGAIN).await;
                }
                continue;
            }
            Some(Look::Ask) | None => {}
        }
        if ask().await == Asked::Gone {
            return;
        }
        match following.as_deref_mut() {
            Some(watch) => watch.changed(every).await,
            None => tokio::time::sleep(every).await,
        }
    }
}

/// Follow the namespace for as long as the executor lives, beginning again
/// after each failure.
async fn keep_following(api: Api<Pod>, inner: Arc<Inner>) {
    let mut wait = RETRY;
    let mut said = false;
    loop {
        let began = tokio::time::Instant::now();
        let why = follow(&api, &inner).await;
        let was_live = inner.live.swap(false, Ordering::SeqCst);
        // Said once for each time it stops following, and once if it never
        // began: a watch that is refused (no `watch` on pods) would
        // otherwise say so every half minute for ever.
        if was_live || !said {
            tracing::warn!(
                error = %why,
                "the watch of task pods is not following: each task asks for its own pod until it is"
            );
            said = true;
        }
        if was_live && began.elapsed() > MAX_RETRY {
            wait = RETRY;
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(MAX_RETRY);
    }
}

/// List the task pods, then watch them. Returns only with why it stopped.
async fn follow(api: &Api<Pod>, inner: &Inner) -> anyhow::Error {
    let listed = match timeout(QUIET, api.list(&ListParams::default().labels(TASK_PODS))).await {
        Ok(Ok(listed)) => listed,
        Ok(Err(e)) => return anyhow::anyhow!("listing them: {e}"),
        Err(_) => return anyhow::anyhow!("listing them took more than {QUIET:?}"),
    };
    let mut version = listed.metadata.resource_version.unwrap_or_default();
    inner.listed(listed.items);
    inner.live.store(true, Ordering::SeqCst);
    let params = WatchParams::default().labels(TASK_PODS).timeout(WATCH_SECS);
    loop {
        let events = match timeout(QUIET, api.watch(&params, &version)).await {
            Ok(Ok(events)) => events,
            Ok(Err(e)) => return anyhow::anyhow!("beginning the watch: {e}"),
            Err(_) => return anyhow::anyhow!("beginning the watch took more than {QUIET:?}"),
        };
        let mut events = std::pin::pin!(events);
        loop {
            let event = match timeout(QUIET, events.try_next()).await {
                Ok(Ok(Some(event))) => event,
                // The server ended it, as it does every WATCH_SECS: begin
                // the next from the last change seen.
                Ok(Ok(None)) => break,
                Ok(Err(e)) => return anyhow::anyhow!("the watch failed: {e}"),
                Err(_) => return anyhow::anyhow!("the watch said nothing for {QUIET:?}"),
            };
            match event {
                WatchEvent::Added(pod) | WatchEvent::Modified(pod) => {
                    if let Some(at) = &pod.metadata.resource_version {
                        version.clone_from(at);
                    }
                    inner.saw(pod);
                }
                WatchEvent::Deleted(pod) => {
                    if let Some(at) = &pod.metadata.resource_version {
                        version.clone_from(at);
                    }
                    if let Some(name) = &pod.metadata.name {
                        inner.gone(name);
                    }
                }
                WatchEvent::Bookmark(mark) => version = mark.metadata.resource_version,
                // Most often that the version asked from is too old to
                // watch from: the pods are listed again.
                WatchEvent::Error(status) => {
                    return anyhow::anyhow!(
                        "the server refused the watch: {} {}",
                        status.code,
                        status.message
                    )
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(name: &str, phase: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "metadata": { "name": name },
            "status": { "phase": phase },
        }))
        .unwrap()
    }

    fn rig() -> (Arc<Inner>, impl Fn(&str) -> Following) {
        let inner = Arc::new(Inner {
            pods: Mutex::new(HashMap::new()),
            live: AtomicBool::new(true),
        });
        let follow = {
            let inner = Arc::clone(&inner);
            move |name: &str| {
                let (tx, rx) = watch::channel(Seen::Nothing);
                inner.pods().insert(name.to_string(), tx);
                Following {
                    inner: Arc::clone(&inner),
                    name: name.to_string(),
                    rx,
                }
            }
        };
        (inner, follow)
    }

    fn phase(seen: Option<Option<PodStatus>>) -> Option<String> {
        seen.flatten().and_then(|status| status.phase)
    }

    #[tokio::test]
    async fn a_waiter_takes_from_the_watch_only_what_the_watch_has_seen() {
        let (inner, follow) = rig();
        let mut mine = follow("sched-a");
        // Nothing has been seen of it: the waiter asks for it itself.
        assert!(mine.status().is_none());
        // A change to another pod is not this waiter's, and is kept nowhere.
        inner.saw(pod("sched-b", "Running"));
        assert!(mine.status().is_none());
        assert_eq!(inner.pods().len(), 1, "a pod nobody waits for is not kept");

        inner.saw(pod("sched-a", "Pending"));
        assert_eq!(phase(mine.status()).as_deref(), Some("Pending"));
        // A change wakes the waiter, well before its time is up.
        inner.saw(pod("sched-a", "Succeeded"));
        tokio::time::timeout(
            Duration::from_secs(5),
            mine.changed(Duration::from_secs(3600)),
        )
        .await
        .expect("woken by the change");
        assert_eq!(phase(mine.status()).as_deref(), Some("Succeeded"));

        // A watch that is not following is not believed, whatever it last saw.
        inner.live.store(false, Ordering::SeqCst);
        assert!(mine.status().is_none());
        inner.live.store(true, Ordering::SeqCst);
        // A pod that went is asked for: the answer is the API server's.
        inner.gone("sched-a");
        assert!(mine.status().is_none());

        // Done waiting, it is forgotten.
        drop(mine);
        assert!(inner.pods().is_empty());
    }

    #[tokio::test]
    async fn a_list_says_a_pod_has_gone_only_if_it_was_seen() {
        let (inner, follow) = rig();
        let mut made = follow("sched-made");
        let mut not_yet = follow("sched-not-yet");
        inner.saw(pod("sched-made", "Running"));

        // Listed with both there: each is as the list has it.
        inner.listed(vec![
            pod("sched-made", "Running"),
            pod("sched-not-yet", "Pending"),
        ]);
        assert_eq!(phase(made.status()).as_deref(), Some("Running"));
        assert_eq!(phase(not_yet.status()).as_deref(), Some("Pending"));

        // Listed with neither. The one that was seen has gone. A pod that
        // was never seen is not said to have gone: it may not be made yet.
        let (inner, follow) = rig();
        let mut made = follow("sched-made");
        let mut not_yet = follow("sched-not-yet");
        inner.saw(pod("sched-made", "Running"));
        inner.listed(Vec::new());
        assert!(matches!(&*made.rx.borrow_and_update(), Seen::Gone));
        assert!(matches!(&*not_yet.rx.borrow_and_update(), Seen::Nothing));
        assert!(made.status().is_none() && not_yet.status().is_none());
    }

    /// A pod that is being deleted (`Terminating`).
    fn deleting(name: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "metadata": { "name": name, "deletionTimestamp": "2026-10-31T00:00:00Z" },
            "status": { "phase": "Running" },
        }))
        .unwrap()
    }

    /// A pod the watch shows is not being deleted was made after its
    /// delete, by a create that was in flight: the waiter asks for it, which
    /// deletes it again, until the watch shows it going.
    #[tokio::test]
    async fn a_pod_made_after_its_delete_is_asked_for_until_it_is_going() {
        let (inner, follow) = rig();
        let mut mine = follow("sched-late");
        inner.saw(pod("sched-late", "Running"));
        let asks = std::sync::atomic::AtomicUsize::new(0);
        let ask = {
            let (asks, inner) = (&asks, Arc::clone(&inner));
            move || {
                // The second ask's delete is the one that takes.
                if asks.fetch_add(1, Ordering::SeqCst) == 1 {
                    inner.saw(deleting("sched-late"));
                }
                std::future::ready(Asked::There)
            }
        };
        let deleted = {
            let inner = Arc::clone(&inner);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                inner.gone("sched-late");
            })
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            see_pod_gone(Some(&mut mine), Duration::from_millis(10), ask),
        )
        .await
        .expect("seen gone");
        assert_eq!(asks.load(Ordering::SeqCst), 2, "asked until the watch showed it going");
        deleted.await.unwrap();
    }

    /// An ask that counts itself, and answers `answer`.
    fn counted(
        asks: &std::sync::atomic::AtomicUsize,
        answer: Asked,
    ) -> impl FnMut() -> std::future::Ready<Asked> + '_ {
        move || {
            asks.fetch_add(1, Ordering::SeqCst);
            std::future::ready(answer)
        }
    }

    /// A deleted pod the watch follows is seen gone as the watch tells of
    /// it: no request is made of the API server while it terminates, and
    /// the wait ends when the watch sees it deleted, not at a poll.
    #[tokio::test]
    async fn a_deleted_pod_the_watch_follows_is_seen_gone_with_no_request() {
        let (inner, follow) = rig();
        let mut mine = follow("sched-a");
        inner.saw(deleting("sched-a"));
        let deleted = {
            let inner = Arc::clone(&inner);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                // Terminating: a change, and not the end.
                inner.saw(deleting("sched-a"));
                tokio::time::sleep(Duration::from_millis(100)).await;
                inner.gone("sched-a");
            })
        };
        let asks = std::sync::atomic::AtomicUsize::new(0);
        let began = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(5),
            // An ask, were one made, would say it is still there.
            see_pod_gone(Some(&mut mine), Duration::from_secs(3600), counted(&asks, Asked::There)),
        )
        .await
        .expect("seen gone when the watch saw it deleted");
        assert!(began.elapsed() < Duration::from_secs(2), "{:?}", began.elapsed());
        assert_eq!(asks.load(Ordering::SeqCst), 0, "no request was made");
        deleted.await.unwrap();
    }

    /// Where the watch is not following, or has never seen the pod, the
    /// waiter asks, as before there was a watch; and once the watch has the
    /// pod, it asks no more.
    #[tokio::test]
    async fn a_deleted_pod_the_watch_cannot_tell_of_is_asked_for() {
        // Not following: asked until the API server says it is gone.
        let (inner, follow) = rig();
        let mut mine = follow("sched-a");
        inner.saw(deleting("sched-a"));
        inner.live.store(false, Ordering::SeqCst);
        let asks = std::sync::atomic::AtomicUsize::new(0);
        let mut ask = {
            let asks = &asks;
            move || {
                let n = asks.fetch_add(1, Ordering::SeqCst) + 1;
                std::future::ready(if n >= 3 { Asked::Gone } else { Asked::There })
            }
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            see_pod_gone(Some(&mut mine), Duration::from_millis(10), &mut ask),
        )
        .await
        .expect("seen gone by asking");
        assert_eq!(asks.load(Ordering::SeqCst), 3);

        // No watch at all: the same.
        let asks = std::sync::atomic::AtomicUsize::new(0);
        tokio::time::timeout(
            Duration::from_secs(5),
            see_pod_gone(None, Duration::from_millis(10), counted(&asks, Asked::Gone)),
        )
        .await
        .expect("seen gone by asking");
        assert_eq!(asks.load(Ordering::SeqCst), 1);

        // Following, and not yet seen: asked once, and once the watch has
        // the pod it is the watch that says it went.
        let (inner, follow) = rig();
        let mut mine = follow("sched-b");
        let asks = std::sync::atomic::AtomicUsize::new(0);
        let ask = {
            let (asks, inner) = (&asks, Arc::clone(&inner));
            move || {
                asks.fetch_add(1, Ordering::SeqCst);
                inner.saw(deleting("sched-b"));
                std::future::ready(Asked::There)
            }
        };
        let deleted = {
            let inner = Arc::clone(&inner);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                inner.gone("sched-b");
            })
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            see_pod_gone(Some(&mut mine), Duration::from_secs(3600), ask),
        )
        .await
        .expect("seen gone by the watch");
        assert_eq!(asks.load(Ordering::SeqCst), 1, "asked once, before the watch had it");
        deleted.await.unwrap();
    }
}
