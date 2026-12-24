//! What every operation works with, and the few things all of them do: read
//! the target, read and write a document, refuse by name.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

use crate::artifacts::Artifacts;
use crate::cluster::{Cluster, KubeError, Res};
use crate::docs::{self, Snapshot, WriteEntry, WriteLog, WriteObject, WriteState};
use crate::json::digest;
use crate::objects;
use crate::with::{Class, Inputs, Kind, ObjectRef, With};

/// The cluster names the step answers to when the operator names none
/// (`DAGRON_ACTION_CLUSTER`): an input `cluster: local`, or none.
pub const DEFAULT_CLUSTER: &str = "local";

/// An operation's world.
pub struct Ctx<'a, C, A> {
    pub with: &'a With,
    pub cluster: &'a C,
    pub artifacts: &'a A,
    /// Between two looks at the cluster while waiting (verify, a drain).
    pub poll: Duration,
    /// The names this cluster answers to; an input naming another is
    /// refused, since this step reaches only the cluster it runs in.
    pub cluster_names: Vec<String>,
    /// When the process started: a drain's time (`with.timeout_secs`) is
    /// counted from here, so what the task did before the drain (the log,
    /// the plan, the approval, the first reads) comes out of it.
    pub started: std::time::Instant,
}

/// A refusal by name: `code: detail`, the form every refusal of the step
/// takes, which whatever owns the intent reads back off the task's error.
pub fn refuse(code: &str, detail: impl std::fmt::Display) -> anyhow::Error {
    anyhow!("{code}: {detail}")
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn kube(e: KubeError) -> anyhow::Error {
    anyhow!(e)
}

impl<'a, C: Cluster, A: Artifacts> Ctx<'a, C, A> {
    pub fn class(&self) -> Class {
        self.with.class
    }

    /// The typed inputs, refusing a cluster this step does not reach.
    pub fn inputs(&self) -> Result<Inputs> {
        let inputs = self.with.inputs()?;
        if let Some(c) = &inputs.cluster {
            if !self.cluster_names.iter().any(|n| n == c) {
                return Err(refuse(
                    "cluster_unknown",
                    format!(
                        "the input cluster '{c}' is not the cluster this task runs in ({}); \
                         an action reaches only its own cluster",
                        self.cluster_names.join(", ")
                    ),
                ));
            }
        }
        Ok(inputs)
    }

    pub async fn get(&self, res: Res, ns: Option<&str>, name: &str) -> Result<Option<Value>> {
        self.cluster.get(res, ns, name).await.map_err(kube)
    }

    pub async fn list(
        &self,
        res: Res,
        ns: Option<&str>,
        field: Option<&str>,
    ) -> Result<Vec<Value>> {
        self.cluster.list(res, ns, field).await.map_err(kube)
    }

    /// The objects of `res` (in `ns`) a label selector matches.
    pub async fn list_labelled(
        &self,
        res: Res,
        ns: Option<&str>,
        labels: &str,
    ) -> Result<Vec<Value>> {
        self.cluster
            .list_labelled(res, ns, labels)
            .await
            .map_err(kube)
    }

    /// The target object as it is now.
    pub async fn read(&self, o: &ObjectRef) -> Result<Option<Value>> {
        self.get(Res::of(o.kind), o.namespace.as_deref(), &o.name)
            .await
            .with_context(|| format!("reading {o}"))
    }

    /// A snapshot of `obj` (the target as read, or `None` where it is gone).
    pub fn snapshot(&self, o: &ObjectRef, obj: Option<&Value>) -> Snapshot {
        let fields = obj
            .map(|v| objects::class_fields(self.class(), v))
            .unwrap_or(Value::Null);
        Snapshot {
            schema: docs::SNAPSHOT_SCHEMA.to_string(),
            class: self.class(),
            object: o.clone(),
            exists: obj.is_some(),
            uid: obj.and_then(objects::uid),
            resource_version: obj.and_then(objects::resource_version),
            generation: obj.and_then(objects::generation),
            field_digest: digest(&fields),
            fields,
            taken_at: now(),
        }
    }

    /// An artifact of this run as JSON, with its bytes; `None` where there
    /// is none.
    pub async fn read_doc<T: DeserializeOwned>(
        &self,
        task: &str,
        name: &str,
    ) -> Result<Option<(Vec<u8>, T)>> {
        let Some(bytes) = self.artifacts.get(task, name).await? else {
            return Ok(None);
        };
        let doc = serde_json::from_slice(&bytes)
            .with_context(|| format!("{task}/{name} is not what this step wrote"))?;
        Ok(Some((bytes, doc)))
    }

    /// One this task needs.
    pub async fn need_doc<T: DeserializeOwned>(
        &self,
        task: &str,
        name: &str,
    ) -> Result<(Vec<u8>, T)> {
        self.read_doc(task, name).await?.ok_or_else(|| {
            refuse(
                "missing_artifact",
                format!("{task}/{name} is not in this run: its task did not write it"),
            )
        })
    }

    /// Write a document under this task's name; its bytes.
    pub async fn write_doc<T: Serialize>(&self, name: &str, doc: &T) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec_pretty(doc)?;
        self.put_bytes(name, bytes).await
    }

    /// [`Ctx::write_doc`] as compact JSON: for the write log, which is put
    /// whole after every write.
    pub async fn write_compact_doc<T: Serialize>(&self, name: &str, doc: &T) -> Result<()> {
        let bytes = serde_json::to_vec(doc)?;
        self.put_bytes(name, bytes).await.map(|_| ())
    }

    async fn put_bytes(&self, name: &str, bytes: Vec<u8>) -> Result<Vec<u8>> {
        self.artifacts
            .put(name, bytes.clone())
            .await
            .with_context(|| format!("writing {}/{name}", self.artifacts.task()))?;
        Ok(bytes)
    }

    /// This run's plan (`plan/plan.json`), held to the task's own inputs.
    pub async fn plan(&self) -> Result<(Vec<u8>, docs::Plan)> {
        let (bytes, plan): (Vec<u8>, docs::Plan) = self.need_doc("plan", docs::PLAN).await?;
        self.hold_to_plan(&plan)?;
        Ok((bytes, plan))
    }

    /// Refuse a plan that is not this task's: another class, target or
    /// intent, or other inputs than the ones this run was given.
    pub fn hold_to_plan(&self, plan: &docs::Plan) -> Result<()> {
        let w = self.with;
        if plan.schema != docs::PLAN_SCHEMA {
            return Err(refuse(
                "plan_mismatch",
                format!(
                    "the plan is a '{}', not a {}",
                    plan.schema,
                    docs::PLAN_SCHEMA
                ),
            ));
        }
        if plan.class != w.class || plan.target != w.target || plan.intent != w.intent {
            return Err(refuse(
                "plan_mismatch",
                format!(
                    "the plan is {} on {} for intent {}, and this task is {} on {} for {}",
                    plan.class.as_str(),
                    plan.target,
                    plan.intent,
                    w.class.as_str(),
                    w.target,
                    w.intent
                ),
            ));
        }
        if !w.inputs.is_empty() && plan.inputs != w.inputs {
            let differ: Vec<&String> = plan
                .inputs
                .keys()
                .chain(w.inputs.keys())
                .filter(|k| plan.inputs.get(*k) != w.inputs.get(*k))
                .collect();
            return Err(refuse(
                "plan_mismatch",
                format!("this run's inputs are not the ones the plan was made for: {differ:?}"),
            ));
        }
        Ok(())
    }

    /// Why `live` is not the object `before` saw, if it is not: gone,
    /// replaced, its spec changed (`generation`), or the class's fields
    /// moved. A change of its status alone (a new resourceVersion at the
    /// same generation and fields) is not drift: an object in an incident
    /// changes status all the time, and a write carries the resourceVersion
    /// it read as its precondition all the same.
    pub fn drift(&self, before: &Snapshot, live: Option<&Value>) -> Vec<String> {
        let mut reasons = Vec::new();
        let Some(live) = live else {
            if before.exists {
                reasons.push(format!("{} is gone", before.object));
            }
            return reasons;
        };
        if !before.exists {
            reasons.push(format!("{} exists now, and did not", before.object));
            return reasons;
        }
        let uid = objects::uid(live);
        if uid != before.uid {
            reasons.push(format!(
                "uid {:?} is now {:?}: the object was replaced",
                before.uid, uid
            ));
            return reasons;
        }
        // A node's generation says nothing (its spec is not versioned so).
        if before.object.kind != Kind::Node {
            let gen = objects::generation(live);
            if gen != before.generation {
                reasons.push(format!(
                    "generation {:?} is now {:?}: its spec changed",
                    before.generation, gen
                ));
            }
        }
        let fields = objects::class_fields(self.class(), live);
        if digest(&fields) != before.field_digest {
            let moved: Vec<String> = match (&before.fields, &fields) {
                (Value::Object(b), Value::Object(n)) => b
                    .keys()
                    .filter(|k| b.get(*k) != n.get(*k))
                    .map(|k| {
                        format!(
                            "{k}: {} -> {}",
                            b[k.as_str()],
                            n.get(k.as_str()).unwrap_or(&Value::Null)
                        )
                    })
                    .collect(),
                _ => vec![],
            };
            reasons.push(format!(
                "the fields {} acts on moved: {}",
                self.class().as_str(),
                moved.join("; ")
            ));
        }
        reasons
    }
}

/// The most a write log is let grow to: well inside the artifact API's
/// limit (`DAGRON_ARTIFACT_MAX_BYTES`, 128 MiB by default), as it is put
/// whole after every write.
pub const LOG_MAX_BYTES: usize = 4 * 1024 * 1024;

/// The most one entry takes, as kept: its names are Kubernetes names (at
/// most 253 bytes), its change `null` for an eviction, and its `detail`
/// clipped to [`DETAIL_MAX_BYTES`] as JSON writes it (escapes included).
const ENTRY_MAX_BYTES: usize = 2048;

/// What an entry's `detail` is clipped to: the bytes of its JSON string,
/// escapes counted, without its quotes.
pub(crate) const DETAIL_MAX_BYTES: usize = 1024;

/// What the log's `note` is clipped to, as [`DETAIL_MAX_BYTES`] is for an
/// entry's detail: the lists a drain ends with (pods left, unplanned, made
/// again) can run long, and the task's result keeps them whole.
pub(crate) const NOTE_MAX_BYTES: usize = 16 * 1024;

/// The most pods a drain's log holds within [`LOG_MAX_BYTES`], its note
/// set aside (679): each pod takes at most one entry per try a 404 or 409
/// answered (a 429 is tried again on the same entry), and the cordon one.
pub(crate) const LOG_MAX_PODS: usize = ((LOG_MAX_BYTES - NOTE_MAX_BYTES) / ENTRY_MAX_BYTES - 2)
    / crate::write::EVICT_CONFLICT_TRIES as usize;

/// The most pods a drain evicts: `plan` refuses a node with more
/// (`too_many_pods`). Below [`LOG_MAX_PODS`], since `plan` dry-runs each
/// pod's eviction one after another within its task's two minutes: 250
/// (above the kubelet's default of 110 pods a node; a node set to run
/// more is refused) at a slow API server's 200 ms each is 50 s.
pub const DRAIN_MAX_PODS: usize = if LOG_MAX_PODS < 250 {
    LOG_MAX_PODS
} else {
    250
};

/// The bytes `c` takes in a JSON string, as serde_json writes it: a quote,
/// a backslash and the short-escaped controls two, other controls six.
fn char_escaped_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

/// The bytes `s` takes as a JSON string, escapes included, quotes not.
pub(crate) fn escaped_len(s: &str) -> usize {
    s.chars().map(char_escaped_len).sum()
}

/// `detail` clipped to [`DETAIL_MAX_BYTES`] (see [`clip_to`]).
pub(crate) fn clip(detail: String) -> String {
    clip_to(detail, DETAIL_MAX_BYTES)
}

/// `text` clipped, at a character's edge, so that as JSON writes it (a
/// quote or a control character takes two bytes or six) it takes at most
/// `max` bytes, with `...` where it was cut.
pub(crate) fn clip_to(mut text: String, max: usize) -> String {
    if escaped_len(&text) <= max {
        return text;
    }
    let room = max.saturating_sub(3);
    let mut used = 0;
    let mut end = 0;
    for (at, c) in text.char_indices() {
        let n = char_escaped_len(c);
        if used + n > room {
            break;
        }
        used += n;
        end = at + c.len_utf8();
    }
    text.truncate(end);
    text.push_str("...");
    text
}

/// The write log of one task, kept in its artifacts as it goes: see
/// [`docs`] for what each state says.
pub struct Writes {
    pub log: WriteLog,
}

/// How one cluster call was answered, for the log.
pub enum Answer<T> {
    Done(T),
    Refused(KubeError),
}

impl Writes {
    pub fn new(with: &With, task: &str) -> Writes {
        Writes {
            log: WriteLog {
                schema: docs::WRITES_SCHEMA.to_string(),
                class: with.class,
                target: with.target.clone(),
                intent: with.intent.clone(),
                task: task.to_string(),
                writes: Vec::new(),
                complete: false,
                note: None,
            },
        }
    }

    /// The log, put whole, as compact JSON: it is put after every write, so
    /// its size is paid on each (append-only entries are A4's).
    async fn save<C: Cluster, A: Artifacts>(&self, ctx: &Ctx<'_, C, A>) -> Result<()> {
        ctx.write_compact_doc(docs::TOUCHED, &self.log).await
    }

    /// Put the log with no write in it, before the task does anything
    /// else: the task's own word that it has attempted no write, until an
    /// entry says otherwise. A log that cannot be put fails the task, which
    /// then sends nothing.
    ///
    /// A log already there is an earlier attempt's (the engine retried the
    /// task, or its pod was evicted). One with an entry in it is evidence
    /// of what that attempt sent, and is never overwritten: this attempt
    /// refuses, sending nothing, and leaves [`docs::RETRY_REFUSED`] where
    /// it can, so the rollback judges by the cluster and the record says
    /// uncertain. One that cannot be read, or not as a log, is refused the
    /// same way: an unknown log is never taken as an empty one.
    pub async fn start<C: Cluster, A: Artifacts>(&self, ctx: &Ctx<'_, C, A>) -> Result<()> {
        let task = ctx.artifacts.task();
        let earlier = match ctx.artifacts.get(task, docs::TOUCHED).await {
            Ok(None) => None,
            Ok(Some(bytes)) => match serde_json::from_slice::<WriteLog>(&bytes) {
                Ok(log) if log.writes.is_empty() => None,
                Ok(log) => {
                    let states: Vec<String> = log
                        .writes
                        .iter()
                        .map(|w| format!("{} {} {:?}", w.call, w.object.name, w.state))
                        .collect();
                    Some((
                        docs::RETRY_EARLIER_ATTEMPT,
                        format!(
                            "an earlier attempt of this task left a write log with {} write(s) ({}{})",
                            log.writes.len(),
                            states.join(", "),
                            if log.complete { ", complete" } else { "" }
                        ),
                    ))
                }
                Err(e) => Some((
                    docs::RETRY_LOG_UNREADABLE,
                    format!(
                        "an earlier attempt of this task left a {task}/{} that is not a write log ({e})",
                        docs::TOUCHED
                    ),
                )),
            },
            Err(e) => Some((
                docs::RETRY_LOG_UNREADABLE,
                format!(
                    "whether an earlier attempt of this task left a write log is not known: \
                     {task}/{} could not be read ({e:#})",
                    docs::TOUCHED
                ),
            )),
        };
        if let Some((kind, why)) = earlier {
            let detail = format!(
                "{why}; it is not overwritten, and nothing was written to the cluster: the \
                 rollback judges the target by the cluster, and the record calls it uncertain"
            );
            // Best effort: the record finds the earlier log either way.
            let _ = ctx
                .write_doc(
                    docs::RETRY_REFUSED,
                    &serde_json::json!({ "kind": kind, "reason": detail, "at": now() }),
                )
                .await;
            return Err(refuse("write_log_failed", detail));
        }
        self.save(ctx).await.map_err(|e| {
            refuse(
                "write_log_failed",
                format!(
                    "the write log could not be kept, so nothing was written to the cluster: {e:#}"
                ),
            )
        })
    }

    /// Make one write: put the marker (`attempted`), and only once it is
    /// kept, send `call`; then put its outcome. A marker that could not be
    /// put sends nothing and fails the task. The call's 4xx is a refusal,
    /// given back to the caller to judge (a conflict is retried, a budget
    /// waited on); anything else (a 408 or 5xx, a lost connection) is
    /// uncertain and fails the task.
    pub async fn write<C, A, T, F>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        call: &str,
        object: WriteObject,
        from_resource_version: Option<String>,
        change: Value,
        send: F,
    ) -> Result<Answer<T>>
    where
        C: Cluster,
        A: Artifacts,
        F: std::future::Future<Output = std::result::Result<T, KubeError>>,
    {
        self.push(call, object, from_resource_version, change);
        self.send_last(ctx, send, false).await
    }

    /// [`Writes::write`] for an eviction a budget may refuse for now: a 429
    /// is given back without its outcome being put on its own; the caller
    /// tries again with [`Writes::retry_last`] (whose marker carries it) or
    /// ends the log (which does). `from_resource_version` is the one the
    /// request carries as its precondition (an eviction's: the pod as read
    /// just before it).
    pub async fn write_held<C, A, T, F>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        call: &str,
        object: WriteObject,
        from_resource_version: Option<String>,
        change: Value,
        send: F,
    ) -> Result<Answer<T>>
    where
        C: Cluster,
        A: Artifacts,
        F: std::future::Future<Output = std::result::Result<T, KubeError>>,
    {
        self.push(call, object, from_resource_version, change);
        self.send_last(ctx, send, true).await
    }

    /// Send the last entry's write again, on the same entry: it is marked
    /// `attempted` again (one put) before it is sent, `retries` counts it,
    /// and `from_resource_version` becomes this try's. For a write refused
    /// for now (429), as [`Writes::write_held`]; after any other answer, the
    /// try is a new entry.
    pub async fn retry_last<C, A, T, F>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        from_resource_version: Option<String>,
        send: F,
    ) -> Result<Answer<T>>
    where
        C: Cluster,
        A: Artifacts,
        F: std::future::Future<Output = std::result::Result<T, KubeError>>,
    {
        let entry = self
            .log
            .writes
            .last_mut()
            .ok_or_else(|| anyhow!("no write to try again"))?;
        // Only a try that changed nothing (`not_written`: a 429) is tried
        // again on its own entry. One that may have changed something
        // (`uncertain`, `refused_budget_maybe_debited`, or `completed`) is
        // evidence a later answer must not overwrite: the next try is an
        // entry of its own.
        if entry.state != WriteState::NotWritten {
            let (call, object, change) = (
                entry.call.clone(),
                entry.object.clone(),
                entry.change.clone(),
            );
            self.push(&call, object, from_resource_version, change);
            return self.send_last(ctx, send, true).await;
        }
        let was = (
            entry.state,
            entry.detail.take(),
            entry.retries,
            entry.from_resource_version.clone(),
        );
        entry.state = WriteState::Attempted;
        entry.retries = entry.retries.saturating_add(1);
        entry.from_resource_version = from_resource_version;
        if let Err(e) = self.save(ctx).await {
            // Not sent: the entry as it was.
            let entry = self.log.writes.last_mut().expect("there is one");
            (
                entry.state,
                entry.detail,
                entry.retries,
                entry.from_resource_version,
            ) = was;
            return Err(refuse(
                "write_log_failed",
                format!("the write-ahead marker could not be kept, so this try was not sent (see touched.json for earlier writes): {e:#}"),
            ));
        }
        self.send_last(ctx, send, true).await
    }

    fn push(
        &mut self,
        call: &str,
        object: WriteObject,
        from_resource_version: Option<String>,
        change: Value,
    ) {
        let seq = u32::try_from(self.log.writes.len()).unwrap_or(u32::MAX);
        self.log.writes.push(WriteEntry {
            seq,
            call: call.to_string(),
            object,
            from_resource_version,
            change,
            state: WriteState::Attempted,
            detail: None,
            attempted_at: now(),
            answered_at: None,
            retries: 0,
        });
    }

    /// Send the last entry's write, its marker put first where it is new;
    /// then put its outcome (but for a 429 where `hold_too_many`).
    async fn send_last<C, A, T, F>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        send: F,
        hold_too_many: bool,
    ) -> Result<Answer<T>>
    where
        C: Cluster,
        A: Artifacts,
        F: std::future::Future<Output = std::result::Result<T, KubeError>>,
    {
        let fresh = self.log.writes.last().is_some_and(|e| e.retries == 0);
        if fresh {
            if let Err(e) = self.save(ctx).await {
                // Not sent: take the entry back, so the log in memory says
                // what the cluster saw.
                self.log.writes.pop();
                return Err(refuse(
                    "write_log_failed",
                    format!("the write-ahead marker could not be kept, so this write was not sent (see touched.json for earlier writes): {e:#}"),
                ));
            }
        }
        let answer = send.await;
        let entry = self.log.writes.last_mut().expect("there is one");
        entry.answered_at = Some(now());
        let (call, name) = (entry.call.clone(), entry.object.name.clone());
        let mut keep = true;
        let result = match answer {
            Ok(v) => {
                entry.state = WriteState::Completed;
                Ok(Answer::Done(v))
            }
            // A 4xx is the API server's refusal; a 408 (it gave up waiting)
            // is not: the write may have been made.
            Err(e) if e.code.is_some_and(|c| (400..500).contains(&c) && c != 408) => {
                // A patch's refusal changed nothing. An eviction is more
                // than one write on the server (Kubernetes 1.31,
                // `pkg/registry/core/pod/storage/eviction.go`): it reads the
                // pod, takes a disruption from its budget
                // (`checkAndDecrement`), then deletes it, checking the uid
                // precondition there (`addConditionAndDeletePod`). A 429 is
                // the budget's refusal, made before its write: nothing
                // changed. A 404 (from the read, or from the delete after
                // the debit) or a 409 (the uid) is a pod gone or made again
                // only once the pod is read again and found so: until then
                // (and if the task dies first) it is kept uncertain, and
                // the caller settles it (`settle_last`). Anything else is
                // given back to judge all the same, and kept uncertain.
                entry.state = if call != "evict" || e.is_too_many_requests() {
                    WriteState::NotWritten
                } else {
                    WriteState::Uncertain
                };
                entry.detail = Some(clip(e.to_string()));
                keep = !(hold_too_many && e.is_too_many_requests());
                Ok(Answer::Refused(e))
            }
            Err(e) => {
                entry.state = WriteState::Uncertain;
                entry.detail = Some(clip(e.to_string()));
                Err(refuse(
                    "write_uncertain",
                    format!("{call} of {name}: {e}; whether it was written is not known"),
                ))
            }
        };
        if keep {
            self.save(ctx)
                .await
                .context("the write was answered, and its outcome could not be kept (its marker still says attempted)")?;
        }
        result
    }

    /// Put the last entry again in `state`, once what came of it is known
    /// (an eviction refused for a pod since read again and found gone):
    /// until this put is kept, the log says what it said before.
    pub async fn settle_last<C: Cluster, A: Artifacts>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        state: WriteState,
        why: &str,
    ) -> Result<()> {
        // On a copy, kept in memory only once it is kept in the store: a put
        // that fails (or a call given up on) leaves both saying what they
        // said.
        let mut log = self.log.clone();
        if let Some(entry) = log.writes.last_mut() {
            entry.state = state;
            let detail = entry.detail.take().unwrap_or_default();
            entry.detail = Some(clip(format!("{detail}; {why}")));
        }
        ctx.write_compact_doc(docs::TOUCHED, &log).await?;
        self.log = log;
        Ok(())
    }

    /// Say of the last entry that what came of it is not known, with why;
    /// kept with the log's next put (its end). Only an entry with a try
    /// outstanding (`attempted`: sent, or about to be, and not answered) or
    /// already `uncertain` is so: one the API server answered stays as it
    /// was answered.
    pub fn mark_last_uncertain(&mut self, why: &str) {
        if let Some(entry) = self
            .log
            .writes
            .last_mut()
            .filter(|e| matches!(e.state, WriteState::Attempted | WriteState::Uncertain))
        {
            entry.state = WriteState::Uncertain;
            entry.detail = Some(clip(why.to_string()));
        }
    }

    /// End the log: everything set out was written (or not).
    pub async fn finish<C: Cluster, A: Artifacts>(
        &mut self,
        ctx: &Ctx<'_, C, A>,
        complete: bool,
        note: Option<String>,
    ) -> Result<()> {
        self.log.complete = complete;
        // Clipped to its bound, so the log stays within its own.
        self.log.note = note.map(|n| clip_to(n, NOTE_MAX_BYTES));
        self.save(ctx).await
    }
}

/// A [`WriteObject`] for the target.
pub fn write_object(o: &ObjectRef, uid: Option<String>) -> WriteObject {
    WriteObject {
        kind: o.kind.as_str().to_string(),
        namespace: o.namespace.clone(),
        name: o.name.clone(),
        uid,
    }
}
