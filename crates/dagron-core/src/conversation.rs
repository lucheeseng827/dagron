//! Conversations, their inbox and their step journal: what both backends
//! share, and the contract they keep. The queries are each backend's own
//! `conversation` module; this is the types, the limits and the checks.
//!
//! # Activations
//!
//! A conversation is claimed as a task is, on a lease with a fence: an
//! *activation*. It is claimable while open and while an event has arrived
//! that no activation has seen (`event_seq > seen_seq`), or its timer
//! (`wake_at`) has passed. A worker claims only the agents it serves; a lapsed
//! lease is taken over by the next claim, which bumps `version`, the fence, so
//! the old holder's every later write is refused (`Stale`, never an error).
//! The holder ends it with how far it got ([`Completion`]): `read_through`
//! for the events its handler finished, `seen_through` for those it looked
//! at. A handler parked on an event that has not come leaves `read_through`
//! where it was, and is not claimed again until something new arrives or its
//! timer passes.
//!
//! # Steps
//!
//! The holder records each step it runs in the journal under a key,
//! `{turn}.{ordinal}:{name}`: the inbox event it ran for, its place among the
//! handler's calls in that run, and a name. The first write of a key wins, and
//! the next activation is handed the journal of its unfinished turns to
//! replay, so a step recorded once is never run again. A step killed after its
//! effect and before its record does run again: a step that reaches outside
//! carries `{conversation_id}/{step_key}` as its idempotency key, the same on
//! every attempt, for the far side to deduplicate on. There is no rule of
//! determinism beyond the keys.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The state document's cap: the journal is not a memory store.
pub const STATE_MAX_BYTES: usize = 256 * 1024;
/// An inbox event's payload's cap.
pub const PAYLOAD_MAX_BYTES: usize = 64 * 1024;
/// A journal entry's inline output's cap. Phase 2 keeps larger outputs in the
/// artifact store; Phase 1 refuses them.
pub const OUTPUT_MAX_BYTES: usize = 64 * 1024;
/// A step key's cap, in bytes.
pub const STEP_KEY_MAX_BYTES: usize = 200;
/// The cap on an agent's, an event kind's, a step's name, and on a caller's
/// keys (a conversation's key, an event's idempotency key).
pub const NAME_MAX_BYTES: usize = 64;
/// The cap on a caller's own keys.
pub const KEY_MAX_BYTES: usize = 200;

/// What a Postgres notification about a conversation's inbox carries on the
/// engine's channel: `conversation:<id>`. It wakes a runner's waiting claim;
/// the engine's waker and dagron-api's live updates, which read the channel's
/// payloads as run ids, pass over it.
pub const WAKE_PREFIX: &str = "conversation:";

/// A conversation's status.
pub const OPEN: &str = "open";
pub const CLOSED: &str = "closed";
/// Made past its agent's cap on open conversations (an enterprise build's
/// `max_open_conversations`): it takes events, and is not claimed until it is
/// let in, as an open one closes. An open build makes none.
pub const WAITING: &str = "waiting";

/// A `repeat:` loop over a `type: workflow` task, kept as a conversation (A2):
/// one runtime, one view and one budget for a loop and an agent's
/// conversation. The engine owns it: each turn appends a message (the
/// iteration, `reply_to` the task) that it reads at once, so no worker claims
/// it, and a `workflow` journal step, `started` with the turn's child run as
/// the run is made and the trigger parked, and finished with the run's end,
/// in the transaction that decides the loop. The task's `loop_conversation`
/// names it. The loop's syntax and what it does are as before.
pub mod loop_turn {
    /// The agent a loop's conversation is of. An enterprise build's policy
    /// for it (`budget: { tokens }`) is each loop's budget, which the turns'
    /// runs are held to, as an agent's runs are held to its conversation's.
    pub const AGENT: &str = "loop";
    /// A loop's journal steps' kind and name.
    pub const STEP: &str = "workflow";

    /// The loop's key: one conversation for the task's life, through its
    /// turns, a retry and a rerun.
    pub fn key(run_id: &str, task_name: &str) -> String {
        format!("run:{run_id}/{task_name}")
    }

    /// A turn's message's idempotency key: one message a claim of the task,
    /// by its logical attempt over the task's life (R6), which a lease's
    /// recovery keeps and a rerun moves past. Not by the iteration, which a
    /// rerun begins again: the rerun's first turn would be the first run's,
    /// its message the old one and its step never started.
    pub fn idempotency_key(task_id: &str, logical_attempt: i64) -> String {
        format!("loop:{task_id}:{logical_attempt}")
    }

    /// Refuse a caller's write to a loop's conversation: the engine's alone.
    /// Made by a caller first, the engine would adopt it under the same key;
    /// appended to, the conversation would have a message the engine never
    /// read, and a worker serving `loop` would take it; closed, it would read
    /// as ended while its loop runs on. Its reads, and the agent's policy (its
    /// budget), are anyone's as any agent's are.
    pub fn refuse_callers(agent: &str) -> anyhow::Result<()> {
        if agent == AGENT {
            return Err(super::invalid(format!(
                "the agent `{AGENT}` is the engine's: its conversations are `repeat:` loops, written by the engine alone"
            )));
        }
        Ok(())
    }

    /// A turn's step key, at the turn its message is.
    pub fn step_key(turn: i64) -> String {
        format!("{turn}.0:{STEP}")
    }

    /// A turn of a loop, as the engine parks its trigger on the turn's run.
    pub struct Turn<'a> {
        pub task_id: &'a str,
        pub run_id: &'a str,
        pub task_name: &'a str,
        /// The child workflow's name.
        pub workflow: &'a str,
        /// The loop's iteration, as `repeat:`'s `{{ attempt }}` reads it: the
        /// trigger's claims, this one included.
        pub iteration: i64,
        /// The claim's logical attempt (`TaskRun::logical_attempt`): the
        /// turn's message's idempotency key.
        pub logical_attempt: i64,
        /// The trigger's fence, as its claim left it.
        pub fence: i64,
        /// The turn's child run.
        pub child_run_id: &'a str,
    }

    /// A turn's message: which iteration of the loop, of which workflow.
    pub fn message(iteration: i64, workflow: &str) -> String {
        serde_json::json!({ "iteration": iteration, "workflow": workflow }).to_string()
    }

    /// A turn's step as it starts: its child run.
    pub fn started(run_id: &str, iteration: i64) -> String {
        serde_json::json!({ "run_id": run_id, "iteration": iteration }).to_string()
    }

    /// A turn's step as its run ends: what the SDK's `ctx.workflow` records,
    /// the run, how it ended and its output; and the error a run that did not
    /// succeed is the step's (and its message's answer's).
    pub fn ended(run_id: &str, iteration: i64, status: &str, output: Option<&str>) -> (String, Option<String>) {
        let doc = serde_json::json!({
            "run_id": run_id, "iteration": iteration, "status": status, "output": output,
        })
        .to_string();
        let error = (status != "succeeded").then(|| format!("the turn's run {run_id} ended {status}"));
        (doc, error)
    }
}

/// What a caller asked of a conversation that it cannot have: a bad name or
/// key, a document over its cap, a completion that goes backwards. An API
/// answers it with 400 (`e.downcast_ref::<Invalid>()`), as it is the caller's
/// to fix.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Invalid(pub String);

fn invalid(msg: impl Into<String>) -> anyhow::Error {
    Invalid(msg.into()).into()
}

/// A name: an agent's, an event's kind, a step's. `[A-Za-z0-9_.-]`, 1 to 64
/// bytes.
pub fn check_name(what: &str, name: &str) -> anyhow::Result<()> {
    let ok = !name.is_empty()
        && name.len() <= NAME_MAX_BYTES
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} must be 1 to {NAME_MAX_BYTES} characters of A-Z, a-z, 0-9, '_', '.' or '-'"
        )))
    }
}

/// The longest agent's name: so that the runner label granting it,
/// `agent-<name>`, is a runner class (at most 64 bytes).
pub const AGENT_MAX_BYTES: usize = 58;

/// An agent's name: `[a-z0-9_-]`, 1 to 58 bytes, so that a runner can be
/// given the label `agent-<name>` that lets it serve the agent's
/// conversations (`runner::AGENT_LABEL_PREFIX`).
pub fn check_agent(name: &str) -> anyhow::Result<()> {
    let ok = !name.is_empty()
        && name.len() <= AGENT_MAX_BYTES
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "an agent's name must be 1 to {AGENT_MAX_BYTES} characters of a-z, 0-9, '_' or '-'"
        )))
    }
}

/// A caller's own key: printable, 1 to 200 bytes.
pub fn check_key(what: &str, key: &str) -> anyhow::Result<()> {
    if !key.is_empty() && key.len() <= KEY_MAX_BYTES && !key.chars().any(char::is_control) {
        Ok(())
    } else {
        Err(invalid(format!("{what} must be 1 to {KEY_MAX_BYTES} bytes with no control characters")))
    }
}

/// A time as it is stored: RFC 3339 in UTC, as `chrono::Utc::now().to_rfc3339()`
/// writes it, so that the backends' string comparisons with "now" hold.
pub fn stored_time(what: &str, t: &str) -> anyhow::Result<String> {
    chrono::DateTime::parse_from_rfc3339(t)
        .map(|t| t.with_timezone(&chrono::Utc).to_rfc3339())
        .map_err(|_| invalid(format!("{what} {t:?} is not an RFC 3339 time")))
}

/// A step's key: `{turn}.{ordinal}:{name}`, `turn` the inbox event the step
/// ran for, `ordinal` its place among the handler's calls in that turn
/// (the module's "Steps"); `turn` must be the one it is recorded for.
pub fn check_step_key(key: &str, turn: i64) -> anyhow::Result<()> {
    let bad = || {
        invalid(format!(
            "a step key is '{{turn}}.{{ordinal}}:{{name}}', at most {STEP_KEY_MAX_BYTES} bytes; got {key:?}"
        ))
    };
    if key.len() > STEP_KEY_MAX_BYTES {
        return Err(bad());
    }
    let (place, name) = key.split_once(':').ok_or_else(bad)?;
    let (t, ordinal) = place.split_once('.').ok_or_else(bad)?;
    let t: i64 = t.parse().map_err(|_| bad())?;
    let _: u32 = ordinal.parse().map_err(|_| bad())?;
    check_name("a step's name", name)?;
    if t != turn {
        return Err(invalid(format!("step key {key:?} names turn {t}, but was recorded for turn {turn}")));
    }
    Ok(())
}

/// `value` as the JSON text that is stored, refused over `max` bytes.
pub fn json_text(what: &str, value: &Value, max: usize) -> anyhow::Result<String> {
    let text = serde_json::to_string(value)?;
    if text.len() > max {
        return Err(invalid(format!("{what} is {} bytes; the most is {max}", text.len())));
    }
    Ok(text)
}

/// A conversation, as read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Conversation {
    pub id: String,
    pub agent: String,
    /// The caller's own key, unique per agent when set.
    pub key: Option<String>,
    /// [`OPEN`] or [`CLOSED`].
    pub status: String,
    pub state: Value,
    /// The last inbox sequence number given out.
    pub event_seq: i64,
    /// The handler has finished every event up to this one.
    pub read_seq: i64,
    /// An activation has looked at every event up to this one.
    pub seen_seq: i64,
    pub wake_at: Option<String>,
    pub claimed_by: Option<String>,
    pub lease_expires_at: Option<String>,
    /// The fence: the claim's version.
    pub version: i64,
    pub created_by: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// One inbox event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: i64,
    pub kind: String,
    pub payload: Value,
    pub idempotency_key: Option<String>,
    pub sender: Option<String>,
    pub created_at: String,
    /// The task that waits on this message's answer (`type: agent`): its turn
    /// answers with what its handler returns. Such a message is always a turn
    /// of its own, and never taken by a wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
}

/// A journal entry's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StepStatus {
    /// Begun and not yet finished (a long step's own marker).
    Started,
    Succeeded,
    Failed,
}

impl StepStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            StepStatus::Started => "started",
            StepStatus::Succeeded => "succeeded",
            StepStatus::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s {
            "started" => Ok(StepStatus::Started),
            "succeeded" => Ok(StepStatus::Succeeded),
            "failed" => Ok(StepStatus::Failed),
            other => anyhow::bail!("unknown journal status {other:?}"),
        }
    }

    pub fn is_terminal(self) -> bool {
        !matches!(self, StepStatus::Started)
    }
}

/// One step in the journal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub seq: i64,
    pub step_key: String,
    /// The inbox event the step ran for.
    pub turn: i64,
    pub kind: String,
    pub status: StepStatus,
    pub input_hash: Option<String>,
    pub output: Option<Value>,
    pub error: Option<String>,
    /// The activation's fence it was written under.
    pub fence: i64,
    pub started_at: String,
    pub ended_at: Option<String>,
}

/// A step to record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewStep {
    pub step_key: String,
    pub turn: i64,
    pub kind: String,
    pub status: StepStatus,
    #[serde(default)]
    pub input_hash: Option<String>,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

impl NewStep {
    /// The checks a step passes before it is written; returns its output as
    /// stored.
    pub fn checked(&self) -> anyhow::Result<Option<String>> {
        check_step_key(&self.step_key, self.turn)?;
        check_name("a step's kind", &self.kind)?;
        if self.status == StepStatus::Failed && self.error.is_none() {
            return Err(invalid("a failed step says why: 'error' is required"));
        }
        self.output
            .as_ref()
            .map(|o| json_text("a step's output", o, OUTPUT_MAX_BYTES))
            .transpose()
    }
}

/// What recording a step did.
#[derive(Debug, Clone, PartialEq)]
pub enum Recorded {
    /// Written now, at this journal position.
    Written { seq: i64 },
    /// The key was already recorded as finished: nothing changed, and this is
    /// the result to replay. The first write wins.
    Existing(JournalEntry),
    /// The holder's claim is no longer its own (a stale fence): nothing was
    /// written.
    Stale,
}

/// One claimed conversation: what its handler runs on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Activation {
    /// The conversation as claimed; its `version` is the fence.
    pub conversation: Conversation,
    /// Every event the handler has not finished (`read_seq < seq <=
    /// event_seq`), in order.
    pub events: Vec<Event>,
    /// The journal of those events' turns, in order: what replays.
    pub journal: Vec<JournalEntry>,
}

impl Activation {
    /// The fence every write under this activation carries.
    pub fn fence(&self) -> i64 {
        self.conversation.version
    }
}

/// How far an activation got, written as it lets go (the module's
/// "Activations").
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Completion {
    /// The handler finished every event up to this one.
    pub read_through: i64,
    /// The activation looked at every event up to this one: it is not claimed
    /// again until one after it arrives, or `wake_at` passes.
    pub seen_through: i64,
    /// A timer: claimable again when it passes, with no new event.
    #[serde(default)]
    pub wake_at: Option<String>,
    /// The new state document; `None` keeps it.
    #[serde(default)]
    pub state: Option<Value>,
    /// The answers of the turns it finished whose message asked for one (an
    /// event with `reply_to`: a workflow's `type: agent` task waits on it).
    /// Each is written on its event, once, and resolves the task waiting, in
    /// the same transaction as the rest of the completion.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<Answer>,
}

/// A finished turn's answer to the message it ran for: the handler's return
/// value, or the error it raised. The task waiting on it succeeds with the
/// first, or fails with the second.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    /// The message's event.
    pub seq: i64,
    /// What the handler returned. A string is the waiting task's output as it
    /// is; anything else, its JSON.
    #[serde(default)]
    pub output: Option<Value>,
    /// What it raised, where it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Answer {
    /// The waiting task's status and output, as stored: `succeeded` with the
    /// output, or `failed` with the error.
    pub fn outcome(&self) -> anyhow::Result<(&'static str, String)> {
        let (status, text) = match &self.error {
            Some(e) => ("failed", e.clone()),
            None => (
                "succeeded",
                match &self.output {
                    None | Some(Value::Null) => String::new(),
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                },
            ),
        };
        if text.len() > OUTPUT_MAX_BYTES {
            return Err(invalid(format!(
                "the answer to event {} is over {OUTPUT_MAX_BYTES} bytes",
                self.seq
            )));
        }
        Ok((status, text))
    }
}

impl Completion {
    /// The checks that need no row: the order of the two marks, the timer's
    /// form and the state's size. Returns the timer and the state as stored.
    pub fn checked(&self) -> anyhow::Result<(Option<String>, Option<String>)> {
        if self.read_through > self.seen_through {
            return Err(invalid("read_through cannot be past seen_through"));
        }
        // An answer is a finished turn's: one the completion reads through.
        for a in &self.answers {
            if a.seq > self.read_through {
                return Err(invalid(format!(
                    "an answer to event {} is not a finished turn's: read_through is {}",
                    a.seq, self.read_through
                )));
            }
            a.outcome()?;
        }
        let wake_at = self.wake_at.as_deref().map(|w| stored_time("wake_at", w)).transpose()?;
        let state = self
            .state
            .as_ref()
            .map(|s| json_text("the state document", s, STATE_MAX_BYTES))
            .transpose()?;
        Ok((wake_at, state))
    }

    /// The checks against the row as it stands: neither mark goes backwards,
    /// and neither is past the last event given out.
    pub fn against(&self, read_seq: i64, seen_seq: i64, event_seq: i64) -> anyhow::Result<()> {
        if self.read_through < read_seq || self.seen_through < seen_seq {
            return Err(invalid(format!(
                "a completion cannot go backwards: read {read_seq} and seen {seen_seq} already"
            )));
        }
        if self.seen_through > event_seq {
            return Err(invalid(format!(
                "seen_through {} is past the last event, {event_seq}",
                self.seen_through
            )));
        }
        Ok(())
    }
}

/// What an activation's end did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// Written, and the claim let go.
    Done,
    /// The holder's claim is no longer its own: nothing was written.
    Stale,
}

/// What appending to an inbox did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Appended {
    /// Appended now, at this sequence number.
    New { seq: i64 },
    /// An event with this idempotency key was appended before, at this
    /// sequence number: nothing changed.
    Duplicate { seq: i64 },
    /// The conversation is closed, and takes no events.
    Closed,
    /// There is no such conversation.
    Missing,
}

/// The row as both backends read it, before its JSON is parsed.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct ConversationRow {
    pub id: String,
    pub agent: String,
    pub conversation_key: Option<String>,
    pub status: String,
    pub state: String,
    pub event_seq: i64,
    pub read_seq: i64,
    pub seen_seq: i64,
    pub wake_at: Option<String>,
    pub claimed_by: Option<String>,
    pub lease_expires_at: Option<String>,
    pub version: i64,
    pub created_by: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// The columns [`ConversationRow`] reads, in a `SELECT` or a `RETURNING`.
pub(crate) const CONVERSATION_COLUMNS: &str = "id, agent, conversation_key, status, state, event_seq, \
     read_seq, seen_seq, wake_at, claimed_by, lease_expires_at, version, created_by, created_at, updated_at";

impl TryFrom<ConversationRow> for Conversation {
    type Error = anyhow::Error;
    fn try_from(r: ConversationRow) -> anyhow::Result<Self> {
        Ok(Conversation {
            state: serde_json::from_str(&r.state)?,
            id: r.id,
            agent: r.agent,
            key: r.conversation_key,
            status: r.status,
            event_seq: r.event_seq,
            read_seq: r.read_seq,
            seen_seq: r.seen_seq,
            wake_at: r.wake_at,
            claimed_by: r.claimed_by,
            lease_expires_at: r.lease_expires_at,
            version: r.version,
            created_by: r.created_by,
            created_at: r.created_at,
            updated_at: r.updated_at,
        })
    }
}

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct EventRow {
    pub seq: i64,
    pub kind: String,
    pub payload: String,
    pub idempotency_key: Option<String>,
    pub sender: Option<String>,
    pub created_at: String,
    pub reply_to: Option<String>,
}

pub(crate) const EVENT_COLUMNS: &str = "seq, kind, payload, idempotency_key, sender, created_at, reply_to";

impl TryFrom<EventRow> for Event {
    type Error = anyhow::Error;
    fn try_from(r: EventRow) -> anyhow::Result<Self> {
        Ok(Event {
            payload: serde_json::from_str(&r.payload)?,
            seq: r.seq,
            kind: r.kind,
            idempotency_key: r.idempotency_key,
            sender: r.sender,
            created_at: r.created_at,
            reply_to: r.reply_to,
        })
    }
}

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct JournalRow {
    pub seq: i64,
    pub step_key: String,
    pub turn: i64,
    pub kind: String,
    pub status: String,
    pub input_hash: Option<String>,
    pub output: Option<String>,
    pub error: Option<String>,
    pub fence: i64,
    pub started_at: String,
    pub ended_at: Option<String>,
}

pub(crate) const JOURNAL_COLUMNS: &str =
    "seq, step_key, turn, kind, status, input_hash, output, error, fence, started_at, ended_at";

impl TryFrom<JournalRow> for JournalEntry {
    type Error = anyhow::Error;
    fn try_from(r: JournalRow) -> anyhow::Result<Self> {
        Ok(JournalEntry {
            status: StepStatus::parse(&r.status)?,
            output: r.output.as_deref().map(serde_json::from_str).transpose()?,
            seq: r.seq,
            step_key: r.step_key,
            turn: r.turn,
            kind: r.kind,
            input_hash: r.input_hash,
            error: r.error,
            fence: r.fence,
            started_at: r.started_at,
            ended_at: r.ended_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_key_names_its_turn_its_place_and_a_name() {
        assert!(check_step_key("3.0:fetch", 3).is_ok());
        assert!(check_step_key("12.41:llm.call-2", 12).is_ok());
        for bad in ["3:fetch", "3.x:fetch", "x.0:fetch", "3.0:", "3.0:has space", "3.0", "-1.0:a"] {
            let e = check_step_key(bad, 3).unwrap_err();
            assert!(e.downcast_ref::<Invalid>().is_some(), "{bad}: {e}");
        }
        let e = check_step_key("4.0:fetch", 3).unwrap_err();
        assert!(e.to_string().contains("turn 4"), "{e}");
        assert!(check_step_key(&format!("1.0:{}", "a".repeat(250)), 1).is_err());
    }

    #[test]
    fn a_completion_cannot_go_backwards_or_past_the_inbox() {
        let c = |r, s| Completion { read_through: r, seen_through: s, wake_at: None, state: None, answers: Vec::new() };
        assert!(c(2, 1).checked().is_err(), "read past seen");
        assert!(c(2, 3).checked().is_ok());
        assert!(c(2, 3).against(2, 3, 3).is_ok());
        assert!(c(1, 3).against(2, 2, 3).is_err(), "read goes back");
        assert!(c(2, 2).against(2, 3, 3).is_err(), "seen goes back");
        assert!(c(2, 4).against(2, 3, 3).is_err(), "seen past the last event");
        let timer = Completion { wake_at: Some("tomorrow".into()), ..c(0, 0) };
        assert!(timer.checked().is_err());
        // A timer in another offset is stored in UTC, so it compares with "now".
        let timer = Completion { wake_at: Some("2026-11-01T10:00:00+08:00".into()), ..c(0, 0) };
        assert_eq!(timer.checked().unwrap().0.as_deref(), Some("2026-11-01T02:00:00+00:00"));
    }

    #[test]
    fn a_document_over_its_cap_is_refused_as_the_callers() {
        let big = Value::String("x".repeat(STATE_MAX_BYTES));
        let e = Completion { read_through: 0, seen_through: 0, wake_at: None, state: Some(big), answers: Vec::new() }
            .checked()
            .unwrap_err();
        assert!(e.downcast_ref::<Invalid>().is_some());
    }

    #[test]
    fn a_failed_step_says_why() {
        let step = NewStep {
            step_key: "1.0:call".into(),
            turn: 1,
            kind: "tool".into(),
            status: StepStatus::Failed,
            input_hash: None,
            output: None,
            error: None,
        };
        assert!(step.checked().is_err());
        assert!(NewStep { error: Some("refused".into()), ..step }.checked().is_ok());
    }
}
