//! The agents registry: what both backends share, and the contract they keep.
//! The queries are each backend's own `agent` module; this is the types, the
//! limits and the checks.
//!
//! An agent is a name a conversation belongs to ([`crate::conversation`]).
//! Serving one is a runner's label, `agent-<name>`, which an admin grants.
//! *Registering* one is a second grant, also an admin's: it lets the agent's
//! conversations start runs (a stored workflow's, or a spec of their own)
//! under the principal `agent:<name>`. A conversation of an agent that is not
//! registered keeps its inbox, its journal and its claim, and starts no run.
//!
//! An agent's spec holds only what this build enforces. A field it does not
//! know is refused by name ([`AgentSpec`] denies unknown fields), so that a
//! spec written for a build that floors, meters or allow-lists an agent is
//! not quietly taken for one that does not. `version` is 1 at registration
//! and goes up by one at every change.

use serde::{Deserialize, Serialize};

use crate::conversation::Invalid;

/// A description's cap, in bytes.
pub const DESCRIPTION_MAX_BYTES: usize = 1024;

/// The principal of what an agent does: a run its conversation started is
/// recorded as `agent:<name>`'s, as a person's is as `user:<who>`.
pub fn principal(agent: &str) -> String {
    format!("agent:{agent}")
}

/// What an admin says of an agent: the body of `PUT /api/agents/{name}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSpec {
    /// What the agent is for, for the people who read the registry.
    #[serde(default)]
    pub description: String,
    /// What each of its conversations may spend of a model's tokens: its
    /// steps' reservations and the runs it starts. The meter is the
    /// enterprise build's; this build refuses the field rather than let an
    /// agent go unmetered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<AgentBudget>,
    /// How many of its conversations may be open at once. One made past it
    /// waits (`waiting`), taking events, and is let in as one closes. The
    /// enterprise build's, refused here as `budget` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_open_conversations: Option<u64>,
    /// The floor every task of a run its conversations start is raised to at
    /// dispatch, after the operator's floors and by the same rule: the
    /// stronger of each field. Spelled as a task's `isolation:`. An executor
    /// that cannot deliver what it then says refuses the task, saying why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation: Option<crate::isolation::IsolationSpec>,
}

/// An agent's `budget:`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgentBudget {
    /// The tokens each of its conversations may spend.
    pub tokens: u64,
}

impl AgentSpec {
    /// Refused where the caller has to fix it: an API answers 400.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.description.len() > DESCRIPTION_MAX_BYTES {
            return Err(Invalid(format!(
                "an agent's description is at most {DESCRIPTION_MAX_BYTES} bytes"
            ))
            .into());
        }
        if self.description.chars().any(|c| c.is_control() && c != '\n' && c != '\t') {
            return Err(Invalid("an agent's description holds a control character".into()).into());
        }
        if !cfg!(feature = "enterprise") {
            if self.budget.is_some() {
                return Err(Invalid(
                    "an agent's budget.tokens is the enterprise build's: this build meters no tokens, \
                     and refuses the field rather than leave the agent unmetered"
                        .into(),
                )
                .into());
            }
            if self.max_open_conversations.is_some() {
                return Err(Invalid(
                    "an agent's max_open_conversations is the enterprise build's: this build admits \
                     every conversation, and refuses the field rather than ignore it"
                        .into(),
                )
                .into());
            }
        }
        if let Some(b) = self.budget {
            if b.tokens == 0 || b.tokens > crate::tokens::MOST {
                return Err(Invalid(format!(
                    "an agent's budget.tokens is 1 to {}",
                    crate::tokens::MOST
                ))
                .into());
            }
        }
        if self.max_open_conversations == Some(0) {
            return Err(Invalid("an agent's max_open_conversations is at least 1".into()).into());
        }
        if let Some(floor) = &self.isolation {
            floor
                .validate()
                .map_err(|e| Invalid(format!("an agent's isolation: {e}")))?;
        }
        Ok(())
    }
}

/// A registered agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Agent {
    pub name: String,
    pub description: String,
    /// 1 at registration, and one more at each change.
    pub version: i64,
    pub created_by: Option<String>,
    pub created_at: String,
    pub updated_by: Option<String>,
    pub updated_at: String,
    /// Its `budget.tokens`, where the build keeps one (enterprise).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget_tokens: Option<u64>,
    /// Its `max_open_conversations`, where the build keeps one (enterprise).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_open_conversations: Option<u64>,
    /// Its isolation floor, where it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub isolation: Option<crate::isolation::IsolationSpec>,
}

/// The columns an [`Agent`] is read from, in [`AgentRow`]'s order.
pub const AGENT_COLUMNS: &str =
    "name, description, version, created_by, created_at, updated_by, updated_at, isolation";

#[cfg(feature = "ops")]
#[derive(Clone, sqlx::FromRow)]
pub(crate) struct AgentRow {
    name: String,
    description: String,
    version: i64,
    created_by: Option<String>,
    created_at: String,
    updated_by: Option<String>,
    updated_at: String,
    isolation: Option<String>,
}

#[cfg(feature = "ops")]
impl From<AgentRow> for Agent {
    fn from(r: AgentRow) -> Self {
        Agent {
            name: r.name,
            description: r.description,
            version: r.version,
            created_by: r.created_by,
            created_at: r.created_at,
            updated_by: r.updated_by,
            updated_at: r.updated_at,
            budget_tokens: None,
            max_open_conversations: None,
            // Written canonical by this crate: a floor that no longer parses
            // is a floor no build wrote, and reads as none rather than fail
            // the registry.
            isolation: r.isolation.as_deref().and_then(|f| crate::isolation::IsolationSpec::parse_floor(f).ok()),
        }
    }
}

/// An agent's isolation floor as it is stored: its canonical spelling, the
/// floor's, `None` for none (an empty floor is none).
pub fn stored_floor(spec: &AgentSpec) -> Option<String> {
    spec.isolation.as_ref().map(|f| f.canonical()).filter(|c| !c.is_empty())
}

/// An agent's floor as dispatch reads it back: the floor, or why its runs'
/// tasks are refused where what is stored does not parse (written by a newer
/// build during an upgrade, or by hand). Never no floor: a task does not run
/// without the floor its agent was given.
pub type StoredFloor = std::result::Result<crate::isolation::IsolationSpec, String>;

/// [`stored_floor`] read back, for `agent`.
pub fn read_floor(agent: &str, stored: &str) -> StoredFloor {
    crate::isolation::IsolationSpec::parse_floor(stored).map_err(|e| {
        format!(
            "agent {agent}'s isolation floor, as stored, does not parse ({e}), so the tasks of \
             its conversations' runs are not run without it: register the agent again \
             (PUT /api/agents/{agent})"
        )
    })
}

/// What starts a run for a conversation's step, as its trigger record's
/// `source`: `conversation:<id>/<step key>`. One run is made per source
/// (a unique index), so the step key is the run's idempotency key.
pub fn run_source(conversation_id: &str, step_key: &str) -> String {
    format!("{}{conversation_id}/{step_key}", crate::conversation::WAKE_PREFIX)
}

/// [`run_source`] read back: the conversation and the step, where `source`
/// is one.
pub fn parse_run_source(source: &str) -> Option<(&str, &str)> {
    source.strip_prefix(crate::conversation::WAKE_PREFIX)?.split_once('/')
}

/// How far up a run's parents [`crate::db`]'s `agent_floor_of_run` looks for
/// the conversation that started it: the depth `SUBWORKFLOW_MAX_DEPTH` allows
/// at most, and more.
pub const FLOOR_ANCESTORS: usize = 32;

/// The inbox event a run's end puts in the conversation that started it.
pub const RUN_ENDED: &str = "run.ended";

/// The idempotency key of [`RUN_ENDED`] for `run_id`: a run's end is
/// delivered at least once, and appended once.
pub fn run_ended_key(run_id: &str) -> String {
    format!("run:{run_id}")
}

/// A `type: agent` task as it is dispatched: what its message is sent as,
/// and the claim it is parked under.
#[derive(Debug, Clone, Copy)]
pub struct AgentTask<'a> {
    pub id: &'a str,
    pub run_id: &'a str,
    pub name: &'a str,
    /// Its claim's fence: it is parked only while the claim is still this.
    pub fence: i64,
    /// Which attempt this is: the message is sent once per attempt.
    pub attempt: i64,
    /// How long the task waits for its answer, from its park: the engine's
    /// [`crate::dag::LONG_CALL_TIMEOUT_SECS`] or its `timeout_secs`, already
    /// clamped.
    pub deadline_secs: u64,
}

impl AgentTask<'_> {
    /// Who sent the message, and made the conversation where it was made for
    /// it: `run:<run_id>/<task>`.
    pub fn sender(&self) -> String {
        format!("run:{}/{}", self.run_id, self.name)
    }

    /// The message's idempotency key: `task:<id>:<attempt>`.
    pub fn idempotency_key(&self) -> String {
        format!("task:{}:{}", self.id, self.attempt)
    }
}

/// What a `type: agent` task past its deadline fails with.
pub fn deadline_passed(conversation_id: &str) -> String {
    format!(
        "agent conversation {conversation_id} did not answer this task's message by its \
         deadline: its `timeout_secs`, or 15 minutes where it names none (under \
         DAGRON_MAX_TASK_TIMEOUT_SECS). Set `timeout_secs` on the task for an answer that takes \
         longer. It is not retried by itself: the message stays in the conversation, and an \
         answer that comes late changes nothing"
    )
}

/// What dispatching a `type: agent` task did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentDispatch {
    /// The message is in the conversation's inbox, at `seq`, and the task
    /// waits on its answer (or was answered already, and resolved).
    Parked { conversation_id: String, seq: i64 },
    /// The conversation of that key is closed: it takes no message. Nothing
    /// was written.
    Closed { conversation_id: String },
    /// The task was asked to stop, or its claim taken back, as it was sent:
    /// nothing was written.
    NotParked,
}

/// The most of a run's output a [`RUN_ENDED`] event carries: the inbox's
/// payload cap, less room for the rest of the event.
pub const RUN_OUTPUT_MAX_BYTES: usize = crate::conversation::PAYLOAD_MAX_BYTES - 4 * 1024;

/// A [`RUN_ENDED`] event's payload: the run, how it ended, its output (cut at
/// [`RUN_OUTPUT_MAX_BYTES`], on a character's edge, and `output_truncated`
/// said where it was), its workflow, and the step that started it.
pub fn run_ended_payload(
    run_id: &str,
    status: &str,
    output: Option<&str>,
    workflow: Option<&str>,
    step_key: &str,
) -> serde_json::Value {
    let output = output.unwrap_or("");
    let (output, truncated) = if output.len() > RUN_OUTPUT_MAX_BYTES {
        let mut end = RUN_OUTPUT_MAX_BYTES;
        while !output.is_char_boundary(end) {
            end -= 1;
        }
        (&output[..end], true)
    } else {
        (output, false)
    };
    let mut payload = serde_json::json!({
        "run_id": run_id,
        "status": status,
        "output": output,
        "workflow": workflow,
        "step_key": step_key,
    });
    if truncated {
        payload["output_truncated"] = serde_json::Value::Bool(true);
    }
    payload
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spec_names_only_what_this_build_enforces() {
        let spec: AgentSpec = serde_json::from_str(r#"{"description":"triage"}"#).unwrap();
        assert_eq!(spec.description, "triage");
        assert_eq!(serde_json::from_str::<AgentSpec>("{}").unwrap(), AgentSpec::default());
        // A field no build knows is refused, by name.
        let err = serde_json::from_str::<AgentSpec>(r#"{"tools":["github"]}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field `tools`"), "{err}");
        // The enterprise build's fields are refused by name in the open one.
        let metered: AgentSpec = serde_json::from_str(r#"{"budget":{"tokens":5},"max_open_conversations":2}"#).unwrap();
        if cfg!(feature = "enterprise") {
            assert!(metered.validate().is_ok());
            let none = AgentSpec { budget: Some(AgentBudget { tokens: 0 }), ..Default::default() };
            assert!(none.validate().unwrap_err().is::<Invalid>());
        } else {
            let err = metered.validate().unwrap_err().to_string();
            assert!(err.contains("budget.tokens is the enterprise build's"), "{err}");
            let capped = AgentSpec { max_open_conversations: Some(2), ..Default::default() };
            assert!(capped.validate().unwrap_err().to_string().contains("max_open_conversations"));
        }
    }

    #[test]
    fn a_description_is_bounded_and_printable() {
        assert!(AgentSpec { description: "a\nb\tc".into(), ..Default::default() }.validate().is_ok());
        let long = AgentSpec { description: "x".repeat(DESCRIPTION_MAX_BYTES + 1), ..Default::default() };
        assert!(long.validate().unwrap_err().is::<Invalid>());
        let bell = AgentSpec { description: "a\u{7}".into(), ..Default::default() };
        assert!(bell.validate().unwrap_err().is::<Invalid>());
    }

    #[test]
    fn a_runs_source_names_its_conversation_and_step() {
        let s = run_source("c1", "3.0:workflow");
        assert_eq!(s, "conversation:c1/3.0:workflow");
        assert_eq!(parse_run_source(&s), Some(("c1", "3.0:workflow")));
        assert_eq!(parse_run_source("run:r/t"), None);
        assert_eq!(run_ended_key("r1"), "run:r1");
        assert_eq!(principal("triage"), "agent:triage");
    }

    #[test]
    fn a_task_past_its_deadline_says_which_clock_and_how_to_lengthen_it() {
        let m = deadline_passed("c-42");
        assert!(m.contains("agent conversation c-42"), "{m}");
        assert!(m.contains("`timeout_secs`"), "{m}");
        assert!(m.contains("15 minutes"), "{m}");
        assert!(m.contains("not retried"), "{m}");
    }

    #[test]
    fn a_runs_end_fits_the_inbox() {
        let p = run_ended_payload("r", "succeeded", Some("done"), Some("etl"), "1.0:workflow");
        assert_eq!(p["output"], "done");
        assert_eq!(p["workflow"], "etl");
        assert!(p.get("output_truncated").is_none());
        // Cut on a character's edge, and said.
        let big = "é".repeat(RUN_OUTPUT_MAX_BYTES);
        let p = run_ended_payload("r", "failed", Some(&big), None, "1.0:task");
        let out = p["output"].as_str().unwrap();
        assert!(out.len() <= RUN_OUTPUT_MAX_BYTES && out.len() + 1 >= RUN_OUTPUT_MAX_BYTES);
        assert_eq!(p["output_truncated"], true);
        assert!(serde_json::to_string(&p).unwrap().len() <= crate::conversation::PAYLOAD_MAX_BYTES);
        assert_eq!(run_ended_payload("r", "cancelled", None, None, "1.0:task")["output"], "");
    }
}
