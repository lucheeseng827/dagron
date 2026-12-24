//! What a rebuild's models took, as runs for the team's `costs.json`.
//!
//! A rebuild run's tasks are its plan's models, compiled ([`crate::compile`]):
//! each task is named for its model ([`plan_task_names`]), so the run's detail
//! (`GET /api/runs/{id}`) says what each model took, from the moment a worker
//! claimed it (`started_at`) to its end (`finished_at`). [`run_costs`] turns a
//! finished rebuild into the runs `freshet cost record` keeps, by its rules:
//!
//! * the unit is `seconds` of wall-clock time, from the claim to the end;
//! * a model rebuilt whole is one `full` run; one rebuilt over N partitions is
//!   recorded with N, and `freshet cost record` keeps its cost over N;
//! * a rebuild of no partitions records nothing: it has no per-partition cost;
//! * only a task that succeeded is a run of its model. A failed or cancelled
//!   one did not rebuild it, a skipped one never ran, and a cache hit ran
//!   nothing.
//!
//! A rebuild is read once it has succeeded, whole: one that failed may yet be
//! rerun, and the models that had succeeded the first time would then be
//! recorded twice. It writes nothing: `freshet cost record` stays the one
//! writer of `costs.json`. Its lock keeps two writers on one host apart; a
//! `costs.json` that lives elsewhere (a bucket) is kept whole by whatever
//! uploads it, as the example pipeline's `record` uploads only over the
//! version it read.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::compile::{plan_task_names, PlanEnvelope};
use crate::wire::Unit;

/// The unit every run is recorded in: what `freshet cost record --unit` is
/// given, and what a `costs.json` these runs go to must already be in.
pub const UNIT: &str = "seconds";

/// The part of dagron's run detail (`GET /api/runs/{id}`) this reads. Every
/// other field is ignored.
#[derive(Clone, Debug, Deserialize)]
pub struct RunDetail {
    pub status: String,
    pub tasks: Vec<RunTask>,
}

/// One task of the run detail.
#[derive(Clone, Debug, Deserialize)]
pub struct RunTask {
    pub name: String,
    pub status: String,
    /// When its latest attempt began. Absent from a dagron older than it.
    #[serde(default)]
    pub started_at: Option<String>,
    #[serde(default)]
    pub finished_at: Option<String>,
    #[serde(default)]
    pub cache_hit: bool,
}

/// What a rebuild's models took.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RunCosts {
    /// Always [`UNIT`].
    pub unit: &'static str,
    /// One per model that was rebuilt, in plan order.
    pub records: Vec<Record>,
    /// The models that were not, and why.
    pub not_recorded: Vec<NotRecorded>,
}

/// One run of one model, as `freshet cost record` takes it.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Record {
    pub model: String,
    pub task: String,
    pub seconds: f64,
    /// How many partitions it rebuilt; absent for a whole rebuild.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<usize>,
}

/// A model the run did not give a cost for.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NotRecorded {
    pub model: String,
    pub task: String,
    pub why: String,
}

/// Why a run cannot be read against an envelope.
#[derive(Debug, PartialEq)]
pub enum CostsError {
    /// The envelope holds no plan to compare a run with.
    NoRebuild(String),
    /// The run has not succeeded.
    NotSucceeded { status: String },
    /// The run's tasks are not the envelope's models.
    NotThisRun { missing: Vec<String>, extra: Vec<String> },
    /// A time on the run that is not RFC 3339.
    BadTime { task: String, value: String },
}

impl std::fmt::Display for CostsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CostsError::NoRebuild(why) => write!(f, "the envelope rebuilds nothing: {why}"),
            CostsError::NotSucceeded { status } => write!(
                f,
                "the run is {status}, not succeeded: a rebuild is recorded once it has succeeded, \
                 so that a rerun does not record its models twice"
            ),
            CostsError::NotThisRun { missing, extra } => {
                write!(f, "the run is not this envelope's rebuild:")?;
                if !missing.is_empty() {
                    write!(f, " it has no task for {}", missing.join(", "))?;
                }
                if !missing.is_empty() && !extra.is_empty() {
                    write!(f, ";")?;
                }
                if !extra.is_empty() {
                    write!(f, " the envelope has no model for its task {}", extra.join(", "))?;
                }
                Ok(())
            }
            CostsError::BadTime { task, value } => {
                write!(f, "task {task}: `{value}` is not an RFC 3339 time")
            }
        }
    }
}

impl std::error::Error for CostsError {}

/// Read `run`, the rebuild `envelope` was submitted as, into the runs of its
/// models. Refuses a run that has not succeeded, and one whose tasks are not
/// exactly the envelope's models.
pub fn run_costs(envelope: &PlanEnvelope, run: &RunDetail) -> Result<RunCosts, CostsError> {
    let plan = &envelope.plan;
    if let Some(err) = &plan.error {
        return Err(CostsError::NoRebuild(format!("the planner failed ({}): {}", err.code, err.message)));
    }
    if plan.models.is_empty() {
        return Err(CostsError::NoRebuild("its plan is empty".into()));
    }
    if run.status != "succeeded" {
        return Err(CostsError::NotSucceeded { status: run.status.clone() });
    }

    // Indexed once each way: a plan can hold a hundred thousand models.
    let names = plan_task_names(&plan.models);
    let tasks: HashMap<&str, &RunTask> = run.tasks.iter().map(|t| (t.name.as_str(), t)).collect();
    let wanted: HashSet<&str> = names.iter().map(String::as_str).collect();
    let missing: Vec<String> = names.iter().filter(|n| !tasks.contains_key(n.as_str())).cloned().collect();
    let extra: Vec<String> =
        run.tasks.iter().filter(|t| !wanted.contains(t.name.as_str())).map(|t| t.name.clone()).collect();
    if !missing.is_empty() || !extra.is_empty() {
        return Err(CostsError::NotThisRun { missing, extra });
    }

    let mut costs = RunCosts { unit: UNIT, records: Vec::new(), not_recorded: Vec::new() };
    for (model, name) in plan.models.iter().zip(&names) {
        let task = tasks[name.as_str()];
        let not = |why: &str| NotRecorded { model: model.name.clone(), task: name.clone(), why: why.into() };
        let partitions = match &model.unit {
            Unit::FullModel => None,
            Unit::Partitions(ps) if ps.is_empty() => {
                costs.not_recorded.push(not("it rebuilt no partitions"));
                continue;
            }
            Unit::Partitions(ps) => Some(ps.len()),
        };
        if task.status != "succeeded" {
            costs.not_recorded.push(not(&format!("it is {}, not succeeded", task.status)));
            continue;
        }
        if task.cache_hit {
            costs.not_recorded.push(not("it was a cache hit: nothing ran"));
            continue;
        }
        let (Some(started), Some(finished)) = (&task.started_at, &task.finished_at) else {
            costs.not_recorded.push(not("the run does not say when it began and ended"));
            continue;
        };
        let seconds = elapsed(name, started, finished)?;
        if seconds < 0.0 {
            // The claim and the end are stamped by the hosts that made them.
            costs.not_recorded.push(not("it ended before it began: the engine's clocks disagree"));
            continue;
        }
        costs.records.push(Record { model: model.name.clone(), task: name.clone(), seconds, partitions });
    }
    Ok(costs)
}

/// Seconds from `started` to `finished`, to the millisecond.
fn elapsed(task: &str, started: &str, finished: &str) -> Result<f64, CostsError> {
    let at = |value: &str| {
        chrono::DateTime::parse_from_rfc3339(value)
            .map_err(|_| CostsError::BadTime { task: task.to_string(), value: value.to_string() })
    };
    Ok((at(finished)? - at(started)?).num_milliseconds() as f64 / 1000.0)
}
