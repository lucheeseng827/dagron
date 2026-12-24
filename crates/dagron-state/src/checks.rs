//! Compile the check of a rebuild into a dagron run graph: for each model the plan
//! rebuilt, one comparison of the table with the model's own SQL run again.
//!
//! A *check* is Freshet's document of what to compare once a plan has run (`freshet plan
//! --check FILE`, `freshet restate --check FILE`, contract [`CHECK_CONTRACT_VERSION`]).
//! It is made with the plan, so it names the partitions the plan rebuilds and no others.
//! This crate turns it into tasks. As with a plan, it writes no SQL: both sides reach the
//! tasks byte for byte.
//!
//! ```text
//!   <model>__check     dagron-step-sql parity
//!                      source: the model's SQL, run again    target: the table
//!                      exit 0 equal, 2 not shown equal, 1 not compared
//! ```
//!
//! **What it proves**: that what is in the table is what the model's SQL gives now. Not
//! that the SQL is right, since both sides run the same SQL. And an input that changed
//! after the rebuild shows as a difference, so run the check soon after it. It costs one
//! more computation of the same partitions.
//!
//! **The tasks do not wait on one another.** They only read, so dagron runs them as wide
//! as the run's concurrency allows.
//!
//! **What is not compared is said.** The columns that change with each run, and those that
//! `options.exclude` names, are left out by `PARITY_EXCLUDE`, which the step names in its
//! verdict. It names each partition with no row on either side too (`PARITY_PARTITIONS`),
//! since two empty partitions are equal. The models Freshet could not
//! judge ([`Check::not_checked`]) have no task: the first task's `input` lists them with
//! the reasons, and so do the route's reply and the CLI's stderr.
//!
//! **The connection is the caller's**: `options.env` and `options.secret_env`, the way a
//! plan's options are. Both sides are in the one store the plan was rebuilt in, and names
//! in the model's SQL resolve in the task's session, so give both sides the connection the
//! rebuild had (its search path or default dataset), or a read-only one like it.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::compile::unique_task_name;
use crate::moves::{default_parity_command, names_a_side, sides_env, user_env, ParitySide};
use crate::spec::{DagSpec, EnvVar, TaskSpec};

/// The check contract this crate reads. Freshet keeps the same string as
/// `freshet_embed::CHECK_CONTRACT_VERSION`.
pub const CHECK_CONTRACT_VERSION: &str = "freshet-check/1";

// ---------------------------------------------------------------------------
// The wire (mirrored, like the plan's: the producer is never linked)
// ---------------------------------------------------------------------------

/// What `freshet plan --check FILE` and `freshet restate --check FILE` write.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct Check {
    pub contract: String,
    /// The `SQL_ENGINE` of both sides of every unit.
    pub engine: String,
    /// One for each model, in plan order.
    pub units: Vec<CheckUnit>,
    /// The models the plan rebuilds that have no unit, and why. Required, unlike a move's
    /// `not_moved`: a check that does not say what it left out would read as whole.
    pub not_checked: Vec<NotChecked>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct CheckUnit {
    pub model: String,
    /// `None` is the whole relation.
    pub partitions: Option<CheckedPartitions>,
    /// Columns that hold another value after each run (`now()`, `random()`).
    pub volatile: Vec<String>,
    /// The model's SQL, run again.
    pub computed: CheckSide,
    /// The table the plan rebuilt.
    pub built: CheckSide,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct CheckedPartitions {
    pub column: String,
    #[serde(default)]
    pub partition_type: String,
    pub keys: Vec<String>,
    /// Each key's own rows, for the step to name the partitions that have none. `None` when
    /// there are too many to ask one by one, which the step then says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicates: Option<BTreeMap<String, String>>,
}

impl CheckedPartitions {
    /// As `PARITY_PARTITIONS` takes them.
    fn for_the_step(&self) -> serde_json::Value {
        match &self.predicates {
            Some(each) if self.keys.iter().all(|key| each.contains_key(key)) => serde_json::json!(each),
            _ => self.keys.len().into(),
        }
    }
}

/// `schema` and `table` name the built table on both sides: the columns' names and types
/// are read there, since a query has no entry in the store's `information_schema`.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct CheckSide {
    pub schema: Option<String>,
    pub table: String,
    pub relation: String,
    pub predicate: Option<String>,
}

impl CheckSide {
    /// This side as a parity task takes one, in the document's one store.
    fn in_store(&self, engine: &str) -> ParitySide {
        ParitySide {
            engine: engine.into(),
            schema: self.schema.clone(),
            table: self.table.clone(),
            relation: self.relation.clone(),
            predicate: self.predicate.clone(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct NotChecked {
    pub model: String,
    pub reason: String,
}

// ---------------------------------------------------------------------------
// Options and the envelope
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct CheckOptions {
    #[serde(default = "default_workflow_name")]
    pub workflow_name: String,
    #[serde(default = "default_tags")]
    pub tags: Vec<String>,
    /// How often a task is tried. A difference is asked again too, not only a
    /// connection that failed.
    #[serde(default)]
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// The argv of every task.
    #[serde(default = "default_parity_command")]
    pub parity_command: Vec<String>,
    /// How a task reaches the store, for both sides: `PARITY_SOURCE_DSN` (the model's SQL
    /// runs there) and `PARITY_TARGET_DSN` (the table is there), …. Values expand
    /// `{{ model }}` and `{{ partitions }}` (the keys joined with commas, empty for a
    /// whole relation), per unit.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Variable name → dagron secret name, compiled to `value_from` and never expanded.
    #[serde(default)]
    pub secret_env: BTreeMap<String, String>,
    /// Model → more of its columns to leave out, beside the document's `volatile`: a type
    /// that the step cannot compare (an array, JSON), or a value that Freshet does not
    /// know to change with each run. A model that the check does not have is passed over,
    /// so that one list serves every plan.
    #[serde(default)]
    pub exclude: BTreeMap<String, Vec<String>>,
    /// Give each task the run's artifact API, as [`crate::moves::MoveOptions`] does.
    #[serde(default)]
    pub artifact_api: bool,
}

fn default_workflow_name() -> String {
    "backfill-check".into()
}

fn default_tags() -> Vec<String> {
    vec!["backfill-check".into()]
}

impl Default for CheckOptions {
    fn default() -> Self {
        CheckOptions {
            workflow_name: default_workflow_name(),
            tags: default_tags(),
            max_attempts: None,
            timeout_secs: None,
            parity_command: default_parity_command(),
            env: BTreeMap::new(),
            secret_env: BTreeMap::new(),
            exclude: BTreeMap::new(),
            artifact_api: false,
        }
    }
}

/// What `POST /checks` accepts.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CheckEnvelope {
    pub check: Check,
    #[serde(default)]
    pub options: CheckOptions,
}

/// Why a check could not become a run graph. A check with nothing to compare is not in
/// it: see [`compile_check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckCompileError {
    /// A contract this build does not read. A later revision may change what a
    /// field means, so it is refused rather than read as this one.
    Contract { got: String },
    /// An option sets a variable the document sets.
    Reserved { name: String },
    /// A variable in both `env` and `secret_env`.
    EnvConflict { name: String },
    /// A side with no relation. The step would read the table in its place, so the table
    /// would be compared with itself and always be equal.
    EmptyRelation { model: String, side: &'static str },
    /// A column to leave out that `PARITY_EXCLUDE` cannot name: the step splits the list
    /// at its commas and trims each name.
    Unlistable { model: String, column: String },
}

impl std::fmt::Display for CheckCompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Contract { got } => write!(
                f,
                "this build reads {CHECK_CONTRACT_VERSION} checks, and this one says {got:?}"
            ),
            Self::Reserved { name } if name == EXCLUDE => write!(
                f,
                "options set `{name}`, which the check itself sets for each task: name the columns to \
                 leave out in `options.exclude`, by model"
            ),
            Self::Reserved { name } => write!(
                f,
                "options set `{name}`, which the check itself sets for every task: drop it"
            ),
            Self::EnvConflict { name } => write!(
                f,
                "`{name}` is in both options.env and options.secret_env: set it one way"
            ),
            Self::EmptyRelation { model, side } => {
                write!(f, "model `{model}` has no {side} relation to compare")
            }
            Self::Unlistable { model, column } => write!(
                f,
                "model `{model}` has a column to leave out named {column:?}, and a \
                 comma-separated list cannot name one that is empty, holds a comma, or starts \
                 or ends with a space: give it another name"
            ),
        }
    }
}

impl std::error::Error for CheckCompileError {}

// ---------------------------------------------------------------------------
// Compile
// ---------------------------------------------------------------------------

const EXCLUDE: &str = "PARITY_EXCLUDE";
const NARROW_ROWS: &str = "PARITY_NARROW_ROWS";
const PARTITIONS: &str = "PARITY_PARTITIONS";

/// Compile a check: one task for each unit.
///
/// A check with no units compiles to a spec with **no tasks**, which is no run at all: a
/// plan of views alone rebuilds nothing that can be compared, and that is not an error. So
/// a caller looks at `tasks` before it submits, and says so when there are none.
pub fn compile_check(envelope: &CheckEnvelope) -> Result<DagSpec, CheckCompileError> {
    let c = &envelope.check;
    let o = &envelope.options;
    if c.contract != CHECK_CONTRACT_VERSION {
        return Err(CheckCompileError::Contract { got: c.contract.clone() });
    }
    if let Some(name) = o.secret_env.keys().find(|k| o.env.contains_key(*k)) {
        return Err(CheckCompileError::EnvConflict { name: name.clone() });
    }
    let reserved = |name: &str| name == EXCLUDE || name == PARTITIONS || names_a_side(name);
    if let Some(name) = o.env.keys().chain(o.secret_env.keys()).find(|k| reserved(k)) {
        return Err(CheckCompileError::Reserved { name: name.clone() });
    }

    let narrow_rows = o.env.get(NARROW_ROWS).filter(|rows| !rows.trim().is_empty());
    let mut env = o.env.clone();
    env.retain(|name, _| name != NARROW_ROWS || narrow_rows.is_some());

    let mut taken = BTreeSet::new();
    let mut tasks = Vec::new();
    for unit in &c.units {
        for (side, s) in [("computed", &unit.computed), ("built", &unit.built)] {
            if s.relation.trim().is_empty() {
                return Err(CheckCompileError::EmptyRelation { model: unit.model.clone(), side });
            }
        }
        let mut left_out = unit.volatile.clone();
        for column in o.exclude.get(&unit.model).into_iter().flatten() {
            if !left_out.iter().any(|c| c.eq_ignore_ascii_case(column)) {
                left_out.push(column.clone());
            }
        }
        if let Some(column) = left_out.iter().find(|v| !listable(v)) {
            return Err(CheckCompileError::Unlistable { model: unit.model.clone(), column: column.clone() });
        }

        let mut vars = sides_env(&unit.computed.in_store(&c.engine), &unit.built.in_store(&c.engine));
        let mut set = |k: &str, v: String| vars.push(EnvVar { name: k.into(), value: v, value_from: None });
        if !left_out.is_empty() {
            set(EXCLUDE, left_out.join(","));
        }
        if let Some(partitions) = &unit.partitions {
            set(PARTITIONS, partitions.for_the_step().to_string());
        }
        // The step shows rows that differ unless it is told not to, and a log is read by
        // more people than a warehouse is. Whoever wants them asks for them, and a script
        // whose own variable is empty has not.
        if narrow_rows.is_none() && !o.secret_env.contains_key(NARROW_ROWS) {
            set(NARROW_ROWS, "0".into());
        }
        let values = BTreeMap::from([
            ("model", unit.model.clone()),
            ("partitions", unit.partitions.as_ref().map(|p| p.keys.join(",")).unwrap_or_default()),
        ]);
        vars.extend(user_env(&env, &o.secret_env, &values));

        // Once in the run, on its first task: a copy on each would grow with the models
        // checked times the models not checked.
        let not_checked: &[NotChecked] = if tasks.is_empty() { &c.not_checked } else { &[] };
        tasks.push(TaskSpec {
            name: unique_task_name(&format!("{}__check", unit.model), &mut taken),
            command: o.parity_command.clone(),
            depends_on: Vec::new(),
            input: Some(task_input(unit, left_out, not_checked)),
            max_attempts: o.max_attempts,
            timeout_secs: o.timeout_secs,
            env: vars,
            artifact_api: o.artifact_api,
        });
    }
    Ok(DagSpec { name: o.workflow_name.clone(), tags: o.tags.clone(), tasks })
}

/// Whether the step reads `column` back from a comma-separated list as it is.
fn listable(column: &str) -> bool {
    !column.is_empty() && !column.contains(',') && column.trim() == column
}

/// The document's own facts, on the task: the model by its own name, the partitions read,
/// and the columns left out.
///
/// The model is `checked_model`, not the `model` of a rebuild's task. A host records both
/// kinds of run as a plan's, and what reads `model` counts the models a run rebuilt.
fn task_input(unit: &CheckUnit, left_out: Vec<String>, not_checked: &[NotChecked]) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("checked_model".into(), unit.model.clone().into());
    if let Some(p) = &unit.partitions {
        obj.insert("partition_column".into(), p.column.clone().into());
        obj.insert("partitions".into(), p.keys.clone().into());
    }
    if !left_out.is_empty() {
        obj.insert("not_compared".into(), left_out.into());
    }
    if !not_checked.is_empty() {
        let list = not_checked
            .iter()
            .map(|n| serde_json::json!({ "model": n.model, "reason": n.reason }))
            .collect::<Vec<_>>();
        obj.insert("not_checked".into(), list.into());
    }
    serde_json::Value::Object(obj)
}
