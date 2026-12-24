//! **Action workflows** (`action:`): a typed, versioned runbook that an agent
//! may propose and dagron runs safely ("dagron actions", a working name).
//!
//! ```yaml
//! name: k8s-scale
//! action:
//!   class: k8s.scale
//!   inputs:
//!     namespace: { type: string, pattern: "[a-z0-9-]{1,63}" }
//!     kind:      { type: enum, values: [Deployment, StatefulSet] }
//!     name:      { type: string, pattern: "[a-z0-9.-]{1,253}" }
//!     replicas:  { type: int, min: 0, max: 200 }
//!   target: "k8s:{{ namespace }}/{{ kind }}/{{ name }}"
//!   preconditions: [object_exists, not_paused, hpa_absent_or_within]
//!   blast_radius:
//!     scope: workload
//!     reversible: true
//!     data_loss: false
//!     limits: { max_delta_ratio: 0.5, min_replicas: 1 }
//!   verify: { timeout: 5m, checks: [rollout_complete, ready_replicas_eq_target] }
//!   rollback: restore_snapshot
//!   service_account: dagron-action-k8s-scale
//! ```
//!
//! An action workflow is never run as written: [`crate::dag::DagGraph`]
//! refuses it ([`refuse_as_run`]). It is compiled, mechanically, into two
//! ordinary workflows of tasks dagron already has, so the engine needs no
//! new kind of task:
//!
//! - the **plan** run ([`ActionWorkflow::compile_plan`]): `snapshot →
//!   preconditions → plan`. It reads the target, checks the preconditions,
//!   and does a server-side dry run, writing `plan/plan.json` and its sha256.
//!   Nothing it does writes to the target.
//! - the **apply** run ([`ActionWorkflow::compile_apply`]): `plan →
//!   [approve] → drift_check → apply → verify`, with `rollback` when apply or
//!   verify failed and `record` once everything else has ended. `plan` brings
//!   the plan run's `plan/plan.json` in and refuses it unless its sha256 is
//!   the digest the intent names; the gate, where the decision asks for one,
//!   is a `type: approval` that `binds` those bytes; `drift_check` reads the
//!   target again and refuses if it moved since the plan.
//!
//! Each task but the gate is one operation of the `kube-action` step
//! ([`STEP_NAME`], the `dagron-step-kube` binary), configured by its `with:`
//! ([`check_step_with`] is that contract). The step itself, and what reaches
//! the cluster, is not this module's: this module decides only what runs, in
//! what order, under which identity, and what each task is told.
//!
//! What is checked when the workflow is saved ([`ActionWorkflow::check`]):
//! the class's own fields (an input, a precondition, a check or a limit the
//! class does not take is refused, as is a key the block does not have), the
//! preconditions and limits the class is not safe without, the inputs' types
//! and bounds, the target key (that every value the inputs allow renders a
//! key within `concurrency_key`'s limit, and that no two objects render
//! one), the limits, the ServiceAccount's
//! shape (and that the operator allows it, where the caller knows the list),
//! that a class that needs a rollback has one, and that both compiled
//! workflows build.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::dag::{DagSpec, ParamRule, ParamType};

/// The step every compiled task (but the gate) runs: [`STEP_NAME`] with the
/// contract of `with:` this dagron writes pinned.
pub const STEP: &str = "kube-action@1";

/// The step's name in the catalogue ([`crate::steps`]).
pub const STEP_NAME: &str = "kube-action";

/// The operator's network allowlist each compiled task is held to
/// (`isolation.network: allow:dagron-action`): it must let a pod reach the
/// Kubernetes API server and dagron-api (its artifacts), and nothing else.
/// Its pod is seen held at the namespace's network sentinel, which the list
/// must leave out (the Kubernetes executor's `kube_sentinel`).
/// A task naming an allowlist the operator has not made is refused, so an
/// installation that has not made this one runs no action at all.
pub const NETWORK_ALLOWLIST: &str = "dagron-action";

/// The name of every compiled plan workflow.
pub const PLAN_DAG: &str = "action-plan";

/// The name of every compiled apply workflow. One name for every class, on
/// purpose: `max_active_runs` counts runs of one workflow name and
/// concurrency key, so one name with the target as the key is what holds a
/// target to one apply at a time whichever class asks.
pub const APPLY_DAG: &str = "action-apply";

/// The name of every compiled recovery workflow: what an intent's apply run
/// that ended without saying what it did is followed by (A4.3b).
pub const RECOVER_DAG: &str = "action-recover";

/// A run compiled from an action workflow, written out as YAML: what
/// [`ActionWorkflow::plan_run`] and [`ActionWorkflow::apply_run`] make, and
/// nothing else can (its field is private, and so is its one constructor).
/// The only ways to a graph of a reserved name
/// ([`DagGraph::from_compiled_yaml`] and `_with_params`) take one, so no
/// YAML a caller sends reaches them.
///
/// [`DagGraph::from_compiled_yaml`]: crate::dag::DagGraph::from_compiled_yaml
#[derive(Debug, Clone)]
pub struct CompiledRun {
    yaml: String,
}

impl CompiledRun {
    fn of(spec: &DagSpec) -> Result<CompiledRun> {
        Ok(CompiledRun { yaml: serde_yaml::to_string(spec)? })
    }

    /// The run's YAML: what is stored as its definition.
    pub fn yaml(&self) -> &str {
        &self.yaml
    }
}

/// How the plain-text body of a `409 action_run` begins: a person's (or the
/// engine API's caller's) rerun, retry, clear or redrive of a run compiled
/// from an action workflow, which is driven by its intent alone. Its code,
/// as clients are told to match it; dagron-api's run routes and the
/// engine's management API answer alike ([`action_run_refusal`]).
pub const ACTION_RUN_PREFIX: &str = "action_run:";

/// The `409 action_run` body for run `run_id`.
pub fn action_run_refusal(run_id: &str) -> String {
    format!(
        "{ACTION_RUN_PREFIX} run '{run_id}' is a run compiled from an action workflow: an \
         action run is driven by its intent"
    )
}

/// The `409 action_run` body for an approve or a reject of a gate of run
/// `run_id`, a run compiled from an action workflow that is no intent's
/// apply run (a plan run, which has no gate, or a run of no intent): an
/// action's gate is its apply run's, answered through its intent by the
/// approvers its decision named.
pub fn action_gate_refusal(run_id: &str) -> String {
    format!(
        "{ACTION_RUN_PREFIX} run '{run_id}' is a run compiled from an action workflow that is \
         no intent's apply run: an action's gate is its apply run's, answered through its intent"
    )
}

/// The `409 action_run` body the engine's management API gives an approve
/// or a reject of a gate of run `run_id`, a run compiled from an action
/// workflow: it has no caller to hold to the decision's approvers, so it
/// answers no action's gate; dagron-api's does.
pub fn engine_action_gate_refusal(run_id: &str) -> String {
    format!(
        "{ACTION_RUN_PREFIX} run '{run_id}' is a run compiled from an action workflow: an \
         action's gate is answered through its intent, by its decision's approvers, at \
         dagron-api's POST /api/runs/{{id}}/tasks/{{tid}}/approve (or reject), not here"
    )
}

/// The `409 action_run` body for a dead letter `id` whose payload is named
/// as a compiled action run, or `None` where it is not: such a run is made
/// by its intent alone, never redriven. What dagron-api's redrive and the
/// engine's both ask before they parse the payload (whose own check would
/// refuse the name too, saying less).
pub fn dead_letter_action_run_refusal(id: &str, payload: &str) -> Option<String> {
    let name = serde_yaml::from_str::<serde_yaml::Value>(payload)
        .ok()?
        .get("name")?
        .as_str()?
        .to_string();
    is_reserved(&name).then(|| {
        format!(
            "{ACTION_RUN_PREFIX} dead letter '{id}' holds a run compiled from an action \
             workflow ('{name}'): an action run is driven by its intent"
        )
    })
}

/// Whether `name` is one of the compiled runs' names ([`PLAN_DAG`],
/// [`APPLY_DAG`], [`RECOVER_DAG`]), trimmed and in any case: the one test every check of a
/// reserved name asks ([`refuse_reserved_name`], dagron-api's resubmit).
pub fn is_reserved(name: &str) -> bool {
    let n = name.trim();
    [PLAN_DAG, APPLY_DAG, RECOVER_DAG]
        .iter()
        .any(|r| n.eq_ignore_ascii_case(r))
}

/// Refuse [`PLAN_DAG`], [`APPLY_DAG`] and [`RECOVER_DAG`] as the name of a workflow that is
/// not compiled from an `action:` block. `max_active_runs` counts runs by
/// workflow name and key, so a workflow of that name could hold the compiled
/// runs' keys: a run of its own named `action-apply` with
/// `concurrency_key: k8s.cordon-drain` would hold every drain off. Asked
/// where a workflow is saved (dagron-api's validation, which git sync and
/// bundles share), where a graph is built from YAML ([`DagGraph::from_yaml`]
/// and its kin), and where every run is made, unless the graph was built as
/// a compiled one ([`DagGraph::from_compiled_yaml_with_params`]).
///
/// [`DagGraph::from_yaml`]: crate::dag::DagGraph::from_yaml
/// [`DagGraph::from_compiled_yaml_with_params`]: crate::dag::DagGraph::from_compiled_yaml_with_params
pub fn refuse_reserved_name(name: &str) -> Result<()> {
    if is_reserved(name) {
        bail!(
            "workflow name '{name}' is reserved for the runs dagron compiles from an action \
             workflow (`action:`): name it otherwise"
        );
    }
    Ok(())
}

/// The name no action workflow takes: the API's path segment for intents
/// (`/api/actions/intents/{id}`), beside an action's `/api/actions/{name}`.
pub const INTENTS_PATH: &str = "intents";

/// The other name no action workflow takes: the quarantine's path segment
/// (`/api/actions/quarantine`, A4.3b).
pub const QUARANTINE_PATH: &str = "quarantine";

/// Where the plan is, in the plan run and again in the apply run: the
/// artifact the approval binds.
pub const PLAN_ARTIFACT: &str = "plan/plan.json";

/// The name of the apply run's approval gate.
pub const GATE: &str = "approve";

/// The parameter each compiled run is given the intent's id in.
pub const INTENT_PARAM: &str = "intent_id";
/// The parameter the apply run is given the plan run's id in.
pub const PLAN_RUN_PARAM: &str = "plan_run";
/// The parameter the apply run is given the plan's sha256 in.
pub const PLAN_DIGEST_PARAM: &str = "plan_digest";

/// The parameter the recovery run is given the apply run's id in.
pub const APPLY_RUN_PARAM: &str = "apply_run";
/// The parameters a rollback intent's plan run is given the plan run, and
/// the plan's sha256, of the intent it rolls back in.
pub const ROLLS_BACK_RUN_PARAM: &str = "rolls_back_run";
pub const ROLLS_BACK_DIGEST_PARAM: &str = "rolls_back_digest";

/// Parameter names an action's inputs may not take: the compiled runs' own.
pub const RESERVED_INPUTS: &[&str] = &[
    INTENT_PARAM,
    PLAN_RUN_PARAM,
    PLAN_DIGEST_PARAM,
    APPLY_RUN_PARAM,
    ROLLS_BACK_RUN_PARAM,
    ROLLS_BACK_DIGEST_PARAM,
];

/// The wall clock of a task that reads or writes once (snapshot, a check, the
/// dry run, a patch, the record).
const STEP_TIMEOUT_SECS: u64 = 120;
/// What a task that waits on the cluster (verify, rollback, a drain) has
/// beyond the class's verify timeout.
const WAIT_MARGIN_SECS: u64 = 60;
/// The longest `verify.timeout`: checks are bounded, and an hour is past any
/// rollout a class should wait on.
const MAX_VERIFY_SECS: u64 = 3600;
/// The longest `with.timeout_secs` the step takes (its `MAX_TIMEOUT_SECS`).
const MAX_STEP_WAIT_SECS: u64 = 86_400;
/// The longest `approval.timeout`: a plan older than a day is not the
/// cluster any more.
const MAX_APPROVAL_SECS: u64 = 86_400;
/// `approval.timeout` when the block says none.
const DEFAULT_APPROVAL_TIMEOUT: &str = "15m";
/// The longest target key, rendered with the longest values its inputs'
/// rules allow: `concurrency_key`'s limit (`DagGraph` refuses a longer one).
const MAX_TARGET_BYTES: usize = 200;

/// Said of a workflow with both `action:` and `tasks:` at its top, which an
/// earlier dagron ran as its tasks, ignoring the key it did not know.
const BOTH_KEYS: &str = "has both `action:` and `tasks:` at its top. dagron before action \
     workflows ignored a top-level `action:` and ran the tasks; it is now an action workflow's \
     block, which is never run as written and has no `tasks:`. Remove `action:` (or rename it, \
     as a parameter) to keep running the tasks, or `tasks:` to make it an action workflow";

/// The keys an action workflow has at its top. Everything else a workflow
/// may say (`tasks:`, `parameters:`, `max_active_runs:` …) is what the
/// action block compiles into, so it is refused rather than mixed in.
const TOP_KEYS: &[&str] = &["name", "version", "tags", "team", "action"];

/// A class of action: what kind of change, on what kind of object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum Class {
    /// Rollout restart of a Deployment, StatefulSet or DaemonSet.
    #[serde(rename = "k8s.restart")]
    Restart,
    /// Set the replicas of a Deployment or StatefulSet.
    #[serde(rename = "k8s.scale")]
    Scale,
    /// Roll a Deployment back to a recorded revision.
    #[serde(rename = "k8s.rollback")]
    Rollback,
    /// Cordon a node and evict its pods, honouring PodDisruptionBudgets.
    #[serde(rename = "k8s.cordon-drain")]
    CordonDrain,
}

impl Class {
    /// Every class, as written.
    pub const ALL: &'static [Class] = &[
        Class::Restart,
        Class::Scale,
        Class::Rollback,
        Class::CordonDrain,
    ];

    /// As a workflow writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Restart => "k8s.restart",
            Class::Scale => "k8s.scale",
            Class::Rollback => "k8s.rollback",
            Class::CordonDrain => "k8s.cordon-drain",
        }
    }

    fn parse(s: &str) -> Option<Class> {
        Class::ALL.iter().copied().find(|c| c.as_str() == s)
    }

    fn def(self) -> &'static ClassDef {
        match self {
            Class::Restart => &RESTART,
            Class::Scale => &SCALE,
            Class::Rollback => &ROLLBACK,
            Class::CordonDrain => &CORDON_DRAIN,
        }
    }
}

/// How far an action's effect reaches, narrowest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    Workload,
    Namespace,
    Node,
    Cluster,
}

/// An input's type, as an action block writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InputType {
    String,
    Int,
    Bool,
    /// A string that is one of `values`.
    Enum,
}

/// A scalar as YAML writes it, for an input's `default`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Scalar {
    Bool(bool),
    Int(i64),
    Str(String),
}

impl std::fmt::Display for Scalar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Scalar::Bool(b) => write!(f, "{b}"),
            Scalar::Int(n) => write!(f, "{n}"),
            Scalar::Str(s) => f.write_str(s),
        }
    }
}

/// One typed input of an action (`action.inputs.<name>`). It becomes a
/// parameter of each compiled run, with the [`ParamRule`] that holds it, so
/// a value outside it is refused before any task exists.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InputSpec {
    #[serde(rename = "type")]
    pub kind: InputType,
    /// For `type: enum`: the values allowed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    /// For `type: string`: a regular expression the whole value must match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    /// For `type: int`: the smallest value allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<i64>,
    /// For `type: int`: the largest value allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    /// The value when the caller gives none. An input with no default is
    /// required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Scalar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl InputSpec {
    /// The rule a compiled run's `param_schema` holds this input to.
    ///
    /// `required` always: a compiled run's `parameters:` carry the default,
    /// so an input left out still has its value, and what `required` adds
    /// is that an empty one is refused. A `param_schema` rule lets an empty
    /// value by every other check ("not supplied"), which would put `""`
    /// where a task reads a number, a flag or a name.
    pub fn rule(&self) -> ParamRule {
        ParamRule {
            required: true,
            choices: self.values.clone(),
            pattern: self.pattern.clone(),
            description: self.description.clone(),
            kind: match self.kind {
                InputType::Int => Some(ParamType::Int),
                InputType::Bool => Some(ParamType::Bool),
                InputType::String | InputType::Enum => None,
            },
            min: self.min,
            max: self.max,
        }
    }

    fn validate(&self) -> std::result::Result<(), String> {
        let fields = |names: &[(&str, bool)]| -> std::result::Result<(), String> {
            match names.iter().find(|(_, set)| *set) {
                Some((field, _)) => Err(format!(
                    "sets `{field}`, which a `type: {}` does not take",
                    self.type_name()
                )),
                None => Ok(()),
            }
        };
        let (values, pattern, bounds) = (
            !self.values.is_empty(),
            self.pattern.is_some(),
            self.min.is_some() || self.max.is_some(),
        );
        match self.kind {
            InputType::Enum => {
                fields(&[("pattern", pattern), ("min/max", bounds)])?;
                if !values {
                    return Err("is `type: enum` with no `values`".to_string());
                }
            }
            InputType::String => {
                fields(&[("values", values), ("min/max", bounds)])?;
                // A string reaches the cluster as part of a name or a path:
                // what it may be is said, never left open.
                if !pattern {
                    return Err(
                        "is a string with no `pattern` (say what it may be, or use `type: enum`)"
                            .to_string(),
                    );
                }
            }
            InputType::Int => fields(&[("values", values), ("pattern", pattern)])?,
            InputType::Bool => fields(&[
                ("values", values),
                ("pattern", pattern),
                ("min/max", bounds),
            ])?,
        }
        let rule = self.rule();
        rule.validate()
            .map_err(|e| e.trim_start_matches(['.', ' ']).to_string())?;
        if let Some(d) = &self.default {
            if d.to_string().is_empty() {
                return Err(
                    "has an empty `default`; leave it out to make the input required".to_string(),
                );
            }
            rule.check(&d.to_string(), false)
                .map_err(|e| format!("default '{d}' {e}"))?;
        }
        Ok(())
    }

    fn type_name(&self) -> &'static str {
        match self.kind {
            InputType::String => "string",
            InputType::Int => "int",
            InputType::Bool => "bool",
            InputType::Enum => "enum",
        }
    }
}

/// `blast_radius.limits`: the numbers a plan may not pass without a human.
/// Which ones a class takes is the class's ([`ClassDef::limits`]); the
/// policy that compares them with a plan's computed numbers is not this
/// module's.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// The largest change of replicas, as a share of the current count
    /// (`0.5`: never more than ±50%).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delta_ratio: Option<f64>,
    /// The fewest replicas a plan may leave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_replicas: Option<u32>,
    /// The most replicas a plan may leave.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_replicas: Option<u32>,
    /// The most pods a plan may restart or evict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pods: Option<u32>,
}

impl Limits {
    fn set(&self) -> Vec<&'static str> {
        let mut set = Vec::new();
        if self.max_delta_ratio.is_some() {
            set.push("max_delta_ratio");
        }
        if self.min_replicas.is_some() {
            set.push("min_replicas");
        }
        if self.max_replicas.is_some() {
            set.push("max_replicas");
        }
        if self.max_pods.is_some() {
            set.push("max_pods");
        }
        set
    }
}

/// `blast_radius:`, as the author declares it. The plan computes the actual
/// numbers.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BlastRadius {
    pub scope: Scope,
    /// Whether the change can be undone. Said, not assumed.
    pub reversible: bool,
    /// Whether the change can lose data. Said, not assumed.
    pub data_loss: bool,
    #[serde(default)]
    pub limits: Limits,
}

/// `verify:`: the checks run after apply, and how long they may take.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VerifySpec {
    /// A duration (`5m`, `90s`), at most an hour.
    pub timeout: String,
    pub checks: Vec<String>,
}

/// What undoes an applied action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackStrategy {
    /// Put back what the plan's before-snapshot recorded, with a
    /// resourceVersion precondition: never delete what apply touched.
    RestoreSnapshot,
    /// Nothing to undo (a restart).
    None,
}

/// `approval:`: who decides an apply that needs a human, and how long they
/// have. Whether one is needed is the policy's decision for each plan.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalSpec {
    /// Identities (email) or `group:<name>`: who may answer the apply run's
    /// gate. Required, at least one (`ActionWorkflow::check` refuses an
    /// empty list): an action's gate is answered by these alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approvers: Vec<String>,
    /// A duration; when it passes, the gate rejects.
    #[serde(default = "default_approval_timeout")]
    pub timeout: String,
}

fn default_approval_timeout() -> String {
    DEFAULT_APPROVAL_TIMEOUT.to_string()
}

impl Default for ApprovalSpec {
    fn default() -> Self {
        ApprovalSpec {
            approvers: Vec::new(),
            timeout: default_approval_timeout(),
        }
    }
}

/// The `action:` block.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ActionSpec {
    pub class: Class,
    #[serde(default)]
    pub inputs: BTreeMap<String, InputSpec>,
    /// The target's key, from the inputs: `k8s:{{ namespace }}/{{ kind }}/{{ name }}`.
    /// The apply run's concurrency key, so one apply at a time holds it.
    pub target: String,
    #[serde(default)]
    pub preconditions: Vec<String>,
    pub blast_radius: BlastRadius,
    pub verify: VerifySpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackStrategy>,
    /// The ServiceAccount the tasks that read or change the cluster run as.
    pub service_account: String,
    #[serde(default)]
    pub approval: ApprovalSpec,
}

/// An action workflow: a name, the `action:` block and the few top-level
/// keys that mean the same here as on any workflow.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ActionWorkflow {
    pub name: String,
    /// Accepted and not read: the registry keeps every version
    /// (`workflow_versions`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    pub action: ActionSpec,
}

/// What one input of a class must be.
struct InputReq {
    name: &'static str,
    types: &'static [InputType],
    required: bool,
    /// For an enum: the values it may list.
    values: &'static [&'static str],
    /// Whether the target key must name it, where it is declared.
    in_target: bool,
}

/// A class's contract: the inputs it reads, the preconditions, checks and
/// limits it knows, the ones its safety rests on, and whether it needs a
/// rollback.
struct ClassDef {
    scope: Scope,
    inputs: &'static [InputReq],
    preconditions: &'static [&'static str],
    /// The preconditions a workflow of the class must list: what the class
    /// is not safe without, so `preconditions: []` is no way to drop them.
    required_preconditions: &'static [&'static str],
    checks: &'static [&'static str],
    limits: &'static [&'static str],
    /// The limits a workflow of the class must set: each entry is a set of
    /// which at least one must be (`[["max_pods"]]`: `max_pods`).
    required_limits: &'static [&'static [&'static str]],
    rollback_required: bool,
}

const NAMES: &[InputType] = &[InputType::String, InputType::Enum];

const CLUSTER: InputReq = InputReq {
    name: "cluster",
    types: NAMES,
    required: false,
    values: &[],
    in_target: true,
};
const NAMESPACE: InputReq = InputReq {
    name: "namespace",
    types: NAMES,
    required: true,
    values: &[],
    in_target: true,
};
const NAME: InputReq = InputReq {
    name: "name",
    types: NAMES,
    required: true,
    values: &[],
    in_target: true,
};

const RESTART: ClassDef = ClassDef {
    scope: Scope::Workload,
    inputs: &[
        CLUSTER,
        NAMESPACE,
        InputReq {
            name: "kind",
            types: &[InputType::Enum],
            required: true,
            values: &["Deployment", "StatefulSet", "DaemonSet"],
            in_target: true,
        },
        NAME,
    ],
    preconditions: &["object_exists", "not_paused", "pdb_headroom"],
    required_preconditions: &["object_exists"],
    checks: &["rollout_complete", "ready_replicas_eq_desired"],
    limits: &["max_pods"],
    required_limits: &[],
    rollback_required: false,
};

const SCALE: ClassDef = ClassDef {
    scope: Scope::Workload,
    inputs: &[
        CLUSTER,
        NAMESPACE,
        InputReq {
            name: "kind",
            types: &[InputType::Enum],
            required: true,
            values: &["Deployment", "StatefulSet"],
            in_target: true,
        },
        NAME,
        InputReq {
            name: "replicas",
            types: &[InputType::Int],
            required: true,
            values: &[],
            in_target: false,
        },
    ],
    preconditions: &["object_exists", "not_paused", "hpa_absent_or_within"],
    required_preconditions: &["object_exists"],
    checks: &["rollout_complete", "ready_replicas_eq_target"],
    limits: &["max_delta_ratio", "min_replicas", "max_replicas"],
    // A bound on the change itself, not only on the input's type.
    required_limits: &[&["max_delta_ratio", "min_replicas", "max_replicas"]],
    rollback_required: true,
};

const ROLLBACK: ClassDef = ClassDef {
    scope: Scope::Workload,
    inputs: &[
        CLUSTER,
        NAMESPACE,
        InputReq {
            name: "kind",
            types: &[InputType::Enum],
            required: false,
            values: &["Deployment"],
            in_target: true,
        },
        NAME,
        InputReq {
            name: "revision",
            types: &[InputType::Int],
            required: false,
            values: &[],
            in_target: false,
        },
    ],
    preconditions: &["object_exists", "not_paused", "revision_exists"],
    required_preconditions: &["object_exists", "revision_exists"],
    checks: &["rollout_complete", "on_target_revision"],
    limits: &["max_pods"],
    required_limits: &[],
    rollback_required: true,
};

const CORDON_DRAIN: ClassDef = ClassDef {
    scope: Scope::Node,
    inputs: &[
        CLUSTER,
        InputReq {
            name: "node",
            types: NAMES,
            required: true,
            values: &[],
            in_target: true,
        },
        // Whether to evict a pod with an `emptyDir` or a generic ephemeral
        // volume (`volumes[].ephemeral`, whose claim goes with the pod),
        // whose data is lost: the step refuses such a pod unless this is true.
        InputReq {
            name: "allow_local_storage",
            types: &[InputType::Bool],
            required: false,
            values: &[],
            in_target: false,
        },
    ],
    preconditions: &[
        "object_exists",
        "pdbs_allow_eviction",
        "not_last_ready_node",
    ],
    required_preconditions: &["pdbs_allow_eviction", "not_last_ready_node"],
    checks: &["node_unschedulable", "no_evictable_pods"],
    limits: &["max_pods"],
    required_limits: &[&["max_pods"]],
    rollback_required: true,
};

/// Whether `yaml` is an action workflow: a document whose top is a mapping
/// with an `action` key. With several documents (which no workflow is, and
/// which a run refuses anyway), whether any one of them has it.
///
/// The YAML is read as YAML, not as lines: a key may be indented with the
/// whole mapping, written in flow style, quoted, tagged, merged in (`<<`),
/// or follow a `%YAML` directive, a `---`, comments or blank lines. The one
/// shortcut is a text that cannot spell the key: no `action`, and no `\`
/// (a double-quoted key may escape a letter of it). Such a text, which is
/// nearly every workflow, is not parsed twice.
///
/// A text that can spell the key and does not read as YAML values (a
/// mapping with a key twice, say) is taken to declare it: what could not be
/// read cannot be shown not to be one, and [`refuse_as_run`] refuses it.
pub fn declares_action(yaml: &str) -> bool {
    !matches!(action_document(yaml), Ok(None))
}

/// The first document of `yaml` whose top has an `action` key. `Err` where
/// the text could spell the key and a document of it does not read as a
/// YAML value: "could not look" is not "not there".
///
/// The reader that builds a run ([`DagSpec`]) is more lenient than a
/// value: it ignores a key it does not know, and the duplicate keys inside
/// one, so `action: { class: a, class: b }` beside `tasks:` would build
/// from the tasks. A text this cannot read is therefore never passed on as
/// one without the key.
fn action_document(yaml: &str) -> Result<Option<serde_yaml::Value>> {
    let yaml = yaml.strip_prefix('\u{FEFF}').unwrap_or(yaml);
    if !yaml.contains("action") && !yaml.contains('\\') {
        return Ok(None);
    }
    Ok(documents(yaml)?.into_iter().find(|doc| {
        let mut doc = doc.clone();
        // `<<: { action: … }` is the key too, for a reader that merges.
        let _ = doc.apply_merge();
        doc.as_mapping()
            .is_some_and(|m| m.keys().any(is_action_key))
    }))
}

/// The documents of `yaml`, each as a YAML value. `Err` at the first that
/// does not read as one.
fn documents(yaml: &str) -> Result<Vec<serde_yaml::Value>> {
    serde_yaml::Deserializer::from_str(yaml)
        .enumerate()
        .map(|(i, doc)| {
            serde_yaml::Value::deserialize(doc).map_err(|e| {
                anyhow!(
                    "the workflow could not be read to tell whether it is an action workflow \
                     (`action:`), so it is refused rather than run as one that is not: \
                     document {} is not valid YAML: {e}",
                    i + 1
                )
            })
        })
        .collect()
}

/// `action`, as a key, also when it is tagged (`!!str action`).
fn is_action_key(key: &serde_yaml::Value) -> bool {
    match key {
        serde_yaml::Value::String(s) => s == "action",
        serde_yaml::Value::Tagged(t) => is_action_key(&t.value),
        _ => false,
    }
}

/// Refuse to make a run of an action workflow as written. It runs only as
/// its compiled plan and apply runs, for an intent; a run of its own would
/// pass by the plan, the policy and the gate. An engine that did not know
/// the key would ignore it, so the refusal is here, where every run is made.
pub fn refuse_as_run(yaml: &str) -> Result<()> {
    let Some(doc) = action_document(yaml)? else {
        return Ok(());
    };
    let name = doc.get("name").and_then(|n| n.as_str()).unwrap_or_default();
    if doc.get("tasks").is_some() {
        bail!("workflow '{name}' {BOTH_KEYS}");
    }
    bail!(
        "workflow '{name}' is an action workflow (`action:`): it is not run as written. \
         It runs only as an action, proposed, planned and applied, through the runs \
         dagron compiles from it"
    )
}

/// Read an action workflow. `Ok(None)` for a workflow that is not one.
pub fn parse(yaml: &str) -> Result<Option<ActionWorkflow>> {
    let yaml = yaml.strip_prefix('\u{FEFF}').unwrap_or(yaml);
    if action_document(yaml)?.is_none() {
        return Ok(None);
    }
    if documents(yaml)?.len() > 1 {
        bail!("an action workflow is one YAML document, and this text has several");
    }
    let doc: serde_yaml::Value = serde_yaml::from_str(yaml)?;
    if let Some(m) = doc.as_mapping() {
        if m.contains_key("tasks") {
            bail!("the workflow {BOTH_KEYS}");
        }
        for key in m.keys() {
            let key = key.as_str().unwrap_or("?");
            if !TOP_KEYS.contains(&key) {
                bail!(
                    "an action workflow is its `action:` block, which dagron compiles into the \
                     tasks it runs; `{key}:` is not one of its keys ({})",
                    TOP_KEYS.join(", ")
                );
            }
        }
    }
    // From the text, not the value, so an error says where it is.
    Ok(Some(serde_yaml::from_str(yaml)?))
}

/// Read an action workflow and [`ActionWorkflow::check`] it. `Ok(None)` for
/// a workflow that is not one, which is the caller's to check as before.
///
/// `allowed_service_accounts` is the operator's list
/// (`DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS`) where the caller has it; `None`
/// leaves that check to the executor, which makes it again at dispatch.
pub fn check_yaml(
    yaml: &str,
    allowed_service_accounts: Option<&[String]>,
) -> Result<Option<ActionWorkflow>> {
    match parse(yaml)? {
        Some(wf) => {
            wf.check(allowed_service_accounts)?;
            Ok(Some(wf))
        }
        None => Ok(None),
    }
}

/// The operator's ServiceAccount allowlist from the process environment
/// (`DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS`), when it is set there. A
/// service that sees it (an engine) can check an action's account when the
/// workflow is saved; one that does not leaves it to the executor.
pub fn allowed_service_accounts_from_env() -> Option<Vec<String>> {
    let raw = std::env::var("DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS").ok()?;
    Some(
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

/// `text` split at its `{{ name }}` placeholders: the names in order, and
/// the literal text around them (one more than the names: before the first,
/// between each two, after the last). An opened one that is never closed is
/// an error.
fn template_parts(text: &str) -> std::result::Result<(Vec<String>, Vec<&str>), String> {
    let mut names = Vec::new();
    let mut literals = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find("{{") {
        let Some(close) = rest[open..].find("}}") else {
            return Err(format!("opens a `{{{{` it never closes: '{text}'"));
        };
        literals.push(&rest[..open]);
        names.push(rest[open + 2..open + close].trim().to_string());
        rest = &rest[open + close + 2..];
    }
    literals.push(rest);
    Ok((names, literals))
}

/// The characters the target key puts between the inputs it names, and
/// which those inputs may therefore not hold.
const TARGET_DELIMITERS: &[char] = &['/', ':'];

/// What an input named in the target key can put there: the most bytes it
/// renders to (`None` where nothing bounds it), and whether it can hold a
/// [`TARGET_DELIMITERS`] character. Read from the input's rule, which the
/// compiled runs hold every value to before any task exists, so what holds
/// here holds for every run.
fn target_bound(input: &InputSpec) -> std::result::Result<(Option<usize>, bool), String> {
    Ok(match input.kind {
        InputType::Enum => (
            input.values.iter().map(String::len).max(),
            input.values.iter().any(|v| v.contains(TARGET_DELIMITERS)),
        ),
        // A canonical decimal (`ParamRule::check`): at most the longer of
        // its bounds, and an unbounded side as long as an i64 can be.
        InputType::Int => {
            let len = |n: Option<i64>| n.map_or(20, |n| n.to_string().len());
            (Some(len(input.min).max(len(input.max))), false)
        }
        InputType::Bool => (Some("false".len()), false),
        InputType::String => {
            let Some(p) = &input.pattern else {
                return Ok((None, true));
            };
            // As `ParamRule` compiles it, so the bound is the matcher's own.
            let hir = regex_syntax::parse(&format!(r"\A(?:{p})\z"))
                .map_err(|e| format!("pattern is not a valid regex: {e}"))?;
            let delimiters: Vec<u8> = TARGET_DELIMITERS.iter().map(|c| *c as u8).collect();
            (
                hir.properties().maximum_len(),
                may_match_any(&hir, &delimiters),
            )
        }
    })
}

/// Whether a match of `hir` can hold any of `bytes` (ASCII). Generous: a
/// class or a literal anywhere in the expression that has one counts, even
/// on a branch nothing reaches.
#[allow(unreachable_patterns)]
fn may_match_any(hir: &regex_syntax::hir::Hir, bytes: &[u8]) -> bool {
    use regex_syntax::hir::{Class, HirKind};
    match hir.kind() {
        HirKind::Empty | HirKind::Look(_) => false,
        HirKind::Literal(lit) => lit.0.iter().any(|b| bytes.contains(b)),
        HirKind::Class(Class::Unicode(c)) => c.ranges().iter().any(|r| {
            bytes
                .iter()
                .any(|&b| (r.start()..=r.end()).contains(&char::from(b)))
        }),
        HirKind::Class(Class::Bytes(c)) => c
            .ranges()
            .iter()
            .any(|r| bytes.iter().any(|b| (r.start()..=r.end()).contains(b))),
        HirKind::Repetition(r) => r.max != Some(0) && may_match_any(&r.sub, bytes),
        HirKind::Capture(c) => may_match_any(&c.sub, bytes),
        HirKind::Concat(hs) | HirKind::Alternation(hs) => {
            hs.iter().any(|h| may_match_any(h, bytes))
        }
        // What a later regex-syntax may add: assume it can.
        _ => true,
    }
}

/// Whether `name` can name a ServiceAccount: a DNS subdomain.
fn valid_service_account(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 253
        && name.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
}

fn valid_input_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && name.len() <= 63
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn once(field: &str, names: &[String], known: &[&str], class: Class) -> Result<()> {
    let mut seen = BTreeSet::new();
    for n in names {
        if !known.contains(&n.as_str()) {
            bail!(
                "action.{field}: {class} has no '{n}' (it knows: {})",
                known.join(", "),
                class = class.as_str()
            );
        }
        if !seen.insert(n.as_str()) {
            bail!("action.{field} lists '{n}' twice");
        }
    }
    Ok(())
}

impl ActionWorkflow {
    /// Everything that can be known about the workflow before an intent:
    /// see the module docs. `allowed_service_accounts` as in [`check_yaml`].
    pub fn check(&self, allowed_service_accounts: Option<&[String]>) -> Result<()> {
        self.validate(allowed_service_accounts)?;
        // The compiled workflows are ordinary ones: they are built as a run
        // would build them, so a workflow this dagron could not run is
        // refused now, not at the first intent.
        for (what, run) in [
            ("plan", self.plan_run()?),
            ("apply", self.apply_run(None)?),
            (
                "apply (with its gate)",
                self.apply_run(Some(&self.action.approval))?,
            ),
            ("recover", self.recover_run()?),
            ("rollback plan", self.plan_rollback_run()?),
        ] {
            crate::dag::DagGraph::from_compiled_yaml(&run)
                .with_context(|| format!("the compiled {what} workflow"))?;
        }
        Ok(())
    }

    /// The plan run, compiled ([`Self::compile_plan`]) and written out.
    pub fn plan_run(&self) -> Result<CompiledRun> {
        CompiledRun::of(&self.compile_plan()?)
    }

    /// The apply run, compiled ([`Self::compile_apply`]) and written out.
    pub fn apply_run(&self, gate: Option<&ApprovalSpec>) -> Result<CompiledRun> {
        CompiledRun::of(&self.compile_apply(gate)?)
    }

    /// The recovery run, compiled ([`Self::compile_recover`]) and written out.
    pub fn recover_run(&self) -> Result<CompiledRun> {
        CompiledRun::of(&self.compile_recover()?)
    }

    /// A rollback intent's plan run, compiled
    /// ([`Self::compile_plan_rollback`]) and written out.
    pub fn plan_rollback_run(&self) -> Result<CompiledRun> {
        CompiledRun::of(&self.compile_plan_rollback()?)
    }

    fn validate(&self, allowed_service_accounts: Option<&[String]>) -> Result<()> {
        let a = &self.action;
        let class = a.class;
        let def = class.def();
        let cls = class.as_str();
        if self.name.trim().is_empty() {
            bail!("an action workflow needs a `name`");
        }
        // An action is proposed at `/api/actions/{name}/propose`, beside
        // `/api/actions/intents/{id}`: one named so could not be proposed.
        if self.name.trim().eq_ignore_ascii_case(QUARANTINE_PATH) {
            bail!(
                "an action workflow may not be named '{QUARANTINE_PATH}': the API reads the \
                 quarantine at that path, where the action could not be proposed"
            );
        }
        if self.name.trim().eq_ignore_ascii_case(INTENTS_PATH) {
            bail!(
                "an action workflow may not be named '{INTENTS_PATH}': the API reads intents at \
                 that path, where the action could not be proposed"
            );
        }
        // What any workflow's top is held to (`DagGraph` does the same for
        // a workflow of tasks), said here rather than left to the compiled
        // runs, which carry these.
        for t in &self.tags {
            crate::dag::validate_tag(t).map_err(|e| anyhow!("invalid tag: {e}"))?;
        }
        if let Some(team) = &self.team {
            crate::dag::validate_tag(team)
                .map_err(|_| anyhow!("invalid team '{team}': 1-64 characters of [A-Za-z0-9_.-]"))?;
        }

        // Inputs: the class's, each of the type it reads, and no other.
        for (name, input) in &a.inputs {
            if !valid_input_name(name) {
                bail!("action.inputs.{name}: an input's name is [a-z][a-z0-9_]*, at most 63 characters");
            }
            if RESERVED_INPUTS.contains(&name.as_str()) {
                bail!("action.inputs.{name}: the name is the compiled runs' own");
            }
            let Some(req) = def.inputs.iter().find(|r| r.name == name) else {
                let takes: Vec<&str> = def.inputs.iter().map(|r| r.name).collect();
                bail!(
                    "action.inputs.{name}: {cls} takes no input '{name}' (it takes: {})",
                    takes.join(", ")
                );
            };
            if !req.types.contains(&input.kind) {
                bail!(
                    "action.inputs.{name} is `type: {}`, and {cls} reads it as {}",
                    input.type_name(),
                    type_list(req.types)
                );
            }
            input
                .validate()
                .map_err(|e| anyhow!("action.inputs.{name} {e}"))?;
            if !req.values.is_empty() {
                if let Some(v) = input
                    .values
                    .iter()
                    .find(|v| !req.values.contains(&v.as_str()))
                {
                    bail!("action.inputs.{name} lists '{v}', which {cls} does not act on (it takes: {})", req.values.join(", "));
                }
            }
            match name.as_str() {
                // The change agents most often get wrong by an order of
                // magnitude: bounded, both ways, in the type.
                "replicas" => {
                    if input.min.is_none_or(|m| m < 0) || input.max.is_none() {
                        bail!("action.inputs.replicas needs `min` (0 or more) and `max`");
                    }
                }
                // Optional (the class rolls back to the previous one), but
                // a value given is a revision, so the rule says so.
                "revision" if input.min.is_none_or(|m| m < 1) => {
                    bail!("action.inputs.revision needs `min: 1` or more: a revision is 1 or more");
                }
                _ => {}
            }
        }
        for req in def.inputs.iter().filter(|r| r.required) {
            if !a.inputs.contains_key(req.name) {
                bail!(
                    "action.inputs: {cls} needs an input '{}' ({})",
                    req.name,
                    type_list(req.types)
                );
            }
        }

        // The target key: the inputs that name the object, and nothing else.
        let target = a.target.trim();
        if target.is_empty() {
            bail!("action.target is empty: it is the key one apply at a time holds");
        }
        let (named, literals) =
            template_parts(&a.target).map_err(|e| anyhow!("action.target {e}"))?;
        for p in &named {
            if !a.inputs.contains_key(p) {
                bail!("action.target names '{{{{ {p} }}}}', which is not an input");
            }
            // Only what says which object: a key that also held what is
            // done to it (`replicas`) would give two applies on one object
            // two keys, and let them run at once.
            if !def.inputs.iter().any(|r| r.name == p && r.in_target) {
                let which: Vec<&str> = def
                    .inputs
                    .iter()
                    .filter(|r| r.in_target)
                    .map(|r| r.name)
                    .collect();
                bail!(
                    "action.target names '{{{{ {p} }}}}', which does not say which object {cls} acts \
                     on: the key holds one object for one apply at a time, and may name only {}",
                    which.join(", ")
                );
            }
        }
        // Every input that says which object is in the key, before the key's
        // parts are measured: a key of none (`target: k8s`) would hold every
        // object of the workflow under one lock, or, with an input left out,
        // two objects under one key.
        for req in def
            .inputs
            .iter()
            .filter(|r| r.in_target && a.inputs.contains_key(r.name))
        {
            if !named.iter().any(|p| p == req.name) {
                bail!(
                    "action.target must name '{{{{ {} }}}}': it is part of what the action acts on, \
                     and two intents on one object must hold one key",
                    req.name
                );
            }
        }
        if named.is_empty() {
            bail!("action.target names no input: it is the key of the one object an apply acts on");
        }
        // The key as a run renders it: one object, one key. Each input it
        // names is kept from the characters between them, and two inputs
        // always have one between them, so two objects never render one
        // key. And it fits `concurrency_key` for every value the inputs'
        // rules allow, so a run is never refused for its key's length.
        // `named` is not empty, so `literals` has two or more.
        if let Some(between) = literals[1..literals.len() - 1]
            .iter()
            .find(|l| !l.contains(TARGET_DELIMITERS))
        {
            bail!(
                "action.target must put '/' or ':' between two inputs (it has '{between}'), \
                 or two objects could render one key"
            );
        }
        let mut most: usize = literals.iter().map(|l| l.len()).sum();
        let mut parts = Vec::new();
        for p in &named {
            let (len, delimiter) =
                target_bound(&a.inputs[p]).map_err(|e| anyhow!("action.inputs.{p}: {e}"))?;
            if delimiter {
                bail!(
                    "action.inputs.{p} can hold '/' or ':', which action.target puts between \
                     its parts, so two objects could render one key: its pattern or values \
                     must leave them out"
                );
            }
            let Some(len) = len else {
                bail!(
                    "action.inputs.{p} has no longest value (its pattern repeats without a \
                     bound, as `+` or `*` do), and action.target names it: bound it (`{{1,63}}`), \
                     as the key is at most {MAX_TARGET_BYTES} bytes"
                );
            };
            most += len;
            parts.push(format!("{p} {len}"));
        }
        if most > MAX_TARGET_BYTES {
            bail!(
                "action.target can render to {most} bytes, and the key is at most \
                 {MAX_TARGET_BYTES} (`concurrency_key`'s limit): narrow the inputs it names \
                 (at most: {})",
                parts.join(", ")
            );
        }

        once("preconditions", &a.preconditions, def.preconditions, class)?;
        let missing: Vec<&str> = def
            .required_preconditions
            .iter()
            .copied()
            .filter(|p| !a.preconditions.iter().any(|q| q == p))
            .collect();
        if !missing.is_empty() {
            bail!(
                "action.preconditions must list {}: {cls} is not safe to run without {}",
                missing.join(", "),
                if missing.len() == 1 { "it" } else { "them" }
            );
        }

        // The blast radius: declared no narrower than the class acts, and
        // only limits the class has numbers for.
        let br = &a.blast_radius;
        if br.scope < def.scope {
            bail!(
                "action.blast_radius.scope is {:?}, narrower than what {cls} acts on ({:?})",
                br.scope,
                def.scope
            );
        }
        for l in br.limits.set() {
            if !def.limits.contains(&l) {
                bail!(
                    "action.blast_radius.limits.{l} does not apply to {cls} (it takes: {})",
                    def.limits.join(", ")
                );
            }
        }
        if let Some(r) = br.limits.max_delta_ratio {
            if !r.is_finite() || r <= 0.0 {
                bail!("action.blast_radius.limits.max_delta_ratio is {r}: a share above 0 (0.5 is ±50%)");
            }
        }
        if let (Some(lo), Some(hi)) = (br.limits.min_replicas, br.limits.max_replicas) {
            if lo > hi {
                bail!("action.blast_radius.limits: min_replicas {lo} is above max_replicas {hi}");
            }
        }
        if br.limits.max_pods == Some(0) {
            bail!("action.blast_radius.limits.max_pods is 0: no plan could pass it");
        }
        // A limit on what an input sets, against the values the input allows:
        // a limit no allowed value meets is a workflow no run can pass. The
        // replica limits are the only ones bound to an input (`replicas`);
        // `max_delta_ratio` and `max_pods` bound what the plan computes from
        // the cluster, which no input says.
        if let Some(replicas) = a.inputs.get("replicas") {
            if let (Some(lo), Some(max)) = (br.limits.min_replicas, replicas.max) {
                if i64::from(lo) > max {
                    bail!(
                        "action.blast_radius.limits.min_replicas {lo} is above action.inputs.replicas' \
                         max {max}: no value the input allows could pass it"
                    );
                }
            }
            if let (Some(hi), Some(min)) = (br.limits.max_replicas, replicas.min) {
                if i64::from(hi) < min {
                    bail!(
                        "action.blast_radius.limits.max_replicas {hi} is below action.inputs.replicas' \
                         min {min}: no value the input allows could pass it"
                    );
                }
            }
        }
        let set = br.limits.set();
        for any_of in def.required_limits {
            if !any_of.iter().any(|l| set.contains(l)) {
                bail!(
                    "action.blast_radius.limits must set {}: a plan of {cls} is bounded by it",
                    match any_of {
                        [one] => (*one).to_string(),
                        many => format!("one of {}", many.join(", ")),
                    }
                );
            }
        }

        // Verify: bounded, and only checks the class runs.
        let secs = crate::dag::parse_duration_secs(&a.verify.timeout)
            .map_err(|e| anyhow!("action.verify.timeout: {e}"))?;
        if secs > MAX_VERIFY_SECS {
            bail!("action.verify.timeout is {secs}s; checks are bounded at {MAX_VERIFY_SECS}s");
        }
        if class == Class::CordonDrain {
            // The drain's own wait, inside its task's, with room to end.
            drain_secs(apply_task_secs(class, secs))?;
        }
        if a.verify.checks.is_empty() {
            bail!("action.verify.checks is empty: a change that is not checked is not known to have worked (it takes: {})", def.checks.join(", "));
        }
        once("verify.checks", &a.verify.checks, def.checks, class)?;

        // Rollback.
        match a.rollback {
            Some(RollbackStrategy::RestoreSnapshot) => {}
            Some(RollbackStrategy::None) | None if def.rollback_required => {
                bail!("action.rollback: {cls} needs `rollback: restore_snapshot`");
            }
            Some(RollbackStrategy::None) | None if br.reversible => {
                bail!("action.blast_radius.reversible is true, and action.rollback says nothing undoes it");
            }
            _ => {}
        }
        // An input that lets a drain evict a pod with an emptyDir or a
        // generic ephemeral volume, whose data is lost, makes a blast radius
        // that says no data is lost untrue.
        if a.inputs.contains_key("allow_local_storage") && !br.data_loss {
            bail!(
                "action.inputs.allow_local_storage lets a drain lose a pod's emptyDir or \
                 ephemeral-volume data, and \
                 action.blast_radius.data_loss is false: set it true, or leave the input out"
            );
        }

        // The identity the cluster sees.
        let sa = &a.service_account;
        if !valid_service_account(sa) {
            bail!("action.service_account '{sa}' is not a ServiceAccount's name (a DNS subdomain)");
        }
        if sa == "default" {
            bail!("action.service_account: name one made for this class, with its verbs only, not `default`");
        }
        if let Some(allowed) = allowed_service_accounts {
            if !allowed.iter().any(|s| s == sa) {
                bail!(
                    "action.service_account '{sa}' is not in DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS, \
                     so its tasks would be refused at dispatch"
                );
            }
        }

        // The approval it would ask for.
        approval_secs(&a.approval)?;
        // An apply run's gate is answered by the approvers its decision
        // names, and by no one where it names none: an action that asks a
        // human names who, or its gate could only time out.
        if a.approval.approvers.is_empty() {
            bail!(
                "action.approval.approvers is empty: name who may approve the plan (an email, \
                 or group:<name>); an action's gate is answered by its approvers alone"
            );
        }
        if a.approval.approvers.len() > crate::dag::APPROVERS_MAX {
            bail!(
                "action.approval.approvers lists more than {}",
                crate::dag::APPROVERS_MAX
            );
        }
        for entry in &a.approval.approvers {
            crate::dag::validate_approver(entry)
                .map_err(|e| anyhow!("action.approval.approvers: {e}"))?;
        }
        Ok(())
    }

    /// The inputs as a JSON Schema object, for a client that builds a call
    /// from them (an MCP tool's `inputSchema`).
    pub fn input_schema(&self) -> Value {
        let properties: Map<String, Value> = self
            .action
            .inputs
            .iter()
            .map(|(n, i)| (n.clone(), i.rule().json_schema()))
            .collect();
        let required: Vec<&String> = self
            .action
            .inputs
            .iter()
            .filter(|(_, i)| i.default.is_none())
            .map(|(n, _)| n)
            .collect();
        json!({ "type": "object", "properties": properties, "required": required, "additionalProperties": false })
    }

    /// The values an intent's runs are made with, from what a caller gave
    /// (`given`, an object of input name to value, as [`Self::input_schema`]
    /// describes it): every input, a given value or its default, as the text
    /// a compiled run's parameter holds, each held to its rule. Refused,
    /// naming the input, where a name is not an input (or is a compiled
    /// run's own), an input with no default is not given, or a value is not
    /// one its type and rule allow.
    ///
    /// A value is taken as JSON writes it: a string for any input, an
    /// integer for an `int`, `true`/`false` for a `bool`; a string is then
    /// held to the rule as a run holds it (an `int` written canonically). No
    /// other JSON (a fraction, `null`, a list, an object) is a value: it is
    /// refused rather than turned into text.
    pub fn resolve_inputs(
        &self,
        given: &Map<String, Value>,
    ) -> std::result::Result<BTreeMap<String, String>, InputRefused> {
        for name in given.keys() {
            if RESERVED_INPUTS.contains(&name.as_str()) {
                return Err(InputRefused::new(
                    name,
                    InputRefusal::Reserved,
                    "is a name dagron gives its compiled runs, and no caller sets",
                ));
            }
            if !self.action.inputs.contains_key(name) {
                let takes: Vec<&str> = self.action.inputs.keys().map(String::as_str).collect();
                return Err(InputRefused::new(
                    name,
                    InputRefusal::Unknown,
                    &format!(
                        "is not an input of this action (it takes: {})",
                        takes.join(", ")
                    ),
                ));
            }
        }
        let mut out = BTreeMap::new();
        for (name, input) in &self.action.inputs {
            let text = match given.get(name) {
                Some(value) => scalar_text(input.kind, value).ok_or_else(|| {
                    InputRefused::new(
                        name,
                        InputRefusal::Invalid,
                        &format!("must be {}, as JSON", json_type(input.kind)),
                    )
                })?,
                None => match &input.default {
                    Some(d) => d.to_string(),
                    None => {
                        return Err(InputRefused::new(
                            name,
                            InputRefusal::Missing,
                            "is required: the input has no default",
                        ))
                    }
                },
            };
            input
                .rule()
                .check(&text, true)
                .map_err(|why| InputRefused::new(name, InputRefusal::Invalid, &why))?;
            out.insert(name.clone(), text);
        }
        Ok(out)
    }

    /// The inputs `action.target` names, in order (none where it does not
    /// read, which the check refuses at save).
    pub fn target_inputs(&self) -> Vec<String> {
        template_parts(&self.action.target)
            .map(|(names, _)| names)
            .unwrap_or_default()
    }

    /// The target key for `inputs` (as [`Self::resolve_inputs`] gives them):
    /// `action.target` with each `{{ input }}` put in. What the apply run's
    /// concurrency key is for the same values. An input it names that has no
    /// value is an error, never an empty part.
    pub fn render_target(&self, inputs: &BTreeMap<String, String>) -> Result<String> {
        let (names, literals) =
            template_parts(&self.action.target).map_err(|e| anyhow!("action.target {e}"))?;
        let mut out = String::from(literals[0]);
        for (name, literal) in names.iter().zip(&literals[1..]) {
            let value = inputs
                .get(name)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| anyhow!("action.target names '{name}', which has no value"))?;
            out.push_str(value);
            out.push_str(literal);
        }
        Ok(out)
    }

    /// The plan run: `snapshot → preconditions → plan`. Read-only on the
    /// target. Its parameters are the inputs and [`INTENT_PARAM`].
    pub fn compile_plan(&self) -> Result<DagSpec> {
        let mut spec = self.base(PLAN_DAG, &[])?;
        let tasks = vec![
            self.task(
                "snapshot",
                "snapshot",
                &[],
                json!({ "inputs": self.inputs_with() }),
                true,
                STEP_TIMEOUT_SECS,
            ),
            self.task(
                "preconditions",
                "check",
                &["snapshot"],
                json!({ "inputs": self.inputs_with(), "preconditions": self.action.preconditions }),
                true,
                STEP_TIMEOUT_SECS,
            ),
            self.task(
                "plan",
                "plan",
                &["preconditions"],
                json!({ "inputs": self.inputs_with(), "blast_radius": self.action.blast_radius }),
                true,
                STEP_TIMEOUT_SECS,
            ),
        ];
        spec["run_timeout_secs"] = json!(4 * STEP_TIMEOUT_SECS + WAIT_MARGIN_SECS);
        spec["tasks"] = Value::Array(tasks);
        Ok(serde_json::from_value(spec)?)
    }

    /// The apply run. `gate` is the approval the decision asks for (normally
    /// the block's own [`ActionSpec::approval`], or a narrower set of
    /// approvers); `None` is a plan the policy allows without a human, and
    /// the run has no gate.
    ///
    /// `plan → [approve] → drift_check → apply → verify`; `rollback` when
    /// apply or verify failed (not when nothing was applied: a refused gate
    /// or a drifted target starts none); `record` once every other task has
    /// ended.
    ///
    /// How the engine makes that so ([`crate::models::trigger_rule_ready`]):
    /// `rollback` is on `[apply, verify]` with `trigger_rule: one_failed`,
    /// which runs it where one of them failed or was cancelled. A task whose
    /// dependency did not succeed is skipped, never failed, and a skip is no
    /// failure: where the plan load fails, the gate rejects (or times out)
    /// or the drift check refuses, `apply` and `verify` are both skipped and
    /// so is `rollback`. A failed (or cancelled) `apply` skips `verify` and
    /// starts `rollback`; a failed `verify` after an applied change starts
    /// it too. `db::sqlite`'s `an_action_rolls_back_only_what_was_applied`
    /// runs the compiled run through the scheduler for each of these. Parameters: the inputs, [`INTENT_PARAM`], [`PLAN_RUN_PARAM`]
    /// and [`PLAN_DIGEST_PARAM`]. One apply per target (one drain in all, for
    /// a drain, which judges the pool of other nodes) at a time:
    /// `max_active_runs: 1` under the target as `concurrency_key`, and a
    /// second is refused, not queued behind it.
    pub fn compile_apply(&self, gate: Option<&ApprovalSpec>) -> Result<DagSpec> {
        let a = &self.action;
        let verify_secs = crate::dag::parse_duration_secs(&a.verify.timeout)?;
        let wait_secs = verify_secs + WAIT_MARGIN_SECS;
        // Verify waits its own `timeout_secs` once its step runs; its task's
        // clock also counts the pod's start, as a drain's does.
        let verify_task_secs = verify_secs + WAIT_MARGIN_SECS + POD_START_SECS;
        let apply_secs = apply_task_secs(a.class, verify_secs);
        let digest = format!("{{{{ {PLAN_DIGEST_PARAM} }}}}");
        let plan_ref = json!({ "run": format!("{{{{ {PLAN_RUN_PARAM} }}}}"), "digest": digest });
        let rules = [
            (
                PLAN_RUN_PARAM,
                rule(
                    "[A-Za-z0-9-]{1,64}",
                    "The plan run whose plan/plan.json this applies",
                ),
            ),
            (
                PLAN_DIGEST_PARAM,
                rule(
                    "[0-9a-f]{64}",
                    "The sha256 of the plan, as the intent recorded it",
                ),
            ),
        ];
        let mut spec = self.base(APPLY_DAG, &rules)?;
        let mut tasks = vec![self.task(
            "plan",
            "load-plan",
            &[],
            json!({ "plan": plan_ref }),
            false,
            STEP_TIMEOUT_SECS,
        )];
        let mut run_secs = 3 * STEP_TIMEOUT_SECS
            + apply_secs
            + verify_task_secs
            + wait_secs
            + 5 * WAIT_MARGIN_SECS;
        let mut drift = json!({ "inputs": self.inputs_with() });
        let after_plan = match gate {
            Some(g) => {
                let secs = approval_secs(g)?;
                run_secs += secs;
                tasks.push(json!({
                    "name": GATE,
                    "type": "approval",
                    "depends_on": ["plan"],
                    "approval_message": format!(
                        "{} on {}: apply the plan below? Its sha256 is {digest}.",
                        a.class.as_str(),
                        a.target
                    ),
                    "approval_show": [PLAN_ARTIFACT],
                    "binds": [PLAN_ARTIFACT],
                    "approvers": g.approvers,
                    "not_triggerer": true,
                    "approval_timeout_secs": secs,
                    "approval_on_timeout": "reject",
                }));
                drift["approval"] = json!(GATE);
                GATE
            }
            None => "plan",
        };
        tasks.push(self.task(
            "drift_check",
            "drift-check",
            &[after_plan],
            drift,
            true,
            STEP_TIMEOUT_SECS,
        ));
        // A drain waits on evictions: it is told how long it has, so that it
        // ends partial and says so (`apply/touched.json`) before its task's
        // timeout ends it.
        // Apply holds the plan's bytes to the intent's digest, and to the
        // gate's approval, itself, as drift_check did.
        let mut apply = json!({ "inputs": self.inputs_with(), "plan": plan_ref });
        if gate.is_some() {
            apply["approval"] = json!(GATE);
        }
        if a.class == Class::CordonDrain {
            apply["timeout_secs"] = json!(drain_secs(apply_secs)?);
        }
        tasks.push(self.task("apply", "apply", &["drift_check"], apply, true, apply_secs));
        tasks.push(self.task(
            "verify",
            "verify",
            &["apply"],
            json!({ "inputs": self.inputs_with(), "checks": a.verify.checks, "timeout_secs": verify_secs }),
            true,
            verify_task_secs,
        ));
        if a.rollback == Some(RollbackStrategy::RestoreSnapshot) {
            let mut rollback = self.task(
                "rollback",
                "rollback",
                &["apply", "verify"],
                json!({ "inputs": self.inputs_with(), "rollback": "restore_snapshot" }),
                true,
                wait_secs,
            );
            rollback["trigger_rule"] = json!("one_failed");
            tasks.push(rollback);
        }
        let mut record = json!({ "workflow": self.name, "plan": plan_ref });
        if gate.is_some() {
            record["approval"] = json!(GATE);
        }
        let mut record = self.task("record", "record", &[], record, false, STEP_TIMEOUT_SECS);
        record["hook"] = json!("on_exit");
        tasks.push(record);

        spec["max_active_runs"] = json!(1);
        // A drain is judged against the pool of other ready nodes, which
        // another drain could be emptying: one drain at a time, whatever the
        // node. The engine counts `max_active_runs` by workflow name and key
        // (`runs_in_flight`), and every compiled apply workflow is named
        // [`APPLY_DAG`], so this key holds every action workflow's drains to
        // one at a time in this dagron, not one workflow's. Apply also
        // re-checks the pool. The name is reserved ([`refuse_reserved_name`]):
        // no workflow but a compiled one is saved, built from YAML or run
        // under it, so no other run can hold this key.
        spec["concurrency_key"] = if a.class == Class::CordonDrain {
            json!(a.class.as_str())
        } else {
            json!(a.target)
        };
        spec["when_full"] = json!("refuse");
        spec["run_timeout_secs"] = json!(run_secs);
        spec["tasks"] = Value::Array(tasks);
        Ok(serde_json::from_value(spec)?)
    }

    /// The recovery run (A4.3b): `plan` (`load-plan`, the intent's plan,
    /// held to its digest) → `recover`, under the class's ServiceAccount,
    /// which reads the apply run's write logs ([`APPLY_RUN_PARAM`]) through
    /// dagron-api's cross-run route, judges the target by them and the
    /// cluster, runs the verify checks where the target is as the plan's
    /// after, restores the before-snapshot where the action has
    /// `rollback: restore_snapshot`, and writes `recover/verdict.json`.
    /// Made by the intent path alone, marked as the intent's, and driven by
    /// it, refused rather than queued. Its concurrency key is not the apply
    /// run's, so no run slot keeps the two apart: one open intent a target,
    /// and no recovery run while the apply run's stop is not confirmed, are
    /// what keep them one after the other.
    pub fn compile_recover(&self) -> Result<DagSpec> {
        let a = &self.action;
        let verify_secs = crate::dag::parse_duration_secs(&a.verify.timeout)?;
        let recover_secs = verify_secs + WAIT_MARGIN_SECS + POD_START_SECS;
        let digest = format!("{{{{ {PLAN_DIGEST_PARAM} }}}}");
        let plan_ref = json!({ "run": format!("{{{{ {PLAN_RUN_PARAM} }}}}"), "digest": digest });
        let rules = [
            (
                PLAN_RUN_PARAM,
                rule(
                    "[A-Za-z0-9-]{1,64}",
                    "The plan run whose plan/plan.json the apply run applied",
                ),
            ),
            (
                PLAN_DIGEST_PARAM,
                rule(
                    "[0-9a-f]{64}",
                    "The sha256 of the plan, as the intent recorded it",
                ),
            ),
            (
                APPLY_RUN_PARAM,
                rule(
                    "[A-Za-z0-9-]{1,64}",
                    "The apply run whose write logs the recovery reads",
                ),
            ),
        ];
        let mut spec = self.base(RECOVER_DAG, &rules)?;
        let mut recover = json!({
            "inputs": self.inputs_with(),
            "plan": plan_ref,
            "apply_run": format!("{{{{ {APPLY_RUN_PARAM} }}}}"),
            "checks": a.verify.checks,
            "timeout_secs": verify_secs,
        });
        if a.rollback == Some(RollbackStrategy::RestoreSnapshot) {
            recover["rollback"] = json!("restore_snapshot");
        }
        let tasks = vec![
            self.task(
                "plan",
                "load-plan",
                &[],
                json!({ "plan": plan_ref }),
                false,
                STEP_TIMEOUT_SECS,
            ),
            self.task("recover", "recover", &["plan"], recover, true, recover_secs),
        ];
        spec["max_active_runs"] = json!(1);
        spec["concurrency_key"] = if a.class == Class::CordonDrain {
            json!(a.class.as_str())
        } else {
            json!(a.target)
        };
        spec["when_full"] = json!("refuse");
        spec["run_timeout_secs"] = json!(STEP_TIMEOUT_SECS + recover_secs + 2 * WAIT_MARGIN_SECS);
        spec["tasks"] = Value::Array(tasks);
        Ok(serde_json::from_value(spec)?)
    }

    /// A rollback intent's plan run (A4.3b): `snapshot → preconditions →
    /// plan`, the plan task's op `plan-rollback`, which reads the plan of the
    /// intent rolled back ([`ROLLS_BACK_RUN_PARAM`], held to
    /// [`ROLLS_BACK_DIGEST_PARAM`]) and plans the target, as it is now, back
    /// to that plan's before. Its preconditions are the action's that do
    /// not judge the inputs' own change (`object_exists`, `not_paused`):
    /// the change planned is back to the before, not the inputs'.
    pub fn compile_plan_rollback(&self) -> Result<DagSpec> {
        let rules = [
            (
                ROLLS_BACK_RUN_PARAM,
                rule(
                    "[A-Za-z0-9-]{1,64}",
                    "The plan run of the intent this one rolls back",
                ),
            ),
            (
                ROLLS_BACK_DIGEST_PARAM,
                rule(
                    "[0-9a-f]{64}",
                    "The sha256 of the plan rolled back, as its intent recorded it",
                ),
            ),
        ];
        let mut spec = self.base(PLAN_DAG, &rules)?;
        let preconditions: Vec<&String> = self
            .action
            .preconditions
            .iter()
            .filter(|p| matches!(p.as_str(), "object_exists" | "not_paused"))
            .collect();
        let rolls_back = json!({
            "run": format!("{{{{ {ROLLS_BACK_RUN_PARAM} }}}}"),
            "digest": format!("{{{{ {ROLLS_BACK_DIGEST_PARAM} }}}}"),
        });
        let tasks = vec![
            self.task(
                "snapshot",
                "snapshot",
                &[],
                json!({ "inputs": self.inputs_with() }),
                true,
                STEP_TIMEOUT_SECS,
            ),
            self.task(
                "preconditions",
                "check",
                &["snapshot"],
                json!({ "inputs": self.inputs_with(), "preconditions": preconditions }),
                true,
                STEP_TIMEOUT_SECS,
            ),
            self.task(
                "plan",
                "plan-rollback",
                &["preconditions"],
                json!({
                    "inputs": self.inputs_with(),
                    "blast_radius": self.action.blast_radius,
                    "rolls_back": rolls_back,
                }),
                true,
                STEP_TIMEOUT_SECS,
            ),
        ];
        spec["run_timeout_secs"] = json!(4 * STEP_TIMEOUT_SECS + WAIT_MARGIN_SECS);
        spec["tasks"] = Value::Array(tasks);
        Ok(serde_json::from_value(spec)?)
    }

    /// What both compiled workflows start from: their name, tags, team, and
    /// the parameters with the rules that hold them.
    fn base(&self, name: &str, extra: &[(&str, ParamRule)]) -> Result<Value> {
        let mut parameters = Map::new();
        let mut schema = Map::new();
        for (n, input) in &self.action.inputs {
            parameters.insert(
                n.clone(),
                json!(input
                    .default
                    .as_ref()
                    .map(|d| d.to_string())
                    .unwrap_or_default()),
            );
            schema.insert(n.clone(), serde_json::to_value(input.rule())?);
        }
        let intent = rule(
            "[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}",
            "The intent this run is for",
        );
        for (n, r) in
            std::iter::once((INTENT_PARAM, &intent)).chain(extra.iter().map(|(n, r)| (*n, r)))
        {
            parameters.insert(n.to_string(), json!(""));
            schema.insert(n.to_string(), serde_json::to_value(r)?);
        }
        let mut tags = vec!["action".to_string(), self.action.class.as_str().to_string()];
        for t in &self.tags {
            if !tags.contains(t) {
                tags.push(t.clone());
            }
        }
        let mut spec =
            json!({ "name": name, "tags": tags, "parameters": parameters, "param_schema": schema });
        if let Some(team) = &self.team {
            spec["team"] = json!(team);
        }
        Ok(spec)
    }

    /// `{ input: "{{ input }}" }` for every input: what each task is told.
    fn inputs_with(&self) -> Value {
        let m: Map<String, Value> = self
            .action
            .inputs
            .keys()
            .map(|n| (n.clone(), json!(format!("{{{{ {n} }}}}"))))
            .collect();
        Value::Object(m)
    }

    /// One task of the step: `op` with `extra` beside what every operation
    /// is told. `cluster` gives it the class's ServiceAccount; a task that
    /// talks only to dagron-api (loading the plan, the record) runs without.
    fn task(
        &self,
        name: &str,
        op: &str,
        deps: &[&str],
        extra: Value,
        cluster: bool,
        timeout: u64,
    ) -> Value {
        let a = &self.action;
        let mut with = json!({
            "op": op,
            "class": a.class.as_str(),
            "target": a.target,
            "intent": format!("{{{{ {INTENT_PARAM} }}}}"),
        });
        if let (Some(w), Value::Object(extra)) = (with.as_object_mut(), extra) {
            w.extend(extra);
        }
        let mut t = json!({
            "name": name,
            "step": STEP,
            "with": with,
            "depends_on": deps,
            "timeout_secs": timeout,
            "artifact_api": true,
            "isolation": { "network": format!("allow:{NETWORK_ALLOWLIST}") },
        });
        if cluster {
            t["service_account"] = json!(a.service_account);
        }
        t
    }
}

fn rule(pattern: &str, description: &str) -> ParamRule {
    ParamRule {
        required: true,
        pattern: Some(pattern.to_string()),
        description: Some(description.to_string()),
        ..ParamRule::default()
    }
}

/// The apply task's wall clock: a drain waits on evictions as long as a
/// verify waits on checks, with its margin (`drain_secs`); any other class
/// writes once.
fn apply_task_secs(class: Class, verify_secs: u64) -> u64 {
    if class == Class::CordonDrain {
        verify_secs + WAIT_MARGIN_SECS + POD_START_SECS
    } else {
        STEP_TIMEOUT_SECS
    }
}

/// What a task's clock spends before its step runs: the pod scheduled, its
/// image pulled, the container started. The engine's timeout runs from
/// the task's dispatch, and the step is told no deadline of the engine's,
/// so a drain cannot see this spent: its margin holds it.
const POD_START_SECS: u64 = 120;

/// How long a drain whose task has `apply_secs` may wait on evictions: the
/// task's own deadline less a margin, a tenth of it and at least
/// [`POD_START_SECS`] (the pod's start, which the step cannot see) plus
/// [`WAIT_MARGIN_SECS`] (to end partial and keep its log before the engine
/// ends it). An error where that leaves the drain less than
/// [`MIN_DRAIN_SECS`].
fn drain_secs(apply_secs: u64) -> Result<u64> {
    let margin = drain_margin(apply_secs);
    match apply_secs.checked_sub(margin) {
        Some(secs) if secs >= MIN_DRAIN_SECS => Ok(secs),
        secs => bail!(
            "action.verify.timeout leaves a drain too little time to wait on evictions: \
             {}s of its apply task's {apply_secs}s, once {margin}s is kept for its pod to \
             start and for it to end partial and keep its log; a drain needs at least {MIN_DRAIN_SECS}s, so a \
             k8s.cordon-drain's verify.timeout is at least {}s",
            secs.unwrap_or(0),
            min_drain_verify_secs()
        ),
    }
}

/// What a drain's task keeps of its `apply_secs` for its pod's start and
/// its end (see [`drain_secs`]).
fn drain_margin(apply_secs: u64) -> u64 {
    (POD_START_SECS + WAIT_MARGIN_SECS).max(apply_secs / 10)
}

/// The shortest `verify.timeout` (in seconds) that leaves a drain
/// [`MIN_DRAIN_SECS`], in closed form: a drain's task has its verify timeout
/// plus [`POD_START_SECS`] and [`WAIT_MARGIN_SECS`] ([`apply_task_secs`]), and
/// keeps that same sum back while it is the larger part of the margin
/// ([`drain_margin`]), so the drain waits exactly its verify timeout there.
/// The assertion below holds the least to that stretch.
const fn min_drain_verify_secs() -> u64 {
    MIN_DRAIN_SECS
}

// The least is in the stretch where the margin is its floor: there a drain
// waits its verify timeout, so the least is MIN_DRAIN_SECS itself.
const _: () = assert!(
    MIN_DRAIN_SECS + POD_START_SECS + WAIT_MARGIN_SECS <= 10 * (POD_START_SECS + WAIT_MARGIN_SECS),
    "min_drain_verify_secs' closed form needs a drain's least task within the margin's floor"
);

/// The shortest wait a drain is given on its evictions: less, and a drain
/// can only cordon the node and run out of time.
const MIN_DRAIN_SECS: u64 = 30;

fn approval_secs(g: &ApprovalSpec) -> Result<u64> {
    let secs = crate::dag::parse_duration_secs(&g.timeout)
        .map_err(|e| anyhow!("action.approval.timeout: {e}"))?;
    if secs > MAX_APPROVAL_SECS {
        bail!("action.approval.timeout is {secs}s; a plan waits at most {MAX_APPROVAL_SECS}s for a human");
    }
    Ok(secs)
}

/// Why an input a caller gave was refused ([`ActionWorkflow::resolve_inputs`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputRefusal {
    /// Not an input of the action.
    Unknown,
    /// A name the compiled runs keep for themselves ([`RESERVED_INPUTS`]).
    Reserved,
    /// Not given, and the input has no default.
    Missing,
    /// Not a value the input's type and rule allow.
    Invalid,
}

impl InputRefusal {
    /// The refusal's code, as an API answers it.
    pub fn code(self) -> &'static str {
        match self {
            InputRefusal::Unknown => "input_unknown",
            InputRefusal::Reserved => "input_reserved",
            InputRefusal::Missing => "input_missing",
            InputRefusal::Invalid => "input_invalid",
        }
    }
}

/// An input refused, which one, and why, in a sentence that follows its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputRefused {
    pub input: String,
    pub refusal: InputRefusal,
    pub reason: String,
}

impl InputRefused {
    fn new(input: &str, refusal: InputRefusal, reason: &str) -> InputRefused {
        InputRefused {
            input: input.to_string(),
            refusal,
            reason: reason.to_string(),
        }
    }
}

impl std::fmt::Display for InputRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "input '{}' {}", self.input, self.reason)
    }
}

impl std::error::Error for InputRefused {}

/// `value` as the text a parameter of `kind` holds, where JSON writes it as
/// one: any string, an integer for an `int`, a boolean for a `bool`. `None`
/// for anything else, which is refused, never made into text.
pub fn scalar_text(kind: InputType, value: &Value) -> Option<String> {
    match (kind, value) {
        (_, Value::String(s)) => Some(s.clone()),
        (InputType::Int, Value::Number(n)) => n.as_i64().map(|n| n.to_string()),
        (InputType::Bool, Value::Bool(b)) => Some(b.to_string()),
        _ => None,
    }
}

/// What JSON value an input of `kind` is given as, for a refusal.
fn json_type(kind: InputType) -> &'static str {
    match kind {
        InputType::String | InputType::Enum => "a string",
        InputType::Int => "an integer (or its decimal text)",
        InputType::Bool => "true or false",
    }
}

fn type_list(types: &[InputType]) -> String {
    let names: Vec<&str> = types
        .iter()
        .map(|t| match t {
            InputType::String => "string",
            InputType::Int => "int",
            InputType::Bool => "bool",
            InputType::Enum => "enum",
        })
        .collect();
    names.join(" or ")
}

// ── The step's contract ─────────────────────────────────────────────────────

/// The keys a `kube-action` task's `with:` may have.
pub const STEP_KEYS: &[&str] = &[
    "op",
    "class",
    "target",
    "intent",
    "inputs",
    "preconditions",
    "blast_radius",
    "checks",
    "timeout_secs",
    "rollback",
    "plan",
    "approval",
    "workflow",
    "apply_run",
    "rolls_back",
];

/// Each operation, the keys it needs beside `op`, `class`, `target` and
/// `intent`, and the ones it may have.
///
/// - `snapshot`: read the target; write `<task>/snapshot.json` (UID,
///   resourceVersion, generation, and a digest of the fields the class may
///   change).
/// - `check`: run `preconditions` in order against it; the first that fails
///   ends the task, by name.
/// - `plan`: a server-side dry run; write `<task>/plan.json` (the
///   before-snapshot, the dry run, the diff, the computed blast radius beside
///   the declared one) and `<task>/plan.sha256`. No write reaches the target.
/// - `load-plan`: bring `plan.run`'s `plan/plan.json` into this run as
///   `<task>/plan.json`, refusing it unless its sha256 is `plan.digest`.
/// - `drift-check`: read the target again; refuse (`plan_drift`, naming the
///   fields) if its resourceVersion or the class's field digest moved since
///   the plan; with `approval`, refuse unless `<approval>/approved.sha256`
///   covers the plan's bytes.
/// - `apply`: the change, by a merge patch of the class's fields under the
///   field manager `dagron-action-<16 hex of the intent's sha256>`, carrying the resourceVersion it read
///   (after checking the object is still the plan's) as a precondition;
///   write `<task>/touched.json`, each write's marker before it is sent.
///   Before any write it checks again what `drift-check` did of the plan,
///   on the bytes it applies: their sha256 is `plan.digest`, and, with
///   `approval`, `<approval>/approved.sha256` covers them (without, the
///   plan passes no limit). A drain is told `timeout_secs`, its task's own
///   deadline less a margin to end partial in.
/// - `verify`: run `checks` for at most `timeout_secs`; write
///   `<task>/verdict.json`.
/// - `rollback`: restore the before-snapshot of what `apply/touched.json`
///   names, with a resourceVersion precondition; refuse (and say the target
///   is to be quarantined) rather than overwrite a change made since.
/// - `record`: write `<task>/action.json`, joining the intent, the plan's
///   digest, the approval, the verdict and the rollback.
/// - `recover`: after an apply run (`apply_run`) that ended without saying
///   what it did, judge the target by its write logs and the cluster: at
///   the plan's before, `rolled_back`; at its after, run `checks` for
///   `timeout_secs` (`succeeded`), restoring the before-snapshot where
///   they fail and `rollback` is given; anything else `uncertain`, to be
///   quarantined. Write `<task>/verdict.json`.
/// - `plan-rollback`: as `plan`, the change back to the before of the plan
///   `rolls_back` names (`{ run, digest }`), against the target as it is.
const OPS: &[(&str, &[&str], &[&str])] = &[
    ("snapshot", &["inputs"], &[]),
    ("check", &["inputs", "preconditions"], &[]),
    ("plan", &["inputs", "blast_radius"], &[]),
    ("load-plan", &["plan"], &[]),
    ("drift-check", &["inputs"], &["approval"]),
    ("apply", &["inputs", "plan"], &["timeout_secs", "approval"]),
    ("verify", &["inputs", "checks", "timeout_secs"], &[]),
    ("rollback", &["inputs", "rollback"], &[]),
    ("record", &["workflow", "plan"], &["approval"]),
    (
        "recover",
        &["inputs", "plan", "apply_run", "checks", "timeout_secs"],
        &["rollback"],
    ),
    (
        "plan-rollback",
        &["inputs", "blast_radius", "rolls_back"],
        &[],
    ),
];

/// Check a `kube-action` task's `with:`: the operation, its class, and the
/// keys that operation takes, each of its shape. Values may still hold
/// `{{ … }}` placeholders; what they are is the step's to check as it starts.
pub fn check_step_with(with: &Map<String, Value>) -> std::result::Result<(), String> {
    // Text, which may be empty where a parameter fills it: a workflow is
    // checked when it is saved with its parameters' defaults, and a run
    // given no value for a required one is refused by its `param_schema`.
    let text = |key: &str| -> std::result::Result<&str, String> {
        match with.get(key) {
            Some(Value::String(s)) => Ok(s),
            Some(other) => Err(format!("with.{key} is text, not {other}")),
            None => Err(format!("with.{key} is required")),
        }
    };
    let op = text("op")?;
    let Some((_, needs, may)) = OPS.iter().find(|(name, _, _)| *name == op) else {
        let ops: Vec<&str> = OPS.iter().map(|(n, _, _)| *n).collect();
        return Err(format!(
            "with.op '{op}' is not an operation of the step ({})",
            ops.join(", ")
        ));
    };
    let class_name = text("class")?;
    let class = Class::parse(class_name).ok_or_else(|| {
        let all: Vec<&str> = Class::ALL.iter().map(|c| c.as_str()).collect();
        format!(
            "with.class '{class_name}' is not a class this dagron knows ({})",
            all.join(", ")
        )
    })?;
    text("target")?;
    text("intent")?;
    for key in with.keys() {
        let common = ["op", "class", "target", "intent"].contains(&key.as_str());
        if !common && !needs.contains(&key.as_str()) && !may.contains(&key.as_str()) {
            return Err(format!("with.{key} is not for op '{op}'"));
        }
    }
    for key in *needs {
        if !with.contains_key(*key) {
            return Err(format!("op '{op}' needs with.{key}"));
        }
    }
    let def = class.def();
    let names = |key: &str, known: &[&str], nonempty: bool| -> std::result::Result<(), String> {
        let Some(Value::Array(items)) = with.get(key) else {
            return Err(format!("with.{key} is a list"));
        };
        if nonempty && items.is_empty() {
            return Err(format!("with.{key} is empty"));
        }
        for item in items {
            match item.as_str() {
                Some(n) if known.contains(&n) => {}
                _ => {
                    return Err(format!(
                        "with.{key}: {item} is not one {} has ({})",
                        class.as_str(),
                        known.join(", ")
                    ))
                }
            }
        }
        Ok(())
    };
    if let Some(inputs) = with.get("inputs") {
        let Value::Object(m) = inputs else {
            return Err("with.inputs is a mapping".to_string());
        };
        if let Some((k, _)) = m.iter().find(|(_, v)| !v.is_string()) {
            return Err(format!("with.inputs.{k} is text, as a parameter is"));
        }
    }
    if with.contains_key("preconditions") {
        names("preconditions", def.preconditions, false)?;
    }
    if with.contains_key("checks") {
        names("checks", def.checks, true)?;
    }
    if let Some(t) = with.get("timeout_secs") {
        if t.as_u64().is_none_or(|t| t == 0 || t > MAX_STEP_WAIT_SECS) {
            return Err(format!(
                "with.timeout_secs is a number of seconds above 0 and at most \
                 {MAX_STEP_WAIT_SECS}, not {t}"
            ));
        }
    }
    // A drain is told how long it may wait, from its task's clock; it never
    // guesses one.
    if op == "apply" && class == Class::CordonDrain && !with.contains_key("timeout_secs") {
        return Err("op 'apply' of k8s.cordon-drain needs with.timeout_secs".to_string());
    }
    if let Some(b) = with.get("blast_radius") {
        serde_json::from_value::<BlastRadius>(b.clone())
            .map_err(|e| format!("with.blast_radius: {e}"))?;
    }
    if with.contains_key("rollback") && text("rollback")? != "restore_snapshot" {
        return Err("with.rollback is restore_snapshot, the one strategy the step has".to_string());
    }
    for key in ["plan", "rolls_back"] {
        if let Some(p) = with.get(key) {
            let field = |k: &str| p.get(k).is_some_and(Value::is_string);
            if !(p.is_object() && field("run") && field("digest")) {
                return Err(format!("with.{key} is {{ run, digest }}"));
            }
        }
    }
    if with.contains_key("apply_run") {
        text("apply_run")?;
    }
    if with.contains_key("approval") {
        text("approval")?;
    }
    if with.contains_key("workflow") {
        text("workflow")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
