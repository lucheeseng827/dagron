//! What a task is told: its `with:`, as JSON in `DAGRON_STEP_WITH`, with every
//! `{{ … }}` already filled from the run's parameters.
//!
//! The contract is dagron's (`dagron-core`'s `action::check_step_with`, and the
//! doc comment on its `OPS`), which checked the shape when the workflow was
//! saved. It is read again here, strictly, as the step starts: a value is
//! what the step acts on, and a key it does not know is refused rather than
//! ignored.

use std::collections::BTreeMap;

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};

/// The variable the task's `with:` arrives in.
pub const WITH_ENV: &str = "DAGRON_STEP_WITH";

/// The longest wait (`with.timeout_secs`) the step takes: a day, past any
/// verify (an hour at most) or drain dagron compiles.
pub const MAX_TIMEOUT_SECS: u64 = 86_400;

/// One operation of the step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Op {
    Snapshot,
    Check,
    Plan,
    LoadPlan,
    DriftCheck,
    Apply,
    Verify,
    Rollback,
    Record,
    Recover,
    PlanRollback,
}

impl Op {
    pub const ALL: &'static [Op] = &[
        Op::Snapshot,
        Op::Check,
        Op::Plan,
        Op::LoadPlan,
        Op::DriftCheck,
        Op::Apply,
        Op::Verify,
        Op::Rollback,
        Op::Record,
        Op::Recover,
        Op::PlanRollback,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Op::Snapshot => "snapshot",
            Op::Check => "check",
            Op::Plan => "plan",
            Op::LoadPlan => "load-plan",
            Op::DriftCheck => "drift-check",
            Op::Apply => "apply",
            Op::Verify => "verify",
            Op::Rollback => "rollback",
            Op::Record => "record",
            Op::Recover => "recover",
            Op::PlanRollback => "plan-rollback",
        }
    }

    /// Whether the operation talks to the cluster: `load-plan` and `record`
    /// read and write the run's artifacts alone (and their compiled tasks
    /// run with no ServiceAccount of the class).
    pub fn uses_cluster(self) -> bool {
        !matches!(self, Op::LoadPlan | Op::Record)
    }

    /// The name of the task the compiled workflows give this operation
    /// (`dagron-core`'s `action::compile_plan` / `compile_apply`): where its
    /// artifacts are, for the tasks after it that read them.
    pub fn task(self) -> &'static str {
        match self {
            Op::Snapshot => "snapshot",
            Op::Check => "preconditions",
            Op::Plan | Op::LoadPlan | Op::PlanRollback => "plan",
            Op::DriftCheck => "drift_check",
            Op::Apply => "apply",
            Op::Verify => "verify",
            Op::Rollback => "rollback",
            Op::Record => "record",
            Op::Recover => "recover",
        }
    }
}

/// A class of action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
pub enum Class {
    #[serde(rename = "k8s.restart")]
    Restart,
    #[serde(rename = "k8s.scale")]
    Scale,
    #[serde(rename = "k8s.rollback")]
    Rollback,
    #[serde(rename = "k8s.cordon-drain")]
    CordonDrain,
}

impl Class {
    pub const ALL: &'static [Class] = &[
        Class::Restart,
        Class::Scale,
        Class::Rollback,
        Class::CordonDrain,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Class::Restart => "k8s.restart",
            Class::Scale => "k8s.scale",
            Class::Rollback => "k8s.rollback",
            Class::CordonDrain => "k8s.cordon-drain",
        }
    }

    /// The preconditions this step can check for the class: the class's
    /// `ClassDef::preconditions` in `dagron-core`'s `action.rs`.
    pub fn preconditions(self) -> &'static [&'static str] {
        match self {
            Class::Restart => &["object_exists", "not_paused", "pdb_headroom"],
            Class::Scale => &["object_exists", "not_paused", "hpa_absent_or_within"],
            Class::Rollback => &["object_exists", "not_paused", "revision_exists"],
            Class::CordonDrain => &[
                "object_exists",
                "pdbs_allow_eviction",
                "not_last_ready_node",
            ],
        }
    }

    /// The checks this step can run after apply: `ClassDef::checks`.
    pub fn checks(self) -> &'static [&'static str] {
        match self {
            Class::Restart => &["rollout_complete", "ready_replicas_eq_desired"],
            Class::Scale => &["rollout_complete", "ready_replicas_eq_target"],
            Class::Rollback => &["rollout_complete", "on_target_revision"],
            Class::CordonDrain => &["node_unschedulable", "no_evictable_pods"],
        }
    }

    /// The kinds of object the class acts on.
    pub fn kinds(self) -> &'static [Kind] {
        match self {
            Class::Restart => &[Kind::Deployment, Kind::StatefulSet, Kind::DaemonSet],
            Class::Scale => &[Kind::Deployment, Kind::StatefulSet],
            Class::Rollback => &[Kind::Deployment],
            Class::CordonDrain => &[Kind::Node],
        }
    }

    /// The ServiceAccount the chart makes for the class.
    pub fn service_account(self) -> String {
        format!("dagron-action-{}", self.as_str().replace('.', "-"))
    }
}

/// The kind of the object an action acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum Kind {
    Deployment,
    StatefulSet,
    DaemonSet,
    Node,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Deployment => "Deployment",
            Kind::StatefulSet => "StatefulSet",
            Kind::DaemonSet => "DaemonSet",
            Kind::Node => "Node",
        }
    }

    fn parse(s: &str) -> Option<Kind> {
        [
            Kind::Deployment,
            Kind::StatefulSet,
            Kind::DaemonSet,
            Kind::Node,
        ]
        .into_iter()
        .find(|k| k.as_str() == s)
    }
}

/// Which object of the plan run the apply run applies: its id, and the
/// sha256 of its `plan/plan.json`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlanRef {
    pub run: String,
    pub digest: String,
}

/// A task's `with:`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct With {
    pub op: Op,
    pub class: Class,
    pub target: String,
    pub intent: String,
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    #[serde(default)]
    pub preconditions: Vec<String>,
    #[serde(default)]
    pub blast_radius: Option<BlastRadius>,
    #[serde(default)]
    pub checks: Vec<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub rollback: Option<String>,
    #[serde(default)]
    pub plan: Option<PlanRef>,
    #[serde(default)]
    pub approval: Option<String>,
    #[serde(default)]
    pub workflow: Option<String>,
    /// `recover`: the apply run whose write logs it reads.
    #[serde(default)]
    pub apply_run: Option<String>,
    /// `plan-rollback`: the plan run, and its digest, of the intent this
    /// one rolls back: its `before` is what is planned back to.
    #[serde(default)]
    pub rolls_back: Option<PlanRef>,
}

/// `blast_radius:` as declared in the workflow.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BlastRadius {
    pub scope: String,
    pub reversible: bool,
    pub data_loss: bool,
    #[serde(default)]
    pub limits: Limits,
}

/// `blast_radius.limits`: what a plan may not pass without a human.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delta_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_replicas: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_replicas: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pods: Option<u32>,
}

/// The object an action acts on, read from its inputs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ObjectRef {
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub name: String,
}

impl std::fmt::Display for ObjectRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.namespace {
            Some(ns) => write!(f, "{} {ns}/{}", self.kind.as_str(), self.name),
            None => write!(f, "{} {}", self.kind.as_str(), self.name),
        }
    }
}

/// What the class's inputs say, typed.
#[derive(Debug, Clone, PartialEq)]
pub struct Inputs {
    pub cluster: Option<String>,
    pub object: ObjectRef,
    /// `k8s.scale`: the replicas to set.
    pub replicas: Option<i64>,
    /// `k8s.rollback`: the revision to go back to; `None` is the one before
    /// the current.
    pub revision: Option<i64>,
    /// `k8s.cordon-drain`: evict pods with an `emptyDir` (whose data is lost).
    pub allow_local_storage: bool,
}

impl With {
    /// Read `with:` from its JSON, and check what the step can check of it
    /// before it reads the cluster.
    pub fn parse(raw: &str) -> Result<With> {
        let with: With =
            serde_json::from_str(raw).with_context(|| format!("{WITH_ENV} is not this step's"))?;
        with.validate()?;
        Ok(with)
    }

    fn validate(&self) -> Result<()> {
        let class = self.class;
        for p in &self.preconditions {
            if !class.preconditions().contains(&p.as_str()) {
                bail!(
                    "with.preconditions: {} has no precondition '{p}' (it has: {})",
                    class.as_str(),
                    class.preconditions().join(", ")
                );
            }
        }
        for c in &self.checks {
            if !class.checks().contains(&c.as_str()) {
                bail!(
                    "with.checks: {} has no check '{c}' (it has: {})",
                    class.as_str(),
                    class.checks().join(", ")
                );
            }
        }
        if let Some(r) = &self.rollback {
            if r != "restore_snapshot" {
                bail!(
                    "with.rollback is restore_snapshot, the one strategy the step has, not '{r}'"
                );
            }
        }
        // The fields each operation reads, as the contract says it is told.
        let needs: &[(&str, bool)] = match self.op {
            Op::Snapshot => &[("inputs", !self.inputs.is_empty())],
            // Apply holds the plan's bytes to the intent's digest itself.
            Op::Apply => &[
                ("inputs", !self.inputs.is_empty()),
                ("plan", self.plan.is_some()),
            ],
            Op::Check => &[("inputs", !self.inputs.is_empty())],
            Op::Plan => &[
                ("inputs", !self.inputs.is_empty()),
                ("blast_radius", self.blast_radius.is_some()),
            ],
            Op::LoadPlan => &[("plan", self.plan.is_some())],
            Op::DriftCheck => &[("inputs", !self.inputs.is_empty())],
            Op::Verify => &[
                ("inputs", !self.inputs.is_empty()),
                ("checks", !self.checks.is_empty()),
                ("timeout_secs", self.timeout_secs.is_some_and(|t| t > 0)),
            ],
            Op::Rollback => &[
                ("inputs", !self.inputs.is_empty()),
                ("rollback", self.rollback.is_some()),
            ],
            Op::Record => &[
                ("workflow", self.workflow.is_some()),
                ("plan", self.plan.is_some()),
            ],
            Op::Recover => &[
                ("inputs", !self.inputs.is_empty()),
                ("plan", self.plan.is_some()),
                ("apply_run", self.apply_run.is_some()),
                ("checks", !self.checks.is_empty()),
                ("timeout_secs", self.timeout_secs.is_some_and(|t| t > 0)),
            ],
            Op::PlanRollback => &[
                ("inputs", !self.inputs.is_empty()),
                ("blast_radius", self.blast_radius.is_some()),
                ("rolls_back", self.rolls_back.is_some()),
            ],
        };
        if let Some((key, _)) = needs.iter().find(|(_, ok)| !ok) {
            bail!("op '{}' needs with.{key}", self.op.as_str());
        }
        // A drain waits on evictions for as long as it is told, and is told
        // it by the compiled task, from that task's own clock: it never
        // guesses one.
        if self.op == Op::Apply && class == Class::CordonDrain && self.timeout_secs.is_none() {
            bail!("op 'apply' of k8s.cordon-drain needs with.timeout_secs");
        }
        if let Some(t) = self.timeout_secs {
            if t == 0 || t > MAX_TIMEOUT_SECS {
                bail!("with.timeout_secs is 1 to {MAX_TIMEOUT_SECS} seconds, not {t}");
            }
        }
        if let Some(run) = &self.apply_run {
            if !is_run_id(run) {
                bail!("with.apply_run is a run's id, not '{run}'");
            }
        }
        for (key, p) in [("plan", &self.plan), ("rolls_back", &self.rolls_back)] {
            let Some(p) = p else { continue };
            if p.digest.len() != 64 || !p.digest.bytes().all(|b| b.is_ascii_hexdigit()) {
                bail!(
                    "with.{key}.digest is a sha256 (64 hex digits), not '{}'",
                    p.digest
                );
            }
            if !is_run_id(&p.run) {
                bail!("with.{key}.run is a run's id, not '{}'", p.run);
            }
        }
        // The gate's name is a path segment of the artifact read
        // (`{api}/{gate}/approved.sha256`): held to the rule a run id is.
        if let Some(g) = &self.approval {
            if g.is_empty() || !g.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                bail!("with.approval is a task's name (letters, digits and -), not '{g}'");
            }
        }
        if !self.inputs.is_empty() {
            self.inputs()?;
        }
        Ok(())
    }

    /// The inputs, typed, for the class.
    pub fn inputs(&self) -> Result<Inputs> {
        let get = |k: &str| {
            self.inputs
                .get(k)
                .map(String::as_str)
                .filter(|v| !v.is_empty())
        };
        let need = |k: &str| {
            get(k).ok_or_else(|| anyhow!("with.inputs.{k} is required for {}", self.class.as_str()))
        };
        let int = |k: &str| -> Result<Option<i64>> {
            get(k)
                .map(|v| {
                    v.parse::<i64>()
                        .map_err(|_| anyhow!("with.inputs.{k} is a whole number, not '{v}'"))
                })
                .transpose()
        };
        let object = match self.class {
            Class::CordonDrain => ObjectRef {
                kind: Kind::Node,
                namespace: None,
                name: name("node", need("node")?)?,
            },
            class => {
                let kind = match (get("kind"), class) {
                    (None, Class::Rollback) => Kind::Deployment,
                    (None, _) => bail!("with.inputs.kind is required for {}", class.as_str()),
                    (Some(k), _) => Kind::parse(k)
                        .filter(|k| class.kinds().contains(k))
                        .ok_or_else(|| {
                            anyhow!(
                                "with.inputs.kind '{k}' is not a kind {} acts on",
                                class.as_str()
                            )
                        })?,
                };
                ObjectRef {
                    kind,
                    namespace: Some(name("namespace", need("namespace")?)?),
                    name: name("name", need("name")?)?,
                }
            }
        };
        let replicas = int("replicas")?;
        if self.class == Class::Scale && replicas.is_none_or(|r| r < 0) {
            bail!("with.inputs.replicas is required for k8s.scale: 0 or more");
        }
        let revision = int("revision")?;
        if revision.is_some_and(|r| r < 1) {
            bail!("with.inputs.revision is 1 or more");
        }
        let allow_local_storage = match get("allow_local_storage") {
            None | Some("false") => false,
            Some("true") => true,
            Some(other) => bail!("with.inputs.allow_local_storage is true or false, not '{other}'"),
        };
        Ok(Inputs {
            cluster: get("cluster").map(str::to_string),
            object,
            replicas,
            revision,
            allow_local_storage,
        })
    }
}

/// A run's id as the step takes one: letters, digits and `-`.
fn is_run_id(run: &str) -> bool {
    !run.is_empty() && run.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// A Kubernetes name, as an input carries it: the workflow's pattern held it
/// already; this keeps a name that could reach another path out all the same.
fn name(key: &str, v: &str) -> Result<String> {
    let ok = v.len() <= 253
        && v.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
        && !v.starts_with(['-', '.'])
        && v != "."
        && v != "..";
    if !ok {
        bail!("with.inputs.{key} '{v}' is not a Kubernetes name");
    }
    Ok(v.to_string())
}

/// `with:` from the process environment.
pub fn from_env() -> Result<With> {
    let raw = std::env::var(WITH_ENV).map_err(|_| {
        anyhow!("{WITH_ENV} is not set: this step runs as a `step: kube-action` task, which an action workflow compiles")
    })?;
    With::parse(&raw)
}
