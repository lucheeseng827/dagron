//! A deploy target's manifest — the setup half of a plan envelope, written once.
//!
//! An envelope has two halves that change at different speeds. The **plan**
//! changes with every commit and comes from the planner. The **setup** — the
//! command each model runs, its env and secret names, ordering, retries, the
//! project graph — changes when the warehouse or the build does, which is rarely.
//! Assembling both by hand beside every plan is where the common mistakes come
//! from: the wrong plan pasted, the command retyped without a flag, the graph
//! forgotten, a secret left out.
//!
//! So the setup lives in a manifest in the repository, one per deploy target:
//!
//! ```yaml
//! # .dagron/state/prod.yaml
//! target: prod
//! contract: planner-embed/8
//! graph: state-graph.json
//! options:
//!   command_template: ["dagron-step-sql"]
//!   env: { SQL_ENGINE: "{{ dialect }}", SQL_MODE: script, SQL_STATEMENT: "{{ sql }}" }
//!   secret_env: { SQL_PASSWORD: WAREHOUSE_PROD_PASSWORD }
//! ```
//!
//! [`load`] reads one and checks everything that can be known before any plan
//! exists (`dagron-state validate`). [`assemble`] joins it with a plan into an
//! ordinary envelope (`dagron-state envelope`). Neither is a new wire format:
//! `options` *is* [`CompileOptions`], and the envelope is the one every `state`
//! surface already takes.
//!
//! It holds how a target is built, and which of its plans are small enough to
//! apply without a person ([`AutoApprove`], read by [`crate::verdict`]) — a rule
//! about what a plan *contains*, which only this crate can read. Which people may
//! approve the rest belongs to the approval gate, which the gateway enforces; where
//! committed state lives belongs to the pipeline, because this crate never touches
//! state.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::compile::{
    compile, uses_sql, CompileError, CompileOptions, PlanEnvelope, PlanKind, PlanLinks, Provenance,
    PLACEHOLDERS,
};
use crate::wire::{
    PlanModel, PlanResponse, Reason, Replace, ReplaceStrategy, ReplaceTarget, Sql, Unit,
    WIRE_CONTRACT_VERSION,
};

/// `model -> upstream models`, the envelope's `graph`.
pub type Graph = BTreeMap<String, Vec<String>>;

/// The prefix every wire revision shares: `planner-embed/<N>`.
const CONTRACT_FAMILY: &str = "planner-embed/";

/// The keys a manifest may have. `options` is checked against [`CompileOptions`]'s
/// own fields (see [`option_keys`]).
const MANIFEST_KEYS: &[&str] = &["target", "contract", "graph", "options", "auto_approve"];

/// The keys `auto_approve` may have.
const AUTO_APPROVE_KEYS: &[&str] = &["max_models"];

/// The tag the run of every plan for a target carries: `target.<name>`. A dot, not
/// a colon, because dagron's tags are `[A-Za-z0-9_.-]`.
pub fn target_tag(target: &str) -> String {
    format!("target.{target}")
}

/// One deploy target's setup.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TargetManifest {
    /// The target's name — `prod`, `staging`. The manifest file is named after it,
    /// and the rebuild runs are tagged with it ([`target_tag`]).
    pub target: String,
    /// The wire revision the planner that makes this target's plans speaks,
    /// `planner-embed/<N>`. Pinned so that a planner newer than this build fails
    /// the pull request that upgrades it, not the deploy after it.
    pub contract: String,
    /// The project graph's file, `{model: [upstreams]}` as JSON — relative to the
    /// repository root (the directory holding `.dagron/`). Optional; with it, every
    /// explanation can say how much the plan pruned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph: Option<String>,
    /// The envelope's `options`, verbatim.
    pub options: CompileOptions,
    /// Which plans for this target may be applied without review. Absent, every
    /// plan that rebuilds anything waits for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_approve: Option<AutoApprove>,
}

/// `auto_approve:` — the plans a target applies without a person.
///
/// A plan qualifies when it rebuilds at most `max_models` models, carries no
/// warning its explanation would show (a widened write, statements that are not
/// atomic, or one of the planner's own, such as a table one edit from a model), and
/// is not a restatement. The last two are not settings: a warning is exactly what a
/// reviewer is for, and a restatement is someone's request to rewrite partitions
/// whatever the fingerprints say, which a second person should see.
/// [`crate::verdict::decide`] applies it.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AutoApprove {
    /// The most models a plan may rebuild and still skip review. A cold plan —
    /// one made with no committed state — rebuilds every model, so a bound well
    /// under the project's size keeps it in front of a person.
    pub max_models: usize,
}

/// What a check found. An error stops a manifest from being used; a warning names
/// something that works as written but is most likely a mistake.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Findings {
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

impl Findings {
    /// No errors. Warnings do not count against it.
    pub fn is_ok(&self) -> bool {
        self.errors.is_empty()
    }

    fn error(&mut self, message: impl Into<String>) {
        self.errors.push(message.into());
    }

    fn warn(&mut self, message: impl Into<String>) {
        self.warnings.push(message.into());
    }
}

impl TargetManifest {
    /// Parse a manifest. Unknown keys are refused, each named with the nearest
    /// known key, at the top level and inside `options`.
    ///
    /// `options` needs this more than the top level does. [`PlanEnvelope`] ignores
    /// keys it does not know, so a misspelt `secret_env` in a manifest would compile
    /// to a rebuild that runs without its password — silently, and only fail in the
    /// warehouse.
    pub fn from_yaml(text: &str) -> Result<Self, Vec<String>> {
        let value: serde_yaml::Value =
            serde_yaml::from_str(text).map_err(|e| vec![format!("not YAML: {e}")])?;
        let Some(top) = value.as_mapping() else {
            return Err(vec![format!(
                "a manifest is a mapping of {}",
                MANIFEST_KEYS.join(", ")
            )]);
        };
        let known_options = option_keys();
        let known_options: Vec<&str> = known_options.iter().map(String::as_str).collect();
        let mut problems = unknown_keys(top, MANIFEST_KEYS, "");
        if let Some(options) = top.get("options").and_then(serde_yaml::Value::as_mapping) {
            problems.extend(unknown_keys(options, &known_options, "options."));
        }
        if let Some(policy) = top
            .get("auto_approve")
            .and_then(serde_yaml::Value::as_mapping)
        {
            problems.extend(unknown_keys(policy, AUTO_APPROVE_KEYS, "auto_approve."));
        }
        if !problems.is_empty() {
            return Err(problems);
        }
        serde_yaml::from_value(value).map_err(|e| vec![e.to_string()])
    }

    /// The tag every rebuild run for this target carries.
    pub fn tag(&self) -> String {
        target_tag(&self.target)
    }

    /// Whether this target's plans must carry rendered SQL: its command or env uses
    /// `{{ sql }}`, so only a plan made with `--sql <dialect>` compiles.
    pub fn needs_sql(&self) -> bool {
        uses_sql(&self.options)
    }

    /// Everything that can be checked with the manifest alone — no plan, no
    /// planner, no dagron. `file_stem` is the manifest file's name without its
    /// extension, when it came from a file.
    pub fn check(&self, file_stem: Option<&str>) -> Findings {
        let mut f = Findings::default();

        match check_target_name(&self.target) {
            Err(e) => f.error(e),
            Ok(()) => {
                if let Some(stem) = file_stem.filter(|stem| *stem != self.target) {
                    f.error(format!(
                        "target `{}` is in a file named `{stem}`: a manifest is named after its \
                         target, so that a copy which kept another target's name cannot tag and \
                         deploy as that target",
                        self.target
                    ));
                }
            }
        }

        if let Err(e) = check_contract(&self.contract) {
            f.error(e);
        }

        if self
            .auto_approve
            .as_ref()
            .is_some_and(|p| p.max_models == 0)
        {
            f.error(
                "auto_approve.max_models is 0, so no plan would qualify: to review every plan, \
                 leave `auto_approve` out",
            );
        }

        for tag in &self.options.tags {
            if let Err(e) = check_tag(tag) {
                f.error(format!("options.tags: {e}"));
            }
        }
        for name in self.options.env.keys() {
            if !is_var_name(name) {
                f.error(format!(
                    "options.env: `{name}` is not a variable name ([A-Za-z_][A-Za-z0-9_]*)"
                ));
            }
        }
        for (name, secret) in &self.options.secret_env {
            if !is_var_name(name) {
                f.error(format!(
                    "options.secret_env: `{name}` is not a variable name ([A-Za-z_][A-Za-z0-9_]*)"
                ));
            }
            if secret.trim().is_empty() {
                f.error(format!("options.secret_env: `{name}` names no secret"));
            }
        }

        for (i, arg) in self.options.command_template.iter().enumerate() {
            placeholder_findings(&format!("options.command_template[{i}]"), arg, &mut f);
        }
        for (name, value) in &self.options.env {
            placeholder_findings(&format!("options.env.{name}"), value, &mut f);
        }

        // The same compile the API runs, on a plan that has one model of each
        // kind and carries SQL — so a template that cannot compile fails here, not
        // while a real plan waits for its approval.
        if let Err(e) = compile(&self.probe()) {
            f.error(e.to_string());
        }
        f
    }

    /// A small plan with this manifest's options: one full-model rebuild, and one
    /// partition-scoped downstream with a replace declaration and rendered SQL, so
    /// every placeholder has something to expand to. What [`check`](Self::check)
    /// compiles, and what a test can hand to dagron's own parser.
    pub fn probe(&self) -> PlanEnvelope {
        let sql = Sql {
            dialect: "postgres".into(),
            statements: vec!["select 1".into()],
            atomic: true,
        };
        let partitions = vec!["2026-01-01".to_string(), "2026-01-02".to_string()];
        PlanEnvelope {
            provenance: None,
            plan: PlanResponse {
                models: vec![
                    PlanModel {
                        name: "probe_full".into(),
                        reason: Reason::DirectlyChanged,
                        unit: Unit::FullModel,
                        depends_on: Some(vec![]),
                        replace: None,
                        sql: Some(sql.clone()),
                    },
                    PlanModel {
                        name: "probe_partitions".into(),
                        reason: Reason::Downstream {
                            because_of: "probe_full".into(),
                            via_columns: vec!["id".into()],
                        },
                        unit: Unit::Partitions(partitions.clone()),
                        depends_on: Some(vec!["probe_full".into()]),
                        replace: Some(Replace {
                            strategy: ReplaceStrategy::InsertOverwrite,
                            partition_column: Some("dt".into()),
                            unique_key: vec![],
                            target: ReplaceTarget::Partitions(partitions),
                            widened: None,
                        }),
                        sql: Some(sql),
                    },
                ],
                ..Default::default()
            },
            graph: None,
            options: self.options.clone(),
        }
    }
}

/// A manifest read from a file: what it says, its graph when it names one, and
/// everything the checks found.
#[derive(Clone, Debug)]
pub struct Loaded {
    pub path: PathBuf,
    pub manifest: TargetManifest,
    pub graph: Option<Graph>,
    pub findings: Findings,
}

/// Read and check the manifest at `path`. `Err` when it cannot be read as a
/// manifest at all; otherwise every finding, the graph's included, is on the
/// result, and the caller decides what an error stops.
pub fn load(path: &Path) -> Result<Loaded, Vec<String>> {
    let text = std::fs::read_to_string(path).map_err(|e| vec![e.to_string()])?;
    let manifest = TargetManifest::from_yaml(&text)?;
    let mut findings = manifest.check(path.file_stem().and_then(OsStr::to_str));
    let graph = match &manifest.graph {
        None => None,
        Some(graph) => match read_graph(&resolve_graph(path, graph)) {
            Ok(graph) => Some(graph),
            Err(e) => {
                findings.error(e);
                None
            }
        },
    };
    Ok(Loaded {
        path: path.to_path_buf(),
        manifest,
        graph,
        findings,
    })
}

/// Where a manifest's `graph` is read from: the repository root — the directory
/// that holds `.dagron/` — joined with it, wherever the command runs from. A
/// manifest outside any `.dagron/` resolves it against its own directory.
pub fn resolve_graph(manifest_path: &Path, graph: &str) -> PathBuf {
    let root = manifest_path
        .ancestors()
        .find(|dir| dir.file_name() == Some(OsStr::new(".dagron")))
        .and_then(Path::parent)
        .or_else(|| manifest_path.parent())
        .unwrap_or_else(|| Path::new(""));
    root.join(graph)
}

/// Read a project graph and refuse one with a cycle. A cycle cannot reach a
/// compiled run — `compile` keeps only edges to models earlier in the plan — but
/// it means the graph is wrong, and the pruning figure it feeds would be too.
pub fn read_graph(path: &Path) -> Result<Graph, String> {
    let shown = path.display();
    let text = std::fs::read_to_string(path).map_err(|e| format!("graph {shown}: {e}"))?;
    let graph: Graph = serde_json::from_str(&text)
        .map_err(|e| format!("graph {shown} is not {{\"model\": [\"upstream\", …]}}: {e}"))?;
    if let Some(cycle) = find_cycle(&graph) {
        return Err(format!("graph {shown} has a cycle: {}", cycle.join(" → ")));
    }
    Ok(graph)
}

/// Why a plan and a manifest did not make an envelope.
#[derive(Debug)]
pub enum AssembleError {
    /// The input already has a `plan` key: it is an envelope, whose options would
    /// compete with the manifest's.
    AlreadyEnvelope,
    /// The input is not the planner's `PlanResponse`.
    NotAPlan(String),
    /// A tag dagron would refuse.
    Tag(String),
    /// An `--env` that is not a variable name, or one the manifest already sets.
    Env(String),
    /// A provenance value that is not the shape it names: a commit that is not
    /// hex, a repository that is not `host/owner/name`, a run id with a slash.
    Provenance(String),
    /// The envelope does not compile — the API's 400, raised before anything is
    /// uploaded or reviewed.
    Compile(CompileError),
}

impl std::fmt::Display for AssembleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyEnvelope => write!(
                f,
                "this is already an envelope: `envelope` takes the planner's own output \
                 (`freshet plan --json`), and the manifest supplies the rest"
            ),
            Self::NotAPlan(e) => write!(f, "not a planner PlanResponse: {e}"),
            Self::Tag(e) => write!(f, "--tag: {e}"),
            Self::Env(e) => write!(f, "--env: {e}"),
            Self::Provenance(e) => write!(f, "{e}"),
            Self::Compile(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for AssembleError {}

/// Join a target's manifest with a plan the planner produced into one envelope.
///
/// - `options` are the manifest's, with the target's tag and `tags` appended
///   (each once), and `env` added — a per-plan value, such as the commit a `dbt`
///   template checks out. An `env` the manifest already sets is refused rather
///   than overridden: a value has one place it comes from.
/// - `graph` is inlined, so the envelope stands alone.
/// - `provenance` says where the plan came from — its kind, commit, repository
///   and CI run — with the manifest's target filled in. Each value is checked for
///   its shape. A restatement's run is also tagged `state-restate`, beside the
///   target's tag, so the two kinds can be told apart in a run list.
/// - `plan` is carried **as the planner wrote it**. It is parsed to check it, but
///   what is emitted is the original document, so fields this crate does not
///   mirror — a newer revision's, the planner's effort map — and `next_state`
///   travel on untouched.
///
/// The result is compiled before it is returned. An empty plan is fine — there is
/// nothing to rebuild, and the envelope says so — but anything else `compile`
/// refuses is refused here, before it is uploaded and waits for a reviewer.
pub fn assemble(
    manifest: &TargetManifest,
    graph: Option<&Graph>,
    plan: serde_json::Value,
    tags: &[String],
    env: &[(String, String)],
    provenance: Provenance,
    links: Option<PlanLinks>,
) -> Result<serde_json::Value, AssembleError> {
    if plan.get("plan").is_some() {
        return Err(AssembleError::AlreadyEnvelope);
    }
    let provenance = Provenance {
        target: Some(manifest.target.clone()),
        ..provenance
    };
    check_provenance(&provenance).map_err(AssembleError::Provenance)?;
    let parsed: PlanResponse =
        serde_json::from_value(plan.clone()).map_err(|e| AssembleError::NotAPlan(e.to_string()))?;

    let mut options = manifest.options.clone();
    let restate = (provenance.kind == PlanKind::Restate).then(|| RESTATE_TAG.to_string());
    for tag in std::iter::once(manifest.tag())
        .chain(restate)
        .chain(tags.iter().cloned())
    {
        check_tag(&tag).map_err(AssembleError::Tag)?;
        if !options.tags.contains(&tag) {
            options.tags.push(tag);
        }
    }
    for (name, value) in env {
        if !is_var_name(name) {
            return Err(AssembleError::Env(format!(
                "`{name}` is not a variable name ([A-Za-z_][A-Za-z0-9_]*)"
            )));
        }
        if options.env.contains_key(name) || options.secret_env.contains_key(name) {
            return Err(AssembleError::Env(format!(
                "`{name}` is already set by the manifest: set it in one place"
            )));
        }
        options.env.insert(name.clone(), value.clone());
    }
    // This plan's, never the manifest's: where it is shown (`--links`). `compile`
    // below refuses one that is no link.
    options.links = links;

    let envelope = PlanEnvelope {
        plan: parsed,
        graph: graph.cloned(),
        options,
        provenance: Some(provenance),
    };
    match compile(&envelope) {
        Ok(_) | Err(CompileError::EmptyPlan) => {}
        Err(e) => return Err(AssembleError::Compile(e)),
    }

    let mut out = serde_json::Map::new();
    out.insert("plan".into(), plan);
    if let Some(graph) = &envelope.graph {
        out.insert(
            "graph".into(),
            serde_json::to_value(graph).expect("a map of strings serializes"),
        );
    }
    out.insert(
        "options".into(),
        serde_json::to_value(&envelope.options).expect("options serialize"),
    );
    out.insert(
        "provenance".into(),
        serde_json::to_value(&envelope.provenance).expect("provenance serializes"),
    );
    Ok(serde_json::Value::Object(out))
}

/// The tag a restatement's run carries beside its target's.
pub const RESTATE_TAG: &str = "state-restate";

/// Each provenance value in the shape it names. Shapes, not truths: nothing here
/// can know that a commit is the one a plan was made at — but a value of the
/// wrong shape is a mistake in the pipeline that wrote it, caught before anyone
/// reads it as fact.
pub fn check_provenance(p: &Provenance) -> Result<(), String> {
    if let Some(commit) = &p.commit {
        if !(7..=64).contains(&commit.len()) || !commit.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!(
                "--commit `{commit}` is not a commit: 7-64 hex digits"
            ));
        }
    }
    if let Some(repo) = &p.repo {
        if !is_repo(repo) {
            return Err(format!(
                "--repo `{repo}` is not `host/owner/name` — e.g. `github.com/acme/app`, as \
                 `$CI_FORGE_HOST/$CI_REPO` spells it"
            ));
        }
    }
    if let Some(run) = &p.ci_run {
        if run.is_empty()
            || run.len() > 64
            || !run
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(format!(
                "--ci-run `{run}` is not a run id: 1-64 of [A-Za-z0-9_-]"
            ));
        }
    }
    if let Some(target) = &p.target {
        check_target_name(target)?;
    }
    Ok(())
}

/// `host/owner/name` — a host (labels, optionally a port) and at least two path
/// segments, none of them `.` or `..`. GitLab's subgroups make it longer.
fn is_repo(repo: &str) -> bool {
    let mut parts = repo.split('/');
    let host = parts.next().unwrap_or_default();
    let (name, port) = host.split_once(':').unwrap_or((host, ""));
    let host_ok = !name.is_empty()
        && name.split('.').all(|l| {
            !l.is_empty()
                && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
                && !l.starts_with('-')
                && !l.ends_with('-')
        })
        && (port.is_empty() || port.parse::<u16>().is_ok_and(|p| p > 0))
        && !(host.contains(':') && port.is_empty());
    let path: Vec<&str> = parts.collect();
    host_ok
        && path.len() >= 2
        && path.iter().all(|s| {
            !s.is_empty()
                && *s != "."
                && *s != ".."
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_.~-".contains(c))
        })
}

/// The revision number in `planner-embed/<N>`, for `N >= 1`.
pub fn contract_revision(contract: &str) -> Option<u32> {
    contract
        .strip_prefix(CONTRACT_FAMILY)?
        .parse()
        .ok()
        .filter(|n| *n > 0)
}

/// A declared revision this build can read: the same family, and not newer.
///
/// Older is fine — every revision so far is additive, and a v1 plan still parses
/// (see [`crate::wire`]). Newer is not: a planner past this build can emit what it
/// would drop or refuse, and the place to learn that is the pull request that
/// upgrades the planner.
fn check_contract(declared: &str) -> Result<(), String> {
    let ours = contract_revision(WIRE_CONTRACT_VERSION)
        .expect("this crate's own contract revision is a planner-embed revision");
    match contract_revision(declared) {
        None => Err(format!(
            "contract `{declared}` is not a revision: write `{CONTRACT_FAMILY}<N>` \
             (this dagron-state reads up to {WIRE_CONTRACT_VERSION})"
        )),
        Some(n) if n > ours => Err(format!(
            "contract `{declared}` is newer than this dagron-state reads \
             ({WIRE_CONTRACT_VERSION}): upgrade dagron-state, and the dagron its plans are \
             submitted to, before the planner"
        )),
        Some(_) => Ok(()),
    }
}

/// A target name: `[A-Za-z0-9_-]`, short enough that its tag fits dagron's 64.
fn check_target_name(target: &str) -> Result<(), String> {
    let longest = 64 - target_tag("").len();
    if target.is_empty()
        || target.len() > longest
        || !target
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!(
            "target `{target}` must be 1-{longest} characters of [A-Za-z0-9_-]: it names the \
             manifest's file and tags each rebuild run `{}`",
            target_tag(target)
        ));
    }
    Ok(())
}

/// dagron's rule for a workflow tag (`dagron_core::dag::validate_tag`):
/// `[A-Za-z0-9_.-]`, 1-64 characters. Mirrored rather than linked, as `spec.rs`
/// mirrors the spec (see this crate's `Cargo.toml`); `tests/dagron_compat.rs`
/// holds the two to the same answers.
pub fn check_tag(tag: &str) -> Result<(), String> {
    if tag.is_empty() || tag.len() > 64 {
        return Err(format!(
            "tag `{tag}` must be 1-64 characters, not {}",
            tag.len()
        ));
    }
    if !tag
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Err(format!(
            "tag `{tag}` may only contain [A-Za-z0-9_.-] — dagron refuses anything else, so \
             write `sha.<commit>`, not `sha:<commit>`"
        ));
    }
    Ok(())
}

/// An environment variable's name: `[A-Za-z_][A-Za-z0-9_]*`.
pub fn is_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// [`CompileOptions`]'s keys, read off the type itself so that a field added to it
/// is known here with no second list to keep. Every field serializes — none is
/// skipped when empty — which is what makes this complete; a test holds it to that.
fn option_keys() -> Vec<String> {
    match serde_json::to_value(CompileOptions::default()) {
        Ok(serde_json::Value::Object(fields)) => fields.keys().cloned().collect(),
        _ => unreachable!("CompileOptions serializes to an object"),
    }
}

/// The keys of `map` not in `known`, each as a message naming the nearest known
/// key, or listing them all when none is near.
fn unknown_keys(map: &serde_yaml::Mapping, known: &[&str], prefix: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for key in map.keys() {
        let Some(key) = key.as_str() else {
            problems.push(format!("{prefix}: a key must be a string, not {key:?}"));
            continue;
        };
        if known.contains(&key) {
            continue;
        }
        problems.push(match nearest(key, known) {
            Some(near) => format!("unknown key `{prefix}{key}` — did you mean `{prefix}{near}`?"),
            None => format!("unknown key `{prefix}{key}` (known: {})", known.join(", ")),
        });
    }
    problems
}

/// Warn about each `{{ … }}` in `text` that looks like a placeholder but will not
/// be filled: a name `compile` does not know (`{{ modle }}`), or a known one
/// spelled with other spacing (`{{model }}`). Both reach the command as written.
/// Warnings, not errors: braces that are the command's own templating are allowed
/// through, and nothing here can tell those apart from a typo for certain.
fn placeholder_findings(place: &str, text: &str, f: &mut Findings) {
    let mut rest = text;
    while let Some(at) = rest.find("{{") {
        let tail = &rest[at + 2..];
        let Some(end) = tail.find("}}") else { break };
        let inner = &tail[..end];
        let name = inner.trim();
        if is_var_name(name) {
            if PLACEHOLDERS.contains(&name) {
                if inner != name && inner != format!(" {name} ") {
                    f.warn(format!(
                        "{place}: `{{{{{inner}}}}}` is not filled — write `{{{{ {name} }}}}` or \
                         `{{{{{name}}}}}`"
                    ));
                }
            } else {
                let hint = nearest(name, PLACEHOLDERS)
                    .map(|near| format!(" — did you mean `{{{{ {near} }}}}`?"))
                    .unwrap_or_default();
                f.warn(format!(
                    "{place}: `{{{{{inner}}}}}` is not a placeholder dagron-state fills, so it \
                     reaches the command as written{hint}"
                ));
            }
        }
        rest = &tail[end + 2..];
    }
}

/// The known word closest to `word`, when it is close enough to be a typo of it.
fn nearest<'a>(word: &str, known: &[&'a str]) -> Option<&'a str> {
    let limit = (word.chars().count() / 3).max(1);
    known
        .iter()
        .map(|k| (edit_distance(word, k), *k))
        .filter(|(d, _)| *d <= limit)
        .min_by_key(|(d, _)| *d)
        .map(|(_, k)| k)
}

/// Edit distance by characters, counting two swapped neighbours as one edit
/// (optimal string alignment) — `modle` is one slip from `model`, not two.
fn edit_distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut d = vec![vec![0usize; b.len() + 1]; a.len() + 1];
    for (i, row) in d.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in d[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            d[i][j] = (d[i - 1][j] + 1)
                .min(d[i][j - 1] + 1)
                .min(d[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                d[i][j] = d[i][j].min(d[i - 2][j - 2] + 1);
            }
        }
    }
    d[a.len()][b.len()]
}

/// A cycle in `graph`, as the models on it with the first repeated at the end.
fn find_cycle(graph: &Graph) -> Option<Vec<String>> {
    #[derive(Clone, Copy, PartialEq)]
    enum Mark {
        Open,
        Done,
    }
    fn visit<'a>(
        node: &'a str,
        graph: &'a Graph,
        marks: &mut BTreeMap<&'a str, Mark>,
        path: &mut Vec<&'a str>,
    ) -> Option<Vec<String>> {
        match marks.get(node) {
            Some(Mark::Done) => return None,
            Some(Mark::Open) => {
                let from = path
                    .iter()
                    .position(|n| *n == node)
                    .expect("an open node is on the path");
                let mut cycle: Vec<String> = path[from..].iter().map(|n| n.to_string()).collect();
                cycle.push(node.to_string());
                return Some(cycle);
            }
            None => {}
        }
        marks.insert(node, Mark::Open);
        path.push(node);
        for upstream in graph.get(node).into_iter().flatten() {
            if let Some(cycle) = visit(upstream, graph, marks, path) {
                return Some(cycle);
            }
        }
        path.pop();
        marks.insert(node, Mark::Done);
        None
    }

    let mut marks = BTreeMap::new();
    let mut path = Vec::new();
    graph
        .keys()
        .find_map(|node| visit(node, graph, &mut marks, &mut path))
}

/// The manifest files a `validate` argument names: the file itself, or each
/// `*.yaml` / `*.yml` directly in a directory, in name order.
pub fn manifests_in(path: &Path) -> std::io::Result<Vec<PathBuf>> {
    if !path.is_dir() {
        return Ok(vec![path.to_path_buf()]);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(path)?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| {
            p.is_file() && matches!(p.extension().and_then(OsStr::to_str), Some("yaml" | "yml"))
        })
        .collect();
    files.sort();
    Ok(files)
}

/// The models a graph knows: its keys and every upstream it names.
pub fn graph_models(graph: &Graph) -> usize {
    graph
        .keys()
        .chain(graph.values().flatten())
        .collect::<BTreeSet<_>>()
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOOD: &str = r#"
target: prod
contract: planner-embed/6
options:
  command_template: ["dagron-step-sql"]
  env:
    SQL_ENGINE: "{{ dialect }}"
    SQL_MODE: script
    SQL_STATEMENT: "{{ sql }}"
  secret_env: { SQL_PASSWORD: WAREHOUSE_PROD_PASSWORD }
"#;

    fn good() -> TargetManifest {
        TargetManifest::from_yaml(GOOD).expect("the good manifest parses")
    }

    fn with_options(extra: &str) -> TargetManifest {
        TargetManifest::from_yaml(&format!(
            "target: prod\ncontract: planner-embed/6\noptions:\n{extra}"
        ))
        .expect("parses")
    }

    #[test]
    fn a_good_manifest_has_no_findings_and_says_it_needs_sql() {
        let m = good();
        assert_eq!(m.check(Some("prod")), Findings::default());
        assert!(m.needs_sql());
        assert_eq!(m.tag(), "target.prod");
    }

    #[test]
    fn an_unknown_key_is_refused_with_the_nearest_known_one() {
        let problems =
            TargetManifest::from_yaml("target: prod\ncontract: planner-embed/6\noptons: {}\n")
                .unwrap_err();
        assert_eq!(problems, ["unknown key `optons` — did you mean `options`?"]);

        // Inside `options` too — the half PlanEnvelope would silently ignore.
        let problems = TargetManifest::from_yaml(
            "target: prod\ncontract: planner-embed/6\noptions:\n  comand_template: [x]\n  secrets: {}\n",
        )
        .unwrap_err();
        assert_eq!(
            problems[0],
            "unknown key `options.comand_template` — did you mean `options.command_template`?"
        );
        assert!(
            problems[1].starts_with("unknown key `options.secrets` (known: "),
            "{problems:?}"
        );
    }

    #[test]
    fn auto_approve_is_checked_like_the_rest_of_the_manifest() {
        // Optional: without it, every plan is reviewed.
        assert_eq!(good().auto_approve, None);
        let m = TargetManifest::from_yaml(&format!("{GOOD}auto_approve: {{ max_models: 3 }}\n"))
            .expect("parses");
        assert_eq!(m.auto_approve, Some(AutoApprove { max_models: 3 }));
        assert!(m.check(Some("prod")).is_ok());

        // A misspelt key would otherwise be a policy nobody wrote.
        let problems =
            TargetManifest::from_yaml(&format!("{GOOD}auto_approve: {{ max_model: 3 }}\n"))
                .unwrap_err();
        assert_eq!(
            problems,
            ["unknown key `auto_approve.max_model` — did you mean `auto_approve.max_models`?"]
        );

        // Zero approves nothing, which leaving the block out says plainly.
        let m = TargetManifest::from_yaml(&format!("{GOOD}auto_approve: {{ max_models: 0 }}\n"))
            .expect("parses");
        let f = m.check(Some("prod"));
        assert_eq!(f.errors.len(), 1, "{f:?}");
        assert!(
            f.errors[0].starts_with("auto_approve.max_models is 0"),
            "{f:?}"
        );
    }

    #[test]
    fn option_keys_are_every_field_of_compile_options() {
        let keys = option_keys();
        for field in [
            "workflow_name",
            "command_template",
            "ordering",
            "max_attempts",
            "timeout_secs",
            "env",
            "secret_env",
            "tags",
        ] {
            assert!(
                keys.iter().any(|k| k == field),
                "`{field}` missing from {keys:?}"
            );
        }
    }

    #[test]
    fn the_file_is_named_after_its_target() {
        let f = good().check(Some("staging"));
        assert_eq!(f.errors.len(), 1, "{f:?}");
        assert!(
            f.errors[0].contains("target `prod` is in a file named `staging`"),
            "{f:?}"
        );
    }

    #[test]
    fn a_target_name_must_make_a_tag() {
        let mut m = good();
        m.target = "prod:eu".into();
        let f = m.check(None);
        assert!(f.errors[0].starts_with("target `prod:eu` must be"), "{f:?}");
        m.target = "x".repeat(58);
        assert!(!m.check(None).is_ok());
        m.target = "x".repeat(57);
        assert!(m.check(None).is_ok());
    }

    #[test]
    fn an_older_contract_is_read_and_a_newer_or_malformed_one_is_refused() {
        let ours = contract_revision(WIRE_CONTRACT_VERSION).unwrap();
        let mut m = good();
        m.contract = "planner-embed/1".into();
        assert!(
            m.check(None).is_ok(),
            "older revisions are additive and still parse"
        );
        m.contract = format!("planner-embed/{}", ours + 1);
        let f = m.check(None);
        assert!(
            f.errors[0].contains("is newer than this dagron-state reads"),
            "{f:?}"
        );
        for bad in ["planner-embed/0", "planner-embed/x", "5", "freshet/5"] {
            m.contract = bad.into();
            let f = m.check(None);
            assert!(f.errors[0].contains("is not a revision"), "{bad}: {f:?}");
        }
    }

    #[test]
    fn tags_and_variable_names_follow_dagrons_rules() {
        let m = with_options(
            "  command_template: [run]\n  tags: [\"sha:abc\"]\n  env: { \"BAD NAME\": x }\n  secret_env: { OK: \" \" }\n",
        );
        let f = m.check(None);
        assert_eq!(f.errors.len(), 3, "{f:?}");
        assert!(f.errors[0].contains("write `sha.<commit>`"), "{f:?}");
        assert!(
            f.errors[1].contains("`BAD NAME` is not a variable name"),
            "{f:?}"
        );
        assert!(f.errors[2].contains("`OK` names no secret"), "{f:?}");
    }

    #[test]
    fn a_placeholder_typo_or_misspacing_is_a_warning() {
        let m = with_options(
            "  command_template: [sh, -c, \"dbt run --select {{ modle }} {{unit }} {{ var('x') }} {{model}}\"]\n",
        );
        let f = m.check(None);
        assert!(f.is_ok(), "{f:?}");
        assert_eq!(
            f.warnings.len(),
            2,
            "only the typo and the misspacing: {f:?}"
        );
        assert!(
            f.warnings[0].contains("`{{ modle }}` is not a placeholder"),
            "{f:?}"
        );
        assert!(
            f.warnings[0].contains("did you mean `{{ model }}`?"),
            "{f:?}"
        );
        assert!(f.warnings[1].contains("`{{unit }}` is not filled"), "{f:?}");
    }

    #[test]
    fn the_probe_compile_catches_what_compile_refuses() {
        let f = with_options("  command_template: []\n").check(None);
        assert_eq!(f.errors, ["options.command_template is required"]);

        let f =
            with_options("  command_template: [run]\n  env: { A: x }\n  secret_env: { A: s }\n")
                .check(None);
        assert!(
            f.errors[0].contains("`A` is in both options.env and options.secret_env"),
            "{f:?}"
        );
    }

    #[test]
    fn a_graph_resolves_against_the_repository_root() {
        assert_eq!(
            resolve_graph(Path::new("repo/.dagron/state/prod.yaml"), "target/g.json"),
            Path::new("repo/target/g.json")
        );
        assert_eq!(
            resolve_graph(Path::new(".dagron/state/prod.yaml"), "g.json"),
            Path::new("g.json")
        );
        assert_eq!(
            resolve_graph(Path::new("elsewhere/prod.yaml"), "g.json"),
            Path::new("elsewhere/g.json")
        );
    }

    #[test]
    fn a_graph_cycle_is_found_and_named() {
        let graph: Graph =
            serde_json::from_str(r#"{"a": ["b"], "b": ["c"], "c": ["a"], "d": []}"#).unwrap();
        assert_eq!(find_cycle(&graph).unwrap(), ["a", "b", "c", "a"]);
        let graph: Graph = serde_json::from_str(r#"{"a": ["a"]}"#).unwrap();
        assert_eq!(find_cycle(&graph).unwrap(), ["a", "a"]);
        let graph: Graph =
            serde_json::from_str(r#"{"mart": ["stg", "src"], "stg": ["src"]}"#).unwrap();
        assert_eq!(find_cycle(&graph), None);
        assert_eq!(graph_models(&graph), 3);
    }

    fn plan_with_sql() -> serde_json::Value {
        serde_json::json!({
            "models": [{
                "name": "stg_orders", "reason": "directly_changed", "unit": "full_model",
                "depends_on": [],
                "sql": { "dialect": "postgres", "statements": ["select 1"], "atomic": true }
            }],
            "next_state": { "fingerprints": { "stg_orders": 1 } },
            "cost": { "unpruned_millicu": 42 }
        })
    }

    #[test]
    fn assemble_joins_the_manifest_and_carries_the_plan_as_written() {
        let graph: Graph = BTreeMap::from([("stg_orders".to_string(), vec![])]);
        let out = assemble(
            &good(),
            Some(&graph),
            plan_with_sql(),
            &["team.data".into(), "target.prod".into()],
            &[("GIT_SHA".into(), "0123abc".into())],
            Provenance {
                commit: Some("0123abcd".into()),
                repo: Some("github.com/acme/app".into()),
                ci_run: Some("0190f0a0-0000-7000-8000-000000000009".into()),
                ..Default::default()
            },
            None,
        )
        .expect("assembles");

        assert_eq!(
            out["plan"],
            plan_with_sql(),
            "the planner's document, untouched — cost and next_state included"
        );
        assert_eq!(out["graph"]["stg_orders"], serde_json::json!([]));
        assert_eq!(
            out["options"]["tags"],
            serde_json::json!(["state-plan", "target.prod", "team.data"])
        );
        assert_eq!(
            out["provenance"],
            serde_json::json!({
                "kind": "plan",
                "target": "prod",
                "repo": "github.com/acme/app",
                "commit": "0123abcd",
                "ci_run": "0190f0a0-0000-7000-8000-000000000009"
            }),
            "the manifest's target filled in beside what the caller said"
        );
        assert_eq!(out["options"]["env"]["GIT_SHA"], "0123abc");
        assert_eq!(
            out["options"]["secret_env"]["SQL_PASSWORD"],
            "WAREHOUSE_PROD_PASSWORD"
        );

        // What comes out is an envelope every `state` surface takes.
        let envelope: PlanEnvelope = serde_json::from_value(out).expect("an ordinary envelope");
        assert_eq!(compile(&envelope).unwrap().tasks.len(), 1);
    }

    #[test]
    fn assemble_refuses_what_would_fail_later() {
        let m = good();
        let err = |plan: serde_json::Value, tags: &[String], env: &[(String, String)]| {
            assemble(&m, None, plan, tags, env, Provenance::default(), None)
                .unwrap_err()
                .to_string()
        };
        assert!(err(serde_json::json!({"plan": plan_with_sql()}), &[], &[])
            .contains("already an envelope"));
        assert!(err(serde_json::json!({"models": 5}), &[], &[])
            .starts_with("not a planner PlanResponse"));
        assert!(
            err(plan_with_sql(), &["sha:0123".into()], &[]).starts_with("--tag: tag `sha:0123`")
        );
        assert!(
            err(plan_with_sql(), &[], &[("SQL_MODE".into(), "exec".into())])
                .contains("already set by the manifest")
        );
        assert!(
            err(plan_with_sql(), &[], &[("SQL_PASSWORD".into(), "x".into())])
                .contains("already set by the manifest")
        );
        assert!(
            err(plan_with_sql(), &[], &[("1X".into(), "x".into())]).contains("not a variable name")
        );

        // The manifest uses {{ sql }}, so a plan made without --sql cannot run.
        let no_sql = serde_json::json!({"models": [{"name": "m", "reason": "directly_changed", "unit": "full_model"}]});
        assert!(err(no_sql, &[], &[]).contains("carries no runnable SQL"));

        let failed =
            serde_json::json!({"models": [], "error": {"code": "parse", "message": "bad sql"}});
        assert!(err(failed, &[], &[]).contains("planner failed [parse]"));
    }

    #[test]
    fn assemble_lets_an_empty_plan_through() {
        let out = assemble(
            &good(),
            None,
            serde_json::json!({"models": []}),
            &[],
            &[],
            Provenance::default(),
            None,
        )
        .expect("nothing to rebuild is fine");
        assert_eq!(out["plan"]["models"], serde_json::json!([]));
    }

    #[test]
    fn a_restatement_is_tagged_and_says_so() {
        let out = assemble(
            &good(),
            None,
            plan_with_sql(),
            &[],
            &[],
            Provenance {
                kind: PlanKind::Restate,
                ..Default::default()
            },
            None,
        )
        .expect("assembles");
        assert_eq!(
            out["options"]["tags"],
            serde_json::json!(["state-plan", "target.prod", "state-restate"])
        );
        assert_eq!(out["provenance"]["kind"], "restate");
        assert_eq!(out["provenance"]["target"], "prod");
    }

    #[test]
    fn provenance_values_are_the_shapes_they_name() {
        let with = |p: Provenance| {
            assemble(&good(), None, plan_with_sql(), &[], &[], p, None)
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        for good_one in [
            Provenance {
                commit: Some("30b92cd".into()),
                ..Default::default()
            },
            Provenance {
                commit: Some("A".repeat(40)),
                ..Default::default()
            },
            Provenance {
                repo: Some("gitlab.com/group/sub/project".into()),
                ..Default::default()
            },
            Provenance {
                repo: Some("git.acme.com:3000/team/app".into()),
                ..Default::default()
            },
            Provenance {
                ci_run: Some("0190f0a0-0000-7000-8000-000000000009".into()),
                ..Default::default()
            },
        ] {
            assert!(with(good_one.clone()).is_ok(), "{good_one:?}");
        }
        for (bad, says) in [
            (
                Provenance {
                    commit: Some("main".into()),
                    ..Default::default()
                },
                "--commit `main` is not a commit",
            ),
            (
                Provenance {
                    commit: Some("abc".into()),
                    ..Default::default()
                },
                "is not a commit",
            ),
            (
                Provenance {
                    repo: Some("acme/app".into()),
                    ..Default::default()
                },
                "is not `host/owner/name`",
            ),
            (
                Provenance {
                    repo: Some("github.com/acme".into()),
                    ..Default::default()
                },
                "is not `host/owner/name`",
            ),
            (
                Provenance {
                    repo: Some("github.com/acme/../x".into()),
                    ..Default::default()
                },
                "is not `host/owner/name`",
            ),
            (
                Provenance {
                    repo: Some("https://github.com/acme/app".into()),
                    ..Default::default()
                },
                "is not `host/owner/name`",
            ),
            (
                Provenance {
                    repo: Some("git.acme.com:70000/a/b".into()),
                    ..Default::default()
                },
                "is not `host/owner/name`",
            ),
            (
                Provenance {
                    ci_run: Some("a/b".into()),
                    ..Default::default()
                },
                "--ci-run `a/b` is not a run id",
            ),
        ] {
            let e = with(bad.clone()).expect_err(&format!("{bad:?}"));
            assert!(e.contains(says), "{bad:?}: {e}");
        }
    }

    #[test]
    fn edit_distance_counts_edits() {
        assert_eq!(edit_distance("optons", "options"), 1);
        assert_eq!(edit_distance("kitten", "sitting"), 3);
        assert_eq!(edit_distance("modle", "model"), 1, "a swap is one slip");
        assert_eq!(edit_distance("", "abc"), 3);
        assert_eq!(nearest("secrets", &["secret_env", "env"]), None);
    }
}
