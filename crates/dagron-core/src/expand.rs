//! Template expansion: turn a workflow that *calls other workflows*
//! into a flat, leaf-only DAG the engine can run unchanged.
//!
//! A [`DagSpec`] may declare reusable sub-DAGs under `templates:` and invoke them
//! from a task via `template:` (+ `arguments:`). The expander rewrites every such
//! **call task** into the template's tasks, so by the time [`crate::dag::DagGraph`]
//! builds the graph there are only **leaf tasks** (each with a `command`). Because
//! expansion happens at run-creation time, the reconcile loop, claim path, and
//! executors need no changes — a sub-workflow is just a bigger DAG.
//!
//! Supported patterns (see `examples/templates/`):
//!   * **call / DAG-of-DAGs** — a task runs a template instead of a container.
//!   * **parameters** — `{{ name }}` substitution; template scope is isolated, fed
//!     by the caller's `arguments` over the template's `parameters` defaults.
//!   * **fan-out / map** — `with_items` (literal list) or `with_param` (a param
//!     holding a JSON array); `{{ item }}` / `{{ item.key }}` / `{{ index }}`.
//!   * **recursion** — a template calls itself with changed arguments; a `when:`
//!     guard provides the base case, and a depth cap is the safety net.
//!   * **conditional** — `when: "{{ x }} > 0"` skips a task (and its sub-DAG).
//!
//! ## Dependency rewiring
//! Each task expands to a set of output tasks with two boundary sets: **roots**
//! (no internal dependency — they inherit the call's external `depends_on`) and
//! **exits** (nothing internal depends on them — the call's dependents attach
//! here). This keeps ordering correct across arbitrarily nested expansions.

use crate::dag::{DagSpec, TaskSpec, TemplateSpec};
use anyhow::{bail, Result};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Safety net against runaway / non-terminating recursion. A `when:` guard is the
/// intended base case; this just bounds a buggy one instead of OOMing.
const MAX_DEPTH: usize = 64;
/// Bound the total expanded task count so a fan-out × recursion blow-up fails
/// loudly rather than exhausting memory.
///
/// This is the ceiling, not a recommendation. `expand()` materialises the WHOLE
/// graph in memory before anything reaches the database, so a single run near
/// this bound costs far more than the engine's idle footprint — and admission
/// counts runs, so it passes the valve as a "1". A hosted plane, or any operator
/// who would rather refuse a runaway fan-out than absorb it, should lower this.
const MAX_TASKS: usize = 100_000;

/// The effective per-run task ceiling: `DAGRON_MAX_TASKS_PER_RUN` when set to a
/// positive value, else [`MAX_TASKS`].
///
/// Read per expansion rather than cached, so an operator can lower it on a
/// restart without a rebuild. Values above the compiled ceiling are refused
/// rather than honoured — this knob exists to tighten the bound, and letting it
/// widen one that exists to prevent an OOM would defeat the point.
pub fn max_tasks_per_run() -> usize {
    std::env::var("DAGRON_MAX_TASKS_PER_RUN")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0 && n <= MAX_TASKS)
        .unwrap_or(MAX_TASKS)
}

/// Where an expansion stopped because it passed the task rows it was given
/// room for: what `MAX_INFLIGHT_TASKS` leaves of its cap once those in
/// flight are counted (SCALE_ROADMAP 0.6). Not a fault in the spec: the same
/// run may fit once some of those in flight have finished. Expansion stops
/// as soon as it passes the room, so a run far larger than it is refused
/// having built no more than the room's worth of tasks, where it was built
/// whole first and refused after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PastTheRoom {
    /// The task rows there was room for.
    pub room: usize,
}

impl std::fmt::Display for PastTheRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the run expands past the {} task rows there is room for", self.room)
    }
}

impl std::error::Error for PastTheRoom {}

/// What an expansion may still build: tasks under the per-run ceiling
/// ([`max_tasks_per_run`]), and, where a room is given, task rows under it.
/// A `gang:` task is one task and `size` rows, as [`crate::dag::DagGraph::task_row_count`]
/// counts it.
struct Budget {
    tasks: usize,
    rows: Option<usize>,
    room: usize,
}

impl Budget {
    fn new(room: Option<usize>) -> Budget {
        Budget {
            tasks: max_tasks_per_run(),
            rows: room,
            room: room.unwrap_or(0),
        }
    }

    /// Take one leaf task from the budget, or say which bound it passes.
    fn take(&mut self, task: &TaskSpec) -> Result<()> {
        if self.tasks == 0 {
            bail!(
                "expansion exceeded {} tasks (fan-out × recursion blow-up?)",
                max_tasks_per_run()
            );
        }
        if let Some(rows) = &mut self.rows {
            let these = task.gang.as_ref().map_or(1, |g| g.size as usize);
            if *rows < these {
                return Err(PastTheRoom { room: self.room }.into());
            }
            *rows -= these;
        }
        self.tasks -= 1;
        Ok(())
    }
}

/// Result of expanding one task (or a list of tasks): the produced leaf tasks
/// plus the boundary node-name sets used to rewire dependencies.
struct Expanded {
    /// Output task names with no *internal* dependency — they receive the caller's
    /// external `depends_on`.
    roots: Vec<String>,
    /// Output task names nothing internal depends on — the caller's dependents
    /// attach to these.
    exits: Vec<String>,
    /// The fully-wired leaf tasks (root nodes have empty `depends_on`, to be
    /// filled by the enclosing list).
    tasks: Vec<TaskSpec>,
}

impl Expanded {
    fn empty() -> Self {
        Self { roots: vec![], exits: vec![], tasks: vec![] }
    }
}

/// Expand all template calls in `spec` into a flat, leaf-only [`DagSpec`].
pub fn expand(spec: DagSpec) -> Result<DagSpec> {
    expand_within(spec, None)
}

/// [`expand`], stopping with [`PastTheRoom`] as soon as the run's task rows
/// pass `room`, where one is given.
pub fn expand_within(mut spec: DagSpec, room: Option<usize>) -> Result<DagSpec> {
    if !spec.uses.is_empty() {
        bail!(
            "`use: [{}]` was not resolved — template libraries are imported by dagron-api when a \
             workflow is saved or run; this path does not resolve them. Paste the templates into \
             this spec, or submit it through the API",
            spec.uses.join(", ")
        );
    }
    // task_defaults (the DRY block): fold into every task — top level and
    // inside each template — before anything expands, so per-task overrides
    // and template parameters behave identically with or without defaults.
    if let Some(defaults) = spec.task_defaults.take() {
        apply_task_defaults(&mut spec.tasks, &defaults);
        for t in &mut spec.templates {
            apply_task_defaults(&mut t.tasks, &defaults);
        }
    }

    let mut templates: BTreeMap<String, &TemplateSpec> = BTreeMap::new();
    for t in &spec.templates {
        if templates.insert(t.name.clone(), t).is_some() {
            bail!("duplicate template name '{}'", t.name);
        }
    }

    let mut budget = Budget::new(room);
    let mut e = expand_list(&spec.tasks, "", &spec.parameters, 0, &templates, &mut budget)?;

    wire_hooks(&mut e.tasks)?;

    Ok(DagSpec {
        name: spec.name,
        parameters: BTreeMap::new(),
        // Enforced on the raw spec before expansion (`DagSpec::check_params`);
        // the expanded spec has no parameters left for it to describe.
        param_schema: BTreeMap::new(),
        templates: vec![],
        uses: vec![],
        tags: spec.tags,
        team: spec.team.as_deref().map(|t| substitute(t, &spec.parameters)),
        run_timeout_secs: spec.run_timeout_secs,
        max_active_runs: spec.max_active_runs,
        when_full: spec.when_full,
        concurrency_key: spec.concurrency_key.as_deref().map(|k| substitute(k, &spec.parameters)),
        // Carried through, not consumed here. The local `budget` above is the
        // operator's global anti-blowup ceiling (DAGRON_MAX_TASKS_PER_RUN), and
        // the in-flight room where one is given; this
        // is the *author's* declared ceiling for this workflow, and it is
        // checked against the expanded result in `DagGraph::from_spec`.
        budget: spec.budget,
        deadline: spec.deadline,
        notify: spec.notify,
        result_from: spec.result_from,
        runner_class: spec.runner_class,
        environment: spec.environment,
        task_defaults: None,
        on_datasets: spec.on_datasets,
        datasets_mode: spec.datasets_mode,
        tasks: e.tasks,
    })
}

/// Merge [`TaskDefaults`] into each task. Optional fields fill only when the
/// task left them unset; `max_attempts`/`retry_delay_secs`/`priority` fill only
/// when the task carries the built-in default (1 / 0 / 0); default `env` vars are
/// prepended so a same-named task var shadows them (last write wins at the executor).
fn apply_task_defaults(tasks: &mut [TaskSpec], d: &crate::dag::TaskDefaults) {
    for t in tasks.iter_mut() {
        if t.max_attempts == 1 {
            if let Some(v) = d.max_attempts {
                t.max_attempts = v;
            }
        }
        if t.retry_delay_secs == 0 {
            if let Some(v) = d.retry_delay_secs {
                t.retry_delay_secs = v;
            }
        }
        if t.retry_max_delay_secs.is_none() {
            t.retry_max_delay_secs = d.retry_max_delay_secs;
        }
        if t.retry_on_timeout.is_none() {
            t.retry_on_timeout = d.retry_on_timeout;
        }
        // Per class, not wholesale (see TaskDefaults::retry_budgets): the task
        // wins for the classes it names and inherits the rest. Merging
        // all-or-nothing would let a task that overrides `nan-loss` silently
        // drop the workflow's `gpu-ecc` budget — the exact failure this
        // feature exists to prevent.
        for (class, budget) in &d.retry_budgets {
            t.retry_budgets.entry(class.clone()).or_insert(*budget);
        }
        if t.timeout_secs.is_none() {
            t.timeout_secs = d.timeout_secs;
        }
        // Not onto a step task: the step names its own image, and a
        // workflow's default image (python:3.12, say) is not one it runs in.
        if t.docker_image.is_none() && t.step.is_none() {
            t.docker_image = d.docker_image.clone();
        }
        // Not onto a template call: a call hands its template its arguments
        // and nothing else, and the template's own tasks take the default
        // themselves, below in [`expand`]. Leaving the call without it is what
        // lets a policy a call states for itself be told apart, and refused.
        if t.image_pull_policy.is_none() && t.template.is_none() {
            t.image_pull_policy = d.image_pull_policy;
        }
        if t.runner_class.is_none() {
            t.runner_class = d.runner_class.clone();
        }
        if t.priority == 0 {
            if let Some(v) = d.priority {
                t.priority = v;
            }
        }
        if t.pool.is_none() {
            t.pool = d.pool.clone();
        }
        if !d.env.is_empty() {
            let mut env = d.env.clone();
            env.append(&mut t.env);
            t.env = env;
        }
    }
}

/// Wire lifecycle-hook tasks (fast-win #11): a `hook:` task is auto-wired to
/// depend on every non-hook task and given the trigger rule its hook implies —
/// `on_exit` → `all_done` (a finalizer that runs whatever happened),
/// `on_failure` → `one_failed` (runs only if some task failed). This makes hooks
/// pure sugar over the existing dependency + trigger-rule machinery.
fn wire_hooks(tasks: &mut [TaskSpec]) -> Result<()> {
    let non_hook: Vec<String> =
        tasks.iter().filter(|t| t.hook.is_none()).map(|t| t.name.clone()).collect();
    for t in tasks.iter_mut() {
        let Some(hook) = t.hook.clone() else { continue };
        let rule = match hook.as_str() {
            "on_exit" => "all_done",
            "on_failure" => "one_failed",
            other => bail!("task '{}' has invalid hook '{other}' (expected on_exit or on_failure)", t.name),
        };
        // Depend on every non-hook task (not on other hooks, so hooks run in
        // parallel at the end); its trigger_rule decides whether it fires.
        t.depends_on = non_hook.iter().filter(|n| **n != t.name).cloned().collect();
        t.trigger_rule = Some(rule.to_string());
    }
    Ok(())
}

/// Rewrite `{{ tasks.<from>.output }}` to `{{ tasks.<to>.output }}` for each
/// entry of `renamed`, leaving every other placeholder as written.
fn rename_output_refs(cond: &str, renamed: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(cond.len());
    let mut rest = cond;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            out.push_str(&rest[start..]);
            return out;
        };
        let key = after[..end].trim();
        match key
            .strip_prefix("tasks.")
            .and_then(|k| k.strip_suffix(".output"))
            .and_then(|name| renamed.get(name))
        {
            Some(to) => {
                out.push_str("{{ tasks.");
                out.push_str(to);
                out.push_str(".output }}");
            }
            None => out.push_str(&rest[start..start + 2 + end + 2]),
        }
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    out
}

/// Expand a list of sibling tasks, wiring their inter-dependencies.
fn expand_list(
    tasks: &[TaskSpec],
    prefix: &str,
    ctx: &BTreeMap<String, String>,
    depth: usize,
    templates: &BTreeMap<String, &TemplateSpec>,
    budget: &mut Budget,
) -> Result<Expanded> {
    // Expand each task on its own first (deps wired in a second pass).
    let mut per: BTreeMap<String, Expanded> = BTreeMap::new();
    let mut order: Vec<String> = Vec::with_capacity(tasks.len());
    for t in tasks {
        if per.contains_key(&t.name) {
            bail!("duplicate task name '{}'", t.name);
        }
        let e = expand_one(t, prefix, ctx, depth, templates, budget)?;
        order.push(t.name.clone());
        per.insert(t.name.clone(), e);
    }

    // Names that are depended on by some sibling — used to compute list exits.
    let mut depended: BTreeSet<&str> = BTreeSet::new();
    for t in tasks {
        for d in &t.depends_on {
            depended.insert(d.as_str());
        }
    }

    let mut out_tasks: Vec<TaskSpec> = Vec::new();
    let mut list_roots: Vec<String> = Vec::new();
    let mut list_exits: Vec<String> = Vec::new();

    // A runtime `{{ tasks.X.output }}` names X as authored in this list. Inside
    // a template X is renamed on expansion (`<call>.X`), so point the reference
    // at the row X became. Only a sibling that expanded to exactly one row has
    // a single answer; at the top level the name is unchanged and this is a
    // no-op.
    let renamed: BTreeMap<String, String> = per
        .iter()
        .filter_map(|(name, e)| match e.exits.as_slice() {
            [only] if only != name => Some((name.clone(), only.clone())),
            _ => None,
        })
        .collect();

    for t in tasks {
        // External deps for this task = the exit nodes of each sibling it depends on.
        let mut dep_exits: Vec<String> = Vec::new();
        for d in &t.depends_on {
            let de = per.get(d).ok_or_else(|| {
                anyhow::anyhow!("task '{}' depends on unknown task '{}'", t.name, d)
            })?;
            dep_exits.extend(de.exits.iter().cloned());
        }

        let e = &per[&t.name];
        let rootset: BTreeSet<&str> = e.roots.iter().map(String::as_str).collect();
        for task in &e.tasks {
            let mut task = task.clone();
            if rootset.contains(task.name.as_str()) {
                task.depends_on = dep_exits.clone();
            }
            // Leaves authored in this list only: a call's inner tasks were
            // rewritten against their own list, and template scope is isolated.
            if t.template.is_none() && !renamed.is_empty() {
                if let Some(w) = &task.when {
                    task.when = Some(rename_output_refs(w, &renamed));
                }
                // And the task an `env_from` names, the same way.
                for from in &mut task.env_from {
                    if let Some(row) = renamed.get(&from.task) {
                        from.task = row.clone();
                    }
                }
                // And the producer a fan-out counted at run time reads.
                if let Some(row) = task.with_output_of.as_ref().and_then(|p| renamed.get(p)) {
                    task.with_output_of = Some(row.clone());
                }
            }
            out_tasks.push(task);
        }

        if t.depends_on.is_empty() {
            list_roots.extend(e.roots.iter().cloned());
        }
        if !depended.contains(t.name.as_str()) {
            list_exits.extend(e.exits.iter().cloned());
        }
    }

    Ok(Expanded { roots: list_roots, exits: list_exits, tasks: out_tasks })
}

/// Expand a single task into leaf tasks, handling fan-out, conditionals, and
/// template calls (recursively).
fn expand_one(
    task: &TaskSpec,
    prefix: &str,
    ctx: &BTreeMap<String, String>,
    depth: usize,
    templates: &BTreeMap<String, &TemplateSpec>,
    budget: &mut Budget,
) -> Result<Expanded> {
    let is_call = task.template.is_some();
    if task.with.is_some() && task.step.is_none() {
        bail!("task '{}' sets `with:` but no `step:` — `with:` configures the step a task names", task.name);
    }
    // A step task (`step: csv-clean`) is a leaf whose command the step
    // supplies, so it too is exempt from the command/template rule, and is
    // nothing else at the same time.
    if let Some(step) = &task.step {
        if is_call || task.runs_no_command() {
            bail!(
                "task '{}' runs the step '{step}', so it cannot also be a `template` call or a \
                 `type:` task",
                task.name
            );
        }
        if !task.command.is_empty() {
            bail!("task '{}' cannot set a `command`: the step '{step}' supplies it", task.name);
        }
    } else if task.is_approval() {
    // An approval gate (#19) is a leaf that carries no command — it waits for a
    // human — so it is exempt from the "exactly one of command/template" rule
    // (but it still may not be a template call).
        if is_call {
            bail!("approval task '{}' cannot also be a `template` call", task.name);
        }
        if !task.command.is_empty() {
            bail!("approval task '{}' cannot set a `command` (it waits for a human)", task.name);
        }
    } else if task.is_workflow() {
        // A sub-workflow trigger (#23) is a leaf that carries no command — it runs
        // a child workflow — so it is likewise exempt from the command/template rule.
        if is_call {
            bail!("sub-workflow task '{}' cannot also be a `template` call", task.name);
        }
        if !task.command.is_empty() {
            bail!("sub-workflow task '{}' cannot set a `command` (it triggers a workflow)", task.name);
        }
    } else if task.is_wait() {
        // A wait sensor (#27) is a commandless leaf that defers on a timer.
        if is_call {
            bail!("wait task '{}' cannot also be a `template` call", task.name);
        }
        if !task.command.is_empty() {
            bail!("wait task '{}' cannot set a `command` (it defers on a timer)", task.name);
        }
    } else if task.is_agent() {
        // A message to an agent is a commandless leaf the engine sends and
        // parks on.
        if is_call {
            bail!("agent task '{}' cannot also be a `template` call", task.name);
        }
        if !task.command.is_empty() {
            bail!("agent task '{}' cannot set a `command` (it messages an agent)", task.name);
        }
    } else if is_call != task.command.is_empty() {
        bail!(
            "task '{}' must set exactly one of `command` (leaf) or `template` (call)",
            task.name
        );
    }
    // `defer:` belongs to the leaf that submits, and [`build_leaf`] reads it off
    // the template's task — so a `defer:` written on the *call* is dropped on the
    // floor. Refuse it rather than expand a workflow whose deferral silently is
    // not there: the author would get a task that runs its command and succeeds
    // immediately, which reads as a working submit.
    //
    // A template that should defer says so on its own leaf, where it survives
    // expansion and where "which task submits" has an answer.
    if is_call && task.defer.is_some() {
        bail!(
            "task '{}' cannot set `defer:` on a `template:` call — a call expands into the \
             template's tasks, so the deferral has no leaf to attach to and would be dropped. \
             Put `defer:` on the template's own submitting task instead",
            task.name
        );
    }
    // `image_pull_policy:` on a call would be dropped the same way, and it is
    // the one executor setting whose loss is not just a surprise: a call that
    // says `never` would have its template's tasks pull under the default.
    // Only a policy the call states itself gets here: `task_defaults` does not
    // put one on a call ([`apply_task_defaults`]).
    if is_call && task.image_pull_policy.is_some() {
        bail!(
            "task '{}' cannot set `image_pull_policy:` on a `template:` call — a call expands \
             into the template's tasks, so the policy would reach none of them. Set it on the \
             template's own tasks, or for the whole workflow in `task_defaults`",
            task.name
        );
    }
    // `repeat:` on a call is the same silent drop as `defer:` above, and for the
    // same reason: `expand_call` replaces the call with the template's tasks and
    // the call's own fields go with it, so the loop never reaches a row anything
    // evaluates. Nothing downstream can catch it either — post-expansion
    // validation runs on leaves, by which point the field is gone — so the
    // rejection has to be here.
    //
    // Left silent this reads as a working workflow that quietly ran its body
    // once, which is the failure mode `dag.rs` already refuses to allow for
    // `repeat` on an approval or a sensor.
    if is_call && task.repeat.is_some() {
        bail!(
            "task '{}' cannot set `repeat:` on a `template:` call — a call expands into the \
             template's tasks, so the loop has no leaf to attach to and would be dropped. \
             Loop the template's own task, or fan the call out with `with_items:` to run the \
             sub-DAG more than once",
            task.name
        );
    }
    // `forge_token:` on a call is dropped the same way: the call's fields go
    // with it when it expands, and the token would reach no task.
    if is_call && task.forge_token.is_some() {
        bail!(
            "task '{}' cannot set `forge_token:` on a `template:` call — a call expands into \
             the template's tasks, so the token would reach none of them. Set it on the \
             template's own command task",
            task.name
        );
    }
    // `privileged:` likewise: no container of the template's tasks would be
    // privileged, and the job would fail inside one saying nothing of why.
    if is_call && task.privileged {
        bail!(
            "task '{}' cannot set `privileged:` on a `template:` call — a call expands into \
             the template's tasks, so no container of them would be privileged. Set it on \
             the template's own command task",
            task.name
        );
    }
    if task.with_items.is_some() && task.with_param.is_some() {
        bail!("task '{}' sets both with_items and with_param", task.name);
    }
    // The runtime fan-out's shape rules live here rather than in
    // `dag::from_spec`, which validates the **expanded** graph: a task that set
    // both `with_items` and `with_output_of` has already been fanned out by the
    // time that validator runs, and the leaf it inspects no longer carries
    // `with_items` — so the conflict would be invisible exactly where it
    // matters. Checked before anything resolves, like every other guard above.
    if task.with_output_of.is_some() {
        if task.with_items.is_some() || task.with_param.is_some() {
            bail!(
                "task '{}' sets with_output_of together with with_items/with_param — a task \
                 fans out from one source",
                task.name
            );
        }
        if is_call {
            bail!(
                "task '{}' cannot set `with_output_of` on a `template:` call — a call expands \
                 into the template's tasks, so there is no row to fan out at run time. Fan out \
                 a leaf inside the template, or use `with_items:` on the call, which is \
                 resolved at expansion",
                task.name
            );
        }
        if task.gang.is_some() {
            bail!(
                "task '{}' cannot combine `with_output_of` with `gang` — a gang's size has to \
                 be known before it is claimed",
                task.name
            );
        }
        if !matches!(task.task_type.as_deref(), None | Some("task")) {
            bail!(
                "task '{}' cannot combine `with_output_of` with `type: {}` — a runtime fan-out \
                 substitutes {{{{ item }}}} into a command",
                task.name,
                task.task_type.as_deref().unwrap_or("task")
            );
        }
    }
    if task.instance_key.is_some()
        && task.with_items.is_none()
        && task.with_param.is_none()
        && task.with_output_of.is_none()
    {
        bail!(
            "task '{}' sets instance_key without with_items/with_param/with_output_of \
             (nothing to label)",
            task.name
        );
    }

    // Resolve the fan-out items: None ⇒ a single (un-indexed) instance.
    let items: Vec<Option<Value>> = resolve_items(task, ctx)?;
    let fanned = task.with_items.is_some() || task.with_param.is_some();
    // A fan-out over an empty list produces zero tasks, which would silently
    // unblock anything depending on it (the dependent gets no predecessors).
    // Surface it instead of corrupting the dependency chain.
    if fanned && items.is_empty() {
        bail!(
            "task '{}' fans out over an empty list (with_items/with_param resolved to [])",
            task.name
        );
    }

    let mut acc = Expanded::empty();
    let mut seen_labels: BTreeSet<String> = BTreeSet::new();
    for (i, item) in items.into_iter().enumerate() {
        // Per-instance scope: the caller ctx plus item/index bindings.
        let mut inst_ctx = ctx.clone();
        if let Some(item) = &item {
            bind_item(&mut inst_ctx, item);
            inst_ctx.insert("index".to_string(), i.to_string());
        }

        // Conditional guard. Two flavors, told apart by what the condition
        // references after parameter substitution:
        //  * expansion-time (the recursion base case): fully resolvable from
        //    parameters — evaluated here, false ⇒ the instance never exists;
        //  * runtime: still references `{{ tasks.<name>.output }}` — carried
        //    onto the leaf verbatim and evaluated by the engine when the task
        //    becomes ready, so an upstream's *result* can branch the DAG.
        let mut runtime_when: Option<String> = None;
        if let Some(cond) = &task.when {
            let mut resolved = substitute(cond, &inst_ctx);
            // In an `and` chain, the parts that name no task output are known
            // now: a false one drops the instance, true ones fall away, and only
            // the runtime parts are left for the engine. (An `or` anywhere keeps
            // the whole condition for runtime; splitting it would change it.)
            if when_refs_task_outputs(&resolved) && split_word(&resolved, "or").len() == 1 {
                let parts = split_word(&resolved, "and");
                if parts.len() > 1 {
                    let mut runtime_parts = Vec::new();
                    let mut keep = true;
                    for part in parts {
                        if when_refs_task_outputs(part) {
                            runtime_parts.push(part.to_string());
                        } else if !eval_when(part)? {
                            keep = false;
                        }
                    }
                    if !keep {
                        continue;
                    }
                    resolved = runtime_parts.join(" and ");
                }
            }
            if when_refs_task_outputs(&resolved) {
                if is_call {
                    bail!(
                        "task '{}': a runtime `when` (referencing tasks.*.output) is only \
                         supported on leaf tasks, not template calls",
                        task.name
                    );
                }
                runtime_when = Some(resolved);
            } else if !eval_when(&resolved)? {
                continue; // skip this instance entirely
            }
        }

        let base = if fanned {
            // Human-readable instance label (`instance_key`) over the bare
            // fan-out index when the author asked for one.
            let label = match &task.instance_key {
                Some(key) => {
                    let label = sanitize_label(&substitute(key, &inst_ctx));
                    if label.is_empty() {
                        bail!(
                            "task '{}' instance_key '{}' rendered empty for item {} \
                             (after sanitizing to [A-Za-z0-9_.-])",
                            task.name,
                            key,
                            i
                        );
                    }
                    if !seen_labels.insert(label.clone()) {
                        bail!(
                            "task '{}' instance_key '{}' rendered duplicate label '{}' \
                             — labels must be unique within the fan-out",
                            task.name,
                            key,
                            label
                        );
                    }
                    label
                }
                None => i.to_string(),
            };
            format!("{prefix}{}.{}", task.name, label)
        } else {
            format!("{prefix}{}", task.name)
        };

        let inst = if is_call {
            expand_call(task, &base, &inst_ctx, depth, templates, budget)?
        } else {
            budget.take(task)?;
            let mut leaf = build_leaf(task, &base, &inst_ctx, runtime_when.clone());
            // Checked here, with this instance's values filled in: a recipe
            // passed into a template as an argument only exists now.
            crate::steps::into_leaf(&mut leaf)
                .map_err(|e| crate::steps::StepError(format!("task '{base}': {e}")))?;
            Expanded { roots: vec![base.clone()], exits: vec![base], tasks: vec![leaf] }
        };
        acc.roots.extend(inst.roots);
        acc.exits.extend(inst.exits);
        acc.tasks.extend(inst.tasks);
    }
    Ok(acc)
}

/// The rows a `with_output_of: <producer>` reads, chosen from the consumer's
/// own **expanded** `depends_on`.
///
/// The producer may have been fanned out itself, in which case there is no row
/// called `<producer>` at all — expansion replaced it with `<producer>.0`,
/// `<producer>.1`, … and rewired this task's `depends_on` onto exactly those
/// rows. That rewiring is the answer: the consumer's dependency list already
/// names the producer's rows, precisely, with no pattern to match against the
/// rest of the run and no chance of picking up an unrelated task that happens
/// to share a prefix.
///
/// Exact match wins over the prefix. A task name may legally contain a dot
/// (names are only bounded in length), so a workflow *could* have both `a` and
/// `a.b` as authored tasks; if this task depends on `a` itself, that is the
/// producer and `a.b` is a different task that merely sorts next to it.
///
/// Order is `depends_on` order, which expansion writes in instance order — so
/// the concatenated items come out `producer.0`'s first, then `producer.1`'s,
/// rather than in whatever order a string sort would give (`.0, .1, .10, .2`).
pub fn fanout_producer_rows<'a>(producer: &str, depends_on: &'a [String]) -> Vec<&'a str> {
    if let Some(exact) = depends_on.iter().find(|d| d.as_str() == producer) {
        return vec![exact.as_str()];
    }
    let prefix = format!("{producer}.");
    depends_on.iter().filter(|d| d.starts_with(&prefix)).map(|d| d.as_str()).collect()
}

/// One instance a runtime fan-out (`with_output_of:`) resolves to.
#[derive(Debug, Clone)]
pub struct FanoutInstance {
    /// `<barrier>.<label>` — the same naming `with_items:` produces, so a run
    /// view cannot tell which kind of fan-out it is looking at, which is the
    /// point.
    pub name: String,
    /// The leaf to insert, with `{{ item }}` already substituted.
    pub spec: TaskSpec,
}

/// Resolve a parked fan-out barrier into its instances from the producer's
/// output.
///
/// **Pure, and deliberately so.** This is the whole semantics of a runtime
/// fan-out — what counts as a list, how instances are named, what `{{ item }}`
/// binds to — with no database in sight, because the alternative is that
/// semantics living inside a sweep that can only be exercised against a live
/// datastore. The engine's sweep does the transaction; this decides the answer.
///
/// `producers` is one `(row name, trimmed stdout)` pair per producer row, in
/// `depends_on` order — usually one, but **N when the producer is itself
/// fanned out**. Their arrays are concatenated in that order, so chaining a
/// fan-out off a fan-out gives the union of what every instance found.
///
/// Empty output is **not** an error: at expansion an empty `with_items:` is an
/// authoring mistake and is refused, but at run time "there was nothing to
/// process" is a result, so an empty producer contributes no items and a run
/// where every producer is empty leaves the barrier to succeed with none. That
/// also means one skipped producer instance costs its share and nothing else.
pub fn fanout_instances(
    barrier: &TaskSpec,
    producers: &[(&str, &str)],
) -> Result<Vec<FanoutInstance>> {
    let mut items: Vec<Value> = Vec::new();
    for (row, output) in producers {
        let raw = output.trim();
        if raw.is_empty() {
            continue;
        }
        let parsed: Value = serde_json::from_str(raw).map_err(|e| {
            anyhow::anyhow!(
                "task '{}' fans out over '{}' output, which is not valid JSON: {e}",
                barrier.name,
                row,
            )
        })?;
        // Named by ROW, not by the authored producer: with a chained fan-out
        // the answer to "which one printed the bad thing" is the only useful
        // part of the message, and `regions` would name three of them.
        let arr = parsed.as_array().ok_or_else(|| {
            anyhow::anyhow!(
                "task '{}' fans out over '{}' output, which is {} rather than a JSON array",
                barrier.name,
                row,
                json_kind(&parsed),
            )
        })?;
        items.extend(arr.iter().cloned());
    }
    let items = &items;

    let mut seen_labels: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let mut inst_ctx: BTreeMap<String, String> = BTreeMap::new();
        bind_item(&mut inst_ctx, item);
        inst_ctx.insert("index".to_string(), i.to_string());

        // Same labelling rules as the expansion-time fan-out, held to the same
        // uniqueness: two instances with one name would be two rows a run view
        // cannot tell apart, and the duplicate is far likelier here — the
        // labels come from data rather than from a list the author wrote.
        let label = match &barrier.instance_key {
            Some(key) => {
                let label = sanitize_label(&substitute(key, &inst_ctx));
                if label.is_empty() {
                    bail!(
                        "task '{}' instance_key '{}' rendered empty for item {i} \
                         (after sanitizing to [A-Za-z0-9_.-])",
                        barrier.name,
                        key
                    );
                }
                if !seen_labels.insert(label.clone()) {
                    bail!(
                        "task '{}' instance_key '{}' rendered duplicate label '{}' — \
                         labels must be unique within the fan-out",
                        barrier.name,
                        key,
                        label
                    );
                }
                label
            }
            None => i.to_string(),
        };

        let name = format!("{}.{label}", barrier.name);
        let mut spec = build_leaf(barrier, &name, &inst_ctx, None);
        // An instance is an ordinary task. Carrying either of these forward
        // would make it fan out again — an infinite regress whose first
        // iteration looks like it worked.
        spec.with_output_of = None;
        spec.instance_key = None;
        out.push(FanoutInstance { name, spec });
    }
    Ok(out)
}

/// What a non-array JSON value is, for an error message that says what it got
/// rather than only what it wanted.
fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// Expand a `template:` call into its sub-DAG with an isolated parameter scope.
fn expand_call(
    task: &TaskSpec,
    base: &str,
    inst_ctx: &BTreeMap<String, String>,
    depth: usize,
    templates: &BTreeMap<String, &TemplateSpec>,
    budget: &mut Budget,
) -> Result<Expanded> {
    if depth + 1 > MAX_DEPTH {
        bail!(
            "template recursion exceeded depth {MAX_DEPTH} at task '{}' (missing a `when:` base case?)",
            task.name
        );
    }
    let name = task.template.as_deref().unwrap();
    let tmpl = templates
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("task '{}' calls unknown template '{}'", task.name, name))?;

    // Isolated scope: template parameter defaults, overridden by the caller's
    // arguments (themselves resolved in the caller's scope).
    let mut call_ctx: BTreeMap<String, String> = tmpl.parameters.clone();
    for (k, v) in &task.arguments {
        call_ctx.insert(k.clone(), substitute(v, inst_ctx));
    }

    let sub_prefix = format!("{base}.");
    expand_list(&tmpl.tasks, &sub_prefix, &call_ctx, depth + 1, templates, budget)
}

/// Materialize a leaf task with all string fields substituted in `ctx`.
/// `runtime_when` is a `when:` condition still referencing task outputs —
/// persisted on the leaf for the engine's readiness-time evaluation.
fn build_leaf(
    task: &TaskSpec,
    name: &str,
    ctx: &BTreeMap<String, String>,
    runtime_when: Option<String>,
) -> TaskSpec {
    TaskSpec {
        name: name.to_string(),
        command: task.command.iter().map(|a| substitute(a, ctx)).collect(),
        depends_on: vec![], // wired by the enclosing list
        input: task.input.clone(),
        trigger_rule: task.trigger_rule.clone(),
        hook: task.hook.clone(),
        allow_failure: task.allow_failure,
        task_type: task.task_type.clone(),
        // Sub-workflow trigger target (#23) survives onto the leaf.
        workflow: task.workflow.clone(),
        // Wait-sensor config (#27) survives onto the leaf; every field may
        // template, so a sensor can reference `{{ params.* }}` uniformly —
        // a `for:` that only resolved on some fields would be a nasty surprise.
        wait: task.wait.as_ref().map(|w| crate::dag::WaitSpec {
            wait_for: w.wait_for.as_ref().map(|f| substitute(f, ctx)),
            until: w.until.as_ref().map(|u| substitute(u, ctx)),
            url: w.url.as_ref().map(|u| substitute(u, ctx)),
            dataset: w.dataset.as_ref().map(|d| substitute(d, ctx)),
        }),
        // A message to an agent templates as a wait sensor does: its key and
        // every string of its message.
        agent: task.agent.as_ref().map(|a| a.substituted(ctx)),
        approval_timeout_secs: task.approval_timeout_secs,
        approval_on_timeout: task.approval_on_timeout.clone(),
        approval_message: task.approval_message.as_ref().map(|m| substitute(m, ctx)),
        approval_show: task.approval_show.iter().map(|s| substitute(s, ctx)).collect(),
        binds: task.binds.iter().map(|s| substitute(s, ctx)).collect(),
        approvers: task.approvers.iter().map(|s| substitute(s, ctx)).collect(),
        not_triggerer: task.not_triggerer,
        max_attempts: task.max_attempts,
        retry_delay_secs: task.retry_delay_secs,
        retry_max_delay_secs: task.retry_max_delay_secs,
        retry_on_timeout: task.retry_on_timeout,
        // Per-class budgets survive matrix/call expansion: every leaf of a
        // matrix inherits the same retry policy, or a fanned-out training
        // sweep would apply it to exactly one shard.
        retry_budgets: task.retry_budgets.clone(),
        timeout_secs: task.timeout_secs,
        docker_image: task.docker_image.as_ref().map(|s| substitute(s, ctx)),
        image_pull_policy: task.image_pull_policy,
        env: task
            .env
            .iter()
            .map(|e| crate::dag::EnvVar {
                name: e.name.clone(),
                value: substitute(&e.value, ctx),
                value_from: e.value_from.clone(),
            })
            .collect(),
        // As written, like the workflow's own: an environment's name is not a
        // template, so no parameter chooses which one a task reads.
        environment: task.environment.clone(),
        resources: task.resources.clone(),
        service_account: task.service_account.as_ref().map(|s| substitute(s, ctx)),
        // Substituted like docker_image so a template can parameterize its
        // class; validated post-expansion in DagGraph::from_spec.
        runner_class: task.runner_class.as_ref().map(|s| substitute(s, ctx)),
        // Fan-out instances inherit the parent task's dispatch priority.
        priority: task.priority,
        // …and its concurrency pool.
        pool: task.pool.clone(),
        // Memoization key is a template resolved now (so `{{ params.* }}` /
        // `{{ scheduled_time }}` bind per fire, making backfills reproducible).
        cache: task.cache.as_ref().map(|c| crate::dag::CacheSpec {
            key: substitute(&c.key, ctx),
            max_age_secs: c.max_age_secs,
        }),
        // `until` may reference workflow parameters ({{ threshold }} <= {{ output }});
        // resolve them now — only {{ output }}/{{ attempt }} are runtime keys.
        repeat: task.repeat.as_ref().map(|r| {
            let mut r = r.clone();
            r.until = substitute(&r.until, ctx);
            r
        }),
        // `defer` survives expansion with `kind` and `connection` substituted,
        // so a template can parameterize which backend a leaf submits to
        // (`kind: "{{ engine }}"`) the way `runner_class` already can. The two
        // numbers are not templated: they are budgets the author states, not
        // things a caller's argument should be able to rewrite.
        //
        // `connection` is substituted *before* the enterprise gate reads it, so
        // a templated connection name is refused by that gate in the open build
        // rather than slipping past it as an unresolved `{{ … }}` literal.
        defer: task.defer.as_ref().map(|d| {
            let mut d = d.clone();
            d.kind = substitute(&d.kind, ctx);
            d.connection = d.connection.as_ref().map(|c| substitute(c, ctx));
            // The http block templates where a task's own fields do: the URL and
            // header values carry `{{ params.* }}` / `{{ item }}` so a fan-out
            // can poll per-shard endpoints. `{{ handle }}` is NOT bound here and
            // survives verbatim — it is runtime state the engine fills at poll
            // time, exactly as `{{ output }}` reaches `repeat.until`.
            //
            // The predicates are substituted too, so a template can parameterize
            // the state it waits for; they were already parsed at validation, and
            // validation runs after expansion, so a substitution that breaks one
            // is still caught at submit.
            d.http = d.http.as_ref().map(|h| {
                let mut h = h.clone();
                h.url = substitute(&h.url, ctx);
                h.succeed_when = substitute(&h.succeed_when, ctx);
                h.fail_when = h.fail_when.as_ref().map(|f| substitute(f, ctx));
                h.error_from = h.error_from.as_ref().map(|e| substitute(e, ctx));
                for hdr in &mut h.headers {
                    hdr.value = substitute(&hdr.value, ctx);
                }
                if let Some(c) = &mut h.cancel {
                    c.url = substitute(&c.url, ctx);
                    c.body = c.body.as_ref().map(|b| substitute(b, ctx));
                }
                h
            });
            d
        }),
        // Gang membership survives expansion (a template's leaf may gang);
        // gang_member is engine-stamped at run creation, never authored.
        gang: task.gang.clone(),
        gang_member: None,
        // The trust envelope survives expansion unsubstituted: every field is a
        // fixed enum, bool or uid, and letting a template interpolate one would
        // make the privileges a task runs under depend on a caller's argument.
        isolation: task.isolation.clone(),
        // Every instance of a fan-out gets a workspace of its own, of the size
        // the task states; a size is a budget, not a caller's argument. Its
        // checkout is the run's: `{{ ci_sha }}` and its like are filled here,
        // and the result is checked with the rest of the spec.
        workspace: task.workspace.as_ref().map(|w| {
            let mut w = w.clone();
            if let Some(c) = &mut w.checkout {
                c.repository = substitute(&c.repository, ctx);
                c.commit = substitute(&c.commit, ctx);
            }
            // A cache's names are the run's too (an instance's item, a pull
            // request's base branch). A base that comes out empty is none: a
            // push has no base.
            for cache in &mut w.cache {
                cache.prefix = substitute(&cache.prefix, ctx);
                cache.paths = cache.paths.iter().map(|p| substitute(p, ctx)).collect();
                cache.key_files = cache.key_files.iter().map(|f| substitute(f, ctx)).collect();
                cache.restore_from = cache
                    .restore_from
                    .as_ref()
                    .map(|r| substitute(r, ctx))
                    .filter(|r| !r.trim().is_empty());
            }
            w
        }),
        // Each instance of a fan-out has services of its own, with the
        // run's parameters filled in as its image and command have them, and
        // checked with the rest of the spec as they are then.
        services: task
            .services
            .iter()
            .map(|service| service.filled(|text| substitute(text, ctx)))
            .collect(),
        // As written: it names a task and what is read of it, and nothing of
        // it is a template, so no parameter chooses which task a variable
        // is given from.
        env_from: task.env_from.clone(),
        // As written: an audience is a cloud's name for this installation's
        // runs, not a caller's argument.
        identity: task.identity.clone(),
        forge_token: task.forge_token.clone(),
        docker_daemon: task.docker_daemon,
        privileged: task.privileged,
        tokens: task.tokens,
        artifact_api: task.artifact_api,
        // Produced datasets template per instance (`{{ item }}` / `{{ params.* }}`),
        // so a fan-out can record per-shard dataset updates.
        produces: task.produces.iter().map(|u| substitute(u, ctx)).collect(),
        // A step task's, filled in; [`crate::steps::into_leaf`] then makes the
        // leaf ordinary.
        step: task.step.clone(),
        with: task.with.as_ref().map(|w| substitute_json(w, ctx)),
        // call-only fields never survive on a leaf; a runtime `when` (task
        // output refs) is the one gate that does — the engine consumes it.
        template: None,
        // …and so does `arguments` on a `type: workflow` trigger, where it is
        // not a template call's arguments at all: it is the **child run's
        // parameters**, consumed by the engine at dispatch rather than by this
        // expander. Substituted here so a parent can pass its own scope down
        // (`arguments: { conversation: "{{ conversation }}" }`); without that a
        // trigger could only ever hand the child constants, and every run of a
        // child workflow would be identical.
        //
        // On any other leaf `arguments` has nothing to pass to and is an error.
        // It is *preserved* (raw — it is about to be rejected, not used) rather
        // than dropped, so the post-expansion check in `dag::from_spec` can see
        // it and reject it. Clearing it here instead would defeat that check and
        // silently ignore a parameter that looks configured and goes nowhere.
        arguments: if task.task_type.as_deref() == Some("workflow") {
            task.arguments.iter().map(|(k, v)| (k.clone(), substitute(v, ctx))).collect()
        } else {
            task.arguments.clone()
        },
        with_items: None,
        with_param: None,
        // Unlike the other two, this one **survives onto the leaf**: it is not
        // resolved here at all. It is the instruction the engine reads when
        // the row parks, and dropping it would turn a runtime fan-out into an
        // ordinary task that runs once — exactly the silent-drop failure the
        // `repeat:`-on-a-call guard exists to prevent.
        with_output_of: task.with_output_of.clone(),
        when: runtime_when,
        // Cleared for the expansion-time fan-outs, whose labelling already
        // happened above — carrying it would leave a stale template on a leaf
        // that is already named. A runtime fan-out has not been labelled yet,
        // so its key has to travel to the sweep that will use it.
        instance_key: task.with_output_of.as_ref().and(task.instance_key.clone()),
    }
}

/// True when a (substituted) `when:` condition still references an upstream
/// task's output — the runtime-gate form.
pub fn when_refs_task_outputs(cond: &str) -> bool {
    !when_output_refs(cond).is_empty()
}

/// Extract the task names referenced as `{{ tasks.<name>.output }}` in a
/// condition. Used for validation (each must be a dependency) and by the
/// engine to build the evaluation context at readiness time.
pub fn when_output_refs(cond: &str) -> Vec<String> {
    let mut refs = Vec::new();
    let mut rest = cond;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else { break };
        let key = after[..end].trim();
        if let Some(name) = key.strip_prefix("tasks.").and_then(|k| k.strip_suffix(".output")) {
            if !name.is_empty() && !refs.iter().any(|r| r == name) {
                refs.push(name.to_string());
            }
        }
        rest = &after[end + 2..];
    }
    refs
}

/// Sanitize a rendered `instance_key` label: keep `[A-Za-z0-9_-]` (`.` is the
/// expansion hierarchy separator, so it is excluded), map runs of anything else
/// to a single `-`, and cap the length so labels stay usable in task names,
/// logs, and the UI.
fn sanitize_label(raw: &str) -> String {
    const MAX_LABEL: usize = 64;
    let mut out = String::with_capacity(raw.len().min(MAX_LABEL));
    let mut last_dash = false;
    for ch in raw.chars() {
        if out.len() >= MAX_LABEL {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
            out.push(ch);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

/// Resolve a task's fan-out items. `None` element list `[None]` means "one plain
/// instance"; otherwise one `Some(item)` per fan-out element.
fn resolve_items(task: &TaskSpec, ctx: &BTreeMap<String, String>) -> Result<Vec<Option<Value>>> {
    if let Some(items) = &task.with_items {
        return Ok(items.iter().cloned().map(Some).collect());
    }
    if let Some(param) = &task.with_param {
        let raw = substitute(param, ctx);
        let parsed: Value = serde_json::from_str(&raw)
            .map_err(|e| anyhow::anyhow!("with_param '{}' is not valid JSON: {e}", param))?;
        let arr = parsed
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("with_param '{}' did not resolve to a JSON array", param))?;
        return Ok(arr.iter().cloned().map(Some).collect());
    }
    Ok(vec![None])
}

/// Bind `{{ item }}` (and `{{ item.key }}` for object items) into the scope.
fn bind_item(ctx: &mut BTreeMap<String, String>, item: &Value) {
    ctx.insert("item".to_string(), plain(item));
    if let Some(obj) = item.as_object() {
        for (k, v) in obj {
            ctx.insert(format!("item.{k}"), plain(v));
        }
    }
}

/// Render a JSON value as a bare scalar (no quotes for strings/numbers/bools).
fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// [`substitute`] in every string of a JSON value (keys are left as written).
pub fn substitute_json(v: &serde_json::Value, ctx: &BTreeMap<String, String>) -> serde_json::Value {
    use serde_json::Value;
    match v {
        Value::String(s) => Value::String(substitute(s, ctx)),
        Value::Array(a) => Value::Array(a.iter().map(|x| substitute_json(x, ctx)).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, x)| (k.clone(), substitute_json(x, ctx))).collect()),
        other => other.clone(),
    }
}

/// Replace every `{{ key }}` (optional surrounding whitespace) with `ctx[key]`.
/// Unknown keys are left verbatim so partial templates round-trip harmlessly.
/// Public so the engine's schedule gates (`when:`/`stop:`) evaluate expressions
/// with the same substitution the template expander uses.
pub fn substitute(s: &str, ctx: &BTreeMap<String, String>) -> String {
    if !s.contains("{{") {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < s.len() {
        if i + 1 < s.len() && bytes[i] == b'{' && bytes[i + 1] == b'{' {
            if let Some(close) = s[i + 2..].find("}}") {
                let key = s[i + 2..i + 2 + close].trim();
                if let Some(val) = ctx.get(key) {
                    out.push_str(val);
                } else if let Some(val) = eval_arith(key, ctx) {
                    // Simple `a OP b` integer/float arithmetic (e.g. `{{ n - 1 }}`)
                    // — what makes counting recursion terminate.
                    out.push_str(&val);
                } else {
                    out.push_str(&s[i..i + 2 + close + 2]); // leave verbatim
                }
                i = i + 2 + close + 2;
                continue;
            }
        }
        // push one char (handle UTF-8 boundaries)
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Evaluate a whitespace-separated `a OP b` arithmetic expression (`+ - * / %`),
/// resolving operands from `ctx` or as numeric literals. Returns `None` if it
/// isn't a 3-token arithmetic expression or an operand can't be resolved — the
/// caller then leaves the `{{ … }}` verbatim. Integer results render without a
/// trailing `.0`. This is the minimal arithmetic that lets a recursive template
/// decrement its counter (`arguments: { n: "{{ n - 1 }}" }`).
fn eval_arith(expr: &str, ctx: &BTreeMap<String, String>) -> Option<String> {
    let toks: Vec<&str> = expr.split_whitespace().collect();
    if toks.len() != 3 {
        return None;
    }
    let resolve = |t: &str| -> Option<f64> {
        ctx.get(t).and_then(|v| v.trim().parse::<f64>().ok()).or_else(|| t.parse::<f64>().ok())
    };
    let a = resolve(toks[0])?;
    let b = resolve(toks[2])?;
    let r = match toks[1] {
        "+" => a + b,
        "-" => a - b,
        "*" => a * b,
        "/" if b != 0.0 => a / b,
        "%" if b != 0.0 => a % b,
        _ => return None,
    };
    Some(if r.fract() == 0.0 {
        // Clamp before the cast so an absurd result formats sanely rather than
        // relying on saturating-cast behaviour (workflow counters never get here).
        (r.clamp(i64::MIN as f64, i64::MAX as f64) as i64).to_string()
    } else {
        r.to_string()
    })
}

/// Evaluate a `when:` expression. Grammar, loosest first:
///
/// - `A or B` — either side (whitespace-delimited word);
/// - `A and B` — both sides;
/// - `X in [a, b]` / `X not in [a, b]` — membership, items optionally quoted;
/// - `LHS OP RHS` (`== != <= >= < >`), or a bare truthy value.
///
/// No parentheses. Comparisons are numeric when both sides parse as numbers,
/// else string. Public so the engine's schedule gates and `repeat.until` reuse
/// the identical semantics as task-level `when:`.
pub fn eval_when(expr: &str) -> Result<bool> {
    let expr = expr.trim();
    let ors = split_word(expr, "or");
    if ors.len() > 1 {
        for part in ors {
            if eval_when(part)? {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    let ands = split_word(expr, "and");
    if ands.len() > 1 {
        for part in ands {
            if !eval_when(part)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    if let Some(r) = eval_membership(expr) {
        return Ok(r);
    }
    // `in` as a word before a list, but not a well-formed membership test: an
    // error, never the bare-value fallback (which would read it as true).
    if split_word(expr, "in").len() > 1 && expr.contains('[') {
        bail!("malformed membership test in when: '{expr}' (expected `X in [a, b]`)");
    }
    for op in ["<=", ">=", "==", "!=", "<", ">"] {
        if let Some(idx) = expr.find(op) {
            let lhs = expr[..idx].trim();
            let rhs = expr[idx + op.len()..].trim();
            let (lf, rf) = (lhs.parse::<f64>(), rhs.parse::<f64>());
            return Ok(match (lf, rf) {
                (Ok(a), Ok(b)) => match op {
                    "<=" => a <= b,
                    ">=" => a >= b,
                    "<" => a < b,
                    ">" => a > b,
                    "==" => a == b,
                    "!=" => a != b,
                    _ => unreachable!(),
                },
                _ => match op {
                    "==" => lhs == rhs,
                    "!=" => lhs != rhs,
                    _ => bail!("non-numeric operands for '{op}' in when: '{expr}'"),
                },
            });
        }
    }
    // Bare value: false-y set, else truthy.
    Ok(!matches!(expr, "" | "false" | "0" | "no"))
}

/// For each byte of `expr`: is it outside quotes and `[...]`? Operators only
/// count there, so `x in ['foo or bar']` is one membership test. A quote with
/// no closing partner is an ordinary character (an apostrophe in substituted
/// output, like `don't`, must not swallow the rest of the condition).
fn top_level(expr: &str) -> Vec<bool> {
    let bytes = expr.as_bytes();
    let mut out = vec![true; bytes.len()];
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // A quoted token starts at a token start and ends at a token end:
        // `it's` / `don't` in substituted output are words, and pairing their
        // apostrophes would hide the operator between them.
        let opens = i == 0 || matches!(bytes[i - 1], b' ' | b'\t' | b'[' | b',');
        if (b == b'\'' || b == b'"') && opens {
            let closes_at = |j: usize| {
                bytes[j] == b
                    && matches!(bytes.get(j + 1), None | Some(b' ' | b'\t' | b']' | b','))
            };
            if let Some(close) = (i + 1..bytes.len()).find(|&j| closes_at(j)).map(|j| j - i - 1) {
                let end = i + 1 + close;
                out[i..=end].iter_mut().for_each(|v| *v = false);
                i = end + 1;
                continue;
            }
        }
        out[i] = depth == 0;
        if b == b'[' {
            depth += 1;
        }
        if b == b']' {
            depth = depth.saturating_sub(1);
        }
        i += 1;
    }
    out
}

/// Split `expr` on `word` where it stands alone between whitespace, outside
/// quotes and brackets, trimming each part. One element (the whole
/// expression) when `word` does not occur there.
pub(crate) fn split_word<'a>(expr: &'a str, word: &str) -> Vec<&'a str> {
    let bytes = expr.as_bytes();
    let top = top_level(expr);
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while let Some(pos) = expr[i..].find(word) {
        let at = i + pos;
        let end = at + word.len();
        let before = at > 0 && bytes[at - 1].is_ascii_whitespace();
        let after = end < bytes.len() && bytes[end].is_ascii_whitespace();
        if before && after && top[at] {
            parts.push(expr[start..at].trim());
            start = end;
        }
        i = end;
    }
    parts.push(expr[start..].trim());
    parts
}

/// `X in [a, b]` / `X not in [a, b]`, or `None` when `expr` is not that shape.
/// Items are split on commas outside quotes, and quotes around an item are
/// dropped. An item matches numerically when both parse as numbers, else as a
/// string.
fn eval_membership(expr: &str) -> Option<bool> {
    if !expr.ends_with(']') {
        return None;
    }
    let top = top_level(expr);
    let open = expr.bytes().enumerate().find(|&(i, b)| b == b'[' && top[i])?.0;
    let head = expr[..open].trim_end();
    let (lhs, negate) = if let Some(l) = head.strip_suffix(" not in") {
        (l, true)
    } else {
        (head.strip_suffix(" in")?, false)
    };
    let lhs = lhs.trim();
    let body = &expr[open + 1..expr.len() - 1];
    let body_top = top_level(body);
    let mut items = Vec::new();
    let mut start = 0;
    for (i, b) in body.bytes().enumerate() {
        if b == b',' && body_top[i] {
            items.push(&body[start..i]);
            start = i + 1;
        }
    }
    items.push(&body[start..]);
    let unquote = |s: &str| {
        let s = s.trim();
        for q in ['"', '\''] {
            if s.len() >= 2 && s.starts_with(q) && s.ends_with(q) {
                return s[1..s.len() - 1].to_string();
            }
        }
        s.to_string()
    };
    let found = items
        .into_iter()
        .map(unquote)
        .filter(|s| !s.trim().is_empty())
        .any(|item| match (lhs.parse::<f64>(), item.parse::<f64>()) {
            (Ok(a), Ok(b)) => a == b,
            _ => lhs == item,
        });
    Some(found != negate)
}

#[cfg(test)]
mod tests {

    /// The knob may only TIGHTEN the compiled ceiling. Letting it widen a bound
    /// that exists to prevent an OOM would defeat the bound.
    #[test]
    fn task_ceiling_env_can_lower_but_never_raise() {
        // Serialised via the env, so keep the mutations local and restore after
        // — and hold `env_lock`, because the datastore's runtime fan-out tests
        // read this same key on their write path.
        let _g = crate::env_lock();
        let restore = std::env::var("DAGRON_MAX_TASKS_PER_RUN").ok();

        std::env::set_var("DAGRON_MAX_TASKS_PER_RUN", "500");
        assert_eq!(max_tasks_per_run(), 500, "a lower value applies");

        std::env::set_var("DAGRON_MAX_TASKS_PER_RUN", "999999999");
        assert_eq!(max_tasks_per_run(), MAX_TASKS, "above the ceiling is refused");

        std::env::set_var("DAGRON_MAX_TASKS_PER_RUN", "0");
        assert_eq!(max_tasks_per_run(), MAX_TASKS, "0 is not 'no limit' here");

        std::env::set_var("DAGRON_MAX_TASKS_PER_RUN", "not-a-number");
        assert_eq!(max_tasks_per_run(), MAX_TASKS, "garbage falls back");

        std::env::remove_var("DAGRON_MAX_TASKS_PER_RUN");
        assert_eq!(max_tasks_per_run(), MAX_TASKS, "unset → compiled ceiling");

        if let Some(v) = restore {
            std::env::set_var("DAGRON_MAX_TASKS_PER_RUN", v);
        }
    }
    use super::*;
    use std::collections::BTreeMap;

    /// Parse YAML → expand → return (sorted task names, name→sorted-deps map).
    fn run(yaml: &str) -> (Vec<String>, BTreeMap<String, Vec<String>>) {
        let spec: DagSpec = serde_yaml::from_str(yaml).expect("parse");
        let e = expand(spec).expect("expand");
        let mut names: Vec<String> = e.tasks.iter().map(|t| t.name.clone()).collect();
        names.sort();
        let mut deps = BTreeMap::new();
        for t in &e.tasks {
            let mut d = t.depends_on.clone();
            d.sort();
            deps.insert(t.name.clone(), d);
        }
        (names, deps)
    }

    fn cmd_of<'a>(spec: &'a DagSpec, name: &str) -> &'a [String] {
        &spec.tasks.iter().find(|t| t.name == name).unwrap().command
    }
    fn expanded(yaml: &str) -> DagSpec {
        expand(serde_yaml::from_str(yaml).unwrap()).unwrap()
    }

    /// Expanded within a room, a run stops as soon as its task rows pass it,
    /// and is refused as past the room, not as a spec at fault; a gang is
    /// its size in rows; one that fits is expanded as it is without a room.
    #[test]
    fn a_run_past_its_room_stops_there() {
        let items: Vec<String> = (0..1000).map(|i| format!("\"i{i}\"")).collect();
        let wide = format!(
            "name: w\ntasks:\n  - name: t\n    command: [\"true\"]\n    with_items: [{}]\n",
            items.join(", ")
        );
        let spec = |yaml: &str| serde_yaml::from_str::<DagSpec>(yaml).unwrap();
        let past = expand_within(spec(&wide), Some(10)).unwrap_err();
        assert_eq!(past.downcast_ref::<PastTheRoom>(), Some(&PastTheRoom { room: 10 }));
        assert_eq!(expand_within(spec(&wide), Some(1000)).unwrap().tasks.len(), 1000);
        assert_eq!(expand_within(spec(&wide), None).unwrap().tasks.len(), 1000);

        let gangs = "name: g\ntasks:\n  - { name: a, command: [\"true\"], gang: { size: 4 } }\n  \
                     - { name: b, command: [\"true\"], gang: { size: 4 } }\n  \
                     - { name: c, command: [\"true\"], gang: { size: 4 } }\n";
        let past = expand_within(spec(gangs), Some(11)).unwrap_err();
        assert_eq!(past.downcast_ref::<PastTheRoom>(), Some(&PastTheRoom { room: 11 }));
        assert_eq!(expand_within(spec(gangs), Some(12)).unwrap().tasks.len(), 3);
    }

    #[test]
    fn an_unresolved_use_is_refused_with_its_cause() {
        let spec: DagSpec = serde_yaml::from_str(
            "name: w\nuse: [iac-library, ci/build]\ntasks:\n  - { name: a, template: stage }\n",
        )
        .unwrap();
        let err = expand(spec).unwrap_err().to_string();
        assert!(
            err.contains("was not resolved") && err.contains("iac-library, ci/build"),
            "got: {err}"
        );
    }

    #[test]
    fn leaf_only_passthrough() {
        let (names, deps) = run(
            r#"
name: w
tasks:
  - { name: a, command: ["true"] }
  - { name: b, command: ["true"], depends_on: [a] }
"#,
        );
        assert_eq!(names, vec!["a", "b"]);
        assert_eq!(deps["b"], vec!["a"]);
    }

    #[test]
    fn call_expands_and_rewires_deps() {
        // pre → call(process) → post ; process = e -> t -> l
        let (names, deps) = run(
            r#"
name: w
templates:
  - name: process
    tasks:
      - { name: e, command: ["true"] }
      - { name: t, command: ["true"], depends_on: [e] }
      - { name: l, command: ["true"], depends_on: [t] }
tasks:
  - { name: pre, command: ["true"] }
  - { name: call, template: process, depends_on: [pre] }
  - { name: post, command: ["true"], depends_on: [call] }
"#,
        );
        assert_eq!(names, vec!["call.e", "call.l", "call.t", "post", "pre"]);
        // sub-DAG root inherits the call's external dep …
        assert_eq!(deps["call.e"], vec!["pre"]);
        assert_eq!(deps["call.t"], vec!["call.e"]);
        assert_eq!(deps["call.l"], vec!["call.t"]);
        // … and the call's dependent attaches to the sub-DAG's exit.
        assert_eq!(deps["post"], vec!["call.l"]);
    }

    #[test]
    fn parameters_substitute_in_isolated_scope() {
        let spec = expanded(
            r#"
name: w
parameters: { greeting: "hi" }
templates:
  - name: say
    parameters: { who: "world" }
    tasks:
      - { name: msg, command: ["echo", "{{ greeting }}-{{ who }}"] }
tasks:
  - { name: c, template: say, arguments: { who: "{{ greeting }}-dagron" } }
"#,
        );
        // template scope is isolated: {{greeting}} is NOT visible inside `say`
        // (left verbatim); {{who}} came from the caller's argument, which WAS
        // resolved in the caller's scope (so greeting → "hi").
        assert_eq!(cmd_of(&spec, "c.msg"), &["echo", "{{ greeting }}-hi-dagron"]);
    }

    #[test]
    fn fan_out_with_items() {
        let (names, deps) = run(
            r#"
name: w
templates:
  - name: shard
    parameters: { id: "0" }
    tasks: [ { name: work, command: ["echo", "{{ id }}"] } ]
tasks:
  - name: map
    template: shard
    with_items: ["a", "b", "c"]
    arguments: { id: "{{ item }}" }
  - { name: reduce, command: ["true"], depends_on: [map] }
"#,
        );
        assert!(names.contains(&"map.0.work".to_string()));
        assert!(names.contains(&"map.1.work".to_string()));
        assert!(names.contains(&"map.2.work".to_string()));
        // reduce fans-in over all three shard exits
        assert_eq!(deps["reduce"], vec!["map.0.work", "map.1.work", "map.2.work"]);
    }

    #[test]
    fn with_param_parses_json_array() {
        let spec = expanded(
            r#"
name: w
parameters: { shards: "[10, 20]" }
templates:
  - name: s
    parameters: { n: "0" }
    tasks: [ { name: w, command: ["echo", "{{ n }}"] } ]
tasks:
  - { name: m, template: s, with_param: "{{ shards }}", arguments: { n: "{{ item }}" } }
"#,
        );
        assert_eq!(cmd_of(&spec, "m.0.w"), &["echo", "10"]);
        assert_eq!(cmd_of(&spec, "m.1.w"), &["echo", "20"]);
    }

    #[test]
    fn recursion_terminates_via_when_with_arithmetic() {
        // countdown(n): tick(n) ; then recurse(n-1) guarded by `when n > 0`.
        let spec = expanded(
            r#"
name: w
parameters: { start: "2" }
templates:
  - name: countdown
    parameters: { n: "0" }
    tasks:
      - { name: tick, command: ["echo", "{{ n }}"] }
      - name: rec
        template: countdown
        when: "{{ n }} > 0"
        arguments: { n: "{{ n - 1 }}" }
        depends_on: [tick]
tasks:
  - { name: go, template: countdown, arguments: { n: "{{ start }}" } }
"#,
        );
        // n = 2,1,0 → three ticks; arithmetic decremented the counter each level.
        let ticks: Vec<&str> = spec
            .tasks
            .iter()
            .filter(|t| t.name.ends_with("tick"))
            .map(|t| t.command[1].as_str())
            .collect();
        let mut vals: Vec<&str> = ticks.clone();
        vals.sort();
        assert_eq!(vals, vec!["0", "1", "2"], "tasks: {ticks:?}");
    }

    #[test]
    fn unbounded_recursion_hits_depth_cap() {
        let err = expand(
            serde_yaml::from_str(
                r#"
name: w
templates:
  - name: loop
    tasks: [ { name: again, template: loop } ]
tasks:
  - { name: go, template: loop }
"#,
            )
            .unwrap(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("recursion exceeded depth"), "got: {err}");
    }

    #[test]
    fn empty_fan_out_is_rejected() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
templates: [ { name: h, tasks: [ { name: w, command: ["true"] } ] } ]
tasks:
  - { name: m, template: h, with_items: [] }
"#,
        )
        .unwrap();
        let err = expand(spec).unwrap_err().to_string();
        assert!(err.contains("empty list"), "got: {err}");
    }

    #[test]
    fn empty_with_param_fan_out_is_rejected() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
parameters: { shards: "[]" }
templates: [ { name: h, tasks: [ { name: w, command: ["true"] } ] } ]
tasks:
  - { name: m, template: h, with_param: "{{ shards }}" }
"#,
        )
        .unwrap();
        let err = expand(spec).unwrap_err().to_string();
        assert!(err.contains("empty list"), "got: {err}");
    }

    #[test]
    fn conditional_skips_leaf() {
        let (names, _deps) = run(
            r#"
name: w
tasks:
  - { name: always, command: ["true"] }
  - { name: never, command: ["true"], when: "0" }
"#,
        );
        assert_eq!(names, vec!["always"]);
    }

    #[test]
    fn rejects_task_with_both_command_and_template() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
templates: [ { name: t, tasks: [ { name: x, command: ["true"] } ] } ]
tasks:
  - { name: bad, command: ["true"], template: t }
"#,
        )
        .unwrap();
        assert!(expand(spec).is_err());
    }

    #[test]
    fn every_example_template_expands_and_builds() {
        // The example catalog ships with the product (engine image), not this
        // crate, so it lives at the module root's `examples/` (two levels up from
        // crates/dagron-core).
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/templates");
        let mut checked = 0;
        for entry in std::fs::read_dir(dir).expect("read examples/templates") {
            let path = entry.unwrap().path();
            if path.extension().and_then(|s| s.to_str()) != Some("yaml") {
                continue;
            }
            let yaml = std::fs::read_to_string(&path).unwrap();
            // from_yaml runs parse → expand → build → cycle/leaf validation.
            crate::dag::DagGraph::from_yaml(&yaml)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            checked += 1;
        }
        assert!(checked >= 13, "expected the example catalog, found {checked}");
    }

    /// The warehouse catalog is the `defer:` + `{{ ds }}` story in runnable
    /// form, so it has to keep parsing as the spec grows. An example that no
    /// longer validates is worse than no example — it is a working shape the
    /// reader copies and then debugs.
    #[test]
    fn every_warehouse_example_expands_and_builds() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/warehouse");
        let mut checked = 0;
        for entry in std::fs::read_dir(dir).expect("read examples/warehouse") {
            let path = entry.unwrap().path();
            if path.extension().and_then(|s| s.to_str()) != Some("yaml") {
                continue;
            }
            let yaml = std::fs::read_to_string(&path).unwrap();
            crate::dag::DagGraph::from_yaml(&yaml)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            checked += 1;
        }
        assert!(checked >= 1, "expected the warehouse catalog, found {checked}");
    }

    /// The doneyet catalog is the `docs/SCOPE.md` §4 producer contract in
    /// runnable form — the answer to "dagron does not do monitoring, so how
    /// do I get it?". `watched_pipeline.yaml` additionally exercises a
    /// template whose `{{ run }}` argument is substituted into a shell body,
    /// so a regression in argument substitution breaks this before it
    /// breaks a reader's copy-paste.
    #[test]
    fn every_doneyet_example_expands_and_builds() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/doneyet");
        // Unlike the two catalogs above, this one is held out of the OSS
        // mirror (`.ossync.yaml` → exclude `/doneyet`), so in the mirror the
        // directory legitimately does not exist and there is nothing to
        // check. In the monorepo — where these examples are authored and
        // edited — it is always present and the assert below is the gate.
        // NotFound only: any other io error (a typo in the path above, a
        // permission problem, a later rename) must fail rather than quietly
        // check zero files and report success.
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => panic!("read {dir}: {e}"),
        };
        let mut checked = 0;
        for entry in entries {
            let path = entry.unwrap().path();
            if path.extension().and_then(|s| s.to_str()) != Some("yaml") {
                continue;
            }
            let yaml = std::fs::read_to_string(&path).unwrap();
            let graph = crate::dag::DagGraph::from_yaml(&yaml)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            // Every example registers, heartbeats and finishes a doneyet run;
            // an example that lost those calls is no longer the contract.
            let body = graph
                .spec
                .tasks
                .iter()
                .filter_map(|t| t.command.last())
                .cloned()
                .collect::<String>();
            for call in ["/runs", "/heartbeat", "/finish"] {
                assert!(
                    body.contains(call),
                    "{}: no `{call}` call left in the example",
                    path.display()
                );
            }
            checked += 1;
        }
        assert!(checked >= 2, "expected the doneyet catalog, found {checked}");
    }

    #[test]
    fn instance_key_labels_fan_out_instances() {
        let (names, deps) = run(
            r#"
name: w
tasks:
  - name: sync
    command: ["echo", "{{ item.region }}"]
    with_items:
      - { region: "us-east-1" }
      - { region: "eu west 2" }
    instance_key: "{{ item.region }}"
  - { name: done, command: ["true"], depends_on: [sync] }
"#,
        );
        // Readable labels replace bare indexes; the space sanitized to a dash.
        assert!(names.contains(&"sync.us-east-1".to_string()), "names: {names:?}");
        assert!(names.contains(&"sync.eu-west-2".to_string()), "names: {names:?}");
        assert_eq!(deps["done"], vec!["sync.eu-west-2", "sync.us-east-1"]);
    }

    #[test]
    fn instance_key_duplicate_labels_rejected() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
tasks:
  - name: m
    command: ["true"]
    with_items: ["a!", "a?"]
    instance_key: "{{ item }}"
"#,
        )
        .unwrap();
        // Both items sanitize to "a" — must fail loudly, not silently collide.
        let err = expand(spec).unwrap_err().to_string();
        assert!(err.contains("duplicate label"), "got: {err}");
    }

    #[test]
    fn instance_key_without_fan_out_rejected() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
tasks:
  - { name: solo, command: ["true"], instance_key: "x" }
"#,
        )
        .unwrap();
        let err = expand(spec).unwrap_err().to_string();
        assert!(err.contains("without with_items/with_param"), "got: {err}");
    }

    #[test]
    fn sanitize_label_rules() {
        assert_eq!(sanitize_label("us-east-1"), "us-east-1");
        assert_eq!(sanitize_label("a b//c"), "a-b-c"); // runs collapse to one dash
        assert_eq!(sanitize_label("shard.7"), "shard-7"); // '.' is the hierarchy separator
        assert_eq!(sanitize_label("!!!"), ""); // nothing usable survives
        assert_eq!(sanitize_label(&"x".repeat(100)).len(), 64); // length cap
    }

    #[test]
    fn hooks_wire_to_all_non_hook_tasks_with_a_trigger_rule() {
        let spec = expanded(
            r#"
name: w
tasks:
  - { name: a, command: ["true"] }
  - { name: b, command: ["true"], depends_on: [a] }
  - { name: notify, command: ["echo"], hook: on_exit }
  - { name: alert, command: ["echo"], hook: on_failure }
"#,
        );
        let by = |n: &str| spec.tasks.iter().find(|t| t.name == n).unwrap().clone();
        let mut nd = by("notify").depends_on;
        nd.sort();
        assert_eq!(nd, vec!["a", "b"], "on_exit hook depends on all non-hook tasks");
        assert_eq!(by("notify").trigger_rule.as_deref(), Some("all_done"));
        assert_eq!(by("alert").trigger_rule.as_deref(), Some("one_failed"));
        // Hooks do not depend on each other.
        assert!(!by("alert").depends_on.contains(&"notify".to_string()));
        // The whole thing still builds (no cycle, valid graph).
        crate::dag::DagGraph::from_spec(spec).unwrap();
    }

    #[test]
    fn depending_on_a_hook_is_rejected() {
        let err = crate::dag::DagGraph::from_yaml(
            "name: w\ntasks:\n  - { name: fin, command: [\"echo\"], hook: on_exit }\n  - { name: x, command: [\"true\"], depends_on: [fin] }\n",
        )
        .err()
        .expect("depending on a hook must be rejected")
        .to_string();
        assert!(err.contains("cannot depend on hook"), "got: {err}");
    }

    #[test]
    fn when_evaluator() {
        assert!(eval_when("3 > 1").unwrap());
        assert!(!eval_when("1 > 3").unwrap());
        assert!(eval_when("2 == 2").unwrap());
        assert!(eval_when("a != b").unwrap());
        assert!(eval_when("true").unwrap());
        assert!(!eval_when("false").unwrap());
        assert!(!eval_when("0").unwrap());
    }

    /// Inside a template, `tasks.check.output` means this call's `check`, which
    /// expansion renames `<call>.check`; and a parameter-only `and` part decides
    /// at expansion whether the task exists at all.
    #[test]
    fn template_runtime_when_follows_its_renamed_sibling() {
        let yaml = "name: w
templates:
  - name: stage
    parameters: { gated: \"true\" }
    tasks:
      - { name: check, command: [\"decide\"] }
      - name: gate
        type: approval
        depends_on: [check]
        when: \"{{ gated }} == true and {{ tasks.check.output }} == go\"
      - name: ship
        command: [\"ship\"]
        depends_on: [check, gate]
        when: \"{{ tasks.check.output }} == go\"
tasks:
  - { name: dev, template: stage, arguments: { gated: \"false\" } }
  - { name: prod, template: stage, depends_on: [dev], when: \"prod in [staging, prod]\" }
";
        let dag = crate::dag::DagGraph::from_yaml(yaml).expect("expands and validates");
        let by = |n: &str| dag.spec.tasks.iter().find(|t| t.name == n).cloned();

        assert!(by("dev.gate").is_none(), "gated=false drops the gate at expansion");
        let dev_ship = by("dev.ship").unwrap();
        assert_eq!(dev_ship.depends_on, vec!["dev.check".to_string()]);
        assert_eq!(dev_ship.when.as_deref(), Some("{{ tasks.dev.check.output }} == go"));

        let gate = by("prod.gate").expect("gated by default");
        assert_eq!(
            gate.when.as_deref(),
            Some("{{ tasks.prod.check.output }} == go"),
            "the decided part falls away and the reference follows the rename"
        );
        assert_eq!(by("prod.check").unwrap().depends_on, vec!["dev.ship".to_string()]);

        let skipped = yaml.replace("prod in [staging, prod]", "dev in [staging, prod]");
        let dag = crate::dag::DagGraph::from_yaml(&skipped).unwrap();
        assert!(dag.spec.tasks.iter().all(|t| !t.name.starts_with("prod.")), "a false call guard drops the stage");
    }

    #[test]
    fn when_logic_and_membership() {
        assert!(eval_when("staging in [staging, prod]").unwrap());
        assert!(!eval_when("dev in [staging, prod]").unwrap());
        assert!(eval_when("dev not in [staging, prod]").unwrap());
        assert!(eval_when("prod in ['staging', \"prod\"]").unwrap());
        assert!(eval_when("3 in [1.0, 3.0]").unwrap(), "numeric membership");
        assert!(!eval_when("x in []").unwrap());

        assert!(eval_when("a == a and 2 > 1").unwrap());
        assert!(!eval_when("a == a and 2 < 1").unwrap());
        assert!(eval_when("a == b or 2 > 1").unwrap());
        assert!(!eval_when("a == b or 2 < 1").unwrap());
        // `and` binds tighter than `or`: false or (true and true).
        assert!(eval_when("a == b or c == c and 1 == 1").unwrap());
        // true or (false and …) — the right side never matters.
        assert!(eval_when("a == a or c == d and 1 == 1").unwrap());

        // Words only split when they stand alone: `brand` and `order` are values.
        assert!(eval_when("brand == brand").unwrap());
        assert!(eval_when("order != org").unwrap());
        // Existing single comparisons keep their meaning.
        assert!(eval_when("changes == changes").unwrap());
        assert!(eval_when("prod in [staging, prod] and changes == changes").unwrap());
        assert!(eval_when("1 < 2 and x").is_ok());
        assert!(eval_when("a < b and 1 == 1").is_err(), "ordering on strings still errors");

        // Operators and commas inside quotes belong to the value.
        assert!(!eval_when("x in ['foo or bar']").unwrap(), "one quoted item, not two truthy halves");
        assert!(!eval_when("x in ['a and x']").unwrap());
        assert!(eval_when("foo or bar in ['foo or bar']").unwrap(), "split outside the list only");
        assert!(eval_when("a, b in ['a, b', c]").unwrap(), "a quoted comma stays inside its item");
        assert!(!eval_when("c, d in ['a, b', c]").unwrap());
        assert!(eval_when("don't == don't and 1 == 1").unwrap(), "a lone apostrophe does not open a quote");
        assert!(
            eval_when("it's == ok or won't != ok").unwrap(),
            "apostrophes inside words do not pair up and hide the `or`"
        );
        assert!(
            eval_when("'tis == no or don't == don't").unwrap(),
            "nor does a leading apostrophe close on one inside a later word"
        );
        assert!(eval_when("x in ['it''s', x]").unwrap(), "a list still splits after an odd quoted item");
        assert!(eval_when("x in [a, b").is_err(), "an unclosed list is an error, not truthy");
        assert!(eval_when("x in [a] extra").is_err());
    }

    /// `image_pull_policy` is one of three words, written as the rest of a
    /// task is. Any other is a parse error, Kubernetes' own spelling included:
    /// a policy that silently meant the default would be a typo nobody saw.
    #[test]
    fn an_image_pull_policy_is_one_of_three_words() {
        use crate::dag::ImagePullPolicy;
        let with = |policy: &str| {
            crate::dag::DagGraph::from_yaml(&format!(
                "name: w
tasks:
  - {{ name: a, command: [\"true\"]{policy} }}
"
            ))
        };
        for (word, policy) in [
            ("if_not_present", ImagePullPolicy::IfNotPresent),
            ("always", ImagePullPolicy::Always),
            ("never", ImagePullPolicy::Never),
        ] {
            let dag = with(&format!(", image_pull_policy: {word}")).unwrap();
            assert_eq!(dag.spec.tasks[0].image_pull_policy, Some(policy));
            assert_eq!(policy.as_str(), word);
        }
        assert_eq!(with("").unwrap().spec.tasks[0].image_pull_policy, None);
        for bad in ["sometimes", "IfNotPresent", "Always", "\"\""] {
            let err = with(&format!(", image_pull_policy: {bad}"))
                .err()
                .unwrap_or_else(|| panic!("{bad} is not a policy"))
                .to_string();
            assert!(err.contains("if_not_present"), "{bad}: {err}");
        }
    }

    #[test]
    fn task_defaults_fill_unset_fields_and_tasks_win() {
        let yaml = "name: w
task_defaults:
  max_attempts: 3
  retry_delay_secs: 5
  timeout_secs: 120
  docker_image: base:1
  image_pull_policy: always
  priority: 8
  retry_on_timeout: false
  pool: shared
  env:
    - { name: REGION, value: us-east-1 }
tasks:
  - { name: a, command: [\"true\"] }
  - name: b
    command: [\"true\"]
    max_attempts: 7
    docker_image: special:2
    image_pull_policy: never
    priority: 2
    retry_on_timeout: true
    pool: special
    env:
      - { name: REGION, value: eu-west-1 }
";
        let dag = crate::dag::DagGraph::from_yaml(yaml).unwrap();
        let a = dag.spec.tasks.iter().find(|t| t.name == "a").unwrap();
        assert_eq!(a.max_attempts, 3);
        assert_eq!(a.retry_delay_secs, 5);
        assert_eq!(a.timeout_secs, Some(120));
        assert_eq!(a.docker_image.as_deref(), Some("base:1"));
        assert_eq!(a.image_pull_policy, Some(crate::dag::ImagePullPolicy::Always));
        assert_eq!(a.priority, 8, "task at default 0 inherits the DAG-level priority");
        assert_eq!(a.retry_on_timeout, Some(false), "unset task inherits the retry_on_timeout default");
        assert_eq!(a.pool.as_deref(), Some("shared"), "unset task inherits the pool default");
        assert_eq!(a.env.len(), 1);
        let b = dag.spec.tasks.iter().find(|t| t.name == "b").unwrap();
        assert_eq!(b.max_attempts, 7, "explicit task value must win");
        assert_eq!(b.docker_image.as_deref(), Some("special:2"));
        assert_eq!(b.image_pull_policy, Some(crate::dag::ImagePullPolicy::Never));
        assert_eq!(b.priority, 2, "explicit task priority must win over the default");
        assert_eq!(b.retry_on_timeout, Some(true), "explicit retry_on_timeout must win over the default");
        assert_eq!(b.pool.as_deref(), Some("special"), "explicit task pool must win over the default");
        // Default env prepended, task's shadowing var last (last write wins).
        assert_eq!(b.env.len(), 2);
        assert_eq!(b.env[1].value, "eu-west-1");
    }

    #[test]
    fn cache_key_is_substituted_at_expansion() {
        // The cache key templates against workflow params so repeated/backfilled
        // runs with the same logical inputs hit the same memo (#22).
        let yaml = "name: w
parameters:
  ds: 2026-07-24
tasks:
  - name: extract
    command: [\"run\"]
    cache: { key: \"extract-{{ ds }}\", max_age_secs: 3600 }
";
        let dag = crate::dag::DagGraph::from_yaml(yaml).unwrap();
        let t = dag.spec.tasks.iter().find(|t| t.name == "extract").unwrap();
        let cache = t.cache.as_ref().expect("cache spec present");
        assert_eq!(cache.key, "extract-2026-07-24", "cache key resolved against params");
        assert_eq!(cache.max_age_secs, Some(3600));
    }

    #[test]
    fn runtime_when_survives_expansion_and_param_when_still_drops() {
        let yaml = "name: w
parameters:
  mode: fast
tasks:
  - { name: check, command: [\"decide\"] }
  - name: deploy
    command: [\"ship\"]
    depends_on: [check]
    when: \"{{ tasks.check.output }} == go\"
  - name: slow-extra
    command: [\"extra\"]
    when: \"{{ mode }} == slow\"
";
        let dag = crate::dag::DagGraph::from_yaml(yaml).unwrap();
        // Parameter-time when: false ⇒ dropped at expansion, as before.
        assert!(dag.spec.tasks.iter().all(|t| t.name != "slow-extra"));
        // Runtime when: survives onto the leaf for the engine.
        let deploy = dag.spec.tasks.iter().find(|t| t.name == "deploy").unwrap();
        assert_eq!(deploy.when.as_deref(), Some("{{ tasks.check.output }} == go"));
    }

    #[test]
    fn runtime_when_must_reference_a_dependency() {
        let err = crate::dag::DagGraph::from_yaml(
            "name: w
tasks:
  - { name: check, command: [\"decide\"] }
  - name: deploy
    command: [\"ship\"]
    when: \"{{ tasks.check.output }} == go\"
",
        )
        .err()
        .expect("runtime when without the dependency must be rejected")
        .to_string();
        assert!(err.contains("does not depend on 'check'"), "got: {err}");
    }

    #[test]
    fn a_chained_producers_rows_come_from_the_consumers_own_dependencies() {
        let deps = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        // Not fanned out: the producer is one row, named exactly.
        assert_eq!(
            fanout_producer_rows("list", &deps(&["list", "other"])),
            vec!["list"]
        );

        // Fanned out: expansion rewired the consumer onto the instances, and
        // those are the rows to read.
        assert_eq!(
            fanout_producer_rows("regions", &deps(&["regions.0", "regions.1", "seed"])),
            vec!["regions.0", "regions.1"]
        );

        // Order is dependency order, NOT a string sort. Past nine instances the
        // two disagree, and a string sort would pair item lists with the wrong
        // region without ever looking wrong.
        let wide: Vec<String> = (0..12).map(|i| format!("r.{i}")).collect();
        let got = fanout_producer_rows("r", &wide);
        assert_eq!(got.first(), Some(&"r.0"));
        assert_eq!(got.get(2), Some(&"r.2"), "r.2 is third, not r.10");
        assert_eq!(got.last(), Some(&"r.11"));

        // A task this one does not depend on is unreachable, whatever it is
        // called — the whole point of reading `depends_on` rather than matching
        // names against the run.
        assert!(fanout_producer_rows("ghost", &deps(&["regions.0"])).is_empty());

        // Exact match wins over the prefix. Names may contain dots, so `a` and
        // `a.b` can both be authored tasks; depending on `a` itself means `a`
        // is the producer and `a.b` is simply a neighbour.
        assert_eq!(
            fanout_producer_rows("a", &deps(&["a", "a.b"])),
            vec!["a"],
            "the un-fanned producer, not it plus a same-prefixed sibling"
        );
    }

    #[test]
    fn when_output_refs_are_extracted() {
        assert_eq!(when_output_refs("{{ tasks.check.output }} == go"), vec!["check"]);
        assert!(when_output_refs("{{ mode }} == slow").is_empty());
        assert_eq!(
            when_output_refs("{{ tasks.a.output }} == {{ tasks.b.output }}"),
            vec!["a", "b"]
        );
    }

    #[test]
    fn repeat_is_validated() {
        let err = crate::dag::DagGraph::from_yaml(
            "name: w
tasks:
  - name: poll
    command: [\"check\"]
    repeat: { until: \"{{ output }} == done\", max_iterations: 0 }
",
        )
        .err()
        .expect("max_iterations 0 must be rejected")
        .to_string();
        assert!(err.contains("max_iterations=0"), "got: {err}");

        let ok = crate::dag::DagGraph::from_yaml(
            "name: w
tasks:
  - name: poll
    command: [\"check\"]
    repeat: { until: \"{{ output }} == done\", max_iterations: 30, delay_secs: 10 }
",
        )
        .unwrap();
        let poll = ok.spec.tasks.iter().find(|t| t.name == "poll").unwrap();
        assert_eq!(poll.repeat.as_ref().unwrap().max_iterations, 30);
    }

    #[test]
    fn repeat_until_substitutes_parameters() {
        // A workflow parameter in `until` resolves at expansion; the runtime
        // keys ({{ output }}/{{ attempt }}) survive for readiness-time eval.
        let ok = crate::dag::DagGraph::from_yaml_with_params(
            "name: w
parameters: { threshold: \"100\" }
tasks:
  - name: poll
    command: [\"check\"]
    repeat: { until: \"{{ threshold }} <= {{ output }}\", max_iterations: 5 }
",
            &std::collections::BTreeMap::new(),
        )
        .unwrap();
        let poll = ok.spec.tasks.iter().find(|t| t.name == "poll").unwrap();
        assert_eq!(poll.repeat.as_ref().unwrap().until, "100 <= {{ output }}");
    }
    /// The loops the **console's visual editor** writes, held against the real
    /// expander.
    ///
    /// The loop controls in the UI are a claim about YAML: tick "repeat 4 times"
    /// and the editor emits `with_items: [1, 2, 3, 4]`. Nothing on that side can
    /// check the claim — the console has no engine — so the fixtures below are
    /// the editor's own output, pasted verbatim from
    /// `frontend/scripts/check-loops.mjs --print`. That script proves the editor
    /// writes this; this test proves the engine runs it. Change one and the
    /// other has to change with it, which is the point: a shape that drifts here
    /// is a control that silently stops looping.
    #[test]
    fn loops_the_console_writes_expand() {
        // "For each item → a count": N parallel copies, numbered.
        let (names, _) = run(
            r#"
name: my-workflow
tasks:
  - { name: prepare, command: ["echo", "prepare"] }
  - name: process
    command: ["echo", "process"]
    depends_on: [prepare]
    with_items: [1, 2, 3, 4]
"#,
        );
        assert_eq!(
            names,
            vec!["prepare", "process.0", "process.1", "process.2", "process.3"],
            "a count fans out into one task per pass"
        );

        // "For each item → a list", named by `instance_key`.
        let (names, deps) = run(
            r#"
name: my-workflow
tasks:
  - { name: prepare, command: ["echo", "prepare"] }
  - name: process
    command: ["echo", "process"]
    depends_on: [prepare]
    with_items:
      - { region: us-east-1 }
      - { region: eu-west-2 }
    instance_key: "{{ item.region }}"
"#,
        );
        assert_eq!(names, vec!["prepare", "process.eu-west-2", "process.us-east-1"]);
        assert_eq!(deps["process.us-east-1"], vec!["prepare"], "copies keep the call's deps");

        // "For each item → an earlier step's output": the one fan-out the
        // expander must NOT resolve. It has to survive expansion untouched and
        // land on the leaf as a single row carrying `with_output_of`, because
        // that row is what parks and what `reconcile_fanouts` reads. Dropping
        // it here — the natural thing for an expander that owns every other
        // fan-out to do — would turn it into an ordinary task that runs once
        // with a literal `{{ item }}` in its command.
        let spec = expanded(
            r#"
name: my-workflow
tasks:
  - { name: prepare, command: ["echo", "prepare"] }
  - name: process
    command: ["handle", "{{ item }}"]
    depends_on: [prepare]
    with_output_of: prepare
    instance_key: "{{ item.region }}"
"#,
        );
        let leaf = spec.tasks.iter().find(|t| t.name == "process").expect("one row, not N");
        assert_eq!(
            spec.tasks.len(),
            2,
            "the expander leaves it alone — the rows appear mid-run, not here"
        );
        assert_eq!(leaf.with_output_of.as_deref(), Some("prepare"));
        assert_eq!(
            leaf.instance_key.as_deref(),
            Some("{{ item.region }}"),
            "and the label template travels with it — the sweep is what applies it"
        );
        assert_eq!(
            leaf.command,
            vec!["handle".to_string(), "{{ item }}".to_string()],
            "`{{ item }}` is NOT substituted here: there is no item until the producer runs"
        );

        // "Repeat N times": one row, re-run in place. The console has no count
        // field to write — `RepeatSpec` has none — so it counts `{{ attempt }}`,
        // and that expression has to survive expansion for the engine to see it.
        let spec = expanded(
            r#"
name: my-workflow
tasks:
  - name: process
    command: ["echo", "process"]
    repeat: { until: "{{ attempt }} == 5", max_iterations: 5, delay_secs: 2 }
"#,
        );
        let rep = spec.tasks[0].repeat.as_ref().expect("repeat survives onto the leaf");
        assert_eq!(rep.until, "{{ attempt }} == 5", "the runtime key is not substituted away");
        assert_eq!(rep.max_iterations, 5);
        // …and it really does stop at the Nth pass rather than one either side.
        for i in 1..5 {
            assert_eq!(rep.decide("out", i), crate::dag::RepeatDecision::Again { delay_secs: 2 }, "pass {i} is not the last");
        }
        assert_eq!(rep.decide("out", 5), crate::dag::RepeatDecision::Done, "the 5th pass ends the loop");

        // "Repeat whole workflow → all at once": the graph moved into a
        // template, called once per pass.
        let (names, _) = run(
            r#"
name: my-workflow
templates:
  - name: loop-body
    parameters: { pass: "1" }
    tasks:
      - { name: prepare, command: ["echo", "prepare"] }
      - { name: process, command: ["echo", "process"], depends_on: [prepare] }
tasks:
  - name: loop-pass
    template: loop-body
    arguments: { pass: "{{ item }}" }
    with_items: [1, 2, 3]
"#,
        );
        assert_eq!(
            names,
            vec![
                "loop-pass.0.prepare",
                "loop-pass.0.process",
                "loop-pass.1.prepare",
                "loop-pass.1.process",
                "loop-pass.2.prepare",
                "loop-pass.2.process",
            ],
            "three independent copies of the whole graph"
        );

        // "Repeat whole workflow → one after another": the body recurses with
        // `pass + 1` under a `when:` base case, so the expander unrolls the
        // passes into a chain instead of a fan.
        let (names, deps) = run(
            r#"
name: my-workflow
templates:
  - name: loop-body
    parameters: { pass: "1", passes: "1" }
    tasks:
      - { name: prepare, command: ["echo", "prepare"] }
      - { name: process, command: ["echo", "process"], depends_on: [prepare] }
      - name: loop-next-pass
        template: loop-body
        arguments: { pass: "{{ pass + 1 }}", passes: "{{ passes }}" }
        depends_on: [process]
        when: "{{ passes }} > {{ pass }}"
tasks:
  - name: loop-pass
    template: loop-body
    arguments: { pass: "1", passes: "3" }
"#,
        );
        assert_eq!(names.len(), 6, "three passes of two tasks, and no fourth: {names:?}");
        // The guard stopped the recursion — a 4th pass would add this name.
        assert!(
            !names.contains(&"loop-pass.loop-next-pass.loop-next-pass.loop-next-pass.prepare".to_string()),
            "`when: passes > pass` is the base case: {names:?}"
        );
        // …and each pass waits for the one before it. This is the whole
        // difference from the parallel shape above.
        assert_eq!(
            deps["loop-pass.loop-next-pass.prepare"],
            vec!["loop-pass.process"],
            "pass 2 starts after pass 1's last task"
        );
        assert_eq!(
            deps["loop-pass.loop-next-pass.loop-next-pass.prepare"],
            vec!["loop-pass.loop-next-pass.process"],
            "pass 3 starts after pass 2's last task"
        );
    }
    /// `image_pull_policy:` on a template call is refused, not dropped: a call
    /// that says `never` must not have its template's tasks pull. The policy
    /// reaches a template's tasks from the tasks themselves, or from
    /// `task_defaults`, which a call does not stand between.
    #[test]
    fn an_image_pull_policy_on_a_template_call_is_refused_not_dropped() {
        use crate::dag::ImagePullPolicy;
        let workflow = |defaults: &str, call: &str, leaf: &str| -> Result<DagSpec> {
            let spec: DagSpec = serde_yaml::from_str(&format!(
                "name: w\n{defaults}templates:\n  - name: body\n    tasks:\n      \
                 - {{ name: work, command: [\"true\"]{leaf} }}\ntasks:\n  \
                 - {{ name: go, template: body{call} }}\n"
            ))
            .expect("parse");
            expand(spec)
        };
        let policy_of = |spec: DagSpec| spec.tasks[0].image_pull_policy;

        let err = workflow("", ", image_pull_policy: never", "")
            .expect_err("a policy that would be dropped is an error")
            .to_string();
        assert!(
            err.contains("task 'go' cannot set `image_pull_policy:` on a `template:` call")
                && err.contains("task_defaults"),
            "got: {err}"
        );
        // Stated where it holds, it reaches the template's task.
        assert_eq!(
            policy_of(workflow("", "", ", image_pull_policy: never").unwrap()),
            Some(ImagePullPolicy::Never)
        );
        // For the whole workflow, it reaches a template's task through a call,
        // and the call is not refused for a default it did not write.
        let defaults = "task_defaults:\n  image_pull_policy: never\n";
        assert_eq!(
            policy_of(workflow(defaults, "", "").unwrap()),
            Some(ImagePullPolicy::Never)
        );
        // A template's task that states its own keeps it over the default.
        assert_eq!(
            policy_of(workflow(defaults, "", ", image_pull_policy: always").unwrap()),
            Some(ImagePullPolicy::Always)
        );
        // No policy anywhere: none on the task, and the executor's default.
        assert_eq!(policy_of(workflow("", "", "").unwrap()), None);
    }

    /// `repeat:` on a template call is refused, not ignored.
    ///
    /// Before this guard the field was dropped during expansion and the run
    /// executed the sub-DAG exactly once — a workflow that looks like it loops,
    /// submits cleanly, and quietly doesn't. The console's loop control offers
    /// "repeat in place" only on leaf steps for this reason; the engine refusing
    /// it is what keeps a hand-written spec (or an older one) from hitting the
    /// silent path instead.
    #[test]
    fn a_forge_token_on_a_template_call_is_refused_not_dropped() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
templates:
  - name: body
    tasks:
      - { name: work, command: ["true"] }
tasks:
  - name: go
    template: body
    forge_token: { permissions: { contents: read } }
"#,
        )
        .expect("parse");
        let err = expand(spec)
            .expect_err("a token that would be dropped is an error")
            .to_string();
        assert!(
            err.contains("cannot set `forge_token:` on a `template:` call"),
            "got: {err}"
        );
    }

    #[test]
    fn privileged_on_a_template_call_is_refused_not_dropped() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
templates:
  - name: body
    tasks:
      - { name: work, command: ["true"] }
tasks:
  - { name: go, template: body, privileged: true }
"#,
        )
        .expect("parse");
        let err = expand(spec).expect_err("privilege that would be dropped").to_string();
        assert!(
            err.contains("cannot set `privileged:` on a `template:` call"),
            "got: {err}"
        );
    }

    #[test]
    fn repeat_on_a_template_call_is_refused_not_dropped() {
        let spec: DagSpec = serde_yaml::from_str(
            r#"
name: w
templates:
  - name: body
    tasks:
      - { name: work, command: ["true"] }
tasks:
  - name: go
    template: body
    repeat: { until: "{{ attempt }} == 3", max_iterations: 3 }
"#,
        )
        .expect("parse");
        let err = expand(spec).expect_err("a loop that would be dropped is an error").to_string();
        assert!(err.contains("cannot set `repeat:` on a `template:` call"), "got: {err}");
        // The message has to name the way out, or the only signal is a refusal.
        assert!(err.contains("with_items"), "the error points at the fan-out alternative: {err}");
    }
}
