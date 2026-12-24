# Build a workflow end-to-end (UI guide)

> Audience: users who want to **author, run, chain, and version** workflows from
> the dagron console — no YAML-by-hand required.

This is the click-by-click path from an empty editor to a workflow that runs,
chains another workflow, and lands in Git for review.

---

## 0. What you can do in the UI

| Action | Where | Notes |
|---|---|---|
| **Author** a DAG visually or as YAML | Workflows → New | The two views stay in sync. |
| **Chain** another saved workflow as a step | a task's `workflow_ref` | The headline of this guide — §5. |
| **Call** a reusable sub-DAG declared in the same spec | `templates:` + a task's `template:` | DAG-of-DAGs without a second saved workflow — §5.5. |
| **Run** a workflow and watch it live | ▶ Run → run view | DAG graph colored by status; per-task logs over SSE. |
| **Control** a run | run view | Cancel, retry a task, rerun from failure. |
| **Schedule** it | editor → Schedules drawer | Cron-fired by the engine. |
| **Version** it in Git | editor → Sync to Git | Opens a pull request with the spec (§7). |

---

## 1. Bring up the stack (local)

The whole stack — Postgres, the engine, the authenticated API, and the web UI —
comes up with one command ([`compose.yaml`](../compose.yaml), validated with
podman):

```bash
podman compose up --build      # or: docker compose up --build
```

This starts:

- **postgres** — the datastore (source of truth).
- **engine** — the scheduler/reconcile loop + executors (`EXECUTOR=local`, so
  `command:` tasks run as local processes). It also runs the DB migrations.
- **dagron-api** (`:8080`) — the authenticated gateway, and the console: it
  serves the UI at `/` and the API under `/api` on the same origin.

Open **http://localhost:8080**.

> Before 0.9 the console was a separate `frontend` container on `:3000`.
> It is gone: `dagron-api` serves the same pages, and serving them from the
> same origin as `/api` is what makes live updates work.

> **Sign in** with the seeded admin from `compose.yaml`:
> `admin@local` / `dagron-admin`. (dagron-api owns login and mints its own
> session cookie — no external IdP needed for local dev.)

---

## 2. Author your first workflow

1. Go to **Workflows → New**.
2. The example gallery opens by itself: pick **Hello world** (or **Blank workflow**, or close it and just edit the default). The **Examples** button reopens it.
   You now have:

   ```yaml
   name: hello-world
   tasks:
     - name: greet
       command: ["sh", "-c", "echo hello from dagron"]
   ```

3. Toggle between **Visual** and **YAML** at the top. They are the same spec:
   - **Visual**: the **Blocks** rail on the left holds premade steps (S3
     staging, compression, CSV→Parquet, model training, webhooks, …) — click
     one to append it to the pipeline, or **drag it onto the canvas** to place
     it exactly where you want it (§2b). `+ Task` adds a blank node; drag a
     node’s bottom handle onto another node to add a dependency
     (`depends_on`); select a node to edit its command, retries, and timeout
     in the right panel; select an edge or node and press Delete to remove it.
     Cycles are blocked as you draw them.
   - **YAML**: full control, with the same live graph beside it.

   > **Rows that say what a node does.** The canvas draws one node per task,
   > so a task that is more than a command says so on its node: `⟳ ×3
   > parallel` for a fan-out, `✋ approval gate`, `⏳ waits 30s` (or `until URL
   > answers`, `until dataset lands`) for a sensor, `⛁ cached`, `↤ reads
   > build` for `env_from`, and `⚑ on failure · after all` for a hook, which
   > the engine wires to every other task without drawn edges. Selecting one
   > shows its own fields: an approval gate's message and timeout, a sensor's
   > condition (no command box), a cache key and max age, the variables read
   > from earlier tasks, and the hook kind.
   >
   > **When Visual is locked.** A field the editor doesn't know yet (a gang,
   > a child-run `type: workflow`, pod `resources`), or a known one in a shape
   > it can't read back losslessly, **disables the Visual tab** ("this workflow
   > uses features the visual editor can't edit — use the YAML tab") and lists
   > the fields responsible. Nothing is dropped: the spec is untouched and
   > fully editable as YAML.
4. Click **Save**. You’re redirected to the saved workflow; **▶ Run**, **Sync to
   Git**, **Delete**, and the **Schedules** drawer appear.

### The task fields

| Field | YAML key | Meaning |
|---|---|---|
| Command | `command` | argv to run, e.g. `["sh","-c","echo hi"]`. |
| Docker image | `docker_image` | container image to run the command in; empty = host executor. |
| Depends on | `depends_on` | task names that must finish first (the DAG edges). |
| Max attempts | `max_attempts` | retries on failure (default 1 = no retry). |
| Retry delay s | `retry_delay_secs` | base backoff; actual = base · 2^(attempt-1). |
| Retry max delay s | `retry_max_delay_secs` | clamp on the exponential backoff. |
| Timeout s | `timeout_secs` | per-task timeout. |
| Run when | `trigger_rule` | when the task fires vs its deps' outcomes: `all_success` (default), `all_done`, `one_failed`, `all_failed`, `none_failed`. |
| Runs workflow | `workflow_ref` | **chain another saved workflow** — see §5. |
| Calls template | `template` | **call a `templates:` sub-DAG declared in this spec** — see §5.5. |
| Arguments | `arguments` | values passed to the called template, filling its `parameters`. |
| (task kind) | `type: approval` | human approval gate: no command/ref; optional `approval_timeout_secs` + `approval_on_timeout` (`reject` by default, or `approve`); `approval_message` (text shown to the approver); `approval_show: ["<task>/<name>"]` (artifacts to review, e.g. `plan/plan.txt`); `binds: ["<task>/<name>"]` (pin the approval to those artifacts' exact bytes: approving needs their sha256, and the digests are written to `<gate>/approved.sha256` for `sha256sum -c` downstream); `approvers: [email or group:<name>]` (who may decide; the gateway answers 403 to anyone else); `not_triggerer: true` (whoever caused the run may not approve it: the person who submitted it, or, for a run a CI service or a parent run started, whoever that says asked). |

Run-level fields (top of the spec, beside `name`):

| YAML key | Meaning |
|---|---|
| `run_timeout_secs` | auto-terminate: cancel the whole run past this wall-clock budget. |
| `result_from` | the named task's output becomes the run's result (`GET /api/runs/:id/wait`). |

### 2b. The blocks palette (visual, Submit & re-run editors)

The workflow editor's **Visual** view, the Submit page, and the "Re-run with
changes" dialog all carry a **Blocks** rail: a searchable library of premade,
ready-to-run steps so data engineers, ML engineers, and data scientists can
compose a pipeline by clicking instead of writing spec by hand (the YAML view
is always there for fine-tuning). Two ways to use it:

- **Click** a block → it is appended and auto-chained onto the current end of
  the pipeline (the live preview / canvas redraws immediately).
- **Drag** a block onto the visual canvas → it is placed exactly where you
  drop it, unchained — then drag node handles to wire its dependencies.
- **Drag** a block onto a dependency **edge** (it highlights blue) → the block
  is spliced into it: `a → b` becomes `a → block → b`. Other tasks that
  depended on `a` keep their direct edge.

What's in the library (search with e.g. `s3`, `parquet`, `ml`):

| Category | Blocks |
|---|---|
| Tasks | shell task, Docker task, retrying task, task with timeout. |
| Data & storage | S3 create temp storage, S3 download input, S3 upload results, S3 delete temp storage (`all_done`), compress files (tar.gz), extract archive. |
| Data engineering | Clean CSV (a `step: csv-clean` task: a YAML recipe, no script; its panel lists the recipe's steps and checks the recipe as saving would), CSV → Parquet (pandas), Postgres → CSV export (psql), dbt run, data quality gate (fails the run on bad data). |
| ML & Python | Python script, train model (scikit-learn), evaluate model (accuracy gate), batch inference. |
| Integration | HTTP fetch → file (with retries), notify webhook (Slack/Teams). |
| Control flow | sub-workflow call, cleanup (`all_done`), failure handler (`one_failed`), approval gate. |
| Run settings | auto-terminate run, result-from task. |

Every block emits only fields the engine executes, with obvious inline
placeholders (`my-data-bucket`, `db-host`, `hooks.slack.com/…`) to edit in the
task panel or YAML. Notes for real use:

- Blocks that pass files use `${DAGRON_ARTIFACTS:-/tmp}` — with the artifact
  store on (`DAGRON_ARTIFACT_DIR`, [`CONFIG.md`](CONFIG.md)) host-executor
  tasks in a run share that directory. Containerized tasks don't share a
  filesystem; pass intermediates through external storage (the S3 blocks).
- Cloud/database credentials come from the executor's environment (host
  executor inherits the worker's env). The demo images install their CLI on
  the fly (`apk add aws-cli`, `pip install …`); bake your own image to make
  those steps fast.

---

## 3. Run it and watch

1. Click **▶ Run**. You land on the **run view** (`/runs/<id>`).
2. The DAG renders with nodes colored by status (pending → ready → running →
   succeeded/failed). Updates stream live over SSE — no refresh needed.
3. Click a task to open its panel: status, attempt count, and **logs/output**.
4. If something fails: **Retry** the task, or **Rerun from failure** to reset the
   whole failed frontier and resume. **Cancel** stops a running DAG: tasks
   that had not started are cancelled at once, and a running one is told to
   stop and given its grace (a container is told to stop, then removed). The
   run reads **stopping** until its running tasks' work is gone, and cancelled
   then; a task being stopped says so in its panel.

Try the **Diamond** starter next (`a → {b,c} → d`) to see real parallelism and a
retry policy on `d`.

---

## 4. A two-step pipeline (the building block)

Use the **Two-step sequence** starter:

```yaml
name: my-workflow
tasks:
  - name: prepare
    command: ["sh", "-c", "echo prepare"]
  - name: process
    command: ["sh", "-c", "echo process"]
    depends_on: [prepare]
```

In the visual view this is two nodes with one edge (`prepare → process`). Save and
run it. This is the unit you’ll **chain** next.

---

## 5. Compose: chain a workflow (`workflow_ref`) or call a sub-DAG (`template:`)

This is the “workflow of workflows” flow: a step in one workflow **runs another
saved workflow**. You compose pipelines you’ve already built instead of copying
their tasks.

### 5.1 Save the child

1. **Workflows → New → “Reusable sub-workflow (etl)”**. You get a
   build → process → publish pipeline named `etl`.
2. **Save** it. (The child must exist and be saved before a parent can reference
   it by name.)

### 5.2 Build the parent that calls it

1. **Workflows → New → “Chained workflows (calls etl)”**:

   ```yaml
   name: nightly
   tasks:
     - name: prepare
       command: ["sh", "-c", "echo prepare"]
     - name: run-etl
       workflow_ref: etl          # ← chain the saved `etl` workflow
       depends_on: [prepare]
     - name: notify
       command: ["sh", "-c", "echo done"]
       depends_on: [run-etl]
   ```

2. Notice the **`run-etl`** node renders as a **dashed “sub-workflow” node**
   showing `⧉ etl` — it has no command; it points at another workflow.
3. **Save**, then **▶ Run**.

### 5.3 What happens at run time

When the run starts, dagron-api **inlines** `etl`’s tasks in place of `run-etl`,
namespaced under it, and rewires the edges:

```text
prepare → run-etl.build → run-etl.process → run-etl.publish → notify
```

So the run view shows the *expanded* DAG — `prepare`, the three `run-etl.*`
steps, and `notify` — and runs it as one graph. The stored workflow keeps the
compact `workflow_ref` form; only the run is expanded.

### 5.4 Rules & guard rails

- A task is **either** a `command` (leaf) **or** a `workflow_ref` (call), never
  both.
- The referenced workflow is resolved **by name** from your saved workflows; an
  unknown name fails the run with `references unknown workflow '<name>'`.
- Chains can **nest** (a child may chain its own children). Reference **cycles**
  (A → B → A, or A → A) are rejected with the offending chain in the message.
- Depth and total-task caps stop a runaway fan-out from exhausting memory.

> **Authoring tip:** create new `workflow_ref` steps in the **YAML** view (set
> `workflow_ref: <name>` and drop `command`). The visual editor renders chained
> nodes and lets you wire their dependencies, but the reference target is edited
> in YAML.

### 5.5 A sub-DAG in the same spec (`template:`) — DAG of DAGs

`workflow_ref` composes two **saved** workflows. A `template:` composes within
one spec: declare a reusable sub-DAG under `templates:`, then call it from a
task. Nothing else has to be saved first, so the workflow is self-contained —
this is the **DAG of DAGs (template call)** example in the gallery:

```yaml
name: dag-of-dags

templates:
  - name: etl
    tasks:
      - { name: build,   command: ["sh", "-c", "echo build"] }
      - { name: process, command: ["sh", "-c", "echo process"], depends_on: [build] }
      - { name: publish, command: ["sh", "-c", "echo publish"], depends_on: [process] }

tasks:
  - { name: prepare, command: ["sh", "-c", "echo prepare"] }
  - { name: run-etl, template: etl, depends_on: [prepare] }
  - { name: notify,  command: ["sh", "-c", "echo done"], depends_on: [run-etl] }
```

At run creation the engine expands the call in place, exactly like a chain:

```text
prepare → run-etl.build → run-etl.process → run-etl.publish → notify
```

**In the visual editor** `run-etl` renders as a dashed **sub-DAG** node showing
`⧉ etl · 3 tasks`. Select it and the panel gives you the call itself: a
**Calls template** picker over every declared template (with its task count),
and an **Arguments** row per parameter that template declares — defaults shown
as placeholders, so calling a template tells you what it takes. The template's
*internal* tasks are edited in the YAML view; the call is edited visually.

The **Blocks → Control flow → “Sub-DAG (template call)”** block scaffolds both
halves at once (a two-task template plus a call wired onto the current end of
the pipeline), since a call is only valid alongside the template it names.

**Rules.** Except for `type: approval` tasks (a human gate that runs no command),
a task is exactly one of `command` (leaf), `template` (call), or
`workflow_ref` (chain). A `template:` must name a template declared in the same
spec, or one a `use:` block imports from a template library (a saved workflow
that declares `templates:`; see [`examples/iac/`](../examples/iac/README.md)) —
an unknown name is rejected on **Save**, not at run time. Templates may call
other templates. A `workflow_ref` may not appear *inside* a template (the
chain expander only walks top-level tasks, so it would be silently dropped), and
a chained workflow may not declare its own `templates:` (inlining copies its
tasks, not its templates) — both are refused with a message saying so.

Parameters, fan-out (`with_items`), conditionals and recursion build on the same
mechanism; see [`../examples/templates/`](../examples/templates/README.md).
Those specs run fine, but they lock the Visual tab (§2) — the canvas cannot
honestly draw a task that becomes N tasks.

### 5.6 Keeping a long spec short

A spec grows long because the same group of steps is written out once per
environment, stack or region. Work through these in order; each removes a
different kind of repetition.

**1. Move the repeated block into a template.** Find a group of tasks that appears
more than once, or appears with a few values changed. Put it under `templates:`
and call it with `template:`.

```yaml
templates:
  - name: stage
    parameters: { env: "", gated: "true" }    # everything the block varies on, with defaults
    tasks:
      - { name: plan,  command: [sh, -c, "plan {{ env }}"] }
      - { name: apply, depends_on: [plan], command: [sh, -c, "apply {{ env }}"] }

tasks:
  - { name: dev,  template: stage, arguments: { env: dev, gated: "false" } }
  - { name: prod, template: stage, depends_on: [dev], arguments: { env: prod } }
```

- Whatever differs between calls becomes a `{{ name }}` parameter with a default.
- A template sees only its own parameters. Pass anything from the outer spec through
  `arguments:`, for example `tf_dir: "{{ tf_dir }}"`.
- After expansion a call's tasks are named `<call>.<task>` (`prod.apply`), so name
  the call after what it represents.

**2. Put the variations on the call, not in the template.**

| You want | Write it on the call |
|---|---|
| A different environment or value | `arguments: { env: prod }` |
| Run only if a condition holds | `when: "{{ promote_through }} in [staging, prod]"` |
| Run only if an earlier step changed something | `when: "{{ tasks.changed.output }} == changes"` |
| Combine conditions | `and` / `or`, and `in [..]` / `not in [..]` (no parentheses; `and` binds tighter) |
| Run once per item | `with_items: [a, b]`, or `with_param: "{{ list }}"` |
| Run once per item an earlier step printed | `with_output_of: <task>` (that task prints a JSON array) |
| Order the calls | `depends_on: [dev]` |

A false `when:` removes the call and everything inside it.

**3. Remove per-task boilerplate.**

- `task_defaults:` sets shared values once (`max_attempts`, `retry_delay_secs`,
  `timeout_secs`, `docker_image`, `runner_class`, `priority`, `pool`, `env`). A task
  wins by setting its own value.
- Top-level `parameters:` with `param_schema:` gives the workflow one place for its
  inputs, checked (`required`, `enum`, `pattern`) before any task exists. A `pattern`
  on a value that is spliced into a shell command is also what stops a caller
  injecting shell.
- `environment:` names a stored variable set, available as `{{ env.NAME }}`, so
  values and secrets stay out of the spec.

**4. Share a template across workflows with `use:`.** When a template is useful in
more than one workflow, move it out of the spec. Save a workflow that declares
`templates:` and `tasks: []` (tag it `library`), then import it:

```yaml
use:
  - iac-library               # every template the library declares
  - ci-library/build          # one template, plus the templates it calls
```

- The import is by name and resolves to the library as saved *now*, so editing the
  library changes every workflow that imports it on its next run. To pin a workflow
  to a fixed copy, save the library under a new name and import that.
- A name defined both in the spec and in a library, or in two libraries, is refused
  rather than overridden; import `library/template` to take only what you need.
- A library may not itself `use:` another. A missing library or template, or a clash,
  is rejected on **Save**.
- `use:` is resolved by `dagron-api`. A bare engine or a file ingest refuses it with
  a message saying so.

A worked example, with Terraform, OpenTofu and Pulumi promotion workflows of 74 and
49 lines, is in [`../examples/iac/`](../examples/iac/README.md).

**Pick the right kind of reuse.**

- `template:` / `use:` — the same group of steps with different values. The main tool.
- `workflow_ref:` — run a whole saved workflow as one step (§5.1–5.3). It carries no
  arguments and cannot appear inside a template.
- A script file — for one task whose `command` is itself long. Templates reuse the
  DAG, not the code.

A good target is a spec that reads as a short `parameters` and `param_schema` block
followed by a list of calls, each saying what it is (`name`), what it needs
(`depends_on`), when it runs (`when`) and what differs (`arguments`).

---

## 6. Schedule it

In a saved workflow, open the **Schedules** drawer and add a cron expression
(engine’s 6/7-field form, `sec min hour dom mon dow [year]` — e.g. `0 0 * * * *`
= top of every hour). The engine fires it on the HA leader. Enable/disable or
delete schedules from the same drawer.

---

## 7. Version it in Git (reverse sync)

Click **Sync to Git** to save the current spec and **open a pull request** that
commits it to your configured repo (`dags/<name>.yaml`). The PR is review +
history; merging it does not redeploy by itself. Configure `GITHUB_TOKEN` /
`GIT_REPO` on dagron-api first — until then the button returns a clear “not
configured” error.

---

## 8. Spec reference (quick)

```yaml
name: <workflow-name>           # required
run_timeout_secs: 3600          # optional: auto-terminate the whole run (wall clock)
result_from: <task-name>        # optional: that task's output becomes the run result
parameters: { stack: "", action: plan, shards: "4" }   # optional defaults, overridable per run
param_schema:                   # optional: rules checked when a run is triggered (400 if broken)
  stack:  { required: true, pattern: "[a-z][a-z0-9-]+" }   # pattern must match the whole value
  action: { enum: [plan, apply], description: "shown to whoever triggers it" }
  shards: { type: int, min: 1, max: 64 }   # type: string (default) | int (whole number; min/max) | bool (true/false)
max_active_runs: 1              # optional: cap on concurrently running runs of this workflow
concurrency_key: "{{ stack }}"  # optional: make that cap per key (one run per stack); needs max_active_runs
when_full: queue                # optional: a run over the cap waits its turn (queue), or takes the place
                                # of the one before it (supersede, with a cap of 1); refused unless said
templates:                      # optional: reusable sub-DAGs (§5.5)
  - name: <template-name>
    parameters: { key: default }  # optional defaults, overridable per call
    tasks: [ … ]                  # the sub-DAG, same task shape as below
use: [<library>, <library>/<template>]   # optional: import templates from a saved library workflow (§5.6)
task_defaults: { max_attempts: 2, timeout_secs: 600 }   # optional: shared task values, a task's own wins (§5.6)
tasks:
  - name: <task-name>           # required, unique
    # exactly one of:
    command: ["sh", "-c", "…"]  #   leaf: argv to execute
    template: <template-name>   #   call: expand a `templates:` sub-DAG here
    arguments: { key: value }   #     (with `template`) fills its parameters
    workflow_ref: <other-name>  #   chain: run another saved workflow here
    depends_on: [<task>, …]     # edges; must be acyclic
    docker_image: alpine:3.20   # container to run in (leaf only; empty = host)
    trigger_rule: all_success   # or all_done | one_failed | all_failed | none_failed
    max_attempts: 1             # retries (leaf only)
    retry_delay_secs: 0         # backoff base (leaf only)
    retry_max_delay_secs: 300   # clamp on the exponential backoff (leaf only)
    timeout_secs: 25            # per-task timeout (leaf only)
  - name: <gate-name>           # human approval gate: no command/ref
    type: approval
    approval_timeout_secs: 3600 # optional deadline…
    approval_on_timeout: reject # …and what it does: reject (default) | approve
    approval_message: "Apply the plan to prod?" # shown to the approver
    approval_show: ["plan/plan.txt"]            # artifacts they should read first
    binds: ["plan/tfplan"]                       # approval covers these exact bytes; apply verifies <gate>/approved.sha256
    approvers: ["group:release"]                # who may decide (email or group:<name>); omit = anyone signed in
    not_triggerer: true                         # whoever started the run may not approve it
```

### 8.1 Action workflows (`action:`)

An **action workflow** is a typed runbook for a change to a Kubernetes cluster
that an agent may propose and dagron runs safely ("dagron actions", a working
name). It has no `tasks:` of its own. Its `action:` block is checked when the
workflow is saved (`400` with the reason, and `dagron validate` offline), and
dagron compiles it into two ordinary workflows. It is never run as written:
`POST /api/runs` or a workflow's **Run** refuses it, and it takes no schedule
(a schedule of one is refused, and a workflow that has schedules is not made
into one until they are deleted). A workflow with both `action:` and `tasks:`
is refused too: dagron before action workflows ignored the key and ran the
tasks. Saving one needs dagron-api's Postgres build: its apply run's gate is
bound to the plan (`binds`), which a one-node (SQLite) install cannot check.

> **Not executed yet.** This release validates action workflows and compiles
> them; it does not run them. The `dagron-step-kube` binary and image that the
> compiled tasks name, and the intent flow that proposes an action and starts
> its plan and apply runs, are not shipped yet. What follows under **What it
> compiles to** describes the runs the compiler emits, not something you can
> start today.

```yaml
name: k8s-scale                 # required
version: 3                      # optional, ignored: the registry keeps every version
tags: [kubernetes]              # optional; the compiled runs also carry `action` and the class
team: platform                  # optional, as on any workflow
action:
  class: k8s.scale              # k8s.restart | k8s.scale | k8s.rollback | k8s.cordon-drain
  inputs:                       # typed; each becomes a parameter with its rule (param_schema)
    namespace: { type: string, pattern: "[a-z0-9-]{1,63}" }   # a string must say its pattern
    kind:      { type: enum, values: [Deployment, StatefulSet] }
    name:      { type: string, pattern: "[a-z0-9.-]{1,63}", description: "shown to the caller" }
    replicas:  { type: int, min: 0, max: 200 }               # int: min/max; bool: true/false
    # default: <value> makes an input optional; without one it is required.
    # Given, a value may not be empty.
  target: "k8s:{{ namespace }}/{{ kind }}/{{ name }}"   # the lock key, from the inputs
  preconditions: [object_exists, not_paused, hpa_absent_or_within]   # object_exists required
  blast_radius:                 # declared; the plan computes the actual numbers
    scope: workload             # workload | namespace | node | cluster, no narrower than the class
    reversible: true            # required: said, not assumed
    data_loss: false            # required
    limits: { max_delta_ratio: 0.5, min_replicas: 1 }   # k8s.scale needs one of its three
  verify:
    timeout: 5m                 # at most 1h
    checks: [rollout_complete, ready_replicas_eq_target]
  rollback: restore_snapshot    # restore_snapshot | none
  service_account: dagron-action-k8s-scale   # must be in DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS
  approval:                     # required: who decides an apply that needs a human
    approvers: ["group:sre-oncall"]          # at least one; only these answer the gate
    timeout: 15m                # default 15m, at most 24h; unanswered, the gate rejects
```

What each class takes. An input, precondition, check or limit a class does not
list is refused, as is any key the block does not have. Every class also takes
an optional `cluster` input, which the target must then name. The ones in
**bold** are required: a class is not safe without them, so an empty list does
not drop them.

| Class | Inputs (required, *optional*) | Preconditions | Checks | Limits | Rollback |
|---|---|---|---|---|---|
| `k8s.restart` | `namespace`, `kind` (enum of Deployment, StatefulSet, DaemonSet), `name` | **`object_exists`**, `not_paused`, `pdb_headroom` | `rollout_complete`, `ready_replicas_eq_desired` | `max_pods` | `none` or `restore_snapshot` |
| `k8s.scale` | `namespace`, `kind` (Deployment, StatefulSet), `name`, `replicas` (int, with `min` ≥ 0 and `max`) | **`object_exists`**, `not_paused`, `hpa_absent_or_within` | `rollout_complete`, `ready_replicas_eq_target` | at least one of `max_delta_ratio`, `min_replicas`, `max_replicas` | `restore_snapshot` |
| `k8s.rollback` | `namespace`, `name`, *`kind`* (Deployment), *`revision`* (int, with `min` ≥ 1) | **`object_exists`**, `not_paused`, **`revision_exists`** | `rollout_complete`, `on_target_revision` | `max_pods` | `restore_snapshot` |
| `k8s.cordon-drain` | `node`, *`allow_local_storage`* (bool: evict a pod with an `emptyDir` or a generic ephemeral volume, whose data is lost; refused unless `true`) | `object_exists`, **`pdbs_allow_eviction`**, **`not_last_ready_node`** | `node_unschedulable`, `no_evictable_pods` | **`max_pods`** | `restore_snapshot` |

The target is the apply run's lock key (`concurrency_key`), except for
`k8s.cordon-drain`, whose lock key is the class itself, so one drain runs at
a time in a dagron, from any workflow and whatever the node (each judges the
pool of other ready nodes); a drain's target is still checked as below. It must name every
input that identifies the object (`namespace`, `kind`, `name`, `node`,
`cluster`, where declared) and no other input: a key that also held what is
done (`replicas`) would let two applies on one object run at once. It is
checked against the inputs' rules when the workflow is saved, so that every
value a run may be given renders one key for one object:

- two inputs have `/` or `:` between them, and no input it names can hold
  either (its pattern, or an enum's values), so no two objects share a key;
- rendered with the longest value each input allows, it fits 200 bytes
  (`concurrency_key`'s limit). A pattern with `+` or `*` has no longest value
  and is refused there: bound it (`{1,63}`). A name of 253 characters does not
  fit beside a namespace; the example takes 63.

`blast_radius.reversible: true` needs a rollback.

**What it compiles to** (what the compiler emits; nothing runs it yet). Every
task but the gate is a `step: kube-action`
task, which runs the `dagron-step-kube` image (`DAGRON_STEP_KUBE_IMAGE`
overrides it) as the class's ServiceAccount, with `artifact_api: true` and
`isolation.network: allow:dagron-action`. The operator makes that allowlist
(`DAGRON_TASK_NETWORK_ALLOWLISTS`); it should reach the Kubernetes API server
and dagron-api and nothing else. Until it exists, no action runs. Its gate
asks the namespace's network sentinel (`engine.taskNetworkSentinel`), which
the list must not take in (the step's README, "Network").

- The **plan** run, `action-plan`: `snapshot → preconditions → plan`. It reads
  the target, checks the preconditions in order, and does a server-side dry
  run, writing `plan/plan.json` and its sha256. Nothing reaches the target but
  reads and the dry run.
- The **apply** run, `action-apply`: `plan → approve → drift_check → apply →
  verify`, then `rollback` if apply or verify failed, and `record` once every
  other task has ended. `plan` brings in the plan run's `plan/plan.json` and
  refuses it unless its sha256 is the digest the intent recorded (that
  cross-run read needs A4's route, and is not served yet). `approve`
  is a `type: approval` gate that `binds: [plan/plan.json]`, with
  `not_triggerer: true`, the block's approvers and timeout, and
  `approval_on_timeout: reject`; it is left out when the policy allows the plan
  without a human. `drift_check` reads the target again and refuses if it
  moved since the plan. A refused gate or a drifted target starts no rollback,
  as nothing was applied: `rollback` is on `[apply, verify]` with
  `trigger_rule: one_failed`, and where nothing was applied both are skipped,
  which is no failure. A failed or cancelled apply, or a failed verify, starts
  it. A whole run cancelled, or past its deadline, stops `rollback` and
  `record` too; what then becomes of a change already written is the intent's
  to recover (not built yet). The run has `max_active_runs: 1`,
  `concurrency_key: <target>` and `when_full: refuse`, under one name for
  every class, so a target has one apply at a time whatever class asks. The
  engine counts `max_active_runs` by workflow name and key, and that name
  (`action-apply`) is every action workflow's, so the lock holds across
  workflows. A drain's key is its class (`k8s.cordon-drain`), so one drain
  runs at a time in a dagron, from any workflow and whatever the node: each
  judges the pool of other ready nodes. The last-ready-node check is no
  guard across independent drain writers (a second dagron on the cluster,
  a person running `kubectl drain`, an autoscaler): each can pass it at the
  same moment. Serialise them yourself.

**What the step does** (`dagron-step-kube`, its reference in
[`crates/dagron-step-kube/README.md`](../crates/dagron-step-kube/README.md)).
Each operation leaves a document for the next: `snapshot/snapshot.json`,
`preconditions/checks.json`, `plan/plan.json` (with `limits` and `exceeds`),
`drift_check/drift.json`, `apply/touched.json`, `verify/verdict.json`,
`rollback/rollback.json` and `record/action.json`. Every write to the target
object is a merge patch of the class's fields alone and carries the
resourceVersion it was read at. A drain's evictions are no patch: each goes
through the Eviction API, bound to the uid of the pod it judged, and only
for the pods the approved plan named: the approval covers exactly those
pods, by uid. Another pod found on the node is listed and left, for verify
to judge, and so is a pod made again under a planned pod's name (a new uid),
which apply lists as made again and does not evict. Every write,
patch or eviction, is logged in `touched.json` before it is sent.
`drift_check` refuses a plan that exceeds one of its limits where the run has
no gate (a `k8s.scale` from 4 to 9 replicas under `max_delta_ratio: 0.5` is a
change of 1.25, which exceeds it, so is refused without a gate), an approval
that does not cover the plan's bytes, and a target whose spec or class fields
moved (a status change alone is not drift); `apply` checks the plan's bytes
and the approval again itself. A rollback restores the snapshot only over the
state apply left, and refuses, saying the target is to be quarantined, over
any other. The chart makes each class's ServiceAccount and Role
(`actions.rbac`), which is off by default; `k8s.cordon-drain` is granted
cluster-wide (a ClusterRole over nodes, pods and evictions), so it is in
`actions.classes` only where it is added. A class's ServiceAccount is
refused to any task but a `kube-action` step task in the step's own image,
and to any such task but one of a run an action intent made (its plan run or
its apply run, as the run's provenance mark says): a task a workflow writes
by hand that names one fails at dispatch. The chart renders
`k8s.cordon-drain`, `k8s.restart` or `k8s.rollback` only with
`actions.admissionPolicy.enabled: true` (Kubernetes 1.30+). What each
policy holds: the drain account may change a node's `spec.unschedulable`
and nothing else of it, and evicts no pod in `excludedNamespaces`; the
restart account may change the pod template's `restartedAt` annotation and
nothing else of the workload (its replicas, strategy, volumeClaimTemplates
and every other spec field are held, for a Deployment, a StatefulSet and a
DaemonSet alike); the
rollback account may change only the code the pods run and how: of each
container of a name the template already had, its image, pull policy,
command, args, working directory, env literal values, resource limits
and requests, ports without a `hostPort`, probes, lifecycle hooks,
`resizePolicy`, `restartPolicy`, terminal settings and termination
message; of the template, its `activeDeadlineSeconds`, `restartPolicy`,
`terminationGracePeriodSeconds` and `restartedAt` annotation. Everything
else is held as it was: the Deployment's own spec (`replicas`, `paused`,
`strategy`, `selector` and the rest), the template's labels and other
annotations, every other PodSpec field (its identity, placement, DNS,
volumes, image pull secrets, resource claims and the rest), and of a
container its `securityContext`, mounts, devices, `envFrom`, env sourced
by `valueFrom` and `resources.claims`. CONFIG.md lists each field, and a
test puts every field Kubernetes defines on one side. A rollback to a
revision that differs in a held
field (its template annotations, say) is denied: the action ends in
`admission_denied`. Neither account may change the workload's
labels, annotations, owners or finalizers. No policy narrows reads.

A drain's apply run holds the one drain lock (its `concurrency_key` is the
class) from its start, its approval gate included: **an unanswered drain
approval refuses every other drain** (`when_full: refuse`) until its run
is answered or times out (`run_timeout_secs`). The refusal names the run
that holds it (`; held by run <id>`), whichever action workflow's it is, so
its approval can be found and answered. The compiled runs' names
(`action-plan`, `action-apply`) are reserved: no workflow of tasks so named
is saved or run, so nothing else can hold the lock. And no action workflow
may be named `intents` (in any case): an action is proposed at
`/api/actions/{name}/propose`, and `/api/actions/intents/…` is where its
intents are read.

The compiled runs take the inputs as parameters, plus `intent_id`, and the
apply run `plan_run` and `plan_digest` (64 hex characters). A value outside
an input's rule is refused before any task exists, as is an empty one; an
input left out takes its default. An `int` is written in plain decimal: `+5`
and `05` are refused, so a task is given one text for one number (and an
`int` parameter's `enum` choice written `05` is refused when the workflow is
saved, as no value could choose it).

The example is [`examples/actions/k8s_scale.yaml`](../examples/actions/k8s_scale.yaml).

### 8.2 The example gallery

The example gallery opens by itself on **New workflow** while the workspace
has no saved workflows; after that the **Examples** button opens it. A
checkbox at its foot ("Show examples when I start a new workflow") overrides
that either way, for your browser. It is also the catalogue of the **Blocks**
rail: a Workflows / Blocks toggle under one search, where picking a block adds
it to the workflow being edited, and the rail's **Browse all examples and
blocks** link opens it on the rail's search. On a saved workflow's page it
lists blocks only, since loading a whole example would replace the workflow.
A card's thumbnail draws a fan-out as its copies (dashed when the count is
only known at run time) and a hook last, joined by dashed edges.

The example gallery holds one starter per feature, grouped by
what it shows: basics, composition (templates, fan-out, chaining), control
flow (parameters, `when:`, branching on a task's output, fan-out from output),
reliability (retries, timeouts, hooks), people and time (approval gates,
sensors), data (datasets, cache), operations (concurrency, deadlines, a run's
result) and steps (`step: csv-clean`, which needs the Docker executor). They
are defined in [`../frontend/src/lib/starters.ts`](../frontend/src/lib/starters.ts),
and a test parses each with dagron's own parser (a chained one, which only
dagron-api can resolve, is checked to name another starter instead). A few
are also standalone
files in [`../examples/ui/`](../examples/ui/). The richer template patterns —
parameters, fan-out, conditionals, recursion — live in
[`../examples/templates/`](../examples/templates/README.md); they save and run
through this API too, but only the plain call (§5.5) is *visually* editable.

---

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `references unknown workflow 'X'` on Run | Save workflow `X` first (chained children must exist). |
| `workflow reference cycle: …` | A chain loops back on itself; break the cycle. |
| `task '…' needs a command (leaf), a template (sub-DAG call) or a workflow_ref (chain)` | A task needs exactly one of the three. |
| `task '…' calls unknown template 'X'` | Declare `X` under `templates:` (names are spec-local). |
| Visual tab is disabled | The spec uses features the visual editor can't represent; the banner lists them. Edit it in YAML (§2). |
| Visual tab says “Can’t render graph” | The YAML has a structural error; the message points at it. Fix it in YAML. |
| Sync to Git returns “not configured” | Set `GITHUB_TOKEN` and `GIT_REPO` on dagron-api (§7). |
| Run stays `pending` | The engine container isn’t running, or `EXECUTOR` can’t run the command; check `podman compose logs engine`. |
