# dagron-state — run what a SQL change actually needs rebuilt

`dagron-state` turns a **backfill planner's state plan** — the minimal, topologically
ordered set of SQL models a change requires rebuilding — into a dagron run graph, and
submits it.

The planner answers *"given this SQL change, what is the minimal set of models to
rebuild?"* It is a library with no binary and no service, deliberately: it has to stay
embeddable by any orchestrator. This crate is the other half — the surface that makes
that answer runnable for someone who already has dagron.

## Quickstart

```sh
# 1. Plan: what does this SQL change actually require rebuilding?
freshet plan --project ./models --state .planner/state.json --json > plan.json

# 2. Explain: read it before you run it. No side effects.
dagron-state explain plan.json

# 3. Run it, through the dagron you already have.
jq '{plan: ., options: {command_template: ["sh","-c","dbt run --select {{ model }}"]}}' plan.json \
  | curl -sS -X POST http://localhost:8080/api/state/plans/submit \
      -H 'content-type: application/json' -H "authorization: Bearer $DAGRON_TOKEN" -d @-
```

Nothing in steps 1–2 touches a network, a database, or a running dagron. Step 3 is
the only one that creates anything.

For where the plan JSON comes from in CI — and the state-file discipline that
decides whether any of this is correct — see
[`docs/STATE_PLAN_USECASES.md`](../../docs/STATE_PLAN_USECASES.md), which also maps
27 use cases across analytics-engineering, platform, DS/ML and SRE roles.

## Architecture

Two boundaries carry this design, and neither is a linker edge. The planner reaches
this crate as **JSON on a frozen contract**, and this crate reaches its host through
**one trait**. That is what lets the component move without moving dagron.

```mermaid
flowchart LR
    subgraph planner["Freshet — any binding"]
        cli["freshet CLI / C-ABI / WASM / Python"]
    end

    subgraph comp["dagron-state (this crate)"]
        wire["wire — frozen PlanResponse<br/>mirrored, not imported"]
        compile["compile — edges, task names,<br/>command rendering"]
        explain["explain — summary, markdown, Mermaid"]
        spec["spec — the workflow YAML subset"]
        router["router — /contract /plans<br/>/plans/explain /plans/submit"]
    end

    subgraph host["host"]
        adapter["PlanSubmitter<br/>(dagron-api adapter, or HTTP)"]
        runs["POST /api/runs"]
    end

    cli -->|"plan JSON"| wire
    wire --> compile
    compile --> spec
    compile --> explain
    router --> compile
    router --> explain
    spec -->|"YAML"| adapter
    adapter --> runs

    classDef seam fill:#fde68a,stroke:#b45309,color:#000
    class wire,adapter seam
```

The two shaded nodes are the seams. `wire` is where the planner's contract lands
(duplicated on purpose, guarded by a version constant and a fixture captured from
the real CLI); `PlanSubmitter` is the only thing a host must implement.

## Call flow

A submit is deliberately two steps, because the first one is free and the second
one is not. `/plans/explain` never writes anything, so a reviewer can ask "what
would this do" without risk; only `/plans/submit` reaches the run service.

```mermaid
sequenceDiagram
    autonumber
    actor Dev as developer / CI
    participant SL as freshet
    participant DS as dagron-state
    participant H as host (dagron-api)
    participant R as run service

    Dev->>SL: plan --json
    SL-->>Dev: PlanResponse (minimal model set)

    Dev->>DS: POST /plans/explain
    DS->>DS: compile → spec, then explain
    DS-->>Dev: summary + rows + markdown + Mermaid

    Note over Dev,DS: read-only so far — nothing has run

    Dev->>DS: POST /plans/submit
    DS->>DS: compile → workflow YAML
    DS->>H: PlanSubmitter::submit(yaml)
    H->>R: parse → expand → validate → create run
    R-->>H: run_id
    H-->>DS: run_id
    DS-->>Dev: 201 {run_id, model_count, models}
```

An empty plan stops at the compile step with a `422`: well-formed request, nothing
to rebuild, no run to make of it.

## The `state` noun, not `backfill`

dagron already has `backfill`, and it means something else:

| | `backfill` | `state` |
|---|---|---|
| Input | a time window `[from, to]` | a state diff (SQL vs. last committed fingerprints) |
| Unit | cron fire-times | models, with column-level attribution |
| Object | a paced `backfills` job with a cursor | a run |
| Endpoint | `POST /api/backfills` | `POST /api/state/plans/submit` |

They are not the same feature and are not merged. A state plan has no cron, so it
targets the run-submit path rather than the `backfills` table.

## Routes

Paths are **mount-relative** — the component does not decide where it lives. dagron
mounts it at `/api/state`.

| Route | In dagron | What it does |
|---|---|---|
| `GET /contract` | `/api/state/contract` | The wire contract revision this build reads, and the move contract (`move_contract`) |
| `POST /plans` | `/api/state/plans` | Compile a plan → workflow YAML. Submits nothing. |
| `POST /plans/explain` | `/api/state/plans/explain` | Why each model rebuilds: summary, rows, markdown, Mermaid |
| `POST /plans/submit` | `/api/state/plans/submit` | Compile, then submit as a run |
| `POST /moves` | `/api/state/moves` | Compile a warehouse move → workflow YAML. Submits nothing. See [Warehouse moves](#warehouse-moves) |
| `POST /moves/submit` | `/api/state/moves/submit` | Compile a move, then submit it as a run |

`POST /plans` and `POST /plans/explain` are the explainability surface: *what would
this SQL change rebuild, and as what run graph* — with no side effects. It is the
same question `dagron-plan` answers for workflow changes. The console renders the
explanation at **/state**; the markdown and Mermaid are for pasting into a pull
request, which GitHub renders natively.

## CLI

`dagron-state` is also an offline binary, following this module's
one-binary-per-concern convention (`dagron-plan`, `dagron-import`,
`dagron-autopsy`). It never talks to a dagron — piping the result is your step.

```sh
freshet plan --project ./models --json | dagron-state explain -
```

`validate`, `envelope` and `verdict` read a deploy target's manifest; see
[Target manifests](#target-manifests).

```markdown
## State plan

**2 of 5 models rebuild — 60% pruned**

| Model | Why | Unit | Waits on |
|---|---|---|---|
| `stg_orders` | directly changed | full model | — |
| `mart_revenue` | downstream of `stg_orders` via `amount`, `order_id` | full model | `stg_orders` |
```

```text
dagron-state explain <plan.json|->
dagron-state plan    <plan.json|-> [--command '<shell>']
dagron-state contract

  --command <shell>  per-model argv as `sh -c <shell>`. `plan` needs a command
                     from somewhere: this flag, or the envelope's own
                     `options.command_template`. It refuses to guess one.
  --sequential       chain the plan instead of deriving parallel edges
  --mermaid          print only the Mermaid graph
  --json             print the explanation as JSON
  --exit-code        return 2 (not 0) when the plan is non-empty
```

Input is either a bare planner `PlanResponse` or a full envelope — told apart by the
presence of a `plan` key, so the planner's own output works unwrapped. An explicit
`--command` always wins over one carried in the envelope. Exit codes
follow `dagron-plan`, which follows `git diff`: `0` success, `1` error, and `2` with
`--exit-code` when the plan is non-empty (the CI gate shape).

The pruning percentage in the summary appears **only** when you pass `graph`. That
is unchanged by contract v2: a plan carries the edges among the models it rebuilds,
never the models it skipped, so the project total still has to come from the caller.
Claiming a saving it cannot measure would undercut the one number worth reporting.

## Target manifests

An envelope has two halves that change at different speeds: the **plan**, new
with every commit, and the **setup** — the command each model runs, its env and
secret names, ordering, retries, the project graph — which changes when the
warehouse does. Assembling both by hand beside every plan is where mistakes
come in, so the setup is written once per deploy target, in the repository:

```yaml
# .dagron/state/prod.yaml
target: prod                     # the file is named after it; runs are tagged target.prod
contract: planner-embed/7        # the planner's wire revision; newer than this build is refused
graph: state-graph.json          # optional {model: [upstreams]}, from the repository root
options:                         # the envelope's `options`, verbatim (CompileOptions)
  command_template: ["dagron-step-sql"]
  env: { SQL_ENGINE: "{{ dialect }}", SQL_MODE: script, SQL_STATEMENT: "{{ sql }}" }
  secret_env: { SQL_PASSWORD: WAREHOUSE_PROD_PASSWORD }
auto_approve:                    # optional: which plans need no reviewer
  max_models: 3
```

```sh
dagron-state validate                       # every manifest in .dagron/state
dagron-state envelope .dagron/state/prod.yaml plan.json \
  --commit "$CI_SHA" --repo "$CI_FORGE_HOST/$CI_REPO" --ci-run "$DAGRON_RUN_ID" > state-envelope.json
dagron-state verdict .dagron/state/prod.yaml state-envelope.json   # nothing | small | rebuilds
```

`validate` checks a manifest before any plan exists, offline. It refuses an
unknown key, naming the nearest one; a `target` that is not the file's name; a
`contract` newer than this build reads; a tag dagron would refuse (`sha:abc` —
dagron's tags are `[A-Za-z0-9_.-]`); a variable name that is not one; a graph that
does not parse or has a cycle; and options that do not compile, which it finds by
compiling a probe plan through the same `compile()` the API runs; and an
`auto_approve.max_models` of 0. It warns about a
placeholder that will not be filled — `{{ modle }}`, `{{model }}`. Exit 1 on an
error; a warning alone does not fail it.

`envelope` joins a manifest with the planner's own output (`freshet plan --json`)
into one ordinary envelope: the manifest's options with the target's tag and each
`--tag` appended, `--env NAME=value` added for this plan alone (one the manifest
sets is refused), the graph inlined, and the plan carried exactly as the planner
wrote it — `next_state` and fields this crate does not mirror included. Its
`provenance` block says where the plan came from: `kind` (`plan`, or `restate` with
`--restate`, which also tags the run `state-restate`), the manifest's `target`, and
`--repo`, `--commit` and `--ci-run`, each checked for its shape. `compile` carries
the block onto every task's `input`, and `explain` says it under the summary. It
compiles the result first and refuses what `compile` would, so a plan made without
`--sql` for a manifest that runs `{{ sql }}` fails here, not after a reviewer has
read it. An empty plan still makes an envelope. None of the three subcommands takes
`--command` or `--sequential`: a target's command and ordering are its manifest's.

`verdict` says whether an envelope needs a person, under the manifest's
`auto_approve`: `nothing` (no model rebuilds), `small` (at most `max_models`, with
no warning `explain` would show — a widened write, statements that are not atomic —
not a restatement, and not a cold plan, which the planner marks `"cold": true` when it
had no committed state to diff against), or `rebuilds`. The word alone goes to stdout, for a
pipeline's `when:`; each reason goes to stderr. It takes the envelope rather than
the bare plan, and refuses one for another target, because the policy is a
target's. Without `auto_approve`, every plan that rebuilds anything is `rebuilds`.

[`examples/state`](../../examples/state/README.md) is a working layout — manifest,
graph, a sample plan, and the dagron-ci pipeline that plans after a merge, holds the
envelope for approval in the console (State plans → Pending) unless its verdict is
`small`, and applies exactly the approved bytes, parked on the rebuild run. `docs/STATE_PLAN_USECASES.md`, "Reviewed apply", has the design.

## Use it

The planner's CLI assembles the envelope and posts it for you:

```sh
freshet submit --project ./models --state .planner/state.json \
  --to http://localhost:8080/api/state/plans/submit \
  --command 'dbt run --select {{ model }}' \
  --header "authorization: Bearer $DAGRON_TOKEN"
# submitted 2 model(s) -> run 0f0c…
```

Nothing about that couples the planner to this component: it posts its own wire
contract to a URL you supply, and forwards `options` without reading them. Any
client that can POST JSON works the same way — the CLI is a convenience, not a
requirement:

```sh
freshet plan --project ./models --state .planner/state.json --json \
  | jq '{plan: ., options: {command_template: ["sh","-c","dbt run --select {{ model }}"]}}' \
  | curl -sS -X POST http://localhost:8080/api/state/plans/submit \
      -H 'content-type: application/json' -H "authorization: Bearer $DAGRON_TOKEN" -d @-
```

```json
{ "run_id": "0f0c…", "model_count": 2, "models": ["stg_orders", "mart_revenue"] }
```

### Try it without a dagron

```sh
cargo run --example dev_server        # 127.0.0.1:8787, loopback only, no auth
```

`examples/dev_server.rs` mounts **this router, verbatim** behind a `PlanSubmitter`
that prints the YAML and mints a fake run id. So it is not a mock of the compile
path — it is the compile path, and a plan that compiles there compiles in dagron.
It is also the smallest existence proof of the host seam: if your own submitter is
much harder than those thirty lines, the difficulty is in your run API, not here.

### The request

```jsonc
{
  // The planner's PlanResponse, verbatim. From contract v3 each model may carry
  // `replace` — what its rebuild does to the relation, and whether the planner had
  // to widen the declaration to a full refresh. See "Replace ops" below. From v4 it
  // may also carry `sql`, the statements that perform it. See "Rendered SQL".
  "plan": { /* … */ },

  // Optional. Two uses: edges for plans from a v1 planner (a v2 plan's own
  // `depends_on` wins), and project size — only this can supply the total, so
  // the pruning percentage in an explanation depends on it.
  "graph": { "mart_revenue": ["stg_orders", "dim_customer"] },

  "options": {
    "workflow_name": "state-plan",
    // Required. `{{ model }}`, `{{ unit }}`, `{{ partitions }}` substitute per
    // model, as do `{{ replace }}`, `{{ partition_column }}` and `{{ unique_key }}`
    // (empty when the plan carries no replace op), and `{{ sql }}` / `{{ dialect }}`
    // (contract v4; refused, not emptied, when a model carries no SQL).
    "command_template": ["sh", "-c", "dbt run --select {{ model }}"],
    "ordering": "derived",        // or "sequential"
    "max_attempts": 3,
    "timeout_secs": 600,
    // Every task's env. Values expand the same placeholders, per model — the way
    // multi-line SQL reaches a task without a shell quoting it.
    "env": { "DBT_PROFILES_DIR": "/etc/dbt" },
    // Env resolved from dagron secrets at dispatch: variable -> secret NAME. The
    // credential never travels in the plan or this envelope; the task gets
    // `value_from: { secret: … }`. A name in both `env` and here is refused (400).
    "secret_env": { "SQL_PASSWORD": "WAREHOUSE_PASSWORD" },
    "tags": ["state-plan"]
  }
}
```

### Status codes

| Code | When |
|---|---|
| `201` | Submitted; body carries the `run_id` |
| `400` | The planner reported a failure, no `command_template` was given, the template uses `{{ sql }}` and the plan carries no SQL, or a variable is in both `env` and `secret_env` |
| `401` | No valid credential (dagron layers its own auth over this component) |
| `422` | The plan is **empty** — nothing to rebuild |
| `429` | The host is at a capacity limit and made no run: in dagron, the in-flight caps (`MAX_INFLIGHT_RUNS`, `MAX_INFLIGHT_TASKS`) or the workflow's `max_active_runs`. Submit the same plan again later |

`422` rather than `400` for an empty plan is deliberate: "nothing to rebuild" is the
planner's *good* outcome. A caller planning on every commit hits it constantly and
should not have to treat it as a client error.

## Replace ops

From contract v3 a plan says not just *which* partitions rebuild but what that
does to the relation: `insert_overwrite`, `delete_insert`, `merge`,
`replace_where` or `full_refresh`, with the partition column or unique key it
needs and exactly what it covers.

This crate does **not** render it. Turning `insert_overwrite` into a statement is
engine-specific and dagron has no idea which warehouse is on the other end of a
task's command — the same line the planner draws upstream. (From contract v4 the
*planner* can render it, for a dialect the caller names; this crate then carries
those statements, still without reading them — see [Rendered SQL](#rendered-sql).)
What it does instead:

* **Substitutes** `{{ replace }}`, `{{ partition_column }}` and `{{ unique_key }}`
  into the operator's argv, expanding to the planner's *word*, never to SQL.
  A model with no replace op expands them to the empty string, because a literal
  `{{ replace }}` reaching a shell is a worse failure than an empty one.
* **Records** them on the task's `input`, so a run's history says what it meant to
  do to the table even when the command never referenced it.
* **Warns** in `explain`. A declaration the planner could not honour widens to a
  full refresh of the whole relation, and the explanation leads with a
  `[!WARNING]` callout naming every widened model:

  > **1 model widened to a full refresh of the whole relation.**
  > - `user_dim` — the model is a table, so it has no partitions to replace in place

  That is the difference between rewriting two partitions and rewriting a table,
  and a reviewer must not have to infer it from a 40-row table.

`replace` is absent for a plan from a v2 producer *and* for a v3 model that
declared nothing. Those read differently but mean the same thing here — apply no
replace-specific behaviour — so unlike `depends_on`, absence is not a version
signal and this crate does not treat it as one.

## Rendered SQL

From contract **v4** a plan can carry, per model, the SQL that performs its rebuild —
`sql: { dialect, statements, atomic }` — when the caller asked the planner for a
dialect (`freshet plan --sql postgres`, or `render` on an embedded `PlanRequest`).
The planner renders all-or-nothing, so a plan that has it has it on every model.

This crate still writes no SQL. It carries the planner's statements onto the task:

* **Substitutes** `{{ sql }}` — the statements as one script, `;`-separated (a single
  statement is passed through exactly as rendered, so a one-statement executor gets
  one statement) — and `{{ dialect }}`, in the command *and* the env.
* **Refuses** a template that uses `{{ sql }}` against a plan without SQL (`400`,
  naming the model). Expanding it to nothing would hand an executor an empty
  statement, or worse, a shell an empty argument.
* **Records** `sql_dialect`, `sql_statements` and `sql_atomic` on the task's
  `input`, so a run's history holds the exact statements it ran.
* **Warns** in `explain`. `atomic: false` means a failure part-way can leave the
  relation half-written — today that is a Databricks `delete_insert`, which Delta
  cannot wrap in a transaction — so those models get a `[!CAUTION]` callout, and the
  explanation says which dialect the plan was rendered for.

The executor that pairs with it is [`dagron-step-sql`](../dagron-step-sql/)'s
`script` mode, which runs the statements in order on one session. It runs every
dialect the planner renders: `postgres` and `redshift` on the Postgres wire, and
`snowflake`, `bigquery` and `databricks` through their statement APIs. A dialect's
name is its `SQL_ENGINE`, so `"SQL_ENGINE": "{{ dialect }}"` follows the plan. Pass
the script through the env, where no shell quotes it:

```sh
freshet plan --project ./models --state .planner/state.json --sql postgres --json \
  | jq '{plan: ., options: {
          command_template: ["dagron-step-sql"],
          env: {SQL_ENGINE: "postgres", SQL_DSN: "postgresql://etl@warehouse/analytics",
                SQL_MODE: "script", SQL_STATEMENT: "{{ sql }}"},
          secret_env: {SQL_PASSWORD: "WAREHOUSE_PASSWORD"}}}' \
  | curl -sS -X POST http://localhost:8080/api/state/plans/submit \
      -H 'content-type: application/json' -H "authorization: Bearer $DAGRON_TOKEN" -d @-
```

A partition restatement is the same shape: `freshet restate … --sql postgres --json`
renders a replace that names exactly the partitions being restated on both sides —
the rows it deletes and the rows it inserts — so nothing outside them is touched.

## Warehouse moves

`freshet move --json` is Freshet's other document beside the plan (contract
`freshet-move/1`, separate from the plan contract on purpose): a move of a warehouse
to another, partition by partition, through Parquet on a stage. Each **unit** is one
partition of one model (or one whole relation), and compiles to three tasks:

```text
<unit>__unload  ──►  <unit>__load  ──►  <unit>__parity
dagron-step-sql      dagron-step-sql    dagron-step-sql parity
(SQL_ENGINE: the     (the target, or    (both stores; exit 2 when the
 source, or duckdb)   duckdb)            partition is not shown equal)
```

**Units do not wait on one another**: a copy reads a relation's stored rows, not a
model's SQL, so the run is as wide as dagron's concurrency allows. A failure retries
one partition, and the cut-over is decided on the parity tasks: every one green is
every partition shown equal.

**The move names no host and holds no credential**, and this crate adds none. It
sets what only the move knows (`SQL_ENGINE`, `SQL_MODE=script`, `SQL_STATEMENT`, and
each parity side's `ENGINE`, `SCHEMA`, `TABLE`, `RELATION`, `WHERE`) and refuses
options that set them too. The connections are yours, per kind of task:

```sh
freshet move --project ./models --from postgres --to snowflake \
    --stage s3://acme-moves/2026-10/ --from-schema public --to-schema ANALYTICS.MARTS \
    --storage-integration FRESHET_STAGE --partitions 2026-06-01..2026-06-30 --json \
  | jq '{move: ., options: {
      unload: {env: {SQL_DSN: ":memory:", PGHOST: "old-warehouse", PGDATABASE: "analytics", PGUSER: "etl"},
               secret_env: {SQL_PASSWORD: "OLD_WAREHOUSE_PASSWORD"}},
      load:   {env: {SQL_DSN: "https://acme.snowflakecomputing.com/?warehouse=LOAD"},
               secret_env: {SQL_PASSWORD: "SNOWFLAKE_PAT"}},
      parity: {env: {PARITY_SOURCE_DSN: "postgresql://reader@old-warehouse/analytics",
                     PARITY_TARGET_DSN: "https://acme.snowflakecomputing.com/?warehouse=CHECK"},
               secret_env: {PARITY_SOURCE_PASSWORD: "OLD_WAREHOUSE_PASSWORD",
                            PARITY_TARGET_PASSWORD: "SNOWFLAKE_PAT"}}}}' \
  | curl -sS -X POST http://localhost:8080/api/state/moves/submit \
      -H 'content-type: application/json' -H "authorization: Bearer $DAGRON_TOKEN" -d @-
```

`env` values expand `{{ model }}`, `{{ partition }}` and `{{ location }}` per unit;
`secret_env` maps a variable to a dagron secret, resolved at dispatch. A Postgres side
runs through DuckDB (`SQL_ENGINE=duckdb`), which reaches the database through libpq's
`PG*` environment, so the unload and load tasks carry those, and the image they run
in carries the DuckDB CLI. The stage's own credentials (an AWS role, `AWS_*`) go in
the same `env`/`secret_env`.

`check_only: true` compiles just the parity tasks, for the side-by-side period: both
warehouses already rebuild the partition from their own plans, and the question is
whether they still agree. `sql_command` and `parity_command` override the argv.
Offline, `dagron-state move <move.json|->` prints the YAML (`--json` prints the same spec as JSON).

## Dependency edges

Contract **v2** plans carry the planner's own edge set (`depends_on` per model),
already narrowed to the models the plan rebuilds. That is the authoritative answer
and the normal case: the run graph is exact, and you supply nothing.

It has to be carried explicitly, because nothing else in the plan substitutes for it:

* **Topological order is not adjacency.** It says `b` *may* run after `a`, not that
  it *must*.
* **`reason` is an explanation, not a dependency list.** It names a single
  `because_of` cause. A model downstream of both `a` and `b` is blamed on one of
  them, so a run graph built from attributions is under-constrained — a rebuild can
  start before one of its inputs has finished.

`ordering` picks how edges are resolved:

* **`derived`** (default) — the plan's `depends_on`, else a caller-supplied `graph`,
  else `because_of`. Only the last is lossy, and it is reached only for a v1 plan
  with no `graph` **entry for that model** — the lookup is per-model, so a partial
  graph covers the models it names and the rest still fall through.
* **`sequential`** — chain the plan into one file in plan order. Always correct, no
  parallelism, and it ignores edges entirely.

Whatever the source, edges are filtered to models appearing *earlier in the plan*, so
a stale or malformed `graph` can never produce a cycle dagron would reject at submit.

> **Upgrading from a v1 planner?** Nothing breaks — a v1 payload still parses and
> falls back as before. `depends_on` is read as `Option`: absent means v1, `[]` means
> a v2 planner saying this model waits for nothing. Those are different answers and
> are not collapsed.

## What it deliberately does not link

Neither the planner nor `dagron-core`:

* **Not the planner.** The plan arrives as JSON on the planner's frozen wire
  contract (`src/wire.rs`). This keeps the planner orchestrator-agnostic, which is
  the entire point of it not being dbt-shaped.
* **Not `dagron-core`.** `dagron-api` links this crate and pins `dagron-core` to
  `postgres` while the rest of the workspace takes `sqlite`; that crate's "exactly
  one backend" `compile_error!` fires if both unify. `dagron-core` is a
  **dev-dependency** here — `tests/dagron_compat.rs` parses this crate's output
  through dagron's real `DagGraph::from_yaml`, so the hand-kept spec subset in
  `src/spec.rs` cannot drift without a test failing.

What is left is a component with exactly one seam — `PlanSubmitter` — that can be
split into its own service without touching dagron. That is the property this shape
buys, and the reason the API level is kept separate.

## Wire contract

`src/wire.rs` mirrors the planner's response DTOs rather than importing them, so the
duplication needs a guard. Upstream gets one free (an exhaustive, no-wildcard match
that breaks compilation when a variant is added); this side is guarded by
`WIRE_CONTRACT_VERSION` (currently `planner-embed/7`) plus fixtures in
`tests/wire_contract.rs` — one hand-written, and one per contract revision
**captured verbatim from the planner CLI as actually built** (v2 fan-in, v3 widening,
v4 cold plan and v4 restatement, v6 cold plan, which says it is cold, and v7 plan,
priced from a recorded run, which compiles as a v6 one does).

If a contract test fails, the contract moved: fix `wire.rs` and bump the version.
Do not edit the fixture to match the code.

## Tests

```sh
cargo test -p dagron-state
```

Nothing here needs a database, a network, or a running dagron.
