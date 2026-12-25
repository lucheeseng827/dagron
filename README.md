<img src="docs/images/dagron-logo.png" alt="" width="72">

# dagron

A small, durable **DAG workflow runner**. Define a workflow as a graph of tasks
in YAML; dagron validates it, then runs each task as soon as its dependencies
succeed — concurrently, with retries and exponential backoff. Single static
binary, zero infrastructure to get started.

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/docker/v/mancube/dagron-engine?sort=semver&label=release)](https://github.com/lucheeseng827/dagron/releases)
[![Build](https://img.shields.io/github/actions/workflow/status/lucheeseng827/dagron/docker.yml?label=images)](https://github.com/lucheeseng827/dagron/actions/workflows/docker.yml)
[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/dagron-workflow)](https://artifacthub.io/packages/search?repo=dagron-workflow)
[![Docker pulls](https://img.shields.io/docker/pulls/mancube/dagron-engine)](https://hub.docker.com/r/mancube/dagron-engine)
[![Engine image size](https://img.shields.io/docker/image-size/mancube/dagron-engine?sort=semver&label=engine%20image)](https://hub.docker.com/r/mancube/dagron-engine)
[![Platforms](https://img.shields.io/badge/platform-linux%2Famd64%20%7C%20arm64-informational)](https://hub.docker.com/r/mancube/dagron-engine)

**Status: released.** The current release is **0.13.1**. Each tagged release
publishes:
- multi-arch images (`linux/amd64`, `linux/arm64`): `mancube/dagron-engine`,
  `-engine-localdev`, `-api`, `-gitops` and `-mcp`; the CI service `-ci`, with
  `-ci-exec`; the remote `-runner`; and the task steps `-step-csv`,
  `-step-fetch`, `-step-http`, `-step-kube`, `-step-mcp`, `-step-spark`, `-step-sql` and
  `-step-tf`;
- an OCI Helm chart, `oci://registry-1.docker.io/mancube/dagron`, listed on
  [Artifact Hub](https://artifacthub.io/packages/search?repo=dagron-workflow);
- signed [release binaries](https://github.com/lucheeseng827/dagron/releases)
  of `dagron`, `dagron-ci` and `dagron-runner`.

dagron's bet is a lean trade: one static Rust binary, plain YAML, and a
database as the only state. That gives durable workflow orchestration with no
control plane and no cluster to operate. Since 0.11 the same engine runs your
repository's CI ([below](#ci-on-the-same-engine)).

> **Upgrading?** Read [`docs/UPGRADING.md`](docs/UPGRADING.md) first.
> - **From 0.13.0 to 0.13.1:** nothing to migrate. Fixes to dagron-ci, the remote
>   runner and the console.
> - **From 0.12.x to 0.13.0:** upgrade the engines first, then dagron-api.
>   The migrations (SQLite 093–098, Postgres 122–133) add tables, columns,
>   indexes and functions, and two rewrite existing rows; on Postgres one
>   index is built `CONCURRENTLY`. Keep action proposals off while versions
>   are mixed, and read the page's table: some refusals and defaults change
>   (a script that writes with the session cookie now needs an `Origin` or a
>   token).
> - **From 0.11.x to 0.12.0:** upgrade the engines first. The migrations
>   (SQLite 082–092, Postgres 108–121) only add tables, columns and indexes,
>   three of the indexes built `CONCURRENTLY` on Postgres. A few task
>   behaviours change: the page's table says which.
> - **From 0.11.0 or 0.11.1 to 0.11.2:** there are no migrations; pull the new images.
> - **From 0.10.0 to 0.11.x:** upgrade the engines before dagron-api, or with
>   it. The migrations (SQLite 051–081, Postgres 066–107) run at start-up, and
>   the page says what each costs.
>
> Migrations are forward-only, so back up first.

## See it in action

The console gives you a live view over the same engine the CLI drives — submit
workflows, watch runs stream, inspect the DAG, and read task logs.
`dagron-api` serves it itself, so the stack is one port and one origin with no
separate frontend process; the engine carries a smaller console of its own for
the single-binary case (see [below](#the-console-without-the-stack)).

| Overview — scheduler health, runs today, success rate, GitOps sync | Run detail — the live DAG graph with per-task status + output |
|---|---|
| [![Overview dashboard](docs/images/overview.png)](docs/images/overview.png) | [![Run DAG graph](docs/images/run-graph.png)](docs/images/run-graph.png) |

| Workflows — saved definitions, schedules, recent-run history | Runs — every execution across all workflows | Metrics — live run/task counts by status |
|---|---|---|
| [![Workflows list](docs/images/workflows.png)](docs/images/workflows.png) | [![Runs list](docs/images/runs.png)](docs/images/runs.png) | [![Metrics](docs/images/metrics.png)](docs/images/metrics.png) |

History is shown as **what changed**, not as one YAML document per entry. A
workflow's definition history diffs each version against a base (the original
by default), and a run list groups its runs by the definition each one actually
ran — so "these four failures started with Tuesday's edit" is one screen rather
than a manual comparison of two YAML dumps.

The engine also exports Prometheus metrics, and
[`examples/monitoring/`](examples/monitoring/README.md) ships nine Grafana
dashboards built on them, one of them dagron-ci's, from its own `/metrics`.
[`docs/METRICS.md`](docs/METRICS.md) covers every series and shows each
dashboard.

| Workflow statistics — runs, outcomes and success ratio per workflow | Workflow jobs — tasks running, waiting and failing, and why | CI — webhooks, events, runs and jobs, statuses and errors of dagron-ci |
|---|---|---|
| [![Grafana workflow statistics dashboard](docs/images/metrics/dagron-workflow-statistics.png)](docs/images/metrics/dagron-workflow-statistics.png) | [![Grafana workflow jobs dashboard](docs/images/metrics/dagron-jobs.png)](docs/images/metrics/dagron-jobs.png) | [![Grafana dagron-ci dashboard](docs/images/metrics/dagron-ci.png)](docs/images/metrics/dagron-ci.png) |

## Why dagron

- **Lightweight** — a Rust binary, no Python/Celery/etc. to operate.
- **Declarative & GitOps-friendly** — workflows are plain YAML you can version
  and sync from Git (runnable demo in [`examples/gitops/`](examples/gitops/)).
- **Pluggable** — two small traits are the whole extension surface:
  - [`Executor`](crates/dagron-executor/src/executor.rs) — *how a task runs*
    (ships `LocalExecutor` subprocesses, plus Docker and Kubernetes backends
    behind env/feature switches).
  - [`WorkflowSource`](crates/dagron-source/src/source.rs) — *where workflows
    come from* (ships `FileSource`, `StreamSource` — NDJSON, a run made exactly
    once per line — an in-process `ChannelSource`, and `DirSource`, a watched
    directory).
- **Runs anywhere** — no database *server* required: the default build embeds
  SQLite (state lives in a single `workflow.db` file); switch the Cargo
  feature to `postgres` for multi-node.

## CI on the same engine

A repository keeps its pipelines in `.dagron/ci/`. dagron-ci, one service beside
the engine, turns each push or pull request into an ordinary dagron run, and
reports each job back on the commit. The run happens in a container, with the
commit checked out using a credential minted for that one attempt.

dagron-ci polls the forge, so nothing has to reach it: it runs on a laptop or
behind a firewall. It works with GitHub and GitLab. It can import a GitHub
Actions workflow, a `.gitlab-ci.yml` or a Jenkinsfile, and it names in the file
anything it could not carry over.

```bash
dagron-ci validate                  # check .dagron/ci/*.yaml before you push; no server needed
docker compose -f compose.ci.yaml up -d
```

- **Getting started:** [the CI quickstart](docs/CI_QUICKSTART.md) goes from a
  GitHub App to a green check.
- **What it does and refuses:** [`docs/CI.md`](docs/CI.md).
- **Pipeline reference:** [`docs/CI_PIPELINES.md`](docs/CI_PIPELINES.md).

## Quick start

> **New here?** The [**how-to guide**](docs/HOWTO.md) has copy-paste recipes:
> start a workflow via the CLI and via REST, chain one workflow from another,
> monitor runs, and wire secrets/environment variables.
>
> **Or don't copy-paste at all.** `make` prints every command on this page and in
> those recipes as a target — `make up`, `make dev`, `make submit DAG=…`,
> `make run-logs RUN=…`, `make ci`. Each one runs the documented command
> unchanged, so nothing you learn from it stops being true when you type it by
> hand. Start with `make` on its own for the grouped list.

**Option A — the full stack with UI** (needs podman or docker). This pulls
published images and builds nothing — a first run should not begin with
compiling four Rust crates:

```bash
docker compose -f compose.quickstart.yaml up -d
```

On podman, `podman compose` is a thin wrapper that needs podman **≥ 4.7** *and*
a compose provider (`docker-compose` or `podman-compose`) installed separately.
Older podman has no `compose` subcommand at all, so call the provider directly:

```bash
podman compose   -f compose.quickstart.yaml up -d   # podman ≥ 4.7, provider installed
podman-compose   -f compose.quickstart.yaml up -d   # standalone provider, older podman too
```

The images are pinned (`DAGRON_VERSION`, default **0.13.1** — the current
release). Floating `:latest` is deliberately not the default: a quickstart that
silently changes under you is worse than one you have to bump.

> **Changing dagron itself?** [`compose.yaml`](compose.yaml) next to it builds
> every service from source (`docker compose up --build`) — right when you are
> developing, wrong when you are meeting it.

Success looks like (`… logs -f engine dagron-api`, since `-d` detaches; trimmed,
Postgres logs elided):

```text
schema-gate-1 | schema-gate: engine migrations committed; releasing dagron-api
engine-1      | INFO dagron_engine: scheduler starting worker_id=worker-… db=postgres://<redacted>@postgres:5432/workflow executor_kind=local worker_count=16 source_kind=file max_inflight_runs=64
engine-1      | INFO dagron_engine: worker pool ready size=16
engine-1      | INFO dagron_engine: reconcile loop running (multi-run, queue-driven daemon)
dagron-api-1  | INFO dagron_api: dagron-api listening addr=0.0.0.0:8080
```

The `schema-gate` container runs once and exits 0; that is what it is meant to
do, not a failed service. It holds `dagron-api` back until the engine's migrator
has committed, because both create some of the same tables and two concurrent
`CREATE TABLE IF NOT EXISTS` for one table do not serialize — the loser exits on
`duplicate key value violates unique constraint "pg_type_typname_nsp_index"`
instead of taking the no-op path. Without the gate that race is the *default* on
a clean volume: `dagron-api` dies before it listens, and with it goes the console
and every API client behind it.

The gate is *bounded*: if the engine does not open its management port in 5
minutes, the gate fails and `dagron-api` is not started, since it reads columns
the engine's migrations make. Read the engine's log, then run `up -d` again: a
long migration goes on in the meantime.

Open <http://localhost:8080> and sign in with the seeded dev admin
(`admin@local` / `dagron-admin` — from the compose file; seeded on first start
only, so changing them later needs `down -v`. Change everything for a real
deploy, see [`docs/OPERATIONS.md`](docs/OPERATIONS.md)).

**Option B — one binary, zero infra** (embedded SQLite + the management API).
Download `dagron` for your platform from the
[releases](https://github.com/lucheeseng827/dagron/releases). Builds are
provided for Linux x86_64, arm64 and armv7 (static), macOS arm64 and
Windows x86_64, with signed checksums ([`docs/VERIFY.md`](docs/VERIFY.md)).
Or build it:

```bash
cargo build --release -p dagron
./target/release/dagron dev
```

```text
INFO dagron_engine: dagron dev — local quickstart: datastore workflow.db, management API + Swagger UI on http://127.0.0.1:8787/docs (override with API_ADDR)
...
INFO dagron_engine: reconcile loop running (multi-run, queue-driven daemon)
```

Then submit a run (the body is raw workflow YAML) and watch it:

```bash
curl -s -X POST localhost:8787/runs --data-binary @examples/simple_dag.yaml
# {"run_id":"…"}
```

**Option C — one-shot run** (executes one DAG, exits when it drains; note the
DAG path is a positional argument — there is no `run` subcommand):

```bash
./target/release/dagron examples/simple_dag.yaml
```

```text
INFO dagron_engine: dispatching task=prepare attempt=1 max_attempts=3 cmd=echo
INFO dagron_engine: task succeeded task_id=…
...
INFO dagron_engine: run complete run_id=… status=succeeded
INFO dagron_engine: all runs drained — scheduler exiting
```

A task that exits non-zero is retried up to `max_attempts` with
`retry_delay_secs * 2^(attempt-1)` backoff; if it still fails, its downstream
tasks are **skipped** (by the default `all_success` trigger rule) and the run is
marked `failed` (visible in the logs, the API and the UI — the one-shot process
itself still exits 0 after draining).

A task's **`trigger_rule`** decides whether it runs based on its dependencies'
outcomes — so a task can be a cleanup join
or a failure handler instead of being skipped when an upstream fails:

```yaml
tasks:
  - { name: build,   command: ["make"] }
  - { name: deploy,  command: ["make", "deploy"], depends_on: [build] }               # all_success (default): skipped if build fails
  - { name: cleanup, command: ["make", "clean"],  depends_on: [build], trigger_rule: all_done }   # runs regardless
  - { name: alert,   command: ["notify"],         depends_on: [build], trigger_rule: one_failed }  # runs only if an upstream failed
```

Rules: `all_success` (default), `all_done` (any outcome), `one_failed`,
`all_failed`, `none_failed`. A rule-skipped task shows as `skipped`; the run is
still `failed` if any task failed.

Two related knobs: **`hook: on_exit`** (or `on_failure`) makes a task a finalizer
that runs after every other task is terminal — `on_exit` always, `on_failure`
only if something failed — without listing dependencies (sugar over trigger
rules). **`allow_failure: true`** lets an optional task fail
without failing the run:

```yaml
tasks:
  - { name: build,   command: ["make"] }
  - { name: telemetry, command: ["send-metrics"], allow_failure: true }   # best-effort; its failure won't fail the run
  - { name: notify,  command: ["slack-notify"],   hook: on_exit }         # runs at the end, whatever happened
  - { name: alert,   command: ["page-oncall"],    hook: on_failure }      # runs only if the run is failing
```

A **`type: approval`** task is a human gate:
when its dependencies finish it parks in `awaiting_approval` — no command runs —
and the run waits until you `POST /runs/{id}/tasks/{task}/approve` (the DAG
proceeds) or `.../reject` (downstream skips). An optional
`approval_timeout_secs` with `approval_on_timeout: approve|reject` (default
reject) lets the gate auto-resolve if no one answers:

```yaml
tasks:
  - { name: build,  command: ["make"] }
  - { name: gate,   type: approval, depends_on: [build], approval_timeout_secs: 3600 }  # wait for a human (default: reject after 1h)
  - { name: deploy, command: ["make", "deploy"], depends_on: [gate] }                    # runs only once approved
```

## Workflow format

```yaml
name: my_workflow
run_timeout_secs: 3600     # optional run-level wall-clock budget: past it the
                           # run is failed and its remaining tasks cancelled
deadline: { in: 45m }      # optional soft SLA: past it, emit an alert
                           # (run.deadline_exceeded event + metric) — run keeps going
tasks:
  - name: build
    command: ["cargo", "build"]
  - name: test
    command: ["cargo", "test"]
    depends_on: ["build"]
    max_attempts: 3        # default 1 (no retries)
    retry_delay_secs: 2    # base backoff; default 0 (immediate)
    retry_max_delay_secs: 60  # optional cap on the exponential backoff
    timeout_secs: 600      # per-task; default 25s
```

> **`timeout_secs` defaults to 25 seconds** — the most common first surprise. A
> task that genuinely runs longer is killed with `command timed out after 25s`,
> and shows a single attempt because `max_attempts` defaults to `1`. There is no
> upper bound on the value; set it per task, or once via `task_defaults`. Long
> tasks are fine — a running task's lease is heartbeated, not capped.
> [`docs/HOWTO.md` §8](docs/HOWTO.md#8-tasks-that-run-longer-than-25-seconds)
> covers the three budgets and the unrelated 600 s cap on `?wait=true`.

Fan-out tasks (`with_items` / `with_param` / `with_output_of`) may set
`instance_key: "{{ item.region }}"` to name each expanded instance
`<task>.<label>` instead of `<task>.<index>`. `with_output_of: <task>` is the
one resolved **while the run is going** — the named task prints a JSON array
and one row is inserted per element, so the width comes from data rather than
from the spec. The named task may itself be fanned out, in which case the
consumer fans out over the union of what every instance printed
([`docs/LOOPS.md`](docs/LOOPS.md#iterating-over-a-tasks-output)). Runs fired by a schedule (cron,
DB schedules, backfill catch-up) receive their nominal fire time as the
`{{ scheduled_time }}` parameter (RFC-3339), so a backfilled task can process
*its* interval rather than "now".

A workflow can report itself to a Git forge as a commit status on the commit
that triggered it, with a `notify.git` block (active when an engine has
`GITHUB_TOKEN` / `GITLAB_TOKEN` set; best-effort). The check reads `pending`
from the moment the run exists, then the run's result when it ends: success;
failure, for a failed run or one past its `run_timeout_secs`; or cancelled,
which is GitLab's `canceled` and, as GitHub has no cancelled state, `error`
there:

```yaml
name: ci_build
parameters:
  commit_sha: ""            # supplied by the CI caller at submit time
notify:
  git:
    provider: github        # github | gitlab
    repo: acme/etl          # owner/repo (github) or project path (gitlab)
    sha: "{{ commit_sha }}"
    context: dagron/ci      # optional check name (default "dagron")
    description: "built {{ run.images }}"   # optional; default "dagron run succeeded"
tasks:
  # `run.images` is the distinct `docker_image` of every task, so a workflow
  # whose tasks name none renders `built ` — the example has to run somewhere
  # for the description above to say anything.
  - { name: build, docker_image: golang:1.23, command: ["make"] }
```

Every field there is `{{ param }}`-templated against the parameters the run was
created with, which is how `sha` picks up the SHA the CI caller submitted: the
run stores them, since its YAML's `parameters:` block holds only the defaults.
Four `run.*` names also resolve, because the things
worth putting in a check are the ones only the engine knows: `{{ run.id }}` (so
`target_url` can link to the run without the caller passing an id it cannot
know), `{{ run.workflow }}`, `{{ run.status }}`, and `{{ run.images }}` — the
distinct task images the spec declares. `description` is worth setting when the
run *produces* something the reviewer is looking for; left out, the check reads
`dagron run succeeded` as it always has. The `pending` check always reads
`dagron run in progress`, because a run that has just started has produced
nothing. Over GitHub's 140-character ceiling the text is cut rather than the
status being rejected.

Operator notifications ride the same `notify:` block: a **Slack incoming
webhook** (`notify.slack`, fires on `failed` + `deadline_exceeded` by default)
and a **generic JSON webhook** (`notify.webhook`, fires on every outcome by
default). Both accept an `on:` list (`succeeded` / `failed` / `cancelled` /
`deadline_exceeded`) to widen or narrow that, template `{{ param }}`s in their
URLs, and are best-effort — a notification target being down never affects run
execution:

```yaml
notify:
  slack:
    webhook_url: "{{ slack_webhook }}"     # incidents only, by default
  webhook:
    url: https://ops.example.com/hooks/dagron
    on: [failed, deadline_exceeded]
```

Instance-wide defaults for both targets can also be configured in the UI
(sidebar → **Notifications**, stored via `PUT /api/settings/notifications`):
the engine applies them to every run *in addition to* per-workflow `notify:`
blocks, skipping any URL a spec already fired so nothing notifies twice.

A workflow's latest run status is also available as an embeddable SVG badge at
`GET /api/badges/<workflow-name>` (public, status label only).

### Environments: variables + secrets per deployment target

A workflow pins a named **environment** (managed in the UI under
*Environments*, or via `/api/environments`) and one spec runs against staging
or prod by changing a single line. Variables template as `{{ env.NAME }}`;
secrets are **write-only** (stored AES-256-GCM-encrypted under
`DAGRON_ENV_SECRET_KEY`, shared by dagron-api and the engine) and resolve via
the existing `value_from` seam at dispatch — falling back to
`DAGRON_SECRET_*` / `DAGRON_SECRETS_DIR`, so SOPS/External-Secrets setups
keep working unchanged:

```yaml
name: etl
environment: prod            # {{ env.* }} + secrets come from here
tasks:
  - name: load
    command: ["etl", "--bucket", "{{ env.BUCKET }}"]
    env:
      - { name: DB_PASSWORD, value_from: { secret: DB_PASSWORD } }
```

### Less repetition: `task_defaults`

Declared once, merged into every task (a task wins by setting its own value;
default `env` vars are prepended so same-named task vars shadow them):

```yaml
task_defaults:
  max_attempts: 3
  retry_delay_secs: 10
  timeout_secs: 300
  docker_image: etl-base:1.4
tasks:
  - { name: extract, command: ["extract"] }        # inherits all defaults
  - { name: load, command: ["load"], max_attempts: 1 }  # overrides retries
```

Combined with `templates` (reusable sub-DAGs) and `workflow_ref` (chaining
saved workflows), most copy-paste between tasks and workflows disappears.

### Branching and loops

Two `when:` flavors, told apart by what the condition references. A condition
over parameters is decided at run creation (false ⇒ the task never exists —
the recursive-template base case). A condition referencing an upstream task's
**output** is evaluated by the engine when the task becomes ready, so a check
task's *result* branches the DAG at runtime; the referenced task must be in
`depends_on`:

```yaml
tasks:
  - { name: check, command: ["decide-deploy"] }        # prints "go" or "hold"
  - name: deploy
    command: ["ship"]
    depends_on: [check]
    when: "{{ tasks.check.output }} == go"             # false ⇒ skipped
```

The `repeat:` loop operator re-runs a task until a condition on its own
output holds (`{{ output }}`, `{{ attempt }}` are bound) — the
poll-until-done pattern, bounded so it can never wedge a run:

```yaml
  - name: wait-for-export
    command: ["check-export-status"]                    # prints "done" when ready
    repeat: { until: "{{ output }} == done", max_iterations: 60, delay_secs: 30 }
```

Exhausting `max_iterations` **fails** the task (a condition that never came
true is an error, not a success).

All three loop shapes — `repeat:` in place, `with_items:` in parallel, and
`with_output_of:` over an upstream task's output — plus repeating the **whole**
graph N times are authored from the console's visual editor without touching
YAML. See [`docs/LOOPS.md`](docs/LOOPS.md), which also says where each
mechanism stops. The first two resolve at run creation, so their row count is
fixed before anything executes and `budget:` can refuse a blow-up at submit;
the third resolves mid-run, so its count comes from data and the task ceiling
is re-checked as the rows are inserted.

### Call it as a durable function

Name the task whose output is the run's result with `result_from`, then submit
synchronously — the call blocks until the run finishes and returns that task's
output:

```yaml
name: score
result_from: compute        # this task's output becomes the run's result
tasks:
  - { name: fetch,   command: ["fetch-data"] }
  - { name: compute, command: ["score"], depends_on: ["fetch"] }
```

```bash
curl -s -X POST 'localhost:8787/runs?wait=true&timeout_secs=30' --data-binary @score.yaml
# {"run_id":"…","status":"succeeded","finished":true,"result":"0.97\n"}
```

`GET /runs/{id}/wait?timeout_secs=N` does the same for a run submitted earlier
(long-poll). A wait that times out returns `finished: false` with the live
status so you can re-poll — it isn't an error.

### Tail a task's logs live

A task's output streams to the datastore *as it runs* (LocalExecutor), so you
can watch a long task without waiting for it to finish. Poll the logs endpoint
with an `offset` and advance it by the returned `next_offset` until `eof`:

```bash
curl -s "localhost:8787/runs/$RUN/tasks/$TASK/logs?offset=0"
# {"output":"step 1…\n","status":"running","offset":0,"next_offset":8,"eof":false}
```

Secrets are masked in the live stream just like the final output.

### Read a whole run's logs, filtered

When a run fails and you don't yet know *which* task failed, clicking through
task panels one at a time is the actual problem. One call returns every task's
output as a single attributed stream, filtered server-side:

```bash
curl -s "localhost:8787/runs/$RUN/logs?level=error&context=1" \
  | jq -r '.lines[] | "\(.task)  \(.text)"'
# extract  2026-07-26T10:00:02Z WARN  retrying page 3
# extract  2026-07-26T10:00:03Z ERROR upstream timeout
```

The filter — `q`, `exclude`, `regex`, `level`, `case`, `context`, `limit`, `tail`
— works on both log endpoints and in the console's **Logs** view on the run page.
It runs on the server: a run's output can be hundreds of megabytes, and
downloading it all to grep in a browser is not a filter. Responses report
`matched` against `total`, so a view that hides most of a run always says so.
Full reference: [docs/API.md §Log filter](docs/API.md#log-filter).

### A directory as the inbox

`SOURCE=dir` watches `WORKFLOW_DIR` (default `/workflows`): drop a `*.yaml` in and
it runs, edit one and the next scan re-submits it.

```bash
SOURCE=dir WORKFLOW_DIR=./workflows ./dagron &
cp pipeline.yaml ./workflows/      # runs within DIR_POLL_MS (default 2 s)
```

It polls rather than watching, because inotify does not fire on the mounts this is
for — bind mounts from a Windows or macOS host, NFS and SMB shares. Each file's
(modified time, length) commits with the run it becomes, so a restart re-runs
nothing that already ran, and an edit runs whenever it moves either half of that
key — a rewrite that keeps the same length inside the filesystem's timestamp
granularity is not seen as a change. `DAG` argument and `SOURCE=file` are
unchanged: one YAML, once, then drain.

### Streaming: events in, workflows out

`SOURCE=stream` follows an append-only NDJSON file or named pipe — one workflow
submission per line, poison lines dead-lettered instead of wedging the
stream. **Exactly once for run creation, at least once for a task's
effects**: a line's offset commits in the same datastore transaction as the
run it becomes, so a crash never makes a line's run twice; a task killed
after its effect and before its success does that effect again, so a task
that writes outside dagron writes idempotently, by the
`DAGRON_IDEMPOTENCY_KEY` every task is given
([`docs/STATEFUL.md`](docs/STATEFUL.md#delivery-for-all-five)). Anything that appends lines
is a producer (`kafkacat`, `psql COPY`, `tail -f app.log | jq -c`):

```bash
touch events.ndjson    # the path must exist at startup (STREAM_MODE=auto)
SOURCE=stream STREAM_PATH=./events.ndjson ./dagron ./events.ndjson &
echo '{"name":"handle_order","tasks":[{"name":"p","command":["echo","o-1001"]}]}' >> events.ndjson
```

Semantics, replay/drain modes, and five runnable case studies:
[`docs/STREAMING.md`](docs/STREAMING.md) + [`examples/streaming/`](examples/streaming/).
Whether a job wants a stream at all, or a window, a cursor, a long-running
task or a conversation: [`docs/STATEFUL.md`](docs/STATEFUL.md).
Managed broker connectors (Kafka, NATS, SQS, Redis) and a CloudEvents webhook
gateway are not in this build; the seam they plug into is
([`SourceFactory`](crates/dagron-source/src/source.rs)), and `SOURCE=stream` is
the open path to the same shape.

### AI workloads: long, preemptible, checkpointed

Long tasks are first-class: workers **heartbeat** a running task's lease (a
task may run for hours; a dead worker's task is re-dispatched in seconds), and
**checkpoint-aware resume** hands a retry the last committed checkpoint via
`DAGRON_RESUME_FROM` — resume from epoch N, not epoch 0. `resources.gpu` sugar
plus `runner_class` pools (`spot-gpu` / `ondemand-gpu` / `cpu`) route each
stage to the right capacity:

```yaml
tasks:
  - name: train
    command: ["python", "train.py"]       # reports checkpoints; resumes on retry
    runner_class: spot-gpu
    timeout_secs: 14400
    max_attempts: 5                        # preemption = a retry that resumes
    resources: { gpu: { count: 4 } }
```

The contract and five runnable case studies:
[`docs/AI_WORKLOADS.md`](docs/AI_WORKLOADS.md) + [`examples/ai/`](examples/ai/).

The runner rejects duplicate task names, unknown dependencies, and cycles before
running anything — and `dagron validate <file|dir> [--json]` runs those same
checks offline (no database, no server), so you can lint workflow YAML in
pre-commit or CI before it ever reaches the engine. `dagron-plan <base> <head>`
(or `--git <base>..<head> <path>`) shows what a change does to the resolved DAG
as a PR-ready markdown + Mermaid diff.

## Use it as a library

The whole scheduler is the reusable **`dagron-engine`** crate; the `dagron`
binary is a thin shell over it (this is literally `src/main.rs`):

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dagron_engine::run(dagron_engine::Seams::default()).await
}
```

`Seams` is the extension seam — plug in extra workflow sources or run-lifecycle
hooks without forking the loop. To run tasks on a different substrate
(containers, remote workers), implement the `Executor` trait in
[`dagron-executor`](crates/dagron-executor/src/executor.rs); the shipped
Docker and Kubernetes executors are exactly that.

## Drive it from an AI agent (MCP)

`dagron-mcp` fronts the same `dagron-api` over the
[Model Context Protocol](https://modelcontextprotocol.io) (JSON-RPC on stdio),
so any MCP client — Claude Desktop, an IDE, your own agent — can take a workflow
all the way round: register a named workflow and run it with arguments, wait on
it, read its logs and artifacts, resolve an approval gate, rerun what failed, and
record what it concluded. Forty-two tools, including the cluster-internal ones
that let an agent observe the engine rather than only command it —
`dagron_get_metrics`, `dagron_get_health`, `dagron_list_dead_letters`, and
`dagron_get_run_events` (a bounded poll of the per-run SSE event channel).

```sh
cargo run -p dagron-mcp                       # speaks JSON-RPC over stdio
DAGRON_MCP_READONLY=1 cargo run -p dagron-mcp # the 24 read tools only
```

Eighteen of the forty-two change cluster state. `DAGRON_MCP_READONLY=1` hides
them from `tools/list` and refuses them on call, which is the setting to reach
for whenever the agent's prompt carries text you don't control.

The agent talks to the **same JWT-gated UI edge** the browser uses, never the
engine's internal ops API. See [`docs/MCP.md`](docs/MCP.md) for the tool
catalogue, MCP-client config, and **security best practices** (token scoping,
edge isolation, executor sandboxing, prompt-injection defense, audit). The
agent event-call sequence is diagrammed in
[`docs/ARCHITECTURE.md#5.8`](docs/ARCHITECTURE.md#58-mcp-agent-event-call--submit--bounded-sse-event-poll).

## The console, without the stack

`dagron-api` serves the full console (runs, workflows, the editor, approvals,
settings) at `/`, with the API under `/api` — one port and one origin, no proxy
and no second image. That is the deployment with Postgres behind it.

The engine binary carries a smaller one of its own. Set `API_ADDR` and open it:

```bash
API_ADDR=127.0.0.1:8787 dagron workflow.yaml workflow.db
# then http://127.0.0.1:8787
```

Runs with a status filter, a run's tasks with their attempts and timings, whole-run
and per-task logs, cancel and rerun, per-task clear/approve/reject, dead letters with
redrive, the effective configuration and the metrics exposition. **No Node, no second
process, no network fetch** — it is embedded in the binary, so it works air-gapped and
against SQLite. `DAGRON_CONSOLE=off` leaves it unmounted.

> **The management API has no authentication.** That is true with or without the
> console — `cancel`, `rerun`, `approve` and redrive have always been reachable by
> anyone who can reach `API_ADDR`. The console makes that one browser tab away instead
> of one OpenAPI read, so keep `API_ADDR` on loopback or a private address, with
> authentication in front of it if you publish it. dagron warns at startup on a
> non-loopback bind. `DAGRON_CONSOLE=off` hides the UI and closes nothing else.

## Architecture

[![dagron system context](docs/images/architecture-system-context.png)](docs/ARCHITECTURE.md#1-system-context)

Three ways in — the browser, an AI agent over MCP, and YAML on disk (one file,
or a watched directory) — one datastore that *is* the source of truth,
and N identical scheduler processes that claim work out of it with no
coordinator, no leader election and no heartbeat table. Every scheduling decision
is a SQL transition, so a scheduler can be killed at any point and the survivors
reconstruct state from the rows alone.

dagron is a Cargo workspace: a thin `dagron` binary over the **`dagron-engine`**
reconcile-loop library, which wires the rest together. Nothing below is required
to run a workflow except the first five rows.

| Crate | Owns |
|---|---|
| `dagron` (bin) | the entry point, and nothing else: `dagron_engine::run(Seams::default())` |
| `dagron-engine` | the reconcile loop as a library — config, executor/worker/ingest wiring, and the ops surface (API + built-in console, cron, GC, leadership, schedules) behind `--features ops` |
| `dagron-core` | DAG model + validation, matrix/call expansion, the SQLite/Postgres datastore facade, the metrics registry |
| `dagron-executor` | the `Executor` trait + Local / Docker / Kubernetes backends, and the ractor worker pool |
| `dagron-source` | the `WorkflowSource` trait + File / Dir / Stream / Channel sources, and the ingest actor that turns submissions into runs |
| `dagron-api` | the authenticated UI edge: `LISTEN/NOTIFY` → SSE, and the console itself at `/`. Postgres, or SQLite beside one engine ([docs/ONE_NODE.md](docs/ONE_NODE.md)) |
| `dagron-mcp` | MCP server over stdio — the management API as agent tools |
| `dagron-gitops` | optional worker image: polls connected repos and reconciles their specs into the workflows table |
| `dagron-autopsy` | standalone job autopsy — **schedules nothing**. Joins Slurm `sacct` + DCGM + NCCL logs + InfiniBand counters into a fault-attributed record for a failed GPU job ([`docs/HPC_AUTOPSY.md`](docs/HPC_AUTOPSY.md)) |
| `dagron-identity` | auth seam — `IdentityProvider` + a local argon2 provider; SSO plugs in behind it |
| `dagron-artifact` | artifact-store seam — local filesystem by default, S3 / GCS / Azure behind features |
| `dagron-crypto` | secret-value encryption (AES-256-GCM, env-derived key), shared by the engine and the API |
| `dagron-logging` | the shared `tracing` bootstrap every binary calls first |
| `dagron-lineage` | OpenLineage emitter — best-effort `RunEvent`s on run finalization, with the run's input and output datasets |
| `dagron-import` | importers — Argo Workflows specs → dagron YAML; GitHub Actions workflows, GitLab CI pipelines and Jenkins Declarative Pipelines → dagron-ci pipelines (also `dagron-ci import`, which checks what they write) |
| `dagron-plan` | spec diff for a pull request: what a workflow change does before it merges |
| `dagron-forge` | commit statuses / PR checks on GitHub or GitLab when a run finishes |
| `dagron-ci` | CI on dagron: forge events in, ordinary runs out, statuses back. It verifies and queues GitHub deliveries, polls each repository for what a delivery missed, and takes runs dagron-api users ask for (`POST /ci/v1/runs`). Its workers compile each trusted event's `.dagron/ci` pipelines at its commit and run them through dagron-api, once per commit (the bound workflow, for a commit without pipelines); it posts a commit status per job, and mints each attempt's checkout credential ([`crates/dagron-ci`](crates/dagron-ci/README.md)) |
| `dagron-ci-exec` | the step runner inside each CI job: per-step timeouts, cancellation, cleanup and a result, in an image that has only `sh`; put into each job by an init container |
| `dagron-runner` | the remote runner: runs a class of tasks where no engine runs (a Mac, a Windows host, a GPU box, a host behind NAT), dialling dagron-api over HTTPS with no database credentials |
| `dagron-step-mcp` | a task that calls a tool on an MCP server, with dagron's retries and artifacts around it |

The full design reference — component diagrams, the task state machine, and
step-by-step event/call sequences (claiming, `LISTEN/NOTIFY` wake, crash
recovery, queue ingestion, MCP) — is in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

**Reference docs:** [`docs/CONFIG.md`](docs/CONFIG.md) — every env var,
positional arg, Cargo feature and config file in one table.
[`docs/API.md`](docs/API.md) — both HTTP surfaces, endpoint by endpoint.
[`docs/CI.md`](docs/CI.md) — CI on dagron: what it does, what it refuses, with
a [quickstart](docs/CI_QUICKSTART.md) and the [pipeline reference](docs/CI_PIPELINES.md).
[`docs/UPGRADING.md`](docs/UPGRADING.md) — the upgrade procedure, and what each
release asks of you before you start it.
[`docs/OPERATIONS.md`](docs/OPERATIONS.md) — deploy, upgrade, backup per
backend, monitoring, security posture, symptom-first troubleshooting.
[`docs/DR_PLAYBOOK.md`](docs/DR_PLAYBOOK.md) — disaster recovery per
component: how to tell what failed, recover it, validate it and sign it off,
with a drill to rehearse it.
[`docs/METRICS.md`](docs/METRICS.md) — every Prometheus series, how to query and
alert on it, and the Grafana dashboards built from it.
[`docs/EDGE_PROFILE.md`](docs/EDGE_PROFILE.md) — what `profile: edge` sets, the
constrained-host gates, SQLite on flash, clock confidence.
[`docs/RASPBERRY_PI.md`](docs/RASPBERRY_PI.md) — the whole stack measured on a
Pi 4B, with the rig, so you can re-run it and disagree with a number:
**4 runs/s (~40 tasks/s) sustained** with nothing shed, **~340 MB of 3.7 GB**
at peak, Postgres the bottleneck rather than the engine.

## What this build does not do

Everything on this page is Apache-2.0 and complete on its own. A single team
running a single cluster is not missing anything here.

A few capabilities are **not** in this build, and dagron says so at the moment
you reach for one rather than failing quietly or silently downgrading. Selecting
a managed connector (`SOURCE=kafka`) is a startup error, not a quiet fallback to
something else.

| Not in this build | What this build does instead |
|---|---|
| Managed ingestion connectors — Kafka, NATS, SQS, Redis, and the CloudEvents webhook gateway | `SOURCE=stream` follows an NDJSON file or named pipe: a run made exactly once per line, its offset committed with the run; a task's effects at least once ([STREAMING.md](docs/STREAMING.md)) |
| The fleet plane — unit registry, enrolment, cohorts, staged bundle rollout | one unit, driven by `SOURCE=dir` / `stream` / `mqtt` and GitOps sync ([OPERATIONS.md](docs/OPERATIONS.md)) |
| External dataset events — data landing from CDC, S3 notifications or another orchestrator announcing itself | a small `produces:` task records the dataset once the external load finishes ([DATASETS.md](docs/DATASETS.md)) |
| Named connections for external compute (`defer.connection:`) | the endpoint rides with the run — `environment:` variables plus `value_from: { secret: … }` ([EXTERNAL_JOBS.md](docs/EXTERNAL_JOBS.md)) |
| Cost attribution — a vendor's actual invoice reconciled back to the run, workflow and team that caused it | `budget: { external_cost: N }` plus `defer.cost` per task — a ceiling on numbers **you** declared, summed exactly and refused at run creation before anything submits ([EXTERNAL_JOBS.md](docs/EXTERNAL_JOBS.md)) |
| A token budget held at dispatch (`budget: { tokens }`) — each task's `tokens:` reserved before it runs, and what it reports it spent kept, across a run and the runs it starts | a call's own `max_tokens`, `budget: { tasks: N }`, and a gateway that keeps a budget of each run's own by a claim of its OIDC token; a task's `dagron::tokens=<n>` report line is taken out of its output either way ([AI_WORKLOADS.md](docs/AI_WORKLOADS.md#what-a-model-call-spent)) |
| Envelope encryption with KMS-wrapped data keys, and the rotation sweep | AES-256-GCM environment secrets under `DAGRON_ENV_SECRET_KEY` ([CONFIG.md](docs/CONFIG.md)) |
| Managed artifact transfer with resumable chunks and central dedup | one local tier, one remote tier, a byte budget, dedup within the unit |

Every one of those errors names three things: what you reached for, what this
build does instead, and the seam to plug your own implementation into.
`Executor`, `WorkflowSource`, `SourceFactory`, `ExternalPoller` and the artifact
store are traits, so an implementation you write — or one someone else ships —
drops in without forking a file here.

**If you want the row rather than the fallback**, these ship in dagron
Enterprise. The most useful thing you can do is
[open an issue](https://github.com/lucheeseng827/dagron/issues/new) saying which
error you hit and what you were trying to run — that is a more specific
conversation than any feature list, and it is how the fallbacks above get better
too.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Contributions are accepted under the
Developer Certificate of Origin (a `Signed-off-by` line, `git commit -s`).
Security reports: see [SECURITY.md](SECURITY.md).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and
[NOTICE](NOTICE).
