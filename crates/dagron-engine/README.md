# dagron-engine — the reconcile-loop daemon as a reusable library

`dagron-engine` is the dagron scheduler itself, packaged as a library. Its `run()`
function is the whole daemon: config from env, executor + worker pool + db pool +
ingest actor, the ops surface, and the multi-run reconcile loop. The `dagron` binary
is a thin shell over `run()`; alternate builds differ only in the [`Seams`] they pass
(built-in vs. extra sources; no-op vs. active run-lifecycle hooks).

## Architecture

```mermaid
flowchart LR
  bin["dagron binary"] -->|"run(seams)"| engine

  subgraph engine["dagron-engine"]
    rl["reconcile loop — recover → advance → dispatch → collect → reap"]
    ingest["IngestActor (ractor)"]
    workers["WorkerPool (WORKER_COUNT)"]
    ops["ops surface (feature ops) — api · cron · gc · schedule · backfill"]
    lead["leadership lease"]
    ops --- lead
    ingest --> rl
    rl --> workers
  end

  src["dagron-source (SOURCE=file|dir|stream)"] --> ingest
  workers -->|"spawn task"| exec["dagron-executor (EXECUTOR=local|docker|kubernetes)"]
  rl <-->|"dagron-core db facade (Pool · Waker)"| store[("datastore — SQLite or Postgres")]
  ops --> store
  rl -. "Seams: RunSink · Meter · SourceFactory" .-> hooks["host-supplied hooks (no-op by default)"]
  rl -. "notify.git · OpenLineage · artifacts" .-> integ["dagron-forge · dagron-lineage · dagron-artifact"]
```

Only the leadership holder runs the time-driven ops loops, so cron, GC, DB
schedules and backfill fire exactly once across N replicas.

## What it does

- **`run(seams)`** — boots the scheduler: initializes logging, builds the executor
  (`EXECUTOR=local|docker|kubernetes`), spawns the `WorkerPool` and the ractor
  `IngestActor`, opens the datastore `Pool` + `Waker`, and drives the reconcile loop.
- **Reconcile loop** — per tick: recover expired leases, enforce run deadlines /
  SLA alerts / approval-gate timeouts, advance ready tasks, claim + dispatch to
  workers, drain live-log chunks, collect results (with exponential-backoff retry),
  and reap finalized runs.
- **`Seams` (`hooks`)** — the extension points: a `SourceFactory` hook for extra
  ingestion sources, `RunSink` / `Meter` run-lifecycle hooks, and an
  `ExternalPoller` for `defer:` kinds the built-ins do not own (all no-op or
  absent by default). **`Meter::on_task_completed` fires once per task that
  reaches `succeeded` or `failed`, on whichever path got it there** — a worker
  result, a memoization cache hit, or a reconcile sweep resolving a parked
  sensor, sub-workflow, approval gate or deferred remote job. That matters for
  an implementation enforcing a quota: a parked task holds no worker and never
  traverses the worker-result path, so a hook wired only there would not see it.
  Cancellation is *not* reported here — a cancelled task neither succeeded nor
  failed. The hook is told a `TaskEnd { key, task_id, success }`.
  - `key` names that one end, the same however often it is told.
  - An end the engine marks itself is told once.
  - An end written outside the engine (an approval resolved, an agent's
    answer, a job dagron-api refused a remote runner) is queued. It is told
    again, under the same key, if the engine that claimed it died before it
    was counted.
  - So a meter that keeps a ledger keyed by `key` counts each end once.
- **Ops surface (feature `ops`)** — the axum management API plus the leadership-gated
  `cron`, `gc`, DB-`schedule` and paced-backfill loops, coordinated by a
  `leadership` lease so time-sources fire on exactly one node.
- **Integrations** — offline `dagron validate` spec linting, `DAGRON_ARTIFACTS`
  injection via `dagron-artifact`, OpenLineage emit via `dagron-lineage`, and
  `notify.git` forge commit statuses via `dagron-forge`.

## Event flow

One tick of the reconcile loop, in source order (`src/lib.rs`, steps 1–6). Every
step is idempotent, so all replicas may sweep concurrently; the loop then parks
on `Waker::wait`, which returns on a datastore `NOTIFY` or the tick timer,
whichever comes first.

```mermaid
sequenceDiagram
  participant L as reconcile loop
  participant DB as dagron-core db
  participant W as WorkerPool
  participant X as executor

  L->>DB: 1 recover_expired_leases (crash recovery)
  L->>DB: 1b–1d run deadlines · SLA alerts · approval-gate expiry
  L->>DB: 2 advance_ready_tasks (deps satisfied → ready)
  L->>DB: 3 claim_ready_gang / claim_ready_classes (capacity = pool − in-flight)
  DB-->>L: leased tasks (priority- and pool-ordered)
  L->>W: dispatch payloads
  W->>X: spawn (local / docker / kubernetes)
  X-->>W: output chunks
  W-->>L: 3b live-log chunks → append_task_output
  X-->>W: exit status
  W-->>L: 4 result → mark_task_succeeded / mark_task_failed (backoff retry)
  L->>DB: 5 reap_completed_runs
  DB-->>L: finalized (run_id, status) → RunSink / notify.git / lineage
  L->>DB: Waker::wait — NOTIFY or tick timer
```

Step 6 is drain-mode shutdown: the loop stops claiming, lets in-flight tasks
finish, and exits.

## Feature flags

| Feature | Effect |
|---------|--------|
| `sqlite` (default) | SQLite backend via `dagron-core`. |
| `postgres` | Postgres backend via `dagron-core`. |
| `ops` (default) | Management API + leadership-gated cron / GC / schedule loops. |
| `kubernetes` | Kubernetes pod executor (`EXECUTOR=kubernetes`). |
| `enterprise` | Auto-backfill sweep, run_reruns ledger, parameterized rerun metrics, outbox eventing. Implies `ops`. |

## Quickstart

As a library, run the daemon with the built-in configuration:

```rust
use dagron_engine::{run, Seams};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    run(Seams::default()).await
}
```

The `dagron` binary is exactly this. Behavior is env- and arg-driven, e.g.
`dagron validate <file|dir>...` (offline lint), `dagron dev` (zero-infra local
quickstart with the API/Swagger UI), or `dagron <dag.yaml> <db-target>` for a run.

## Config

Selected environment variables read by `run()`:

| Env | Purpose |
|-----|---------|
| `DATABASE_URL` | Postgres connection string (postgres builds). |
| `EXECUTOR` | Executor backend: `local` (default) / `docker` / `kubernetes`. |
| `SOURCE` | Ingestion source: `file` (default, one-shot) / `dir` (watch `WORKFLOW_DIR` — a file added later runs, an edited one is re-submitted when the edit changes its modified time or length) / `stream`. Managed broker connectors are not in this build and error at startup with a pointer (`dagron-source/src/source.rs`). |
| `DIR_POLL_MS` | `SOURCE=dir` scan interval in ms (default 2000, floor 100). |
| `WORKER_COUNT` | Worker pool size (default 16). |
| `MAX_INFLIGHT_RUNS` | Admission cap on concurrently active runs (default 64; `0` disables the cap). |
| `DAGRON_LOST_WORKER_LIMIT` | How many times a task may lose its worker (its lease, or its runner's session, lapsed while it ran) before the lease sweep fails it with "its worker was lost N times" instead of handing it out again (default 3, at least 1). Its own count, not `max_attempts`, so one rolling restart of the engines does not by itself fail a running task. A restart does count, though: each engine stop that lets a task's lease lapse counts as a lost worker, so a task already near the limit can be failed by it. The count covers the task's attempts since its last reported end: an automatic retry, or a retry or rerun from the UI, sets it back, and a renewal does not. Set it the same on every engine and on dagron-api. |
| `DAGRON_ENGINE_SELF_FENCE` | Self-fencing of the engine's workers (default `off`; `on`/`true`/`1`/`yes` or `off`/`false`/`0`/`no`, anything else stops the start, also with the heartbeat off; needs `TASK_LEASE_HEARTBEAT`, and warns where that is off). On, a task whose lease goes half `LEASE_SECS` without a renewal that came back is told to stop within half the lease less 10 s (a stop the executor cannot confirm is recorded as unseen, and that work may run on beside the next attempt), nothing of it is recorded, and the lease sweep hands it on once, counting a lost worker; the heartbeat renews every sixth of the lease. Off by default because at the default 30 s lease a database outage of more than some 6-8 s (a Postgres failover) fences every running task: use it with `LEASE_SECS` of 60 or more. The runner's README has the timeline and its limits ([Self-fencing](../dagron-runner/README.md#self-fencing)). |
| `DEAD_LETTER_MAX_ATTEMPTS` | Transient create-run retries before dead-lettering (default 3). |
| `API_ADDR` | Management API listen address (enables the ops server). |
| `DAGRON_CONSOLE` | Operator console at `/` and `/console` on the ops server. On unless set to `off`/`false`/`0`/`no` — the API those pages drive is on that socket either way, so unmounting the UI closes nothing. |
| `CRON_CONFIG` | Path to the cron config file (enables the cron loop). |
| `GC_RETENTION_SECS` / `GC_INTERVAL_SECS` | Retention GC window and sweep interval. |
| `DB_SCHEDULES` | Enable DB-backed UI schedules (`1`/`true`). |
| `WORKFLOW_DIR` | GitOps workflow dir seeded from bundled examples (default `/workflows`). |
| `DAGRON_ARTIFACT_DIR` | Enables the per-task `DAGRON_ARTIFACTS` shared dir. |
| `DOCKER_IMAGE` / `K8S_IMAGE` / `K8S_NAMESPACE` | Container/pod executor image and namespace. |
| `LEADER_LEASE_SECS` | Leadership lease duration for ops time-sources (default 30). |
