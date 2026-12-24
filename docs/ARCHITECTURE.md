# Architecture & event-call diagrams

Design reference for the **workflow scheduler** (`module-54`) — a durable, reconcile-loop DAG
scheduler whose datastore *is* the source of truth. This complements [`README.md`](../README.md)
(usage, API reference, design decisions). Diagrams are [Mermaid](https://mermaid.js.org/) and
render inline on GitHub.

> **North star:** the scheduler is a *durable state machine driven by a reconcile loop*. Everything
> in memory is a cache; the DB rows are the truth. The persistence layer's transaction + locking
> semantics **are** the scheduling correctness.

---

## 1. System context

A YAML DAG is parsed, persisted as rows, then driven to completion by one or more identical
scheduler processes. From **v2** those processes scale horizontally against one Postgres database
with no coordinator — the row leases are the only coordination point.

[![dagron system context](images/architecture-system-context.png)](images/architecture-system-context.png)

<sub>Redrawn from the Mermaid source below; the drawing collapses schedulers A and B into
`Scheduler ×N` and the two gateway subgraphs into one **edge** zone. Source:
[`images/architecture-system-context.html`](images/architecture-system-context.html).</sub>

The same topology as Mermaid, for diffing and for editing the drawing from:

```mermaid
flowchart LR
    yaml([DAG YAML · a file, or a watched directory])
    browser([Browser])
    agent([AI agent · MCP client])
    subgraph edge["UI gateway (1..N, stateless)"]
        gw["dagron-api<br/>axum · self-contained JWT auth · SSE<br/>serves the console at / · API under /api"]
    end
    subgraph mcp["Agent gateway (stdio, per-agent)"]
        mc["dagron-mcp<br/>JSON-RPC 2024-11-05 · stdio · stderr-only logs"]
    end
    subgraph schedulers["Scheduler processes (1..N, identical)"]
        s1["scheduler A<br/>reconcile loop + worker pool<br/>(api.rs ops + built-in console — internal)"]
        s2["scheduler B<br/>reconcile loop + worker pool"]
    end
    subgraph store["Datastore (source of truth)"]
        db[("workflow_definitions · workflow_runs<br/>task_runs · task_dependencies · dead_letters")]
    end
    targets([Task targets:<br/>subprocess / Docker / Pod])

    yaml -->|"SOURCE=file (once) · SOURCE=dir (on change) → create_run"| s1
    browser -->|"HTTPS · console at / · API at /api (session JWT)"| gw
    agent <-->|"MCP JSON-RPC (stdio)"| mc
    mc -->|"HTTP + Bearer JWT (same edge)"| gw
    gw <-->|"read / control · LISTEN→SSE"| db
    s1 <-->|"claim / mark / NOTIFY"| db
    s2 <-->|"claim / mark / LISTEN"| db
    s1 -->|"Executor::execute"| targets
    s2 -->|"Executor::execute"| targets
```

> **Three surfaces, one edge.** The engine's `api.rs` (`--features ops`) is an
> **internal, unauthenticated** ops API (Prometheus `/metrics`, OpenAPI, dead-letter
> management) — bind it cluster-private. **`dagron-api`** is the **authenticated
> public UI edge** (self-contained argon2 + HS256 session JWT — no external IdP).
> **`dagron-mcp`** is a thin per-agent adapter that fronts the same `dagron-api`
> over MCP/JSON-RPC on stdio, so an AI agent gets the engine's CRUD plus
> cluster-internal signals (metrics, dead-letters, the per-run SSE event channel)
> through one consistent JWT-gated edge — never directly against the engine.
> See [§2a](#2a-two-http-surfaces--engine-ops-api-vs-ui-gateway),
> [§5.8](#58-mcp-agent-event-call--submit--bounded-sse-event-poll),
> [`crates/dagron-api/README.md`](../crates/dagron-api/README.md), and
> [`docs/MCP.md`](MCP.md).

**Two backends, one API** (selected at compile time; see [`crates/dagron-core/src/db.rs`](../crates/dagron-core/src/db.rs)):

| Backend | Feature | Claim mechanism | Loop wake |
|---|---|---|---|
| **SQLite** (default) | `--features sqlite` | read-then-CAS on `version` | fixed 500 ms timer; the file's triggers name the runs to look at |
| **Postgres** (v2) | `--features postgres` | `FOR UPDATE SKIP LOCKED` | `LISTEN/NOTIFY` + timer safety net |

---

## 2. Workspace & component architecture

The engine is a Cargo **workspace** at the repository root. The root `dagron` package's
`src/main.rs` is a one-call shell over the **`dagron-engine`** library crate, which owns
config, the multi-run reconcile loop, the `Seams` extension seam, and the ops modules —
and wires the reusable library crates in `crates/` together. Alternate builds can plug
different seams into the same shell. The reconcile loop never
names a concrete database type — it talks only to the `dagron_core::db` facade, which
compiles in exactly one backend. That single seam is where horizontal scale slots in.

| Crate | Path | Owns |
|---|---|---|
| `dagron` (bin) | `src/` | thin entry point: `dagron_engine::run(Seams::default())` — default seams (built-in sources, no-op run-lifecycle hooks) |
| `dagron-engine` | `crates/dagron-engine` | env config, the reconcile loop + `in_flight` accounting, the `Seams` seam (`hooks.rs`), and the ops modules (`api`/`cron`/`gc`/`leadership`/`schedule`, feature `ops`) that wire the libs together |
| `dagron-core` | `crates/dagron-core` | DAG model + validation, matrix/call expansion, the datastore facade (SQLite/Postgres + migrations), the metrics registry |
| `dagron-executor` | `crates/dagron-executor` | the `Executor` trait + Local/Docker/Kube backends + the ractor worker pool |
| `dagron-source` | `crates/dagron-source` | the `WorkflowSource` trait, the built-in File/Dir/Stream/Channel backends, the `source::build` factory, and the ingest actor — Redis/SQS/Kafka/NATS backends plug in via a `SourceFactory` seam |
| `dagron-api` | `crates/dagron-api` | the authenticated public UI gateway (separate crate; Postgres, or SQLite beside one engine: [ONE_NODE.md](ONE_NODE.md)) — see [§2a](#2a-two-http-surfaces--engine-ops-api-vs-ui-gateway) |
| `dagron-mcp` | `crates/dagron-mcp` | the per-agent stdio MCP adapter fronting `dagron-api` — see [§5.8](#58-mcp-agent-event-call--submit--bounded-sse-event-poll) and [`docs/MCP.md`](MCP.md) |
| `dagron-autopsy` | `crates/dagron-autopsy` | offline job autopsy, out of the run path entirely: reads `sacct` + DCGM + NCCL logs + IB counters off disk and emits a fault-attributed record. Shares the `dagron_core::fault` taxonomy with the engine's retry budgets so the tool and the scheduler cannot disagree about what a failure was — see [`docs/HPC_AUTOPSY.md`](HPC_AUTOPSY.md) |
| `dagron-ci` | `crates/dagron-ci` | CI, a sidecar with its own `dagron_ci` schema (SQLite or Postgres): verifies forge webhook signatures, dedupes deliveries, decides each event's trust class and queues it; a poll sweep reads each repository's refs (git's ref listing over HTTPS) and open pull requests and queues what changed under the same commit keys; a run API (`POST /ci/v1/runs`) queues dispatches for callers the repository's `dagron-api` identifies; its workers claim the queue under a lease and run each trusted event's workflow through `dagron-api`, under an idempotency key derived from the commit. It never reads or writes the engine's tables — see [`crates/dagron-ci/README.md`](../crates/dagron-ci/README.md) |
| seam crates | `crates/dagron-{identity,artifact,import,lineage,logging}` | `dagron-api`'s auth seam (argon2 local login, IdP-swappable) · artifact-store seam (local FS today) · Argo→dagron YAML importer · OpenLineage emitter (best-effort, on run finalization) · shared `tracing` bootstrap |

Feature flags keep their original names on the bin but **forward** through `dagron-engine`
to the crate that owns the gated code: `sqlite`/`postgres` → `dagron-core`, `kubernetes` →
`dagron-executor`, `ops` → the engine's ops modules + `dagron-core`.
`dagron-core` defaults to `sqlite`; dependents pin `default-features = false` so a
`--features postgres` build never also drags in sqlite (the two collide via `compile_error!`).

```mermaid
flowchart TB
    subgraph bin["dagron (bin) · src/"]
        main["main.rs — thin shell<br/>dagron_engine::run(Seams::default())"]
    end

    subgraph eng["dagron-engine · crates/dagron-engine"]
        direction TB
        run["lib.rs — run(Seams)<br/>env config · reconcile loop · in_flight accounting"]
        hooks["hooks.rs — Seams<br/>extra sources · run-lifecycle hooks (default: no-op)"]
        api["api.rs<br/>axum ops API + embedded operator console<br/>list/inspect/submit/cancel (feature: ops)"]
        cronm["cron.rs<br/>cron-triggered create_run (leadership-gated)"]
        lead["leadership.rs<br/>leader_election lease · cluster singleton"]
        gcm["gc.rs<br/>retention sweep (leadership-gated)"]
        logsweep["log_sweep.rs<br/>the log store's GC (every engine with a store)"]
        sched["schedule.rs<br/>DB-backed UI schedules (leadership-gated)"]
    end

    subgraph core["dagron-core · crates/dagron-core"]
        direction TB
        dag["dag.rs<br/>YAML → petgraph DiGraph · cycle check · dep_count"]
        expand["expand.rs<br/>matrix / call-task expansion → leaf tasks"]
        models["models.rs<br/>TaskStatus / RunStatus enums · TaskRun struct"]
        met["metrics.rs<br/>process counters · Prometheus text"]
        subgraph dbfacade["db.rs — backend facade (compile_error unless exactly one)"]
            direction LR
            sqlite["db/sqlite.rs<br/>SqlitePool · CAS claim · timer Waker"]
            postgres["db/postgres.rs<br/>PgPool · SKIP LOCKED · PgListener Waker"]
        end
    end

    subgraph execc["dagron-executor · crates/dagron-executor"]
        direction TB
        wp["worker.rs<br/>WorkerPool · ractor WorkerActor (round-robin)"]
        ex["executor.rs<br/>Executor trait · LocalExecutor · run_command"]
        dx["docker_executor.rs<br/>DockerExecutor (bollard)"]
        kx["kube_executor.rs<br/>KubeExecutor — one-shot Pod (feature: kubernetes)"]
    end

    subgraph srcc["dagron-source · crates/dagron-source"]
        direction TB
        ig["ingest.rs<br/>IngestActor (ractor) · create_run + backpressure"]
        src["source.rs<br/>WorkflowSource trait · File/Dir/Stream/Channel · source::build"]
    end

    q["queue sources (SourceFactory backends)<br/>Redis · SQS · Kafka · NATS"]

    main --> run
    run --> hooks
    run --> dag & dbfacade & wp & ig & api & cronm & gcm & lead & sched
    dag --> expand
    ig --> src
    src -.->|"SourceFactory seam"| q
    ig --> dbfacade
    api --> dbfacade & met
    cronm --> dbfacade
    gcm --> dbfacade
    sched --> dbfacade
    cronm -.->|"reads is_leader"| lead
    gcm -.->|"reads is_leader"| lead
    sched -.->|"reads is_leader"| lead
    dbfacade -.->|"#cfg(feature)"| sqlite
    dbfacade -.->|"#cfg(feature)"| postgres
    wp --> ex & dx
    wp -.->|"#cfg(feature)"| kx
    ex --> dag
    sqlite --> models
    postgres --> models
```

| Module (crate) | Responsibility |
|---|---|
| `src/main.rs` (bin) | thin entry point — calls `dagron_engine::run(Seams::default())`; alternate builds plug different seams into the same shell |
| `lib.rs` (engine) | `run(Seams)` — builds executor + worker pool + db pool + ingest actor, runs the multi-run daemon loop, tracks `in_flight`. Re-aliases the lib crates (`use dagron_core::{dag, db, metrics}`, …) so the wiring reads against the original short paths |
| `hooks.rs` (engine) | the `Seams` extension seam — extra ingestion sources + run-lifecycle hooks; the default seams are no-ops |
| `dag.rs` (core) | `DagSpec`/`TaskSpec` deserialization, `DiGraph` build, `is_cyclic_directed`, `dep_count` (in-degree); `DagGraph::from_yaml` runs parse → expand → build → validate |
| `expand.rs` (core) | matrix / call-task expansion into leaf tasks before the graph is built; `when` evaluation |
| `db.rs` (core) | facade: feature-gates one backend, re-exports `Pool`, `Waker`, and the CRUD/claim/mark API |
| `db/sqlite.rs` (core) | v0/v1 backend — optimistic CAS claim, timer `Waker` that takes the runs the file's triggers wrote to `run_wakes` |
| `db/postgres.rs` (core) | v2 backend — `FOR UPDATE SKIP LOCKED` claim, `pg_notify` (a task's end by a trigger, `migrations_pg/107`) + `PgListener` `Waker` |
| `models.rs` (core) | `TaskStatus`/`RunStatus` enums (+ `Display`/`FromStr`), `TaskRun`/`WorkflowRun` `FromRow` |
| `metrics.rs` (core) | process-lifetime counters + Prometheus text exposition (datastore gauges read from the DB, cached in two tiers by `gauges.rs`: `METRICS_CACHE_SECS`, `METRICS_HISTORY_CACHE_SECS`) |
| `worker.rs` (executor) | `WorkerPool` of N ractor actors; `dispatch` round-robins; `TaskResult` returned on mpsc |
| `executor.rs` (executor) | `Executor` trait, `LocalExecutor` (tokio subprocess), `run_command` helper |
| `docker_executor.rs` (executor) | `DockerExecutor` — per-task container, hard timeout, log capture, force-remove |
| `kube_executor.rs` (executor, v3) | `KubeExecutor` — per-task one-shot Pod, phase poll under timeout, log capture, pod delete; `--features kubernetes` |
| `source.rs` (source, v4) | `WorkflowSource` trait; `FileSource` (one spec, then drain) / `DirSource` (`SOURCE=dir` — polls `WORKFLOW_DIR`, re-submits on change, per-file cursor in `source_offsets`) / `StreamSource` (NDJSON, exactly-once offset) / `ChannelSource`; `source::build` selects the backend |
| queue sources (SourceFactory backends) | the Redis/SQS/Kafka/NATS queue backends (each behind its own feature) with at-least-once ack semantics + native dead-letter routing; registered via the `SourceFactory` seam |
| `ingest.rs` (source, v4) | `IngestActor` (ractor) — pulls the source → `create_run`; `MAX_INFLIGHT_RUNS` admission backpressure; dead-letters poison submissions (parse failure → immediate; `create_run` failure → after `DEAD_LETTER_MAX_ATTEMPTS`) |
| `api.rs` (engine, v5) | **internal, unauthenticated** `axum` ops API — list/inspect/submit/cancel runs + `/metrics`, `/healthz`, OpenAPI (`/openapi.{yaml,json}`, `/docs`), dead-letter list/redrive/discard; thin shell over the `dagron_core::db` facade. Bind cluster-private; user traffic goes through `dagron-api` instead |
| `cron.rs` (engine, v5) | cron-triggered `create_run`; only the leadership holder fires, followers track `next` to avoid backlog |
| `leadership.rs` (engine, v5) | `leader_election` lease renew loop → shared `is_leader` flag; cluster-wide singleton for cron/GC/schedules |
| `gc.rs` (engine, v6) | retention sweep calling `db::gc_old_runs`; leadership-gated |
| `log_sweep.rs` (engine) | the log store's GC: removes from `DAGRON_LOG_STORE` what no task row names, from the records (`log_sweeps`) a trigger on a task row's deletion and a log's reset write; on every engine with a store, by lease, not leadership-gated ([`LOG_PIPELINE.md`](LOG_PIPELINE.md) §7.4) |
| `schedule.rs` (engine) | DB-backed UI schedules (`DB_SCHEDULES=1`) — leadership-gated firing of first-class workflows |

---

## 2a. Two HTTP surfaces — engine ops API vs UI gateway

dagron exposes **two** axum services with a deliberate boundary. The engine's
`api.rs` is in-process, unauthenticated, ops-focused; **`dagron-api`** is a
separate stateless crate — the authenticated public edge the browser uses. Auth is
**self-contained** (argon2 password hashing + HS256 session JWT in an HttpOnly
cookie — no external IdP). It adds what the UI needs (per-run **SSE**, **DAG
graph**, **task logs**, **task retry**) and re-surfaces the ops capabilities
(metrics, dead-letters) behind auth.

Since 0.9 it also **serves the console itself**, as a `ServeDir` fallback under
every `/api` route: one port, one origin, no proxy and no second image (the
`dagron-frontend` image is discontinued — 0.8.1 was its last tag). And the engine carries a **second, smaller
console of its own** — one embedded HTML file on the ops API — for the deployment
`dagron-api` cannot reach: SQLite, air-gapped, one binary.

```mermaid
flowchart TB
    browser([Browser])

    subgraph gw["dagron-api — authenticated UI edge (separate crate, Postgres)"]
        direction TB
        gconsole["console (ServeDir fallback at /)<br/>DAGRON_CONSOLE_DIR · unmatched /api → 404 JSON"]
        gauth["auth.rs<br/>AuthUser · self-contained argon2 + HS256 session JWT"]
        gread["routes/runs · graph<br/>list/detail · nodes+edges · task logs"]
        gctl["routes/control<br/>submit (cycle-check) · cancel · retry"]
        gstream["routes/stream + stream.rs<br/>shared PgListener → broadcast → per-run SSE"]
        gops["routes/ops<br/>metrics (JSON) · dead-letters list/redrive/discard"]
    end

    subgraph engine["dagron engine (in-process)"]
        eapi["api.rs (ops, --features ops)<br/>/metrics · OpenAPI · dead-letters · runs<br/>built-in console at / and /console (DAGRON_CONSOLE=off)<br/>UNAUTHENTICATED — bind cluster-private"]
        loop["reconcile loop + workers"]
    end

    db[("Postgres<br/>source of truth · LISTEN/NOTIFY 'task_events'")]
    prom([Prometheus]):::ext

    browser -->|"GET / — the console"| gconsole
    browser -->|"/api/... · session JWT"| gauth
    gauth --> gread & gctl & gstream & gops
    gread & gctl & gops -->|"read / write (write_pool)"| db
    gstream -->|"LISTEN task_events"| db
    eapi -->|"read / write"| db
    loop <-->|"claim / mark / NOTIFY"| db
    prom -.->|"scrape /metrics (internal)"| eapi

    classDef ext fill:#1b1f24,stroke:#555,color:#bbb;
```

**Boundary at a glance**

| | engine `api.rs` (`ops`) | `dagron-api` |
|---|---|---|
| Auth | none — cluster-private | self-contained JWT (argon2 + HS256 cookie) |
| Backend | engine's compiled feature | Postgres only (SSE needs LISTEN/NOTIFY) |
| Unique surface | Prometheus `/metrics`, OpenAPI/`/docs`, in-process | SSE stream, DAG graph, task logs, task retry, `/api/me` |
| Console | one embedded HTML file (~19 KB, `include_str!`) at `/` and `/console`; runs, tasks, logs, cancel/rerun/approve, dead letters. Opt out with `DAGRON_CONSOLE=off` | the full console (workflow editor, approvals, settings) served from `DAGRON_CONSOLE_DIR` at `/`, API under `/api` |
| Shared | runs list/detail, submit, cancel, dead-letters, metrics |

> `dagron-api` is a **standalone** crate (it builds from its own dir, depending only
> on `dagron-logging` and `dagron-identity` — see its Dockerfile), so it **inlines** the Postgres SQL
> rather than depending on `dagron-core`: that keeps its image a simple single-crate
> build and sidesteps the backend `compile_error!` entirely. (Inside the engine
> workspace the same collision is handled by pinning `dagron-core` with
> `default-features = false` — see [§2](#2-workspace--component-architecture).) The
> submitted/redriven task `input` JSON must match `dag::TaskSpec`.

---

## 3. Task state machine

The `status` column on `task_runs` is the entire state machine. Every transition is a single SQL
write; the lease (`claimed_by` + `lease_expires_at`) + `version` are the correctness anchors.

```mermaid
stateDiagram-v2
    [*] --> pending: create_run (remaining_deps = in-degree)
    pending --> ready: advance_ready_tasks<br/>(deps terminal, trigger_rule satisfied)
    pending --> skipped: advance_ready_tasks<br/>(deps terminal, trigger_rule unsatisfied)
    ready --> running: claim_ready<br/>(CAS / SKIP LOCKED, lease +30s)
    running --> ready: recover_expired_leases<br/>(lease_expires_at < now)
    running --> ready: retry_task<br/>(failed and attempt < max, future scheduled_at)
    running --> ready: requeue_quota_wait<br/>(pod refused by a full namespace quota,<br/>attempt given back, future scheduled_at)
    running --> succeeded: mark_task_succeeded<br/>(decrement dependents)
    running --> failed: mark_task_failed<br/>(decrement dependents)
    succeeded --> [*]
    failed --> [*]
    cancelled --> [*]
    skipped --> [*]
```

Every terminal transition (`succeeded`/`failed`/`skipped`/`cancelled`) decrements
its dependents' `remaining_deps`. When a task's counter reaches 0 (all deps
terminal), `advance_ready_tasks` evaluates its **`trigger_rule`** against the
deps' outcomes: satisfied → `ready`, unsatisfied → `skipped` (which is itself
terminal and cascades). The default `all_success` rule skips a task when any
dependency failed — so a failed task's downstream is skipped, not cancelled;
`cancelled` now means only an operator cancel or a run-deadline sweep.

`requeue_quota_wait` is the one transition that gives an attempt back. On
Kubernetes, a pod refused because the namespace is at its `ResourceQuota`
started nothing, so the row returns to `ready` with the `attempt` its claim
added taken off again, under that claim's own fence. It adds no status: a row is
waiting on quota while it is `ready` and no claim has touched it since. The wait
is bounded by `DAGRON_QUOTA_WAIT_MAX_SECS`, on a clock kept on the row; past it
the task is `failed`.

Terminal states: `succeeded`, `failed`, `cancelled`, `skipped`. `is_run_complete` flips the
`workflow_runs` row to `succeeded`/`failed` once every task is terminal.

---

## 4. The reconcile loop

Level-triggered and idempotent, like a Kubernetes controller. Safe to restart at any point; the DB
is the only durable state.

```mermaid
flowchart TD
    start(["loop tick"]) --> s1["1 · recover_expired_leases<br/>running + stale lease -> ready"]
    s1 --> s2["2 · advance_ready_tasks<br/>pending + deps==0 -> ready"]
    s2 --> cap{"capacity = pool.size - in_flight > 0 ?"}
    cap -->|yes| s3["3 · claim_ready(worker, capacity)<br/>-> Vec&lt;TaskRun&gt;"]
    cap -->|no| s4
    s3 --> disp["dispatch each -> WorkerPool<br/>in_flight += 1"]
    disp --> s4["4 · drain results (try_recv)<br/>in_flight −= 1"]
    s4 --> route{"result?"}
    route -->|success| ok["mark_task_succeeded"]
    route -->|fail, attempt&lt;max| rt["retry_task (backoff)"]
    route -->|fail, attempt==max| ko["mark_task_failed"]
    ok --> s5
    rt --> s5
    ko --> s5
    s5["5 · reap_woken()<br/>finalize the named runs that are all-terminal,<br/>and a slice of the running runs each REAP_INTERVAL_MS"] --> s6{"6 · source exhausted and in_flight==0 and active_runs==0 ?"}
    s6 -->|yes one-shot source| done(["break -> pool.close()"])
    s6 -->|no streaming queue| wait["7 · Waker.wait(500ms)<br/>Postgres: NOTIFY or timeout<br/>SQLite: full sleep"]
    wait --> start
```

---

## 5. Event-call sequence diagrams

### 5.1 Run lifecycle — happy path (fan-out / fan-in)

```mermaid
sequenceDiagram
    autonumber
    participant Lp as reconcile loop
    participant DB as datastore
    participant WP as WorkerPool
    participant Ex as Executor

    Lp->>DB: create_run dag, yaml
    DB-->>Lp: run_id, roots pending, deps seeded
    loop until is_run_complete
        Lp->>DB: advance_ready_tasks, deps equals 0 to ready
        Lp->>DB: claim_ready worker, capacity
        DB-->>Lp: Vec TaskRun, status to running, lease plus 30s
        Lp->>WP: dispatch DispatchPayload ctx, in_flight plus 1
        WP->>Ex: execute ExecContext
        Ex-->>WP: ExecOutput success, output
        WP-->>Lp: TaskResult mpsc, in_flight minus 1
        Lp->>DB: mark_task_succeeded task, worker, fence, output
        DB->>DB: decrement remaining_deps on direct dependents
    end
    Lp->>DB: is_run_complete run_id to Some succeeded
    Lp-->>Lp: break
```

### 5.2 v2 event-driven wake (Postgres `LISTEN/NOTIFY`)

The poll interval stops being the heartbeat: a worker (on *any* scheduler) finishing a task pushes
the listening loop forward within milliseconds. NOTIFYs are buffered in-transaction and delivered
only on commit, so a rolled-back mutation never wakes a peer for work that didn't happen.

A wake takes every notification that is waiting. A pass of the loop looks at everything, whichever
notification woke it, so a burst of them is answered by one pass and not by one each.

**A task's end notifies its run, whoever ends it.** A trigger on `task_runs` (`migrations_pg/107`)
sends the run on `task_events` when a task's status becomes a finished one, a
task is made finished, or a task not finished is taken away, in the transaction of the change, as
SQLite's triggers write `run_wakes`. Before it some ends sent nothing (the skips of an advance after a
failure, a fan-out's barrier, the time, HTTP and dataset sensors, an external job's end, a
sub-workflow's trigger), and such a run was ended by the reap's slice, up to `REAP_INTERVAL_MS`
late. Postgres folds a transaction's equal notifications into one, so an end in a transaction that
notifies already adds none, and a cancel of ten thousand tasks is one notification. A transaction
that ends a task now always notifies, and so takes its turn at the notification queue's lock as it
commits (below); the ends that did not notify before are few beside those that did.

**What a notification costs where it is sent.** Postgres keeps its notification queue in commit
order, and does it with one lock for the whole database: a transaction that has called
`pg_notify` takes that lock as it commits and holds it until its commit is flushed. Transactions
that notify are therefore committed one at a time, across every engine and every connection,
however unrelated their rows. A transition notifies once and there are few of them, so that is
cheap. Something that happens once a second for every running task is not: a log append used to
notify in its own transaction, and with enough tasks writing, every notifying commit (a task's
end among them) waited seconds in that line. So an append notifies nobody; the runs a pass's
appends were made to are told of once, afterwards, in one statement (`db::append_task_outputs`,
which ends with `db::notify_runs`). Anything added that notifies often should be told of the
same way.

```mermaid
sequenceDiagram
    autonumber
    participant Wk as worker, any scheduler
    participant DB as Postgres
    participant Ls as PgListener, this loop Waker
    participant Lp as reconcile loop

    Note over Lp: blocked in Waker.wait: listener.recv or sleep
    Wk->>DB: mark_task_succeeded - UPDATE with NOTIFY
    DB->>DB: COMMIT
    DB-->>Ls: NOTIFY task_events
    Ls-->>Lp: recv returns, timer branch unused
    Lp->>DB: advance_ready_tasks then claim_ready
    Note over Lp: newly-unblocked dependents dispatched with ~ms latency, not a full tick
```

### 5.3 v2 multi-worker disjoint dispatch (`FOR UPDATE SKIP LOCKED`)

N schedulers point at one datastore with no coordinator. Each claim transaction locks-and-skips, so
the ready set is partitioned with no double-dispatch — verified end-to-end (48 tasks, two
schedulers, no task claimed or run twice).

```mermaid
sequenceDiagram
    autonumber
    participant A as scheduler A
    participant DB as Postgres, ready t1 to t6
    participant B as scheduler B

    A->>DB: BEGIN SELECT ... WHERE status=ready LIMIT 3 FOR UPDATE SKIP LOCKED
    DB-->>A: locks t1,t2,t3
    A->>DB: UPDATE to running, claimed_by=A, COMMIT
    B->>DB: BEGIN SELECT ... LIMIT 3 FOR UPDATE SKIP LOCKED
    DB-->>B: skips t1,t2,t3 locked then locks t4,t5,t6
    B->>DB: UPDATE to running, claimed_by=B, COMMIT
    Note over A,B: disjoint batches, zero coordination, no task claimed twice
```

### 5.4 Failure path — decrement dependents, then trigger-rule evaluation

```mermaid
sequenceDiagram
    autonumber
    participant Lp as reconcile loop
    participant DB as datastore
    participant WP as WorkerPool

    WP-->>Lp: TaskResult success=false, attempt equals max_attempts
    Lp->>DB: mark_task_failed task, worker, fence, error
    DB->>DB: status running to failed, guard claimed_by equals worker AND version equals fence
    DB->>DB: decrement remaining_deps of direct dependents (a failure is terminal, like success)
    Lp->>DB: advance_ready_tasks (next tick)
    DB->>DB: deps terminal → evaluate trigger_rule → ready or skipped (skips cascade)
    Lp->>DB: is_run_complete run_id
    DB-->>Lp: Some failed once every task is terminal
    Lp-->>Lp: break
```

### 5.5 Crash recovery — orphaned lease reclaimed by a survivor

A scheduler holding a lease dies (crash, or — as in testing — a per-run process exiting while
holding another run's lease). The lease, not a heartbeat table, is the recovery mechanism: it
simply expires, and the next reconcile tick of any surviving scheduler reclaims the row.

```mermaid
sequenceDiagram
    autonumber
    participant A as scheduler A dies
    participant DB as datastore
    participant B as scheduler B survives

    A->>DB: claim_ready to task-Y running, lease_expires_at equals T+30s
    Note over A: process dies, no DB writes
    Note over DB: task-Y stays running until T+30s
    loop B's reconcile ticks
        B->>DB: recover_expired_leases
        alt lease_expires_at less than now
            DB->>DB: task-Y running to ready, claimed_by equals NULL
            DB-->>B: recovered equals 1
            B->>DB: claim_ready to task-Y re-claimed, attempt incremented
            Note over B: re-dispatched cleanly from DB state alone, at-least-once, idempotent tasks see no effect
        else lease still valid
            Note over B: nothing to recover
        end
    end
```

### 5.6 v4 queue-driven ingestion + admission backpressure

The `IngestActor` (ractor) consumes a `WorkflowSource` and turns each message into
a run, but only admits work while `count_active_runs() < MAX_INFLIGHT_RUNS`. Under
a large influx the overflow stays in the broker (SQS/Kafka/Redis) — the durable
store holds the backlog, never the scheduler. The reconcile loop runs
concurrently, draining all active runs and `reap_woken()` finalizing each (the runs a
notification or, on SQLite, the file's triggers named, and a slice of the rest),
which frees admission slots.

The built-in sources implement the same contract in-process, so the diagram below
describes them too: a nack redelivers (`SOURCE=dir` hands the same file back on the
next pull rather than dropping it), and a source with a resumable coordinate — the
stream's byte offset, a watched file's `(mtime, len)` — commits that coordinate in
the *same transaction* as the run it becomes, which is what makes a restart resume
instead of replay.

```mermaid
sequenceDiagram
    autonumber
    participant Q as queue (SQS/Kafka/Redis)
    participant Ig as IngestActor, ractor self-cast loop
    participant DB as datastore
    participant Lp as reconcile loop

    loop ingestion
        Ig->>DB: count_active_runs
        alt at MAX_INFLIGHT_RUNS
            Note over Ig,Q: hold, sleep and re-poll, message stays buffered in the queue
        else slot available
            Ig->>Q: recv, BRPOPLPUSH or ReceiveMessage or consumer.recv
            Q-->>Ig: WorkflowMessage payload, handle
            alt parses to a DAG and create_run succeeds
                Ig->>DB: create_run dag, NOTIFY on Postgres
                Ig->>Q: ack handle, LREM or DeleteMessage or commit offset
            else parse fails deterministic or create_run fails at least N times
                Ig->>DB: record_dead_letter payload, error, source, failures
                Ig->>Q: ack handle, poison leaves the broker, no nack-loop
            else create_run fails transiently, less than N
                Ig->>Q: nack handle, redeliver for another attempt
            end
        end
    end
    loop reconcile (concurrent)
        Lp->>DB: claim_ready then dispatch, all runs, one worker pool
        Lp->>DB: reap_woken and its slice, frees in-flight-run slots
    end
```

### 5.7 v5/v6 ops — leadership-gated cron + retention GC

The management API serves reads/writes straight off the datastore. Cron firing
and GC are time-driven side effects that must happen on exactly one node, so they
gate on a `leader_election` lease — the same lease-is-the-truth pattern as task
recovery, lifted to a cluster-wide singleton.

```mermaid
sequenceDiagram
    autonumber
    participant Le as leadership loop
    participant DB as datastore
    participant Cr as cron loop
    participant Gc as GC loop
    participant Cl as API client

    loop every lease_secs/2
        Le->>DB: try_acquire_leadership ops, me, lease
        DB-->>Le: true held or false a peer holds it
        Note over Le: publishes is_leader flag
    end
    loop every second
        Cr->>Cr: any schedule due?
        alt due AND is_leader
            Cr->>DB: create_run dag, identical to queue ingestion
        else due AND not leader
            Note over Cr: advance next, skip create_run, no backlog
        end
    end
    loop every GC_INTERVAL_SECS
        alt is_leader
            Gc->>DB: gc_old_runs now minus retention
            DB-->>Gc: purged N terminal runs, plus tasks edges defs
        end
    end
    Cl->>DB: GET runs, runs by id, POST runs, cancel, metrics
```

### 5.8 MCP agent event-call — submit + bounded SSE event poll

`dagron-mcp` is request/response (one MCP `tools/call` → one HTTP call), but the
agent needs to *observe* the engine, not just drive it. The `dagron_get_run_events`
tool opens the same SSE channel the browser uses and reads it for a bounded
window (`wait_ms`, capped at 10 s / 256 KiB), parses the SSE frames into JSON
events, and returns them as a single tool response. The same edge enforces JWT;
uuid-shaped ids are validated locally and free-form segments (an artifact's
`task`/`name`) are percent-encoded, so a crafted argument can't reshape the
request path. `DAGRON_MCP_READONLY=1` reduces the 42-tool catalogue to its 24
read tools, hidden from `tools/list` and refused in the dispatcher both.

```mermaid
sequenceDiagram
    autonumber
    participant Ag as AI agent (MCP client)
    participant Mc as dagron-mcp (stdio, per-agent)
    participant Gw as dagron-api (UI edge · JWT)
    participant DB as Postgres (LISTEN/NOTIFY)
    participant Lp as scheduler reconcile loop

    Note over Ag,Mc: JSON-RPC over stdio (2024-11-05)#59; logs to stderr only
    Ag->>Mc: tools/call dagron_submit_run, yaml
    Mc->>Mc: validate args, no path-segment escapes
    Mc->>Gw: POST api/runs Authorization Bearer JWT
    Gw->>DB: insert workflow_run + task_runs + deps
    Gw-->>Mc: 200 run_id
    Mc-->>Ag: tools/result run_id

    Ag->>Mc: tools/call dagron_get_run_events, run_id, wait_ms=2000
    Mc->>Mc: safe_id(run_id), wait_ms in 100..=10000
    Mc->>Gw: GET api/runs/{id}/stream accept text/event-stream
    Gw->>DB: subscribe to task_events broadcast
    par engine progress
        Lp->>DB: mark_task_succeeded NOTIFY task_events
        DB-->>Gw: NOTIFY commit-ordered
        Gw-->>Mc: SSE event chunk(s)
    and bounded window
        Note over Mc: tokio time::timeout(wait_ms) around reqwest chunk()
    end
    Mc->>Mc: parse SSE frames, cap 256 KiB total
    Mc-->>Ag: tools/result events[], event_count
    Note over Ag: agent re-polls for the next window — the bounded read keeps the JSON-RPC call short
```

---

## 6. Process lifecycle

```mermaid
stateDiagram-v2
    [*] --> Config: main
    Config --> BuildExec: parse args env, EXECUTOR WORKER_COUNT SOURCE MAX_INFLIGHT_RUNS db target
    BuildExec --> InitPool: build Executor and WorkerPool
    InitPool --> Connect: db init pool, run migrations
    Connect --> StartOps: db Waker connect, LISTEN on Postgres
    StartOps --> StartIngest: spawn API leadership cron GC, if enabled
    StartIngest --> Reconcile: source build then spawn IngestActor
    Reconcile --> Reconcile: tick recover advance claim drain reap wait, IngestActor concurrently source recv then create run backpressured
    Reconcile --> Done: source exhausted and in flight equals 0 and active runs equals 0
    Done --> [*]: pool close
    note right of Reconcile
        Streaming queue sources never exhaust, and neither
        does SOURCE=dir, a watched directory is idle not empty.
        The daemon runs until killed.
    end note
```

---

## 7. Concurrency & invariants

- **The row is the truth.** Every scheduling decision is a SQL transition; nothing durable lives in
  memory. A scheduler can be killed at any transition and the survivors (or a restart) reconstruct
  state from `task_runs` alone.
- **Lease + version + status is the whole contract.** No double-claim: SQLite guards with CAS on
  `version`; Postgres uses `FOR UPDATE SKIP LOCKED`. No stranded tasks: an expired lease is always
  reclaimable by any tick.
- **Stale-writer guard (fencing token).** `mark_task_succeeded` / `mark_task_failed` /
  `retry_task` all require `claimed_by = worker_id AND version = fence`, where `fence` is the
  post-claim `version` handed to that attempt. `worker_id` alone is *not* a fencing token — a
  process reuses one worker_id, so reclaiming its own expired lease would still match; the version
  fence pins each mutation to one exact claim. An executor that finishes after its lease was
  reclaimed (by any process, including itself) fails the version check and cannot double-apply
  dependency decrements or downstream cancellation.
- **Dependency counter, not graph re-walk.** `remaining_deps` is seeded to in-degree and decremented
  per *terminal* dependency (success, failure, or skip) — O(edges) per completion, not
  O(nodes+edges) per tick.
- **Termination guarantee.** Every terminal transition decrements its dependents, and a task whose
  `trigger_rule` cannot be satisfied is `skipped` (itself terminal, cascading further). So the
  dependency frontier always drains to a terminal state and `is_run_complete` terminates.
- **At-least-once execution.** A worker that completes side effects then crashes before recording
  may have its task re-run after lease expiry — task commands should be idempotent. The bundled
  tasks (`echo`) are.

  **What the lease actually bounds is the row, not the work.** It decides which scheduler may
  mutate `task_runs`; it says nothing on its own about a process, pod or container already
  running the command. For `EXECUTOR=local` the two coincide, because the subprocess dies with
  its parent. For `kubernetes` and `docker` they did not: a pod or container outlives the
  scheduler that created it, and until 0.10.0 it was named after a random UUID held only on that
  scheduler's stack — so an expired lease produced a *second* workload running the same command
  beside the first, and a scheduler crash left the first unreachable to any cleanup.

  Both backends now label every workload with the task row that owns it
  (`dagron.dev/task-id`, `dagron.dev/run-id`, `dagron.dev/attempt`, `dagron.dev/fence`,
  `dagron.dev/managed-by`), and **a dispatch deletes any workload for the same task from an
  earlier claim before creating its own**. So a reclaim no longer doubles the work. "Earlier" is
  by the fence, the row's version once claimed, which only rises: a rerun or a clear sets the
  attempt back to 0, and by the attempt alone what a cancelled attempt left running passed for the
  rerun's own and ran beside it. And the dispatch sees its predecessors gone before it creates
  anything: one that is still stopping, a pod in its grace or a container the daemon has not
  removed, hands the dispatch back to the queue with no attempt spent, to be tried again in a few
  seconds. It used to start beside it.

  **A cancel asks, and the run ends when its work has.** A run cancelled or past its
  `run_timeout_secs`, and a gang sibling's failure, do not write `cancelled` on a task a worker
  holds. They ask it to stop (`task_runs.stop_requested_at`): the row stays `running`, with its
  claim, and its run stays `running` with the status it will take (`workflow_runs.stopping_as`).
  A task nothing runs for (`pending`, `ready`, `awaiting_approval`, or parked) is `cancelled` at
  once, as before. No new status, as for every parked shape: a reader that knows neither column
  sees a run that is running, and then one that is cancelled.

  - **The engine tells the work.** It keeps the stop signal of each execution it has out and asks
    the datastore about them at every sweep (`SWEEP_INTERVAL_MS`): one asked to stop, or whose
    claim is another's now, is signalled. So the stop does not wait for a lease renewal, a third
    of `LEASE_SECS` later, and reaches the work with `TASK_LEASE_HEARTBEAT=false`, when nothing
    used to. The executor stops and removes what that attempt made, by the names it made them
    under: the container is told to stop and given the task's grace before it is killed, and
    seen removed, its services' too; the pod is deleted with that grace and seen gone, as the
    watch of task pods tells of it; a local task's process group is sent SIGTERM, given the
    grace, sent SIGKILL, and its process reaped, so that nothing of it is left in the process
    table (dropping the child used to leave the reaping to tokio's orphan queue, and a run read
    `cancelled` beside a zombie). A timeout ends a local task the same way. Until then the
    worker's slot is busy.
  - **The worker's word ends it.** A result says whether work that was told to stop was seen
    gone. Seen gone: the task is `cancelled`, and its run ends in the same statement if it was
    the last one stopping. The run's `run.completed` event, its commit status and its run sink
    follow from there, so they are written when the work is over and not when it was asked.
    A task that was asked to stop takes no other result: one that ends by itself first is
    cancelled where it would have succeeded, failed, been retried or handed back to its queue.
  - **Work nobody is watching is looked for again.** A task that is asked to stop is given a
    whole lease from then to answer in, whatever was left of its own, so that a worker which
    renews nothing has the time to stop it. A worker that died stops renewing. A stopping task
    whose lease has lapsed is never put back to run. Nor is it claimed by the engine that still
    has its execution out: that worker is watching, and will say. It is claimed anew, so that everything
    it left is an earlier claim's, and dispatched for a teardown alone
    (`Executor::teardown`): what the task's earlier claims left is stopped and seen gone, nothing
    is run, and the task is settled.
  - **No stop is waited for for good.** A worker waits for a stop no longer than the task's
    grace and `STOP_CONFIRM_SECS` (15 s) past it, and a few seconds more for the backends' own
    margins; each backend bounds its own wait inside that. A task whose workload cannot be seen
    gone in that time (a process the kernel will not kill, a daemon that will not answer, a pod
    on a node that is not coming back) is `cancelled` all the same, and says so: `stop not
    confirmed: <why>` is its output, a line of its log, and its run's output where the run has
    none. Not a new status: `cancelled` with that note is the most honest shape the schema
    already has, and a reader that knows nothing of it sees a cancelled task. Its worker does
    not drop the execution: it goes on stopping it in the background and logs how that ended.
    What keeps the task's next dispatch from running beside the leftover is that dispatch's own
    reap of earlier fences.
  - **An engine asked to stop stops its work first.** On SIGTERM or SIGINT it claims nothing
    more, signals every execution it has out as a cancel would, and exits once its workers have
    answered (a second signal stops that wait at once). Either way it writes what waits of its
    logs before it goes, within 5 s. The rows are left as they are, for another engine
    to take up when their leases lapse. A local task's process leads a process group of its
    own, so it no longer hears a terminal's Ctrl-C itself.
  - **Concurrency keys need no rule of their own.** `max_active_runs` counts running runs, and
    a run whose work is stopping is one. The key used to be free from the cancel on, with the old
    run's container still running beside the next run's.
  - **A run that waits for its key is a run** (`when_full: queue`, `supersede`). It is made
    `running`, with `workflow_runs.queued_at`, and counts in its key from then, so runs are let
    in in the order they came. No new status: a run that has started nothing already read
    `running`. Its tasks are held by a dependency none of them has (each is written with
    `remaining_deps` one more than its own), so no statement that advances, claims or counts a
    task reads a run's row to know whether it may; `admit_waiting_runs`, on every scheduler's
    sweep and under the key's admission lock, takes the one away and writes `admitted_at`. A run
    that supersedes cancels the runs before it in the transaction that makes it, as a cancel
    does, and waits like any other for what they had running to stop.
  - **Engines of two versions.** An engine from before the stop request does not ask, and
    finishes a task under its claim as it always did. A sweep ends the run that leaves
    (`end_stopped_runs`), and cancels a task such an engine had queued to run again.

  That reap only ever runs when the *same task* is dispatched again, so it cannot see a workload
  whose task never runs again — the run was cancelled while a scheduler was dying, the task
  failed terminally, retention collected the row. A **fleet sweep** covers those: every
  `DAGRON_ORPHAN_SWEEP_SECS`, list the workloads carrying this installation's labels, ask the
  datastore which of their task ids are still non-terminal, and delete the rest
  (`scheduler_orphan_workloads_reaped_total`).

  It is **opt-in**, and the reason is the fifth label. `managed-by=dagron` says some dagron made
  this workload; it does not say *which*. Two installations sharing one namespace both stamp it,
  so a sweep scoped on that alone reads the other install's pods, fails to find their task ids in
  its own database, and deletes running work belonging to someone else — absence and foreignness
  are the same observation. `dagron.dev/installation` distinguishes them, dagron cannot infer it
  (a namespace can hold two installs, one install can span namespaces, and a pod carries no
  pointer back to the database that made it), so the operator sets `DAGRON_INSTALLATION` or the
  sweep does not run.

  Two residues remain, and both are deliberate. Deletion is requested, not instantaneous — a pod
  inside its termination grace period overlaps the new one briefly. And a workload younger than
  `DAGRON_ORPHAN_MIN_AGE_SECS` is never judged, because the datastore and the apiserver share no
  transaction: listing before querying means a listed workload predates the liveness answer, and
  the age floor covers the clock skew and replication lag that ordering alone does not.
- **Horizontal scale is free of coordination.** N identical schedulers share one Postgres DB; no
  leader election, no heartbeat table — `SKIP LOCKED` partitions work and lease expiry handles death.
