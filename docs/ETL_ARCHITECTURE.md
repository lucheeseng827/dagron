# dagron — worker / executor ETL architecture

> Companion to [`ARCHITECTURE.md`](ARCHITECTURE.md) (`WorkflowSource` / `Executor`
> seams), [scaling and HA](https://dagron.dev/docs/scaling.html), and
> [`DLQ.md`](DLQ.md) (ingestion). Validated live: a 4-task Python ETL DAG ran
> per-task `python:3.12-slim` containers (extract → transform → load + a
> pip-install step) to completion.
> Last updated: 2026-06-16

## 0. The one idea

dagron is a **DAG scheduler**, not a runtime. It decides *what runs when* and
records *what happened*; the actual work runs in **per-task containers** chosen by
the `Executor` backend. For ETL that means: **each task is its own container image
with its own tools** (Python + pandas, dbt, spark-submit, …), wired into a
dependency graph. The scheduler never executes user code in-process.

## 1. Three planes

```text
                                         dagron — worker/executor ETL
 ┌──────────────────────────────────────────────────────────────────────────────────────┐
 │ CONTROL PLANE                                                                          │
 │                                                                                        │
 │   producers ──► (queue: SQS/Kafka/NATS/Redis)        UI / API (dagron-api)             │
 │   submit YAML       or  POST /api/runs                 ▲  reads + control + SSE         │
 │        │                    │                          │                               │
 │        ▼                    ▼                          │                               │
 │   ┌──────────── scheduler replicas (stateless) ────────┴───────┐                       │
 │   │  ingest → create_run     reconcile loop (FOR UPDATE         │                       │
 │   │                          SKIP LOCKED): pick READY tasks     │                       │
 │   │  worker pool (ractor) ── claims a task ── calls Executor    │                       │
 │   └───────────────┬───────────────────────────────┬────────────┘                       │
 │                   │ writes run/task state          │ Executor.execute(ctx)             │
 │                   ▼                                 │                                   │
 │        ┌──────── Postgres ────────┐                 │   ctx = { command, docker_image, │
 │        │ workflow_runs, task_runs │                 │           env, resources, … }     │
 │        │ deps, dead_letters       │                 │                                   │
 │        └──────────────────────────┘                 │                                   │
 └─────────────────────────────────────────────────────┼───────────────────────────────┘
                                                         ▼
 ┌──────────────────────────────────────────────────────────────────────────────────────┐
 │ EXECUTION PLANE  (the Executor backend — one of)                                       │
 │                                                                                        │
 │   EXECUTOR=local      → subprocess on the scheduler host        (dev / trivial)        │
 │   EXECUTOR=docker     → one container per task (Docker/podman)  ◄── this validation    │
 │   EXECUTOR=kubernetes → one Pod per task (image, resources, IRSA)  (production scale)  │
 │                                                                                        │
 │   per task:  create container/pod(image=docker_image, cmd=command, env)                │
 │              ── start ── wait (timeout) ── capture stdout/stderr ── remove             │
 │                                                                                        │
 │     ┌── extract ──┐     ┌── transform ──┐     ┌── load ──┐     ┌── deps-check ──┐       │
 │     │ python:3.12 │ ──► │ python:3.12   │ ──► │ python   │     │ pip install …  │       │
 │     │ pull&run    │     │ (depends_on)  │     │          │     │ (fan-out)      │       │
 │     └─────────────┘     └───────────────┘     └──────────┘     └────────────────┘       │
 └──────────────────────────────────────────────────────────────────────────────────────┘
                                                         │ tasks read/write shared data
                                                         ▼
 ┌──────────────────────────────────────────────────────────────────────────────────────┐
 │ DATA PLANE  (NOT dagron — your storage; tasks pass data through it)                    │
 │   object store (S3 / GCS)  ·  warehouse (BigQuery / Postgres)  ·  shared volume         │
 └──────────────────────────────────────────────────────────────────────────────────────┘
```

- **Control plane** — stateless scheduler replica(s) + Postgres (the source of
  truth) + the dagron-api/UI. Schedulers claim ready tasks via
  `FOR UPDATE SKIP LOCKED`, so you scale them horizontally (see [scaling and HA](https://dagron.dev/docs/scaling.html)).
- **Execution plane** — the pluggable `Executor`. The scheduler calls
  `Executor.execute(ctx)`; the backend spins the task's container/pod, waits under
  a timeout, captures logs + exit code, and tears it down.
- **Data plane** — **yours, not dagron's.** Tasks are isolated containers, so ETL
  steps exchange data through an external store (S3, a warehouse, a shared
  volume), not through dagron. dagron stores only run/task *metadata + logs*.

## 2. What the scheduler passes to a task (`ExecContext`)

```text
command       argv to run                     e.g. ["python", "etl.py", "--date", "2026-06-16"]
docker_image  per-task image (else DOCKER_IMAGE)   e.g. "myrepo/etl:1.4"  (docker/k8s only)
env           env vars                        S3_BUCKET, RUN_DATE, secrets via the platform
timeout_secs  hard per-task cap
resources     CPU/mem requests+limits         (KubeExecutor)
service_account  IRSA role for cloud creds    (KubeExecutor)
```

A leaf task is `command` + `docker_image`; chains reference other workflows
(`workflow_ref`). The graph is built from `depends_on`.

## 3. ETL run lifecycle (one DAG)

```text
submit DAG ─► create_run: insert workflow_runs + task_runs (status=pending,
              remaining_deps seeded from depends_on)
   │
   ▼  reconcile loop, repeatedly:
   ├─ tasks with remaining_deps == 0  → status=ready
   ├─ a worker claims a ready task (SKIP LOCKED), leases it
   ├─ Executor runs it in its container/pod:
   │     extract → write rows to s3://bucket/run=<id>/raw/
   ├─ on success: status=succeeded, decrement dependents' remaining_deps
   │     (transform becomes ready → reads s3 raw/, writes s3 curated/)
   ├─ on failure: retries (max_attempts, backoff); then status=failed and the
   │     downstream subtree is skipped
   └─ run finishes when every task is terminal → workflow_runs.status set
   live task transitions → Postgres LISTEN/NOTIFY → dagron-api SSE → UI graph
```

Retries, skip-on-failure, and live status are the scheduler's job; moving the
actual bytes (raw → curated → warehouse) is the tasks' job via the data plane.

## 4. How a developer builds an ETL workflow

1. **Package the step** as a container image with its deps (Python + pandas, dbt,
   etc.). Bake deps in for speed; `pip install` at runtime works but is slower.
2. **Write the DAG** — one task per step, `command` = how to run it,
   `docker_image` = the image, `depends_on` = order, `env` = inputs (e.g.
   `S3_BUCKET`, run date).
3. **Pass data through the data plane** — each task reads its inputs from / writes
   its outputs to S3 / a warehouse keyed by the run, so the next task can pick up.
4. **Submit / schedule** — `POST /api/runs`, a saved workflow + cron, or a queue
   producer. Watch the live graph + logs in the UI; rerun-from-failure or re-run
   fresh from the run page.

Example (the validated demo, abbreviated):

```yaml
name: python-etl-demo
tasks:
  - { name: extract,   docker_image: "python:3.12-slim", command: ["python","-c","..."] }
  - { name: transform, docker_image: "python:3.12-slim", depends_on: [extract],  command: ["python","-c","..."] }
  - { name: load,      docker_image: "python:3.12-slim", depends_on: [transform], command: ["python","-c","..."] }
  - { name: deps-check, docker_image: "python:3.12-slim", depends_on: [extract], command: ["sh","-c","pip install requests && python -c 'import requests'"] }
```

### Run it locally (podman)

The base stack uses `EXECUTOR=local`; layer the docker-executor override to run
tasks as containers:

```bash
podman pull docker.io/library/python:3.12-slim
podman compose -f compose.yaml -f compose.docker-executor.yaml up -d engine
# then submit scripts/etl_demo.yaml via POST /api/runs (or the Submit page)
```

## 5. Executor choice by environment

| Executor | Where tasks run | Use for |
|---|---|---|
| `local` | subprocess on the scheduler host | dev / trivial commands (no deps isolation) |
| `docker` | one container per task (Docker/podman socket) | local dev with real per-task images; the model used in this validation |
| `kubernetes` | one Pod per task (image + resources + IRSA) | production / huge fan-out — scales on the cluster + autoscaler |

Switching backends changes **nothing** in the DAG or the reconcile loop — the
`Executor` trait is the only seam. See [scaling and HA](https://dagron.dev/docs/scaling.html) for
sizing (the scheduler itself is ~2–4 MiB/task-idle; capacity is Postgres +
executor + your data store, not dagron).

### Executor vs. operator (two different axes)

These are independent — don't conflate them:

| | What it controls | How |
|---|---|---|
| **Executor** | *Where a task runs* | `EXECUTOR=local\|docker\|kubernetes` (a runtime env knob) |
| **Operator** (`dagron-operator`) | *How workflows are defined/ingested* | deploy the operator + `Workflow`/`CronWorkflow` CRDs → it reconciles them into Postgres (GitOps, Git→cluster) |

You can run `EXECUTOR=kubernetes` with or without the operator, and use the
operator with any executor. The operator is an **ingestion** path (a
`WorkflowSource`), not an execution backend.

### The engine is ractor — same for every executor

The engine's concurrency is a **ractor** actor system, independent of the
executor choice:

```text
reconcile loop ──► WorkerPool (N ractor WorkerActors)
                      │  each worker: claim task → executor.execute(ctx)
                      ▼
        LocalExecutor / DockerExecutor / KubeExecutor   ← only this differs
```

`local`, `docker`, and `kubernetes` all dispatch through the **same** worker
pool (`src/worker.rs`); only the `Executor` behind `.execute()` changes. Ingestion
is a ractor actor too. `WORKER_COUNT` sets per-replica task concurrency.

### Kubernetes pattern

Same DAG; the differences are deployment-side:

- Build the engine with `--features kubernetes`; set `EXECUTOR=kubernetes`,
  `K8S_IMAGE` (default image), `K8S_NAMESPACE`. The pod's RBAC must allow creating
  Pods (`Client::try_default` uses the in-cluster service account).
- Each task → one **Pod** (`restartPolicy: Never`): `docker_image` is the pod
  image; the k8s-only `resources` (requests/limits) and `service_account` (IRSA)
  knobs apply. Poll phase → capture logs → delete pod.
- Define workflows as CRDs reconciled by the operator (GitOps):

```yaml
apiVersion: dagron.io/v1alpha1
kind: Workflow
metadata: { name: nightly-etl, namespace: data-platform }
spec:
  tasks:
    - name: extract
      docker_image: myrepo/etl:1.4
      command: ["python", "extract.py"]
      env: [{ name: RUN_DATE, value: "2026-06-16" }]
      service_account: dagron-etl        # IRSA → S3 creds
      resources: { requests: { cpu: "500m", memory: "1Gi" }, limits: { memory: "2Gi" } }
    - name: transform
      docker_image: myrepo/etl:1.4
      depends_on: [extract]
      command: ["python", "transform.py"]
```

### Sizing — small compute that fits

The scheduler is featherweight; size for the *task substrate*, not the engine:

| Executor | Where tasks run | Size the engine box for | Suitable small compute |
|---|---|---|---|
| `local` | in-process on the engine host | the **tasks'** CPU/mem × `WORKER_COUNT` | only light, dep-free commands |
| `docker` | containers on the Docker/podman host | scheduling only (engine ~MiB) | scheduler: t4g.small (2 vCPU/2 GB); host sized for task containers |
| `kubernetes` | Pods on cluster nodes (autoscaled) | scheduling only | scheduler: t4g.small/medium; task compute = node pool |

Rule of thumb: a scheduler replica is a few MiB + its Postgres connections; the
bottleneck is **Postgres + executor capacity**, not the engine. Tune
`WORKER_COUNT` (concurrency) and `MAX_INFLIGHT_RUNS` (admission) to the box.

## 6. Notes / boundaries

- dagron does **not** build images and does **not** move your data — it
  orchestrates and records. Build images in CI; pass data via S3/warehouse.
- Secrets/cloud creds reach tasks via the platform (`env`, k8s Secrets, IRSA via
  `service_account`), not via dagron config.
- The local-dev `docker` executor here talks to the **podman** Docker-compat
  socket (DooD); production uses `kubernetes`.
