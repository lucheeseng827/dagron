# dagron Kubernetes action step (`mancube/dagron-step-kube`)

**One operation of a dagron action on Kubernetes: read the target, plan a change, apply that exact plan, verify it, or roll it back.** An action restarts, scales or rolls back a workload, or cordons and drains a node.

- **Image:** `mancube/dagron-step-kube` — a Rust binary on **distroless/cc** (no shell, no package manager), runs as **nonroot** (uid 65532).
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** one operation, then exits · **no ports** · reaches the Kubernetes API server and dagron-api, nothing else
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron (`crates/dagron-step-kube`) · Apache-2.0 · from 0.13.0

## Where it fits

dagron compiles an action workflow (`action:`) into tasks that run this image, each as its action class's own ServiceAccount. The diagram shows the images around it; this step runs, like the others, inside a task's pod.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## You do not run it by hand

dagron names this image itself, at its own release's minor version. For a private registry, mirror it and set `DAGRON_STEP_KUBE_IMAGE` to the same repository on both `dagron-api` and the engine.

Actions are **off by default** and need Postgres and the Kubernetes executor. To use them:

- set `DAGRON_ACTIONS_PROPOSE=on` and `DAGRON_ACTIONS_PROPOSERS` on `dagron-api`;
- in the Helm chart, turn on `actions.rbac`, which makes a ServiceAccount and Role for each class you list. Restart, rollback and drain also need `actions.admissionPolicy.enabled` (Kubernetes 1.30+);
- give the tasks a network allowlist that reaches the API server and dagron-api only.

The [step's README](https://github.com/lucheeseng827/dagron/blob/main/crates/dagron-step-kube/README.md) has every operation, exit code and permission, and the [workflow guide](https://github.com/lucheeseng827/dagron/blob/main/docs/WORKFLOW_UI_GUIDE.md) has the `action:` block.

## What it holds itself to

- A plan is a server-side dry run. An apply is refused if the plan's sha256 is not the one decided on, or if the target moved since.
- Every write is recorded before it is sent.
- A rollback restores only over the state its own apply left. It overwrites nothing else.

## Tags

| Tag | What |
|---|---|
| `latest` | newest release |
| `0.13` | floating minor — newest `0.13.x` |

Keep it on the same minor version as your engine.

> Tags exist from **0.13.0**.
