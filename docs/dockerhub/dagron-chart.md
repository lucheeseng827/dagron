# dagron Helm chart (`oci://registry-1.docker.io/mancube/dagron`)

**One-command deploy of the dagron stack to Kubernetes — engine + API + console + a throwaway in-cluster Postgres.**

A Helm chart published as an **OCI artifact**. It wires the dagron images together (`dagron-engine`, `dagron-api` — which serves the console — and optionally `dagron-gitops` and `dagron-ci`, all `linux/amd64` + `linux/arm64`) plus an optional test Postgres, with ingress and secrets. Runs on kind / k3d / k3s / EKS.

- **Artifact:** `oci://registry-1.docker.io/mancube/dagron`
- **Deploys:** engine · dagron-api · frontend · (optional) Postgres
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron · Apache-2.0

## Where it fits

The chart installs this picture: `dagron-api`, `dagron-engine` and, for a trial, the Postgres between them.

![Operators in a browser and scripts or CI reach dagron-api, which serves the console and REST API; dagron-engine parses and schedules the DAG and runs each task as a local subprocess, Docker container or Kubernetes pod; the two images never call each other and share state through one Postgres.](https://mancube.net/assets/dockerhub/dagron.svg)

## Versions

| Version | Notes |
|---|---|
| `0.13.0` | pulls the `0.13.0` images |

## Install

```bash
helm install dagron oci://registry-1.docker.io/mancube/dagron --version 0.13.0 \
  -n dagron --create-namespace \
  --set ingress.enabled=true --set-string ingress.host='dagron.your-host.example.com' \
  --set ingress.tls.enabled=true --set-string ingress.tls.secretName='dagron-tls' \
  --set-string dagronApi.jwtSecret='replace-with-a-32+char-signing-key' \
  --set-string dagronApi.admin.password='replace-with-a-strong-password'
```

Inspect first:

```bash
helm show values oci://registry-1.docker.io/mancube/dagron --version 0.13.0
helm template dagron oci://registry-1.docker.io/mancube/dagron --version 0.13.0   # render without installing
```

## Common values

| Value | Meaning |
|---|---|
| `engine.image` / `dagronApi.image` | image refs (default the matching `0.13.0` tags). `frontend.image` is pinned to `0.8.1` and off by default — the console ships in `dagron-api`. |
| `dagronApi.jwtSecret` | **required** — session-cookie signing key (≥32 chars). |
| `dagronApi.admin.{email,password,name}` | bootstrap admin user. |
| `ingress.*` | host + TLS for the console. |
| `ci.enabled` | `true` deploys `dagron-ci`, the CI service (from 0.11.0), as a container in the engine's pod. Its secrets come from Secrets you name under `ci`. |
| `ci.placement` | `engine` (the default): in the engine's pod, where a private repository's checkout is given its credential. `deployment`: a Deployment of its own, for public repositories. |
| `postgres.enabled` | `true` deploys a **throwaway** in-cluster Postgres (testing only). |
| `externalDatabaseUrl` | set `postgres.enabled=false` and point at a managed DB for anything real. |

> **Production:** disable the in-cluster Postgres and use a managed database; set a strong `jwtSecret` and admin password; enable ingress TLS.
>
> The GitOps **operator** is a separate, optional component and is **not** part of this chart.
