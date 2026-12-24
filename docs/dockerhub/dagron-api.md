# dagron API gateway (`mancube/dagron-api`)

**The auth + management API for dagron — username/password login to an HttpOnly JWT session, and the REST surface the console (and your scripts) call.**

`dagron-api` is the front of the stack: it **serves the operator console** at `/`, authenticates users, mints a signed session cookie, and serves the workflow/run/schedule management API under `/api` — one port, one origin, no proxy.

- **Image:** `mancube/dagron-api` — Rust binary on **distroless/cc** (glibc), runs as **nonroot**, no shell.
- **Arch:** `linux/amd64`, `linux/arm64`
- **Binary inside:** `/usr/local/bin/dagron-api` (entrypoint) · **Exposes:** `8080`
- **Datastore:** Postgres (`DATABASE_URL`, shared with the engine)
- **Built with, from 0.11.0:** S3, Google Cloud Storage and Azure Blob, for archived runs (`GC_ARCHIVE_URL`) and the artifact store (`DAGRON_ARTIFACT_URL`); and OTLP span export (`OTEL_EXPORTER_OTLP_ENDPOINT`). Tags through 0.10.x have none of these. An image built with them says so as it starts, on its `configuration resolved` line (`features=…`); one that prints no `features=` there is an earlier one.
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron · Apache-2.0

## Where it fits

This image is the front of the stack: browsers and scripts reach dagron through it, and it shares one Postgres with the engine.

![Operators in a browser and scripts or CI reach dagron-api, which serves the console and REST API; dagron-engine parses and schedules the DAG and runs each task as a local subprocess, Docker container or Kubernetes pod; the two images never call each other and share state through one Postgres.](https://mancube.net/assets/dockerhub/dagron.svg)

## Tags

| Tag | Notes |
|---|---|
| `latest` | newest release |
| `0.13.0` | pinned version (= current `latest`) |
| `0.13` | floating minor — newest `0.13.x` |

Pin in production: `mancube/dagron-api:0.13.0`.

## Run

```bash
docker run -p 8080:8080 \
  -e DATABASE_URL=postgres://dagron:dagron@postgres:5432/workflow \
  -e DAGRON_JWT_SECRET=replace-with-a-32+char-signing-key \
  -e DAGRON_ADMIN_EMAIL=admin@local \
  -e DAGRON_ADMIN_PASSWORD=replace-with-a-strong-password \
  mancube/dagron-api:0.13.0
```

## Configuration (env)

| Var | Meaning |
|---|---|
| `DATABASE_URL` | Postgres connection string (required; same DB as the engine). |
| `PORT` | listen port (default `8080`). |
| `DAGRON_JWT_SECRET` | **required** — HS256 signing key for session cookies (≥32 chars). |
| `DAGRON_ADMIN_EMAIL` / `DAGRON_ADMIN_PASSWORD` / `DAGRON_ADMIN_NAME` | bootstrap admin user, created on first start. |
| `DAGRON_COOKIE_SECURE` | `true` in production (HTTPS); `false` for local HTTP. |
| `RUST_LOG` | log level (`info`). |

> Set a strong `DAGRON_JWT_SECRET` and admin password before exposing this. Pair with `dagron-engine` + `dagron-frontend`, or deploy the whole stack via the Helm chart (`oci://registry-1.docker.io/mancube/dagron`).
