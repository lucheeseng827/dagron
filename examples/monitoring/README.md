# Monitoring dagron with Prometheus + Grafana

A ready-to-run monitoring stack: **Prometheus** scrapes the dagron engine's
built-in metrics, and dagron-ci's, and **Grafana** renders nine bundled
dashboards.

Every metric, what it means, how to query it and what to alert on is in the
[metrics guide](../../docs/METRICS.md).

![dagron — overview Grafana dashboard](grafana-dashboard.png)

## Dashboards

| Dashboard | The question it answers |
| --- | --- |
| dagron — overview | Is anything obviously wrong? |
| dagron — workflows by namespace | Which namespace and environment is running what? |
| dagron — workflow statistics | How is each workflow doing? |
| dagron — run time | How long do runs take, and is it drifting? |
| dagron — workflow jobs | Which tasks are running, waiting or failing, and why? |
| dagron — dead letter queue | What could not become a run? |
| dagron — instance metrics | Is each engine process healthy as a process? |
| dagron — health and latency | Is dagron itself up and fast? |
| dagron — CI | Is dagron-ci taking webhooks, running what they ask for and telling the forge? |

Screenshots of each are in the [metrics guide](../../docs/METRICS.md#dashboards).
They are tested on Grafana 13.2.3, use only built-in panels, and need no plugins.

The overview, pictured above, uses the engine's `scheduler_*` metrics:

- **Throughput** — runs created/s, tasks dispatched/succeeded/failed/retried per second.
- **State** — runs and tasks by status (`scheduler_runs`, `scheduler_tasks`), queue depth, dead-letters parked.
- **Latency** — task duration and reconcile-tick p50/p95/p99 (from the histograms).
- **Backlog** — ready tasks per runner class and the oldest ready-task age.
- **Saturation** — DB connection pool (open / in-use / max) and uptime.

## Prerequisites

The engine must expose `/metrics`, which needs:

1. an **`ops` build** (the root `compose.yaml` engine uses `FEATURES=postgres,ops` — already fine), and
2. `API_ADDR` set (the root stack sets `API_ADDR=0.0.0.0:8787`).

`GET /metrics` is unauthenticated on the engine's management API (`text/plain; version=0.0.4`); the `dagron-api` gateway only serves JSON at `/api/metrics`, so Prometheus points at the **engine**, not the gateway.

## Run it

From the repository root:

```console
# 1. bring up the dagron stack (creates the dagron-ui_default network)
docker compose up -d            # or: podman compose up -d

# 2. bring up monitoring (joins that network, scrapes engine:8787)
docker compose -f examples/monitoring/compose.yaml up -d
```

- **Grafana** → <http://localhost:3001> — the dashboards are auto-provisioned
  into the *dagron* folder. Anonymous viewing is on; admin is
  `admin` / `admin` (override with `GRAFANA_USER` / `GRAFANA_PASSWORD`).
- **Prometheus** → <http://localhost:9090> — check
  *Status → Targets* shows `dagron-engine` **UP**.

Generate some traffic (see the [how-to guide](../../docs/HOWTO.md)) and the
panels fill in within a scrape interval (15s).

## dagron-ci

The CI dashboard reads dagron-ci's own `GET /metrics` (on its `CI_LISTEN`
port, 8090, unauthenticated like the engine's), the `dagron-ci` job in
[`prometheus/prometheus.yml`](prometheus/prometheus.yml), beside the engine's
series for the runs and jobs it starts. In `compose.ci.yaml`, dagron-ci is
`pod:8090`, and the engine keeps its API on the pod's loopback, where no
Prometheus reaches it. [`compose.ci-engine.yaml`](compose.ci-engine.yaml) is
an overlay that puts the pod on a network of its own, `dagron-ci-metrics`,
and binds the engine's API there alone (`pod:8787`, the `dagron-ci-engine`
job), beside dagron-ci's `pod:8090`. It publishes nothing more to the host,
and the stack's own network does not reach the engine's API. Join only this
stack to that network: the engine's API takes no credential. Start that stack
with it, and this one on its network:

```sh
# in the module directory
docker compose -f compose.ci.yaml -f examples/monitoring/compose.ci-engine.yaml up -d
DAGRON_NETWORK=dagron-ci-metrics \
  docker compose -f examples/monitoring/compose.yaml up -d
```

The network is `172.31.250.0/24`, with the pod at `172.31.250.10`. Where that
subnet is taken on the host, set `DAGRON_METRICS_SUBNET` and
`DAGRON_METRICS_ADDR` (an address inside it) for the first command.

Prometheus finds each target by its
name in DNS, so the stack this one is not on has no targets, rather than
targets that are down: *Engines up* and the `Job` filter count the engines
that are there. Each target's `instance` is its address, one for each
replica, and its `target` label the name it was found by. Under the Helm
chart, point the job at the `<release>-ci` Service.

## Pointing at an engine elsewhere

Edit [`prometheus/prometheus.yml`](prometheus/prometheus.yml): the `names` and `port` of a job, or a `static_configs` target in its place:

- Engine on the host (not in the compose network): `host.docker.internal:8787`
  and drop the `dagron` external network from `compose.yaml`.
- Engine in Kubernetes: scrape its Pod/Service `:<API_ADDR port>/metrics`
  (a `ServiceMonitor`/`PodMonitor` if you run the Prometheus Operator).

## Files

| File | Purpose |
| --- | --- |
| `compose.yaml` | Prometheus + Grafana, wired to the dagron network |
| `prometheus/prometheus.yml` | scrape config (engine `:8787/metrics`, dagron-ci `:8090/metrics`) |
| `compose.ci-engine.yaml` | overlay for `compose.ci.yaml`: its engine's `/metrics` on that stack's network |
| `grafana/provisioning/` | datasource + dashboard auto-provisioning |
| `grafana/dashboards/*.json` | the dashboard models |
| `grafana/generate-dashboards.mjs` | writes every dashboard except the overview; edit it and re-run `node generate-dashboards.mjs` rather than editing that JSON |

The scrape config sets a `namespace` label on the engine target. A Kubernetes
`ServiceMonitor` sets the same label to the pod's namespace; the dashboards
group and filter by it.

> The dashboards use only metrics this build emits. Feature-on builds also expose
> `scheduler_catchup_runs_total`, `scheduler_auto_reruns_total`,
> `scheduler_overdue_schedules`, `scheduler_schedule_lag_seconds`, and
> `scheduler_incomplete_runs`; the workflow statistics dashboard has a collapsed
> row for them.
