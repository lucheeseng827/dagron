# Connectors: SaaS sources through existing connector images

`step: connector` reads a SaaS product (HubSpot, Salesforce, GitHub, …) by
running a connector someone else maintains, in its own image, unchanged:
today an **Airbyte source**, as Airbyte publishes it. This page says what that
means in dagron, what works and what does not yet, the licences involved, the
other ways to read such a source, and what to revisit. To move an existing
pipeline (an Airbyte connection, an Airflow DAG, a Meltano project, a Fivetran
connection), see the worked examples in
[`examples/etl/declarative/migrate`](../examples/etl/declarative/migrate/README.md).

## What dagron runs

Not the Airbyte platform: no Airbyte server, UI, scheduler or destination
connector. dagron runs a **source connector image** (`airbyte/source-stripe:7.1.0`)
as an ordinary task, and installs into it its own small static binary,
`dagron-step-connector`, which speaks Airbyte's protocol to the connector (one
JSON message a line on its stdout) and lands each stream as JSON lines in the
lake. The next task (`csv-clean`) cleans them.

```yaml
- name: extract
  step: connector
  docker_image: airbyte/source-stripe:7.1.0
  env:
    - { name: STRIPE_SECRET_KEY, value_from: { secret: STRIPE_SECRET_KEY } }
  with:
    config: { account_id: acct_1234, client_secret: { from_env: STRIPE_SECRET_KEY }, start_date: "2024-01-01T00:00:00Z" }
    streams: [charges, customers]
    output: "s3://lake/raw/stripe/ds={{ ds }}/"
```

### Where it is wired in

Only two places know Airbyte's protocol (the contract and the adapter); the
rest is plumbing that does not care which protocol is spoken, which is what
makes a second one cheap.

| Layer | Where | What it does |
|---|---|---|
| Contract | `crates/dagron-extract/src/connector.rs` | the spec's keys (`config`, `streams`, `output`, `protocol`, `command`, `max_bytes`); `PROTOCOLS = ["airbyte"]`; checks on save: a credential written out (by key name), a `from_env` variable the connector runs by (`PATH`, …); reading the connector's own `airbyte_secret` fields |
| Step catalog | `crates/dagron-core/src/steps.rs` | `connector` runs in the task's image: `into_leaf` requires `docker_image`, sets the command to `/dagron/bin/dagron-step-connector` and asks for the `connector` tool |
| Tools | `crates/dagron-core/src/workspace.rs` | `TOOLS = [node, connector]`; `STEP_PROGRAMS = [dagron-step-connector]` |
| Installer | `crates/dagron-ci-exec` | `install DIR --with connector`; its image builds the adapter static (musl), so it runs in any Linux image |
| Executors | `crates/dagron-executor` | an init container from `DAGRON_CI_EXEC_IMAGE` installs it at `/dagron/bin`, read-only in the task; on Docker the adapter runs as the container's entrypoint; a task asking for it with nothing to install it is refused, and so is one on the local executor |
| Adapter | `crates/dagron-step-connector` | `spec` → `check` → `discover` → `read`; credentials filled from the environment into a private config file, masked in logs, withheld from the connector's environment; stray prints counted, not logged; streams landed whole |

A run: the init container installs the adapter; the task's container starts
from the connector's image with the adapter as its program; the adapter fills
the config, asks `spec` (refusing a secret written out), `check` (the config,
as the connector takes it), `discover` (the streams asked for must exist), then
`read`, landing each `RECORD`'s data in `<output><stream>.ndjson`, and
publishes the streams once the read ends well.

## Choosing how to read a source

`connector` is for the long tail. Prefer the step made for the source's kind:

| Source | Step | Why |
|---|---|---|
| A SQL database or warehouse | `sql-export` | streams a query's rows to JSON lines or Parquet; no connector image |
| A plain REST API (token auth, page, cursor or `Link` pagination) | `http-extract` | a few lines of YAML, retries and a page cap; less to run and to trust |
| Files on SFTP, FTPS or HTTPS | `file-fetch` | host keys and certificates pinned, wildcards |
| SaaS with OAuth, complex pagination, many endpoints | `connector` | someone else maintains the connector |

## Compatibility

**Runs:** an Airbyte source image whose `AIRBYTE_ENTRYPOINT` is its connector,
or any image given `command:`; on the Docker or Kubernetes executor with
`DAGRON_CI_EXEC_IMAGE` set; Linux, on an architecture the connector image is
published for (the adapter is built for each one the `dagron-ci-exec` image is).
The images the examples use all set it to an absolute command
(`python /airbyte/integration_code/main.py`, or `/entrypoint.sh`) and are
published for amd64 and arm64 (read from the registry, November 2026:
`source-stripe:7.1.0`, `source-hubspot:6.14.3`, `source-github:2.8.7`,
`source-salesforce:2.11.2`, `source-faker:7.2.4`).

The connector runs in the task's workspace (`/workspace`), not its image's
`WORKDIR`. A low-code (manifest-only) connector still finds its manifest
there: `source-stripe:7.1.0` answered `spec` and `discover` (47 streams) from
`/workspace`, and, run by the adapter as dagron runs it, went on to `read`
with nothing landed when the API refused it and its credential masked
throughout (by hand, once). `source-faker:7.2.4` is run end to end in CI
(`.github/workflows/dagron-connector-airbyte.yml`, driving
`scripts/connector-real-image.sh`): the static adapter as the container's
entrypoint, under the image's own user, as dagron runs it. A first run lands
its users and products and saves the state (the Python CDK's own per-stream
state); the next reads on from it and lands nothing new; a re-run into the
first day is refused; a config faker's spec refuses fails at `check`.

**The protocol, message by message:**

| Airbyte | dagron's adapter |
|---|---|
| `spec` | asked first: its `airbyte_secret` fields must be `{ from_env: VAR }` |
| `check` | asked after `spec`: a `FAILED` status fails the run (exit 1) with the connector's reason, masked, before `discover` |
| `discover` | asked: each stream named must be in the catalog |
| `read`, `full_refresh` | where the stream offers it |
| `read`, `incremental` | with `state:`, each stream that offers it and has a cursor (its default, or the source's own), from the state the file holds (appended to, under each run's own output); without, only where full refresh is not offered, from no state (everything since the config's start date) |
| `RECORD` | its `data`, as written (numbers and key order kept), a line in `<stream>.ndjson`; data that is not an object fails the run |
| `LOG`, stderr | passed on, credentials masked (one under 4 characters, or a line of one under 8, where it stands as a whole token) |
| a line that is no message (a stray print) | counted and the count said, not passed on: it may hold a record's data. `log_stray: true` passes them on (masked, 4 KiB each), for debugging. One that starts as JSON but is not (a message cut short) fails the run |
| `TRACE` error | fails the run with the connector's message |
| `STATE` | with `state:`, the last of each stream's (or the global one) is written to the file, over what it held, with the outputs its runs landed, once every stream has landed: a failed run leaves it as it was, and a run into any of those outputs is refused (it would replace those rows with fewer). Without, ignored |
| `CONTROL` (a connector's updated config, such as a rotated refresh token) | ignored: a connector whose refresh tokens are single-use loses the new one |
| `TRACE` estimate, stream status | ignored |

**Not there:** Airbyte destinations (dagron lands files itself and leaves the
warehouse to a task of yours); the platform's OAuth apps (a connector option
such as Salesforce's `auth_type: Client` signs in through Airbyte's own app;
use your own app's credentials instead); the Connector Builder UI (its
connectors run once published as images).

**Landing:** each stream is whole, and none is published until the read has
ended well; then they are published one after another. A commit that fails
partway leaves those before it published (the failure names them), and on an
object store the failed one's own outcome is not known (its answer may be
what was lost): check the outputs before a retry, which publishes them all
again.

**Limits, by design:** a message (one stdout line) is at most 64 MiB, the
streams together `max_bytes` (10 GiB by default); the connector's stdout and
stderr are read for 5 s at most after it exits. A stream the connector has in
more than one namespace is refused by name (choosing by namespace is not built
yet); a record of another namespace than its stream's is not taken for it.

## Licences

Airbyte's connectors are licensed one by one, in each connector's
`metadata.yaml` in [airbytehq/airbyte](https://github.com/airbytehq/airbyte).
Every connector the examples use, and the popular ones checked beside them,
are **ELv2** (Elastic License 2.0) as of November 2026: `source-stripe`, HubSpot,
GitHub, Salesforce, Postgres, Google Sheets, Zendesk Support, Shopify, Faker.

ELv2 lets you run the connector yourself; it does not let you provide the
software to others as a hosted or managed service. A team running its own
connectors on its own dagron is the first case. Offering connector runs to
customers in a hosted dagron (a service running a customer's connector on
its infrastructure) may be the second: get a legal review before offering it.
This page is not legal advice.

## The other options

| Option | How it fits | For | Against |
|---|---|---|---|
| **Airbyte sources** (built) | `step: connector` | one published image per connector, unchanged; `spec` marks secrets, so plain-text credentials are refused; structured errors; hundreds of sources | images are large (Python or JVM); ELv2 |
| **Singer taps** (to revisit) | the same step, `protocol: singer` (reserved; refused today as "not built yet") | many taps (Meltano Hub lists them); light; the protocol behind Stitch | no standard images (one to build per tap); no secret marking, so only key names to go by; quality varies |
| **dlt, PyAirbyte, CloudQuery, Meltano** | an ordinary task: your image, its command, writing to the lake, then `csv-clean` | flexible; libraries with their own source catalogs | dagron's credential checks, masking and landing (each stream whole, none until the read ends well) are then the task's own |
| **Fivetran, Stitch, Hevo, …** | outside dagron; at most a task that starts a sync through their API and waits | no upkeep | paid; the data goes to their destination, not through the lake; the credentials live with them |

## What to revisit

What the connector step does not do yet, with what would make each worth
doing. In order of how much it would change for a team using it:

| # | Item | Why | Do it when | Shape |
|---|---|---|---|---|
| C1 | ~~**Incremental state**~~ **built** | each run read everything from `start_date`, so a large source was read whole each time | done | `state:` names a file in the lake; the final `STATE` per stream is kept there and passed as `--state` to the next `read` |
| C2 | **`CONTROL` config updates** | a connector whose OAuth refresh tokens are single-use writes the new one in a `CONTROL` message; ignoring it breaks the next run | the first such source a team needs | write the updated secret back to dagron's secret store, or refuse such connectors up front with a clear message |
| C3 | ~~**`check` before `discover`**~~ **built** | a bad credential is clearer from `check` than from a failed `discover` | done | `check` is asked after `spec`; a `FAILED` status fails the run with the connector's reason (exit 1: it can be the network as well as the credential) |
| C4 | **Singer** | some sources exist only as taps | a team needs a tap with no Airbyte counterpart, often enough that the ordinary-task route hurts | `protocol: singer`: `--about`, `--discover`, `--config`, `--catalog`; `SCHEMA`, `RECORD`, `STATE`; the adapter's process, masking and landing reused |
| C5 | **An environment allowlist** | the connector gets the task's variables but dagron's own, the lake's and its credentials' | operators want a tighter default for code from elsewhere | `with.env_passthrough: [...]`, keeping the image's own variables (which the adapter cannot tell from the task's) by reading the image's config |
| C6 | **A vetted image list** | which images and versions a team trusts | more than a handful of connectors in use | a list of `airbyte/source-…@sha256:…` digests, checked on save |
| C7 | ~~**A real image in CI**~~ **built** | the faker and `source-stripe` images were checked by hand, once | done | `dagron-connector-airbyte.yml` runs the adapter in `airbyte/source-faker` (weekly when its paths change, and on demand); the engine and the init container are still the executor tests' and the rig's |
| C8 | **Licence review for hosted dagron** | ELv2 (above) | before offering connector runs as a service | legal review; a per-image licence check if needed |

## Moving an existing pipeline

The worked examples, the concepts side by side (Airbyte, Airflow, Meltano,
Fivetran and dagron), and a step-by-step move with a staging run to compare
against: [`examples/etl/declarative/migrate`](../examples/etl/declarative/migrate/README.md).
