# Moving an existing extract to dagron's connector step

Four worked examples of a SaaS extract moved to dagron, each from a tool teams
already run. Each workflow keeps the source, the streams and the lake layout
it had, and swaps the platform around them for two dagron steps: `connector`
(the same Airbyte connector image, run as a task) and `csv-clean` (the
normalization, dbt model or pandas function, as a recipe).

| Example | Moves from | Source | Shows |
|---|---|---|---|
| [`from_airbyte_stripe.yaml`](from_airbyte_stripe.yaml) | an Airbyte connection (OSS or Cloud) | `source-stripe` | the connection's settings field by field; two cleans |
| [`from_airflow_hubspot.yaml`](from_airflow_hubspot.yaml) | an Airflow DAG: an Airbyte sync, then PythonOperators | HubSpot | `default_args`, `>>`, schedules and backfills; an auth choice (`oneOf`) in the config |
| [`from_meltano_github.yaml`](from_meltano_github.yaml) | a Meltano project (Singer tap and target) | GitHub | moving from a tap to the Airbyte source for the same API |
| [`from_fivetran_salesforce.yaml`](from_fivetran_salesforce.yaml) | a managed Fivetran connection | Salesforce | your own OAuth app in place of the vendor's; loading a warehouse from the lake |

Each needs a real account (and the dagron secrets its header names). To try
the step with none, run [`../extract/saas_faker.yaml`](../extract/saas_faker.yaml),
which reads Airbyte's faker source. All need the Docker or Kubernetes executor
with `DAGRON_CI_EXEC_IMAGE` set. Every example's clean recipes were run on
records shaped as each connector writes them, and `cargo test -p dagron-core`
expands every workflow here and checks it.

What dagron's connector step runs, what it does not do yet, and the licences
of the images: [docs/CONNECTORS.md](../../../../docs/CONNECTORS.md).

## The concepts, side by side

| What you have | Airbyte | Airflow | Meltano (Singer) | Fivetran | dagron |
|---|---|---|---|---|---|
| The source | source connector + version | the Airbyte connection it triggers | extractor (a tap) | connector | `step: connector`, `docker_image: airbyte/source-…:VERSION` |
| Its settings | source config | (in Airbyte) | `config:` in meltano.yml | the setup form | `with.config`, keys as the connector's `spec` names them |
| A credential | a secret field | a Connection or Variable | `.env` | the setup form | a dagron secret, given in `env:`, written `{ from_env: VAR }` |
| What to read | selected streams | (in Airbyte) | `select:` | selected tables | `with.streams` |
| Where it goes | destination | (in Airbyte) | loader (a target) | destination | `with.output`: a lake prefix, one `<stream>.ndjson` each |
| Shaping it | normalization, dbt | PythonOperator, dbt | a mapper, dbt | transformations, dbt | a `csv-clean` task per stream (or your dbt, after) |
| Only new rows | incremental sync, state | (in Airbyte) | STATE | incremental, history mode | `with.state`: a file in the lake the connector's state is kept in (see below) |
| When | schedule | `schedule=` | `schedules:` | sync frequency | a dagron schedule (cron, seconds first); each run passes `ds` |
| Retries | per sync | `retries`, `retry_delay` | (your scheduler) | automatic | `max_attempts` (attempts, not retries), `retry_delay_secs` |
| A past day | reset, re-sync | backfill, `catchup` | `--full-refresh` | re-sync | a run with another `ds`; with `state:`, a run reads on from the state, not that day (see below) |

## Moving one

1. **Pin the image the old one ran.** The connector's version in Airbyte (or
   the newest, for a tap or a managed connector) becomes `docker_image`. Its
   licence is in the connector's `metadata.yaml` in Airbyte's repository.
2. **Read its spec, write its config.** The spec names every key and marks
   the secrets:

   ```bash
   docker run --rm airbyte/source-stripe:7.1.0 spec
   ```

   Copy the old source settings into `with.config`. Every field the spec marks
   `airbyte_secret` is a dagron secret, written `{ from_env: VAR }`. When the
   workflow is saved, dagron refuses one written out under a key whose name
   says it is a credential (`client_secret`, `api_key`, `password`, …), and
   `PATH`, `HOME` and the like as `VAR`; one written out under any other key
   the spec marks `airbyte_secret` is refused when the task runs, from the
   connector's own `spec`, before it is asked anything else.
3. **Name the streams** the old connection selected. A misspelt one fails the
   run with the list the connector has.
4. **Point `output` at a staging prefix first** (`…/raw-staging/stripe/ds=…/`),
   save it and run it once (from `examples/etl/declarative`: `./etl.sh save
   migrate/FILE.yaml`, then `./etl.sh run NAME`; or the console), and compare
   with what the old pipeline landed for the same day: row counts per stream,
   the keys, a few records. Each line is a record's data as the connector
   wrote it; an Airbyte destination writing JSON lines puts it under
   `_airbyte_data` beside its own metadata columns, unless set to flatten it,
   so a query that read those raw files reads one level up.
5. **Port the shaping** to a `csv-clean` recipe (`dagron-step-csv init`
   drafts one from a sample, `preview` shows it), or keep your dbt models and
   point them at the lake.
6. **Schedule it** (`./etl.sh schedule NAME "0 0 2 * * *"`), let it run beside
   the old one for a few days, then turn the old one off.

## Incremental syncs

Two ways, as the old pipeline did:

- **A snapshot each run** (the examples as written): each run reads from the
  config's start date, taken from `since`, kept apart from `ds`, which only
  names the day's prefix. Each day's prefix is the full table; a re-run of a
  day reads it again, the same. For a source small enough to read daily.
- **Only the new rows** (an Airbyte connection's incremental sync, Meltano's
  STATE): add `state:`, a file in the lake the connector's state is kept in.
  The first run reads from `since`; each after, from where the last ended,
  each stream that can be read incrementally. Each day's prefix then holds
  such a stream's rows new since the run before, and its table is all the
  prefixes together (deduplicated on its key downstream, as Airbyte's
  append-dedup mode does). A stream that can only be read whole (full
  refresh) is still a snapshot each day: its table is the latest prefix.

  ```yaml
      with:
        config: { …, start_date: "{{ since }}T00:00:00Z" }
        streams: [charges, customers, invoices]
        output: "{{ lake }}/raw/stripe/ds={{ ds }}/"
        state: "{{ lake }}/state/stripe.json"
  ```

  Moving from Airbyte, its state is not carried over (its format is the
  connector's, but Airbyte keeps it in its own database): set `since` to the
  day the old sync last ran, and the first run reads from there (or, if you
  can export the connector's state from Airbyte, put it at `state:` as it is
  to start from it). A run into a day a run with this state already landed
  (that day or any before) is refused: it would read on from the state and
  replace that day's rows with fewer. To read a window again, put back an
  earlier state (a versioned bucket keeps them) or remove it.

Where the connector takes an end date too (Salesforce's `end_date`), a run
can read one window: pass both as run parameters.

## A source with no Airbyte connector

The connector step speaks Airbyte's protocol only (Singer is on the list to
revisit). A tap with no Airbyte counterpart still runs as an ordinary dagron
task: your Meltano project's image, its own command, its loader writing to
the lake. dagron schedules, retries and logs it; the credential checks,
masking and landing of the connector step (each stream whole, none until the
read has ended well) are then the project's own.

```yaml
  - name: extract
    docker_image: registry.acme.dev/acme-meltano:2026.11   # your project, built FROM meltano/meltano
    command: [meltano, run, tap-zendesk, target-s3]
    env:
      - { name: TAP_ZENDESK_API_TOKEN, value_from: { secret: ZENDESK_API_TOKEN } }
```
