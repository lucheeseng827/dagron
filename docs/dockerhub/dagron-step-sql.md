# dagron SQL step (`mancube/dagron-step-sql`)

**A dagron task that runs one statement against an analytical store — with a result budget that refuses before anything is written, not after the rows are already in your task's output.**

- **Image:** `mancube/dagron-step-sql` — a Rust binary on **distroless/cc** (no shell, no package manager), runs as **nonroot** (uid 65532).
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** runs one statement and exits · **no ports** · built with the `mysql` and `postgres` features, so every transport is present
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron · Apache-2.0

## Where it fits

This image is one of the steps inside a task: it runs one SQL statement against your store and returns a bounded result.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## This is a step, not a service

You usually do **not** deploy this image. You copy the binary into whatever image your task already uses:

```dockerfile
FROM your-task-image:1.2.3
COPY --from=mancube/dagron-step-sql:0.13 \
     /usr/local/bin/dagron-step-sql /usr/local/bin/dagron-step-sql
```

Running the image directly works for a task that needs nothing else.

## Why not `sh -c "clickhouse-client …"`

That already works, and dagron's docs say so. Two things it cannot do:

1. **A bounded result contract**, instead of `SELECT *` into an uncapped column.
2. One image, instead of N vendor CLIs baked into N task images.

Two more things a binary here *could* do — a cancel hook (`KILL QUERY`) and a defer handle — are **not built**. On Snowflake, BigQuery and Databricks the step holds the statement's handle and cancels it at its own deadline (`SQL_TIMEOUT_SECS`), but not when dagron cancels the run. This step never prints `dagron::handle=`, so a long query holds its worker for its duration; `mancube/dagron-step-spark` is the deferred one.

## The output contract is the point

dagron streams live logs unconditionally, appending each stdout line to the task's `output` column with **no cap anywhere on that path**. So a `SELECT *` printing rows to stdout is an unbounded write into the datastore, and a check applied *after* the rows are printed is a check applied after the damage.

Rows therefore never go to stdout, and the budget is checked **before each row is written**, so an over-budget statement writes nothing.

It bounds the read too. The ClickHouse path parses NDJSON off the response as it arrives, and the wire path fetches rows one at a time, so a `SELECT *` over a huge table is refused with `SQL_MAX_ROWS` or `SQL_MAX_BYTES` named, rather than OOM-killing the step before the refusal can print. Resident memory is a row at a time, whatever the budget is set to. The statement APIs answer a page at a time, so there it is one page, refused while still arriving once it passes twice `SQL_MAX_BYTES` plus 1 MiB. A `LIMIT` in the statement is still the better way to ask for less data; it is no longer what stands between a careless `SELECT *` and an unexplained exit code.

| `SQL_MODE` | What it writes |
|---|---|
| `exec` | **nothing to stdout** — the outcome is logged (at `info`, to stderr), and what the log carries differs by transport, so it is not something to gate on. For INSERT / MERGE / DDL |
| `scalar` | exactly one row, one column, to stdout — so a downstream `when:` can gate on it, and both are **enforced**: a multi-row result is refused rather than silently reduced to its first row. Bounded by a 1 KiB scalar limit, **not** by `SQL_MAX_BYTES`: this is the one mode that writes to the uncapped column on purpose, so it gets the stricter one |
| `rows` | NDJSON into `$DAGRON_ARTIFACTS`. Never stdout |
| `script` | several statements in order, nothing to stdout. Not on ClickHouse, whose HTTP interface takes one statement per request |
| `export` | a query's rows into `SQL_OUTPUT`, a file or an `s3://`/`gs://`/`az://` object, as CSV, JSON lines or Parquet, plain or `.gz`/`.zst`. **Nothing to stdout**, no row budget: the output is a file, not the task's `output` column. Streamed, and the output appears only once the last row is in. Read-only: a statement that writes is refused. Postgres (through `COPY … TO STDOUT`); the other stores unload with their own statement as `exec` |

## Stores

Named after what people search for; implemented against what actually varies. Maintenance is bounded by **protocol count, not vendor count** — the reason Airflow deprecated its per-store operators in favour of one generic one plus a connection.

| Transport | `SQL_ENGINE` |
|---|---|
| HTTP | `clickhouse` |
| MySQL wire | `starrocks`, `doris`, `mysql` |
| Postgres wire | `postgres`, `redshift` — and anything else speaking it (Materialize, CockroachDB, Greenplum) |
| Statement API (HTTPS: submit, poll, page, cancel at the deadline) | `snowflake`, `bigquery`, `databricks` — three vendor protocols with one shape, counted as three |
| Child process | `duckdb` — the DuckDB CLI, `exec` and `script` only |

`duckdb` is the fifth transport: the DuckDB CLI as a child process, the engine a copy
uses where a store cannot read or write Parquet (Postgres on-prem). It runs `exec` and
`script` only. **This image does not carry the DuckDB CLI**: a copy task's image needs
both binaries.

`dagron-step-sql parity` compares one relation's rows on two stores: row count and an
order-independent checksum over each value's canonical text, per side, computed where
the data is. Exit `0` equal, `2` different, `1` not compared. Each side is configured
as `PARITY_SOURCE_*` / `PARITY_TARGET_*`, with the same variables as `SQL_*`. Its
report, `parity.json`, is kept with the run's artifacts when the task has
`artifact_api: true`. With `PARITY_RECEIPT=true` so is a receipt, `receipt.json`: the
queries that the verdict and the keys come from, and what each side answered, which
`dagron-step-sql receipt` checks with no database, and which `PARITY_RECEIPT_PRIVATE_KEY` signs.

From 0.13.0 it is also a step dagron knows, `step: sql-parity`. With `key`, a difference is narrowed to its rows: missing, extra or changed.

For the statement APIs, `SQL_DSN` is the API's host with the session as query parameters (`https://<account>.snowflakecomputing.com/?warehouse=…&database=…`, `https://bigquery.googleapis.com/?project=…&dataset=…`, `https://<workspace>.cloud.databricks.com/?warehouse_id=…`), and `SQL_PASSWORD` is the bearer token. BigQuery with no `SQL_PASSWORD` takes its token from the GCE metadata server. Values arrive as the APIs' text. The crate README has the details.

## Configure it

| Variable | Meaning |
|---|---|
| `SQL_ENGINE` | which store (table above) — **required** |
| `SQL_DSN` | how to reach it — **required**. Never a password, in its userinfo or as `password=` in its query: refused. A Postgres Unix socket is `postgresql://user@/db?host=/var/run/postgresql` |
| `SQL_STATEMENT` / `SQL_STATEMENT_FILE` | the one statement to run |
| `SQL_MODE` | `exec` · `scalar` · `rows` · `script` · `export` |
| `SQL_USER` | username, when the DSN does not carry one |
| `SQL_PASSWORD` | the credential (the bearer token, for the statement APIs) — feed it from `value_from: { secret: … }` |
| `SQL_TOKEN_TYPE` | Snowflake only: `programmatic_access_token` (default), `oauth`, `keypair_jwt` |
| `SQL_MAX_ROWS` | row budget, refused before anything is written (default `10000`) |
| `SQL_MAX_BYTES` | byte budget, same (default `8 MiB`) |
| `SQL_TIMEOUT_SECS` | statement deadline; on the statement APIs, a statement still running at it is cancelled. Not applied to `export`, which the task's `timeout_secs` bounds |
| `SQL_OUTPUT_NAME` | artifact filename in `rows` mode (default `result.ndjson`) |
| `SQL_OUTPUT` | `export` only: where the rows land, a path or an object-store URL; its suffix says the format |
| `SQL_OUTPUT_FORMAT`, `SQL_OUTPUT_OPTIONS` | `export` only: the format when the suffix does not say it (`csv`, `ndjson`, `parquet`), and its options as YAML. `{ null_as: NULL }` (or `'\N'`) writes a NULL as that text in a CSV and keeps it apart from an empty string in every format; unset, both are an empty cell |
| `LOG_LEVEL` / `RUST_LOG` | how much the step logs, to stderr (default `warn`: stdout is the task's output, and the Docker and Kubernetes executors keep stderr in it too, a warning included: `error` keeps one out of a value a `when:` reads there) |

**A password inline in `SQL_DSN` is refused, not warned about.** dagron's redactor masks task env vars by *name* — `SQL_DSN` matches none of its patterns, so an inline credential would appear unmasked in logs and in any error this step prints. `SQL_PASSWORD` is a name it does match.

## Use it in a DAG

```yaml
tasks:
  - name: verify
    docker_image: your-task-image:1.2.3   # with the binary COPY'd in
    command: ["dagron-step-sql"]
    max_attempts: 1
    env:
      - { name: SQL_ENGINE,    value: clickhouse }
      - { name: SQL_DSN,       value: "http://reader@clickhouse:8123/" }
      - { name: SQL_PASSWORD,  value_from: { secret: CLICKHOUSE_PASSWORD } }
      - { name: SQL_MODE,      value: scalar }
      - { name: SQL_STATEMENT, value: "SELECT count() > 0 FROM marts WHERE ds = '{{ ds }}'" }

  - name: publish
    depends_on: [verify]
    when: "{{ tasks.verify.output }} == 1"
    command: ["sh", "-c", "echo notifying downstream"]
```

A scalar to stdout is the one thing `when:` can read, which is what makes this the sanity check in front of a publish.

An export (Postgres to CSV, JSON lines or Parquet) is also a step dagron knows, `step: sql-export`: dagron supplies this image and the command, and checks `with:` when the workflow is saved, a DSN with a password in it included:

```yaml
  - name: extract
    step: sql-export
    env:
      - { name: SQL_PASSWORD, value_from: { secret: SHOP_DB_PASSWORD } }
    with:
      engine: postgres
      dsn: postgres://etl@shop-db:5432/shop
      query: SELECT * FROM orders WHERE updated_at >= date '{{ ds }}' AND updated_at < date '{{ ds }}' + 1
      output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.parquet
```

## Tags

| Tag | Notes |
|---|---|
| `latest` | newest release |
| `0.13` | floating minor — newest `0.13.x` |

Pin in production — pick the newest published tag rather than copying a version from this page, which ages.

> Tags exist from **0.9.3**; the repository has been public since 0.10.0.

## See also

- **`mancube/dagron-step-spark`** — the other half of the warehouse pair
- **`docs/DATASETS.md`** — `produces:` and the dataset triggers this step's output usually feeds
