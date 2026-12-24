# dagron-step-sql — one statement against an analytical store, with a bounded result

One binary, one statement (or, in `script` mode, one script), per-protocol
transports. Named after what people search for (ClickHouse, StarRocks, Postgres,
Snowflake) and implemented against what actually varies (HTTP, MySQL wire, Postgres
wire, a vendor's statement API).

## Architecture

```mermaid
flowchart LR
  task["task command<br/>(this binary)"] --> tr{"transport,<br/>by SQL_ENGINE"}
  tr -->|"HTTP — clickhouse"| store[("analytical store")]
  tr -->|"MySQL wire — starrocks · doris · mysql"| store
  tr -->|"Postgres wire — postgres · redshift"| store
  tr -->|"statement API — snowflake · bigquery · databricks<br/>submit · poll · page · cancel at the deadline or a stop"| store
  store --> mode{"SQL_MODE"}
  mode -->|"exec · script"| logged["logged only, at info — nothing on stdout"]
  mode -->|scalar| stdout["stdout, 1 KiB cap<br/>→ the task's output column"]
  mode -->|rows| art["NDJSON into DAGRON_ARTIFACTS<br/>budget checked per row"]
```

Rows never reach stdout, because the engine appends every stdout line to the task's
`output` column with no cap on that path. Which destination a mode uses *is* the
safety property.

## Quickstart

```yaml
- name: verify
  command: ["dagron-step-sql"]
  env:
    - { name: SQL_ENGINE,    value: clickhouse }
    - { name: SQL_DSN,       value: "http://reader@{{ env.CH_HOST }}:8123/" }
    - { name: SQL_PASSWORD,  value_from: { secret: CLICKHOUSE_PASSWORD } }
    - { name: SQL_MODE,      value: scalar }
    - { name: SQL_STATEMENT, value: "SELECT count() > 0 FROM marts WHERE ds = '{{ ds }}'" }
```

## Event flow

```mermaid
sequenceDiagram
  participant Engine as dagron engine
  participant Step as dagron-step-sql
  participant Store as analytical store

  Engine->>Step: dispatch (env: SQL_ENGINE, SQL_DSN, SQL_PASSWORD, …)
  Note over Step: refuse an inline credential in SQL_DSN<br/>(the redactor masks by NAME, and SQL_DSN is not one)
  Step->>Store: one statement, over the wire its engine speaks
  Store-->>Step: result rows, streamed — never the whole set at once
  loop per row, as it arrives
    Note over Step: Budget::admit — over budget means stop reading and write nothing
  end
  alt exec
    Step-->>Engine: nothing on stdout; outcome logged at info
  else scalar
    Step-->>Engine: one value on stdout, for a downstream when:
  else rows
    Step-->>Engine: NDJSON artifact; stdout stays empty
  end
```

## Why not `command: ["sh","-c","clickhouse-client …"]`

That already works, and the docs say so. Two things it cannot do:

1. **A bounded result contract** instead of `SELECT *` into an uncapped column.
2. One image instead of N vendor CLIs baked into N task images.

**What a binary here buys: the cancel.** An opaque `command:` that dagron stops
abandons its statement, and the store runs it to the end. This step cancels it:
see [Stopped](#stopped-sigterm). **What it is not, yet: deferred.** It never prints
`dagron::handle=`, so `defer:` on a `dagron-step-sql` task would park on nothing — a
40-minute query holds its worker for 40 minutes.
[`dagron-step-spark`](../dagron-step-spark/) is the deferred one.

## The output contract is the point

Live-log streaming is unconditional in the engine, and each stdout line is appended
to the task's `output` column with `output = COALESCE(output,'') || ?` — **no cap
anywhere on that path**. So a `SELECT *` that writes rows to stdout is an unbounded
write into the datastore, and a check applied *after* the rows are printed is a check
applied after the damage.

Therefore: rows never go to stdout, and the budget is checked **before each row is
written**, so an over-budget statement writes nothing rather than being cleaned up
afterwards.

**It bounds the read too.** Both transports stream — `bytes_stream()` with
incremental NDJSON parsing on the HTTP path, `fetch` rather than `fetch_all` on the
wire path — so a row is admitted as it arrives and the first refusal drops the
stream. A `SELECT *` over a huge table fails with the message naming `SQL_MAX_ROWS`
or `SQL_MAX_BYTES` instead of being OOM-killed before the refusal can print;
resident memory is one row plus one chunk, whatever `SQL_MAX_BYTES` is set to. A
store that answers with one enormous row rather than many completes no row, so the
budget also refuses a row *while it is still arriving*.

The statement APIs answer a page at a time (a JSON document, not a stream of lines),
so there resident memory is **one page** rather than one row. Each page is refused
while it is still arriving once it passes twice `SQL_MAX_BYTES` plus 1 MiB for its
envelope, a size no page the budget would admit reaches. The next page is fetched
only when the rows before it have been admitted, so a refusal leaves the rest of
the result unfetched.

Streaming the read does not weaken the write: `rows` mode writes to a temporary file
and renames it into place only once the whole result has been admitted, so a refusal
still leaves nothing at the artifact path. A `LIMIT` in the statement remains the
better way to ask for less data — the store stops working, rather than this step
stopping reading — but it is no longer what stands between a careless `SELECT *` and
an exit code nobody can explain.

| `SQL_MODE` | What it writes |
|---|---|
| `exec` | **nothing to stdout** — the outcome is logged (at `info`, [below](#logs)), and what the log carries differs by transport, so it is not something to gate on. For INSERT / MERGE / DDL |
| `scalar` | exactly one row, one column, to stdout — so a downstream `when:` can gate on it. **Both are enforced**: more than one row is refused rather than having its first taken, because without an `ORDER BY` there is no first row. Bounded by `MAX_SCALAR_BYTES` (1 KiB), **not** by `SQL_MAX_BYTES`: this is the one mode that writes to the uncapped `output` column on purpose, so it gets the stricter limit |
| `rows` | NDJSON into `$DAGRON_ARTIFACTS`. Never stdout |
| `script` | **nothing to stdout**, like `exec` — but for several statements run in order on one session. Not on ClickHouse; see [Scripts](#scripts) |
| `export` | a query's rows into `SQL_OUTPUT`, a file or an object, as CSV, JSON lines or Parquet. **Nothing to stdout**, no row budget (the output is a file, not the task's `output` column). Postgres; see [Export](#export) |

### Logs

The step's own lines — what a mode did, a statement API's progress, the drivers'
— go to **stderr**, and only warnings and errors unless `LOG_LEVEL` or `RUST_LOG`
asks for more. Stdout is the task's output, and stderr alone would not keep the
lines out of it: the local executor stores a successful task's stdout, but the
Docker and Kubernetes executors store both streams, so a `scalar` that logged its
progress would put it beside its value, and `when:` would compare both. A
statement that took a second or more is said at `info` too, and so is a
statement API's read that is retried: sqlx warns of the one unless told
otherwise, and either would put a line beside the value of a check that met it.
`LOG_LEVEL=info` has the progress back, where nothing reads the output.

A warning still goes there, on Docker and Kubernetes: a Postgres `WARNING`
notice (`RAISE WARNING`, `pg_advisory_unlock` of a lock not held), or a DSN
parameter sqlx does not know (`connect_timeout`). A `scalar` whose value a
`when:` reads on those executors can set `LOG_LEVEL=error`. A `LOG_LEVEL` the
step cannot read (`LOG_LEVEL=WARNING`, say) is passed over for the default, and
a `RUST_LOG` for `LOG_LEVEL`; in a task neither is said on stderr, as a line
saying so would sit beside the value too.

## Export

`SQL_MODE=export` is the extract half of `extract → clean`: a query's rows land
where the clean step (`dagron-step-csv`) reads them, written by the same code it
reads them with (`dagron-files`).

```yaml
  - name: extract
    step: sql-export
    env:
      - { name: SQL_PASSWORD, value_from: { secret: SHOP_DB_PASSWORD } }
    with:
      engine: postgres
      dsn: postgres://etl@shop-db:5432/shop
      query: SELECT * FROM orders WHERE updated_at >= date '{{ ds }}' AND updated_at < date '{{ ds }}' + 1 ORDER BY id
      output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.parquet
```

`step: sql-export` (or `sql-export@1`) is a step dagron knows: it supplies the
command and the image (this release's `mancube/dagron-step-sql`, or the
operator's `DAGRON_STEP_SQL_IMAGE`) and checks `with:` when the workflow is
saved, synced or run. It takes `engine` (`postgres`), `dsn` (a `postgres://`
URL with the user, never the password: a DSN that carries one, in any form, or
whose scheme is another, is refused there, before it is stored; the rest of
the URL is read when the step connects), `query` and `output` (a path or a URL,
or `{ url, format, …options }`
as the clean step's locations are: `{ url: …, null_as: NULL }`); its deadline
is the task's `timeout_secs`. The password is `SQL_PASSWORD`, from a secret in
the task's `env:`; the `SQL_` variables `with:` stands for are refused beside
it. As an ordinary task, the same export is the variables:

```yaml
  - name: extract
    docker_image: mancube/dagron-step-sql:0.13
    command: ["dagron-step-sql"]
    env:
      - { name: SQL_ENGINE,    value: postgres }
      - { name: SQL_DSN,       value: "postgres://etl@shop-db:5432/shop" }
      - { name: SQL_PASSWORD,  value_from: { secret: SHOP_DB_PASSWORD } }
      - { name: SQL_MODE,      value: export }
      - { name: SQL_STATEMENT, value: "SELECT * FROM orders WHERE updated_at >= date '{{ ds }}' AND updated_at < date '{{ ds }}' + 1 ORDER BY id" }
      - { name: SQL_OUTPUT,    value: "s3://lake/raw/shop/orders/ds={{ ds }}/orders.parquet" }
```

`{{ ds }}` is spliced into the statement as text, before the step runs. Hold it
to a date in the workflow, so a value passed with a run (a backfill's) can be
nothing else; the rule is checked before any task exists:

```yaml
param_schema:
  ds: { required: true, pattern: '\d{4}-\d{2}-\d{2}' }
```

* **Where and as what.** `SQL_OUTPUT` is a path or an `s3://`, `gs://`, `az://` or
  `file://` URL; its suffix says the format (`.csv`, `.ndjson`/`.jsonl`,
  `.parquet`, then `.gz`/`.zst`), or `SQL_OUTPUT_FORMAT` does. `SQL_OUTPUT_OPTIONS`
  is a YAML mapping: `delimiter` for CSV, `row_group_rows` for Parquet, `null_as`
  for any (below). Its name
  and format are checked before the store is asked anything, and the output is
  opened before the query runs: a local path the step cannot write, or an
  object-store URL it cannot use, fails the step before the COPY starts. An object
  store's bucket and credentials are first used by the first part uploaded.
* **Streamed, and whole or not at all.** The rows go from the store to the output a
  chunk at a time, never all in memory. A local file is written beside its target
  and renamed into place once the last row is in; an object is a multipart upload
  completed only then. A query that fails part-way, or a stopped step (SIGTERM, its
  COPY cancelled on the server), leaves nothing at the output.
* **Postgres, through `COPY (…) TO STDOUT`.** The server writes every value as
  text in its own canonical form, so no type needs a driver's support: `490.30`
  stays `490.30`, a date is `2026-11-18`, a `timestamptz` is `2026-11-18
  09:30:00+00` (the session is in UTC), a boolean `true`/`false`.
* **NULL or an empty string: `null_as`.** By default a NULL and an empty string
  are one empty cell, as everywhere in dagron's cells (null in JSON lines and
  Parquet). `SQL_OUTPUT_OPTIONS: '{ null_as: NULL }'` (or `'\N'`, any text) keeps
  them apart:

  | | NULL | empty string | the text `NULL` |
  |---|---|---|---|
  | CSV | `NULL` | an empty field (`""` when it is a row's only field) | `"NULL"`, quoted |
  | JSON lines | `null` | `""` | `"NULL"` |
  | Parquet | null | `""` in a text column | `NULL` |

  The CSV quotes a value that is the text itself, so a reader that keeps quotes
  (Postgres's `COPY … FROM … WITH (FORMAT csv, NULL 'NULL')`) reads it back
  as the text and the bare `NULL` as a NULL. dagron's own CSV reader does not keep
  quotes: for an export the clean step reads, leave `null_as` unset, or export
  JSON lines or Parquet, whose null is their own. Unquoted, YAML reads `NULL` as
  its own null; `null_as: NULL` is taken as the text `NULL`, as meant.
* **`infinity` has no Parquet date.** A `date` or `timestamp` column holding
  Postgres's `infinity` or `-infinity` fails a Parquet export, naming the column and
  the fix: map it in the query (`NULLIF(d, 'infinity')`), or export to CSV or JSON
  lines, which keep it as text. A float's `NaN` and `Infinity` are exported as they
  are.
* **It reads.** The session is read-only, so a statement that writes (`DELETE …
  RETURNING`, `UPDATE … RETURNING`, a `nextval`) is refused by Postgres. Allowed, it
  would change the table before the output was published, and lose the rows if it
  were not. A `;` after the query, and comments after it, are taken off.
* **No deadline of its own.** `SQL_TIMEOUT_SECS` does not apply to `export`: it runs
  as long as its rows take. Bound it with the task's `timeout_secs`; a task past it
  is stopped, and a stop cancels the COPY. A stop before the decision to publish
  commits nothing; one after it finds the output being committed, and published
  if the commit succeeds (see [Stopped](#stopped-sigterm)).
* **Typed at the edge.** The query is described first, and the columns' types type
  a Parquet output: integers INT64, floats DOUBLE, `date` DATE, `timestamp` and
  `timestamptz` TIMESTAMP. `numeric` stays its exact text; its scale is the clean
  step's `decimal(N)` to give. JSON lines write the typed columns as numbers.
* **The same bytes on a re-run.** With an `ORDER BY`, the same query over the same
  rows writes the same file, so re-running a day (`{{ ds }}`) is idempotent and a
  backfill is a re-run with another `ds`.
* **Other stores unload through their own statement**, as `exec`, which is faster
  at scale than any client: ClickHouse `INSERT INTO FUNCTION s3(…)`, Snowflake
  `COPY INTO @stage`, BigQuery `EXPORT DATA`, Redshift `UNLOAD` (Redshift has no
  `COPY TO STDOUT`). `export` on them is refused, saying so.

Built with the `export` feature (it brings `postgres`, and `dagron-files` with
object storage, Parquet and compression); the image has it.

## Scripts

`exec` prepares its statement, and a prepared statement holds exactly one. Some
writes are a sequence — Postgres has no `CREATE OR REPLACE TABLE`, so recreating a
table is `BEGIN; DROP …; CREATE … AS …; COMMIT;` — and `script` mode exists for
them:

* **Sent as one simple-query message** (`sqlx::raw_sql`: no arguments, no
  preparation), which the store runs statement by statement on the same session.
  The first failure stops the script.
* **Atomicity is the script's**, not this step's. On Postgres a script with no
  `BEGIN`/`COMMIT` of its own runs as one implicit transaction; one that manages its
  own gets exactly what it wrote. The MySQL wire autocommits each statement, and DDL
  commits implicitly there.
* **Refused on ClickHouse.** ClickHouse's HTTP interface takes one statement per
  request, so a script there would run its first statement and silently drop the
  rest. The step fails before sending anything and says to split the script into
  tasks.
* **The statement APIs take a script their own way**, each still in one request:

  | Engine | How a script is sent | Atomic? |
  |---|---|---|
  | `snowflake` | `MULTI_STATEMENT_COUNT=0` on the request (the default, 1, is what holds `exec` to one statement) | only inside the script's own `BEGIN TRANSACTION … COMMIT` |
  | `bigquery` | as it is: BigQuery runs a multi-statement script wherever it is sent, so `exec` cannot hold it to one statement the way a prepared statement does | only inside the script's own `BEGIN TRANSACTION … COMMIT TRANSACTION` |
  | `databricks` | wrapped as one SQL-scripting compound statement, `BEGIN … END`, because the Statement Execution API takes one statement per request. Needs a warehouse on a release with SQL scripting | **no**: Delta has no multi-statement transactions, so a failure part-way leaves the statements before it applied |

Its main customer is a backfill planner that renders its own rebuild SQL. From plan
contract v4, [`dagron-state`](../dagron-state/#rendered-sql) expands `{{ sql }}` to
the planner's statements for each model it compiles into a task, and the env is the
place to put them — no shell quotes a multi-line script there. The `options` of the
envelope posted to `/api/state/plans/submit`:

```json
{
  "command_template": ["dagron-step-sql"],
  "env": {
    "SQL_ENGINE": "postgres",
    "SQL_DSN": "postgresql://etl@warehouse/analytics",
    "SQL_MODE": "script",
    "SQL_STATEMENT": "{{ sql }}"
  },
  "secret_env": { "SQL_PASSWORD": "WAREHOUSE_PASSWORD" }
}
```

`{{ sql }}` is dagron-state's placeholder, not a dagron template variable: each
generated task's `SQL_STATEMENT` holds that model's statements verbatim. The
password rides as `value_from: { secret: WAREHOUSE_PASSWORD }` on every task, so it
reaches this step the way the credential rules above require — resolved at dispatch,
masked by name, never in the plan.

A plan with a single statement per model can use `exec` instead; `{{ sql }}` passes a
lone statement through exactly as the planner rendered it, with no trailing `;`.

## Engines and transports

Maintenance here is bounded by **protocol count, not vendor count** — Airflow ran the
per-store-operator experiment and reversed it, deprecating `SnowflakeOperator`,
`BigQueryExecuteQueryOperator`, `PostgresOperator` and `TrinoOperator` in favour of
one `SQLExecuteQueryOperator` plus a connection. Per-store operators rot; generic SQL
plus a per-store connection ages.

| Transport | `SQL_ENGINE` values |
|---|---|
| HTTP | `clickhouse` |
| MySQL wire | `starrocks`, `doris`, `mysql` |
| Postgres wire | `postgres`, `redshift` (and anything speaking that wire — Materialize, CockroachDB, Greenplum) |
| Statement API | `snowflake` (SQL API v2), `bigquery` (`jobs.query`), `databricks` (Statement Execution API 2.0) |
| Child process | `duckdb` — the DuckDB CLI, as the engine that reads and writes Parquet for a store that cannot ([below](#duckdb)) |

The last row is three protocols, not one, and is counted against the bound that way.
None of the three answers on a wire another store shares, so no cheaper transport
exists for them. They share a *shape* (submit, poll a handle, page the result), so
one driver serves all three and each vendor is its request and answer formats.

## Statement APIs (Snowflake, BigQuery, Databricks)

These are the warehouses Freshet renders for that the wire transports cannot reach.
Each is driven over HTTPS through its own statement API:

1. **Submit** the statement with its session context, asking for an answer at once
   (Snowflake `async=true`) or within 5 s (BigQuery, Databricks).
2. **Poll** the handle it returns until the statement succeeds, fails or is
   cancelled: 250 ms, doubling to 5 s.
3. **Page** a settled result: Snowflake partitions, BigQuery page tokens, Databricks
   chunks.

**The DSN is the API's host, with the session as query parameters.** No path and no
user: the token alone says who is asking. A parameter the step does not know is
refused, not dropped, because a misspelt `warehouse_Id` that is ignored runs the
statement somewhere you did not ask for. Plain `http://` is refused except to
loopback, because every request carries the token.

| `SQL_ENGINE` | `SQL_DSN` | Parameters |
|---|---|---|
| `snowflake` | `https://<account>.snowflakecomputing.com/?warehouse=TRANSFORM&database=ANALYTICS&schema=PUBLIC&role=TRANSFORMER` | `warehouse`, `database`, `schema`, `role`, all optional (the user's defaults otherwise) |
| `bigquery` | `https://bigquery.googleapis.com/?project=my-project&dataset=analytics&location=EU` | `project` **required**; `dataset` (the default dataset for unqualified names), `location` |
| `databricks` | `https://<workspace>.cloud.databricks.com/?warehouse_id=abc123&catalog=main&schema=analytics` | `warehouse_id` **required**; `catalog`, `schema` |

**The credential is a bearer token in `SQL_PASSWORD`**, masked by name like every
other credential this step takes:

| `SQL_ENGINE` | Token |
|---|---|
| `snowflake` | a programmatic access token by default. `SQL_TOKEN_TYPE=oauth` or `keypair_jwt` for the other two kinds Snowflake takes. Those two live minutes to an hour, so they are minted just before the run; this step mints neither |
| `bigquery` | an OAuth access token, **or none**: with `SQL_PASSWORD` unset the step asks the GCE metadata server for its service account's token (GKE Workload Identity, Compute Engine, Cloud Run), fetching it again before it expires. `GCE_METADATA_HOST` moves the server, as it does for Google's own libraries. A service-account key file is not read |
| `databricks` | a personal access token, or an OAuth token for a service principal. The OAuth client-credentials exchange itself is not built |

**The deadline cancels.** `SQL_TIMEOUT_SECS` (default 300) covers every call: submit,
polls and pages. A statement still running when it passes is **cancelled** through
its API, and so is one whose polls stop being answered, or that is
[stopped](#stopped-sigterm). Without the cancel, the
warehouse would go on spending on a statement nobody is waiting for. Snowflake is
also sent the deadline as its own statement `timeout`, which holds even when the step
is killed outright. A poll or a page that fails in transit (no connection, `429`,
`5xx`) is retried up to three times. A submit is never retried, because a submit
whose answer was lost may have started the statement.

**The budget reaches the store where the API lets it.** `scalar` asks for two rows,
and `rows` for one past `SQL_MAX_ROWS`, through BigQuery's `maxResults` and
Databricks' `row_limit`. It is one past, so a result over the budget is refused
rather than trimmed to fit. `exec` and `script` ask BigQuery for no rows at all,
and on Snowflake a finished `exec` is settled by its status without its result
being read. Snowflake's API has no row limit, so there the budget bounds the read
alone, as on the wire transports.

**Values are the API's text.** Each row is one JSON object keyed by column name, as
on the other transports. The values are strings and nulls, because all three APIs
render every value as text. Nothing is re-typed: a `NUMBER(38,0)` does not fit an
`i64`, and losing its digits silently is worse than handing over the text. BigQuery
records become objects and its repeated fields arrays, and its timestamps are
integer microseconds (`useInt64Timestamp`). A scalar prints the text as the API sent
it, so write a `when:` against that text, and cast in the statement
(`SELECT IFF(count(*) > 0, 1, 0)`) when the gate wants a number.

**Not built:** results beyond an API's inline
JSON (Databricks' 25 MiB `INLINE` limit, Arrow and external links); minting a
Snowflake key-pair JWT, a Google token from a key file, or a Databricks OAuth token.

**Verified against stand-ins, not yet against the services.**
`tests/statement_api.rs` drives the built binary against local stand-ins that answer
in each API's documented shapes. A run against each service is what proves it still
answers in them.

```yaml
- name: rollup
  command: ["dagron-step-sql"]
  env:
    - { name: SQL_ENGINE,    value: snowflake }
    - { name: SQL_DSN,       value: "https://acme-prod.snowflakecomputing.com/?warehouse=TRANSFORM&database=ANALYTICS&schema=MARTS" }
    - { name: SQL_PASSWORD,  value_from: { secret: SNOWFLAKE_PAT } }
    - { name: SQL_MODE,      value: exec }
    - { name: SQL_STATEMENT, value: "INSERT OVERWRITE INTO daily SELECT … FROM events WHERE ds = '{{ ds }}'" }
```

## DuckDB

`SQL_ENGINE=duckdb` is not a store. It is the engine a copy uses where a store cannot
read or write Parquet itself, above all Postgres on-prem, which DuckDB attaches with
its `postgres` extension. So it runs `exec` and `script`, and refuses `rows` and
`scalar` before starting anything.

* **The DuckDB CLI**, `duckdb` on `PATH` or wherever `SQL_DUCKDB` says, run as
  `duckdb -bail <SQL_DSN>`. `SQL_DSN` is the database: `:memory:` for a copy. The
  library is not linked: that would compile DuckDB's C++ into every build of this
  step, for an engine most of its tasks never touch.
* **The script goes on stdin**, never in argv, where a process listing shows it.
  `-bail` stops at the first failing statement, and closing the process rolls back
  whatever transaction the script had open, in DuckDB and in a Postgres it attached.
* **stdout is read and dropped.** The CLI prints a table for each statement with a
  result, and `exec`/`script` put nothing on the task's output. stderr is kept (8 KiB)
  for the error.
* **The attached Postgres is reached through libpq's environment**: `PGHOST`,
  `PGPORT`, `PGDATABASE`, `PGUSER` on the task, and `SQL_PASSWORD`, which the step
  hands the CLI as `PGPASSWORD`. A script that writes `ATTACH '' AS pg (TYPE postgres)`
  names no host and holds no secret, which is how Freshet renders one.
* **`SQL_TIMEOUT_SECS` kills it**, which ends the statement and rolls it back. So
  does a [stop](#stopped-sigterm): the CLI is this step's child, and left behind it
  would go on writing to the stage and the attached Postgres.
* **Extensions**: `INSTALL postgres` fetches it on first use. An image that cannot
  reach the network bakes the extensions it needs in.

**Tested against a stand-in CLI** (`tests/duckdb.rs`), which pins stdin, the exit
status, stderr, stdout kept off the task's output, and the deadline. What DuckDB does
with Freshet's SQL is shown by the move rehearsal, against a real DuckDB and Postgres.

## Stopped (SIGTERM)

dagron cancels a run by sending its task SIGTERM and, once the grace has passed
(`CI_STEP_GRACE_SECS`, 10 s by default), SIGKILL. A process that died of the SIGTERM
would leave its statement running, and the warehouse charging for it. So the step
catches SIGTERM (and SIGINT), sends a cancel for what it is running, and exits
`128 + signal`, 143 for SIGTERM, with `stopped by SIGTERM: …` saying what became of
the statement. Every cancel is sent at once and bounded at 5 s, inside the default
grace. A second signal exits at once.

| Transport | What a stop cancels, and by what |
|---|---|
| statement APIs | the statement, through its API, by the handle the submit returned. A stop during the submit waits for its answer, since only that names the statement |
| `postgres` | the statement, by `pg_cancel_backend` on a second connection, for the backend whose `application_name` is the step's own (`dagron-step-sql/<pid>-<nanos>-<n>`). Never by a pid read earlier: behind a transaction-pooling proxy that pid can be another client's by then. A DSN that sets its own `application_name` is not cancelled, and the stop says so |
| `redshift` | the statement, by `pg_cancel_backend(<pid>)`, the pid read on connecting. Redshift's `pg_stat_activity` has no `application_name`, and a pooler in front of it is rare |
| `clickhouse` | the query, by `KILL QUERY WHERE query_id = …`: the step names each query (`query_id`, or the DSN's own) |
| `duckdb` | the CLI, killed, and with it the transaction its script had open |
| `starrocks`, `doris`, `mysql` | **nothing.** A connection id has a pid's hazard behind a multiplexing proxy (ProxySQL). The step still stops at once, and says the statement may still be running |

A statement that fails because the cancel reached it reports the stop, with the
store's own words for it after. `parity` stops both sides the same way.

An `export` decides whether to publish its output on the thread that then commits
it, just before it does. A stop before that decision leaves nothing at the output
(exit 143). A stop after it finds the output being committed, and is not let undo
it: a commit cannot be half undone, and what it publishes is whole. If the commit
succeeds, the output is published and the step exits `0`. If it fails, the failure
is reported as the stop (exit 143) that has come: a local output is then not
published, but an object store may have completed the upload and lost only its
answer, so after a failed commit to `s3://`, `gs://` or `az://`, check the
destination before relying on its absence. After a
successful commit the step checks for a stop once more, and warns of one recorded
by then (`stopped as the output was published`); one that comes after that check
finds a step that has finished.

Shown against the stand-ins (`tests/statement_api.rs`, `tests/http_stop.rs`,
`tests/duckdb.rs`) and a live Postgres (`tests/wire_stop.rs`, in CI): the backend
stops at once rather than sleeping out a `pg_sleep(30)`. Redshift's cancel, and each
statement API's answer to its cancel, are not yet run against the services.

## Parity: `dagron-step-sql parity`

The other command this binary answers: **is one relation's partition the same on two
stores?** It is the check a warehouse move is cut over on, every partition shown equal,
and it is how a side-by-side period is checked between rebuilds.

```yaml
- name: parity_events_2026_06_20
  command: ["dagron-step-sql", "parity"]
  env:
    - { name: PARITY_SOURCE_ENGINE,   value: postgres }
    - { name: PARITY_SOURCE_DSN,      value: "postgresql://reader@old-warehouse/analytics" }
    - { name: PARITY_SOURCE_PASSWORD, value_from: { secret: OLD_WAREHOUSE_PASSWORD } }
    - { name: PARITY_SOURCE_SCHEMA,   value: public }
    - { name: PARITY_SOURCE_TABLE,    value: events }
    - { name: PARITY_SOURCE_WHERE,    value: "dt IN (DATE '2026-06-20')" }
    - { name: PARITY_TARGET_ENGINE,   value: snowflake }
    - { name: PARITY_TARGET_DSN,      value: "https://acme.snowflakecomputing.com/?warehouse=CHECK&database=ANALYTICS" }
    - { name: PARITY_TARGET_PASSWORD, value_from: { secret: SNOWFLAKE_PAT } }
    - { name: PARITY_TARGET_SCHEMA,   value: MARTS }
    - { name: PARITY_TARGET_TABLE,    value: events }
    - { name: PARITY_TARGET_WHERE,    value: "dt IN (DATE '2026-06-20')" }
```

Each side is read under its own prefix with the variables the step reads under `SQL_`
(`ENGINE`, `DSN`, `PASSWORD`, `USER`, `TOKEN_TYPE`, `TIMEOUT_SECS`), and runs through the
same transports, so every credential and budget rule above holds. Then what to compare:
`…_TABLE` (required), `…_SCHEMA` (`schema`, or `db.schema` / `catalog.schema` /
`project.dataset`; BigQuery needs it), `…_RELATION` (the relation as that side's SQL
writes it; composed from the two when unset) and `…_WHERE` (the rows, in that side's
dialect; unset compares the whole relation). `freshet move` renders all of them. A plain
name is looked up as its store folds it. One in the store's quotes (`"User"`) is that
name: a reserved word, or one whose case matters, is given so.

What an "equal" rests on is in the line that says it, and in the report. A `RELATION`
that is a query is read at the column types of the table named beside it, so a value the
query gives with more places was rounded to them. And where a `WHERE` is given that
neither side has a row for, a warning says so: that is equal, and no evidence of anything.

The same check is a step dagron knows, `step: sql-parity`: dagron supplies this image and
the command, and checks `with:` when the workflow is saved. Each side takes the variables
above by their names in lower case (`engine`, `dsn`, `user`, `token_type`, `schema`,
`table`, `relation`, `where`, `timeout_secs`); beside them, `key`, `exclude`,
`float_digits`, `narrow_rows` and `receipt` are the settings below. The passwords stay out of it, in `env:`:

```yaml
- name: orders_match
  step: sql-parity
  env:
    - { name: PARITY_SOURCE_PASSWORD, value_from: { secret: OLD_WAREHOUSE_PASSWORD } }
    - { name: PARITY_TARGET_PASSWORD, value_from: { secret: NEW_WAREHOUSE_PASSWORD } }
  with:
    source: { engine: postgres, dsn: "postgresql://reader@old-warehouse/shop", table: orders, where: "day = DATE '{{ ds }}'" }
    target: { engine: postgres, dsn: "postgresql://reader@new-warehouse/shop", table: orders, where: "day = DATE '{{ ds }}'" }
    key: [order_id]
```

**Two numbers per side, computed where the data is**, so nothing else crosses the
network: the **row count**, which catches a dropped or a duplicated row, and an
**order-independent checksum**, the sum over the rows of 60 bits of the MD5 of each
row's canonical text, which catches a changed value. A sum ignores row order, and
unlike an XOR it counts a duplicate twice.

**Canonical text is what makes two stores comparable.** Postgres prints `1.50` and
BigQuery `1.5`, and no two warehouses spell a timestamp alike. So each side's columns
are read from its `information_schema`, put in a family, and rendered in a form every
store prints the same way:

| Family | Compared as |
|---|---|
| integers, decimals | the value × 10^scale as an integer, at the larger of the two scales (at most 18 places) |
| floats | the same, rounded to `PARITY_FLOAT_DIGITS` places (default 6) |
| a Postgres `numeric` with no declared scale | the same, rounded to `PARITY_FLOAT_DIGITS` places, or to the other side's scale if that is larger |
| boolean | `1` / `0` |
| date | days since 1970-01-01 |
| timestamp | microseconds since 1970-01-01 UTC; one with no zone is read as UTC |
| text | itself |

Each cell is `length:text`, or `N` for NULL, so values cannot run together and NULL is
not the empty string. Columns pair by name, ignoring case, and are hashed in name order,
so a target created with its columns in another order still compares.

**Strict where it matters.** A column only one side has, or one whose families cannot
be compared (a date against text), is a difference. A type outside the families (JSON,
arrays, structs, binary, time of day) is refused rather than cast to text and hoped
for. Not exact by design: floats at `PARITY_FLOAT_DIGITS` places, and stores round an
exact tie at the last place differently. On Postgres a float is rounded from its shortest
decimal text, so a `real` or `double precision` keeps every digit it holds (a direct cast
to a decimal keeps 6 or 15). That needs a session whose `extra_float_digits` is at least 1:
the check asks for 2, and where something on the way has set it lower, a query fails at the
first float that is not printed in full. A Postgres NaN or infinity is compared by its name.

**A column can be left out by name, and the verdict then says so.** `PARITY_EXCLUDE=loaded_at`
(several with commas between them; `exclude: [loaded_at]` in `with:`) compares it on neither side,
whether one has it or both do, and whatever its type is. It is for a column that is never the same
twice, such as the time a row was loaded. Everything else is compared as before: the verdict is
`equal: 3 row(s), checksum …, not comparing loaded_at`, `parity.json` lists it under `excluded`, and
a [receipt](#a-receipt-of-the-check) under `left_out`. A name that neither side has is an error, since the column that was meant would be compared.

**A part with no row on either side is equal, and can be named.** Two empty partitions hold the same
rows, and so do two sides that a load never reached. `PARITY_PARTITIONS` names the parts that are
expected, each with the predicate its rows are found by:

```yaml
- name: PARITY_PARTITIONS
  value: |
    {"2026-06-01": "dt = DATE '2026-06-01'", "2026-06-02": "dt = DATE '2026-06-02'"}
```

An equal verdict then reads the target once more, says which have none (`equal: 40 row(s), checksum …,
with no row for 2026-06-02 (1 of 2 partitions)`) and lists them all in `parity.json`, under
`empty_partitions`. It is a remark: the exit status is still `0`. A number in place of the object says
how many there are where they are too many to name, and the verdict says that it did not look.
[A rebuild's check](../dagron-state/README.md) sets it. `with:` has no key for it.

| Exit | Verdict |
|---|---|
| `0` | **shown equal**: one line on stdout, `equal: <n> row(s), checksum <c>` |
| `2` | **shown different**: row counts, checksums or columns differ; stderr says which |
| `1` | **not compared**: a side could not be read, or holds a type it will not compare. Or a [receipt](#a-receipt-of-the-check) was asked for and could not be kept |

`parity.json` records both sides' numbers, every column and how it was compared, and the
`spec` and `digest` that the checksums were made by, whatever the verdict. When that is
`different`, `reason` says what differs first: `columns`, `row_count`, `checksum`, or `key`
where the two checksums are the same and the first or the last key is not. The file is one
of the run's artifacts, under the task's name:

| The task runs | How `parity.json` is kept |
|---|---|
| in a container, in a pod or on a remote runner | over the artifact API. Give the task `artifact_api: true`, where the engine's operator offers it ([how](../../docs/HOWTO.md#a-runs-artifacts-from-a-container-artifact_api)): an engine that does not fails the task |
| on the local executor | in `$DAGRON_ARTIFACTS/<task>/` and in `$DAGRON_ARTIFACTS` itself. They are files that the task wrote: dagron-api serves the first, and [the run's listing](../../docs/API.md#artifacts-encrypted-at-rest--g-c2) has neither. Every parity check of a run writes the second, so where there are two checks, read the first. With `artifact_api: true` the first is over the API here too |
| on an engine with no artifact store | not at all, and nothing says so |

**The verdict stands without it.** A report that cannot be kept is a warning on stderr, and
the exit status is the one above. The check waits for the API 5 seconds at most as it
starts, and 5 as it ends (and one more for each MiB it sends). Where the task has an
`HTTP_PROXY`, put the API's host in `NO_PROXY`.

**No attempt's report is read as another's.** A check removes what an earlier attempt of the
task wrote before it compares anything. The API has no delete, so there the report says
`"verdict": null` until there is a verdict, and still says so if the check ends without one.
`task` in the report is the task it is of.

**A difference is narrowed to its rows.** Once a partition is shown different, each
side's rows are bucketed by their hash (4096 buckets, by `MOD`), and the buckets whose
count or checksum differ are the ones holding a row that does. Their hashes are listed
on both sides and compared, which names exactly the rows one side has and the other
does not, duplicates counted. Up to `PARITY_NARROW_ROWS` (default 10; `0` turns it
off) of them per side are read back, each column as the store prints it:

```text
parity: nar_s.events and nar_t.events are not shown equal: both have 50000 row(s), but their checksums differ (…).
parity: narrowed to 4 of 4096 bucket(s): 2 row(s) on the source only, 2 on the target only
  source only: {"amount":"1165.50","dt":"2026-06-20","note":"n777","user_id":"777"}
  source only: {"amount":"1851.00","dt":"2026-06-20","note":"n1234","user_id":"1234"}
  target only: {"amount":"9.99","dt":"2026-06-20","note":"n777","user_id":"777"}
  target only: {"amount":"63.00","dt":"2026-06-20","note":"n42","user_id":"42"}
```

A changed row is one of each (`777`, old and new); a deleted one is on the source only
(`1234`); a duplicate is one copy more on the target (`42`). `parity.json` gets the same
as `narrowed`. It costs three more reads of the partition per side, made only once it
is already shown different, and it never changes the verdict. When the differing
buckets hold more than 100,000 rows on a side, it stops at the buckets and says how
many rows they hold.

**With a key, it is narrowed to keys, and no row is read back.** Set `PARITY_KEY` to the
columns that name a row (`order_id`, or `day,order_id`), and each side sums its rows'
digests by range of the key instead. The ranges whose sums differ are cut again until few
enough rows are left, and those are listed by key and digest alone:

```text
parity: public.orders and public.orders are not shown equal: both have 1000000 row(s), but their checksums differ (…).
parity: narrowed to 3 key(s): 1 on the source only, 1 on the target only, 1 changed
  source only: {"order_id":"2"}
  target only: {"order_id":"900000"}
  changed: {"order_id":"77777"}
```

- **It tells a changed row from one missing and one added**, which the rows alone cannot.
- **Only keys and digests leave a store**, so only the key's values reach the task's log
  and `parity.json`. `PARITY_NARROW_ROWS` is then how many keys of each kind are shown.
- **It reads less, for a key of one whole-number column.** The first question gives the
  verdict and where the keys lie, in one read; the second reads the partition once more;
  each one after reads only the ranges that differ, by the column itself, which an index
  or a file's statistics can answer. A key of any other type, or of several columns, is
  placed by its digest: it works the same, and reads the partition for each question.
- **A key that does not name one row** is said, not guessed around: keys that several rows
  share are listed as `repeated` where those rows differ, and a NULL in a whole-number key
  stops the narrowing (the verdict stands).
- Two sides that differ in more places than it lists (100,000 rows a side, 100 ranges at a
  time) are narrowed to the first of them, and it says how many ranges and rows it left.
  `complete` in `parity.json` is whether it left none, and saw no side change.
- **Narrow tables that nothing is writing to.** Each side is read several times, with no
  snapshot held across the reads. A row written meanwhile into a range that differs is
  seen: `complete` is `false`, and `why` says so. One written where the two sides had read
  equal is not named, and `complete` does not know of it.

**The rows shown are the warehouse's own values**, every column of them, in the task's
log and in `parity.json`. Without narrowing, parity writes only counts and checksums.
Where the task's logs and artifacts are readable by people the tables are not (or kept
longer than they are), set `PARITY_NARROW_ROWS=0`: nothing is narrowed, and the log
and `parity.json` keep only the counts, checksums and columns, no value.

### A receipt of the check

`parity.json` says what came out. A **receipt** is what that rests on: the two relations,
every column and how it was compared, the queries that the verdict and the keys come from, what
each side answered them, and the verdict. Whoever is handed one can check it with no database and no access
to either table. Ask for one with `receipt: true` in `with:`, or `PARITY_RECEIPT=true`. A key
from a secret signs it:

```yaml
- name: orders_match
  step: sql-parity
  artifact_api: true
  env:
    - { name: PARITY_SOURCE_PASSWORD, value_from: { secret: OLD_WAREHOUSE_PASSWORD } }
    - { name: PARITY_TARGET_PASSWORD, value_from: { secret: NEW_WAREHOUSE_PASSWORD } }
    - { name: PARITY_RECEIPT_PRIVATE_KEY, value_from: { secret: RECEIPT_KEY } }   # optional
  with:
    source: { engine: postgres, dsn: "postgresql://reader@old-warehouse/shop", table: orders }
    target: { engine: postgres, dsn: "postgresql://reader@new-warehouse/shop", table: orders }
    key: [order_id]
    receipt: true
```

It is kept as `receipt.json`, and its signature as `receipt.sig.json`, under the task's name as
`parity.json` is, and the check waits for the API as long again for each. `parity.json` has the
receipt's SHA-256, and so has the task's log. To check it, anywhere:

```text
$ dagron-step-sql receipt receipt.json receipt.sig.json signer.pub.pem
different: 300000 rows on the source, 299999 on the target
  source   postgres orders AS freshet_rows, old-warehouse/shop schema=public, 16.16
  target   postgres orders AS freshet_rows, new-warehouse/shop schema=public, 18.1
  columns  4, none rounded
  keys     1 missing, 0 extra, 1 differ, 0 repeated
  made     2026-12-22T20:24:47Z to 2026-12-22T20:24:49Z, by dagron-step-sql 0.13.0
  sha256   67084d3b518da8389f2fa13cb060c886b5ae1687fe80cf203473b4ca7b7e1e1e
  signed   by the key SHA256:rh/kGeCfnrJ1+bwap71B8JLIYv1skSfcNpD/tx26DCk
```

It exits with `0` when the receipt is good, `2` when it is not, and `1` when that could not be
said, as of what stands in a receipt's place where there is none. A good receipt of two
relations that differ is a good receipt. The image has the command
too: `docker run --rm -v "$PWD:/r:ro" mancube/dagron-step-sql dagron-step-sql receipt /r/receipt.json`.

- **What that shows.** These are the queries that the rules above give for these columns, they
  were asked in the order this check asks them, and these answers give this verdict and these
  keys. That a store gave these answers is what a signature is for: whoever holds the key says
  so. [The format](../dagron-receipt/src/RECEIPT.md) has the rest of what it does and does not
  show, how to make a key pair (Ed25519), and how cosign checks a signature.
- **A check that cannot keep the receipt it was asked for does not succeed**, since something
  is to rest on it. With no place for it, or a key that does not sign, nothing is compared. Two
  relations shown equal, and a receipt that then could not be kept, are exit `1`. Shown
  different, they are still exit `2`.
- **It holds keys.** With a `key`, a receipt has the key and the digest of every row in the
  ranges that it listed (up to 100,000 a side), and not only of those that
  `PARITY_NARROW_ROWS` shows. With that at `0` it lists none, and still has the first and the
  last key where the key is one whole number. It has each side's `where` too. The signature has
  none of these. It names the two tables, their stores and their columns, with the row counts, the
  checksums and the verdict, so it can go where the receipt should not and those may be known.
- **It says which tables were read.** `from` is the relation as the queries have it. With no
  `schema` in `with:`, the schema that the store looked in is said beside the store. Where
  `relation` is set and is not the table that `schema` and `table` name, `columns_of` is that
  table: its columns were compared, at its types, and a signature then does not say that all the
  rows of a table were.
- **With no key** it has the two numbers of each side. The buckets and the rows that a
  difference is then narrowed to are not in it. With a key or without, it leaves out the queries
  that read the columns and the version.
- **With one, a `where` stands in parentheses**, as it does with a `key`: it is a condition, and
  can end in no `ORDER BY` or `LIMIT`.
- A check that compared no row leaves no receipt, nor does one that was stopped: the two do not
  have the same columns, or a side could not be read. No earlier attempt's is left either, in the
  task's folder. The API has no delete, so there both files stay and say `"receipt": null`.

**Executed against Postgres** (`tests/parity.rs`: a faithful copy equal; a dropped, a
duplicated and a changed row caught, and each narrowed to that row, or to its key among
150,000 rows; NULL against the
empty string; reordered and widened columns; a missing column; a refused type; a receipt of each). CI runs it against the Postgres
`scripts/ci-test.sh` starts. Redshift, Snowflake, BigQuery and Databricks get the same
canonical forms in their own SQL, pinned by unit tests and written from each vendor's
documented functions, and not yet run against those services.

## Configuration

| Variable | Meaning |
|---|---|
| `SQL_ENGINE` | which store (table above) — **required** |
| `SQL_DSN` | how to reach it — **required**. Never a password, in its userinfo or as `password=` in its query: refused. A Postgres Unix socket is `postgresql://user@/db?host=/var/run/postgresql` (or `user=` in the query) |
| `SQL_STATEMENT` / `SQL_STATEMENT_FILE` | the one statement to run — in `script` mode, the script |
| `SQL_MODE` | `exec` · `scalar` · `rows` · `script` · `export` |
| `SQL_USER` | username for ClickHouse over HTTP, when the DSN does not carry one. The wire transports (Postgres, MySQL) and `export` take the user from the DSN; the statement APIs authenticate by token alone |
| `SQL_PASSWORD` | the credential — for the statement APIs, the bearer token. **Always pass via `value_from: { secret: … }`** |
| `SQL_TOKEN_TYPE` | Snowflake only: `programmatic_access_token` (default), `oauth` or `keypair_jwt` |
| `GCE_METADATA_HOST` | BigQuery only, with no `SQL_PASSWORD`: where the metadata server is (default `metadata.google.internal`) |
| `SQL_MAX_ROWS` | row budget, refused before anything is written (default `10000`) |
| `SQL_MAX_BYTES` | byte budget, same (default `8 MiB`) |
| `SQL_TIMEOUT_SECS` | statement deadline (default `300`). On the statement APIs it covers every call, and a statement still running at it is cancelled. Not applied to `export`, which the task's `timeout_secs` bounds |
| `SQL_OUTPUT_NAME` | artifact filename in `rows` mode (default `result.ndjson`) |
| `SQL_OUTPUT` | `export` only: where the rows land, a path or an object-store URL — **required** in that mode |
| `SQL_OUTPUT_FORMAT`, `SQL_OUTPUT_OPTIONS` | `export` only: the format when the suffix does not say it (`csv`, `ndjson`, `parquet`), and its options as YAML (`{ delimiter: ";" }`, `{ row_group_rows: 50000 }`, `{ null_as: NULL }`, the text a NULL is written as, which keeps it apart from an empty string) |
| `SQL_DUCKDB` | DuckDB only: the CLI to run (default `duckdb` on `PATH`) |
| `PARITY_SOURCE_…`, `PARITY_TARGET_…`, `PARITY_FLOAT_DIGITS`, `PARITY_NARROW_ROWS`, `PARITY_KEY`, `PARITY_EXCLUDE`, `PARITY_PARTITIONS` | `parity` only: [see above](#parity-dagron-step-sql-parity) |
| `PARITY_RECEIPT`, `PARITY_RECEIPT_PRIVATE_KEY` | `parity` only: `true` keeps [a receipt](#a-receipt-of-the-check), which an Ed25519 key (PEM) signs. **Always pass the key via `value_from: { secret: … }`** |
| `DAGRON_TASK`, `DAGRON_ARTIFACTS`, `DAGRON_ARTIFACTS_API`, `DAGRON_ARTIFACTS_TOKEN` | set by dagron: where `rows` writes (the second), and where `parity` keeps its files |
| `LOG_LEVEL` / `RUST_LOG` | how much the step logs, to stderr (default `warn`; `error` for a `scalar` a `when:` reads on Docker or Kubernetes: [Logs](#logs)) |

**A credential inline in the DSN is refused, not warned about.** The engine's
redactor masks task env vars by *name*, so a password inside `SQL_DSN` would be
logged in full — the refusal points at `SQL_PASSWORD`, which is masked.

## Features

`mysql` and `postgres` are **not** default features (each also enables `sqlx/any`).
Nor is `export` (`SQL_MODE=export`), which brings `postgres` and `dagron-files`.
The default build carries the HTTP transports only (ClickHouse and the three
statement APIs, which need no driver beyond the HTTP client); the published image is
built with both. CI lints and tests both worlds.

## Image

`mancube/dagron-step-sql` — a Rust binary on distroless/cc, nonroot (uid 65532),
`linux/amd64` + `linux/arm64`. Usually you copy the binary into the image your task
already uses:

```dockerfile
COPY --from=mancube/dagron-step-sql:0.10 \
     /usr/local/bin/dagron-step-sql /usr/local/bin/dagron-step-sql
```

The image does not carry the DuckDB CLI. A copy task that unloads or loads Postgres
through `SQL_ENGINE=duckdb` uses an image with both binaries (and the `postgres`
extension installed, if it cannot reach the network).

## See also

- [`examples/warehouse/`](../../examples/warehouse/) — this step gating a publish on a partition check
- [`dagron-step-spark`](../dagron-step-spark/) — the other half of the warehouse pair
- [`docs/EXTERNAL_JOBS.md`](../../docs/EXTERNAL_JOBS.md) — `defer:` and the park shape
