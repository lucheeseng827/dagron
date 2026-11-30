# Declarative ETL on a laptop: the reference setup

From a raw CSV to a tested, scheduled cleaning pipeline in about fifteen
minutes. A pipeline here is **one YAML file**: a recipe of cleaning steps, run
by one shared step image (`dagron-step-csv`). There is no script and no image of
your own to build.

You need Docker (with Compose), `make`, `curl` and `jq`, and a checkout of this
repository. Commands run from the repository root unless a step says otherwise.

## 1. Start it (about 3 minutes)

```bash
make etl-quickstart
```

This builds the step image from this checkout (until it is published), starts
dagron (engine, API, console, Postgres) with the Docker executor, mounts this
directory into every task at `/data`, and saves `etl-library` and the four
pipelines below. It is safe to run again; it updates what it saved. The console
is at <http://localhost:8080> (`admin@local` / `dagron-admin`).

Behind a proxy that re-signs TLS, give the build a way through it:
`make etl-quickstart DOCKER_BUILD_FLAGS="--network host --build-arg HTTPS_PROXY=$HTTPS_PROXY"`.

## 2. Run a pipeline (1 minute)

```bash
make etl-run PIPELINE=orders-clean
```

```text
run      dc35fc04-c51e-4cf3-a358-c24a256fffb6 (orders-clean)
status   succeeded
task     clean.step: succeeded  {"engine":"dagron-step-csv","rows_in":60,"rows_out":31,"dropped":{"filter":9,"cast":5,"dedupe":15},…}
```

The cleaned file is `out/orders_clean.csv` in this directory. The run, its graph
and its log are in the console. Each pipeline:

| Pipeline | Shows |
|---|---|
| [`pipelines/orders_clean.yaml`](pipelines/orders_clean.yaml) | trims, casing, a thousands separator removed with `replace`, casts, filters, `dedupe` |
| [`pipelines/customers_dedupe.yaml`](pipelines/customers_dedupe.yaml) | headers with spaces renamed, `drop`/`select` by wildcard (`tmp_*`, `addr_*`), values mapped (`UK` → `GB`, empty → `ZZ`), one row per normalised email |
| [`pipelines/events_filter.yaml`](pipelines/events_filter.yaml) | a day picked by a parameter (`{{ ds }}`), `in` lists, test accounts excluded by wildcard (`"!= *@test.*"`), `debug_*` columns dropped |

A pipeline file is the recipe and two paths; `etl-library` supplies the image
and the wiring:

```yaml
name: orders-clean
use: [etl-library]
parameters:
  input:  /data/samples/orders_clean/input.csv
  output: /data/out/orders_clean.csv
tasks:
  - name: clean
    template: csv-clean
    arguments:
      input:  "{{ input }}"
      output: "{{ output }}"
      recipe: |
        version: 1
        steps:
          - rename:    { Email: email }
          - transform: { "*": trim, email: lower }
          - filter:    { id: not_null, email: "*@*.*" }
          - cast:      { id: int, amount: decimal(2), signup_date: date }
          - dedupe:    [id]
```

Every step, condition and cast is in
[`crates/dagron-step-csv/README.md`](../../../crates/dagron-step-csv/README.md).

## 3. Make a pipeline of your own (about 8 minutes)

Work in this directory, with a shorthand for the step:

```bash
cd examples/etl/declarative
csv() { docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/w" -w /w dagron-step-csv:local dagron-step-csv "$@"; }
```

**Put a sample of your file in place**, a few hundred rows with its real dirt:
`samples/mine/input.csv`.

**Draft the recipe from it.** `init` renames awkward headers, selects every
column, trims, and casts only the columns whose every value parses. What nearly
parses, it tells you about instead of casting:

```bash
csv init --sample samples/mine/input.csv
```

```yaml
version: 1
steps:
  - rename:    { "Customer ID": customer_id, "E-mail": e_mail, Country: country }
  - select:    [customer_id, e_mail, country, addr_postcode, created_at]
  - transform: { "*": trim }
  - cast:      { customer_id: int }
  # addr_postcode: all digits, but it is named like a code, so it is left as text (an int cast would turn 01234 into 1234).
  # created_at: 97% of the sample is date; a cast would drop the rest, e.g. "2025-02-30".
```

**Make it a pipeline**: copy `pipelines/orders_clean.yaml` to
`pipelines/mine.yaml`, change `name:` and the two paths, and paste the recipe
under `recipe: |`.

**See what each step does to your rows**:

```bash
csv preview --workflow pipelines/mine.yaml --input samples/mine/input.csv
```

For `customers-dedupe`, that reads:

```text
 step  does                                      rows in   dropped
    1  rename Customer ID, Full Name, E-mail…          –         –
    2  drop tmp_*                                      –         –
    3  select 6 columns                                –         –
    4  transform *, email, country                    42         0
    5  replace country                                42         0
    6  filter customer_id, email                      42         2
    7  cast customer_id, created_at                   40         1
    8  dedupe email                                   39         8

42 rows in, 31 out (dropped: 2 by filters, 1 by casts, 8 as duplicates)
```

Edit, preview, repeat. A step that drops more than you expect is the one to
look at.

**Pin the behaviour.** When the output is right, keep it as the expected
output, read it once, and from then on `test` holds the recipe to it:

```bash
csv test --update          # writes samples/<name>/expected.csv for every pipeline
csv test                   # PASS / FAIL, with the rows that differ
```

**Run it, then schedule it.** From the repository root:

```bash
make etl-load                                     # saves pipelines/mine.yaml with the others
make etl-run PIPELINE=mine
make etl-schedule PIPELINE=mine CRON="0 30 2 * * *"   # 02:30 UTC daily (seconds first)
```

Each scheduled run passes its UTC date as the `ds` parameter, which is how
`events-filter` picks its day.

## 4. Keep it honest in CI

Copy [`ci/recipes.yml`](ci/recipes.yml) into your pipelines repository's
`.github/workflows/`. On every pull request it runs `dagron-step-csv test` over
`pipelines/` and `samples/`: a recipe that no longer parses, a misspelt column
or a change to the output fails the check, with the differing rows in its log.
In this repository the same examples are tested on every CI run by
`cargo test -p dagron-step-csv`.

## 5. Promote it: object storage, then a cluster

A pipeline moves by changing its `input` and `output` parameters, and nothing
else in its file. What differs between a laptop and a cluster is which flavour
of `etl-library` the installation saves:

| Library | For | Credentials |
|---|---|---|
| [`etl-library.yaml`](etl-library.yaml) | the laptop, local paths | none |
| [`libraries/s3-compatible.yaml`](libraries/s3-compatible.yaml) | MinIO, R2, Ceph: an endpoint and a key pair | dagron secrets `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` |
| [`libraries/workload-identity.yaml`](libraries/workload-identity.yaml) | EKS, GKE, AKS | the pod's own identity, through a service account: no keys at all |

**S3 on the laptop.** The stack again, with a MinIO beside it holding the
samples in `s3://etl/samples/`, and the S3 flavour saved:

```bash
make etl-up-s3
make etl-load LIBRARY=libraries/s3-compatible.yaml
make etl-run PIPELINE=orders-clean \
  PARAMS="input=s3://etl/samples/orders_clean/input.csv output=s3://etl/out/orders_clean.csv"
docker exec module_54-minio-1 sh -c \
  'mc alias set local http://localhost:9000 etl-admin etl-admin-secret >/dev/null && mc cat local/etl/out/orders_clean.csv'
```

The output object is byte-identical to `samples/orders_clean/expected.csv`: the
same file, read from and written to S3. (The container's name follows your
checkout's directory; `docker ps` shows it.) Inputs and outputs stream, and an
output is a multipart upload completed only after the last row, so a failed or
stopped run leaves no object and no parts behind.

**On Kubernetes.** Install dagron with its chart (executor `k8s`), make the
service account your tasks run as ([`k8s/serviceaccount.yaml`](k8s/serviceaccount.yaml),
annotated for IRSA or GKE Workload Identity), save
`libraries/workload-identity.yaml` as the installation's library, and run the
pipelines with `s3://`, `gs://` or `az://` parameters. A task requests 128 Mi and
is limited to 512 Mi: the step held 1M rows in 46 MB and 5M in 169 MB.

[`k8s/kind-e2e.sh`](k8s/kind-e2e.sh) does all of it on a throwaway kind cluster
with a MinIO inside, and checks the output against the expected file. It is
checked statically and has not yet been run end to end.

**Step counts.** Each run's `csv-stats.json` (every step, the rows it saw and
dropped, totals, timings) is kept with the run's artifacts where the engine
gives tasks the artifact API (`DAGRON_ARTIFACT_API_URL`, and an artifact store
on dagron-api; then `artifact_api: true` in the library), or the run's artifact
directory on the local executor. Read it with
`GET /api/runs/{run}/artifacts/{task}/csv-stats.json`.

**Other formats.** The same recipes read and write JSON lines and Parquet,
compressed or not: point `input` or `output` at `.ndjson`, `.parquet` or
`.csv.gz` and nothing else changes (`etl.sh run orders-clean
output=/data/out/orders.parquet`). The recipe's casts type a Parquet output:
`samples/orders_clean/expected.schema` keeps those types, and `make etl-test`
holds the recipe to them. A wildcard reads many files as one input
(`input=/data/raw/day=18/*.csv`). The step's README has the options.

**Keeping the rows a recipe drops.** `contacts_normalize` passes the library a
`rejects` path: every dropped row lands there as it was read, with the step that
dropped it and why (`filter: phone fails +*`, `cast: signed_up_at is not
timestamp`). Its sample keeps `samples/contacts_normalize/rejects.csv`, so `make
etl-test` holds the dropped rows to it as it holds the output to
`expected.csv`. Any pipeline can: pass `rejects:` to `csv-clean`, and create the
sample's `rejects.csv` empty before `test --update`.

**Recipes checked by dagron: `step: csv-clean`.** On a dagron that knows
`step:` (built from this checkout; the release after 0.11.1), load the
[`step-task/etl-library.yaml`](step-task/etl-library.yaml) flavour instead:

```bash
LIBRARY=step-task/etl-library.yaml ./etl.sh load
```

The same template and parameters, so the pipelines are unchanged; its task is
a step task, so dagron checks each pipeline's recipe by the step's own rules
when it is saved or synced, and a misspelt step, function or cast type is a 400
naming the task (`clean.step`) and the step, not a failed run.
[`step-task/orders_clean.yaml`](step-task/orders_clean.yaml) is the same
pipeline with no library at all: a step task whose recipe is YAML structure.
Column names still need the data: the step checks those as it starts, and
`--check` in CI. In the console, the **Clean CSV** block (Blocks palette, Data
engineering) writes a step task like it, and its panel checks the recipe as
you edit.

**Deploying pipelines from git.** Connect the pipelines repository to dagron's
git sync (the `dagron-gitops` worker,
[`docs/dockerhub/dagron-gitops.md`](../../../docs/dockerhub/dagron-gitops.md))
with its `path` at a
directory holding **one** `etl-library` and the pipelines, for example:

```text
dagron/
  etl-library.yaml        # the flavour this deployment uses, as is
  pipelines/*.yaml
```

A merge to `main` then updates them: the worker validates each pipeline with
`etl-library` merged in, taking the library from the same commit (or, if the
repository does not carry it, the one already saved), so a library change and
the pipelines that need it land together. `ci/recipes.yml` guards every pull
request before that. (Do not point the sync at this directory itself: its
`libraries/` holds two more flavours of `etl-library`, and three files claiming
one name are refused.)

## 6. Extract, then clean

Cleaning reads files; something has to land them first. `extract/shop_daily.yaml`
is one day of a shop in four step tasks, with no script and no image of its own:

```text
extract_orders   step: sql-export     Postgres → raw/shop/orders/ds=…/orders.parquet
extract_reviews  step: http-extract   a paginated JSON API → raw/shop/reviews/ds=…/reviews.ndjson
clean_orders     step: csv-clean      → clean/shop/orders/ds=…/orders.parquet
clean_reviews    step: csv-clean      → clean/shop/reviews/ds=…/reviews.parquet
```

Each is configured by its `with:`, which dagron checks by the step's own rules
when the workflow is saved: a password in the DSN or a token in the HTTP spec is
refused before it is stored. The credentials are secrets, in each task's `env:`.

The extracts take one day (`{{ ds }}`): orders by when they last changed, reviews
by the API's `day` parameter, paged through by cursor. The orders land as typed
Parquet straight from Postgres's `COPY`; the reviews as JSON lines exactly as the
API sent them. The cleans normalise the emails, drop the test account's orders and
out-of-range ratings, cast, dedupe, keep a rejects file saying why each dropped row
went, and land Parquet typed by their casts.

Run it on this machine, through dagron's local executor, with a Postgres and the
stub API (`extract/reviews_api.py`) and a directory standing in for the lake:

```bash
PG_URL=postgres://etl:etl@127.0.0.1:5432/shop examples/etl/declarative/extract/e2e.sh
```

Or in the compose stack, as a team would run it: the engine on the Docker
executor, MinIO for the lake, and the shop's Postgres and reviews API as
services (`compose.etl.yaml`'s `shop` profile, seeded from `extract/shop.sql`).
`extract/compose-e2e.sh` builds the stack from this checkout, saves `shop_daily`,
schedules it and waits for a fired run, then holds a re-run of a day to the same
objects in MinIO, byte for byte (CI runs it weekly, `dagron-etl-compose.yml`):

```bash
examples/etl/declarative/extract/compose-e2e.sh      # from the module root
```

A partner's file drop is `extract/partner_drop.yaml`: `step: file-fetch` copies the
day's CSV from the partner's SFTP server (its host key pinned, the private key a
secret) into the lake, byte for byte, and `step: csv-clean` cleans it.
`extract/saas_faker.yaml` reads a SaaS source through an existing connector:
`step: connector` runs Airbyte's faker source in its own image, as published,
with dagron's adapter installed into it, and lands each stream asked for as
JSON lines; `step: csv-clean` cleans one. It needs no account; a real source
(`source-stripe`'s is in its comments) is the same task with its image and config, each
credential from a secret. Moving a pipeline you already run (an Airbyte
connection, an Airflow DAG, a Meltano project, a Fivetran connection) to it:
[`migrate/`](migrate/README.md), four worked examples and the concepts side by
side; what the step does and does not do yet: [docs/CONNECTORS.md](../../../docs/CONNECTORS.md).
`extract/partner_batch.yaml` is a partner that drops several files a day on an
FTPS server: a wildcard fetches every one of the day's (its self-signed
certificate pinned with `ca_cert`, the password a secret) under a prefix, and
the clean step reads them back as one input with the same wildcard.

It runs the day twice and compares every object byte for byte: a re-run of a day
writes the same objects, so retrying a failed day or backfilling another is safe.
A third run, a day with no orders and no reviews, must land its four files with
no rows in them.
The defaults in the workflow are a compose stack's (MinIO, `shop-db`,
`reviews-api`); the credentials are dagron secrets (`SHOP_DB_PASSWORD`,
`REVIEWS_API_TOKEN`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`).

## What is here

```text
etl-library.yaml       the template library: csv-clean (save once, `use:` it)
libraries/             the same library for S3-compatible stores and for workload identity
step-task/             the library as a `step: csv-clean` task (checked by dagron), and one pipeline written as a step task
pipelines/*.yaml       four pipelines, each one file (contacts_normalize keeps a rejects file)
samples/<name>/        input.csv (a sample, dirt included), expected.csv, and rejects.csv where kept
ci/recipes.yml         the GitHub Actions check for a pipelines repository
etl.sh                 load / save / run / schedule through the API (make etl-* call it)
k8s/                   the service account, a dev MinIO, kind values, kind-e2e.sh
extract/               extract → clean: shop_daily.yaml, its seed data and stub API, and e2e.sh; partner_drop.yaml, a partner's SFTP file fetched and cleaned
migrate/               existing SaaS pipelines moved to step: connector (Airbyte, Airflow, Meltano, Fivetran), with a guide
out/                   what the pipelines write (not committed)
```

## Limits, as of today

- **Extraction is Postgres, JSON APIs, file drops (SFTP, FTPS, HTTPS) and
  Airbyte connectors so far.** Other databases unload with their own statement
  (`dagron-step-sql`'s `exec`). A connector's incremental state is built
  (`state:`); implicit FTPS (port 990) and Singer taps are not. `shop_daily`
  runs on this machine (`extract/e2e.sh`) and in the compose stack on a
  schedule (`extract/compose-e2e.sh`).

- **The cluster path is not yet run end to end.** S3 through dagron is verified
  on the laptop stack; `k8s/kind-e2e.sh` is checked statically only.
- **The run page does not draw `csv-stats.json` yet**; the API serves it.
- **A laptop setting.** The engine reaches Docker through its socket and runs as
  root to do it. A team runs the Kubernetes executor instead.
- **The step set is small.** No conditional rules (a purchase must have an
  amount, a signup need not), and `dedupe` keeps the first row of each key, not
  the latest. Logic a recipe cannot express belongs in a task of its own in the
  same workflow.
- **`make etl-quickstart` builds the step from source** until the image is
  published. Afterwards, `STEP_CSV_IMAGE=mancube/dagron-step-csv:0.12` and no
  build.
