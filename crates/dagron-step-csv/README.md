# dagron-step-csv — clean a CSV with a YAML recipe

One image for every cleaning pipeline. A pipeline describes its cleaning as a
YAML recipe in its workflow; this step reads the file, applies the recipe and
writes the result. Nothing is built per pipeline, and changing the cleaning is
a change to the workflow file. CSV is where it started; it reads and writes
JSON lines and Parquet too, compressed or not, with the same recipe
([formats](#formats-csv-json-lines-parquet)).

```yaml
- name: clean
  docker_image: mancube/dagron-step-csv:0.12
  command: ["dagron-step-csv"]
  env:
    - { name: CSV_INPUT,  value: "/data/orders_raw.csv" }
    - { name: CSV_OUTPUT, value: "/data/clean/orders.csv" }
    - name: CSV_RECIPE
      value: |
        version: 1
        steps:
          - rename:    { Email: email }
          - select:    [id, email, amount, country, signup_date, status]
          - transform: { "*": trim, email: lower, country: upper }
          - replace:   { column: amount, find: ",", with: "" }
          - filter:    { id: not_null, email: "*@*.*" }
          - cast:      { id: int, amount: decimal(2), signup_date: date }
          - filter:    { amount: ">= 0", status: "!= deleted" }
          - dedupe:    [id]
```

On the Docker executor, the data reaches the task through the operator's
mounts (`DAGRON_DOCKER_MOUNTS`, [`docs/CONFIG.md`](../../docs/CONFIG.md)).

### As a step task: `step: csv-clean`

On a dagron that knows `step:` (built from this checkout; the release after
0.11.1), the same task is written as configuration, and dagron checks it:

```yaml
- name: clean
  step: csv-clean            # or csv-clean@1, pinning what `with:` means
  with:
    input:  /data/orders_raw.csv
    output: /data/clean/orders.csv
    recipe:                  # structure, or YAML text
      steps:
        - rename:    { Email: email }
        - filter:    { id: not_null, email: "*@*.*" }
        - cast:      { id: int, amount: decimal(2), signup_date: date }
        - dedupe:    [id]
```

- **Checked before it runs.** dagron checks `with:` by this step's own rules
  (the `dagron-recipe` crate) when the workflow is saved (a 400), synced from
  git, and run: a misspelt step, function, condition or cast type, or a key
  `with:` does not take, names the task and the step. A recipe passed into a
  template as an argument is checked once the call fills it in. Column names
  need the data, so the step checks those as it starts, before it reads a row.
- **No wiring.** The step supplies the command, and the image unless the task
  names one: this release's `mancube/dagron-step-csv`, or the operator's
  `DAGRON_STEP_CSV_IMAGE` (set on dagron-api and the engine).
- `with:` reaches the step as JSON in `DAGRON_STEP_WITH`. A step task that also
  sets one of the `CSV_` variables in `env:` is refused when the workflow is
  saved (and the step refuses them beside `DAGRON_STEP_WITH`), so it is
  configured one way only.
- **In the console**, the Blocks palette's **Clean CSV** block adds such a task;
  its panel edits the paths and the recipe, lists the recipe's steps with an
  example each, and checks the recipe as saving would (`POST /api/steps/check`).

## Architecture

```mermaid
flowchart LR
  env["env: CSV_RECIPE<br/>CSV_INPUT · CSV_OUTPUT"] --> parse["parse the recipe<br/>(YAML 1.2, no rows read)"]
  hdr["the CSV's header"] --> compile
  parse --> compile["compile against the header<br/>names and wildcards → columns"]
  compile -->|"a misspelt column: exit 2, in milliseconds"| fail(["stderr, no output"])
  compile --> rows["stream the rows<br/>one reused buffer per column"]
  rows --> tmp["CSV_OUTPUT.tmp.&lt;pid&gt;"]
  tmp -->|"every row done"| out["rename to CSV_OUTPUT"]
  rows --> stats["stdout: one JSON line<br/>rows in, out, dropped by reason"]
```

## The contract

| | |
|---|---|
| `CSV_INPUT` | what to clean: a path, or a URL (`s3://bucket/key`, `gs://…`, `az://…`, `file:///…`). In the format its suffix names ([formats](#formats-csv-json-lines-parquet)), CSV with a header row for any other. A `*` or `?` in the last part reads every match as one input |
| `CSV_INPUT_FORMAT`, `CSV_INPUT_OPTIONS` | optional: `csv`, `tsv`, `ndjson` or `parquet` whatever the suffix says; and a YAML mapping of the format's options |
| `CSV_OUTPUT` | where to write, a path or a URL, in its suffix's format. A path's directory is made if missing |
| `CSV_OUTPUT_FORMAT`, `CSV_OUTPUT_OPTIONS` | optional, as for the input |
| `CSV_RECIPE` | the recipe, YAML; or `CSV_RECIPE_FILE` naming a file that holds it |
| `CSV_REJECTS` | optional: where every dropped row goes, a path or a URL. Each row as it was read, then `_rejected_at_step` (the recipe step) and `_rejected_because` (`filter: email fails *@*.*`, `cast: amount is not decimal(2)`, `dedupe: id repeats an earlier row`). Written like the output: whole, or not at all; an input with a column of either name is refused |
| `DAGRON_STEP_WITH` | all of them as a `step: csv-clean` task's `with:`, which dagron sets: JSON `{input, output, recipe, rejects?}`, the recipe as structure or as text. The `CSV_` variables are then refused |
| `--check` | parse the recipe, and compile it against `CSV_INPUT`'s header if `CSV_INPUT` is set (a set one that cannot be read fails, exit 1). Reads no rows: for CI and pre-commit |
| `--version` | the release the binary was built for |
| **stdout** | one JSON line: `{"engine":"dagron-step-csv","rows_in":…,"rows_out":…,"dropped":{"filter":…,"cast":…,"dedupe":…},"elapsed_ms":…}`. Bounded, so it is safe in the task's output column |
| **`csv-stats.json`** | every step with what it does, the rows it saw and the rows it dropped, the totals and the timing, kept with the run's artifacts: through the artifact API where the task has it (`artifact_api: true`), else in `$DAGRON_ARTIFACTS/<task>/` on the local executor. A failure to keep it is a warning, never the task's failure |
| **exit** | `0` done · `1` I/O · `2` recipe or configuration · `3` a value that does not cast, under `on_invalid: fail` · `128 + signal` when stopped (`143` for SIGTERM) |

**What it promises.**

- **A bad recipe fails before any row is read.** The recipe is compiled against
  the header first: a misspelt column, or a wildcard that matches nothing, fails
  in milliseconds with the step's number and the columns that do exist.
- **No partial output.** A path is written to a temporary file beside it
  (`CSV_OUTPUT.tmp.<pid>.<random>`), synced to disk, and renamed into place only
  once every row is done, so a crash leaves the old file or the whole new one.
  A URL is a multipart upload straight to its key, completed only then: a store
  makes an object exist only when its upload completes, so a run that fails or
  is stopped before then aborts it and leaves neither an object nor parts. (A
  temporary key renamed into place would cost a server-side copy, which S3
  refuses above 5 GB.) The completion failing is the exception: the store may
  have completed it all the same, its answer lost, so after such an error check
  the target. One the store did refuse can leave its parts behind, billed until
  removed: give the lake's bucket a rule that removes incomplete multipart
  uploads after a day (S3's and GCS's `AbortIncompleteMultipartUpload`; Azure
  discards uncommitted blocks itself, after 7 days).
- **Object storage streams both ways.** 1M rows read from and written to S3
  (MinIO) took 1.56 s against 1.37 s from local disk.
- **Memory follows the dedupe keys, not the file.** Rows stream through one
  reused buffer per column; columns no step reads and the output drops are
  never copied. Measured on a 4-vCPU VM: 5M rows in 6.6 s and 169 MB, and 1M
  rows under a 256 MB memory limit.
- **A stop is clean.** SIGTERM or SIGINT is seen at the next row; the temporary
  file is removed and the step exits `128 + signal`.

## The recipe

```yaml
version: 1           # optional; the recipe language this was written for
on_invalid: drop     # drop (default): a value that does not cast drops its row
                     # fail: the first such value fails the task (exit 3)
steps: [...]         # a recipe may also be just the list of steps
```

Steps run in order. Each is a mapping with one key.

| step | argument | does |
|---|---|---|
| `rename` | `{ old: new, … }` | renames columns |
| `select` | `[name or wildcard, …]` | keeps these columns, in this order |
| `drop` | `[name or wildcard, …]` | removes columns |
| `transform` | `{ column-or-wildcard: fn or [fn, …] }` | `trim`, `lower`, `upper`, applied in order |
| `replace` | `{ column, values: { from: to-or-null } }` | whole-value replacement; `from` may be a wildcard; the first match wins; `null` empties the cell |
| `replace` | `{ column, find, with }` | substring replacement, every occurrence |
| `replace` | `{ column, pattern, with }` | regex replacement, every match; `with` names the pattern's groups as `$1` or `${name}` (`${1}a` for group 1 then `a`; `$$` for a dollar sign), and naming a group it does not have is an error |
| `filter` | `{ column-or-wildcard: condition, … }` | keeps a row only if every condition holds (a wildcard key: for every column it matches) |
| `cast` | `{ column-or-wildcard: type }` | see below; an empty cell passes |
| `derive` | `{ new: template, … }` | adds columns: a template is text with `{column}` references (`"{first} {last}"`), or none for a constant (`crm`; a dagron `{{ param }}` filled before the step runs, such as `{{ ds }}`, is one too). In order: a later one may use an earlier one |
| `split` | `{ column, by, into: [a, b, …] }` | adds columns: the value split on the text `by`; the last takes the rest, and a value with fewer parts leaves the rest empty. The column stays |
| `dedupe` | `[column, …]` | keeps the first row of each key |

A column `derive` or `split` makes must be new at that step: `drop` or `rename`
the old one first.

**Patterns** are the [regex crate's](https://docs.rs/regex) syntax, which runs
in time linear in the cell whatever the pattern, so a recipe's author cannot
write one that hangs the step; a pattern whose compiled form passes 1 MiB is
refused, and so is a recipe of more than 64 `pattern` replacements, since each
compiles a regex wherever the recipe is checked. Write a pattern in single quotes, where YAML leaves its backslashes
alone: `pattern: '^(\d{2})/(\d{2})/(\d{4})$'`.

**Filter conditions**

| condition | keeps the row when the cell… |
|---|---|
| `null` / `not_null` (also `"== null"` / `"!= null"`) | is empty / is not empty |
| `"*@example.com"`, `active` | matches the wildcard / equals the string |
| `">= 0"`, `"< 100"` (`== != < <= > >=`) | compares numerically when the operand is a number; a cell that is not a number fails |
| `"!= deleted"`, `"!= *@test.*"` | compares as a string; `==` and `!=` with a wildcard match it |
| `{ in: [US, GB] }`, `{ not_in: [...] }` | is, or is not, one of the strings |
| `0` (a YAML number) | is numerically equal |

**Casts**

| type | accepts | writes |
|---|---|---|
| `int` | `[+-]?[0-9]+` within 64 bits | canonical: `007` → `7` |
| `decimal(N)` | `[+-]?` digits with an optional fraction (`12`, `1.5`, `.5`), at most 18 digits in all once rounded (what a Parquet DECIMAL(18, N) holds) | exactly N decimals, rounded half away from zero on the digits themselves (`1.005` → `1.01`; never through a float); no `-0.00` |
| `float` | a decimal with an optional exponent | the text as it was |
| `date` | `YYYY-MM-DD` that is a real calendar day | the text as it was |
| `timestamp` | ISO 8601: a `date`, then `T` or a space, `HH:MM`, optionally `:SS` and a fraction of 1 to 9 digits, then optionally `Z` or an offset (`+08:00`, `-0530`); seconds up to 60, a leap second | the text as it was |

The grammars are deliberately narrower than a language's own parser: no `inf`,
`nan`, `1_000`, thousands separators or surrounding spaces. Use `transform` and
`replace` to get a value into shape first.

**Wildcards.** `*` is any run of characters and `?` exactly one. In a column
position they match the column names visible at that step; in a value position,
the cell.

**YAML.** Recipes are read as YAML 1.2, the way dagron reads workflows: `NO`,
`yes` and `on` are strings, not booleans, and `2024-01-05` is a string. A float
where a name or a replacement is expected is refused rather than re-printed
(`1.0` would come back as `1`): quote it.

## Writing a recipe: `init`, `preview`, `test`

Three subcommands for the person writing a recipe, run on a sample of the file
(a walkthrough with a laptop stack is
[`examples/etl/declarative`](../../examples/etl/declarative/README.md)):

| | |
|---|---|
| `init --sample FILE [--rows N]` | drafts a recipe from the first N rows (1000): snake_case renames, a `select` of every column, `trim`, and a `cast` for each column whose **every** value parses. A column that nearly parses gets a comment with its share and the values in the way instead of a cast; digits that read as a code (a leading zero, a name like `postcode`) stay text |
| `preview [--workflow FILE [--task NAME]] [--input FILE] [--rows N]` | runs the recipe and prints, per step, the rows it saw and the rows it dropped, then the first N rows out. Writes no file. The recipe comes from a workflow file, or `CSV_RECIPE` |
| `test [--update] [PIPELINE.yaml …]` | for each `pipelines/<name>.yaml`, runs its recipe on `samples/<name>/input.csv` (or `input.` in any format the step reads: `input.ndjson`, `input.parquet`, …) and compares with `samples/<name>/expected.csv`, byte for byte, the dropped rows with `samples/<name>/rejects.csv`, and the output's types with `samples/<name>/expected.schema`, where those are kept (create one empty, then `--update`); prints the differences and exits 1 on one. `--update` writes the expected files. A run that tests nothing exits 2 |

A recipe is found in a workflow file in any form a pipeline uses: a step task's
`with: { recipe }`, a task's `CSV_RECIPE` env entry, or a template call's
`recipe` argument. `{{ name }}`
placeholders are filled from the workflow's `parameters:` defaults, as a manual
run fills them; one no parameter fills is an error, not a literal.

## Completion in an editor: the recipe's JSON Schema

`dagron-step-csv schema` prints the recipe language as a JSON Schema (draft
2020-12; the file is `crates/dagron-recipe/schema/recipe.v1.json`, and dagron
serves it at `GET /api/steps`). Point an editor at it for completion and
inline errors in a recipe file, e.g. with the YAML language server:

```yaml
# yaml-language-server: $schema=./recipe.schema.json
version: 1
steps:
  - dedupe: [id]
```

The parser is the authority; a test runs both over a corpus of valid and
invalid recipes and holds them to the same verdicts. Two things the schema
cannot see: column names (they need the data, as for `--check`), and a float
such as `1.0` where a name is expected, which JSON Schema calls an integer and
the parser refuses (quote it).

## Checking a recipe before it runs

```bash
docker run --rm -v "$PWD:/w" -e CSV_RECIPE_FILE=/w/recipe.yaml \
  -e CSV_INPUT=/w/sample.csv mancube/dagron-step-csv:0.12 dagron-step-csv --check
```

```text
ok: 8 steps, compiled against /w/sample.csv
```

With a misspelt column:

```text
dagron-step-csv: CSV_RECIPE step 8: "idd" is not a column (columns here: id, email, amount, country, signup_date, status)
```

## Formats: CSV, JSON lines, Parquet

The engine works on rows of text cells; a format is only how they are read and
written. So a recipe does not say what it reads: the same recipe cleans orders
that arrive as CSV, as JSON lines or as Parquet, and writing Parquet instead of
CSV changes no step. A format conversion is a recipe of one step,
`- select: ["*"]`.

| format | suffix | read | write | options |
|---|---|---|---|---|
| CSV | `.csv`, `.tsv` (tab), anything else | ✓ | ✓ | read: `delimiter` (one character, or `tab`), `header: false` with `columns: [...]` (or `column_1`, `column_2`, …), `encoding` (`windows-1252`, `latin1`, `utf-16le`, any WHATWG label; decoded as it streams); a byte-order mark is dropped. Write: `delimiter`, `null_as` (the text a null, an empty cell, is written as: `NULL`, `\N`; the text itself is then quoted) |
| JSON lines | `.ndjson`, `.jsonl` | ✓ | ✓ | read: `columns` (else the keys of the first `sample` records, 1000, in the order they appear), `unknown: fail` (default) or `ignore` for a key that turns up later |
| Parquet | `.parquet`, `.pq` | ✓ | ✓ | write: `row_group_rows` (100,000), which is what writing holds in memory |

`null_as` changes a CSV output only. JSON lines and Parquet outputs accept it,
for a shared options string, but it does nothing there. The clean step's rows
hold no null apart from an empty cell, and those formats write an empty cell as
they always have. An export's rows do hold NULLs, and there `null_as` keeps them
apart from empty strings in every format ([dagron-step-sql](../dagron-step-sql/README.md)).

`.gz` or `.zst` after the format's suffix (`orders.csv.gz`, `events.ndjson.zst`)
compresses it, both ways, as it streams; Parquet compresses itself (snappy). A
`.json` file is read only when `format: ndjson` says it is JSON lines. The
format and options come from `CSV_INPUT_FORMAT` and `CSV_INPUT_OPTIONS`
(`'{ delimiter: ";", encoding: windows-1252 }'`), or in a step task's `with:`
as a mapping:

```yaml
with:
  input:  { url: "s3://raw/{{ ds }}/*.csv.gz", delimiter: ";" }
  output: { url: "s3://lake/orders/ds={{ ds }}/orders.parquet", row_group_rows: 50000 }
  recipe: { … }
```

An option no format takes (a misspelt one, `delimitr`) is refused by dagron when
the workflow is saved, and by the step as it starts: both read one list of
formats and options (`dagron_recipe::contract`), with a test that the step
reads every name on it. One that the location's format does not take (`delimiter`
on Parquet, `row_group_rows` on CSV) is refused by the step as it starts,
before it reads anything.

**Types at the edges.** Reading, a typed value becomes the text the casts
accept: integers as written, decimals at their scale, dates `YYYY-MM-DD`,
timestamps RFC 3339 in UTC, booleans `true`/`false`, nested values as JSON
text (JSON lines flatten nested objects to `customer.email`), a JSON number
exactly as written (`490.30` keeps its zero), and a null an empty cell.
Writing, **the recipe's casts are the output schema**: a column's type is its
last cast, where no step after the cast changes it.

| cast | Parquet | JSON lines |
|---|---|---|
| `int` | INT64 | a number |
| `decimal(N)` | DECIMAL(18, N) | a number, its N decimals kept |
| `float` | DOUBLE | a number, as written where JSON allows it (`1e5`); `.5`, `+5` by value (`0.5`, `5.0`) |
| `date` | DATE | a string |
| `timestamp` | TIMESTAMP(µs, UTC); a value with no offset is taken as UTC | a string |
| none | a string | a string |

An empty cell is null in both. A recipe whose output types matter can keep them
in `samples/<name>/expected.schema` (`amount: decimal(2)`, one column a line),
which `test` holds them to, as `expected.csv` holds the rows.

**Many files as one input.** A `*` or `?` in the last part of the input
(`/data/raw/day=18/*.csv`, `s3://raw/2026-11-18/part-*.parquet`) reads every
file or object it matches beside it, not below, in name order, as one input;
each must have the first one's columns.

**Measured** (1M rows of the evaluation's data, its recipe, median of 3,
`loadtest/declarative-etl/bench/formats.py`): every input format gives the same
output bytes. Read: CSV 1.20 s, `.csv.gz` and `.csv.zst` 1.3×, JSON lines 1.9×
in 47 MB, Parquet 2.3× in 69 MB. Written: JSON lines 1.1×, Parquet 2.0× in 81 MB
and 15 MB on disk against CSV's 38 MB, `.csv.gz` 2.3× and 11.5 MB. DuckDB reads
the Parquet with the casts' types (`BIGINT`, `DECIMAL(18,2)`, `DATE`) and the
CSV run's rows.

**What is not read yet:** a JSON document (one array or object), Excel, Avro.
Parquet is read row by row from a local file; an object is copied down to a
temporary file first and removed after.

## Object storage and credentials

URLs need the `object-store` cargo feature, which the image is built with (it
adds the cloud clients: the image is 51 MB rather than 39). Credentials come
from the environment, read as each cloud's own tools read them, so the step
needs no settings of its own:

| Store | URL | Credentials |
|---|---|---|
| S3 | `s3://bucket/key` | `AWS_*`: IRSA's web identity (`AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`), or keys; `AWS_REGION` |
| S3-compatible (MinIO, R2, Ceph) | `s3://bucket/key` | as S3, plus `AWS_ENDPOINT_URL`, and `AWS_ALLOW_HTTP=true` for a plain-http endpoint |
| Google Cloud Storage | `gs://bucket/key` | Workload Identity, or `GOOGLE_SERVICE_ACCOUNT` |
| Azure Blob | `az://container/key` | `AZURE_*`, or workload identity |
| a local file, through the same code | `file:///abs/path` | none |

On dagron, put keys in a dagron environment's secrets and give them to the task
with `value_from: { secret: … }`, or better, run the task under a service account
bound to a cloud role (workload identity) and give it no keys at all.

## What it does not do, yet

- **Not deferred.** It holds its worker while it runs, which for a file this step
  can clean is seconds.
- **No expressions.** A recipe never evaluates code or runs a command, which is
  what makes it safe to accept from people who may not run arbitrary code. Logic
  a recipe cannot express belongs in a task of its own, beside this one in the
  same workflow.
