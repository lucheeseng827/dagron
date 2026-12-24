# dagron CSV step (`mancube/dagron-step-csv`)

**A dagron task that cleans a CSV with a YAML recipe written in the workflow. One image for every cleaning pipeline: a pipeline ships a recipe, not an image of its own.**

- **Image:** `mancube/dagron-step-csv` — a Rust binary on **distroless/cc** (no shell, no package manager), runs as **nonroot** (uid 65532).
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** cleans one file and exits · **no ports**
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron (`crates/dagron-step-csv`) · Apache-2.0

## Where it fits

This image is one of the steps inside a task: it cleans one data file by a recipe kept in the workflow.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## Use it

Name the image as the task's `docker_image`; the recipe is in `CSV_RECIPE`:

```yaml
- name: clean
  docker_image: mancube/dagron-step-csv:0.13
  command: ["dagron-step-csv"]
  env:
    - { name: CSV_INPUT,  value: "/data/orders_raw.csv" }
    - { name: CSV_OUTPUT, value: "/data/clean/orders.csv" }
    - name: CSV_RECIPE
      value: |
        version: 1
        steps:
          - rename:    { Email: email }
          - transform: { "*": trim, email: lower }
          - filter:    { id: not_null, email: "*@*.*" }
          - cast:      { id: int, amount: decimal(2), signup_date: date }
          - dedupe:    [id]
```

Or copy the binary into an image a task already runs:

```dockerfile
FROM your-task-image:1.2.3
COPY --from=mancube/dagron-step-csv:0.13 \
     /usr/local/bin/dagron-step-csv /usr/local/bin/dagron-step-csv
```

## What it gives you that a script does not

- **A misspelt column fails in milliseconds, before any row is read**, naming the step and the columns that exist. `dagron-step-csv --check` finds it in CI.
- **Local paths or object storage**: `CSV_INPUT` and `CSV_OUTPUT` take `s3://`, `gs://` and `az://` URLs, streamed both ways, with credentials from the environment (IRSA and workload identity included).
- **No partial output.** A failed or stopped run leaves no file, and no object: an upload completes only after the last row.
- **Memory follows the dedupe keys, not the file:** 5M rows in 169 MB, and 1M rows under a 256 MB limit.
- **The task's output column gets one JSON line** of rows in, rows out, and rows dropped by reason.

For whoever writes a recipe: `dagron-step-csv init --sample FILE` drafts one from a sample, `preview` shows what each step drops, and `test` holds each pipeline's recipe to its expected output.

Steps: `rename`, `select`, `drop`, `transform` (trim, lower, upper), `replace` (whole values, substrings, or a regex), `filter` (null / not_null, wildcards, comparisons, in / not_in), `cast` (int, decimal(N), float, date, timestamp), `derive` (new columns from text and other columns), `split` and `dedupe`; `CSV_REJECTS` keeps every dropped row with the step and the reason. It reads and writes CSV (any delimiter, encoding, with or without a header), JSON lines and Parquet, `.gz` and `.zst` compressed, and a wildcard reads many files as one input; the recipe's casts type a Parquet or JSON-lines output. The full reference is in the source repository's `crates/dagron-step-csv/README.md`.

## Tags

| Tag | What |
|---|---|
| `latest` | newest release |
| `0.13` | floating minor — newest `0.13.x` |

Pin in production — pick the newest published tag rather than copying a version from this page, which ages. The recipe language is versioned too (`version: 1`): a step that does not read a recipe's version refuses it rather than guessing.

> Tags exist from **0.12.0**.
