# dagron HTTP extract step (`mancube/dagron-step-http`)

**A dagron task that pages through a JSON API and lands its records as JSON lines. One image for every API extract: a pipeline ships a YAML spec, not a script.**

- **Image:** `mancube/dagron-step-http` — a Rust binary on **distroless/cc** (no shell, no package manager), runs as **nonroot** (uid 65532).
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** fetches every page, lands one file and exits · **no ports**
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron (`crates/dagron-step-http`) · Apache-2.0

## Where it fits

This image is one of the steps inside a task: it pages through a JSON API and lands the records as a file.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## Use it

As a step dagron knows, `step: http-extract`: dagron supplies this image and the command, and checks the spec in `with:` when the workflow is saved. The credential comes from a dagron secret:

```yaml
- name: extract
  step: http-extract
  env:
    - { name: SHOP_API_TOKEN, value_from: { secret: SHOP_API_TOKEN } }
  with:
    url: https://api.shop.example/v1/orders
    params: { updated_since: "{{ ds }}", per_page: 100 }
    auth: { bearer: SHOP_API_TOKEN }
    records: data.orders
    paginate: { cursor: { from: meta.next_cursor, param: cursor } }
    output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.ndjson
```

Or name the image as an ordinary task's `docker_image`, with the spec as YAML in `HTTP_EXTRACT`:

```yaml
- name: extract
  docker_image: mancube/dagron-step-http:0.13
  command: ["dagron-step-http"]
  env:
    - { name: SHOP_API_TOKEN, value_from: { secret: SHOP_API_TOKEN } }
    - name: HTTP_EXTRACT
      value: |
        url: https://api.shop.example/v1/orders
        auth: { bearer: SHOP_API_TOKEN }
        records: data.orders
        paginate: { cursor: { from: meta.next_cursor, param: cursor } }
        output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.ndjson
```

Then clean what it landed with `mancube/dagron-step-csv`, which reads JSON lines.

## What it does

- **Pagination:** by page number, offset, a cursor in the body, a next URL in the body, or the `Link` header; up to `max_pages`.
- **Retries:** a 429 or a 5xx with backoff (and `Retry-After`); a 4xx fails at once.
- **Each record as sent:** one JSON line per record, its key order, number text and escapes kept.
- **Whole or nothing:** the file, or the object's multipart upload, appears only once the last page is in; a failed or stopped run leaves nothing.
- **Gate on it:** one line of JSON on stdout, `{"pages":3,"records":250,"output":"…"}`.

Outputs: a path, or `s3://`, `gs://`, `az://`, `file://`; `.ndjson`/`.jsonl`, plain or `.gz`/`.zst`. Full reference: `crates/dagron-step-http/README.md`.
