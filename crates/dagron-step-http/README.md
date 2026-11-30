# dagron-step-http — extract records from an HTTP API, declaratively

The extract half of `extract → clean`, for the commonest hand-written extract:
a JSON API, paged through. A pipeline ships a spec, not a script: where the API
is, how to authenticate, where the records are in each response, and how to page.
The records land as JSON lines where the clean step (`dagron-step-csv`) reads
them, written by the code it reads them with (`dagron-files`).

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

`step: http-extract` (or `http-extract@1`, pinning what `with:` means) is a step
dagron knows: it supplies the command and the image (this release's
`mancube/dagron-step-http`, or the operator's `DAGRON_STEP_HTTP_IMAGE`), and
checks `with:`, the spec below, by the step's own rules when the workflow is
saved, synced or run: a misspelt key, a token where a variable's name goes, or
a credential header is refused before any task exists. `output` is required
there, and `HTTP_EXTRACT`, `HTTP_EXTRACT_FILE` and `HTTP_OUTPUT` are refused
beside `with:`. The credential is the variable `auth` names, from a secret in
the task's `env:`.

`{{ ds }}` and the workflow's parameters are filled in by dagron before the step
reads the spec, value by value, so a day's window is `params: { updated_since:
"{{ ds }}" }` and a backfill is a run with another `ds`. A parameter is filled
in as text: a number or a flag holding one is read from it, but one cannot be
the whole of `auth` or `paginate`, or a key of them, which is refused when the
workflow is saved. A parameter cannot add keys to `with:`, but one in `url` decides where the credential goes, and one in
`auth` (`bearer`, `header`, `value_from`) which of the task's variables is sent
as the credential: any of them, `SQL_PASSWORD` or the lake's keys included. Pin
each such parameter to its one value with the workflow's `param_schema`
(`enum`), as `examples/etl/declarative/extract/shop_daily.yaml` does for the
URL, so a run cannot choose either.

The same spec runs as an ordinary task too, as YAML text in `HTTP_EXTRACT`:

```yaml
  - name: extract
    docker_image: mancube/dagron-step-http:0.12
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

Spliced into that YAML as text, a parameter passed with a run could add keys of
its own: there, hold every parameter to its shape (`ds: { pattern:
'\d{4}-\d{2}-\d{2}' }`).

## The spec

| Key | Meaning |
|---|---|
| `url` | the first page, `https://` (or `http://`, below) — **required**. A user or a password in it (`https://user:pass@…`) is refused: the credential goes in `auth` |
| `params` | query parameters, added to the URL's own. Quote a value whose text matters (`'1.10'`, `'007'`): YAML reads an unquoted number as a number, and a float with a decimal point is refused for that reason |
| `headers` | request headers (`Accept`, an API version), each name and value checked before any request. Never a credential: `Authorization`, `Proxy-Authorization`, `Cookie`, and a name with `api-key`, `token`, `secret` or `password` in it are refused (best effort: the name, not the value), and go in `auth` |
| `auth` | `{ bearer: VAR }` (`Authorization: Bearer $VAR`) or `{ header: X-Api-Key, value_from: VAR }`. `VAR` is a variable the task is given, from a dagron secret (`value_from: { secret: … }`), named in upper snake case; the spec names it and never holds the credential. What looks like one (not upper snake case, or a long run of letters and digits) is refused without being printed back; best effort, so keep keys out of `params` too. Over plain `http://` a credential goes only to loopback (`localhost`, `127.0.0.1`, `::1`); elsewhere it is refused, unless `allow_plain_http: true` says the network is trusted, and then warned about |
| `allow_plain_http` | `true` lets a credential go over plain `http://` to a host that is not loopback (default `false`) |
| `records` | where the list of records is in each response: keys and list indexes, `data.orders`, `results.0.items`. Omitted: the body is the list. Each record is a JSON object. A first page with nothing at that path fails the run (a mistyped path would otherwise land an empty file as the whole extract); `null` there, or a later page without it, is no more records |
| `paginate` | omitted: one request. Else one of the forms below |
| `max_pages` | the most pages of records one run may fetch (default `1000`); past it the run fails rather than page forever. Number and offset paging may ask for one more, the empty page that ends them |
| `max_page_bytes` | the most bytes one page's body may have (default 64 MiB); a page past it fails the run, and is never read past the cap. An error response (a 429, a 5xx) is not a page: its first 64 KiB are read for the message, whatever its size, and it is retried as any other |
| `output` | where the records land, a path or an `s3://`, `gs://`, `az://` or `file://` URL ending `.ndjson` or `.jsonl` (then `.gz`/`.zst`). `HTTP_OUTPUT` replaces it |
| `timeout_secs` | each request's deadline, at least `1` (default `30`). Connecting has 10 s of it at most |
| `retries`, `backoff_ms` | how often a page is retried on a 429, a 5xx or a failed connection (default `5`), and the first wait (default `1000` ms, doubling, at most 60 s; a `Retry-After`, in seconds or as a date, is waited as asked up to 300 s and never less than the backoff, so a `0` does not retry at once; one past 300 s fails the run at once rather than retry early and spend the retries). A certificate the step does not trust fails at once: it would fail alike on every try |

An unknown key is refused, so a misspelt `paginate` does not quietly fetch one page.

### Pagination

| Form | Asks for | Stops when |
|---|---|---|
| `page: { param: page, start: 1 }` | `page=1, 2, …` | a page has no records |
| `offset: { param: offset, size_param: limit, size: 100 }` | `offset=0`, then past the records received so far (and `limit=100` on each; leave both out for the API's own page size) | a page has no records |
| `cursor: { from: meta.next_cursor, param: cursor }` | the first page, then `cursor=<the body's meta.next_cursor>` | the body has no cursor there (absent, `null`, `""` or `false`) |
| `next_url: links.next` | the URL at that path in the body (relative to the page, where it came from after any redirect) | there is none (absent, `null`, `""` or `false`) |
| `link: true` | the `Link` header's `rel="next"` (RFC 8288: several `Link` fields are read as one list; a comma or a semicolon inside a target, or inside a quoted parameter, is part of it; a link's first `rel` is its own, and a link with an `anchor`, about another resource, is passed over) | there is none |

A page that asks for a URL already fetched fails the run, as a loop. A success with
no body (a `204 No Content`) is the end, whatever the form: no records, and no next
page.

Number and offset paging end on an empty page. An API that answers a page past
the end with an error (a 400, a 404) rather than an empty list fails the run, and
nothing is committed: page it by `cursor`, `next_url` or `link` if it offers one.

Offset paging ends on an empty page, never on a short one: an API that caps its
pages below the `size` asked for (50 when 100 was asked) sends short pages all the
way through, and stopping at the first would land part of the data as all of it.
That costs one request more than the last page.

**No proxy for plain http to this machine.** An `http://` API on loopback is
reached directly, never through a proxy from the environment (`HTTP_PROXY`): the
credential would reach the proxy in the clear. Every `https://` API, loopback
included, and every other host use the environment's proxy (TLS runs to the API
through it); `NO_PROXY` says where one is not wanted.

**The API's own origin only.** A next page (`next_url`, `link`) and a redirect are
followed only on the first URL's scheme, host and port. One that points elsewhere
fails the run: followed, it would be sent the credential, and could point the step
at an address inside the cluster. A key in the query string (`params`) is kept out
of the step's messages, which show a URL without its query.

## What a run does

* **Each record as the API sent it.** One record a line, its text kept: key order,
  numbers as written (`490.30` keeps its zero), string escapes; only the whitespace
  between tokens is dropped. A body that is not UTF-8, as JSON is, fails the page
  rather than land altered. The clean step reads JSON lines, flattening nested
  objects to `customer.email`, and writes Parquet if that is what the lake wants.
* **Whole or not at all.** The output is opened before the first request, so an
  output the step cannot write is refused before the API is asked anything (an
  object store's bucket and credentials are first used by the first part uploaded). A local
  file is written beside its target and renamed into place after the last page; an
  object is a multipart upload completed only then. A page that fails (a 4xx, retries
  run out, a body that is not JSON or not UTF-8, records that are not where `records:` says), a
  run past `max_pages`, or a stop (SIGTERM: seen while a page is on its way, while
  waiting to retry, and once more before the output is published) leaves nothing at
  the output. The completion itself failing is the exception: an object store may
  have completed it all the same, its answer lost, so after such an error check the
  target. One the store did refuse can leave its parts behind, billed until removed:
  give the lake's bucket a rule that removes incomplete multipart uploads after a
  day (S3's and GCS's `AbortIncompleteMultipartUpload`; Azure discards uncommitted
  blocks itself, after 7 days).
* **The credential is masked.** An error quotes the start of the API's
  body, and an API that reflects the request's headers back would quote the
  credential: it is masked (`***`) in every message. As dagron's own redactor,
  not a credential under 4 characters, which would mask words. A header credential
  (`auth.header`) is marked sensitive, as a bearer token is.
* **One line on stdout** at the end, for a `when:` to gate on:
  `{"pages":3,"records":250,"output":"s3://…"}`. Retries are said on stderr.

Exit codes: `2` for a spec or a configuration that cannot run (the spec, the URL,
the output's format, the credential's variable: all checked before any request),
`1` for the API or the output failing, `128 + signal` when stopped.

## Configuration

| Variable | Meaning |
|---|---|
| `DAGRON_STEP_WITH` | a `step: http-extract` task's `with:`, the spec as JSON, which dagron fills; the three below are refused beside it |
| `HTTP_EXTRACT` | the spec, YAML — or `HTTP_EXTRACT_FILE`, a file holding it |
| `HTTP_OUTPUT` | where the records land, in place of the spec's `output` |
| the variable `auth` names | the credential, from a dagron secret |

The spec is parsed and checked by `dagron-extract`, a crate with no I/O in it,
which dagron-core checks a step task's `with:` by: the step and dagron read it
by the same code.

## Features

Lean by default (local outputs). `object-store` lands records at `s3://`, `gs://`,
`az://` and `file://` URLs; `compression` writes `.gz` and `.zst`. The image is
built with both.
