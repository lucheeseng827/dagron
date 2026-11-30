# dagron-step-connector — a SaaS source, read by an existing connector

The extract half of `extract → clean` for SaaS products (HubSpot, GitHub,
Salesforce, …). Writing connectors one by one is a maintenance sink, so dagron
runs one that exists, in its own image, unchanged: an Airbyte source, as
Airbyte publishes it. This binary is the adapter dagron installs into that
image. It speaks Airbyte's protocol to the connector and lands each stream it
reads as JSON lines, where the clean step (`dagron-step-csv`) reads them.

```yaml
  - name: extract_stripe
    step: connector
    docker_image: airbyte/source-stripe:7.1.0      # the connector, as published
    env:
      - { name: STRIPE_API_KEY, value_from: { secret: STRIPE_API_KEY } }
    with:
      config:                                       # the connector's own config
        account_id: acct_1234
        client_secret: { from_env: STRIPE_API_KEY }
        start_date: "{{ ds }}T00:00:00Z"
      streams: [charges, customers]
      output: "s3://lake/raw/stripe/ds={{ ds }}/"   # charges.ndjson, customers.ndjson
```

`step: connector` (or `connector@1`) is a step dagron knows. The task names the
connector's image (`docker_image`, which it must). dagron gives the task the
adapter as its command, `/dagron/bin/dagron-step-connector` (which runs in place
of the image's own entrypoint, on Docker as on Kubernetes), and asks for it as
a tool of the task's workspace (`tools: [connector]`). The executor's init
container installs it from `DAGRON_CI_EXEC_IMAGE`, the same way it installs the
CI step runner: a static binary, read-only at `/dagron/bin`, beside the image's
own files, whatever the image's libc. So the step runs on the Docker or
Kubernetes executor with `DAGRON_CI_EXEC_IMAGE` set. A task that asks for the
adapter where nothing installs it is refused, saying so.
`examples/etl/declarative/extract/saas_faker.yaml` extracts and cleans
Airbyte's faker source, which needs no account.

## The spec

| Key | Meaning |
|---|---|
| `config` | **required**. The connector's own config, as its documentation gives it, with each credential written `{ from_env: VAR }`: the adapter fills it from the variable, which the task is given from a dagron secret |
| `streams` | **required**. The streams to read, by name, as the connector's `discover` lists them |
| `output` | **required**. Where the streams land, ending in `/` (a path, or an `s3://`, `gs://`, `az://` or `file://` URL): each as `<stream>.ndjson`, one record's data a line |
| `state` | a file (path or URL, not under `output`) where the connector's state is kept between runs: only the rows since the last run are read (see below). Unset, each run reads everything from the config's start date |
| `protocol` | `airbyte` (the default, and the one built; Singer is not yet) |
| `command` | the connector's argv (`[python, /airbyte/integration_code/main.py]`), where the image's `AIRBYTE_ENTRYPOINT` is not the one to run, or needs a shell's quoting: `AIRBYTE_ENTRYPOINT` is split at whitespace, no quotes read |
| `max_bytes` | the most the streams land together (default 10 GiB); past it the run fails and lands nothing |
| `log_stray` | `true` to pass on the lines the connector prints on stdout that are no message (default `false`: counted, not passed on; see below). For debugging a connector |

An unknown key is refused. A `{{ … }}` placeholder is plain text where it
stands, a date in the config included (`start_date: "{{ ds }}T00:00:00Z"`, the
first form of "only the new rows"). A credential cannot come from a parameter,
which is no secret.

## Credentials

- **Never in the spec.** A literal value (or a list of them) under a config
  key that names a credential (`client_secret`, `api_key`, `password`,
  `refresh_token`, a key ending in `_token` or `_secret`, …, in camelCase too:
  `clientSecret`) is refused when the workflow is saved, without echoing it. When it runs, the connector's own `spec` says which
  fields are secrets (`airbyte_secret`, in a `oneOf` of auth choices too), and
  a value written out in any of them is refused before the connector is asked
  anything else.
- **Kept out of sight.** The filled config is written to a file only the
  adapter may read, in a directory of its own that is removed when it ends.
  Every credential is masked (`***`) wherever the connector's logs or stderr
  say it: as it is, each line of one of several (a PEM key), JSON-escaped,
  percent-encoded, and, in one that is JSON (a service account's), each value
  under a key that names a credential. A credential under 4 characters, or
  a line of one under 8 (a PEM key's last), would mask ordinary text masked
  wherever it appears, so it is masked where it stands as a whole token: no
  letter or digit runs on from its own at either edge (`key=abc`, `"abc"`, a
  line that is `Ab==`), but not inside a longer word (`abcdef`). Not masked:
  a credential of one character, or a form with no letter or digit (it would
  mask every `a`, every brace), nor any other form of one (base64, say).
- **Stray prints are not passed on.** A line the connector prints on stdout
  that is no message (a debug print, at `spec`, `check`, `discover` or
  `read`) may hold a record's data, and masking hides only credentials. So
  such lines are counted, and the count said (`the connector's read printed
  2 lines on stdout that are no message (63 bytes): not passed on`), not
  passed on. `log_stray: true` passes them on, each to its first 4 KiB with
  credentials masked, for debugging a connector: whatever such a line holds
  in those 4 KiB is then in the task's log. A line that starts as a JSON
  object with a key (`{"`) but is not JSON is taken for a message cut short,
  whatever order its keys came in: it fails the run (at each step) and is
  never passed on. A stray print of that shape fails it too; a Python dict as
  Python prints one (`{'a': 1}`) does not. The connector's stderr and its
  `LOG` messages, its own logs, are passed on, masked.
- **Kept from the connector's environment.** The connector runs with the
  task's environment except: the variables its credentials came from (it reads
  them from the config), dagron's own (`DAGRON_*`, this step's
  `DAGRON_STEP_WITH` among them), and the lake's credentials (`AWS_*`,
  `AZURE_*`, `GOOGLE_*`), which the adapter uses for the outputs and the
  connector has no need of (an Airbyte connector takes its own, a service
  account's included, in its config). Every other variable reaches it: the
  environment is not cleared, since an image's own variables (`PATH`,
  `PYTHONPATH`, `JAVA_HOME`, its connector's settings) are what it runs by
  and cannot be told from the task's. The connector is code from elsewhere
  running in the task's container, so give the task the connector's
  credentials and the lake's, and nothing more.

## What a run does

1. **`spec`**, to learn which config fields are secrets.
2. **`check`** with the config. A `FAILED` status fails the run (exit 1),
   with the connector's reason, masked: a credential it refuses is said here,
   in its own words, not as a failed `discover`. It can be the network as
   well as the credential, so a retry may help.
3. **`discover`** with the config, for the streams. Each stream asked for
   must be one of them (a misspelt one is refused, with the list). It is read
   `full_refresh` where the stream offers it, else `incremental` from no
   state, which reads it all. With `state`, a stream that offers
   `incremental` and has a cursor is read so (below).
4. **`read`**, with the config and the catalog of the streams asked for:
   - **`RECORD`:** its `data` goes to its stream's output, as the connector
     wrote it: not re-serialized, so a number past what a float holds and the
     order of its keys are kept. A record whose `data` is not an object fails
     the run.
   - **`LOG`, and the connector's stderr:** passed on, masked.
   - **`TRACE` error:** fails the run with what the connector said.
   - **A record of a stream not asked for:** fails it too.
   - **A line that is not a message:** counted, not passed on (above).
   - **A line past 64 MiB** (no record or catalog is that big): fails the
     run, before more of it is read. A stderr line past 1 MiB is dropped, and
     said to be.

The streams are published once the read has ended well, each whole (a local
file renamed into place, an object a multipart upload completed), one after
another. A read that does not end well publishes none (the output's directory,
made when the step first checks it can write there, before the connector is
asked anything, may be left, empty): a connector that fails, a cap passed, or
a stop (SIGTERM, how dagron cancels, which stops the connector
too, in a process group of its own, so a wrapper entrypoint's children with it)
leaves nothing. A stream with no records lands an empty file. A commit that
fails partway (the store failing) leaves those before it published, which the
failure names; on an object store, whether the one that failed took is not
known (a store can complete a commit whose answer is lost), and the failure
says to check it. A retry that succeeds publishes them all, so a downstream
task reads the streams only when this one succeeded. A completion the store itself refuses can leave the upload's parts behind,
billed until removed: give the lake's bucket a rule that removes incomplete
multipart uploads after a day (S3's and GCS's `AbortIncompleteMultipartUpload`;
Azure discards uncommitted blocks itself, after 7 days).

The connector runs in the task's workspace, `/workspace`, not its image's
`WORKDIR`: an entrypoint given by a relative path is given in `command:` by its
absolute one (an Airbyte image's `AIRBYTE_ENTRYPOINT` is absolute). One line of
JSON on stdout, for a `when:` to gate on:
`{"records":80,"bytes":27202,"output":"…/","streams":{"products":40,"users":40}}`.

Exit codes: `2` for a spec or a configuration that cannot run (a variable unset,
a secret written out, a stream the connector has not, no `AIRBYTE_ENTRYPOINT`),
`1` for the connector or the output failing, `128 + signal` when stopped.

## Only the new rows: `state`

```yaml
    with:
      config: { …, start_date: "2024-01-01T00:00:00Z" }   # where the first run starts
      streams: [charges, customers]
      output: "s3://lake/raw/stripe/ds={{ ds }}/"
      state: "s3://lake/state/stripe.json"                # kept between runs
```

- **Before the read:** the step checks it can write the file (as it checks
  `output`), and reads it. None there yet is the first run: everything from
  the config's start date. A file that is no connector's state (not a JSON
  list or object) is refused (exit 2): remove it to read from the start.
- **The read:** the state is given to the connector (`--state`). Each stream
  that offers `incremental` and has a cursor (its default, or the source's
  own) is read so, from where the last run ended; the others as without
  (full refresh). So each run's `output` holds the rows since the last run,
  not a snapshot.
- **After:** the last `STATE` the connector gave for each stream (or its
  global state, or a legacy one) is written to the file, over what it held (a
  stream not read this run keeps its own), once every stream has landed. A
  run that fails, or is stopped, before then leaves it as it was, so a retry
  reads the same rows again (and replaces whatever of them it landed). A
  state the next run could not read (past 16 MiB) fails the run before any
  stream is committed. A state write that fails after the streams landed
  fails the run (exit 1), saying so; on an object store whether it took is
  not known (a store can complete a write whose answer is lost), so look at
  the file before a retry: if it was saved, a retry into the same output is
  refused (below), and the rows are in place. A connector that gives no state
  leaves the state as it was, saying so, its run's output recorded all the
  same (a first run's with `"state": null`). The file holds the connector's state and
  the output of each run that landed with it (`{"dagron_connector_state": 1,
  "outputs": ["…/", …], "state": …}`); a file of a connector's state as it
  is (one exported from elsewhere) is read as one to start from.
- **A re-run into an output a run with this state landed** is refused
  (exit 2), the same day or an earlier one, however the output is spelt: it
  would read on from the state, and replace that output's rows with fewer,
  which would then be nowhere. To read that window again, put back the state
  from before it (a versioned bucket keeps them; its list of outputs goes
  back with it), or remove the file to read from the start.
- **One run at a time per state file.** Two workflows sharing one would each
  read on from the other's; two runs of one workflow at once (a backfill
  beside the schedule) both read the same state, and the later save wins:
  rows read twice, under each run's output, none lost. A global state (a
  database's change log) is kept alone: the protocol has a source give one
  kind, and a global state holds its streams' own.

## Configuration

| Variable | Meaning |
|---|---|
| `DAGRON_STEP_WITH` | a `step: connector` task's `with:`, as JSON, which dagron fills; the two below are refused beside it |
| `CONNECTOR_SPEC` | the spec, YAML, for an ordinary task — or `CONNECTOR_SPEC_FILE`, a file holding it |
| `AIRBYTE_ENTRYPOINT` | the connector's command, which an Airbyte image sets itself |
| the variables `from_env` names | the credentials, from dagron secrets |

## Building and testing

Lean by default (local outputs); `object-store` lands streams at `s3://`,
`gs://`, `az://` and `file://` URLs. The `dagron-ci-exec` image builds it
static (musl), with `object-store`, and installs it with `install --with
connector`. The tests run the adapter against a fake Airbyte source
(`tests/fake_source.py`, `python3`, skipped without one): streams landed, the
config filled and masked (a short credential as a token), a `check` that fails,
stray prints counted (and passed on with `log_stray`), a state file read on
from and saved (and left as it was by a run that fails, or gives none), the
catalog's sync modes, the environment withheld, every failure and a stop landing nothing.
`scripts/connector-real-image.sh` holds it to a real connector, in CI
(`.github/workflows/dagron-connector-airbyte.yml`): the static adapter run
inside `airbyte/source-faker:7.2.4` as published, as dagron runs it, through
a first run (streams landed, state saved), the next (read on from the state),
a re-run into the first day (refused) and a config faker refuses (failed at
`check`). It was also run by hand (November 2026) inside
`airbyte/source-stripe:7.1.0` (low-code) from `/workspace`, through `spec`
and `discover` to a `read` the API refused, nothing landed. What else
works and does not, and the connectors' licences:
[docs/CONNECTORS.md](../../docs/CONNECTORS.md).
