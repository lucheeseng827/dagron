# State plans with a reviewed apply

A repository layout for rebuilding a warehouse's models after a merge, with a
data owner approving each rebuild in the console first — except the small,
clean ones the target's manifest lets through on its own. The design, and why each
piece is so, is in
[`docs/STATE_PLAN_USECASES.md`](../../docs/STATE_PLAN_USECASES.md#reviewed-apply--the-console-as-the-approval-step)
("Reviewed apply").

| File | What it is |
|------|------------|
| `.dagron/state/prod.yaml` | The **target manifest**: how each model in a plan for `prod` is rebuilt — command, env, secret names, retries, graph — and which plans need no reviewer (`auto_approve`). Written once, not beside every plan. |
| `state-graph.json` | The project graph the manifest names, `{model: [upstreams]}`. With it, every explanation says how much the plan pruned. |
| `.dagron/ci/state-prod.yaml` | The dagron-ci pipeline: plan → approval (when one is needed) → apply → verify → commit, after each merge to `main`. |
| `sample-plan.json` | What `freshet plan --sql postgres --json` prints for a change to `stg_orders` — so the commands below run with no planner. |

## Try it offline

Nothing here needs a dagron, a planner or a network. From this directory, with
`dagron-state` on your `PATH` (`cargo build -p dagron-state`, or a release):

```bash
dagron-state validate
```

```text
.dagron/state/prod.yaml: ok (target prod; planner-embed/8; graph of 5 models; plans need --sql; auto-approves up to 3 models)
```

Join the manifest with a plan, as the pipeline's `plan` job does, and explain
the result:

```bash
dagron-state envelope .dagron/state/prod.yaml sample-plan.json \
  --commit 4b4708e725f29891d22b4c96af9f0a403ff51c7c --repo github.com/acme/analytics > state-envelope.json
```

```bash
dagron-state explain state-envelope.json
```

The explanation opens with **2 of 5 models rebuild — 60% pruned**. That figure
needs the graph, which comes from the manifest, so nobody had to remember to
supply it. Under it: "A plan for `prod`, at `4b4708e725f2` in
`github.com/acme/analytics`" — the envelope's provenance, which every task of the
rebuild run carries too. Add `--restate` and it says a **restatement**, which
neither reads nor advances committed state.

Ask whether it needs a person:

```bash
dagron-state verdict .dagron/state/prod.yaml state-envelope.json
```

```text
small: 2 models, within auto_approve.max_models (3), with no warning
small
```

The word is on stdout, for the pipeline's `when:`s; the reason is on stderr. The
same plan made with `--restate` says `rebuilds` — a restatement always waits for a
reviewer — and so does any plan over 3 models, a plan with a warning its explanation
would show, a plan the planner warns about (`warnings`: a table one edit from a
model, which can leave the model that misspelled it out of the plan), and a cold
plan: one the planner made with no committed state, which rebuilds every model and
says so (`"cold": true`).

## What the manifest replaces

Before a manifest, running a plan meant building its envelope by hand: paste
the plan, retype the command, remember the ordering and the secrets. Most
mistakes enter at that step, and the console could only catch one kind — input
that is not JSON. The manifest is checked once instead, by `validate`, which
refuses:

- an unknown key, naming the nearest one — `options.secret_evn` would otherwise
  be ignored, and the rebuild would run without its password;
- a target name that does not match the file — a copied `prod.yaml` saved as
  `staging.yaml` that still says `target: prod`;
- a contract newer than this `dagron-state` reads;
- a tag dagron would refuse — `sha:abc` rather than `sha.abc`;
- a graph that does not parse, or has a cycle;
- options that do not compile, which it finds by compiling a small probe plan.

It warns about a placeholder that will not be filled: `{{ modle }}` (it
suggests `{{ model }}`) or `{{model }}`.

`envelope` then refuses anything that could not run — a plan without SQL for a
manifest that runs `{{ sql }}`, an `--env` the manifest already sets — before the
plan is uploaded and waits for a reviewer.

## In CI

Copy `.dagron/` and `state-graph.json` into your repository and fill in:

- the image (`task_defaults.docker_image`), which needs `freshet`,
  `dagron-state`, `curl`, `jq` and your object store's client;
- the state bucket (`s3://acme-data/state/prod.json`, and `prod.costs.json` beside
  it) and the jobs' access to it. `record` puts `prod.costs.json` back only over
  the version it read (S3's conditional writes, `--if-match`), and takes only a
  404 for "none yet": without `s3:ListBucket`, S3 answers a missing object with a
  403, and `record` then stops rather than start a new record;
- your dagron's address — `DAGRON_URL` in `apply`, `verify` and `record`, and the two
  `defer.http` URLs in each of `apply` and `verify` —
  and the `state_api_authorization` secret in the `warehouse-prod` environment,
  holding `Bearer <a dagron token>` whole (the poll sends it as it is stored);
- the approvers (`group:data-owners`), and the manifest's `auto_approve` — or
  leave it out, and every rebuild is reviewed;
- the manifest's `SQL_DSN` and `WAREHOUSE_PROD_PASSWORD` secret. `plan` gives the check
  the same connection: whichever of `SQL_DSN`, `SQL_USER`, `SQL_PASSWORD`,
  `SQL_TOKEN_TYPE` and `SQL_TIMEOUT_SECS` the manifest sets, in `env` or `secret_env`;
- the check's `exclude`, in `plan`, for columns of a type that is not compared (an array,
  JSON). One that turns up later is added there too: a merge that changes the pipeline's
  file runs it, and plans the model again.

Check the pipeline before pushing it:

```bash
dagron-ci validate .dagron/ci/state-prod.yaml
```

The pipeline needs dagron-api's Postgres build — an approval that binds an
artifact is checked against its artifact index — an engine that offers the
artifact API (`DAGRON_ARTIFACT_API_URL`), and an engine allowed to poll your
dagron for `apply`'s and `verify`'s parks: `defer.http` refuses private addresses, so
a dagron-api inside the cluster goes in `DEFER_HTTP_ALLOW_HOSTS`. `verify` needs a
dagron-api whose `GET /api/state/contract` names a `check_contract`, a
`dagron-step-sql` that knows `PARITY_EXCLUDE` and `PARITY_PARTITIONS`, and a `freshet` with
`--check`, `--owe` and `--committed-in`.

When a merge changes a model, `plan` decides whether the plan needs a person.
A `small` one goes straight to `apply`. Any other waits at `review`, in the
console under **State plans → Pending**: open it, read what rebuilds and the
exact command and env it runs with, and approve. The approval covers those
bytes and the check's (`state-check.json`, which that page does not show: open it from
the run's artifacts), and nothing else. Either way `apply` decides again on the bytes it
fetched, refuses them unless they match the digest that verdict calls for,
submits them, and parks on the rebuild run — no worker waits for it. `commit`
advances `prod`'s state once the rebuild has succeeded and `verify` has shown its
tables equal.

Just before it submits, `apply` has `prod`'s state owe the models that the plan
rebuilds (`freshet plan --owe`), and `commit` settles that. In between, the tables may
hold the merge's rows, which the committed state knows nothing of. So where the rebuild
stops half way, or `verify` fails, the next plan rebuilds those models whatever their SQL
is by then: **a revert puts the tables back**, and does not find that nothing is to do.

Each write of that state names the plan it was made for, in the object's metadata. The failed
jobs of a CI run that stopped can be rerun later, and go on where it stopped, but only while
the state is still the one it left. Once a later merge has been applied, `apply` and `commit`
refuse and say that prod's state has moved. Nothing is left to do then: that merge's plan had
what this one owed. **Do not rerun every job of the older run**: that plans its commit again,
as if it were `main`'s, and puts `prod` back to it. Do so only where its commit is `main`'s
latest still, and it was an older run that wrote the state.

`verify` asks whether the rebuild landed: for each model it rebuilt, over the
partitions the plan named, it runs the model's SQL again and compares the result with
the table, as a run of its own (`state-check-prod`), and parks on it. `plan` made what
it compares (`freshet plan --check`) and `review` approved it with the envelope. When a
table differs:

- `commit` does not run, so `prod`'s state still owes the models, and the next plan
  rebuilds them, a revert's too. `record` runs all the same.
- The check run's failed tasks name the models. The first in the plan's order is the one
  to look at. Its `parity.json`, among that run's artifacts, has both sides' row counts
  and checksums.
- Rerunning the CI run's failed jobs makes every comparison again. That is the answer to
  a warehouse that did not reply.
- A table that is really different needs its rebuild again, **with every model that reads
  it**: they were rebuilt from what it held, so they are wrong too, and were shown equal
  because their SQL was run on that same table. Rerun every job of the CI run
  (`dagron-ci rerun RUN --all`), which plans, asks for its approval and rebuilds anew; or
  let the next merge do it, and do so if there has been one since.

A partition with no row on either side is equal, so each task's output names those of the
plan's that have none: a day the source never got, or one whose key is written another way.

It does not show that the SQL is right, since both sides run the same SQL. It costs one
more computation of what was rebuilt. An input that changed after the rebuild is a
difference as well: where a source is loaded all day, have `commit` wait for `apply` in
place of `verify`, which then still reports and holds nothing back. A view and a model
rebuilt by `merge` cannot be judged this way: `verify`'s log lists them. A plan of views
alone has nothing to compare, and `verify` says so and succeeds.

`record` adds what the rebuild took to `prod`'s `costs.json`: dagron stamps when
each task began and ended, `dagron-state costs` reads the run back into a run of
each model, in seconds, and `freshet cost record` writes them. `plan` fetches the
file before it plans, so the next plan prints a measured estimate beside the rate
card. A cache hit, or a model the rebuild did not finish, is not recorded, and the
job's log says so. A rebuild is recorded once, and a run recorded by hand between
`record`'s read and its upload fails the upload rather than being lost.

Keep `.dagron/` behind code owners: the manifest's `auto_approve` and the
pipeline's gate are both in it, and a merge can loosen either.

## Restating partitions

Data corrected under SQL that did not change moves no fingerprint, so no merge
plans it. Ask for it by hand — the same pipeline, reviewed and applied the same
way, with no commit:

```bash
dagron-ci run --remote --repo github.com/acme/analytics --ref refs/heads/main \
  --pipeline state-prod \
  --input restate_model=fct_events --input restate_partitions=2026-09-01,2026-09-02
```

The `plan` job runs `freshet restate` for that model and those partitions, and
the plan waits under **State plans → Pending** as a *Restatement for prod*. Once
it is approved, applied and verified, the run ends: a restatement's run has no `commit`
job, so committed state is untouched. For the same reason `plan` refuses to restate a model
with a change that `prod` does not have yet, one that was rejected, say, or that `prod`'s
state still owes a rebuild (`freshet restate --committed-in`). Apply the change first, or
revert it. A restatement that stopped half way goes on when its failed jobs are rerun, unless
`prod`'s state has moved since, by a merge of other models even: then dispatch it again, at
`main`. Rerunning every job of its run would plan the commit it was made at, and leave a model
that came later with rows of the old data. Until it is done, some of its models are restated
and some are not.
`verify` reads the restated partitions, and a model that has to be rebuilt whole beside them
is read whole.
