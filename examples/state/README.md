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
| `.dagron/ci/state-prod.yaml` | The dagron-ci pipeline: plan → approval (when one is needed) → apply → commit, after each merge to `main`. |
| `sample-plan.json` | What `freshet plan --sql postgres --json` prints for a change to `stg_orders` — so the commands below run with no planner. |

## Try it offline

Nothing here needs a dagron, a planner or a network. From this directory, with
`dagron-state` on your `PATH` (`cargo build -p dagron-state`, or a release):

```bash
dagron-state validate
```

```text
.dagron/state/prod.yaml: ok (target prod; planner-embed/7; graph of 5 models; plans need --sql; auto-approves up to 3 models)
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
would show, and a cold plan: one the planner made with no committed state, which
rebuilds every model and says so (`"cold": true`).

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
- the state bucket (`s3://acme-data/state/prod.json`) and the jobs' access to it;
- your dagron's address — `DAGRON_URL` and the two `defer.http` URLs in `apply` —
  and the `state_api_authorization` secret in the `warehouse-prod` environment,
  holding `Bearer <a dagron token>` whole (the poll sends it as it is stored);
- the approvers (`group:data-owners`), and the manifest's `auto_approve` — or
  leave it out, and every rebuild is reviewed;
- the manifest's `SQL_DSN` and `WAREHOUSE_PROD_PASSWORD` secret.

Check the pipeline before pushing it:

```bash
dagron-ci validate .dagron/ci/state-prod.yaml
```

The pipeline needs dagron-api's Postgres build — an approval that binds an
artifact is checked against its artifact index — an engine that offers the
artifact API (`DAGRON_ARTIFACT_API_URL`), and an engine allowed to poll your
dagron for `apply`'s park: `defer.http` refuses private addresses, so a
dagron-api inside the cluster goes in `DEFER_HTTP_ALLOW_HOSTS`.

When a merge changes a model, `plan` decides whether the plan needs a person.
A `small` one goes straight to `apply`. Any other waits at `review`, in the
console under **State plans → Pending**: open it, read what rebuilds and the
exact command and env it runs with, and approve. The approval covers those
bytes and nothing else. Either way `apply` decides again on the bytes it
fetched, refuses them unless they match the digest that verdict calls for,
submits them, and parks on the rebuild run — no worker waits for it. `commit`
advances `prod`'s state once the rebuild has succeeded.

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
it is approved and applied, the run ends: a restatement's run has no `commit` job,
so committed state is untouched.
