# State plan use cases — Analytics Engineering, Data Platform, DS/ML, SRE

> How dagron's `state` surface (`dagron-state` + the console's **State plans** tab)
> solves real "what does this SQL change actually rebuild" problems.
> 27 cases across five roles, each mapped to the exact mechanism — plus a reviewed
> apply that puts a person between plan and run, with the console as the approval
> step ([Reviewed apply](#reviewed-apply--the-console-as-the-approval-step)).

A **state plan** is "given a SQL change, rebuild the minimal set of models — and
nothing else." It is the `state` noun, not `backfill`: no cron, no time window, no
`backfills` table. Input is a *state diff* (current SQL fingerprints vs. the last
committed snapshot); output is a topologically ordered set of models that becomes
one ordinary dagron **run**.

Companion docs: [`BACKFILL_USECASES.md`](BACKFILL_USECASES.md) (the time-window
sibling), [`crates/dagron-state/README.md`](../crates/dagron-state/README.md) (the
component) — which also covers why the coupling is the wire and not the linker.

---

> Choosing between a window, a cursor, a batch source, a long-running task
> and a conversation for a stateful job: [STATEFUL.md](STATEFUL.md).

## 0. Where the plan JSON actually comes from

This is the question every integration hits first, so it comes before the cases.

**dagron never computes a plan.** It has no SQL, no project graph, and no
fingerprints — by design: the coupling is the wire, not the linker, so
the planner stays orchestrator-agnostic. The plan is always *inbound*, produced by
`freshet` against a checkout:

```sh
freshet plan --project ./models --state .planner/state.json --json > plan.json
```

Three inputs decide the answer:

| Input | What it is | Missing → |
|---|---|---|
| `--project ./models` | every `*.sql` is a model (name = file stem), plus optional `sources.json` and `materializations.json` | no models, empty plan |
| `--state <file>` | the prior snapshot: `{"fingerprints": {model: u64}, "watermarks": {…}}` | **cold plan — everything rebuilds** |
| the working tree itself | current SQL, fingerprinted AST-canonically | — |

### The state file is the whole ballgame

`.planner/state.json` is the **only** persistent state in the planner, and it is
written **only** by `plan --commit`. In CI that makes state placement an
architectural decision, not a detail:

| Where you keep it | How | Trade-off |
|---|---|---|
| **Object store (S3/GCS)** — recommended | pull before plan, push after a successful run | Durable and shared across runners. Needs a lock (or a single-writer deploy job) if merges can overlap. |
| **CI cache** (`actions/cache`, etc.) | key on the deploy target, not the branch | Zero infra. Eviction is safe (one cold plan) but silently costs you a full rebuild. |
| **Committed to git** | bot commit on the deploy job | Auditable and reviewable in-band. Commit noise, and concurrent merges race. |
| **Nowhere** | ephemeral runner | Every plan is cold. State plans buy you **nothing** — you have re-invented `dbt run`. |

The asymmetry that drives all of this:

- **Losing state is safe.** One full cold plan. Over-rebuild wastes money, not correctness.
- **Committing early is not safe.** State claims work that never happened, the next
  plan under-rebuilds, and you ship stale marts. This is the exact bug class the
  tool exists to prevent.

So the state file must track **what is actually materialized in the warehouse**,
never what is merely present in a branch. Practically: one state file per deploy
target (prod, staging), advanced only by the post-merge job that really ran.

### The loop, and the part dagron does not close

```
freshet plan --json ──► dagron-state ──► POST /plans/submit ──► run_id
                                                                  │
                                          GET /api/runs/{id}/wait │  (long-poll, ≤600s)
                                                                  ▼
                                                            succeeded?
                                                                  │ yes
                                             freshet plan --commit ◄┘
```

`PlanResponse` carries a `next_state` snapshot, and `dagron-state` passes it
through **opaquely — it never acts on it** (`crates/dagron-state/src/wire.rs:29`).
dagron has no business owning your fingerprints, and it does not. **Closing the
loop is the CI author's job:** wait for the run to reach terminal success, and only
then advance state. Nothing in dagron will do this for you, and no error tells you
that you forgot.

This loop has no person in it. [Reviewed apply](#reviewed-apply--the-console-as-the-approval-step)
puts one between plan and run, inside the same CI run that commits.

### Reference CI shape

```yaml
# PR job — read-only. Never commits state.
- run: aws s3 cp s3://$BUCKET/state/prod.json .planner/state.json || true
- run: freshet plan --project ./models --state .planner/state.json --json > plan.json
- run: dagron-state explain plan.json > plan.md        # S4 — PR comment body
- run: dagron-state explain plan.json --exit-code      # S5 — exit 2 = "this PR rebuilds something"

# Deploy job — the only writer of state.
- run: |
    RUN_ID=$(jq '{plan: ., options: {command_template: ["sh","-c","dbt run --select {{ model }}"]}}' plan.json \
      | curl -sS -X POST "$DAGRON/api/state/plans/submit" \
          -H 'content-type: application/json' -H "authorization: Bearer $DAGRON_TOKEN" \
          -d @- | jq -r .run_id)
    STATUS=$(curl -sS "$DAGRON/api/runs/$RUN_ID/wait?timeout_secs=600" \
          -H "authorization: Bearer $DAGRON_TOKEN" | jq -r .status)
    [ "$STATUS" = "succeeded" ] || exit 1
- run: freshet plan --project ./models --state .planner/state.json --commit   # S12 — only now
- run: aws s3 cp .planner/state.json s3://$BUCKET/state/prod.json
```

An empty plan returns **422**, not 400 — "nothing to rebuild" is the planner's
*good* outcome and a per-commit caller hits it constantly. Handle it as success.

---

## Mechanism cheat-sheet

The cases below reference these by name.

| # | Mechanism | What it is | Surface |
|---|---|---|---|
| **S1** | **Cold plan** | No committed state → every model is `directly_changed`. Safe, expensive. The planner says so: `"cold": true` (contract `planner-embed/6`). | `freshet plan` |
| **S2** | **Incremental plan** | Fingerprint diff vs. the committed snapshot → only what moved. | `freshet plan` |
| **S3** | **Column-level pruning** | A downstream model rebuilds only if it consumes a column that *actually changed* — not merely because it sits downstream. This is the product. | `freshet-core` |
| **S4** | **Explain (read-only)** | Summary, per-model rows (why / unit / waits-on), markdown + Mermaid. Touches no DB, no network, no dagron. | `dagron-state explain`, `POST /plans/explain`, console |
| **S5** | **CI gate** | `--exit-code` returns **2** when the plan is non-empty (`git diff` shape: 0 ok, 1 error, 2 non-empty). | `dagron-state explain --exit-code` |
| **S6** | **Compile-only** | Plan → dagron workflow YAML. Submits nothing. | `dagron-state plan`, `POST /plans` |
| **S7** | **Submit** | Compile, then create a run through the host's *same* parse → expand → validate path as `POST /api/runs`. A plan cannot enter by a laxer door than hand-written YAML. | `POST /plans/submit` |
| **S8** | **Ordering choice** | `derived` (parallel; exact **only** when you supply `graph`) vs `sequential` (chain in plan order; always correct). | `options.ordering`, console checkbox |
| **S9** | **Command template** | Per-model argv as `sh -c`, with `{{ model }}`, `{{ unit }}`, `{{ partitions }}` (comma-joined). Required — the component refuses to guess one. | `options.command_template` |
| **S10** | **Partition-scoped unit** | `unit: partitions[…]` instead of `full_model`, for models hinted `incremental` in `materializations.json`. Un-hinted models widen to full — deliberately, because over-rebuild is safe. | `materializations.json` |
| **S11** | **Restatement** | Replan specific partitions of one model, whatever the fingerprints say. Never writes them, and reads them only where it is to refuse SQL that they do not have (`--committed-in`). | `freshet restate --model --partitions` |
| **S12** | **Commit discipline** | `--commit` advances the snapshot. Only after the run actually succeeded. | `freshet plan --commit` |
| **S13** | **Empty plan → 422** | Well-formed request, nothing to rebuild, no run to make of it. Not a client error. | all submit paths |
| **S14** | **Console review gate** | A plan runs from the console only through Pending (S19): the page explains the exact bytes a gate binds and approves their hash — you cannot run a plan nobody read. The paste box is the explain-only Scratchpad. | `/state` tab |
| **S15** | **Traceability** | The sanitized dagron task name is not a reliable key back to the model, so each task's `input` preserves the original name, the reason, and the partitions. | compiled task `input` |
| **S16** | **Target manifest** | `.dagron/state/<target>.yaml`: the setup half of an envelope — contract pin, graph, `options` — written once per deploy target and checked offline. | `dagron-state validate` |
| **S17** | **Envelope assembly** | Manifest + `freshet plan --json` + provenance tags → one ordinary envelope file. Nothing is assembled by hand. | `dagron-state envelope` |
| **S18** | **Bound approval** | A CI run's `review` gate binds `plan/state-envelope.json`; `apply` runs those exact bytes or nothing, then parks on the rebuild run instead of holding a worker for it. | `type: approval` + `binds`, `defer` |
| **S19** | **Pending-plan view** | `/state` lists state-plan gates waiting for a decision, opens the bound envelope, explains it, approves by digest; **Applied** lists every rebuild a plan made, and who let it through. | console, on shipped APIs |
| **S20** | **Auto-approval** | A target's manifest says which plans apply with no person: at most N models, no warning (its own or the planner's), not a restatement. `nothing` / `small` / `rebuilds`, for a `when:`. | `auto_approve`, `dagron-state verdict` |
| **S21** | **Check after a rebuild** | Each table the plan rebuilt is compared with its model's SQL run again, over the plan's own partitions: one task per model, exit 2 on a difference. Shows that the rebuild landed, not that the SQL is right. | `freshet plan --check`, `dagron-state check`, `POST /checks/submit` |

---

## Analytics Engineer (6)

*Writes the SQL. The primary user.*

### AE-1 — "I changed one CASE statement. What breaks?"
**Pain:** you edited `stg_orders.sql`; the project has 400 models and you have no
idea what depends on the column you touched.
**dagron:** **S2** + **S3** + **S4**. Plan, then explain — the table names each
model, whether it is `directly changed` or `downstream`, **which upstream it was
blamed on, and via which columns**. `mart_revenue` appears because it consumes
`amount`; `mart_sessions`, which only reads `order_id`, does not.
```sh
freshet plan --project ./models --state .planner/state.json --json | dagron-state explain -
```

### AE-2 — Cosmetic edit that should rebuild nothing
**Pain:** you reformatted SQL / renamed an alias and don't want a 40-minute rebuild.
**dagron:** **S2**. Fingerprints are **AST-canonical**, so whitespace, comments and
formatting do not move the hash. The plan comes back empty → **S13** 422 → the
console shows *"Nothing to rebuild — every model matches its committed state."*
**Caveat:** if that model's SQL fails to parse, the fingerprint falls back to the
v1 text scheme and cosmetic edits **will** trigger rebuilds. `freshet plan` says so
on stderr (`N model(s) fell back to the text scheme`). Fix the SQL if it should parse.

### AE-3 — Review the blast radius before merging
**Pain:** your reviewer asks "what does this touch?" and the honest answer is a shrug.
**dagron:** **S4**. `dagron-state explain` emits markdown **and** Mermaid; GitHub
renders both natively in a PR comment. This is the `dbt state explain` surface, and
structurally the same thing `dagron-plan` already does for workflow changes.

### AE-4 — Read a plan in the browser, without curl
**Pain:** you have `plan.json` from a colleague and no CI wiring.
**dagron:** Console → **State plans** → **Scratchpad** → paste the planner's
`--json` output (the page wraps it in an envelope for you) → Explain → read the
table, warnings included. The paste path accepts the CLI output unwrapped, so there
is nothing to hand-edit.
The Scratchpad explains; it does not run. Pasting is where the common hand errors
enter — yesterday's plan, another target's, a command retyped without a flag — so a
plan reaches the warehouse only from a pipeline that joined it with the target's
manifest (S16, S17) and parked it for approval under **Pending** (S19). With no CI
wiring yet, `dagron-state envelope` and `POST /api/state/plans/submit` are the
deliberate, scriptable way — see
[Reviewed apply](#reviewed-apply--the-console-as-the-approval-step).

### AE-5 — Partition-scoped rebuild instead of a full table
**Pain:** `fct_events` is 4 TB; a one-day change should not rebuild all of it.
**dagron:** **S10** + **S9**. Hint it `incremental` in `materializations.json`, and
the plan comes back `unit: partitions["2026-09-07"]`. Template the partitions into
the command:
```json
{"command_template": ["sh","-c","dbt run --select {{ model }} --vars '{days: \"{{ partitions }}\"}'"]}
```

### AE-6 — Force a rebuild the fingerprints won't ask for
**Pain:** an upstream *source table* was corrected. No SQL changed, so no fingerprint
moved, so **S2** correctly plans nothing — but the data is wrong.
**dagron:** **S11**. `freshet restate` ignores fingerprint state entirely and never
touches it. Run it at the commit whose SQL is in the warehouse, since from another one the
state would not know whose rows it wrote:
```sh
freshet restate --project ./models --model fct_events --partitions 2026-09-01,2026-09-02 --json \
  | dagron-state explain -
```

---

## Data Platform / CI-CD Engineer (7)

*Owns the pipeline, the state file, and the loop. The role with the real decisions.*
Where a target has a reviewed apply, a restatement goes through it instead of
around it: dispatch the target's pipeline with `restate_model` and
`restate_partitions`, and it is reviewed, applied and left uncommitted like any
other ([Reviewed apply](#reviewed-apply--the-console-as-the-approval-step), S18).

### DP-1 — Decide where state lives
**Pain:** the first integration always puts `state.json` on an ephemeral runner and
quietly gets a cold rebuild on every commit.
**dagron:** §0. OSS ships only `FileStateBackend` (a JSON file) and
`MemoryStateBackend` — persistence is deliberately yours. Pick from the placement
table; key the file to the **deploy target**, never the branch.

### DP-2 — Close the plan → run → commit loop
**Pain:** you submitted the plan and committed state in the same job; a failed run
left state claiming work that never happened, and the next deploy under-rebuilt.
**dagron:** **S7** + **S12**. Submit, then `GET /api/runs/{id}/wait?timeout_secs=600`
to terminal, and gate `--commit` on `succeeded`. See the reference shape in §0. This
is the single most important thing to get right, and nothing warns you.

### DP-3 — Gate a PR on "this change rebuilds something"
**Pain:** you want CI to flag data-affecting PRs without blocking cosmetic ones.
**dagron:** **S5**. `dagron-state explain plan.json --exit-code` returns 2 when the
plan is non-empty. Branch on it: post the **S4** markdown as a comment, request a
data-owner review, whatever your policy is. Exit 0 means nothing rebuilds — merge freely.

### DP-4 — Plan on a PR branch without corrupting prod state
**Pain:** PR jobs running `--commit` would advance prod's snapshot for work that was
never deployed.
**dagron:** **S12** discipline as a job-shape rule: PR jobs **read** the prod state
file and never pass `--commit`; exactly one post-merge job writes it. Planning is
side-effect free by default — you have to opt into the write.

### DP-5 — Concurrent merges racing on one state file
**Pain:** two deploys finish out of order; the loser's `--commit` overwrites the
winner's snapshot and a model silently never rebuilds.
**dagron:** serialize the writer. Use a deployment concurrency group (one in-flight
deploy job per target) or a lock around the S3 read-modify-write. **S1** is the
failure mode you *want* if you get this wrong — but only if you resolve conflicts by
**deleting** the state file (cold, safe), never by picking one arbitrarily.

### DP-6 — Guarantee plans can't bypass workflow validation
**Pain:** security asks whether a pasted plan is a way to inject arbitrary workflows.
**dagron:** **S7**. `ApiSubmitter` routes through `submit_yaml_with_params` — the
identical parse → expand → validate → budget path `POST /api/runs` uses
(`crates/dagron-api/src/state_plane.rs:51`). The component ships **no auth of its
own** by design; dagron layers `require_auth` over the mount, accepting exactly the
credentials every other mutating route accepts (session cookie or PAT) and no others.
A standalone deployment **must** supply its own — do not expose it open.

### DP-7 — Detect a planner contract drift before it reaches prod
**Pain:** you upgraded `freshet` and the plan JSON no longer deserializes.
**dagron:** `GET /api/state/contract` reports the wire revision this dagron build
reads (`planner-embed/11` as of this writing). Assert it in CI against your planner version. The DTOs are
deliberately duplicated on the dagron side, guarded by `WIRE_CONTRACT_VERSION` plus a
fixture captured verbatim from the real CLI — if a contract test fails, the contract
moved; fix `wire.rs` and bump, **do not** edit the fixture to match the code.
A target manifest's `contract:` (S16) moves this check to the pull request that
upgrades the planner.

---

## Data Scientist / ML Engineer (5)

### DS-1 — Feature table changed; retrain only what depends on it
**Pain:** you changed one feature's definition and don't know which downstream
training tables are now stale.
**dagron:** **S3** + **S4**. Column-level attribution tells you exactly which
feature tables consume the column you edited — not the whole downstream cone.

### DS-2 — Rebuild a feature backfill with a different command
**Pain:** your feature build is a Python job, not `dbt run`.
**dagron:** **S9**. The command template is any argv; the planner decides *which*
models and *in what order*, not *how* to build them.
```json
{"command_template": ["sh","-c","python -m features.build --model {{ model }} --unit {{ unit }}"]}
```

### DS-3 — Correctness matters more than wall-clock
**Pain:** your feature DAG has diamond dependencies and a partial parallel rebuild
would produce a subtly inconsistent training set.
**dagron:** **S8** `sequential`. A plan carries a **single-cause** `because_of`
attribution, not the project's edge set — a model downstream of both `a` and `b`
names only one of them, so derived edges can under-constrain and let it start too
early. Sequential chains the plan in topological order: no parallelism, always correct.

### DS-4 — Restate a specific date range after a labeling bug
**Pain:** 2026-05-01..05-07 have flipped labels; no SQL changed.
**dagron:** **S11**. `freshet restate --model train_labels --partitions …` — ignores
fingerprints, never advances state, so your normal incremental flow is unaffected.

### DS-5 — Reproduce which plan produced a given run
**Pain:** a training table looks wrong and you need to know what rebuilt it and why.
**dagron:** **S15**. Model names are sanitized into dagron task names
(`[A-Za-z0-9_-]`, collisions suffixed), so the task name is not a reliable key back.
Each task's `input` preserves the original model name, the reason it was in the plan,
and its partitions.

---

## SRE / Platform Operator (5)

### SRE-1 — A SQL change is about to rebuild 300 models at 09:00
**Pain:** you find out when the warehouse bill spikes.
**dagron:** **S4** before **S7**. Explain is read-only and free; the summary reports
the model count and, **when you pass `graph`**, the pruning percentage. The
percentage appears *only* with `graph` — the plan alone cannot see the models it did
not select, and claiming a saving it cannot measure would undercut the one number
worth reporting. Where the team records what its rebuilds took — the
[`examples/state`](../examples/state/README.md) pipeline's `record` job does, from
each rebuild's run (`dagron-state costs`) — the plan is priced in seconds too, model
by model, beside the rate card.

### SRE-2 — Cap the blast radius of a submitted plan
**Pain:** a compiled plan could expand into more tasks than the cluster should take.
**dagron:** **S7**. Because submission goes through the normal path, the engine's
`TaskBudgetExceeded` and `max_active_runs` apply unchanged — a plan that would create
too many tasks is rejected with a 400 that names the budget, and a workflow at its
concurrency cap gets a 429, not a 500.

### SRE-3 — Retry and timeout policy for model builds
**Pain:** a flaky warehouse connection fails one model and sinks the whole rebuild.
**dagron:** **S9** envelope options — `max_attempts`, `timeout_secs`, `env` are set
per task at compile time. Beyond that a state-plan run is an ordinary run, so
`POST /api/runs/{id}/rerun` resets only the failed cone and keeps succeeded models
(see `BACKFILL_USECASES.md` **M4**).

### SRE-4 — "Is this a backfill?" — routing the request correctly
**Pain:** someone asks for a "backfill" and means a schema change.
**dagron:** the noun table. Different input (time window vs. state diff), different
unit (cron fire-times vs. models), different object (a paced `backfills` job with a
cursor vs. a run), different endpoint. They are not merged, and the cost of two nouns
is paid down by naming.

| | `backfill` | `state` |
|---|---|---|
| Input | a time window `[from, to]` | a state diff (SQL vs. committed fingerprints) |
| Unit | cron fire-times | models, with column-level attribution |
| Object | a paced `backfills` job with a cursor | a run |
| Endpoint | `POST /api/backfills` | `POST /api/state/plans/submit` |

### SRE-5 — Run the explain surface with no dagron at all
**Pain:** you want the blast-radius check in a pre-merge hook on a laptop or an
air-gapped runner.
**dagron:** **S4** offline. `dagron-state` is a standalone binary that never talks to
a dagron — `freshet plan --json | dagron-state explain -` needs no network, no
database, and no running server.

---

## Reviewer / Tech Lead (4)

### RL-1 — Judge a PR's data impact without reading 40 SQL files
**dagron:** **S4** markdown in the PR body: model count, per-model reason, and the
Mermaid graph GitHub renders inline.

### RL-2 — Enforce "no unreviewed rebuild"
**dagron:** **S14** + **S18** + **S19**. The console runs nothing it was pasted. A
plan runs from it only through Pending: the page explains the bytes a gate binds and
approves *their* sha256, the gateway refuses the approval (409) unless the stored
bytes still have it, and `apply` runs only bytes with that digest
(`sha256sum -c review/approved.sha256`). There is no window in which someone
explains plan A and runs plan B — the hash is the review. With
`not_triggerer: true`, the person who merged cannot be the one who approves.
A target whose manifest has an `auto_approve` (S20) applies its small, clean plans
with no reviewer, by design; leave the block out where every rebuild must be
reviewed.

### RL-3 — Tell an over-rebuild from a correctness bug
**dagron:** **S1** vs **S2**. If every model reads `directly changed`, you have a cold
plan — no committed state — not 400 broken models. The planner says which it is: a
cold plan carries `"cold": true` (contract `planner-embed/6`), and the explanation
opens with it. A fingerprint-scheme change is not cold: `freshet plan` re-keys the
models it finds unchanged rather than rebuilding them. Commit once after a
successful run and subsequent plans are minimal.

### RL-4 — Know what the tool cannot tell you
**dagron:** honest limits, all three worth stating in review:
- `derived` ordering is **best-effort** without an explicit `graph`, and the
  toolchain has **no first-class producer** for that edge map — `freshet graph`
  prints a flat topological list, not `{model: [upstreams]}`. Build it from your
  own manifest, or use **S8** `sequential`.
- Models not hinted `incremental` widen to `full_model`. Deliberate: over-rebuild is safe.
- The planner sees SQL, not the warehouse. A source-data correction moves no
  fingerprint — that is **S11**'s job, not **S2**'s.

---

## Reviewed apply — the console as the approval step

> **Status: built.** The target manifest, `dagron-state validate`, `envelope` and
> `verdict`, the [`examples/state`](../examples/state/README.md) pipeline —
> restatements, auto-approval, a parked `apply` and the check after it included —
> provenance on every envelope, and the console's Pending tab exist and are tested.

§0's loop has no person in it: merge, plan, submit, commit. That is right for most
changes and wrong for the ones a data owner should see first — a 300-model rebuild,
a write that is not atomic, a replace the planner widened. This puts a person
between plan and run, the way
[`examples/terraform/plan_review_apply.yaml`](../examples/terraform/plan_review_apply.yaml)
does for infrastructure, and makes the **State plans** view the screen where they
decide.

Two rules shape it:

1. **Nothing reaches the view by pasting.** The plan the reviewer reads is the
   artifact a CI run produced, opened from that run.
2. **The setup half of an envelope is written once.** How a target's models are
   built — command, env, secret names, ordering, retries, graph — lives in a
   manifest in the repository, checked before any plan exists, instead of being
   retyped beside every plan.

### Why the paste path went

The paste flow had a person assemble an envelope by hand every time: find the plan,
copy it, retype the command, remember the checkbox. Each manual step is where the
common errors entered, and the page could catch only one of them — input that is
not JSON. The console's paste box is now the explain-only Scratchpad; nothing
pasted runs.

| What went wrong | Why the paste path let it | What removes it |
|---|---|---|
| The wrong plan is pasted — yesterday's, another target's, a PR branch's | Plan JSON carries no commit, no target and no state version | CI plans at the merge commit, against the target's own state; the view opens that run's artifact (S17, S19) |
| A partial copy that is still valid JSON — some models missing | Only *invalid* JSON was caught | No copy at all: the bytes the reviewer reads are the bytes `apply` runs, checked by sha256 (S18) |
| The command drifts between submissions — no `--target prod`, `{{ partitions }}` quoted wrong, a secret forgotten | The command box was per-page state with a default | `options` lives in the target manifest, validated once; the view shows it read-only (S16) |
| `graph` is never supplied, so no explanation reports a pruning percentage | The page had no field for it; only a hand-built envelope carried one | The manifest names the graph file; the envelope inlines it (S16, S17) |
| The run records nobody and no commit | The submit path records `principal: "plan"` (`crates/dagron-api/src/state_plane.rs:61`) | Provenance tags on the envelope; the gate records `decided_by` and the reviewer's comment |
| State is not advanced after a console run, and the next deploy rebuilds the same models | The page dropped `next_state` | The CI run that asked for the approval is the one that commits, after the rebuild succeeded |
| The plan names models, but the SQL that runs is whatever the worker has checked out | `dbt run --select {{ model }}` reads a checkout, not the plan | Render the SQL into the plan (`--sql <dialect>`, `{{ sql }}`): the approved bytes are the statements that execute |

### The shape

```text
merge to main
   │   dagron-ci pipeline `state-prod` — concurrency key `state-prod`: one run at a time
   ▼
 plan ─────────────► plan_result ─► review ────────────► apply ────────────► verify ─────────────► commit
 freshet plan --sql   nothing        type: approval       verdict again,      sha256sum -c,         re-plan must match,
 + target manifest    small ──┐      binds the envelope   sha256sum -c        POST /checks/submit,  freshet plan --commit,
 → state-envelope.json rebuilds│     and the check        POST /plans/submit, park on the run       push state.json
 → state-check.json            │     (rebuilds only)      park on the run
 → explain.md, verdict         │            ▲                  │
                               └────────────┼──────────►       └────────────────────► record
              console State plans: Pending → the plan, explained → Approve with its hash
                                                         dagron-state costs, freshet cost record,
                                                         push costs.json
```

S16–S21 are in the [cheat-sheet](#mechanism-cheat-sheet). `record` closes the
estimate's loop: dagron stamps when each task's attempt began (`started_at`, at its
claim) beside when it ended, `dagron-state costs` reads the succeeded rebuild back
into a run of each model, and `freshet cost record` adds them to prod's `costs.json`,
which `plan` fetches before the next plan, so it is priced in seconds as well as by
the rate card. It runs after a restatement too. It reads the file and its version
(its ETag) and puts it back only over that version, so a run recorded in between, by
hand, fails the upload rather than being lost, and a retry reads it; only a missing
file (a 404) is "none yet", so an error reading it can never replace the record with
this rebuild's runs alone. And it records a rebuild once: the upload names the run, so
a retry after it finds that, as it finds the marker the job leaves last.

### S16 — The target manifest

```yaml
# .dagron/state/prod.yaml — one per deploy target, named after it
target: prod
contract: planner-embed/8        # the wire revision this target's plans are made in (DP-7)
graph: state-graph.json          # optional {model: [upstreams]}, from the repository root: the pruning %
options:                         # the envelope's `options`, verbatim: CompileOptions
  workflow_name: state-plan-prod
  command_template: ["dagron-step-sql"]
  env:
    SQL_ENGINE: "{{ dialect }}"
    SQL_DSN: "postgresql://etl@warehouse/analytics"
    SQL_MODE: script
    SQL_STATEMENT: "{{ sql }}"
  secret_env: { SQL_PASSWORD: WAREHOUSE_PROD_PASSWORD }
  max_attempts: 3
  timeout_secs: 3600
  tags: [state-plan]
auto_approve:                    # optional (S20): which plans apply with no reviewer
  max_models: 3
```

- **`options` is `CompileOptions` verbatim** — the type, keys and defaults the
  envelope already has (`crates/dagron-state/src/compile.rs`). One parser, so a
  manifest that validates is an `options` the API accepts, with no second schema to
  drift; the list of known keys is read off the type itself.
- **Unknown keys are refused, naming the nearest key.** `PlanEnvelope` ignores keys
  it does not know. In a manifest that would turn a misspelt `secret_env` into a
  rebuild without its password.
- **It holds how a target is built, and which of its plans need nobody** (S20) —
  a rule about what a plan contains, which only `dagron-state` can read. Which
  *people* may approve the rest belongs to the pipeline's gate, because the gateway
  enforces it from there. Where state lives belongs to the pipeline too:
  `dagron-state` never touches state (§0), and a manifest it reads should not start
  to.

`dagron-state validate` (every manifest in `.dagron/state`, or the files and
directories named) runs offline — no dagron, no planner. It refuses:

1. an unknown key, at the top level, in `options` or in `auto_approve`, naming the
   nearest known one;
2. a `target` that is not the file's name — a copied `prod.yaml` saved as
   `staging.yaml` that still says `target: prod` would tag and deploy as prod;
3. a `contract` newer than this build reads — DP-7's drift check, moved to the PR
   that upgrades the planner. An older revision is accepted: every revision so far
   is additive;
4. a tag dagron would refuse — `[A-Za-z0-9_.-]`, so `target.prod`, never
   `target:prod`; `tests/dagron_compat.rs` holds the rule to
   `dagron_core::dag::validate_tag`;
5. an env or secret name that is not a variable name, and a secret that names none;
6. a `graph` that does not parse as `{model: [upstreams]}`, or has a cycle;
7. options that do not compile — found by compiling a probe plan (one model of each
   kind, carrying SQL) through the same `compile()` the API runs;
8. `auto_approve.max_models: 0`, which approves nothing — leaving the block out says
   that plainly.

It warns, without failing, about a placeholder that will not be filled: a name
`compile` does not know (`{{ modle }}`, with "did you mean `{{ model }}`?") or a
known one spaced otherwise (`{{model }}`). The pipeline's `plan` job runs it first.

### S17 — Envelope assembly

```sh
dagron-state envelope .dagron/state/prod.yaml plan.json \
  --commit "$CI_SHA" --repo "$CI_FORGE_HOST/$CI_REPO" --ci-run "$DAGRON_RUN_ID" \
  > state-envelope.json
```

- Writes a **`provenance`** block: `kind` (`plan`, or `restate` with `--restate`),
  the manifest's `target`, and the `repo`, `commit` and `ci_run` the flags give —
  each checked for its shape (a commit is 7–64 hex digits, a repository
  `host/owner/name`, a run id `[A-Za-z0-9_-]`), none of them for its truth. The
  block travels on every compiled task's `input` beside the model's own facts
  (S15), so any task of a rebuild run names the commit and the CI run it came from;
  and `explain` says it under the summary — "A plan for `prod`, at `30b92cd61e4b`
  in `github.com/acme/app` · CI run `0190…`."
- Appends the target's own tag (`target.prod`), `state-restate` for a restatement,
  and each `--tag`, to the manifest's tags, once each: what a run list filters on.
  Where a plan came from is the block's to say, not a tag's.
- `--env NAME=value` adds env for this one plan — the way a per-commit value gets
  in, such as the commit a `dbt` template checks out. One the manifest already sets
  is refused rather than overridden.
- Inlines the graph, and carries the plan **exactly as the planner wrote it** —
  `next_state` and any field this crate does not mirror travel on.
- Compiles the result first: a plan carrying `error`, or a plan without SQL for a
  manifest that runs `{{ sql }}`, is refused here — the API's 400, before anything
  is uploaded or reviewed. An empty plan still makes an envelope; `explain
  --exit-code` then says `0`, nothing to rebuild.
- Refuses an input that is already an envelope, and `--command` and `--sequential`:
  a target's command and ordering are its manifest's.
- Prints an **ordinary envelope**. `explain`, `plan`, `POST /plans/explain` and
  `POST /plans/submit` take it unchanged: there is no new wire format.

### S18 — The pipeline

[`examples/state/.dagron/ci/state-prod.yaml`](../examples/state/.dagron/ci/state-prod.yaml)
is the pipeline, with its manifest, graph and a sample plan beside it. Every key in
it is shipped dagron-ci; `crates/dagron-ci/tests/starters.rs` compiles it and hands
the workflow to dagron's own parser, the approval gate, `binds` and the `when:`s
included — which `dagron-ci validate` passes through unchecked.

| Job | What it does |
|---|---|
| `plan` | `dagron-state validate`; pulls the target's committed state and runs `freshet plan --sql` — or, for a dispatch, `freshet restate --sql` of the model and partitions it names; `dagron-state envelope` with the provenance; `dagron-state verdict` (S20); joins what `--check` wrote with the envelope's own connection into `state-check.json` (S21), and compiles it, so one that cannot run is found before the review; uploads `state-envelope.json`, `state-check.json`, `explain.md` and the verdict, and for a `small` one `auto-approved.sha256`, the digests of the envelope and the check in the form `sha256sum -c` reads |
| `plan_result` | a `command:` job printing the verdict — only a command job's output reaches a later `when:` |
| `review` | `type: approval`, `binds: ["plan/state-envelope.json", "plan/state-check.json"]`, `not_triggerer: true`; only for `rebuilds` |
| `apply` | `trigger_rule: none_failed`, `when: … != nothing`; decides the verdict again on the envelope it fetched, and checks it and the check against the digests that verdict calls for — `review/approved.sha256` for `rebuilds`, `plan/auto-approved.sha256` for `small`; `POST /api/state/plans/submit`; has prod's state owe what the plan rebuilds just before that, under the plan's name (`plan/round`), unless it is a restatement; refuses if another plan has written that state since, on a retry too, but for one whose rebuild has succeeded or still runs, which writes nothing and is only waited for; writes the rebuild run's id as `apply/rebuild-run`, with the name of the plan it is for (`plan/round`) under it; prints `dagron::handle=<run id>` and **parks** (`defer`). A retry reruns the rebuild's failed models rather than submitting the plan again. A rerun of every job makes a new plan, whose rebuild is a new run |
| `verify` | after `apply`, a restatement's too; checks the same digests; `POST /api/state/checks/submit`; writes the check run's id as `verify/check-run`, and parks on it as `apply` does. A retry makes every comparison again. With nothing to compare it says so, and succeeds |
| `commit` | after `verify`; refuses unless prod's state is the one `apply` left for this plan (a retry that finds its own commit there succeeds), re-plans at the same commit against the state the plan was made from (`plan/planned-state.json`), refuses unless the model set is the approved one, then `freshet plan --commit` and pushes the state. Not for a dispatch: dagron leaves it out of a restatement's run |

`apply`, `verify` and `commit` depend on `plan_result` directly, since dagron refuses a
`when:` that reads a task it does not depend on. dagron skips a task whose
dependency was skipped, unless its `trigger_rule` says otherwise; `apply` says
`none_failed`, so it runs past a gate its `when:` skipped (`small`) and is still
skipped past a rejection, which fails the gate. `starters.rs` runs the compiled
pipeline on dagron's own state machine for each verdict and decision, and
asserts which jobs ran.

**`apply` parks; it does not wait.** Its step submits, and ends by printing the
rebuild run's id as a handle. The engine then parks the task — no worker held,
the row `running` — and polls `GET /api/runs/{id}` every 30 s with
`defer.http`, succeeding the task on `status == succeeded` and failing it on
`failed` or `cancelled`. `timeout_secs` bounds the submit; `defer.max_wait_secs`
bounds the rebuild, and with `defer.http.cancel` a rebuild past it — or one whose
pipeline run is cancelled — is cancelled too, rather than left writing to the
warehouse with nobody watching.

**`verify` decides whether the rebuild counts.** `commit` waits for it, so a table that is
not what its SQL gives leaves committed state where it was, and the next plan rebuilds
the same models (S21, below).

**A restatement takes the same path.** Data corrected under SQL that did not change
moves no fingerprint, so no merge will ever plan it (S11). The pipeline takes a
`dispatch` naming the model and its partitions:

```sh
dagron-ci run --remote --repo github.com/acme/analytics --ref refs/heads/main \
  --pipeline state-prod \
  --input restate_model=fct_events --input restate_partitions=2026-09-01,2026-09-02
```

`plan` runs `freshet restate` instead of `freshet plan`, and envelopes it with
`--restate`; the review, the apply and the check are the same, the bound bytes are what runs;
and `commit` has `{{ ci_event }} != dispatch` in its `when:`, which dagron settles as
it builds the run, so a restatement's run has no commit task at all, and it does not
write committed state. It waits its turn on the target's concurrency
key, as a merge's plan does, so the two never rebuild the same tables at once.

It runs the SQL that is committed, or it does not run. `plan` refuses to restate a model
with a change that prod does not have, because its plan was rejected or its rebuild did not
finish: the table would hold rows of SQL that the state knows nothing of, and a revert of the
change would plan nothing. Apply the change first, or revert it. The same goes for a model
that is rebuilt because it reads the restated one, for one that only follows a rename (no plan
rebuilds it, but its SQL reads another table), and for one that the state owes a rebuild, since
the plan that owes it may yet be committed. `freshet restate --committed-in` decides it.

The starters test asks dagron's own `when:` evaluator that `commit` runs after a
merge's rebuild and is absent after a dispatch.

What it needs from the deployment:

- **`binds` needs dagron-api's artifact index** — the Postgres build. A one-node
  SQLite dagron answers 501 to approving a gate that binds anything
  ([`ONE_NODE.md`](ONE_NODE.md)).
- **`artifact_api` is the engine operator's to offer** (`DAGRON_ARTIFACT_API_URL`).
- **The engine polls dagron's own API for `apply`'s and `verify`'s parks.** `defer.http` refuses
  private addresses unless the operator names the host in
  `DEFER_HTTP_ALLOW_HOSTS` — a `dagron-api` inside the cluster needs that line.
  The poll's credential is the environment's `state_api_authorization` secret,
  holding `Bearer <token>` whole: a header is sent as it is stored, so the secret
  carries the scheme. The same secret authorizes the submit, so there is one token
  to rotate.
- **A failed rebuild is recovered by rerunning the CI run's failed jobs**
  (`POST /ci/v1/runs/{id}/rerun`). The approved gate is not asked again, `apply`
  reruns the rebuild's failed models and parks on them, and `verify` and `commit`
  follow. Once a later merge's `apply` has written the state, `apply` and `commit` refuse:
  the later plan had what this one owed. Do not rerun every job of a merge's run then. That
  is a plan of the older commit, and applying it puts prod back. A restatement owes nothing, so
  no later plan rebuilds a model on its account: where another plan wrote the state before it
  was done, dispatch it again, at main. Every job of its own run would plan the older commit,
  and leave out a model that reads the restated one since.
- **`verify` needs a dagron-api that compiles checks** (`GET /api/state/contract` names
  a `check_contract`), a `dagron-step-sql` that knows `PARITY_EXCLUDE`, and a `freshet`
  with `--check`.

### S19 — The view

The console's **State plans** page has three tabs.

**Pending** (the default) lists every state-plan gate waiting for a decision: the
gates of `GET /api/approvals` that bind a `…/state-envelope.json`. A naming
convention, not a new endpoint. Each row reads, from the envelope's provenance, a
rebuild or a restatement, its target, commit and model count, and says whether
*you* may decide. The generic Approvals page links such a gate here. An envelope
from before the provenance block is read from its tags (`target.`, `sha.`,
`ci-run.`), so a plan already waiting reads as it did.

Opening one (`/state/?run=<run_id>&task=<task_id>`):

1. **Fetches** the bound envelope from the listing's `url`, as bytes.
2. **Hashes** those bytes (SHA-256: `crypto.subtle` where the browser has it, and a
   script implementation where it does not — a console on plain HTTP off localhost
   has no `crypto.subtle`) and compares the hash with the listing's `sha256`. On a
   mismatch the plan is shown with Approve disabled.
3. **Says where it came from**: a rebuild or a restatement, for which target, at
   which commit of which repository — the commit and the repository linked to their
   forge, as the Repositories page links them.
4. **Explains** the bytes with `POST /api/state/plans/explain`, and shows all of
   it: the non-atomic caution, each widened write, the `Writes` column, the dialect
   and statement count, and each model's SQL statements.
5. **Shows the setup read-only**: command, env, secret *names*, ordering, retries,
   tags — the manifest's, carried in the bytes being approved. There is no command
   box.
6. **Approves or rejects**, with a comment: `POST /api/runs/{run}/tasks/{task}/approve`
   with `{"digests": {"plan/state-envelope.json": "<the hash from step 2>"}}`. The
   hash sent is of the bytes the reviewer just read, so no one runs a plan nobody
   read — by construction, rather than by clearing state on every edit. A second bound
   file, the check (S21), is approved by the digest the listing gives for it: this page
   does not show it, so open it from the run's artifacts.
7. **Follows through**: the pipeline run's jobs and their statuses, and the rebuild
   run once `apply` has written `rebuild-run`.

**Applied** (`?tab=applied`) lists every rebuild a state plan made, newest first,
and who let each one through. Pending shows what waits; a plan the target's
`auto_approve` let through (S20) never waited, so this is where it is seen.

- **Which runs.** dagron-api records every run `POST /api/state/plans/submit` makes
  with the trigger source `plan`, and `GET /api/runs?source=plan` lists them —
  whoever submitted them, the pipeline's `apply` or a person with a token. A move's
  run is recorded the same way, and is in the list with the models it copied. A check's
  is too, and is left out: it applied nothing.
- **What each was.** `GET /api/runs/specs` reads the page's specs in one call.
  Every task's `input` carries its model and the plan's provenance (S15, S17), so a
  row says rebuild or restatement, the target, the commit and repository (linked to
  their forge), and the models.
- **Who let it through** comes from the CI run the provenance names: a gate it
  decided with an approval — the person, their comment, and when — or the gate's
  timeout, where `approval_on_timeout` approved; with no gate decided, an
  `auto-approved.sha256` among its artifacts means the policy, shown apart from a
  person's approval because nobody read the plan. A run with neither, or no CI run
  named, says so rather than guessing.
- **How it went.** The rebuild run's status, and links to it and to the pipeline
  run.

**Scratchpad** (`?tab=scratchpad`) is the old paste box, kept for reading a plan by
hand (AE-1, onboarding) — **Explain only**. Submit and the command box are gone.

The view renders the gate more fully; it is not a second authority. The Approvals
page decides the same gate, and the gateway applies `approvers`, `not_triggerer`
and `binds` to both. `npm run check:state` holds its logic — which gates are
state plans', the hash against `node:crypto` across every padding boundary and with
no `crypto.subtle`, reading the envelope, and Applied's reading of a rebuild run's
spec and of who approved it — to that.

### S20 — Auto-approval

Most rebuilds are a model or two with nothing on them a reviewer would act on, and a
gate that is always shut is soon approved without being read. A target's manifest
can say which plans go past it:

```yaml
# .dagron/state/prod.yaml
auto_approve:
  max_models: 3
```

```sh
dagron-state verdict .dagron/state/prod.yaml state-envelope.json   # → nothing | small | rebuilds
```

`verdict` prints one word on stdout — what `plan_result` hands the `when:`s — and
each reason on stderr, for the job's log:

| Verdict | When | What runs |
|---|---|---|
| `nothing` | the plan rebuilds no model | nothing past `plan_result`; the run ends green |
| `small` | at most `max_models` models, no warning, not a restatement, not cold | `apply`, `verify` and `commit`, with no `review` |
| `rebuilds` | anything else, each reason named — over the bound, a widened write, statements that are not atomic, a warning from the planner, a restatement, a cold plan, or no `auto_approve` at all | `review`, then `apply`, `verify` and `commit` once someone approves |

- **A warning always needs a person.** What makes a plan `small` besides its size
  is that its explanation would flag nothing. `verdict` reads the same two facts
  the explanation shows as warnings — a widened write, a non-atomic one — through
  the same function, so the two cannot disagree about what is worth a look. The
  planner's own warnings (contract `planner-embed/8`, a table one edit from a model)
  hold a plan too, and are said before the explanation's table: one can name a model
  the plan leaves out, which a plan of one model would otherwise apply unseen. A plan
  that rebuilds nothing stays `nothing`, and its log says them.
- **A restatement always needs a person.** It is someone's request to rewrite
  partitions whatever the fingerprints say, and the person asking should not be the
  only one who saw it. Not a setting.
- **The envelope says whose policy applies.** `verdict` takes the envelope, not the
  bare plan, and refuses one for another target — or one that names none.
- **`apply` decides again.** `verdict` is a pure function of the envelope and the
  manifest, so `apply` runs it on the bytes it fetched and checks them against the
  digest *that* verdict calls for. Bytes that need a reviewer cannot get through on
  the policy's digest, whatever `plan_result` said.
- **A cold plan always needs a person.** A plan with no committed state behind it
  rebuilds every model (S1). That is safe, and usually right after a first deploy —
  but it is also what lost state looks like, and only someone who knows which it is
  should let it through. The planner says it, `"cold": true` (contract
  `planner-embed/6`), because only the planner can tell a cold plan from a change
  that really touched every model; `verdict` holds it by that, whatever its size,
  and the explanation opens with it, above the table that would otherwise read as
  a change to every model.
- **An auto-approved plan never reaches Pending.** Pending lists the gates waiting
  for a decision, and a `small` plan has none. It is listed under **Applied** (S19),
  marked as the policy's; its record is the pipeline's run — the verdict and its
  reasons in `plan`'s log, `auto-approved.sha256` and `explain.md` among its
  artifacts.

### S21 — The check after a rebuild

A rebuild run that succeeded says that its statements ran. It does not say that each
table holds what its model's SQL gives: a task may have written to another schema, a
second writer may have been at work on the same day, a step may have ended well with
half of its script done. `freshet plan --check FILE` writes, with the plan, what to
compare to find out: for each model the partitions the plan rebuilds, the model's SQL,
and the table. `dagron-state check` compiles that into one `dagron-step-sql parity` task
per model.

```sh
freshet plan --project ./models --state .planner/state.json --sql postgres --json \
  --check check.json > plan.json
# … once the rebuild has run:
dagron-state check check.json          # the YAML; or POST /api/state/checks/submit
```

| What it says | What it means |
|---|---|
| every task ends with 0 | each table holds what its model's SQL gives now, over the partitions the plan rebuilt |
| a task ends with 2 | that table was not shown equal. The first in the plan's order is the one to look at, and its readers are to be rebuilt with it, equal or not: they were computed from it |
| a task ends with 1 | nothing was compared: a connection, a permission, a column type parity does not take |
| `not checked: <model>: <reason>` | a second run cannot judge it: a view, a `merge`, a model whose every column is volatile |

- **It does not prove the SQL right.** Both sides run the same SQL. A wrong join is as
  wrong the second time.
- **It reads the inputs as they are now.** One that changed after the rebuild is a
  difference, so the check comes straight after the rebuild. Where a source is loaded all
  day long, that would hold back a state that is right: have `commit` wait for `apply`
  in place of `verify`, which then still reports.
- **It costs one more computation** of what was rebuilt, on the same warehouse: two days
  of a restatement, or a whole table where the plan rebuilt it whole.
- **No row reaches a log.** A difference is said by counts and checksums unless the
  options set `PARITY_NARROW_ROWS`.
- **It is bound in the approval.** Its SQL runs with the warehouse's credential, so it is
  approved with the envelope, by digest, and `verify` runs those bytes or nothing.
- **It is made with the plan**, not after the rebuild: once state is committed, the same
  command plans nothing, and a check of nothing is always well.

The component's part is in
[`crates/dagron-state/README.md`](../crates/dagron-state/README.md#checking-a-rebuild).

### Decisions, and why

- **The gate comes after the merge, not on the PR.** A PR's plan is made against
  state that other merges will move before this one lands, so approving it would
  approve a plan that never runs. The PR keeps S4/S5 as information; the gate sits
  where the plan is final.
- **One run per target at a time, never `cancel_superseded`.** The concurrency key
  makes plan → commit one step per target, which removes DP-5's race instead of
  managing it. Cancelling a superseded run could cancel a CI run whose `apply` has
  already submitted a rebuild. The rebuild is a run of its own and keeps going, and
  the next CI run would submit a second rebuild over the same tables.
- **Rejecting does not drop a change; reverting it does.** A rejection leaves state
  where it was, so the next merge's plan includes the rejected models again. To keep
  a change out of the warehouse, revert it in git.
- **State owes a rebuild from before it is submitted until it is committed.** Between the
  two, tables may hold the merge's rows while committed state says that they hold the last
  one's. A merge whose rebuild stopped half way, or whose `verify` failed, would then be
  reverted to a plan of nothing, with its rows still there. So `apply` writes the state
  that `freshet plan --owe` makes: the models the plan redefines are forgotten, and the
  rows of the others are owed. Whatever is planned next rebuilds them. It only ever adds
  work, so writing it for a submit that then fails costs a rebuild and loses nothing.
- **The state names the plan that wrote it.** A CI run can be rerun days after it stopped.
  Its rebuild would then put an older commit's rows over a newer one's, and its commit
  would say that they are there. The bytes of the state cannot tell, since two merges that
  change one model owe the same. So each upload carries the plan's own name in the object's
  metadata (`written-by`), and a job goes on only where it finds the name it expects. A
  state store without metadata needs that name kept beside the file.
- **A forgotten approval blocks its target, then times out.** Later merges queue
  behind it. `approval_on_timeout: reject` unblocks the queue, and the rejected models
  come back in the next plan.
- **Bind the envelope, not the bare plan.** The envelope carries the command, env and
  secret names. Binding only the plan would let the command change between approval
  and apply.
- **Prefer rendered SQL.** The rebuild is a separate dagron run on engine workers,
  not in the CI job's checkout. With `--sql` and `{{ sql }}` it needs no checkout, and
  the approved bytes are the statements that run. A `dbt` template has to pin the
  commit (`envelope --env`) and check it out; otherwise the approval covers model
  names, and the SQL is whatever the worker has.
- **The person who merged cannot approve.** `not_triggerer: true` bars the run's
  actor — for a push, whoever dagron-ci records as having pushed it — so every
  rebuild gets a second reviewer.
- **Tags use a dot.** `target.prod`, `state-restate`: dagron refuses a colon in a
  tag, and the refusal would have come at submit — after the approval.
- **Provenance is a block, not tags.** Tags are for filtering, one value each; a
  commit and a run id are facts about one plan, and a block can be checked, typed,
  explained and carried onto each task. It is the assembler's word — a shape check
  is all `dagron-state` can do — so nothing acts on it: the console shows it, and
  links what it links only through the same strict URL building as everywhere.
- **A restatement is the same pipeline, not a second one.** Its review and apply
  are the reviewed apply's, so there is one path a rebuild reaches the warehouse
  by; only `commit` differs, and dagron leaves it out of a dispatch's run.
- **The policy is as trusted as the pipeline, and no more.** `auto_approve` lives
  in the repository beside the pipeline that holds the gate, and a merge can change
  either — raise `max_models`, or delete `review`. Neither is something the gate can
  defend: the defence for both is the review the merge itself gets. Give
  `.dagron/` code owners. `not_triggerer` does not apply to a `small` plan, which
  has no gate; the pull request's reviewer is its second person.
- **The check is a job of its own, between the rebuild and the commit.** Not a task at
  the end of the rebuild run: a rebuild that did not land is then told apart from one
  that failed, `record` still counts what it took, and a retry of the check does not
  rebuild anything.
- **Park on the run, with dagron's own transport.** `defer.http` is how dagron
  already waits on a Spark or Databricks job without holding a worker; a dagron run
  answers the same question the same way, so `apply` needs no new kind of task, and
  a CI runner is not held for six hours to watch someone else's work.

### What exists, and what is next

| Piece | Status |
|---|---|
| `type: approval`, `binds`, `approval_show`, `approvers`, `not_triggerer`; approving with digests; `GET /api/approvals` | shipped |
| `artifact_api`, `concurrency`, environment secrets, `when: tasks.X.output` | shipped (dagron-ci) |
| `POST /api/state/plans/explain`, `/plans/submit`; `GET /api/runs/{id}/wait`; `POST /api/runs/{id}/rerun` | shipped |
| Target manifest, `dagron-state validate`, `dagron-state envelope` | **phase 1** — `crates/dagron-state/src/target.rs` |
| `examples/state` — manifest, graph, sample plan, pipeline | **phase 1** |
| Pending tab, plan page with warnings and SQL, explain-only Scratchpad, the Approvals page's link | **phase 1** — `frontend/src/app/state/`, `frontend/src/components/state/` |
| Restatement on a dispatch, through the same review and apply, with no commit | **phase 2** — `examples/state/.dagron/ci/state-prod.yaml` |
| `provenance` on the envelope (`--commit`, `--repo`, `--ci-run`, `--restate`), on every compiled task's `input`, in the explanation and on the Pending page | **phase 2** — `crates/dagron-state/src/compile.rs`, `target.rs`, `explain.rs` |
| `auto_approve` in the manifest, `dagron-state verdict`, the `small` path past the gate, `apply` deciding again | **phase 3** — `crates/dagron-state/src/verdict.rs`, `target.rs`; `examples/state` |
| `apply` parked on the rebuild run (`defer.http`, with cancel) instead of holding a job | **phase 3** — `examples/state/.dagron/ci/state-prod.yaml` |
| The Applied tab — every rebuild a plan made, and who let it through — and `GET /api/runs?source=` | **after phase 3** — `frontend/src/components/state/AppliedList.tsx`, `frontend/src/lib/state-applied.ts`; `crates/dagron-api/src/routes/runs.rs` |
| A cold plan says so (`"cold": true`, `planner-embed/6`), is always reviewed, and is explained first, in the CLI's markdown and the console | **after phase 3** — the planner (`module_59`: `freshet-embed`, `freshet-cli`, `freshet-serve`); `crates/dagron-state/src/wire.rs`, `verdict.rs`, `explain.rs`; `frontend/src/components/state/Explanation.tsx` |
| A plan the planner warns about (`warnings`, `planner-embed/8`: a table one edit from a model) is always reviewed, and its warnings are explained before the table, in the CLI's markdown and the console | **after phase 3** — the same files |
| The check after a rebuild (`freshet plan --check`, `dagron-state check`, `/checks`), and the pipeline's `verify` before `commit` | **after phase 3** — `crates/dagron-state/src/checks.rs`; `examples/state/.dagron/ci/state-prod.yaml` |

Everything this section set out to build is built. One thing is left for the console: the
Pending page approves the check by its digest, and does not show it.

---

## Picking the right mechanism

```text
Did the SQL change?
   …and you want to know what it costs?      → S4 explain (free, read-only)
   …and CI should flag it?                   → S5 --exit-code 2
   …and you want to run it?                  → S7 submit, from CI
   …and a data owner should sign off first?  → Reviewed apply: S16 manifest, S18 gate, S19 Pending
     …but not for a small, clean plan?       → S20 auto_approve in the manifest
     …and who let each rebuild through?      → S19, the console's Applied tab
   …and you only want to read it, by hand?   → the console's Scratchpad (explain only)
Did the DATA change but not the SQL?         → S11 restate (fingerprints can't see it);
                                               reviewed: dispatch the target's pipeline
Did a scheduled run never fire?              → not this surface: BACKFILL_USECASES.md M1/M2
Is every model coming back "directly changed"? → S1 cold plan: no state, or state lost
Is nothing coming back at all?               → S13 422 — the good outcome
Correctness-critical, no explicit graph?     → S8 sequential
Model too big to rebuild whole?              → S10 materializations.json → incremental
Run finished — did it land?                  → S21 check: the table against its SQL, run again
   …and now what?                            → S12 commit, and ONLY now
```

**Golden rule:** *planning is free and side-effect free; committing is neither.*
Explain as often as you like — it touches nothing. Advance state **only** after the
run it describes actually succeeded, because losing state costs one over-rebuild
while committing early costs you a silently stale warehouse.
