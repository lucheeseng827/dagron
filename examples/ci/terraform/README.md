# Terraform the GitOps way: a pull request plans, a merge deploys

A repository whose `main` is the infrastructure's desired state. Nobody runs
`terraform apply` by hand, and nobody types a command in a pull request:
changes arrive as pull requests, dagron plans them, a person approves what
dagron shows them, and dagron applies exactly that.

This directory is such a repository, small enough to read and complete
enough to run: copy it, or copy `.dagron/ci/` and `infra/ci/` into yours.

```
.dagron/ci/terraform-pr.yaml       pull request: plan each stack it touches; the check says what would change
.dagron/ci/terraform-deploy.yaml   push to main: plan → approval → apply, stack by stack, in order
infra/ci/plan.sh, apply.sh, lib.sh what the jobs run (shell, so it can be read and run anywhere)
infra/ci/Dockerfile                the image the jobs run in: OpenTofu, dagron-step-tf, git, jq, openssl
infra/modules/subnets/             a module two stacks share
infra/stacks/network/, app/        two stacks; app reads network's outputs
```

## The journey

```
 git server                              dagron
 ──────────                              ──────
 1. branch, edit infra/, open a PR ───▶  terraform-pr: checks, then a plan of each stack the PR touches
                                          (a stack nothing of which changed is not planned)
 2. the PR's checks ◀─────────────────── per stack: "2 to create, 1 to update", the resources, a link
    reviewers read the diff and the         to the run, where each resource's change is drawn,
    plan, as they read code                 values masked
 3. push a fix ──────────────────────▶  the plan runs again; the old one is cancelled
 4. approve and merge the PR ────────▶  terraform-deploy, for the merge commit:
                                          plan network against what is really there
                                          ⏸ Approvals: "Apply the network stack's plan to production"
 5. a platform approver, in dagron ◀───   the graph and each resource's change; approve or reject
                                          apply network: that plan, checked against the approved
                                          digests, and no other
                                          plan app (it reads network's outputs) ⏸ approve ▶ apply app
 6. main's commit status ◀────────────── each job's outcome on the merge commit
```

**Triage happens twice, and on purpose.**

- **On the pull request**, the plan tells reviewers what the change *would*
  do. It is speculative: other merges may land first. The PR's check run
  carries the summary below. dagron's pull request comment links the run,
  and the run's `plan_<stack>` job draws the graph, with each resource's
  change on a click.

  ```
  ### `network`: 1 to create, 1 to update
  | | Resource | Instances |
  |---|---|---|
  | + | `module.subnets.terraform_data.subnet` | 1 |
  | ~ | `terraform_data.vpc` | 1 |
  Each resource's change, attribute by attribute with values masked, is in the run: open this job's plan graph.
  ```

- **After the merge**, the plan is the real one, against the state as it is.
  That is what the approver approves, in dagron's **Approvals** page, and
  what is applied: the approval pins the plan's digest, and the apply job
  refuses any other bytes.

A merge that changes nothing a stack is built from does not plan it. One
whose plan changes nothing skips its approval and apply, and the run ends
green.

## What reaches the pull request, a log, or an artifact

Nothing of a value. A pull request's checks are read by everyone with the
repository; a run's log by everyone who can see the run; an artifact by
everyone signed in to dagron.

| Holds every value in the clear | Where it goes |
|---|---|
| The plan's text | `/dev/null`. The log gets the counts, the check gets addresses and actions |
| The plan's JSON | a shell variable, piped to `dagron-step-tf graph` |
| The saved plan, PR | a private temporary, removed when the job ends |
| The saved plan, deploy | encrypted with `tf_plan_key` (a secret of the `production` environment) before it is an artifact; the approval pins the ciphertext's digest; only the apply job decrypts it |
| `apply`'s `Outputs:` | cut from the log as it streams |

The graph (`tfgraph.json`) is what is shown: addresses, actions, and each
attribute's change, with what the plan marks sensitive and anything named
like a secret masked ([`dagron-step-tf`](../../../crates/dagron-step-tf/)).
An error terraform writes to stderr can still quote a value; it stays in
the log so that the failure can be read.

## When someone else touches the state

GitOps assumes main is the only writer. Someone will still apply from a
laptop, or another tool will hold the lock. What the pipelines do then. Each
row was run, with these scripts under `dagron-ci-exec` and OpenTofu 1.13.9,
against a backend that keeps its locks as S3, GCS and HTTP backends do (a
lock is released only by whoever took it):

| What happens | What dagron does | The job says |
|---|---|---|
| A peer holds the state lock while a plan or an apply starts | waits for it, up to `TF_LOCK_TIMEOUT` (default 10m), then carries on | nothing: it waited |
| The lock is held past `TF_LOCK_TIMEOUT` | fails, having changed nothing | exit 75, and its summary names the lock: its ID, who holds it, their operation, since when. Re-run when they are done |
| A peer **applies** between the approval and the apply | terraform refuses the approved plan as stale; nothing is applied | exit 3, "the state changed after the plan was approved": run the pipeline again, and approve the new plan |
| A peer's apply made something the repository does not have | the deploy's plan would destroy it to match main, and **refuses**: a deploy destroys only what main removed (a resource whose `resource` block this stack's history once held, or, for one inside a module, the shared `infra/modules`' history; any shared module's, not only the ones this stack calls, so a same-named block there also counts). `TF_ALLOW_UNMANAGED_DESTROY=1` on the job overrides it | exit 4, the addresses, and the ways out: declare it in the code, or remove it on purpose in a commit |
| A deploy's apply is cancelled | terraform hears the cancel once, finishes the resource in hand, writes the state and releases its lock (in about a second here); the job waits for it. `stop_grace_secs: 600` gives it the time: without it a job has 10 s, and is then killed holding the lock | the job is cancelled (143). What was half made is in the state, and the next deploy finishes or replaces it |
| A deploy's job is killed mid-apply (a node lost, an out-of-memory kill) | the lock stays held: nobody released it | the next plan fails with exit 75, naming the lock, and the failed run's page shows it, with **Request unlock** (below). An approver confirms no apply of that stack is running anywhere (forcing a lock its holder still has lets two applies write one state), and `terraform-unlock` releases it, on the record |

### Releasing a lock, from dagron

A job blocked past `TF_LOCK_TIMEOUT` also writes `lock.json` (the stack, the
lock's ID, who holds it, their operation and since when: names and times,
no values). A failed run's page in dagron shows each such lock, and
**Request unlock**:

1. asks dagron-ci, through dagron-api (`POST /api/ci/runs`, as you: your
   right to run it is dagron-ci's to decide), for a run of
   `terraform-unlock` with that stack and ID, for the run's repository and
   ref. Asked twice, it is the same run;
2. that run waits in **Approvals** for `group:platform`, whose gate says to
   approve only once no apply of that stack is running;
3. approved, its `unlock` job runs `force-unlock` with the production
   environment's credentials: nobody's laptop, and the run records who
   asked, who approved, and which lock. Where the lock is gone by then (its
   holder finished, or the backend dropped a dead holder's lock), it forces
   nothing and says the lock was already released.

Nobody needs a terminal. The same is still there for one who prefers it:
`dagron-ci run --remote … --input stack=… --input lock_id=…`.

Deploys never contend with each other: `concurrency` runs one at a time.
Pull request plans never contend with anything: they read the state without
locking it (`-lock=false`), since they write nothing.

## Setting it up

1. **The runner image.** Build `infra/ci/Dockerfile`, push it, and name it in
   both pipelines (`docker_image:`). It runs as UID 65532, and `tofu init`
   writes `.terraform/` into the stack's directory: a checkout the executor
   makes is writable by any user, but an operator-selected workspace (one the
   executor does not check out into) must be writable by 65532 too.
2. **A remote backend.** The jobs are containers that end: state cannot live
   in the workspace. Replace the stacks' `backend "local" {}` with yours (s3,
   gcs, azurerm, …), and the app stack's `terraform_remote_state` likewise.
   (`TF_STATE_DIR` points the demo's local backend at a shared directory;
   leave it unset with a remote one.)
3. **dagron-ci on the repository.** [`docs/CI_QUICKSTART.md`](../../../docs/CI_QUICKSTART.md):
   the GitHub App or a GitLab hook, `CI_GITHUB_CHECKS=on` for the check runs
   that carry the summary, `CI_GITHUB_PR_COMMENT=on` for the comment that
   links the run.
4. **The artifact API.** The plan and apply jobs pass the graph and the
   encrypted plan through dagron-api: the engine's operator sets
   `DAGRON_ARTIFACT_API_URL` to dagron-api's **`/task/v1/artifacts`**, the
   whole URL (`https://dagron.example.com/task/v1/artifacts`): it is used as
   written, and the server's root alone answers the jobs' uploads with 405
   ([CONFIG.md](../../../docs/CONFIG.md)).
5. **The `production` environment**, with its policy and its secret:

   ```sh
   API=https://dagron.example.com/api      # dagron-api, signed in as an admin (cookies.txt)
   ORIGIN=https://dagron.example.com       # the same host, no path: sent as Origin with each write
   ID=$(curl -fsS -b cookies.txt -H "Origin: $ORIGIN" -H 'content-type: application/json' \
          -d '{"name":"production","description":"Terraform deploys from main"}' \
          "$API/environments" | jq -r .id)
   # Only main may use it, and only the deploy and the unlock: no pull
   # request's run, and no other pipeline, is given its secrets.
   curl -fsS -b cookies.txt -H "Origin: $ORIGIN" -X PUT -H 'content-type: application/json' \
     -d '{"allowed_trust":["trusted"],"allowed_refs":["refs/heads/main"],"allowed_pipelines":["terraform-deploy","terraform-unlock"]}' \
     "$API/environments/$ID/policy"
   # The key the saved plan crosses between jobs under: random, long, never in the repository.
   jq -n --arg v "$(openssl rand -base64 48)" '{value: $v}' |
     curl -fsS -b cookies.txt -H "Origin: $ORIGIN" -X PUT -H 'content-type: application/json' -d @- \
       "$API/environments/$ID/secrets/tf_plan_key"
   ```

   Or the console's Environments page. Secrets need the server's
   `DAGRON_ENV_SECRET_KEY`; the policy's parts are in
   [`HOWTO.md`](../../../docs/HOWTO.md), "Who may use an environment".
6. **Who approves.** The `approvers: ["group:platform"]` on each review are
   dagron users in the `platform` group; dagron-api enforces it.
7. **Cloud credentials without a stored key.** `identity: { oidc: … }` on the
   plan and apply jobs, and a cloud role that trusts dagron's issuer for this
   repository and environment ([CI_SECURITY.md](../../../docs/CI_SECURITY.md#a-jobs-identity)).
   Give the pull request's plan a role that can read and not write (the
   commented `terraform-plan` environment in `terraform-pr.yaml`). A pull
   request's plan runs its author's code (`init` fetches the providers and
   modules it names; a `data "external"` runs a program), so whatever that
   role can read, the author can read: give the `terraform-plan`
   environment a policy that admits trusted pull requests only
   (`"allowed_trust":["trusted"]`), never a fork's.

`terraform-unlock` runs in `production` too (it needs the state backend's
credentials), so the policy above names it; start it on `main`, the one ref
the policy admits.

**Deploy main once before the first pull request.** app reads network's
state (`terraform_remote_state`): until network has been applied, there is
no state with its outputs, and any plan of app, a pull request's included,
fails reading it. Merge (or push) the stacks to `main` first, approve the
deploy, and let both apply; pull requests plan against that from then on.
The same holds for any stack that reads another: the one it reads is applied
first.

Adding a stack: a directory under `infra/stacks/`, a `plan_<stack>` job in
`terraform-pr.yaml`, and `plan_`, `review_` and `apply_<stack>` in
`terraform-deploy.yaml`, after the stacks it reads.

## Drift

A pipeline runs on events, not on a clock. To find drift (the real
infrastructure moved away from the state), schedule
[`examples/terraform/drift_check.yaml`](../../terraform/drift_check.yaml) as
a dagron workflow: it logs which resources drifted, and never their values.
The fix is a pull request, like any other change.

## What this does not do

- **No comment commands.** Nobody types `plan` or `apply` in a pull request:
  a push plans, a merge deploys. (dagron-ci does not read pull request
  comments.)
- **The pull request's approval is not checked by dagron.** Require reviews
  on `main` in the git server's branch protection: a merge is what starts a
  deploy. The approval of the apply is dagron's, by `group:platform`.
- **No lock from pull request to merge.** Two pull requests may both plan;
  the deploy plans again after each merge, against what is there then, and
  `concurrency` makes deploys take turns.
- **The person who merged may approve the apply.** `not_triggerer` names the
  run's trigger, which is dagron-ci's own for a push; split the duties with
  `approvers`.
- **Running it before it is pushed:** `dagron-ci validate` checks the three
  files, and `infra/ci/*.sh` run anywhere with `TF_STATE_DIR` and
  `DAGRON_ARTIFACTS` set (a directory stands in for the artifact API).
  `dagron-ci run` does not run the plan jobs: its one-shot engine has no
  artifact API, and refuses a job that asks for one. The pipelines run on a
  server with dagron-api.

## How it was run

The whole journey, on a dagron of its own: a git server (smart HTTP) in the
forge's place, Postgres, the engine (local executor, the artifact API on,
environment secrets on) and dagron-api; the pipelines compiled by
`dagron-ci compile` and submitted as dagron-ci submits them, by a user in
`ci:trigger` with the event's trigger record, so that `production`'s policy
(`refs/heads/main` only) was the one that decided.

1. The first deploy of main: both stacks planned, `review_network` shown to
   an admin outside `group:platform` as "you are not permitted to decide",
   approved in the console by a member, applied; then app, after network,
   the same.
2. A pull request giving network a third zone: its check's summary "`network`:
   1 to create", the run's graph; app planned too (network changed), no
   changes.
3. The merge: network's plan approved ("+ subnet, 1 of 3, `["c"]`") and
   applied; app planned against network's new outputs, no changes, its
   approval and apply skipped; the run green.

A merge that changes only app (network has nothing to apply, so its review
and apply are skipped) depends on `plan_app`'s `trigger_rule: none_failed`,
under which a skipped dependency is not a failure (dagron-core's
`trigger_rule_ready`); that path was added after the rig run and has not
been run on it.

In no run's log, and in no file of dagron-api's artifact store, was there a
value of a plan, the app's sensitive password, or the plan key: the store
held the graphs, the plans encrypted (`Salted__…`), and the approvals'
digests. The lock and stale-state rows above were run with these scripts
under `dagron-ci-exec`, against an HTTP backend that keeps its locks.
