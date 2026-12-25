# Upgrading dagron

How to move an installation to a new release, and what each release asks of you
before you do. The general procedure is short; the per-release sections are the
part to read every time.

- [The procedure](#the-procedure) — back up, one engine first, then the rest
- [Upgrading to 0.13.1](#upgrading-to-0131) — from 0.13.0
- [Upgrading to 0.13.0](#upgrading-to-0130) — from 0.12.x
- [Upgrading to 0.12.0](#upgrading-to-0120) — from 0.11.2
- [Upgrading to 0.11.2](#upgrading-to-0112) — from 0.11.1
- [Upgrading to 0.11.1](#upgrading-to-0111) — from 0.11.0
- [Upgrading to 0.11.0](#upgrading-to-0110) — from 0.10.0
- [Upgrading to 0.10.0](#upgrading-to-0100) — from 0.9.x
- [Upgrading from 0.8.x](#upgrading-from-08x) — the frontend image is gone
- [Rolling back](#rolling-back)

The detail behind every step — what the state is, how migrations work, and what
to do when one fails — is in [`BACKUP_RECOVERY.md`](BACKUP_RECOVERY.md).

## The procedure

dagron's only state is its database. Migrations are embedded in the engine and
applied when it starts; they are **forward-only**, so the backup you take first
is the only way back.

1. **Back up.**

   ```sh
   # Postgres
   pg_dump -U dagron -d workflow -Fc -f "workflow-$(date -u +%Y%m%dT%H%M%SZ).dump"
   # SQLite — safe while the daemon runs (WAL mode)
   sqlite3 workflow.db ".backup 'workflow-backup.db'"
   ```

   Never copy a running SQLite `workflow.db` on its own: the `-wal` and `-shm`
   files beside it hold committed data.
2. **Read the section for the version you are moving to**, below. Some releases
   need a setting or a permission in place *before* the new engine starts.
3. **Stop ingestion** — pause schedules, stop whatever submits runs — and let
   running work drain. Work that is still running when an engine stops is not
   lost: its lease expires (30 s by default) and the next engine re-dispatches
   it, so tasks must be safe to run twice.
4. **Upgrade one engine first.** It applies the migrations. Check it exited
   cleanly and that `GET /healthz` on its ops API answers before you touch the
   rest. Two engines starting at once against an unmigrated database both try to
   apply the same migrations; one wins and the other may exit.
5. **Roll the remaining engines, then `dagron-api`, then the GitOps worker**, and
   resume ingestion.

### Compose

The quickstart pins every image to `DAGRON_VERSION`:

```sh
DAGRON_VERSION=0.10.0 docker compose -f compose.quickstart.yaml pull
DAGRON_VERSION=0.10.0 docker compose -f compose.quickstart.yaml up -d
```

(`podman compose` works the same.) A checkout of a newer `compose.quickstart.yaml`
already defaults to its own release.

### Helm

The chart pins matching image tags for every component, but one `helm upgrade`
rolls the engine, `dagron-api` and the GitOps worker Deployments together, and
nothing in the chart waits for the engine's migrations before the others start.
So stage it, the same way as the procedure above. Read the release's section
first: 0.10.0 changes the chart's defaults.

```sh
# 1. The new chart with ONE engine on the new image, everything else still on
#    the old one. Use your current versions for the two old tags.
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.10.0   --reuse-values   --set engine.replicas=1   --set dagronApi.image=mancube/dagron-api:0.9.2   --set gitops.image=mancube/dagron-gitops:0.9.2
# 2. Wait for it. The engine applies the migrations before it starts its API,
#    so /healthz answering means they are done. The chart sets no readiness
#    probe, so a finished rollout alone does not. (The Deployment is
#    dagron-engine unless you set fullnameOverride.)
kubectl rollout status deployment/dagron-engine
kubectl port-forward deployment/dagron-engine 8080:8080 &
curl -fsS http://127.0.0.1:8080/healthz && kill %1
# 3. Everything on the new release, at your usual engine count.
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.10.0   --reuse-values   --set engine.replicas=<your count>   --set dagronApi.image=mancube/dagron-api:0.10.0   --set gitops.image=mancube/dagron-gitops:0.10.0
```

The chart's default is one engine; if you run one, step 1's `engine.replicas` is
already right. Drop the `gitops.image` lines if the worker is not enabled.

#### Image tags, and Helm before 3.14

`--reset-then-reuse-values` (Helm 3.14 and later) takes the new chart's
defaults, the image tags among them, and keeps the values you set. **An image
tag you set yourself is one of those**: if you once set `engine.image`,
`dagronApi.image`, `gitops.image` or `ci.image`, or an image in
`engine.extraEnv` (such as `DAGRON_CI_EXEC_IMAGE`), the upgrade keeps your old
tag for it. Check with `helm get values dagron`, and `--set` each one you set
to the new release's tag on the upgrade.

Before Helm 3.14 there is no `--reset-then-reuse-values`, and `--reuse-values`
keeps the old chart's defaults, its image tags included. Set every image to the
new release's tag instead, the same `--set` lines as step 3 above, for each
component you run:

```sh
V=<the new release>
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version "$V" --reuse-values \
  --set engine.image=mancube/dagron-engine:"$V" \
  --set dagronApi.image=mancube/dagron-api:"$V" \
  --set gitops.image=mancube/dagron-gitops:"$V" \
  --set ci.image=mancube/dagron-ci:"$V"
```

A setting the new chart added is absent from the values `--reuse-values`
reuses, so it takes the template's own fallback: read the release's section for
any you need.

### Binaries

Stop the engine, replace the binary, start it. Same order as above when you run
more than one.

## Upgrading to 0.13.1

From 0.13.0 (from 0.12.x, read 0.13.0's section first and go straight to
0.13.1). There is nothing to migrate and no setting to change. What differs:

- dagron-ci runs a fleet job again when the machine it ran on is lost, and
  refuses a pipeline file that comes to more than 16 MiB in memory (64 MiB for a
  commit's files together). A file has to repeat itself many times over, by
  aliases or references, to get there.
- A remote runner does not run a task again whose success it could not report.
  Update the runners for it, not only the servers.
- The console opens a failed run on the task that failed.

If you set `DAGRON_LOST_WORKER_LIMIT=1` to get around that in 0.13.0, you can
take it off once dagron-ci is on 0.13.1.

## Upgrading to 0.13.0

From 0.12.x (from 0.11.x, read 0.12.0's section first). The full list of
changes is the [changelog](../CHANGELOG.md)'s 0.13.0 section; this is what an
upgrade has to act on. Most of it concerns dagron actions, which are off
until you turn them on (`DAGRON_ACTIONS_PROPOSE`, default off): where no
action is proposed, read the order of the engines (below), the migrations,
the read scope and the table.

```sh
DAGRON_VERSION=0.13.0 docker compose -f compose.quickstart.yaml pull
DAGRON_VERSION=0.13.0 docker compose -f compose.quickstart.yaml up -d
# or, with dagron-ci: the same two lines against compose.ci.yaml
# or, with Helm 3.14 or later, staged as "Helm" above shows:
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.13.0 --reset-then-reuse-values
```

An image tag you once set yourself is kept by that upgrade, and Helm before
3.14 has no `--reset-then-reuse-values`: for either, see
[image tags, and Helm before 3.14](#image-tags-and-helm-before-314). The
chart's own images (the engine, dagron-api, dagron-ci, gitops) named without
a tag take `global.imageTag`, or else the chart's appVersion, 0.13.0.

**Before you change any image:**

1. On every dagron-api, set `DAGRON_ACTIONS_SWEEP_SECS=0` and
   `DAGRON_ACTIONS_PROPOSE=off`, and keep them so until every dagron-api
   replica runs this version (the rollout order below says why, and when to
   set them back). A replica from before cannot read what the sweeper
   writes, nor hold the new `Idempotency-Key` rule.
2. **Resolve any target with more than one open action intent**
   (recommended). This
   release holds one open intent a target (`DAGRON_ACTIONS_OPEN_PER_TARGET`
   takes `1` alone), and an install that ran with a cap above one, or `0`,
   may have left more. Find them:

   ```sql
   SELECT target, array_agg(id ORDER BY created_at) AS intents
     FROM action_intents
    WHERE (state IN ('proposed', 'planned', 'awaiting_execute')
           AND COALESCE(dagron_try_timestamptz(plan_expires_at) > now(), false))
       OR state IN ('awaiting_approval', 'applying', 'verifying', 'recovering')
    GROUP BY target HAVING COUNT(*) > 1;
   ```

   For each, withdraw all but one (`POST /api/actions/intents/{id}/withdraw`)
   or let them finish, until the query finds none. Skipped, the upgraded
   sweeper still settles every intent (an `applying`, `verifying` or
   `recovering` one is not withdrawn, and only the sweeper ends it), but on
   such a target it makes no recovery run and takes no execute
   (`409 target_shared`) until one open intent is left: each pass says so
   at error, a `recovering` one there counts in
   `dagron_action_intents_unsettleable`, and `GET /api/metrics` reports
   `dagron_action_targets_shared`.
3. Take the backup, as always.

**Where actions are proposed (`DAGRON_ACTIONS_PROPOSE=on`) or their accounts
granted (the chart's `actions.rbac`), roll out in this order:**

1. Set `DAGRON_ACTIONS_PROPOSE=off` on every dagron-api, so no proposal is
   taken while the versions are mixed. A dagron-api from before this
   release makes a plan run with no provenance mark, which an engine of
   this release fails for good, migration `130`'s backfill having already
   run. Intents already made are still settled while it is off, by the
   action sweeper (`DAGRON_ACTIONS_SWEEP_SECS`) of an upgraded dagron-api.
2. Upgrade every engine (and so run migration `130`), then every
   dagron-api. The engines go first, with proposing off, so that no new
   intent is made, and so no run newly held (below), until the new code
   runs everywhere: an engine from before this release purges runs by
   retention in batches, and a batch that holds the plan or apply run of an
   intent not final yet fails whole (migration `131`'s trigger, below), so
   that engine's retention stalls until the intent ends. Upgrade every
   engine before any intent can be held; where an older engine must stay
   up longer, turn its run retention off (`GC_RETENTION_SECS` unset), or
   raise it past the window, until it is upgraded.
   **Upgrade every dagron-api before the sweeper of any can make
   `recovering` intents or a `verdict`:** a dagron-api from before this
   release reads neither (a `GET` of such an intent answers `500` there).
   During a rolling upgrade, keep the sweeper off on the upgraded replicas
   (`DAGRON_ACTIONS_SWEEP_SECS=0`) until every replica is upgraded, then
   set it back (its default is on), and keep proposing off
   (`DAGRON_ACTIONS_PROPOSE=off`, step 1) as long. Migration `131` holds
   an `Idempotency-Key` unique per caller (`idx_action_intents_key`); a
   dagron-api from before it looks a key up through the plan run's
   `run_idempotency` row alone, so for a key whose earlier intent's plan
   run was purged it inserts a second intent, which the index refuses: the
   proposal fails with a `500` on that replica, and so does every retry of
   it there, writing nothing. With proposing off, no replica gets that far
   (each refuses the proposal `403 actions_disabled` first).
3. Only then turn `actions.rbac` on, or keep it on: the chart renders the
   class accounts only for an engine image of this release or later
   (0.13.0; a tag that is no version, only with
   `actions.provenanceCapableImages=true`), since an engine from before
   runs any `kube-action` task that names a class's account, with or
   without an intent.
4. Turn `DAGRON_ACTIONS_PROPOSE` back on once every dagron-api is
   upgraded. An intent proposed through an old dagron-api during the
   window, whose plan run then failed at dispatch for having no mark, is
   cleared and proposed again: the sweeper settles it `refused` with
   `plan_failed`, freeing its target; or withdraw it
   (`POST /api/actions/intents/{id}/withdraw`). Then propose the action
   again.

**Going back to a dagron-api from before this release, on the same
database, is not safe once the sweeper has written a `recovering` intent or
a `verdict` (or a rollback intent, or a recovery run).** A dagron-api from before reads none of them (a `GET` of such an
intent answers `500` there), and nothing it runs settles a `recovering`
intent, so its target stays held; setting `DAGRON_ACTIONS_SWEEP_SECS=0` on
the upgraded replicas frees nothing. First stop every sweeper: set
`DAGRON_ACTIONS_SWEEP_SECS=0` on every dagron-api replica, and let the
passes under way end (one ends within a few minutes; a replica's log says
each pass it ends). A sweeper still running can write either while you
look. Then check that no intent is in either, and check again right before
traffic goes back to an older dagron-api:

```sql
SELECT id, state, target FROM action_intents
 WHERE state = 'recovering' OR verdict IS NOT NULL
    OR kind <> 'change' OR recover_run_id IS NOT NULL;
```

Where either check finds any, do not switch: keep upgraded dagron-api
replicas serving the actions routes (`/api/actions/…`; a final intent keeps its `verdict` for good, so
this does not clear by waiting), with one of them sweeping, or restore the
pre-upgrade backup ([Rolling back](#rolling-back)), which discards
everything written since.

Migrations `131` and `132` also have the database keep the plan, apply and
recovery runs of an intent not final yet: a `BEFORE DELETE` trigger on `workflow_runs` refuses
to delete one (SQLSTATE `DG001`, "run … is the plan, apply or recovery run
of an action intent not final yet"). This release's retention and archive skip
such runs and never meet it; an older engine or dagron-api still running
beside the upgraded database (or a hand `DELETE`) now fails instead of
deleting one, and an older engine's retention batch that holds one fails
whole, and is tried again at its next sweep, until the intent ends. A
teardown on purpose (a hand `DELETE` of runs an open intent still holds)
lets it through for one transaction with
`SET LOCAL dagron.allow_open_intent_run_delete = 'on'`: an override any role
that may delete runs can set for its own transaction, so the trigger is a
guard against accidents, not against a role that may delete runs; dagron
itself never sets it. (Dropping a tenant's database
or schema deletes no row, and needs none.)

On any fallback to an older dagron-api, keep proposing off on the older
replicas (`DAGRON_ACTIONS_PROPOSE=off`): a build from before this one does
not count a `recovering` intent as holding its target, so it would admit a
second intent on a target a `recovering` one holds. 0.12 has no actions
routes at all, so this concerns only unreleased builds of 0.13 that had
them.

**A `recovering` intent is ended by its recovery run.** The sweeper makes
its `action-recover` run and settles the intent from the run's verdict
(`rolled_back`, `succeeded`, or `rollback_failed` with its target
quarantined): no hand edit is needed, and none is supported (one would
free a target the recovery did not vouch for, and write no audit row).
Until the intent is final it holds its target, and its plan, apply and
recovery runs are kept from retention and an archive's purge. A
quarantined target is cleared by an admin
(`POST /api/actions/quarantine/{target}/clear`), having looked at it.

**Migrations: 12 on Postgres (`122` to `133`), 6 on SQLite (`093` to `098`),
and dagron-ci's schema is unchanged.**
Every one adds: columns with no default or a default, an index, a table
(`126` and `127` each add a table; `129` adds the action intents' two,
`action_intents` and `action_decisions`; `132` adds `action_quarantine`; SQLite's `096` adds the
runners' tables), or a function (`129` adds `dagron_try_timestamptz`; `131`
the trigger on `workflow_runs` below, which `132` replaces; `133`
`dagron_try_jsonb`, which the read scope below asks, and changes no table).
Nothing is dropped; two rewrites: `130` marks the plan runs of action intents
made before it (`workflow_runs.action_intent_id`, one `UPDATE` of those runs
alone), and `131`, where two intents of one caller share an
`Idempotency-Key` (one made after the first's plan run was purged), clears
the key of all but the newest, before it holds the key unique (it names the
intents it cleared in a `NOTICE`, in the migrator's log); `131` also
puts back `action_intents`' state `CHECK` with `recovering` in it, and
leaves `settle_tried_at` unread. `131`'s `CHECK` and its indexes take table
locks on `action_intents` while they are made (the `CHECK` re-added reads
every intent under an exclusive lock; the unique key index, and the new
`idx_action_intents_state` and `idx_action_intents_final_updated`, block
writes to it as they build): brief at the volumes actions have, but
proposals, executes and the sweeper wait for them; `132` puts a `CHECK` on the new `action_intents.kind` (default `change`), with the same brief lock. On Postgres `125` builds an index
`CONCURRENTLY`, on `task_runs`: writes go on while it builds, and the first
engine's start waits for it. Take the backup first, as always.

**Upgrade the engines that set `DAGRON_UNTRUSTED_ISOLATION_FLOOR` first**,
then the other engines, then dagron-api. An engine of 0.13 says it is up in
the `engine_presence` table, and dagron-api refuses a run that is not trusted
where engines are up and none of them has such a floor (below). An engine of
0.12 writes no row and is not seen: while 0.13 engines without a floor are up
and the engine that has one is still 0.12, such runs are refused, though that
engine would have run them. Once an engine of 0.13 with the floor is up, a
restart of it does not refuse them: it lapses its row as it stops, and a row
with the floor seen within the hour keeps such runs taken.

In a mixed fleet an agent task's deadline can be an earlier park's. Where an
engine of 0.13 parked a task, a dagron-api of 0.12 took its answer and an
operator retried it there, the old deadline stays on the row, and an engine
of 0.12 that parks it again writes none of its own. If that deadline is
already past, the sweep sees that the task's message to the agent is newer
and leaves the task waiting. If it is not yet past, the task fails when it
comes, sooner than a fresh 15 minutes would. Retry such tasks from a
dagron-api of 0.13, which clears the deadline, or once the roll is done.

**Network allowlists on Kubernetes need the network sentinel, and an exec
image of 0.13, before the engine.** An engine of 0.13 told of allowlists
(`DAGRON_TASK_NETWORK_ALLOWLISTS`) does not start without the Service
`dagron-task-network-sentinel` in the task namespace (of one TCP port, with a
selector and a cluster address) and get on `services` there; and it does not
start where a list's rules may take the sentinel in (a rule of
`podSelector: {}` with no ports, `0.0.0.0/0`, a block of the pod or service
ranges). Where the sentinel's pods are not up yet, it starts, warning, and
hands each task held to a list back to wait, without spending an attempt,
until one is; but once it has read the sentinel with no pod up for
`DAGRON_KUBE_SENTINEL_WAIT_SECS` (600 s), such a task is refused, not
handed back. To recover from that, bring the sentinel's pods up (with the
chart, a sentinel image the cluster can pull: `engine.taskNetworkSentinel.image`),
see them ready (`kubectl get pods -n <ns> -l
app.kubernetes.io/component=task-network-sentinel`), then retry the refused
tasks. The chart makes the sentinel with
`engine.taskNetworkSentinel` (`create: false` leaves it to you), and the
engine's Role gains the verbs with `engine.taskNetworkAllowlists`, whether
the chart makes the sentinel or not: get on `services`, and patch on `pods`,
with which the engine clears a task's pod once the sentinel stood still
through its gate (see `docs/HARDENING.md` on who else may patch pods there).
Apply the release's chart before the engine rolls, with
`DAGRON_CI_EXEC_IMAGE` on 0.13, whose `dagron-ci-exec` has `sentinel` and
`wait-cleared` and takes `wait-allowlist SECS PROBE`. An exec image of 0.12
runs no sentinel, and its gate fails each such task "older than this
engine". A list may now allow the API server.

**From here on, the exec image must be the engine's own version or newer,
and must roll before the engine or with it.** The engine writes each task's
gate and clearance as the release's `dagron-ci-exec` reads them (a
clearance always carries its pod's word: `wait-cleared SECS FILE WORD`); an
exec image older than the engine may not read what it writes, and its init
containers then fail the task. That is `DAGRON_CI_EXEC_IMAGE`, the image of
the tasks' init containers. Roll it first, or in the same apply as the
engine, never after it. Such a skew shows as the task's init container
`wait-cleared` printing `dagron-ci-exec: unknown arguments` and its usage, and
the task failing there. The sentinel's pods only run `dagron-ci-exec sentinel
PORT`, which this release did not change: `engine.taskNetworkSentinel.image`
needs an exec image that has `sentinel` (0.13 or newer), not the engine's own
version.

The engine's log lines for a task waiting to start changed wording. A task
on a full quota still logs "task waiting on namespace quota", but "pod
refused for namespace quota and this task does not wait" is now "task
handed back for namespace quota and this task does not wait", and the
summary "tasks are waiting on namespace quota" is now "tasks are waiting to
start, on namespace quota, a network sentinel with no pod up, or the
executor's API". A wait on the sentinel logs the same lines with "the
namespace's network sentinel" in place of "namespace quota"; a wait on the
executor's API (a read or write of the task's pod that failed, a pod that
kept changing, or an earlier attempt still stopping, which 0.12 logged as a
wait on namespace quota) with "the executor's API (...)", and its refusal
now begins "not started: waiting on the executor's API: ". A grep or alert
on the old wording needs the new. The metrics keep their names
(`scheduler_quota_refusals_total`, `scheduler_tasks_waiting_on_quota`) and
count all three waits, as 0.12's counted the earlier attempt's. While
engines roll, a 0.12 replica reads a sentinel or API refusal as a quota
wait until it is replaced, and logs it, or fails it at the bound, with the
quota's remedy; the wait itself is the same, so this is harmless.

The chart's sentinel image is `DAGRON_CI_EXEC_IMAGE`'s `value` in
`engine.extraEnv`. Where that variable is set with `valueFrom`, the chart
cannot read it at render and refuses: set `engine.taskNetworkSentinel.image`
to the 0.13 exec image before you apply the chart.

A NetworkPolicy of yours in the task namespace that selects the sentinel's
pods (a default-deny ingress over every pod, say) must let every pod in on
the sentinel's port, 8080 by default: an ingress rule on that port (by
number, or by the name `sentinel`) whose `from` is absent, or has a peer
that selects every pod of the namespace or of every namespace:
`{podSelector: {}}`, `{namespaceSelector: {}}`, or both empty together. A
`from` of some pods, or of an `ipBlock` (even `0.0.0.0/0`, since whether a
block matches a pod's own address is the CNI's to decide), is taken to
keep some task out. The chart adds no such rule
for you, and the engine refuses every task held to an allowlist until there
is one. Only `networking.k8s.io/v1` policies are read: one of your CNI's own
kinds (Cilium's, Calico's) must not hold the sentinel's pods.

**Who reads an action intent, and its runs, changes.** An intent, and the
plan, apply and recovery runs it made, are read by an admin, its proposer and
an approver its decision names alone. Anyone else, a viewer and an agent's
token included, is answered `404` for them (the intent routes, and every
route under `/api/runs/{id}` and `/api/archive/runs/{id}` for one of those
runs), and no longer sees them in `GET /api/runs`, search, the archive, the
pending approvals or the live feed. `GET /api/actions/quarantine` is an
admin's (`403 admin_only` for anyone else). A dashboard or a script that
read these with a viewer's or a service user's token reads them now with an
admin's, or not at all. Nothing is to be set: every other run is read as
before.

The scope holds once no old dagron-api serves. During a rolling upgrade, an
instance of the old version still answers every authenticated caller for
these runs (their details, logs and artifacts), and a live feed opened on one
stays unfiltered until it closes; migration 133 changes nothing the old
version asks. The cutover is the moment the last old instance, and every
stream open on it, is gone. Drain the old API instances (wait out or close
their streams) before you expose the console to anyone other than admins
and an intent's proposers and approvers. Do not fall back to the old API
afterwards: it reads these runs unscoped again. Then check one allowed read
and one denied read: a run an intent made reads `200` for its proposer and
`404` for another user who is not one of its approvers.

The scope has a cost: every request by a caller who is not an admin under
`/api/runs/{id}` and `/api/archive/runs/{id}` (log polling and artifact
uploads included) now asks the primary one indexed query before the route
runs, and two more for a run an intent made (its intent and latest
decision). It is the primary's, not the read replica's, so a run just made is
seen. Allow for it in the primary's capacity and in `DAGRON_DB_MAX_CONNECTIONS`
where such reads are heavy.

**Days backfilled with `POST /api/schedules/{id}/backfill`.** Up to 0.12.1
that route gave its runs no `{{ ds }}`, `{{ ds_nodash }}` or
`{{ scheduled_time }}`, so a task that uses one may have succeeded without
doing its day. This lists the schedules it was used on, and the days:

```sql
SELECT b.schedule_id, b.logical_date, b.run_id
FROM schedule_backfills b JOIN run_triggers t ON t.run_id = b.run_id
WHERE t.kind = 'backfill' AND t.source = 'schedule:' || b.schedule_id
ORDER BY 1, 2;
```

Those days stay claimed, so the same schedule skips them. To run them again,
make a second schedule for the workflow with the same `cron_expr` and
`timezone` and `"enabled": false`, and backfill that one.

### Before you start

| If you… | What changed | Do this first |
|---|---|---|
| make changes through dagron-api with the session cookie (`dagron_session`) rather than a token: a script that signs in with `POST /api/login` and keeps the cookie (`curl -c`/`-b`, a client's cookie jar), or a client behind a proxy that rewrites `Host` | Every write (any method but `GET`, `HEAD`, `OPTIONS`) that the cookie authenticates, with no `Authorization: Bearer`, is refused `403 csrf_refused` unless the browser says it came from dagron-api's own origin (`Sec-Fetch-Site: same-origin` or `none`), or, without `Sec-Fetch-Site`, its `Origin` (else `Referer`) is dagron-api's own host and port or listed in the new `DAGRON_CSRF_TRUSTED_ORIGINS`. A write that sends none of those headers, as curl does, is refused. Requests with a bearer token are not affected, nor is the console dagron-api serves | For a script: send a token instead (`Authorization: Bearer`, from `POST /api/tokens` or the `token` the sign-in returns), or send `-H 'Origin: <the API's base URL>'` (scheme, host and port, no path) with the cookie. Behind a proxy that rewrites `Host` (so the `Origin` a client sends is not the host dagron-api sees), or for a non-browser client that sends an `Origin` of its own: list that origin in `DAGRON_CSRF_TRUSTED_ORIGINS` (`https://dagron.example.com`; comma-separated, no `*`). The setting lets a request past this check and does nothing else: **a console served from another origin and signed in with the cookie is not supported**, with or without it (dagron-api's CORS grants no credentials, the console appliance's edge strips every `Access-Control-*` header, and the cookie is `SameSite=Lax`), so give such a tool a token. **The action routes keep their stricter check**: proposing, executing, withdrawing, rolling back, confirming a stop or clearing a quarantine (`/api/actions/*`), cancelling an action's run, and answering an action's apply gate take a cookie session only with `Sec-Fetch-Site: same-origin` or `none`; neither `Origin` nor this setting is enough there (a request the CSRF check lets through is then refused by the route: `403 cross_site`, or a plain-text `403` beginning `action_run:` from run cancel and a gate answer). A script that does any of them uses a token. A value that is not a list of origins stops dagron-api at the start |
| forward audit records to a central sink (`DAGRON_AUDIT_SINK_URL`, enterprise) over plain `http://` to another host, with `DAGRON_AUDIT_SINK_TOKEN` set | dagron-api refuses that sink at the start (an error log; the API starts, and only the local `audit_log` records), as the bearer and every record would cross the network in the clear. Its forwarder also follows no redirect now: a sink that answers `3xx` (an http-to-https upgrade, a moved endpoint) gets nothing delivered, each a warning | Point `DAGRON_AUDIT_SINK_URL` at the sink's `https://` endpoint, and at its final one, not one that redirects. Or, where the network between is trusted, set `DAGRON_AUDIT_SINK_ALLOW_PLAINTEXT=true`. A sink on this machine (`localhost`, `127.0.0.1`, `::1`) is taken over http as before |
| run `type: agent` tasks | They used to wait for their answer without limit. Now each waits until its `timeout_secs`, or 15 minutes where it names none (under `DAGRON_MAX_TASK_TIMEOUT_SECS`), and past it fails `walltime-exceeded`, not retried by itself; an answer that comes later changes nothing | Give the task of an agent that thinks for longer a `timeout_secs`. A task parked before the upgrade has no deadline and keeps waiting: cancel or rerun it if it should not |
| run `dagron-step-mcp` tasks with no `timeout_secs` | Where the task's `command[0]` is `dagron-step-mcp` it is given 15 minutes, not 25 s, under `DAGRON_MAX_TASK_TIMEOUT_SECS`. One that runs it through a shell (`sh -c`) is not seen, and keeps 25 s | Nothing, unless you relied on 25 s to end a hung call: then set `timeout_secs`. Give a task that runs the step through a shell its `timeout_secs`. With `DAGRON_MCP_STEP_TIMEOUT_SECS` unset the step now takes the task's clock as its deadline where that is 300 s or more (it ended its call at 300 s, as an ordinary failure); where you set it, it still ends the call there, so raise it with `timeout_secs` for a call that needs longer |
| submit runs that are not trusted (`CI_FORK_PRS=untrusted`, a conversation's `ctx.task`) | dagron-api refuses one with a `422` naming `DAGRON_UNTRUSTED_ISOLATION_FLOOR` where engines are up and none of them has the floor; it used to be taken, and each of its tasks failed at dispatch. Where no engine is seen up, it is taken as before | Upgrade the engines with a floor first (above). dagron-ci of 0.13 posts the refusal on the commit as the pipeline's reason; one of 0.12 retries the event until its attempts run out |
| run segmented engine pools (`RUNNER_CLASSES`) or remote runners | A new setting, `DAGRON_UNSERVED_SECS`, fails a ready task whose runner class no engine or runner has served for that long, naming the class. It is off by default: nothing changes until you set it. An engine of 0.12 writes no presence row, so with it on, a class served only by 0.12 engines would look unserved | Once every engine and dagron-api is 0.13, set it on the engines, to 900 or more: well above a rolling restart of a class's only pool or a dagron-api failover ([CONFIG.md](CONFIG.md), [HA.md](HA.md)) |
| run an engine with no `RUNNER_CLASSES`, on Postgres, beside remote runners | It warns once at start, naming the runners' classes it will claim too (`agent-*` labels left out). Nothing else changes | Set `RUNNER_CLASSES` to the classes the engine serves, so a runner's class is left to the runners |
| run remote runners (`dagron-runner`) | A task's result now waits for the end of its log. Where a segment gets no answer, or a 5xx, 429 or 408, it is tried again, backing off to a minute between tries, for up to 15 minutes shared with the result, where the runner gave up after about four seconds and said the result without it. So while dagron-api cannot be reached a finished task keeps its place in `DAGRON_RUNNER_CAPACITY`, and a drain, even one past `DAGRON_RUNNER_DRAIN_TIMEOUT_SECS` or after a second signal, can wait that long before the runner exits; a line in the runner's log says so once a hold passes 4 s. A log dagron-api will not take (any 4xx) no longer holds the result: 409, 410 and 401 dropped it before, and now so does any other 4xx, which was tried again. dagron-api takes a log segment from a session whose lease has lapsed while its task is still held under its claim, as it takes the result, and answers `422` for a segment Postgres will not store (a NUL byte), where it answered `500`. Nothing changes in the protocol or the schema | Upgrade dagron-api before the runners, as before: a 0.12 dagron-api refuses a lapsed session's segment (410), and the runner then says the result without the rest of the log. Give a runner's supervisor a grace period with room for the wait (a pod's `terminationGracePeriodSeconds`), or accept that a kill at its end loses the result, which the session's sweep then hands on as a lost worker. A 0.12 runner keeps its four seconds |
| have an **action** workflow (`action:`) named `intents`, in any case: find it with `SELECT name, spec FROM workflows WHERE lower(trim(name)) = 'intents'` and look for `action:` in its spec | An action is proposed at `/api/actions/{name}/propose`, beside `/api/actions/intents/{id}`, where its intents are read: an action workflow so named could never be proposed, and saving it again is refused (`400`). A workflow of tasks so named is not affected | Rename it before the upgrade |
| have an **action** workflow (`action:`) named `quarantine`, in any case: find it with `SELECT name, spec FROM workflows WHERE lower(trim(name)) = 'quarantine'` and look for `action:` in its spec | The quarantine is listed at `/api/actions/quarantine`, beside an action's `/api/actions/{name}/propose`: an action workflow so named could never be proposed, and saving it again is refused (`400`). A workflow of tasks so named is not affected | Rename it before the upgrade |
| have an **action** workflow (`action:`) with an input named `apply_run`, `rolls_back_run` or `rolls_back_digest`: find one with `SELECT name FROM workflows WHERE spec ~ 'action:' AND spec ~ '(^\|[^a-z_])(apply_run\|rolls_back_run\|rolls_back_digest)["'']?\s*:'` and look for the name under its `action:`'s `inputs:` | Those names are now parameters of the runs dagron compiles from an action (a recovery run's apply run, a rollback's plan run and plan digest), as `intent_id`, `plan_run` and `plan_digest` are: a proposal of such an action is refused `400 input_reserved`, and saving it again is refused | Rename the input, and its uses in the action's target and steps, before the upgrade |
| have a workflow named `action-plan`, `action-apply` or `action-recover`, in any case (`Action-Apply` too) | Those names are the runs dagron compiles from an action workflow (`action:`), whose keys hold an action's target, and the drain lock. A workflow so named is refused on save (`400`), its YAML as a graph, and a run of it where every run is made; a resubmit of one of its runs is a `409`. Its runs already made can still be read, and cancelled by an admin (a compiled run with no intent is an admin's alone to cancel); a rerun, retry, clear or redrive of one is `409 action_run`, as for a compiled action run | Rename it (and its schedules, its `type: workflow` callers) before the upgrade: once upgraded it can no longer be run or saved under that name. Find its runs first: `SELECT r.id, r.status FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id WHERE lower(trim(d.name)) IN ('action-plan', 'action-apply', 'action-recover')` (and its dead letters: `SELECT id FROM dead_letters WHERE payload ~* '(^\|\n)name:\s*["'']?action-(plan\|apply\|recover)["'']?\s*(\n\|$)'`, which also finds a quoted name, `name: "action-plan"` or `name: 'action-plan'`). Let them finish, their artifact uploads drained, or discard them, before upgrading; one to be run again is run again under the renamed workflow, not in place. Once upgraded, a person's or a token's write of such a run's artifacts (`PUT`, `DELETE`, `…/upload`, `…/complete`) is `403`, and its rerun, retry, clear or redrive `409`, as for a compiled action run |
| run dagron-api on Postgres with an artifact store, the action sweeper on (`DAGRON_ACTIONS_SWEEP_SECS` above 0, its default 10), behind a server or pooler with an `idle_in_transaction_session_timeout` | The sweeper holds a lock transaction for each pass, idle for one unit at a time: its reads (60 s at most) and its write (170 s at most, 310 s for a recovery run's). Its start reads the server's `idle_in_transaction_session_timeout` and warns where it is set under 400 s, that worst case with 30 s of margin (builds of 0.13 before A4.3b warned under 120 s, then 260 s). A timeout that fires ends the pass, logged as failed, and the next pass tries again | Set it above 400 s for dagron-api's role (`ALTER ROLE … SET idle_in_transaction_session_timeout = '420s'`), or 0, on the server and on PgBouncer, whose own the start cannot see ([CONFIG.md](CONFIG.md), `DAGRON_ACTIONS_SWEEP_SECS`) |
| set `DAGRON_ACTIONS_OPEN_PER_TARGET` to anything but `1` (`0`, no cap, or more) | dagron-api stops at the start, naming the setting: one open action intent a target is now an invariant, not a default, as an apply, a recovery or a second apply on one target could otherwise write it at once, and nothing fences their writes yet | Unset it, or set it to `1`, before the upgrade |
| pin the action step's image (`DAGRON_STEP_KUBE_IMAGE`) to a release before this one | The sweeper's recovery runs and a rollback intent's plan run run the step's new operations (`recover`, `plan-rollback`), which a step from before does not know: it refuses the task at its start (its `with.op` is no operation it reads), and the task fails, not tried again. A recovery run that fails so ends its intent `rollback_failed` with the target quarantined (fails closed, never a write); a rollback's plan run that fails refuses the rollback intent | Move the pin (`DAGRON_STEP_KUBE_IMAGE`, the same on every engine and every dagron-api) to this release's step image, or unset it for the published one, before the sweeper runs (`DAGRON_ACTIONS_SWEEP_SECS` above 0) on any dagron-api, and before a rollback is proposed |
| mean to turn on action proposals (`DAGRON_ACTIONS_PROPOSE=on`; off by default) | A proposal starts a plan run under the action's ServiceAccount, which reads its target and dry-runs the change, and proposals are not yet granted action by action. On with `DAGRON_ACTIONS_PROPOSERS` unset or blank stops dagron-api's start | **Set `DAGRON_ACTIONS_PROPOSERS` to the group that may propose before turning it on.** `*` opens it to any session but a viewer's, on purpose (not recommended; the start logs a warning) |
| run, retry or clear runs of action workflows (`action-plan`, `action-apply`, `action-recover`) by hand, from a runbook or from automation, or redrive a dead letter holding one | `POST /api/runs/{id}/rerun`, a task's `…/retry` and `…/clear`, and `POST /api/dead-letters/{id}/redrive` of such a run answer `409` with a plain-text body starting `action_run:`, and change nothing: an action run is driven by its intent | Propose the action again (`POST /api/actions/{name}/propose`); update runbooks and automation that reran these runs |
| run a `kube-action` task you wrote by hand that names an action class's ServiceAccount (`service_account: dagron-action-*`), or set the chart's `actions.acknowledgeUnboundServiceAccounts` | Such an account now runs only the tasks of a run an action intent made (its plan run, or its apply run from `POST /api/actions/intents/{id}/execute`), as the run's provenance mark says (`workflow_runs.action_intent_id`, Postgres migration 130, SQLite 098). Any other task that names one fails at dispatch, not retried, saying so; the Kubernetes executor refuses such a pod too. On SQLite no run is an intent's, so no such task runs. The migration marks the plan runs of intents made before it, so they run on. The chart's `actions.acknowledgeUnboundServiceAccounts` is gone (a value still set is ignored) | Propose the action instead of running its step by hand. Drop the chart key from your values |
| answer the gate of an action's apply run | Through its intent alone: `POST /api/runs/{id}/tasks/{tid}/approve` (or `…/reject`) by a person among the approvers its decision named, never its proposer or who executed it, from this origin or with a token; the engine's management API refuses it (`409 action_run:`) | Answer it at dagron-api, as one of its approvers |
| have an action workflow (`action:`) whose `approval.approvers` is empty, or that has no `approval:` | An action's gate is answered by the approvers its decision names alone, and an empty list would let no one answer it (to a plain gate, empty is "anyone"). Such a workflow is refused on save (`400`), and a proposal of one already saved is `409 action_invalid`; a decision already made with none is answered by no one (`403`), and its gate times out | Before the upgrade, give each action workflow `approval: { approvers: [...] }` (an email, or `group:<name>`). Find them in the console or the API by their `action:` block |
| have a workflow whose task's `service_account:` is a template (`"{{ sa }}"`) | Saving it now expands it, with its parameters' defaults, as a run would (to judge the account a default fills in); what that expansion reports (a step task's `with:` the step refuses, in the workflow or a template it calls, or an action account a default fills in) is now a `400` on save, where it surfaced only when a run was made; other expansion errors are left to the run, as before | Save it once against a 0.13 dagron-api (or `dagron validate` it) and fix what it says |
| call dagron-api with a personal access token, from a client that treats every non-`401` failure as final | A token whose lookup the database does not answer is a `503` (`the credential could not be checked: try again`) on every route, where it was a `401`; nothing is let through on it. A `401` still means the credential is missing, bad, revoked or expired | Retry a `503` with a backoff; do not drop or rotate a token on it |
| write artifacts under `/api/runs/{run_id}/artifacts` (`PUT`, a direct upload begun, `…/complete`) for runs that may not be there (a guessed or pre-made id, a run already purged) | dagron-api answers `404` (`run not found`) for a run that is not there, before reading the body; it wrote under any id before. A completion of an artifact already recorded is still `200`, even once its run is purged; one not yet recorded whose run is gone is `404`, nothing written | Write artifacts only to a run that exists (make the run first); treat a `404` on an upload as the run being gone, not as a transient error |
| keep the checksums of a `dagron-step-sql parity` check (`parity.json`) and compare them with a later run's | The Postgres checksum changes over a float column with more digits than it used to keep, a `numeric` with no declared scale (against a scale above `PARITY_FLOAT_DIGITS`) or with a negative one, and text in a database that is not UTF-8. A check computes both sides afresh, so its verdict needs nothing kept; one that passed can now fail on a difference it did not see before | Run the check again with this release and keep the new `parity.json` |
| run a pipeline copied from `examples/state` | The example now checks a rebuild (`verify`) before it commits the state, and `apply` reads the digest of the check beside the envelope's | Nothing, to keep the copy as it is. To take the change, take `plan`, `review`, `apply`, `verify` and `commit` together, with this release's `dagron-step-sql` |

## Upgrading to 0.12.0

From 0.11.2 (from 0.11.0 or 0.11.1, read 0.11.1's and 0.11.2's sections too).
The full list of changes is the [changelog](../CHANGELOG.md); this is what an
upgrade has to act on.

**Migrations: 14 on Postgres (`108` to `121`), 11 on SQLite (`082` to
`092`), and dagron-ci's schema is unchanged.** Every one adds: tables, columns
with defaults, and indexes. Nothing is rewritten or dropped. On Postgres three
of them build an index `CONCURRENTLY` (`108`, `114` and `121`, two of them on
`workflow_runs`): writes go on while they build, and the first engine's start
waits for them, longer on a large `workflow_runs`. Take the backup first, as
always. A rollback is restoring it. A 0.11.2 engine does start against the
migrated database (it passes over migrations it does not know), and the
columns it does not know have defaults, but no release has been tested that
way: while you roll, keep the 0.11.2 engines' time beside 0.12.0's short.

**Upgrade the engines first, then dagron-api, then dagron-ci**, as [the
procedure](#the-procedure) has it. An engine of 0.12.0 also stops the work it
runs when it is told to stop (below), so let running work drain, or know that
it is stopped and dispatched again.

```sh
DAGRON_VERSION=0.12.0 docker compose -f compose.quickstart.yaml pull
DAGRON_VERSION=0.12.0 docker compose -f compose.quickstart.yaml up -d
# or, with dagron-ci: the same two lines against compose.ci.yaml
# or, with Helm 3.14 or later, staged as "Helm" above shows:
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.12.0 --reset-then-reuse-values
```

An image tag you once set yourself is kept by that upgrade, and Helm before
3.14 has no `--reset-then-reuse-values`: for either, see
[image tags, and Helm before 3.14](#image-tags-and-helm-before-314). The
chart in a checkout now names 0.12.0's images; it had named 0.10.0's until
0.11.2, so a chart installed from source with no tags set pulls different
images after this.

New in 0.12.0 and off until you use it, so nothing to do unless you adopt it:
the declarative-ETL steps (`step: csv-clean`, `sql-export`, `http-extract`,
`file-fetch` and `connector`, with `DAGRON_STEP_CSV_IMAGE`,
`DAGRON_STEP_SQL_IMAGE`, `DAGRON_STEP_HTTP_IMAGE` and
`DAGRON_STEP_FETCH_IMAGE`); a secret in a service's environment
(`value_from: { secret: … }` under a service's `env`); agents and conversations
(`type: agent`); a run's attestations (`DAGRON_ATTEST_SIGNING_KEY`,
`DAGRON_ATTEST_PUBKEYS`); a budget for the Kubernetes executor's API calls
(`DAGRON_KUBE_QPS`, `DAGRON_KUBE_BURST`); a cap on each team's runs in flight
(`MAX_INFLIGHT_RUNS_PER_TEAM`); history from a read replica
(`DATABASE_REPLICA_URL`, `DAGRON_REPLICA_HORIZON_SECS`); a bound on how far
back a run list reads (`DAGRON_RUN_LIST_MAX_DAYS`); the in-flight caps in
dagron-api (`MAX_INFLIGHT_RUNS`, `MAX_INFLIGHT_TASKS`, read by dagron-api too
now, and off there unless set); a pipeline run from the console (the chart sets
`DAGRON_CI_URL` when `ci.enabled`); and `dagron-step-tf`, which draws a
Terraform or OpenTofu plan at its approval gate.

### Before you start

| If you… | What changed | Do this first |
|---|---|---|
| read a long task output from a run's detail (`tasks[].output` of `GET /api/runs/{id}`, the engine's `GET /runs/{id}`, an SDK's `get_run`, `dagron_get_run`) | It is the **end** of the output: its last 16384 characters, after its trailing whitespace, with `output_chars` (the whole length) and `output_truncated`. A run's own result (`result_from`, `…/wait`'s `result`) is whole as before | Read the whole from `GET /api/runs/{id}/tasks/{tid}/output`, a window at a time (the SDKs' `get_task_output`, or `read_task_output` for all of it in one string; `getTaskOutput`/`readTaskOutput` in TypeScript; `dagron_get_task_output` over MCP) |
| use `dagron-step-sql` with `password=` in `SQL_DSN`'s query | Refused, as a password in the DSN's userinfo was: nothing masks a DSN, so it was printed in the clear | Take it out of `SQL_DSN` and give it as `SQL_PASSWORD`, from a dagron secret (`value_from: { secret: … }`) |
| run a step image (`dagron-step-spark`, `-tf`, `-sql`, `-mcp`) with a `command:` that starts with the verb (`["submit", …]`, `["graph"]`) | The images set no entrypoint now, and their binary is their `CMD`, so a task's `command` is its whole argv on every executor. A verb alone worked on the Docker executor only | Name the binary first: `command: ["dagron-step-spark", "submit", …]`, which is what ran on Kubernetes already. Likewise `docker run mancube/dagron-step-tf dagron-step-tf graph` |
| read a step's progress lines in its task's output (a log alert, a `when:` on a `scalar`) | `dagron-step-sql`, `-spark` and `-mcp` log to stderr, and only warnings and errors unless `LOG_LEVEL` or `RUST_LOG` asks for more, so a `scalar`'s value is its output alone. The Docker and Kubernetes executors still keep stderr in a task's output | Set `LOG_LEVEL=info` on the task where you read those lines; on the local executor they are in its log, not its output. Where a `when:` reads a `scalar` on Docker or Kubernetes, `LOG_LEVEL=error` keeps a warning out of it |
| use `step: connector` | It asks the connector's `check` before `discover`, and a `FAILED` check fails the run with the connector's own reason. A line the connector prints on stdout that is no message is counted, not logged | A connector whose `check` needs more than its `read` (a scope, an endpoint) fails now: give it what `check` needs. To see the stray lines while debugging, `log_stray: true` in `with:` |
| run the Terraform examples (`plan_review_apply.yaml`, `iac-library`'s `tf_stage`, the destroy, lifecycle and promotion flows) | No plan text in the log or the artifacts; the saved plan stays beside the stack and only its digest is an artifact, which `apply` checks; the gate shows the plan as a graph | Put `dagron-step-tf` on the worker's PATH (or run its image); `drift_check` and `pr_check` need `jq`. A library or workflow saved from the old files keeps working as before until it is saved again |
| stop or roll engines while work runs | On SIGTERM or SIGINT an engine claims nothing more, stops every execution it has out as a cancel does, and exits once they are stopped; a second signal stops that wait at once, and what waits of the engine's logs is still written, for 5 s at most. The tasks' rows are left for another engine, which dispatches them again. A cancel, a stop or a timeout also reads `stopping` until the work is seen gone (at most the task's grace and 15 s past it, `STOP_CONFIRM_SECS`) | Drain before you roll, as the procedure says, or accept that running tasks are stopped and run again: tasks must be safe to run twice, as they always had to be |
| implement dagron-core's `Meter` trait (an embedder) | `on_task_completed` takes a `TaskEnd { key, task_id, success }`, `key` naming one end however often it is told | Take the new argument; count an end once by its `key` |
| submit at the in-flight caps | A submit at `MAX_INFLIGHT_RUNS`, or with no room under `MAX_INFLIGHT_TASKS`, is a `429` before its spec is read, where a body that did not parse used to be a `400` first; the ingest actor dead-letters a run with more tasks than `MAX_INFLIGHT_TASKS` | Treat a `429` as "come back later" and retry it with a backoff (the engine's says `Retry-After`; dagron-api's does not); redrive such a dead letter once the cap allows it |

## Upgrading to 0.11.2

From 0.11.1. **No migrations**: the schema of 0.11.2 is 0.11.1's, on SQLite and
Postgres alike, and dagron-ci's schema is unchanged too. Engines, dagron-api and
dagron-ci of the two releases run side by side while you roll them, and rolling
back is pulling the 0.11.1 images again. The procedure is the usual one:

```sh
DAGRON_VERSION=0.11.2 docker compose -f compose.quickstart.yaml pull
DAGRON_VERSION=0.11.2 docker compose -f compose.quickstart.yaml up -d
# or, with dagron-ci: the same two lines against compose.ci.yaml
# or, with Helm 3.14 or later (--reuse-values would keep the old chart's
# image tags, as it keeps all of the old chart's defaults):
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.11.2 --reset-then-reuse-values
```

An image tag you once set yourself is kept by that upgrade, and Helm before
3.14 has no `--reset-then-reuse-values`: for either, see
[image tags, and Helm before 3.14](#image-tags-and-helm-before-314).

0.11.2 fixes two submission bugs and nothing else that ships, so there is nothing to do
but upgrade: a workflow that listed the same dependency twice
(`depends_on: [b, b]`) passed validation and then never ran — run creation
died on the dependency table's uniqueness — and a workflow saved with a UTF-8
byte-order mark was refused with a misleading `missing field tasks`. If a
workflow of yours vanished on submit under 0.11.1, resubmit it under 0.11.2.

## Upgrading to 0.11.1

From 0.11.0. **No migrations**: the schema of 0.11.1 is 0.11.0's, on SQLite and
Postgres alike, and dagron-ci's schema is unchanged too. Engines, dagron-api and
dagron-ci of the two releases run side by side while you roll them, and rolling
back is pulling the 0.11.0 images again. The procedure is the usual one:

```sh
DAGRON_VERSION=0.11.1 docker compose -f compose.quickstart.yaml pull
DAGRON_VERSION=0.11.1 docker compose -f compose.quickstart.yaml up -d
# or, with dagron-ci: the same two lines against compose.ci.yaml
# or, with Helm 3.14 or later (--reuse-values would keep the old chart's
# image tags, as it keeps all of the old chart's defaults):
helm upgrade dagron oci://registry-1.docker.io/mancube/dagron --version 0.11.1 --reset-then-reuse-values
```

An image tag you once set yourself is kept by that upgrade, and Helm before
3.14 has no `--reset-then-reuse-values`: for either, see
[image tags, and Helm before 3.14](#image-tags-and-helm-before-314).

New in 0.11.1 and off until you use it, so nothing to do unless you adopt it:
`dagron-step-sql` on Snowflake, BigQuery and Databricks (`SQL_ENGINE=snowflake`,
`bigquery`, `databricks`), on DuckDB (`SQL_ENGINE=duckdb`), `SQL_MODE=script`,
and `dagron-step-sql parity`; dagron-state's compiled warehouse moves; and
two release binaries, `dagron-ci` and armv7 `dagron`.

### Before you start

| If you… | What changed | Do this first |
|---|---|---|
| run dagron-ci with `CI_FLAKE_ISSUES` set | A job that failed and then passed when a **person reran** the run (`dagron-ci rerun`, a check's Re-run, the console) now counts as a flake, as one the engine's own retry passed always did. A job that passed and was rerun whole, or was cancelled and rerun, does not. So a team that reruns red jobs by hand will see flaky-job issues it did not before | Nothing, if that is what you want: it is the change. If the count now files too many, raise `CI_FLAKE_ISSUES` |
| run dagron-ci against github.com | A GitHub App token request that GitHub answers with a 5xx, or a connection it does not take, is now sent again up to three times inside the mint's 8 s, instead of failing the job at its checkout. A refusal, a rate limit and a timeout are not sent again | Nothing |

## Upgrading to 0.11.0

From 0.10.0. The full list of changes is the [changelog](../CHANGELOG.md); this
is what an upgrade has to act on.

New in 0.11.0 and off until you configure it, so nothing to do unless you adopt
it: dagron-ci (a service of its own, with its own schema; `ci.*` in the chart),
task workspaces (`workspace:`), `DAGRON_CI_EXEC_IMAGE`, the `DAGRON_CHECKOUT_*`
settings, the Docker executor's `DAGRON_DOCKER_MOUNTS`, `DAGRON_DOCKER_WORKDIR`
and `DAGRON_DOCKER_NETWORK`, a task's `image_pull_policy`, a task with no
network or a named allowlist on Kubernetes (`DAGRON_TASK_NETWORK_POLICY`,
`DAGRON_TASK_NETWORK_ALLOWLISTS`; `engine.taskNetworkPolicy` in the chart) or
on Docker, the log store (`DAGRON_LOG_STORE`, and its sweep,
`DAGRON_LOG_SWEEP_SECS`), path caches and workflow artifacts in an object
store (`DAGRON_CACHE_URL`), GitHub's cache service
(`DAGRON_ACTIONS_CACHE_LISTEN`, `DAGRON_ACTIONS_CACHE_URL`), a task's identity
(`DAGRON_OIDC_ISSUER` on dagron-api, `DAGRON_OIDC_REQUEST_URL` on the engine),
`artifact_api: true` (`DAGRON_ARTIFACT_API_URL`), signed provenance
(`DAGRON_PROVENANCE_KEY`), CDEvents (`DAGRON_CDEVENTS_URL`), the image cache
(`DAGRON_REGISTRY_MIRRORS`, `DAGRON_REGISTRY_AUTH_FILE`,
`DAGRON_IMAGE_PULL_SECRETS`), privileged tasks (`DAGRON_TASK_PRIVILEGED`), a
task's own Docker daemon (`DAGRON_DOCKER_DAEMON`), Docker actions built from a
Dockerfile (`DAGRON_DOCKER_BUILD_ACTIONS`), runs that are not trusted
(`DAGRON_UNTRUSTED_ISOLATION_FLOOR`), `DAGRON_TASK_SERVICE_ACCOUNT_POD_LABELS`,
`DAGRON_TASK_FS_GROUP` and `DAGRON_TASK_RUN_AS_NON_ROOT`, a task's `services:`
and an `environment:` of its own, the remote runner (`dagron-runner`), agent
tokens, backups (`dagron backup`, the chart's `backup.enabled`), and dagron-api
on SQLite.

**Upgrade the engines before dagron-api, or with it**, as [the
procedure](#the-procedure) has it for every release. It matters more than usual
here. dagron-api of this release writes a record with every run it makes, into
a table the engine's migrations create, and refuses submits until an engine of
this release has started. Its cancel, rerun, retry and clear are the engine's
now, and read columns those migrations add.

### Before you start

| If you… | What changed | Do this first |
|---|---|---|
| run tasks on Kubernetes in a namespace that has a `ResourceQuota` | A pod the apiserver refuses because the namespace is at its quota (`exceeded quota: tenant-quota, …`) is no longer a failed attempt. The task goes back to `ready`, keeps its attempt, and is dispatched again after about 5 s, backing off to about a minute between tries, until a pod is admitted. So `attempt` no longer counts those refusals, and a task that used to fail once `max_attempts` dispatches had been refused now waits, for up to `DAGRON_QUOTA_WAIT_MAX_SECS` (default 6 h), before it fails. `gang:` members under `RUNNER_GANGS` never wait: a refusal still fails the member and cancels its siblings. Wherever a full-quota refusal is still a failure (those members, or `DAGRON_QUOTA_WAIT_MAX_SECS=0`), its text is now `not started: pod refused by namespace ResourceQuota 'tenant-quota' (requested: …, used: …, limited: …)` instead of `create pod '…': … exceeded quota: …`. And a refused dispatch no longer records a sample in `scheduler_task_duration_seconds`, whether or not the task waits | Nothing, if waiting is what you want. If something relies on a refusal failing the task quickly, such as an alert on failed runs or a `one_failed` handler, set `DAGRON_QUOTA_WAIT_MAX_SECS` on every engine (`engine.extraEnv` in the chart) to the longest wait you accept, or to `0` to make a refusal a failed attempt again. Update anything that matches the old failure text, such as a log alert on `exceeded quota` in a task's output: with `0` or for a gang member it has to match the new text, and a task that waits has no failure to match until it passes the bound. `run_timeout_secs` still ends a run whose tasks are waiting. See [`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first) |
| consume `run.completed` outbox events, the run sink, OpenLineage, `notify` webhooks or Slack messages, or `notify.git` statuses | A cancelled run, and one failed by `run_timeout_secs`, used to change status and report nothing. Both now end fully, once their work has stopped (the row after next): a `run.completed` event (`cancelled`, or `failed` past the deadline), the run sink, OpenLineage `ABORT` for a cancel, the webhooks and Slack, and a commit status (GitHub `error`, GitLab `canceled`) | Make sure consumers accept `cancelled`, and that an alert on failed runs is meant to fire for runs past their deadline too |
| use `notify.git` | A run with a `notify.git` block now posts `pending` ("dagron run in progress") from the moment it exists, through any engine holding a forge token, then its result. Its templates resolve against the parameters the run was created with, so `sha: "{{ commit_sha }}"` picks up a caller's SHA instead of coming out empty | Nothing. A required check now shows pending while its run is in flight |
| cancel runs, and act on what a run reads right afterwards | A cancel no longer reads `cancelled` at once. A task that had not started, or was waiting (an approval, a sensor, a deferred job), is cancelled at once, as before. A task a worker holds is asked to stop and stays `running`, with `stop_requested_at` set, until its container, pod or process is gone. Its run stays `running`, with `stopping_as` saying what it will end as, and ends with the last such task: `run.completed`, the commit status and the run sink follow the work. The same holds for a run past `run_timeout_secs` and for a gang sibling's cancel. `POST /api/runs/{id}/cancel` answers `{cancelled, stopping}`, and the engine's own `POST /runs/{id}/cancel` answers `stopping` too. A run that is stopping holds its `max_active_runs` key, and a rerun or a retry of it is refused until it has ended. A task that was asked to stop takes no other result: one that finishes by itself first is cancelled | Anything that cancels a run and then acts at once on `cancelled` (starts the next run, releases a lock, reads the final status) has to wait for the run to end: poll the run, or take `run.completed`. Nothing if you read the status later |
| run tasks on Docker or Kubernetes | Cancelled work is stopped. A cancelled task's container or pod used to run on to the end of its command; so did the work of a run past its deadline. It is now stopped with the task's grace (`CI_STEP_GRACE_SECS`, 10 s by default) and removed: a container with its volumes, a pod with its env Secret. The Secret's removal is best effort. The delete is tried once, and the pod owns the Secret so that it goes with the pod where the delete fails; a Secret is left only where neither held. An attempt's result reads "stopped and removed" only once the daemon or the apiserver has said the container or the pod is gone, and "what this attempt started may still be running" where it has not. A task's next attempt starts only once what an earlier one left is gone: until then the dispatch waits as a quota wait does and spends no attempt, and is counted and shown with the quota waiters, on Docker too. With `DAGRON_QUOTA_WAIT_MAX_SECS=0`, or for a gang member, that attempt fails instead, reading "an earlier attempt of this task may still be running". Workloads carry a new label, `dagron.dev/fence` | Make sure nothing counts on a cancelled task finishing its command. A task that has to clean up does it when it is told to stop, within the grace. If you set `DAGRON_QUOTA_WAIT_MAX_SECS=0` (the first row), it now fails these dispatches too |
| have a task that writes a great deal | One attempt's log is capped, and so is its output: `DAGRON_LOG_TASK_CAP_BYTES`, 64 MiB by default, for each. A log that reaches it is held there while the task runs, on a line that says so, and once the attempt is over its last `DAGRON_LOG_TAIL_BYTES` (a quarter of the cap by default) are added under a line that says how much was left out: a capped log is up to 1.25 times the cap by default, and twice it at most. A log of a task with secrets also stops once what the task wrote, counted before masking, is past the cap by 64 KiB (or by its longest secret). An output over the cap keeps its end, under a first line that says how much is gone. There was no cap before. The log is also written once a second, not once a line, and a long one waits a second more for each whole MiB its append would rewrite, up to 30 s: a tail of a running task is about a second behind it, and up to that second is lost with the engine, or to a task cancelled before it is written | If a task writes more than 64 MiB in one attempt and something reads all of it, set `DAGRON_LOG_TASK_CAP_BYTES` higher on every engine. `DAGRON_LOG_TAIL_BYTES=0` keeps a capped log's beginning alone |
| read coloured logs through `docker logs` or `kubectl logs` | With `LOG_ANSI` unset, a line is coloured only when stdout is a terminal and `NO_COLOR` is not set. It used to be coloured everywhere, into files, pipes and container logs. This is every binary's log | Set `LOG_ANSI=1` to keep the colour. A parser that stripped the codes has nothing to strip |
| read a run's `trigger`, filter runs by it, or use `not_triggerer` | Every run is made with a trigger record. `trigger` on `GET /api/runs/{id}` is no longer `null` on a run a person submitted. A run that read `manual` only because nothing knew better reads `schedule`, `dataset`, `workflow`, `source` or `api`. And `not_triggerer` compares an approver with the record's `actor`, where it read the run's submitter: a person who starts a workflow can no longer approve such a gate in a workflow it calls, and a backfill a person asks for through `POST /api/schedules/{id}/backfill` is theirs. Runs from before the upgrade are judged as they were | Check anything that filters on `trigger_kind` or `?trigger=manual`, and that the people who approve `not_triggerer` gates are still not the ones who start the run |
| read a run's `status` to tell whether it has started, or run engines of two versions on one datastore | A workflow may now say that a run over its `max_active_runs` waits (`when_full: queue`, or `supersede`), where every such run was refused. Nothing changes for a workflow that does not say so. A run that waits reads `running`, with `queued_at` set and no `admitted_at`, and all of its tasks `pending`: the console and the engine's own page show it as queued. Two columns and a partial index are added to `workflow_runs` (migrations 082 and 083 on Postgres, 060 on SQLite) | Nothing, unless you adopt `when_full`. Then upgrade every engine before a workflow uses it: an older engine lets no waiting run in, and fails one that waits past its `run_timeout_secs` as if it had been running. A reader that must know whether a run has started reads `queued_at` and `admitted_at` |
| rerun, retry or clear tasks through dagron-api | The two APIs now share one implementation. A rerun also resets tasks a rule skipped, with the failed and the cancelled, and `rerun` in its answer counts them. All three clear a reset task's log, its fault verdict and its deferred job's handle. What is replaced is kept in `task_attempts`, and `attempt` in the log and attempts routes counts through the rounds; `attempt` on a run's task rows is unchanged. With `max_active_runs`, a rerun, a retry or a clear that would set an ended run running is refused with `429` while the key is full. A retry sets a cancelled run running again. Each writes an outbox event, `run.rerun` | A client that reads `attempt` from the task log or attempts routes sees larger numbers after a rerun. One that reruns under `max_active_runs` has to take a `429` and try again. Outbox consumers see a new event |
| run a published engine image | The images are built with `otel` now. Each task is given a W3C trace context, a `TRACEPARENT` in its environment, whether or not a collector is named, and the engine logs a line as it does. A task that names its own `TRACEPARENT` keeps it. An `OTEL_EXPORTER_OTLP_ENDPOINT` already in the engine's or dagron-api's environment now turns span delivery on | Nothing, unless a task treats an unexpected `TRACEPARENT` as an error, or that variable is set where spans are not wanted |
| run the engine on Docker (`EXECUTOR=docker`) | Four things. A daemon whose default log driver keeps nothing (`none`, `passthrough`) stops the engine, where every task's log and output were silently empty; other drivers draw a warning at startup that says what they lose. A task's image is pulled when the host does not have it, where the task failed with the daemon's "No such image". A task's stderr lines are no longer logged by the engine as warnings. And `isolation:` is enforced where it was refused, with `DAGRON_TASK_ISOLATION_FLOOR=hardened` taken where it was a startup error | Where the daemon's default driver keeps nothing, set `DAGRON_DOCKER_LOG_DRIVER` (`json-file` keeps each container's log in a file). Update anything that matched the engine's warnings for a task's stderr |
| use "Re-run unchanged", or `POST /api/runs/{id}/resubmit` | A resubmit carries the parameters the run was created with. It used the workflow's defaults | Nothing, if the same parameters are what you meant. A run made before 0.11.0 has none stored and resubmits as before |
| call `dagron --version` from a script | It prints one line (`dagron 0.11.0`) and exits. It used to start an engine, and dagron-api ignored it | Nothing, unless something started an engine that way |
| alert on an engine's `config_fingerprint` drifting across a fleet | Every engine's fingerprint changes with this release | Expect one change as each engine is upgraded |
| run more than one engine on Postgres | The maintenance sweeps (lease recovery, run deadlines and soft deadlines, approval timeouts, the runs that wait for their cap, the time, HTTP and dataset sensors, sub-workflows, fan-outs, dataset triggers and the slow reap of running runs) are run by one engine a window, through a slot in the new table `sweep_slots`, where every engine ran each of them. With three engines the average wait before a shared sweep picks up a due row grows from about a quarter of its interval to about half, and an engine that stalls holding a slot delays that sweep by up to nearly two intervals. Each sweep runs at an interval of its own (`SWEEP_INTERVALS`; every default is the cadence it had), and `SWEEP_INTERVAL_MS` and `REAP_INTERVAL_MS` above a day are read as a day. A due `wait.url` sensor is claimed before its GET, so it is polled once per due time, not once an engine | Nothing, if that latency is acceptable. If you set `SWEEP_INTERVALS`, set it the same on every engine: the engine that takes a slot sets the cadence for the window. `SWEEP_SHARE=off` has every engine run every sweep again. See [`HA.md`](HA.md) |
| grant the engine's and dagron-api's database roles table by table | Two new tables are written by more than the migrations: `sweep_slots`, which the engine takes its sweeps in, and `log_sweeps`, which a trigger writes as a task row is deleted, in whichever process deletes it (only for a task whose log is in `DAGRON_LOG_STORE`) | Grant the engine `SELECT`, `INSERT` and `UPDATE` on `sweep_slots`, and `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `log_sweeps`. Grant dagron-api, whose archive route deletes runs, `SELECT`, `INSERT` and `UPDATE` on `log_sweeps` |
| reach Postgres through a pooler in transaction mode, or start several engines at once | This upgrade builds fourteen indexes concurrently ([Migrations](#migrations)). On a direct connection the first engine to take the migration lock migrates and the others wait without holding a snapshot. The lock is a session's, so through a pooler in transaction mode it keeps no two engines apart, and two that build one index at once deadlock, leaving it INVALID | Run the upgrade with one engine, or give the engines the direct endpoint, until the migrations are done. Keep engines and dagron-api of the old release from starting meanwhile ([below](#when-engines-of-two-versions-run-together)) |
| scrape the engine's `/metrics`, or read dagron-api's `GET /api/metrics` | The datastore gauges are cached. What has not finished (runs `pending` and `running`, tasks still to end, the queue, the dead letters, the waits) for `METRICS_CACHE_SECS` (10 s), and each engine caches its own. The history (`scheduler_runs` and `scheduler_tasks` of the finished statuses, and the runs of the last 24 hours that have finished) for `METRICS_HISTORY_CACHE_SECS` (300 s), served stale while it is read again behind the scrape, so it can be older than that: `scheduler_metrics_history_age_seconds` says how old. A read that does not return is given up, and a scrape that waited for it answers `500`. dagron-api's `GET /api/metrics` is cached likewise (`DAGRON_METRICS_CACHE_SECS`, 2 s; `DAGRON_METRICS_HISTORY_CACHE_SECS`, 300 s), and gains `history_age_secs` | If an alert or a test reads a finished count right after a run ends, set `METRICS_HISTORY_CACHE_SECS=0` (and `DAGRON_METRICS_HISTORY_CACHE_SECS=0`), or `METRICS_CACHE_SECS=0` to read the datastore on every scrape, as before |
| run tasks on Kubernetes with a Role for the engine of your own | The engine keeps one watch of its task pods, where each task asked the API server for its pod twice a second. The watch needs `list` and `watch` on pods; the chart's Role has them. Where the watch is not following the namespace, a task asks as before, and the engine says so once in its log | Grant them, or set `DAGRON_TASK_POD_WATCH=off` for the executor as it was |
| run tasks on Docker or Kubernetes, and read their logs | A task's log is followed as the task writes it. On Docker it no longer depends on the container's log driver (the journal's rate limit, `local`'s 100 MB, rotation); what is read back from the driver once a container has stopped still does, and the engine's warning of such a driver begins `what is read back of a container may not be whole`. On Kubernetes a task has a log, from when its container starts, with why its pod failed, kept from its beginning up to `DAGRON_LOG_TASK_CAP_BYTES`: its log view showed its output's end before | Nothing, unless something reads a Kubernetes task's last lines from its log view: its output keeps them |
| send OTLP from a published image (`OTEL_EXPORTER_OTLP_ENDPOINT`) | The endpoint that is sent spans is now sent log records and metrics too: each event the log filter lets through, with its trace and span, and the engine's metrics, what `GET /metrics` serves, every `OTEL_METRIC_EXPORT_INTERVAL` (60 s). dagron-api sends logs and spans. A binary whose name begins `dagron-` is `service.name` by that name (`dagron-step-sql`), where it was `dagron-dagron-…` | Set `OTEL_LOGS_EXPORTER=none` or `OTEL_METRICS_EXPORTER=none` where that signal is not wanted, or name it an endpoint of its own (`OTEL_EXPORTER_OTLP_<SIGNAL>_ENDPOINT`). Update a query on a `dagron-dagron-…` service |
| implement a `RunSink`, or consume OpenLineage, `notify.git`, `notify.webhook` or `notify.slack` | A run's end-of-run work is done from its `run.completed` event, by a worker of its own for each, off the reconcile loop. Each is retried with backoff (eight tries), where it was tried once; an end superseded before it was done (a cancelled run rerun) is not done; and one older than a day when its part first reaches it is let go. A `RunSink` is called at least once for each end, and may be called twice for one after a crash. The OpenLineage post times out after 15 s, where it had no timeout. A `notify.webhook` post is a CloudEvent in binary mode: its body is the JSON it was, with `ce-*` headers beside it (`DAGRON_EVENTS_SOURCE` names the installation) | Make a `RunSink` take one end twice without harm |
| read `event_outbox` yourself | Each consumer of the outbox is a sink with its own delivery state of each event (`outbox_sinks`, `outbox_deliveries`), and `event_outbox.status` is no longer written. A sink is handed the events written after it was first configured; the webhook also those the outbox still held pending when the upgrade ran. While a sink asks for them, as dagron-ci's reporter does, a trigger writes `task.started`, `task.waiting` and `task.finished` events too | Read delivery state from `outbox_deliveries`, by sink, and expect the task events where dagron-ci runs |
| approve `not_triggerer` gates of runs that are rerun, retried or cleared through dagron-api | The person who put a task back is recorded on it (`task_runs.reset_by`), and dagron-api refuses that person's approval of a gate that asks again (`403`), as it refuses the run's triggerer's; `GET /api/approvals` says so. A run set running again also counts its `run_timeout_secs` deadline and its `deadline` alert from then, where a rerun of a run older than its deadline was failed before any task ran; an alert that fired may fire again | Make sure someone other than whoever reruns a run can approve its gates |
| have a workflow whose `when:` can leave out every task | Such a run had no task and stayed `running`. The reaper, SQLite's and Postgres's, now ends it as succeeded, with its `run.completed` event | Expect those runs to end, and to be reported as any ended run is |
| run the engine on SQLite, with a large file | Migrations 076 to 081 build and rebuild indexes of `task_runs` and `workflow_runs` at start-up, and add triggers to both ([Migrations](#migrations)). A tick looks only at the runs a trigger named, with a slice of the running runs each `REAP_INTERVAL_MS` as the net; `REAP_INTERVAL_MS=0` walks every slice each tick, which is dearer than before on a small file | Start the engine before dagron-api. Run no `ANALYZE` on the file ([`ONE_NODE.md`](ONE_NODE.md)) |
| install the chart on OpenShift | `global.openshift` is `auto`: where the cluster serves `security.openshift.io/v1`, no pod names its own uid or fsGroup, and each is left to the SCC, every pod `runAsNonRoot` under `RuntimeDefault`; the engine gives its task pods the same (`DAGRON_TASK_FS_GROUP`, `DAGRON_TASK_RUN_AS_NON_ROOT`). Off OpenShift every pod renders as it did | Nothing, unless a pod relied on its image's user there: then set `global.openshift=false`. See [`OPENSHIFT.md`](OPENSHIFT.md) |

### What stops a service at start

One of these can stop an engine that ran under 0.10.0: the Docker log driver,
which is in the table above too. The rest are checks on settings that are new
in this release. They matter once you adopt one, and to anyone who ran a build
made before the release, where some of them were taken with a warning.

| Service | It does not start when | What it takes |
|---|---|---|
| engine, on Docker | the daemon's default log driver keeps nothing (`none`, `passthrough`), so that every Docker action's step output would be empty, and so would what a container that failed before its task started said | `DAGRON_DOCKER_LOG_DRIVER=json-file`, or a daemon default that keeps a log. On Podman the driver is not known at start, and the engine says so in its log at the first container instead |
| engine, on Docker | `DAGRON_DOCKER_NETWORK` names a network the daemon does not have, or `host` | A network that exists: `docker network create` it first |
| engine | `DAGRON_CHECKOUT_TOKEN_URL` is `http://` to another host. The engine's secret goes there, and each checkout's credential comes back | `https://`, or `http://` to the engine's own machine (a sidecar, or dagron-ci in the engine's pod) |
| engine, on Kubernetes | `DAGRON_TASK_NETWORK_POLICY=enforced`, and the policy `dagron-task-no-network` is missing, selects other pods or allows anything; or a list named in `DAGRON_TASK_NETWORK_ALLOWLISTS` has no policy that is what the engine takes it for | The chart makes them: `engine.taskNetworkPolicy`, `engine.taskNetworkAllowlists` |
| engine and `dagron-runner`, on Docker | a list named in `DAGRON_TASK_NETWORK_ALLOWLISTS` has no network `dagron-task-allow-<name>`, or its network has a way out or gives the host an address | Make each network `--internal`, with `-o com.docker.network.bridge.inhibit_ipv4=true` |
| engine | `SWEEP_INTERVALS` gives a sweep an interval longer than a day | A day at most for each |
| engine | `DAGRON_OIDC_REQUEST_URL` or `DAGRON_ARTIFACT_API_URL` is plain `http://`, or carries a user. A task sends a credential of its own there, from its own container | `https://`, or, on a closed network where that is accepted, `DAGRON_OIDC_REQUEST_INSECURE=allow` or `DAGRON_ARTIFACT_API_INSECURE=allow` (the engine warns at start) |
| engine | `DAGRON_ACTIONS_CACHE_LISTEN` is set without `DAGRON_ACTIONS_CACHE_URL`, or the other way round; or the URL has a path, carries a user, or is plain `http://` | Both, and an `https://` URL at its host's root, or `DAGRON_ACTIONS_CACHE_INSECURE=allow` |
| engine | `DAGRON_CACHE_URL` names a store that cannot sign URLs | An `s3://`, `gs://` or `az://` store |
| engine | `DAGRON_TASK_PRIVILEGED=allow`, and the engine claims no runner classes of its own (`RUNNER_CLASSES`, without `default`), runs work that is not trusted, or has a floor that drops capabilities, forbids new privileges or names a runtime class or seccomp's default profile; on Kubernetes also without `DAGRON_TASK_NODE_SELECTOR`, or with a namespace whose Pod Security refuses a privileged pod | A dedicated pool for privileged tasks alone |
| engine | `DAGRON_UNTRUSTED_ISOLATION_FLOOR` is set with `EXECUTOR=local`, on Docker without `DAGRON_DOCKER_NETWORK`, or on Kubernetes with a floor that does not say what the pod may reach | Those settings, or no floor: then each task of a run that is not trusted fails with the reason |
| engine, on Kubernetes | `DAGRON_TASK_SERVICE_ACCOUNT_POD_LABELS` is malformed, or names one of the engine's own label keys | Labels of the cloud's webhook alone |
| dagron-ci | a cell in `CI_CELLS` is neither `https://` nor `http://` to its own machine, and `CI_CELLS_INSECURE` is not `allow`. Its token for dagron-api goes there | Name what terminates TLS before dagron-api, or, on a closed network where that is accepted, set `CI_CELLS_INSECURE=allow` |
| dagron-ci | `CI_GITHUB_APP_TOKEN_URL` or `CI_URL_FOR_JOBS` is `http://` to another host | `https://`, or `CI_GITHUB_APP_TOKEN_URL_INSECURE=allow` or `CI_URL_FOR_JOBS_INSECURE=allow` on a closed network |
| dagron-ci | `CI_CHECKOUT_TOKEN_SECRET_FILE` is set and `CI_CELLS` names more than one cell: an engine of one cell could ask for the credential of another's run | `CI_CHECKOUT_TOKEN_SECRETS_DIR`, with a secret for each cell |

The chart refuses the same at render, so that a pod does not restart for ever
on it: a cell dagron-ci would not start on, one checkout secret for several
cells, a dagron-api token with no cell named (`ci.apiTokenSecret` needs
`ci.cells`, and the chart makes no cell up), and a fleet (`ci.fleet.labels`)
with no cell and token, no App, no `ci.webhookSecret`, or a label map
dagron-ci would refuse.

### Migrations

The engine applies the migrations at startup.

| Backend | From 0.10.0 |
|---|---|
| SQLite | 051 – 081 |
| Postgres | 066 – 107 |

They add:

- columns on `task_runs`: quota waits, a stop that was asked for, the
  attempts of a task's earlier rounds, who put it back to run (`reset_by`),
  the remote runner's session that holds it (`session_id`), and its log's
  writings (`log_gen`, `log_fence`, `log_writings`; on Postgres `log_seq` as
  well);
- columns on `workflow_runs`: the run's parameters, the stamps for an end and
  a start still to report, what a stopping run will end as, when a run began
  to wait for its cap and when it was let in, and how many times it was rerun
  whole; on SQLite `triggered_by` as well;
- two columns on `task_attempts` (a replaced attempt's status, and when it was
  queued), one on `api_tokens` (`agent`), and on SQLite three on `workflows`
  (`description`, `managed_by`, `managed_md5`);
- new tables: `run_triggers` (what started each run), `environment_policies`,
  `artifacts`, `workflow_artifacts`, `path_caches`, `oidc_requests`,
  `artifact_api_tokens`, `agent_names`, `outbox_sinks`, `outbox_deliveries`,
  `outbox_epoch`, `runner_sessions`, `runner_results`, `log_segments` and
  `log_sweeps`; on Postgres `runners`, `runner_join_tokens` and `sweep_slots`
  too; on SQLite dagron-api's `users` and `git_repos`, `run_wakes` and
  `run_changes` too;
- partial indexes for the sweeps and claims, and the new tables' own indexes;
- triggers, below.

Each new column is nullable or has a constant default, so none rewrites its
table. What does more than add:

- **Triggers.** On both backends a change of a task's status writes
  `task.started`, `task.waiting` or `task.finished` to the outbox, but only
  while a sink asks for them (dagron-ci's reporter); where none does, it
  reads `outbox_sinks` and writes nothing. The deletion of a task row whose
  log is in the log store writes a record to `log_sweeps`, so with a store a
  large purge takes longer: deleting 200,000 task rows on Postgres 16 took
  21.7 s with no trigger, 22.0 s with it and no row marked, and 30.5 s with
  every row marked. On Postgres a task that ends, is made ended, or is taken
  away not ended notifies its run (107): a cancel of 10,000 tasks costs
  18 ms more. On SQLite, triggers on `task_runs` and `workflow_runs` record
  each run a change may have ended (`run_wakes`, 079) and each run a change
  touched, for dagron-api's live stream (`run_changes`, 081, at most 66,560
  rows); 081's cost a cancel of 10,000 tasks 8 to 17 ms.
- **Rows written.** Postgres 088 (SQLite 065) writes `outbox_epoch`'s one row,
  when the migration ran: the webhook is handed the events the outbox still
  held pending then. 098 (SQLite 073) marks `log_writings` on the rows with
  closed log segments, of which an upgrade from 0.10.0 has none:
  `log_segments` is new in it. 106 (SQLite 077) sets every `wait.url` sensor
  parked with no next poll due now.
- **Index builds over large tables.** On SQLite each is built in its
  migration's transaction, at start-up: 076 builds seven indexes of
  `task_runs`; 078 and 079 drop and rebuild six indexes of `workflow_runs` and
  build two, about one scan of the table each (0.55 s together at a million
  runs); 080 builds one (71 ms at a million runs). On a large file, start the
  engine before dagron-api.

On Postgres fourteen indexes are built `CONCURRENTLY`, so that a build blocks
no run's creation or claim: 069, 071, 074, 075, 080, 081, 083, 089, 092 and
101 – 105. Each is alone in a migration of its own, a single statement marked
`-- no-transaction`, as a concurrent build cannot run in a transaction. 089
indexes `event_outbox`, which is append-only and can be large, and 101 – 105
each scan `task_runs` twice and wait out older transactions. On a direct
connection the first engine to take the migration lock migrates while the
others wait for it; through a pooler in transaction mode, upgrade with one
engine ([Before you start](#before-you-start)). A build that is cut short
leaves an INVALID index, which the next start takes for built (`IF NOT
EXISTS`). The engine looks for one as it starts and every 5 minutes
(`scheduler_db_invalid_indexes`), and logs at error level the `REINDEX INDEX
CONCURRENTLY` that rebuilds it; nothing runs that for you.

dagron-ci keeps migrations of its own, in its own schema
(`CI_DATABASE_SCHEMA`), and applies them when it starts. It is new in this
release, so there is nothing of it to upgrade.

### When engines of two versions run together

Mixed versions during a rolling upgrade are safe. A 0.10.0 engine reads a task
waiting on quota as an ordinary `ready` task and dispatches it when it is due.
If that pod is refused too, the 0.10.0 engine fails the attempt the old way. So
until every engine is upgraded, a refusal waits or costs an attempt depending on
which engine dispatched the task.

Likewise for a run's start and end: a run cancelled or timed out by 0.10.0
code reports nothing, as before, and a run created by 0.10.0 code posts no
`pending`. What 0.11.0 code stamps, any 0.11.0 engine reports. Upgrade
dagron-api with the engines, since its cancel now goes through the engine's.

A stop is the engine's too. A 0.10.0 engine does not look for a request to
stop: a task it holds runs on as it did, and it ends no run that is stopping.
A 0.11.0 engine ends the run such an engine leaves. And dagron-api of this
release refuses submits until a 0.11.0 engine has applied its migrations.

A 0.10.0 engine takes no sweep slot and runs every sweep itself, which is
safe: every shared sweep may run on two engines at once. The triggers the
migrations add fire whichever version writes, so on Postgres a task a 0.10.0
engine ends notifies its run too.

Keep 0.10.0 engines and dagron-api from starting while a 0.11.0 engine builds
its indexes (an old pod restarted during the upgrade). A 0.10.0 engine waits
for the migration lock inside a statement, which holds a snapshot that
`CREATE INDEX CONCURRENTLY` waits out, and a 0.10.0 dagron-api adds
`workflow_runs.environment` at every start with an `ALTER TABLE` that takes
the table's lock even where the column is there. Either can deadlock a build:
Postgres fails one of the two, and where it fails the build, its index is left
INVALID and the next engine records the migration as applied. The engine's
check finds such an index ([Migrations](#migrations)).

### Rolling back from 0.11.0

As for any release, rolling back means restoring the backup and starting 0.10.0
against it ([below](#rolling-back)). A 0.10.0 engine started against the
migrated database instead tolerates the new columns, but reports nothing for
an end or a start a 0.11.0 engine stamped and did not yet report, and leaves a
run that a 0.11.0 engine was stopping as `running`: cancel such a run again.

The migrations' tables, indexes and triggers stay, and the triggers go on
firing under 0.10.0. On SQLite `run_wakes` is written as tasks end, and
nothing empties it then. Where `DAGRON_LOG_STORE` was set, a task whose log
went to the store shows only what its row holds (the open part, or notes),
and a task row deleted with a log in the store is still recorded in
`log_sweeps`, for a 0.11.0 engine to sweep. A 0.10.0 engine or dagron-api
started while a 0.11.0 engine builds an index can deadlock the build, as
[above](#when-engines-of-two-versions-run-together).

## Upgrading to 0.10.0

From 0.9.0 – 0.9.3. The full list of changes is the
[changelog](../CHANGELOG.md); this is what an upgrade has to act on.

### Before you start

Work through this list before the first 0.10.0 engine starts. Each row says who
it affects; skip the rows that do not apply to you.

| If you… | What changed | Do this first |
|---|---|---|
| set `service_account:` on any task (IRSA, workload identity) | A task may run only as a ServiceAccount on an allow-list, and the list is **empty by default**, so those tasks are refused | Set `DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS` to the task identities you use. Never list the engine's own ServiceAccount. Tasks without `service_account:` are unaffected |
| run tasks on Kubernetes with environment secrets and wrote the engine's Role yourself | Secrets now reach task pods by reference, through a per-task Secret, not as a literal in the pod spec. The engine needs `secrets` `create`/`patch`/`delete`, and a task fails, naming the permission, if it lacks them | Add those verbs to your Role. The chart's Role already has them. `DAGRON_TASK_SECRET_ENV=inline` restores the old behaviour |
| install with the Helm chart and call the engine's API over HTTP from anything other than dagron's own pods | `networkPolicy.enabled` is now **on by default**: the engine accepts traffic only from `networkPolicy.engine.allowFrom` and the `monitoring` namespace, and Postgres only from the release's own pods | Add those callers to `networkPolicy.engine.allowFrom`, or set `networkPolicy.enabled: false`. The policy only takes effect on a CNI that enforces NetworkPolicy. See [`HARDENING.md`](HARDENING.md) |
| have users who delete workflows, or connect, disconnect or re-key Git repositories, without being in the `admin` group | All of these now require `admin`, and answer `403` otherwise | Put those users in `admin`, or have them retire a workflow (`POST /api/workflows/{id}/state` with `retired`) rather than delete it. An instance with no admin can seed one from `DAGRON_ADMIN_EMAIL` + `DAGRON_ADMIN_PASSWORD` |
| have users in the `viewer` group on the open build | `viewer` is now read-only in every build: every mutation answers `403`. It used to be enforced only in the enterprise build | Move anyone who needs to write out of `viewer` |
| edit Git-synced workflows in the console or through the API | A workflow synced from a repository now answers `409` to `PUT` and `DELETE`, naming the repository; the edit used to be accepted and then silently reverted at the next sync | Change those workflows in the repository. An `admin` can still pass `?force=true` |
| let an agent approve gates through `dagron-mcp` | `dagron_approve_task` is now hidden and refused unless `DAGRON_MCP_ALLOW_APPROVE=1`. Rejecting is unaffected | Set the variable on the MCP server if an agent should approve |
| pin MCP tool definitions in a gateway that hashes annotations | Every dagron tool now declares annotations, so each definition changes once | Re-approve the tool definitions once |
| use `repeat:` on a `template:` call | It is now refused at validation; it used to be dropped silently | Move `repeat:` onto the template's tasks |

### What the engine does at startup

It applies these migrations, all additive:

| Backend | From 0.9.0 – 0.9.2 | From 0.9.3 |
|---|---|---|
| SQLite | 042 – 050 | 047 – 050 |
| Postgres | 053 – 065 | 061 – 065 |

Three of the Postgres ones (054, 058 and 065) build an index with
`CREATE INDEX CONCURRENTLY`, each in a migration of its own, so writers are not
blocked on a large table. A build that is interrupted can leave an index marked
`INVALID`, which a re-run skips because it already exists: drop that index and
start the engine again to rebuild it.

### When engines of two versions run together

Mixed versions during a rolling upgrade are safe for everything that existed in
0.9, with one exception: **`defer:`**. A 0.9 engine does not know the field,
ignores it, and marks a deferred task succeeded while its remote job is still
running. Finish rolling every engine to 0.10.0 before you register any workflow
that uses `defer:`.

### After upgrading

Nothing below is required; it is what 0.10.0 makes available.

- **Remote jobs that hold no worker** — `defer:`, with the `dagron-step-spark`
  and `dagron-step-sql` binaries: [`EXTERNAL_JOBS.md`](EXTERNAL_JOBS.md).
- **Fan-in over several datasets** — `on_datasets: [a, b]` with
  `datasets_mode: all`, now open: [`DATASETS.md`](DATASETS.md).
- **OpenLineage events with inputs and outputs**, when `OPENLINEAGE_URL` is set:
  [`DATASETS.md`](DATASETS.md).
- **New metrics** — per-workflow run time and outcome, `process_*`, signpost
  hits — and eight Grafana dashboards: [`METRICS.md`](METRICS.md) and
  [`examples/monitoring/`](../examples/monitoring/). The `last_run` queries take
  the newest engine's value, so they hold with several engines.
- **`dagron_wait_run` progress** — MCP clients that send a `progressToken` get
  `notifications/progress` while a wait blocks: [`MCP.md`](MCP.md).

### Rolling back from 0.10.0

As for any release, rolling back means restoring the backup and starting 0.9.x
against it ([below](#rolling-back)). One thing is specific to 0.10.0: a task
parked on a remote job (`defer:`) is a row only a 0.10.0 engine knows how to
poll. Starting a 0.9 engine against a database that holds parked tasks, rather
than against the backup, leaves them parked forever, with their remote jobs still
running. Cancel those runs before you go back, or restore the backup as the
procedure says.

## Upgrading from 0.8.x

`mancube/dagron-frontend` is discontinued: **0.8.1 is its last tag**. The console
it served now comes from `dagron-api` itself, on the same port as the API. Drop
the frontend container, and the `frontend.enabled` Helm value. Then follow
[Upgrading to 0.10.0](#upgrading-to-0100), which applies to you too.

## Rolling back

Migrations are forward-only; there are no down migrations. Rolling back is:
restore the pre-upgrade backup, then start the previous release against it.
Everything written after the backup is discarded with it.

If the new engine fails at startup, only the migration that failed is rolled
back. sqlx runs each migration in its own transaction, so the ones before it in
the same startup stay applied, and a concurrent index build runs outside a
transaction altogether (see [above](#what-the-engine-does-at-startup)). The
previous release usually still starts on that schema, because migrations only
add, but that is a way to keep running while you investigate, not a rollback.
To actually go back, restore the pre-upgrade backup.

Step-by-step recovery for the failure cases — a migration that errors partway,
"previously applied but has been modified", a startup that names an unknown
migration — is in [`BACKUP_RECOVERY.md`](BACKUP_RECOVERY.md) §4 and §6.
