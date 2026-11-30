# Disaster-recovery playbook

For the support technician guiding a client through a recovery. For each
failure it says how to tell what failed, how to recover it step by step,
how to check that the recovery holds, and what has to be true before the
recovery is signed off.

The procedures behind it are in [`BACKUP_RECOVERY.md`](BACKUP_RECOVERY.md)
(backup, migrations, the database playbooks) and
[`OPERATIONS.md`](OPERATIONS.md) (monitoring, symptom-first
troubleshooting). This page puts them in the order an incident needs them,
and adds the components those pages do not cover: the executors, dagron-ci,
the object stores and the keys. Every setting is in [`CONFIG.md`](CONFIG.md),
every endpoint in [`API.md`](API.md), every series in
[`METRICS.md`](METRICS.md).

Enterprise customers: see your Enterprise DR playbook.

---

## Contents

0. [How to use this page](#0-how-to-use-this-page)
1. [Readiness: what the client must already have](#1-readiness-what-the-client-must-already-have)
2. [Triage: what failed](#2-triage-what-failed)
3. [Severity and decision table](#3-severity-and-decision-table)
4. [Component procedures](#4-component-procedures)
5. [The DR drill](#5-the-dr-drill)
6. [Record and sign-off](#6-record-and-sign-off)
7. [What has been rehearsed](#7-what-has-been-rehearsed)

---

## 0. How to use this page

**Who does what.** Each step is marked:

- **[T]** the technician does it, or tells the client exactly what to type;
- **[C]** the client does it: anything with the client's credentials, the
  client's data, their cloud console, their forge (GitHub or GitLab)
  settings, or their secret manager. The technician never asks for a secret
  to be pasted into a chat or a ticket.

**Names used in the commands.** Set these first, for the client's
deployment:

| Name | What it is | Compose default |
|---|---|---|
| `$ENGINE` | the engine's ops API (`API_ADDR`). It has no authentication: reach it from inside the deployment only ([`HARDENING.md`](HARDENING.md)) | `http://127.0.0.1:8787` |
| `$API` | dagron-api and the console | `http://127.0.0.1:8080` |
| `$CI` | dagron-ci, where it is deployed | `http://127.0.0.1:8090` |
| `$TOKEN` | a dagron-api API token or session token of an admin ([`HOWTO.md` §5](HOWTO.md#5-api-tokens-for-ci-and-scripts)) | |
| `$DATABASE_URL` | the engine's Postgres database | `postgres://dagron:dagron@postgres:5432/workflow` |

On Kubernetes, reach `$ENGINE` with
`kubectl port-forward deployment/dagron-engine 8080:8080`, as
[`UPGRADING.md`](UPGRADING.md#helm) does.

**Start a record now.** Copy [`DR_RECORD_TEMPLATE.md`](DR_RECORD_TEMPLATE.md)
into the ticket before the first step, and write the time beside every step
as you take it. The RPO and RTO in the sign-off come from those times.

**What "rehearsed" means.** Each procedure says whether it was run for real
on a throwaway stack (§7), and on which commit. A procedure marked *not yet
rehearsed* is written from the code and the docs. Follow it, and say in the
record that it was not rehearsed.

---

## 1. Readiness: what the client must already have

A recovery can only bring back what was kept. Go through this list with the
client before an incident, and again at the start of one: every unchecked
line limits what §4 can do.

### State that must be backed up

- [ ] **The database, whole.** Postgres: `pg_dump -Fc` of the whole
  `workflow` database on a schedule, or the provider's point-in-time
  recovery (PITR). SQLite: `sqlite3 workflow.db ".backup '…'"`, never a copy of
  the `.db` file alone ([`BACKUP_RECOVERY.md` §2](BACKUP_RECOVERY.md#2-backup)).
  The whole database, because dagron-api recreates its own tables empty when
  a dump lacks them (§1 there).
- [ ] **dagron-ci's records are in it.** dagron-ci keeps its queue, its runs
  and its report state in schema `CI_DATABASE_SCHEMA` (default `dagron_ci`)
  of `CI_DATABASE_URL`. In `compose.ci.yaml` that is the engine's own
  `workflow` database, so the dump above holds it. Where `CI_DATABASE_URL`
  names another database, that one needs its own backup.
- [ ] **The schedule and the retention are written down.** For example: a
  nightly dump kept 14 days (`dagron backup put … --keep 14`, or the chart's
  `backup.enabled` CronJob with `backup.keep`), and PITR where the RPO must be
  less than a day. A nightly dump means up to 24 hours of runs lost.
- [ ] **The dumps are somewhere else.** Not on the database host, and not in
  the same place as the keys below.
- [ ] **The object stores, where used, have versioning or their own backup.**
  The log store (`DAGRON_LOG_STORE`), the artifact store
  (`DAGRON_ARTIFACT_DIR`), the GC archive (`GC_ARCHIVE_DIR` /
  `GC_ARCHIVE_URL`), the task cache (`DAGRON_CACHE_URL`) and dagron-ci's
  `CI_OBJECT_STORE_URL`. Of these, the log store must be backed up with the
  database, because the engines remove from it what the database no longer
  names ([`BACKUP_RECOVERY.md` §6.9](BACKUP_RECOVERY.md#69-the-log-store-after-restoring-an-older-dump)).

### Keys and secrets, kept in a secret manager

| Secret | Where it is set | Lose it and |
|---|---|---|
| `DAGRON_ENV_SECRET_KEY` | engine and dagron-api | every stored environment secret is unreadable for good |
| `DAGRON_JWT_SECRET` | dagron-api | every session ends; users sign in again |
| The checkout secret (`DAGRON_CHECKOUT_TOKEN_SECRET_FILE` on the engine, `CI_CHECKOUT_TOKEN_SECRET_FILE` on dagron-ci) | both, the same value | jobs cannot fetch private repositories until both have a new one |
| dagron-ci's API token (`CI_API_TOKEN_FILE`) | dagron-ci | dagron-ci cannot submit runs until a new token is made |
| The GitHub App's id and private key (`CI_GITHUB_APP_ID`, `CI_GITHUB_APP_KEY_FILE`), or `CI_GITHUB_TOKEN_FILE` | dagron-ci | no statuses, no checkouts of private repositories |
| GitLab tokens (`CI_GITLAB_TOKENS_DIR`) | dagron-ci | the same, for GitLab |
| Webhook secrets (`CI_GITHUB_WEBHOOK_SECRET_FILE`, `CI_GITLAB_WEBHOOK_SECRET_FILE`) | dagron-ci and the forge | webhooks are refused; the poll sweep still finds pushes |
| Bundle keys (`DAGRON_BUNDLE_PUBKEYS`) | engine | signed bundles are refused ([`BUNDLES.md`](BUNDLES.md)) |
| The database's own credentials | everything that holds `DATABASE_URL` | |

- [ ] Each one above that the client uses has a copy in their secret
  manager, and someone other than the person on call can read it.
- [ ] The key versions are kept at least as long as the oldest backup: a
  restore needs the `DAGRON_ENV_SECRET_KEY` of the backup's time.

### Proven, not assumed

- [ ] **A restore has been tested** in the last quarter: §5 here, or the
  scheduled drill of
  [`BACKUP_RECOVERY.md` §5](BACKUP_RECOVERY.md#5-rehearse-the-restore-do-this-before-you-need-it).
- [ ] **Alerts are wired** for the signals in §2, and someone receives them.
- [ ] **Workflows are in git** (GitOps sync), or the client has their specs
  somewhere other than the database. Then a database lost without a backup
  still has its definitions ([`BACKUP_RECOVERY.md` §6.2](BACKUP_RECOVERY.md#62-no-backup-exists-and-the-db-is-gone)).
- [ ] **Tasks are safe to run twice.** Every recovery below can run a task
  again from its start (delivery is at least once). A task that must not
  repeat its effect has to be written to check first.

---

## 2. Triage: what failed

Run these in order and note each answer in the record. Each points to a
section of §4.

```sh
curl -fsS "$ENGINE/healthz"     # ok: the engine process answers (no database)
curl -fsS "$ENGINE/readyz"      # ready: and its database answers
curl -fsS "$API/readyz"         # ready: dagron-api and its database
curl -fsS -H "authorization: Bearer $TOKEN" "$API/api/health"
curl -fsS "$CI/readyz"          # ready: dagron-ci and its database (within 1 s)
```

`GET /api/health` answers `{api, edition, db, scheduler_leader,
leader_holder, active_runs, dead_letters, event_listener, …}`
([`API.md`](API.md)). `db` other than `ok`, or `scheduler_leader: false` on
every replica for more than a lease (30 s), says where to look.

| What you see | Most likely | Go to |
|---|---|---|
| `$ENGINE/healthz` does not answer; the container or pod has exited (exit code 137 is a kill) | the engine is down | [4.1](#41-the-engine-scheduler-and-workers) |
| `/healthz` answers, `/readyz` is `503 datastore unreachable` or `503 datastore probe timed out` | the database, or the network to it | [4.4](#44-postgres-lost-or-corrupt) |
| The engine exits at start with `migration N was previously applied but has been modified` | a binary that does not match the database | [`BACKUP_RECOVERY.md` §6.3](BACKUP_RECOVERY.md#63-migration-n-was-previously-applied-but-has-been-modified) |
| The engine exits with `database "workflow" does not exist`, or with a connection error at start | the database was dropped, restored or moved under it | [4.5](#45-postgres-restored-to-an-earlier-point-while-engines-ran) |
| Runs sit `running`, tasks do not move, `increase(scheduler_orphan_workloads_reaped_total[1h]) > 0` | an engine died with work in flight | [4.1](#41-the-engine-scheduler-and-workers), [4.2](#42-executors-and-in-flight-tasks) |
| `$API/readyz` fails while the engine is fine; the console does not load; every `/api/*` is `401` | dagron-api, or `DAGRON_JWT_SECRET` | [4.3](#43-dagron-api-and-the-console) |
| Users or environments are empty after a restore | a partial dump | [`BACKUP_RECOVERY.md` §6.7](BACKUP_RECOVERY.md#67-restored-but-usersenvironments-are-empty) |
| Runs refused with `507`; `scheduler_admission_refused_disk_total` rising; Postgres logs `No space left on device` | a disk is full | [4.7](#47-a-disk-is-full) |
| Task logs read `503`; `scheduler_log_sweeps_failing > 0`; `/api/archive/*` stops resolving | an object store is lost or refused | [4.8](#48-an-object-store-is-lost) |
| No commit statuses; `dagron_ci_events_pending` or `dagron_ci_report_writes_waiting` climbing; `$CI/readyz` 503 | dagron-ci | [4.9](#49-dagron-ci) |
| `dagron_ci_commit_statuses_total{outcome="failed"}` or `{outcome="rate_limited"}` rising; the forge's status page is red | a forge outage | [4.10](#410-a-forge-outage-github-or-gitlab) |
| Environment secrets fail to decrypt; a key was leaked or lost | keys | [4.11](#411-secrets-and-keys) |

What the metrics mean is in [`METRICS.md`](METRICS.md). The engine's
series are `scheduler_*` on `$ENGINE/metrics`; dagron-ci's are
`dagron_ci_*` on `$CI/metrics`.

---

## 3. Severity and decision table

| Severity | What it looks like | Decide | Usual RTO |
|---|---|---|---|
| **S1: data at risk** | the database is lost or corrupt; a restore landed on the wrong database | **Restore from backup** (4.4), or PITR to just before the damage. Stop every engine first | the restore's time, plus a canary: about a minute for a small database in the drill, longer with size |
| **S2: work stopped, data safe** | every engine down; the database unreachable but intact; dagron-api down | **Restart** the failed piece (4.1, 4.3). If the database host itself is gone and cannot come back, it becomes S1 | a lease (30 s) after the engine is back |
| **S3: degraded** | one engine of several down; dagron-ci down; a forge outage; an object store refusing | **Restart**, or wait out the outside cause. Nothing is lost while the database is whole: work queues | minutes; for a forge, its outage |
| **S4: cosmetic** | a dashboard gap; one stuck status | Fix in hours | — |

A lost `DAGRON_ENV_SECRET_KEY` is not a reason to restore: the database is
whole, and no backup of it holds the key. Go to 4.11 (re-enter the secrets
under a new key), and restore only if the data also needs recovering.

**Restart, restore or fail over.**

- **Restart** when the database is intact. Engines, workers and dagron-api
  keep no state outside it ([`OPERATIONS.md`](OPERATIONS.md#backup--restore--what-is-state)),
  so a restarted process carries on from the rows: a dead engine's tasks
  are taken back when their lease lapses.
- **Restore** only when the database is lost, corrupt, or holds damage that
  must be undone. A restore loses everything written after the backup point.
- **Fail over** is the database's own: a Postgres replica promoted by the
  provider (RDS, Cloud SQL, CloudNativePG, Patroni). dagron has no failover
  of its own beyond engines sharing the work: point `DATABASE_URL` at the
  promoted primary and restart the engines, dagron-api and dagron-ci. Treat
  a promotion with replication lag as a restore to an earlier point (4.5).

---

## 4. Component procedures

Every section has the same six parts: **Detect**, **Impact**, **Contain**,
**Recover**, **Validate**, **Sign-off**.

### The canary

Several sections validate with a canary: a run that must succeed, and
proves the secret key works. Have the client keep an environment for it
(here `dr-drill`, with a secret `dr_secret` whose value is `drill-value`),
made once with `POST /api/environments` and
`PUT /api/environments/{id}/secrets/dr_secret` ([`API.md`](API.md)). The
canary:

```yaml
name: dr_canary
environment: dr-drill
tasks:
  - { name: a, command: ["echo", "canary a"] }
  - name: secret
    depends_on: ["a"]
    command: ["sh", "-c", "test \"$DR_SECRET\" = drill-value && echo secret-ok"]
    env:
      - name: DR_SECRET
        value_from: { secret: dr_secret }
```

Submit it through dagron-api, which checks the session and the secret's
key, and wait for it:

```sh
RUN=$(jq -Rs '{yaml: .}' dr_canary.yaml \
  | curl -fsS -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
      -d @- "$API/api/runs" | jq -r .run_id)
curl -fsS -H "authorization: Bearer $TOKEN" "$API/api/runs/$RUN/wait?timeout_secs=120" | jq .status
# expect: "succeeded"
```

The canary above needs `sh` where its tasks run: the `localdev` engine image
has one, and so does a Docker or Kubernetes task image with a shell. The
distroless `runtime` engine image has no shell and no `echo`
([`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first)); with the
local executor on it, run the only program it has, the engine itself:

```yaml
name: dr_canary
environment: dr-drill
tasks:
  - { name: a, command: ["/usr/local/bin/dagron", "--version"] }
  - name: secret
    depends_on: ["a"]
    command: ["/usr/local/bin/dagron", "--version"]
    env:
      - name: DR_SECRET
        value_from: { secret: dr_secret }
```

Here the `secret` task cannot compare the value, but it still proves the
key: the engine decrypts each `value_from` secret before the task starts,
and a secret it cannot resolve is a hard error, so the task fails rather
than run ([`crates/dagron-engine/src/environments.rs`](../crates/dagron-engine/src/environments.rs)).
This variant is written from the code and has not been run.

---

### 4.1 The engine (scheduler and workers)

*Rehearsed* (§7, drills A and D).

**Detect**

- `curl -fsS "$ENGINE/healthz"` does not answer. The container or pod has
  exited or restarts (exit code 137 is a SIGKILL or the OOM killer).
- On a multi-engine deployment: `scheduler_uptime_seconds` resets, or an
  instance's series stop.
- Runs sit `running` and tasks do not move; `scheduler_ready_oldest_age_seconds`
  climbs.
- `increase(scheduler_orphan_workloads_reaped_total[1h]) > 0`: "a scheduler
  died mid-task" ([`METRICS.md`](METRICS.md)).
- Schedules and GC not firing on any node: no engine holds the leadership
  lease ([`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first)).

**Impact**

- Nothing in the database is lost. A task that was running holds a lease
  (`LEASE_SECS`, 30 s by default). Once the lease lapses, any engine takes the
  task back to `ready` and runs it again, as a new attempt
  ([`ARCHITECTURE.md` §5.5](ARCHITECTURE.md#55-crash-recovery--orphaned-lease-reclaimed-by-a-survivor)).
- **The task runs again from its start.** Whatever the first attempt did
  outside dagron (a write, a deploy, a message) may happen twice. A version
  fence refuses the dead attempt's late writes to its row.
- A task with `max_attempts: 1` is still taken back after a crash: a lease
  recovery is not a failed attempt.
- New submissions to that engine fail while it is down; on several engines,
  the others go on.
- RPO: 0 for the database. RTO: the restart, then up to `LEASE_SECS` before
  the work is taken back, then the task's own run time again.

**Contain**

1. **[T]** Find out why it died before restarting it in a loop: the last
   lines of its log, and `kubectl describe pod` (OOMKilled?) or
   `docker inspect` (`State.ExitCode`, `State.OOMKilled`).
2. **[T]** If it exits at start with a migration error, do not restart it:
   go to [`BACKUP_RECOVERY.md` §6.3](BACKUP_RECOVERY.md#63-migration-n-was-previously-applied-but-has-been-modified)
   or §6.4.
3. **[C]** If a task that must not run twice was in flight, cancel its run
   before the engine starts again: `POST /api/runs/{id}/cancel`. A cancelled
   task is not re-dispatched. The run reads stopping (`stopping_as:
   cancelled`) until an engine has seen the task's container or pod gone,
   once one is back: `cancelled` then, or `cancelled` with `stop not
   confirmed: …` as the task's output where it could not see that within
   the task's grace and 15 s. Then remove the leftover by hand.

**Recover**

1. **[T/C]** Start the engine again: `docker compose start engine`,
   `kubectl rollout restart deployment/dagron-engine` (the Deployment is
   `dagron-engine` unless the client set `fullnameOverride`), or the
   client's service manager for a binary.
2. **[T]** Wait for `curl -fsS "$ENGINE/healthz"` to answer `ok`. The
   engine applies any pending migrations before its API answers, so this
   also says they are done.
3. **[T]** If the cause was memory, raise the engine's memory limit or lower
   `WORKER_COUNT` before the next start ([`CONFIG.md`](CONFIG.md)).

**Validate**

1. The engine's log, after the start:

   ```text
   INFO dagron_engine: scheduler starting …
   INFO dagron_engine: worker pool ready size=…
   INFO dagron_engine: reconcile loop running (multi-run, queue-driven daemon)
   INFO dagron_engine: reclaimed expired leases recovered=N
   ```

   `reclaimed expired leases` appears once the dead engine's leases lapse,
   with `N` the tasks it took back. No such line means nothing was in flight.
2. Each run that was in flight ends. Its task shows the next attempt:

   ```sh
   curl -fsS "$ENGINE/runs/$RUN" | jq '.run.status, [.tasks[] | {name, status, attempt}]'
   # expect: "succeeded", and attempt 2 on the task that was running
   ```

3. On the Docker executor, the engine's log also says, for each task it ran
   again: `stopped a container left by an earlier attempt of this task`
   (the container of the dead attempt is stopped before the next starts).
4. The canary succeeds.
5. `GET /api/health` shows `scheduler_leader: true` on one engine.

**Sign-off**

- [ ] The cause of the exit is known and written in the record.
- [ ] `/healthz` and `/readyz` answer on every engine.
- [ ] Every run that was in flight has ended, or was cancelled on purpose.
- [ ] The canary succeeded after the restart.
- [ ] The client has been told which tasks ran twice (attempt 2 or more).

---

### 4.2 Executors and in-flight tasks

*Rehearsed for local and Docker* (§7, drills A and D). *Kubernetes: not yet
rehearsed.*

What happens to a task in flight when its engine dies depends on the
executor:

| Executor | The task's process | When the engine is back |
|---|---|---|
| `local` | a child of the engine. In a container, it dies with the container. On a bare host, check for it (below) | the task is run again from its start, as a new attempt |
| `docker` | a container of the runtime's, which **keeps running** without the engine | once the lease lapses, the engine stops and removes the old attempt's container, then starts the next: never two at once |
| `kubernetes` | a pod, which keeps running | the fleet sweep deletes pods whose task is no longer live, counted by `scheduler_orphan_workloads_reaped_total` |

**Detect.** As 4.1. Also `docker ps` or `kubectl get pods` shows a task's
container or pod running with no engine.

**Impact.** As 4.1: the task is run again from its start. A long task is
paid for twice.

**Contain**

1. **[T]** Do not remove a running task's container or pod by hand while the
   engine is down unless the client asks: the engine stops it itself
   before the next attempt, and an attempt removed early is not one dagron
   can account for.
2. **[T]** On a bare host with the local executor, look for the dead
   engine's task processes (`ps -ef` under the engine's user) and stop them
   if the task must not run twice at once.

**Recover.** As 4.1. Nothing extra: the executor's leftovers are cleaned by
the engine.

**Validate**

1. As 4.1, steps 1 to 4.
2. Docker: `docker ps -a` holds no container of the run once it has ended.
3. Kubernetes: no pod of the run is left; on the first sweep after a
   crash `scheduler_orphan_workloads_reaped_total` may rise, which is the
   cleanup, not a new fault.
4. Tasks waiting on a full namespace quota (`waiting on namespace quota`)
   keep waiting, with their clock on the row
   ([`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first)).

**Sign-off**

- [ ] No task's container or pod of a finished run is left.
- [ ] Every run that was in flight has ended.

---

### 4.3 dagron-api and the console

*Not yet rehearsed as a failure of its own* (it was restarted against a
restored database in drill B).

**Detect**

- `curl -fsS "$API/readyz"` is `503` or does not answer; `/healthz` is the
  process alone.
- dagron-api exits at start with `DAGRON_JWT_SECRET must be set and at least
  32 characters` or `DATABASE_URL must be set`
  ([`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first)).
- Every `/api/*` call is `401` after a restart: a different
  `DAGRON_JWT_SECRET`.
- `GET /api/health` reports `event_listener` other than `ok`: live updates
  in the console lag, and nothing is lost.

**Impact**

- The console and the authenticated API are down. The engine keeps running
  the work it has; schedules keep firing; dagron-ci cannot submit runs
  (its events are retried, later and later, up to `CI_EVENT_MAX_ATTEMPTS`).
- No data is lost: dagron-api keeps nothing outside the database.
- RTO: the restart.

**Contain.** Nothing to stop. Do not "fix" users by re-creating them before
checking 4.4: empty users after a restore is a partial dump.

**Recover**

1. **[T/C]** Restart it (`docker compose start dagron-api`,
   or `kubectl rollout restart` of its Deployment).
2. **[C]** If `DAGRON_JWT_SECRET` changed, put back the old value from the
   secret manager. A new one is safe, and signs every user out.
3. **[T]** A seeded admin (`DAGRON_ADMIN_EMAIL`, `DAGRON_ADMIN_PASSWORD`)
   is created only when missing; seeding never resets an existing user.

**Validate**

1. `curl -fsS "$API/readyz"` answers `ready`.
2. The client signs in to the console and sees their runs.
3. `GET /api/health` answers `db: ok`.
4. The canary succeeds.

**Sign-off**

- [ ] `/readyz` is `ready` on every replica.
- [ ] The client has signed in and seen their runs.
- [ ] The canary succeeded.

---

### 4.4 Postgres lost or corrupt

*Rehearsed* (§7, drill B).

**Detect**

- `curl "$ENGINE/readyz"` and `curl "$API/readyz"` answer `503 datastore
  unreachable` or `503 datastore probe timed out`.
- `GET /api/health` shows `db` other than `ok`.
- The provider's console shows the instance failed, or its storage lost.
- Postgres itself logs corruption (`invalid page in block`, `could not read
  block`).

**Impact**

- Every engine, dagron-api and dagron-ci stop doing work. Nothing new
  starts. Docker containers and Kubernetes pods of running tasks may run on.
- Restored from a dump: **everything after the dump is lost** (runs, task
  history, users and secrets added since, dagron-ci's records). RPO is the
  age of the newest dump: up to 24 hours on a nightly schedule. With PITR,
  the RPO is the provider's.
- RTO: the time to provision a database and restore, plus a minute to
  validate. A 104 KB dump restored and validated in 37 s in the drill; a
  real database takes as long as `pg_restore` takes for its size.
- After the restore, runs that were `running` at the backup point are taken
  back and run again ([`BACKUP_RECOVERY.md` §6.8](BACKUP_RECOVERY.md#68-runs-stuck-running-after-a-restore)).

**Contain**

1. **[T/C]** Stop every engine, dagron-api and dagron-ci (and the GitOps
   worker) before anything is restored. A writer left running writes to a
   database that is about to be replaced.
2. **[C]** Keep the broken instance or volume. Do not delete it until the
   recovery is signed off: it may be needed to copy out what the dump lacks.
3. **[C]** Pause whatever submits runs from outside: queue producers,
   external schedulers.

**Recover**

1. **[C]** Provision a new Postgres, of the same major version or newer. Do
   not create any dagron tables in it.
2. **[C]** Fetch the newest good dump. From a `dagron backup` target:

   ```sh
   dagron backup list gs://acme-backups/dagron            # newest first
   dagron backup get gs://acme-backups/dagron ./restore   # the newest; --name for another
   ```

3. **[C/T]** Restore it into the new instance:

   ```sh
   ./scripts/restore-postgres.sh -f ./restore/workflow-….dump -n workflow \
     -H <new host> -U dagron --create
   ```

   It drops the target database `WITH (FORCE)` and creates it again, so it
   never layers a dump over what is there, and asks for the database's name
   before it does (`-y` skips the question). It prints what landed:
   `N runs, N tasks, N workflows, N users, N migrations (max=N)`. Write the
   line in the record.
4. **[C]** Set `DATABASE_URL` on the engines and dagron-api to the new
   instance. Set `DAGRON_ENV_SECRET_KEY` to the value it had **at the time
   of the dump**. dagron-ci: where `CI_DATABASE_URL` is the engine's
   database (as in `compose.ci.yaml`), point it at the new instance too.
   Where it names a database of its own, leave it as it is if that
   database is intact; if it was lost as well, restore its own backup
   into it, the same way.
5. **[C]** If a log store is used, read
   [`BACKUP_RECOVERY.md` §6.9](BACKUP_RECOVERY.md#69-the-log-store-after-restoring-an-older-dump)
   before starting an engine: the restored rows and the store no longer
   match.
6. **[T/C]** Start dagron-api alone, with every engine still stopped. List
   the runs that were `running` at the backup point
   (`SELECT id, created_at FROM workflow_runs WHERE status = 'running'`),
   and cancel each one that must not run again:
   `POST /api/runs/{id}/cancel`
   ([`BACKUP_RECOVERY.md` §6.8](BACKUP_RECOVERY.md#68-runs-stuck-running-after-a-restore)).
7. **[T/C]** Start **one** engine. It applies any migration newer than the
   dump. Wait for `worker pool ready` in its log and `ok` from `/healthz`.
8. **[T/C]** Start the other engines, then dagron-ci.

**Validate**

1. The engine's log has `worker pool ready` and `reconcile loop running`, and
   `curl "$ENGINE/readyz"` answers `ready`.
2. The counts from step 3 match the client's last known counts, or the
   source's where it can still be read:

   ```sh
   psql "$DATABASE_URL" -tAc "SELECT (SELECT count(*) FROM workflow_runs)||' runs, '
     ||(SELECT count(*) FROM task_runs)||' tasks, '
     ||(SELECT count(*) FROM users)||' users, '
     ||(SELECT count(*) FROM environment_secrets)||' secrets, '
     ||(SELECT max(version) FROM _sqlx_migrations)||' newest migration'"
   ```

   `0 workflows` is right where the client never saved a workflow in the
   console; `0 users` never is.
3. The canary succeeds, with its `secret` task: that proves the key
   matches the restored secrets.
4. The client signs in with their own account (not only the seeded admin),
   and their latest runs before the backup point are there.
5. Runs that were `running` at the backup point end
   (`reclaimed expired leases` in the log, then each run's status).
6. With dagron-ci: §4.9's validation.

**Sign-off**

- [ ] The restored counts are written in the record, beside the source's.
- [ ] The backup point is written in the record, as the RPO achieved.
- [ ] The canary succeeded, with the secret task.
- [ ] The client signed in and saw their own data.
- [ ] Every run in flight at the backup point has ended or was cancelled.
- [ ] The old instance is kept until the client agrees to delete it.

#### SQLite (one node)

*Not yet rehearsed.* Stop the daemon. Put back the backup made with
`.backup` as `workflow.db`, with no `-wal` or `-shm` beside it from the
broken one. Start the daemon and validate as above
([`ONE_NODE.md`](ONE_NODE.md), [`BACKUP_RECOVERY.md` §2](BACKUP_RECOVERY.md#2-backup)).

---

### 4.5 Postgres restored to an earlier point while engines ran

*Rehearsed* (§7, drill C).

This is the case where the database went back in time under running
processes: a PITR or a dump restored over the live database, a replica
promoted with lag, or a snapshot rolled back by someone who did not stop
dagron first.

**Detect**

- The engines exit with `Error: error returned from database: database
  "workflow" does not exist` (the database was dropped and created again)
  and restart, or log `terminating connection due to administrator
  command`.
- Runs the client saw finish are gone, or are `running` again.
- `reclaimed expired leases` with a large `recovered=` right after a restart.
- dagron-ci posts statuses for commits it already reported, or runs a
  commit again.

**Impact**

- Everything written after the restore point is gone: runs, task results,
  users, secrets, dagron-ci's records.
- Runs that were `running` at the restore point come back `running` and are
  run again, though they may have finished in reality: in the drill a run
  that had been running at the backup point ran again and ended on attempt 2.
- Runs created after the point are gone from the database, but what their
  tasks did is not undone. On the Docker and Kubernetes executors their
  containers and pods may still run; the engine has no row for them.
- dagron-ci: events, runs and report state after the point are gone. The
  next poll sweep compares the forge against the older `ci_poll_refs` and
  can queue the newest commit of each moved branch again; a webhook
  redelivered by the forge is no longer known as a duplicate. Expect some
  commits to run again.
- The log store holds logs the restored rows do not name
  ([`BACKUP_RECOVERY.md` §6.9](BACKUP_RECOVERY.md#69-the-log-store-after-restoring-an-older-dump)).
- RPO: the restore point. RTO: a restart of everything.

**Contain**

1. **[T/C]** Stop every engine, dagron-api and dagron-ci, now. Stop the
   GitOps worker.
2. **[C]** Decide with the client whether the restore was wanted. If it
   was not, and the database before it can still be had (a snapshot, the old
   instance, PITR to later), go to 4.4 and restore *that*.
3. **[C]** List what will run again, and cancel what must not:

   ```sql
   SELECT id, created_at FROM workflow_runs WHERE status = 'running';
   ```

   then, with dagron-api started and the engines still stopped,
   `POST /api/runs/{id}/cancel` for each run that must not run again
   ([`BACKUP_RECOVERY.md` §6.8](BACKUP_RECOVERY.md#68-runs-stuck-running-after-a-restore)).

**Recover**

1. **[C]** On Docker or Kubernetes, look for task containers or pods whose
   run is not in the database, and remove them (`docker ps`, `kubectl get
   pods` in the task namespace), before dagron-ci starts: its next poll
   sweep may queue the same commits again, and a new run of a commit must
   not overlap a leftover one.
2. **[T/C]** Start one engine, then the rest, then dagron-ci, as in 4.4
   steps 7 and 8 (dagron-api is already up from Contain step 3).
3. **[C]** Re-enter what was lost after the point that cannot be rerun:
   users, environments and secrets added since.
4. **[C]** With a log store, record the orphaned logs as
   [`BACKUP_RECOVERY.md` §6.9](BACKUP_RECOVERY.md#69-the-log-store-after-restoring-an-older-dump)
   shows, so the engines remove them.

**Validate**

1. As 4.4, steps 1, 3 and 5.
2. The runs the client lists as "finished after the point" are rerun or
   resubmitted by the client, and the client agrees which.
3. dagron-ci: the commits it runs again are posted again, once each
   (§4.9's validation).

**Sign-off**

- [ ] The restore point is written in the record.
- [ ] The client has the list of runs that were lost and of runs that ran
  again.
- [ ] No task container or pod without a run is left.
- [ ] The canary succeeded.

---

### 4.6 Fail over to a Postgres replica

*Not yet rehearsed.*

dagron has no failover of its own. The database's provider promotes a
replica; dagron is pointed at it.

1. **[T/C]** Stop the engines, dagron-api and dagron-ci before the
   promotion, or as soon as the old primary is known to be gone, so that
   nothing reconnects to the new primary before step 4 has been decided.
2. **[C]** Promote the replica (the provider's command), and note its lag
   at the moment of promotion: that is the RPO.
3. **[C]** Point `DATABASE_URL` (and `CI_DATABASE_URL`, and
   `DATABASE_LISTEN_URL` where set) at the new primary, or let the
   provider's DNS name follow it.
4. If the lag was not zero, the new primary is the database at an earlier
   point: follow 4.5's Contain steps 2 and 3 (decide, list the runs that
   will run again, cancel what must not, with dagron-api alone) before any
   engine starts.
5. **[T/C]** Start one engine, then the rest, then dagron-ci (4.4 steps 7
   and 8).
6. Validate as 4.4, and, if the lag was not zero, as 4.5.

---

### 4.7 A disk is full

*Not yet rehearsed.*

**Detect**

- SQLite: new runs refused with `507` and `Retry-After` once free space is
  under `DAGRON_MIN_FREE_BYTES` (off by default; the `edge` profile sets
  64 MiB); `scheduler_admission_refused_disk_total` rises.
- Postgres: the database logs `No space left on device` and stops taking
  writes; engines and dagron-api log database errors; `/readyz` may still
  answer, because it reads.
- A `file://` log store, artifact store or GC archive: its writes fail in
  the engine's log.

**Impact**

- SQLite with the floor set: running work goes on; new runs are refused, not
  half-written. Without the floor, writes fail where they land.
- Postgres: the free-disk floor is the embedded backend's alone ("with
  Postgres the disk belongs to the database server", [`CONFIG.md`](CONFIG.md)).
  Writes fail until space is freed. Committed data is not lost; the code
  makes no promise about a task whose result could not be written, which is
  run again once its lease lapses.
- RPO: 0 if the disk is grown. RTO: the time to free or grow it.

**Contain**

1. **[T]** Stop new work: pause schedules and stop the producers.
2. **[C]** Do not delete database files to make room. Delete only what is
   known to be safe: old dumps on the same disk (after copying them away),
   old logs of other software.

**Recover**

1. **[C]** Grow the volume, or move the database to a larger one.
2. **[C]** Turn on retention if the database grows without bound:
   `GC_RETENTION_SECS`, with `GC_ARCHIVE_URL` to keep what it purges
   ([`CONFIG.md`](CONFIG.md)); dagron-ci's own with `CI_RECORD_DAYS`.
3. **[T]** Restart any process that exited.

**Validate.** `/readyz` answers `ready` everywhere, the canary succeeds, and
the disk's free space is above the client's alert threshold.

**Sign-off**

- [ ] Free space restored, and an alert on it exists.
- [ ] The canary succeeded.
- [ ] Retention is set, or the client chose not to and it is written down.

---

### 4.8 An object store is lost

*Not yet rehearsed.*

Which store, and what its loss costs:

| Store | Setting | Lost, it means |
|---|---|---|
| Log store | `DAGRON_LOG_STORE` | each task log kept there reads `503` (`the log moved on each time it was read`) |
| Artifact store | `DAGRON_ARTIFACT_DIR` | run outputs and checkpoints tasks wrote |
| GC archive | `GC_ARCHIVE_DIR`, `GC_ARCHIVE_URL` | `/api/archive/*` stops resolving runs the GC moved out |
| Task cache | `DAGRON_CACHE_URL` | every job starts cold: "Nothing here fails the task"; workflow artifacts kept there (`workflow-artifacts/<run>/`) are gone |
| dagron-ci's store | `CI_OBJECT_STORE_URL` | webhook payloads over 64 KiB are answered `503` (the forge delivers them again); archived records read `503` at `GET /ci/v1/runs/{id}/statuses`; archiving stops, and records stay in the database |

**Detect**

- Task logs read `503`; `scheduler_log_sweeps_failing > 0` for 30 minutes,
  or `scheduler_log_sweeps_oldest_age_seconds > 7200`; the engine logs
  `the log store's GC could not remove some tasks' logs`.
- dagron-ci logs `could not keep a delivery's payload in CI_OBJECT_STORE_URL`
  or `a day's records could not be written out: they stay in the database`.
- The provider's console: the bucket is gone, or its credentials were
  revoked.

**Impact**

- The database and the work are not affected: runs go on, and their new
  logs are written once the store answers. What was in the lost store is
  lost, unless it had versioning or a copy.
- RPO: what the store's own versioning or backup kept. RTO: a new bucket,
  or new credentials.

**Contain**

1. **[T/C]** If the store is being *restored* from a copy, stop every
   engine's sweep **before** the copy is written back: an engine's sweep
   removes what no row names
   ([`BACKUP_RECOVERY.md` §6.9](BACKUP_RECOVERY.md#69-the-log-store-after-restoring-an-older-dump)),
   and `DAGRON_LOG_SWEEP_SECS` is read at start, so changing it does nothing
   to an engine already running. Either stop the engines, or restart every
   one with `DAGRON_LOG_SWEEP_SECS=0`. Restart them with the client's usual
   value only once Validate below has passed.

**Recover**

1. **[C]** Restore the bucket from versioning or a copy, or make a new one.
   Give the engines' credentials read, write and delete on its prefix
   (`logs-*` for the log store).
2. **[C]** Set the same URL (or the new one) on every engine and dagron-api
   (both read `DAGRON_LOG_STORE`), and on dagron-ci for its store. Restart
   them: settings are read at start.
3. **[T]** Log sweeps the store refused are tried again, backing off to six
   hours. To try now:
   `UPDATE log_sweeps SET due_at = '1970-01-01T00:00:00+00:00' WHERE tries > 0`.
   A store given up for good is let go of with `DELETE FROM log_sweeps`
   ([`OPERATIONS.md`](OPERATIONS.md#troubleshooting-symptom-first)).

**Validate**

1. A new run's task log reads back through
   `GET /api/runs/{id}/tasks/{tid}/logs`.
2. `scheduler_log_sweeps_failing` returns to 0.
3. `SELECT task_id, reason, tries, last_error FROM log_sweeps WHERE tries > 0`
   is empty, or holds only what the client chose to give up.
4. dagron-ci: `dagron_ci_segments_written_total` rises again at its next
   hourly pass, where `CI_RECORD_DAYS` is set.

**Sign-off**

- [ ] The client knows which logs, artifacts or archived runs are gone for
  good, and agreed.
- [ ] New logs read back.
- [ ] Versioning is on for the new bucket, or the client chose not to.

---

### 4.9 dagron-ci

*Rehearsed in part* (§7, drill D: dagron-ci stopped while its run was in
flight, and the engine killed under a CI run). Restore of dagron-ci's
records: *not yet rehearsed.*

dagron-ci keeps all its state in its database schema. Its own reference is
[`crates/dagron-ci/README.md`](../crates/dagron-ci/README.md); the operator
pages are [`CI_RUNNERS.md`](CI_RUNNERS.md) and
[`CI_SECURITY.md`](CI_SECURITY.md).

Two kinds of `dagron-ci` command appear below. `dagron-ci events` reads the
service's own settings, so it runs where dagron-ci runs:

```sh
docker compose -f compose.ci.yaml exec dagron-ci dagron-ci events --state failed
kubectl exec deploy/dagron-engine -c dagron-ci -- dagron-ci events --state failed
```

`dagron-ci run --remote`, `rerun` and `cancel` are the developer's commands:
they reach `$CI` from anywhere, as the server named by `--server` or
`DAGRON_CI_URL`, with a dagron-api token (`DAGRON_CI_TOKEN_FILE`).

**Detect**

- `curl "$CI/readyz"` is `503` (the database did not answer within 1 s);
  its log says `readiness: the database query failed` or
  `readiness: the database did not answer within 1 s`.
- `dagron_ci_events_pending` and `dagron_ci_events_oldest_pending_age_seconds`
  climb: events are not being taken.
- `dagron_ci_report_writes_waiting` and
  `dagron_ci_report_write_oldest_wait_seconds` climb: statuses are owed.
- `dagron_ci_report_feed_failures_total` rises; log `the cell's outbox could
  not be claimed: its runs are looked at every few seconds`. The reporter
  falls back to looking at each run itself; nothing is lost.
- Log `event failed` for events that ran out of attempts; list them with
  `dagron-ci events --state failed`.
- Log `could not record a GitHub delivery` / `could not record a GitLab
  delivery`: the database refused a webhook, which was answered `500` and is
  retried by the forge.
- Checkouts of private repositories fail: `dagron_ci_checkout_tokens_total`
  with an error outcome, log `checkout credential failed`.

**Impact**

- **dagron-ci down, the database whole:** runs already submitted go on in
  the engine, and their statuses are posted when dagron-ci is back. Nothing
  new is queued while it is down, except by webhook retries and the poll
  sweep afterwards.
- **Webhooks sent while dagron-ci was down** are not replayed by dagron-ci.
  The poll sweep (`CI_POLL_SECS`, 300 s by default, 60 in `compose.ci.yaml`)
  catches the newest commit of each moved branch, tag and open pull request;
  it does not catch every push in between, a GitLab merge train, a fleet
  job, or a check run's "Re-run". GitLab may have **disabled** a webhook
  whose deliveries kept failing (Settings, Webhooks).
- **Events that ran out of attempts** (`CI_EVENT_MAX_ATTEMPTS`, 8) stay
  `failed`. There is no command to put them back: run the commit again
  (below).
- **Statuses the forge refused** with `401`, `403` or `404` are not asked
  again for that run (`!refused`); why is on `ci_runs.report_error`. A
  rerun posts them again.
- **dagron-ci's database lost or restored:** as 4.4 and 4.5. Its records
  after the backup point are gone, the poll sweep starts from the older
  baseline, and some commits run again.
- RPO: 0 for runs already submitted (they are the engine's). RTO: a restart,
  then up to `CI_POLL_SECS` for the sweep to catch up.

**Contain**

1. **[T]** If statuses are being refused (`dagron_ci_commit_statuses_total{outcome="refused"}`
   rising), fix the credential first (4.11): every run reported while it is
   broken has its statuses refused for good, until rerun.
2. **[T]** Do not resubmit CI runs through dagron-api: a resubmit is not a
   rerun, and its checkout is refused. Use dagron-ci's own `rerun`.

**Recover**

1. **[T/C]** Restart dagron-ci (`docker compose -f compose.ci.yaml restart
   dagron-ci`, or the chart's Deployment). It applies its own migrations at
   start. Every setting, and every secret, is read once at start.
2. **[T]** If its API token was lost with its volume (compose: the
   `identity` job says `could not sign in as dagron-ci@local; remove that
   user in the console and start again`), **[C]** remove the user
   `dagron-ci@local` in the console and start the stack again; the job
   makes the user and a new token.
3. **[C]** On GitLab, turn a disabled webhook on again (Settings, Webhooks).
4. **[C]** Ask the forge to redeliver webhooks that failed while dagron-ci
   was down, where the client needs every push and not only the newest:
   GitHub keeps recent deliveries under the App's or the repository's
   webhook settings, and GitLab under Settings, Webhooks, where each can be
   sent again. dagron-ci dedupes a redelivery it already has
   (`X-GitHub-Delivery`; GitLab's `webhook-id` or `Idempotency-Key`), so
   sending one twice is safe.
5. **[C]** For a commit that must run and was missed, ask for it:

   ```sh
   dagron-ci run --remote --repo github.com/OWNER/NAME --ref refs/heads/main --sha <sha> --wait
   ```

6. **[C]** For runs whose statuses were refused or never posted, rerun them:
   `dagron-ci rerun <event or run id>` (failed jobs), `--all` for every job.

**Validate**

1. `curl -fsS "$CI/readyz"` answers `ready`.
2. A push to a connected repository, or `dagron-ci run --remote … --wait`,
   makes a run, and its status appears on the commit.
3. A run that was in flight when dagron-ci stopped has its final status on
   the commit, once:

   ```sh
   curl -fsS -H "authorization: Bearer $TOKEN" "$CI/ci/v1/runs/<run id>/statuses"
   # each post, with its outcome: posted, refused, rate_limited, failed
   ```

4. `dagron_ci_events_pending` and `dagron_ci_report_writes_waiting` fall back
   to their usual level.
5. `dagron-ci events --state failed` holds nothing new since the incident,
   or the client has rerun each one it lists.

**Sign-off**

- [ ] `/readyz` ready; a new push reported on its commit.
- [ ] Runs in flight during the outage have their final status, once.
- [ ] Events that failed during the outage are rerun, or the client chose
  not to.
- [ ] GitLab webhooks are enabled, where used.

---

### 4.10 A forge outage (GitHub or GitLab)

*Rehearsed in part* (§7, drill D: a refused status and a rate limit, on a
stand-in for GitHub). A whole outage: *not yet rehearsed.*

**Detect**

- The forge's status page.
- `dagron_ci_commit_statuses_total{outcome="failed"}` or
  `{outcome="rate_limited"}` rising; dagron-ci logs `commit statuses` warnings
  with the HTTP code.
- `dagron_ci_poll_sweeps_total` with an error outcome; events log
  `event waits` with the forge's retry-after.
- Checkouts fail in the jobs' logs (the forge is where the code is fetched).

**Impact**

- **Statuses wait.** A failed post is tried again in 30 s; a rate limit is
  waited out (60 s when the forge names no wait). Only posts that succeeded
  are recorded, so the statuses owed are posted when the forge is back, with
  the state they then have: an intermediate `pending` may never appear.
- **Events wait** while the forge cannot be read; a rate limit costs no
  attempt. Other failures cost one, and after `CI_EVENT_MAX_ATTEMPTS` (8,
  backing off from 5 s to 10 minutes) the event is `failed`.
- **Jobs fail at checkout** while the forge cannot serve git.
- **Webhooks are not sent** during the outage. The poll sweep catches up
  afterwards, for the newest commit of each ref.
- Nothing in dagron is lost. RTO: the forge's outage, plus `CI_POLL_SECS`.

**Contain**

1. **[T]** Nothing to stop. Tell the client's developers that statuses will
   appear late, and that a commit pushed during the outage may need a rerun.
2. **[C]** Pause merges that require dagron-ci's status, if the client's
   branch protection would otherwise block everything.

**Recover**

1. Wait for the forge. Nothing needs restarting.
2. **[C]** Once it is back, rerun the CI runs that failed at checkout:
   `dagron-ci rerun <id>`.
3. **[C]** List events that ran out of attempts during the outage with
   `dagron-ci events --state failed`, and ask again for each commit that
   still matters (`dagron-ci run --remote …`).

**Validate**

1. `dagron_ci_commit_statuses_total{outcome="posted"}` rises again.
2. `dagron_ci_report_writes_waiting` falls back to its usual level.
3. A new push is run and reported.

**Sign-off**

- [ ] Statuses are being posted again.
- [ ] Runs that failed at checkout during the outage are rerun.
- [ ] Failed events are rerun, or the client chose not to.

---

### 4.11 Secrets and keys

*Not yet rehearsed.* (The drill's canary does prove a restore kept a
working `DAGRON_ENV_SECRET_KEY`.)

Every secret is read once, at start: a rotated one needs a restart of what
reads it ([`CI_SECURITY.md`](CI_SECURITY.md), [`CI_RUNNERS.md`](CI_RUNNERS.md)).

| Lost or leaked | Recover | Validate |
|---|---|---|
| `DAGRON_ENV_SECRET_KEY` lost | **[C]** Set a new key on the engines and dagron-api and **restart them first** (the key is read at start: a secret written before the restart is sealed with the old key); then re-create each environment secret (`PUT /api/environments/{id}/secrets/{name}`); rotate the credentials those secrets held ([`BACKUP_RECOVERY.md` §6.6](BACKUP_RECOVERY.md#66-dagron_env_secret_key-lost)) | the canary's `secret` task succeeds |
| `DAGRON_ENV_SECRET_KEY` leaked | **[C]** Rotate every credential stored as an environment secret, then as above | as above |
| `DAGRON_JWT_SECRET` lost or leaked | **[C]** Set a new one (at least 32 characters) on every dagron-api replica; everyone signs in again | sign-in works; an old token is `401` |
| The checkout secret | **[C]** Write a new value to both `DAGRON_CHECKOUT_TOKEN_SECRET_FILE` (engine) and `CI_CHECKOUT_TOKEN_SECRET_FILE` (dagron-ci), restart both. In compose it is `/secrets/checkout-secret` in volume `dagron-ci-secrets`, made by the `secrets` job when missing | a run of a private repository checks out |
| dagron-ci's API token | **[C]** Revoke it in dagron-api; make a new API token for `dagron-ci@local` (`POST /api/tokens` as that user); write it to `CI_API_TOKEN_FILE`; restart dagron-ci | a push makes a run |
| The GitHub App's private key leaked | **[C]** Make a new key in the App's settings on GitHub and delete the old one; write it to `CI_GITHUB_APP_KEY_FILE`; restart dagron-ci. dagron-ci uses each installation token for fifty minutes; tokens already minted with the old key stay valid until GitHub expires them | dagron-ci starts (the key is read and checked at start); a status is posted |
| A GitLab token | **[C]** Revoke it in GitLab; put a new one (Maintainer, to mint checkout tokens) in `CI_GITLAB_TOKENS_DIR`; restart dagron-ci | a GitLab pipeline is reported |
| A webhook secret | **[C]** Change it on the forge and in `CI_GITHUB_WEBHOOK_SECRET_FILE` or `CI_GITLAB_WEBHOOK_SECRET_FILE` together; restart dagron-ci | `dagron_ci_webhook_deliveries_total` counts accepted deliveries again |
| Database credentials | **[C]** Rotate them in the database; update `DATABASE_URL` and `CI_DATABASE_URL` everywhere; restart | `/readyz` ready everywhere |

**Sign-off**

- [ ] The new secret is in the secret manager, and the old one's version is
  kept as long as the backups that need it, or destroyed if it leaked.
- [ ] Each service that reads it was restarted.
- [ ] The validation in its row passed.

---

## 5. The DR drill

Rehearse on a copy, never on production. Once a quarter, and after every
upgrade that adds migrations.

**Never** run an engine with `DAGRON_LOG_SWEEP_SECS` above `0` against a copy
of the database that names the production log store: it removes production
logs. Give the copy `DAGRON_LOG_SWEEP_SECS=0`, or a store of its own.

### 5.1 Set up

1. **[C]** A throwaway environment: its own Postgres, its own engine,
   dagron-api and (if used) dagron-ci, its own network. Not the production
   database, buckets or forge App. A dagron-ci in the drill must use a
   forge App or token of its own, or none, so that it never posts statuses
   on production commits.
2. **[C]** Restore the newest production dump into it, as 4.4 steps 2 and 3.
   Or, for a first drill, use a fresh stack with some runs of your own.
3. **[C]** A restored production dump holds production's runs, schedules
   and secrets. Before any engine starts on it, keep that work from
   reaching production:
   - Give the copy's network no route to production systems (databases,
     APIs, buckets, clusters the tasks reach). A separate network that can
     still reach them is not enough.
   - Start the copy's engines without `DB_SCHEDULES` and without
     `CRON_CONFIG`, so no schedule fires ([`CONFIG.md`](CONFIG.md)).
   - With dagron-api alone started, cancel every restored run that is
     `running` (as 4.4 step 6), and overwrite each environment secret with
     a dummy value: `GET /api/environments` lists each one's
     `secret_names`, and `PUT /api/environments/{id}/secrets/{name}` sets
     it.
4. **[C]** The canary's environment and secret (§4), in the copy.
5. **[T]** Start a DR record (§6) marked "drill".

### 5.2 Drill A: kill an engine mid-run

1. Submit a run with one long task:

   ```yaml
   name: dr_long
   tasks:
     - { name: hold, command: ["sh", "-c", "echo start; sleep 60; echo done"], timeout_secs: 180 }
   ```

   `curl -fsS -X POST "$ENGINE/runs" --data-binary @dr_long.yaml` answers
   `{"run_id": …}`.
2. Once its task is `running` (`curl "$ENGINE/runs/$RUN"`), kill the engine
   with SIGKILL: `docker kill -s KILL <engine container>`, or
   `kubectl delete pod <engine pod> --grace-period=0 --force`.
3. Check `curl "$ENGINE/healthz"` does not answer. Write the time.
4. Start the engine again (4.1, Recover).
5. Validate as 4.1: `reclaimed expired leases recovered=1` in its log, and
   the run `succeeded` with its task on attempt 2.

### 5.3 Drill B: back up, lose the database, restore into a fresh one

1. Count the rows (4.4, Validate step 2) and write them down.
2. Back up:

   ```sh
   ./scripts/backup-postgres.sh -d /var/backups/dagron -H <db host> -U dagron -n workflow
   # wrote /var/backups/dagron/workflow-<UTC stamp>.<random>.dump (…)
   ```

3. Run the canary once more, so there is a run after the backup point.
4. Stop the engines, dagron-api and dagron-ci. Remove the copy's database
   (this is the loss).
5. Recover as 4.4, into a new Postgres, with `restore-postgres.sh … --create`.
6. Validate as 4.4: the counts match step 1; the run of step 3 is gone (the
   RPO, shown); the canary succeeds; sign in works.

### 5.4 Drill C (optional): an earlier dump over a running engine

1. Start a long run (5.2 step 1), and back up while it runs (5.3 step 2).
2. Start one more run after the backup.
3. With the engine still running, restore the dump over the same database
   (`restore-postgres.sh -f … -n workflow --create -y`).
4. Watch the engine exit (`database "workflow" does not exist`), and recover
   as 4.5.

### 5.5 Drill D (with dagron-ci): stop dagron-ci mid-run

1. Push a commit to a test repository connected to the copy's dagron-ci.
2. While its run is in flight, stop dagron-ci.
3. Check the engine finishes the run without it, and the commit still reads
   `pending`.
4. Start dagron-ci; validate as 4.9 step 3: the final status is posted once.

### 5.6 Close the drill

1. Fill the DR record: the times, the RPO and RTO, and the evidence.
2. Remove the throwaway environment.
3. Fix this page, or the client's own runbook, wherever the drill differed
   from it.

---

## 6. Record and sign-off

Every recovery and every drill ends with a filled-in record:
[`DR_RECORD_TEMPLATE.md`](DR_RECORD_TEMPLATE.md). The DR is a success when:

1. every sign-off checklist of the components involved is checked;
2. the canary succeeded after the last step;
3. the RPO and RTO achieved are written in the record, from the times
   written beside the steps;
4. the client's named owner has signed it, as well as the technician.

A recovery with an unchecked item is signed off as **partial**, with each
open item a follow-up that has an owner and a date.

---

## 7. What has been rehearsed

Rehearsed on 2026-10-30 (UTC) on throwaway stacks, against commit
`756404b49`. Nothing production, and nothing in a cloud.

| Drill | Stack | What was run | What was seen |
|---|---|---|---|
| **A: engine killed mid-run** | Postgres 16; the engine and dagron-api built from the commit with the published images' features; the local executor | 5.2 as written: a 60 s task, the engine killed with SIGKILL while it ran, started again 10 s later | `/healthz` did not answer; started again, it answered in 11 s; `reclaimed expired leases recovered=1` 25 s after the kill; the run `succeeded`, its task on attempt 2, 85 s after the kill |
| **B: back up, lose, restore** | the same | 5.3 as written: `backup-postgres.sh` (104 KB dump); one run after it; the database container removed; `restore-postgres.sh --create` into a new Postgres 16; one engine, then dagron-api | the restore printed `6 runs, 16 tasks, 0 workflows, 1 users, 109 migrations (max=109)`, the source's counts; `worker pool ready`; the canary, with its secret task, `succeeded`; the run made after the backup was gone. 37 s from the new database to the canary's end |
| **C: earlier dump over a running engine** | the same | 5.4 as written | the engine exited 1 with `Error: error returned from database: database "workflow" does not exist`; dagron-api reconnected by itself; the two runs made after the backup were gone; started again, the engine logged `reclaimed expired leases recovered=1` and ran the run that was in flight at the backup point again, to `succeeded` on attempt 2; the canary succeeded |
| **D: with dagron-ci, the Docker executor** | a whole stack built from the commit, with a stand-in for GitHub | the engine killed with SIGKILL while a CI job's container ran; dagron-ci stopped while its run was in flight; the stand-in refusing a status, and rate-limiting a read | the job's container ran on without the engine; after the lease the engine stopped it (`stopped a container left by an earlier attempt of this task`) and ran the job again, never two at once, on attempt 2; the final status was posted once. With dagron-ci stopped, the engine finished the run, the commit read `pending`, and once dagron-ci was back the final status was posted once. A `403` on a status was asked once and not again; a `429` made the event wait, at no cost of an attempt |

| **B again, on BusyBox and on Debian** (after the `backup-postgres.sh` fix) | Postgres 16; the published 0.11.1 engine (`localdev`) and dagron-api; the local executor | 5.3 with the scripts run in `postgres:16-alpine` and again in `postgres:16-bookworm`: each backed up the same source, restored its dump into a fresh Postgres, and started an engine and dagron-api on it | both backups wrote one `workflow-<stamp>.<random>.dump` and left nothing else beside it; a backup of an unreachable host exited 1 and left nothing; each restore printed the source's counts at its backup point; `worker pool ready`; the canary, with its secret task, `succeeded` on both |

What the drills changed:

- `backup-postgres.sh` failed on BusyBox `mktemp` (`mktemp: : Invalid
  argument`, on `postgres:16-alpine`) and wrote no dump. The script is
  fixed; drill "B again" above re-verified it on BusyBox and on Debian.
- `restore-postgres.sh` prints `0 workflows` for a database with no saved
  workflows, which is not a partial dump (4.4 Validate step 2 now says so).
- A database dropped and restored under a running engine makes the engine
  exit, not wait (4.5 Detect now says so).

Not yet rehearsed: 4.2 on Kubernetes; 4.3 as a failure of its own; SQLite
(4.4); 4.6 failover; 4.7 disk full; 4.8 object stores; dagron-ci's records
restored (4.9); a whole forge outage (4.10); 4.11 key rotations.
