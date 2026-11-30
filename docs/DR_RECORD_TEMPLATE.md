# DR record template

Copy the block below into the incident ticket at the start of a recovery or
a drill, and fill it in as you go: a time beside every step, as it is taken.
The procedures it refers to are in [`DR_PLAYBOOK.md`](DR_PLAYBOOK.md).

Write times in UTC. Write "n/a" rather than leaving a line empty, so that a
reader can tell "not needed" from "forgotten". Never paste a secret, a
token, a password or a database URL with its password into the record.

```markdown
# DR record: <incident ID>

| Field | Value |
|---|---|
| Incident ID | |
| Kind | real incident / drill |
| Client | <organisation>, <deployment name> |
| Environment | production / staging / drill copy |
| dagron version | engine <version>, dagron-api <version>, dagron-ci <version> |
| Deployment | compose / Helm (chart <version>) / binaries |
| Database | Postgres <version> at <provider> / SQLite |
| Technician | <name> |
| Client's owner | <name, role> |
| Severity (playbook §3) | S1 / S2 / S3 / S4 |
| Decision | restart / restore from backup / fail over / PITR |

## Components involved

Tick each, and name the playbook section followed.

- [ ] Engine (4.1)
- [ ] Executors and in-flight tasks: local / docker / kubernetes (4.2)
- [ ] dagron-api and the console (4.3)
- [ ] Postgres lost or corrupt (4.4) / SQLite (4.4)
- [ ] Postgres restored to an earlier point while engines ran (4.5)
- [ ] Failover to a replica (4.6)
- [ ] Disk full (4.7)
- [ ] Object store: log / artifact / GC archive / cache / dagron-ci (4.8)
- [ ] dagron-ci (4.9)
- [ ] Forge outage: GitHub / GitLab (4.10)
- [ ] Secrets and keys: which (4.11)

## Timeline (UTC)

| Time | Who (T / C) | What was done or seen |
|---|---|---|
| | | first sign of the failure (alert, report) |
| | | technician engaged |
| | | triage result (playbook §2): what failed |
| | | contained: what was stopped |
| | | recovery step 1 … |
| | | service back (first `ready`) |
| | | validation finished |
| | | signed off |

## Data and time objectives

| | Target (the client's) | Achieved | How it was measured |
|---|---|---|---|
| RPO | | | backup point or replica lag, against the time of the failure |
| RTO | | | from first sign to the canary's success |

- Backup used: <file name or PITR target time>, taken at <time>
- What was lost (written after the backup point): <runs, users, secrets, CI records>
- Runs that ran again (attempt 2 or more), and whether the client accepts that:
- Runs cancelled on purpose before the restart:

## Validation evidence

Paste the output, not a summary of it.

- `/healthz` and `/readyz` of each service:
- `GET /api/health`:
- Row counts, source and restored (playbook 4.4, Validate step 2):
- The engine's log lines (`worker pool ready`, `reclaimed expired leases …`):
- The canary's run ID and its status:
- The client signed in and saw their own data (who, when):
- dagron-ci: a new push reported on its commit; a run in flight during the
  outage posted once (`GET /ci/v1/runs/{id}/statuses`):
- Anything else the sections' Validate steps asked for:

## Sign-off

Each component's sign-off checklist (playbook §4) is copied here with every
item checked, or left unchecked with a follow-up below.

- [ ] Every sign-off checklist of the components involved is checked
- [ ] The canary succeeded after the last step
- [ ] RPO and RTO achieved are written above
- [ ] The client was told what was lost and what ran again

Result: **success** / **partial** (open items below) / **failed**

| Role | Name | Time (UTC) |
|---|---|---|
| Technician | | |
| Client's owner | | |

## Follow-ups

| # | What | Owner | Due |
|---|---|---|---|
| 1 | | | |

Readiness gaps found (playbook §1), each one a follow-up above:

- 
```
