# dagron-step-kube

One operation of an action on Kubernetes. An action workflow (`action:`,
[`docs/WORKFLOW_UI_GUIDE.md`](../../docs/WORKFLOW_UI_GUIDE.md) §8.1) compiles
into a plan run and an apply run of `step: kube-action@1` tasks, and each task
runs this binary, in the `mancube/dagron-step-kube` image unless the operator
names another (`DAGRON_STEP_KUBE_IMAGE`). A class's account is given only to
a task in that image's repository, matched by repository alone (registry
and path; the tag and digest are not compared, so a run expanded by another
release, or before an upgrade, still runs): set the variable to the same
repository on dagron-api and the engine; its tag need not match. It is not
run by hand.

It reads its task's `with:` from `DAGRON_STEP_WITH`, reaches the cluster as the
task's ServiceAccount (one per class), and keeps what it found and did in the
run's artifacts through `DAGRON_ARTIFACTS_API` (`artifact_api: true`). It
prints one JSON line and exits 0, or says `code: detail` on stderr and exits 1.
`load-plan` and `record` touch only the artifacts, and do not connect to the
cluster. The codes:

| Code | Says |
|---|---|
| `cluster_unknown` | The input `cluster` names another cluster than the one the task runs in. |
| `missing_artifact` | An artifact the operation reads is not in the run (its task did not write it). |
| `changed_since_snapshot` | The target moved between the plan run's snapshot and its check or plan. |
| `precondition_failed` | A precondition failed, by name (`precondition_failed: not_paused: …`). |
| `on_delete_strategy` | A restart of a StatefulSet or DaemonSet whose updateStrategy is OnDelete, which a new template does not restart. |
| `partitioned_rollout` | A restart of a StatefulSet whose `rollingUpdate.partition` is above 0, which would leave the pods below it as they are. |
| `no_change` | A rollback to the template the Deployment already has. |
| `forbidden` | A dry run the API server refused with 403, with its reason; one possible cause is that the class's ServiceAccount lacks the RBAC. |
| `admission_denied` | A dry run, a write or an eviction an admission policy denied (a 403 whose message carries the API server's `ValidatingAdmissionPolicy '` or `admission webhook "` prefix), quoting the server's message: not RBAC. The chart's `actions.admissionPolicy` denies, for one, an eviction in a namespace of `excludedNamespaces` other than `kube-system` (whose pods the step leaves itself), and a rollback to a revision that differs in a field the rollback policy holds. |
| `cluster_unreachable` | A dry run that got no answer from the API server. |
| `dry_run_refused` | A dry run the API server refused for anything else. |
| `unevictable_pods` | A drain would lose a pod (no controller, or an `emptyDir` or generic ephemeral volume without `allow_local_storage`). |
| `max_pods_exceeded` | A drain would evict more pods than the plan allows. |
| `too_many_pods` | A drain's node has more than 250 pods to evict: `plan` dry-runs each eviction one after another within its task's two minutes (the write log, put whole after every write within 4 MiB with its note's 16 KiB set aside, would hold 679: `LOG_MAX_PODS` in `ctx.rs`). |
| `rollback_outside_hpa` | `plan-rollback` of a scale: the count the rollback restores is outside the min..max of a HorizontalPodAutoscaler that scales the target, which would take it back at once (apply asks it again, as for any scale) |
| `dry_run_mismatch` | A dry run was answered with other than the plan's change: a scale's `spec.replicas` not the target, a restart's `restartedAt` not the one asked, or a rollback's template not the selected ReplicaSet's (admission changes it). |
| `plan_digest_mismatch` | The plan's bytes are not the ones the intent's digest names (`load-plan`, and `apply` again). |
| `plan_mismatch` | The plan is another class's, target's or intent's, or for other inputs. |
| `approval_does_not_cover_plan` | The gate's `approved.sha256` does not hold the plan's sha256 (`drift-check`, and `apply` again). |
| `limits_exceeded_without_approval` | The plan passes a limit, and the run has no gate (`drift-check`, and `apply` again). |
| `plan_drift` | The target moved since the plan. |
| `write_log_failed` | This attempt wrote nothing more to the cluster: the write log could not be kept, or an earlier attempt's log is there. That earlier attempt may itself have written; its log says what. |
| `write_refused` | The API server refused a write (4xx other than a conflict). |
| `write_conflict` | The target changed under (409), or the API server throttled (429), each of three writes; nothing was written. |
| `write_uncertain` | A write's answer did not say whether it was made (408, 5xx, a lost connection). |
| `eviction_refused` | The API server refused an eviction for other than a budget. |
| `drain_timeout` | A drain's time ran out; it ended partial. |
| `cordon_not_held` | The cordon was written, and the node it answered with is still schedulable (a webhook or controller took it back): the drain stops before it lists or evicts any pod. |
| `verify_failed` | A check (or the postcondition) did not pass within `timeout_secs`. |
| `rollback_refused` | The target changed since apply, or is gone or replaced: it is not overwritten, and is to be quarantined. |

## Operations

| Task | `with.op` | Reads | Writes to the cluster | Leaves |
|---|---|---|---|---|
| `snapshot` | `snapshot` | the target | nothing | `snapshot/snapshot.json`: uid, resourceVersion, generation, the class's fields and their digest |
| `preconditions` | `check` | the snapshot, the target, what each precondition needs | nothing | `preconditions/checks.json`; the first that fails ends the task |
| `plan` | `plan` | the snapshot, the target | dry runs only (`dryRun=All`) | `plan/plan.json` and `plan/plan.sha256` |
| `plan` | `load-plan` | the plan run's `plan/plan.json`, through dagron-api's cross-run route | nothing | the same bytes, refused unless their sha256 is `with.plan.digest` |
| `drift_check` | `drift-check` | the plan, the gate's `approved.sha256`, the target | nothing | `drift_check/drift.json` |
| `apply` | `apply` | the plan (its sha256 against `with.plan.digest`), the gate's `approved.sha256`, the target | the change | `apply/touched.json` |
| `verify` | `verify` | the plan, the target | nothing | `verify/verdict.json`: the postcondition (the object planned, with the plan's change in place), then each check; a round whose read or check fails (a 5xx) does not pass and is asked again until `timeout_secs`, the last such error in `last_error` |
| `rollback` | `rollback` | the plan, `apply/touched.json`, the target | the restore | `rollback/touched.json`, `rollback/rollback.json` |
| `record` | `record` | every artifact above | nothing | `record/action.json` |
| `recover` (a recovery run, A4.3b) | `recover` | its own run's plan (loaded by `load-plan`, held to `with.plan.digest`), the apply run's `apply/touched.json` and `rollback/touched.json` (`with.apply_run`, through the cross-run route), the target | the restore, where the target is as the plan's after, its checks fail, and `with.rollback` is given | `recover/touched.json`, `recover/verdict.json`: `rolled_back` (at the plan's before: nothing written, or not changed, or undone), `succeeded` (at its after, the checks passing), `rollback_failed` (an undo refused) or `uncertain` (at neither, gone or replaced: never overwritten); the last two, and a drain at before whose evictions are not known, are to be quarantined |
| `plan` (a rollback intent's plan run) | `plan-rollback` | the rolled back plan (`with.rolls_back`, through the cross-run route, held to its digest), the snapshot, the target | dry runs only | `plan/plan.json` (with `rolls_back`), `plan/plan.sha256`: the change back to that plan's `before`, against the target as it is now; refused `no_change`, `object_replaced`, `revision_gone`, and `not_rollbackable` for a drain or a restart (a restart's annotation put back restarts the pods again) |

A plan holds the before-snapshot, the change, the class's fields as the change
leaves them (`after_fields`, `after_digest`), the dry run's answer, the diff,
the blast radius as declared and as computed, each limit against its number,
and `exceeds`: the limits the plan passes. A plan that passes one is applied
only by a run with an approval gate, whose `approved.sha256` names the plan's
sha256.

**Drift** is a target that was replaced, whose spec changed (`generation`), or
whose class fields moved. A change of status alone (a new resourceVersion at
the same generation) is not: a workload in an incident changes status all the
time. Every write carries the resourceVersion it was judged at, so anything
written between the judgement and the write is refused by the API server
(409); the step then reads, judges and tries again, three times at most.

**Writes** are merge patches of the class's fields and nothing else, under the
field manager `dagron-action-<16 hex of the intent's sha256>` (one per intent); a field this step has never heard of is never
touched. Server-side apply is not used: without `force` it conflicts with
whoever owns `spec.replicas` or the template already (`kubectl apply`, Helm),
and with `force` it would take their fields.

## The write log (`touched.json`)

`apply` and `rollback` keep it, with no entry, before they do anything else,
and fail (`write_log_failed`), sending nothing, if they cannot. Every write is
then in it twice: an entry with `state: attempted` is kept *before* the write
is sent, and the write is not sent unless it was kept; once the API server has
answered, the entry is kept again with its outcome.

| `state` | Says |
|---|---|
| `attempted` | Sent, or about to be, and no answer kept: whether it was written is not known. |
| `completed` | Written. |
| `not_written` | Refused in a way that establishes nothing changed: a patch's refusal (its resourceVersion precondition, a gone object, a forbidden or invalid patch), or an eviction a budget refused (429), which the API server answers before it writes. |
| `uncertain` | The answer does not establish whether it was written: a 408, a 5xx, a lost connection, or an eviction refused in any other way (a 403 among them), which may follow a write of the server's own. |
| `refused_budget_maybe_debited` | An eviction refused with a 404 or a 409 (the pod gone, not the one judged, or changed since it was read): that try did not evict the pod. The API server takes a disruption from the pod's budget before the delete that finds this (Kubernetes 1.31 `pkg/registry/core/pod/storage/eviction.go`: `checkAndDecrement`, then `addConditionAndDeletePod`), and the budget holds it until it expires. Written only once the pod has been read again (gone, made again, or still there): the refusal is kept `uncertain` first, and stays so if the read fails or the task ends before. Not uncertain: a drain that did all it set out to is still `succeeded`. |

Each entry has `seq`, `call` (`patch`, `patch_scale`, `evict`), `object`
(`kind`, `namespace`, `name`, `uid`), `from_resource_version` (the
precondition the request carried; for an eviction, the pod's as read just
before the try, the last try's where a 429 retried it), `change` (the
patch sent), `state`, `detail` (clipped to 1 KiB), `attempted_at` (the first
try), `answered_at` (the last answer) and, for an eviction a budget held,
`retries`: a try a 429 answered (which changed nothing) is tried again on
the same entry, which is kept `attempted` before each try, and its 429 is
not kept on its own. A try answered any other way is evidence a later
answer must not erase: the next try of the same pod is an entry of its own,
so a pod's possible budget debit stays in the log whatever a later try is
answered. The log has
`complete` (everything set out was written) and a `note`. A log with no entry,
or only `not_written` ones, is the task's own word that it changed nothing: the
one "no mutation". No `touched.json` at all (missing or unreadable) is not: the
task may not have run, or its log may be lost, so it is uncertain. A reader
that finds an `attempted` or `uncertain` entry, or no log, judges the target
against the plan's `before.field_digest` and `after_digest` instead.
`rollback` itself judges by the cluster, never by the log alone (and an apply
log it cannot read is "maybe written", noted in `rollback.json`), and
`record` calls a run cleared to apply with no apply log `uncertain`. `record`
never fails for an artifact it cannot read (a 5xx, bytes that are not the
document, a verdict or rollback document of another schema or an outcome
this step does not write): it lists it in `unknown`, calls the run
`uncertain`, to be quarantined, and writes `record/action.json` all the
same. A run the rollback proved back to its before-snapshot is
`rolled_back`, and is still quarantined unless apply's log is there,
readable, and has no `attempted` or `uncertain` entry: the target's fields
say nothing of what else apply did (a drain's evictions). A run with no
plan loaded is `plan_not_loaded`, quarantined where an apply log shows a
write that may have reached the cluster, where a second attempt refused to
start, where the rollback refused (the target changed by another), and
where the drift check cleared apply and apply left no log (it may have
run, its log lost). Where a rollback ran after a
drain, the record says how many pods stay evicted (`evicted_irreversibly`):
a `rolled_back` drain still moved them. A rollback restores a target only
while the field its class writes is still this intent's alone by the
object's `managedFields` (each intent's writes are made under the field
manager `dagron-action-<16 hex of its sha256>`): `spec.replicas` for a
scale, the restart annotation for a restart, `spec.unschedulable` for a
drain, and for a rollback the template, which no other manager may have
written at or after this intent did. One who changed the field since and
set it back (a `kubectl scale` away and back to the count, a cordon after
an uncordon) owns it, and one whose server-side apply sets the same value
shares it; either way the rollback
refuses (`not_ours`, quarantined) rather than undo their change. For the
template this errs toward quarantine: any other manager's write anywhere
under `spec.template` at or after this intent's counts, even to a field
the rollback did not change (a Helm upgrade of a Deployment that bumps an
unrelated label, say), since telling which of a template's list items a
`managedFields` entry names is not done here. A rollback refused so is a
human's to finish, never a write over another's change. Where
apply's log says, conclusively, that it changed nothing, `rollback` restores
nothing: whoever changed the target since was not this action.

**A second attempt** of `apply` or `rollback` (the engine ran the task again,
or its pod was evicted) reads the log first. One with an entry in it, or one
it cannot read, is never overwritten: the attempt refuses
(`write_log_failed`), writes nothing to the cluster, and leaves
`retry_refused.json` beside the log. The rollback then judges the target by
the cluster, and `record` calls the run `uncertain`, to be quarantined. A
rollback that proves the target as before makes it `rolled_back`, and that
is still quarantined while the first attempt's log holds an `attempted` or
`uncertain` entry: the target's state alone does not clear it, as above
(what else apply did, a drain's evictions, is not in the target's fields).
A log with no entry is an
earlier attempt's word that it sent nothing, and a second attempt starts over
it.

## Classes

| Class | Kinds | Change | Preconditions | Checks | Rollback |
|---|---|---|---|---|---|
| `k8s.restart` | Deployment, StatefulSet, DaemonSet | `kubectl.kubernetes.io/restartedAt` on the pod template | `object_exists`, `not_paused`, `pdb_headroom` | `rollout_complete`, `ready_replicas_eq_desired` | the annotation as it was (another rollout) |
| `k8s.scale` | Deployment, StatefulSet | `spec.replicas`, through the `scale` subresource | `object_exists`, `not_paused`, `hpa_absent_or_within` | `rollout_complete`, `ready_replicas_eq_target` | the replicas as they were |
| `k8s.rollback` | Deployment | `spec.template` to a kept ReplicaSet's (`revision`, or the one before the current) | `object_exists`, `not_paused`, `revision_exists` | `rollout_complete`, `on_target_revision` | the template as it was |
| `k8s.cordon-drain` | Node | `spec.unschedulable`, then an eviction of each pod | `object_exists`, `pdbs_allow_eviction`, `not_last_ready_node` | `node_unschedulable`, `no_evictable_pods` | uncordon; evicted pods are not put back |

A **scale** asks `hpa_absent_or_within` again just before its write, and
again before each try after a conflict: an autoscaler added since the plan
moves no field of the target, so the write's resourceVersion would not
refuse it. A **restart**'s `ready_replicas_eq_desired` passes only with the
rollout of the applied generation complete as well (as
`rollout_complete` judges it): ready counts taken before the controller saw
the restart say nothing of it.

A **drain** checks again, before it cordons, that another node is Ready and
schedulable (another drain may have taken the pool since the plan), then
cordons the node and evicts its pods one at a time through the Eviction API,
so PodDisruptionBudgets hold it: an eviction a budget refuses (429) is tried
again, the pause doubling with each 429 in a row on the pod (up to 30 s),
until `with.timeout_secs` is out, which the compiled task sets from its
own clock less a margin (a drain told none is refused). Just before each
try of an eviction the pod is read again (by a list with `metadata.name=`,
as the Role lists pods and gets none) and judged again, as the plan judged
it: one that is gone is counted gone; one made again under its name (a new
uid) is not the pod approved, so it is listed and not evicted (below); one
that has ended, is being deleted, or is now a DaemonSet's or a mirror is
left, listed (`skipped_pods`), and not waited on; one whose owner or volumes
changed so
that a drain would lose it ends the drain, partial, as `unevictable_pods`.
The eviction then carries the uid and the resourceVersion of that read as
its preconditions, so a pod changed between the read and the eviction is
refused (409) and read and judged again, a few times at most: the third
404 or 409 for one pod ends the drain, partial, as `eviction_refused`, with
no fourth request.
Read just before each try, a pod's readiness moving its resourceVersion
costs a try, not the drain. **The resourceVersion precondition does not hold
on every path of the server's eviction.** In Kubernetes 1.31
(`pkg/registry/core/pod/storage/eviction.go`, `Create`), for an unready pod
whose budget lets it go without a disruption (`unhealthyPodEvictionPolicy:
AlwaysAllow`, or `IfHealthyBudget` with the budget's healthy count met), the
server replaces the precondition's resourceVersion with the one of its own
read of the pod; the uid precondition is kept. For such a pod the judgement
rests on the step's read just before the call, not on a 409: a pod's owner
or volumes changed in the moment between that read and the server's is not
caught. The drain's
time is its task's clock less a margin that covers the pod's start
(scheduling, the image pull) and its end: the engine does not tell the step
its deadline. That time is counted from the step's own start, so every call
before the drain (keeping the log, reading the plan and the approval, the
first reads of the node and the pool) comes out of it and is held to it as
the drain's are. Within it, the drain keeps a quarter of its time (at most
15 s) to end partial, and gives each call (the cordon, an eviction, a list,
a put of the log) what is left less that, at most 20 s: a call that does not
answer in its share ends the drain as `drain_timeout`, its last look and log
held to the reserve, and an eviction that did not answer is `uncertain`. A
drain judges a node by `spec.unschedulable`
alone: the taints the node's controllers move on their own (`not-ready`,
`unreachable`, the `*-pressure` ones) are not drift, and an uncordon leaves
them as they are. **The approval covers exactly the pods the plan named, by
uid** (`change.evict`: each pod's key, uid and controller, in the bytes whose
sha256 the approval holds), and a drain evicts those pods and no other: a
pod on the node the plan did not name (one that landed before the cordon)
is not evicted, is listed (`unplanned_pods` in the result, and the log's
note), and verify's `no_evictable_pods` judges the node it leaves. A pod
under a planned key with another uid than the plan's was made again since,
and the approval did not see it: it is treated as unplanned, not evicted,
and listed apart (`made_again_pods`, and the log's note says "not
evicted"), whether found in the list after the cordon or on reading a
planned pod again after a 404 or 409; verify judges the node. A pod evicted and still
terminating (its `deletionTimestamp` set, in its grace period) is gone for
the drain and for `no_evictable_pods`, and listed (`terminating_pods`). It
leaves DaemonSet pods, static pods' mirrors, pods that have ended and pods
already being deleted (a `deletionTimestamp`, judged before their owner or
volumes, so a terminating pod with no controller is left, not refused). It
leaves every pod in `kube-system` as it leaves a DaemonSet's (judged before
its owner and volumes): the cluster's own pods (CoreDNS, say) are not a
drain's to move, and the chart's admission policy denies the drain account
any eviction there. They are listed (`skipped.excluded_namespace` in the
plan and in the result), and `no_evictable_pods` does not count them. The
step is not told the chart's `excludedNamespaces`: a pod to evict in
another namespace listed there is denied at the plan's dry run, which ends
in `admission_denied` with the policy's message. It
refuses a pod no controller owns and a pod with storage of its own lifetime,
an `emptyDir` or a generic ephemeral volume (`volumes[].ephemeral`, whose
claim is deleted with the pod), unless the input `allow_local_storage` is
`true`; a `persistentVolumeClaim` outlives the pod and does not count. The
plan refuses such a pod before anything is written; apply refuses one found
so as it lists the node's pods before the cordon, again before anything is
written; but one found so only after the cordon (in the list taken after
it, or read again before its eviction: its owner or volumes changed after
the plan, or it landed late) is refused with the node already cordoned, and
the drain ends partial (the rollback uncordons, as below). It never evicts more pods than
`max_pods`,
or, where the plan passed `max_pods` and was approved, than the plan counted.
Out of time it ends partial: the log says which pods it evicted and which are
left, and the task fails. The rollback then tries to uncordon the node, which
brings no evicted pod back; it does so only while `spec.unschedulable` is
still this intent's alone by `managedFields`. Where someone else cordoned
or uncordoned the node since, it refuses (`not_ours`, quarantined), and the
node is a human's to recover.

`pdbs_allow_eviction` refuses where a budget covering the node's pods allows
no disruption now. It does not ask the API server with a dry-run eviction of
each pod: a dry run takes nothing from the budget, so each pod's would pass
alone where the budget allows one and the node holds three. The plan records
each pod's dry-run answer, and the real eviction, which the budget holds, is
the last word.

A dagron runs one drain at a time: a compiled drain's `concurrency_key` is
the class, not the node, and the engine counts `max_active_runs` by
workflow name and key, and every compiled apply workflow has the one name
`action-apply`, so the key holds every action workflow's drains together,
not only one workflow's. **Nothing holds independent drain writers to
each other**: two dagron installs on one cluster, or a dagron and a person
(`kubectl drain`) or an autoscaler, can each pass `not_last_ready_node` at
the same moment and cordon the last two nodes. Apply's re-check of the pool
just before it cordons narrows that window and does not close it. Where
more than one writer drains a cluster's nodes, the operator must serialise
them (one dagron, or a lock of their own); A4 is to hold this across
writers.

A **restart** refuses a StatefulSet or DaemonSet whose updateStrategy is
OnDelete (`on_delete_strategy`), and a StatefulSet with a
`rollingUpdate.partition` above 0 (`partitioned_rollout`): a new template
would restart no pod, or only those at or above the partition. A rollback
restores only when the object the API server answered its patch with has
the before-snapshot's fields; otherwise it refuses and quarantines. A
**rollback**'s plan holds the template the server's dry run made of the
change (`after_fields`, the diff), so its defaults and admission are in what
verify and the rollback judge by; the requested template stays the change.
Only a ReplicaSet whose controller owner reference is the Deployment's uid
is one of its revisions.

## Identity

The chart makes each class's ServiceAccount and its Role (`actions.rbac`,
`actions.classes`, `actions.namespaces`; the rules in
`charts/dagron/files/action-rbac.yaml`): a Role in each listed namespace for
the three workload classes, a ClusterRole for `k8s.cordon-drain`, and the
accounts in `DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS`. No class may delete
anything. The tests hold the chart's rules to the calls the step makes, both
ways (`src/rbac.rs`). The Roles and bindings are named for the release and
its namespace; the ServiceAccounts keep the class's name.

**Who runs as the accounts.** The accounts (`dagron-action-*`) are
reserved for `kube-action` step tasks in this step's own image: dagron
refuses any other task that names one, when its workflow is saved and again
at the pod. And only in a run an action intent made, its plan run or its
apply run: the run carries a provenance mark that only the intent path
writes, and the engine's dispatch and the pod check ask it (A4.2), so a
`kube-action` task a workflow writes by hand that names one fails at
dispatch. The chart renders `k8s.cordon-drain`, `k8s.restart` or
`k8s.rollback` only with
`actions.admissionPolicy.enabled: true` (Kubernetes 1.30+): without its
policy the drain account may patch any field of any node, and the restart
and rollback accounts any pod template, not only what the class changes.

## Network

Each task is held to the allowlist `dagron-action`, which must reach the API
server and dagron-api. Its gate (`dagron-ci-exec wait-allowlist`) asks the
task namespace's network sentinel, the Service
`dagron-task-network-sentinel` (the chart's `engine.taskNetworkSentinel`),
which the list must not take in: the engine refuses a task under a list that
does, or where no sentinel answers (#2488). Before #2488 the gate asked the
API server, which this list allows, so no action task could start on
Kubernetes; this step needed no change for it.

## Environment

| Variable | |
|---|---|
| `DAGRON_STEP_WITH` | The task's `with:`, as JSON. Required. |
| `DAGRON_ARTIFACTS_API`, `DAGRON_ARTIFACTS_TOKEN` | The run's artifacts. The apply run's `load-plan` reads the plan run's at `{api}/runs/{run}/plan/plan.json`: that route needs A4, and is not served yet (today it answers 404). |
| `DAGRON_ARTIFACTS` | The local executor's artifact directory, where there is no API (no cross-run read). |
| `DAGRON_TASK` | The task's name, which it writes under. |
| `DAGRON_ACTION_CLUSTER` | The names this cluster answers to (default `local`); an action whose `cluster` input names another is refused. |
| `DAGRON_ACTION_POLL_MS` | Between two looks while waiting (default 2000, at least 100). |

**Nothing sets the last two on a compiled task yet.** A compiled task's env
is the step catalogue's (`DAGRON_STEP_WITH`) and the variables the engine
gives every such task at dispatch (`DAGRON_TASK`, `DAGRON_ARTIFACTS_API` and
the rest of `dagron-core`'s `steps::ACTION_TASK_ENGINE_ENV`, all the pod
admits beside its `with:`). Variables an operator sets on the engine, these
two among them, are not forwarded to a task, so they keep their defaults: only `cluster: local` (or no
`cluster` input) runs, and any other cluster is refused by the plan run's
first task, `snapshot`, as `cluster_unknown`. Setting them needs A4, or env in
the step catalogue.
