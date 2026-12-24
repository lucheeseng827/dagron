//! The operations that write to the cluster: `apply` and `rollback`.
//!
//! Every write goes through [`Writes::write`]: its marker is kept in the
//! task's `touched.json` before the write is sent, and its outcome after.
//! Every write to the target carries the resourceVersion it was read at, so
//! the API server refuses it (409) if anything wrote in between; the step
//! then reads again, judges again, and tries again, a few times.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{json, Value};

use crate::artifacts::Artifacts;
use crate::cluster::{class_field, field_manager, still_ours, Cluster, Res};
use crate::ctx::{refuse, write_object, Answer, Ctx, Writes};
use crate::docs::{self, Plan, RollbackDoc, WriteLog, WriteObject, WriteState};
use crate::json::{digest, merge_patch_between, sha256_hex, str_at};
use crate::objects::{self, PodFate, RESTART_ANNOTATION};
use crate::with::{Class, Inputs};
use crate::{ops, precheck};

/// How many times a write refused for a conflict (409), or throttled
/// (429), is tried in all.
const CONFLICT_TRIES: usize = 3;

/// What a write is judged by before it is sent: `Ok` to send it, the
/// refusal otherwise, or `Done` where there is nothing to write.
enum Judge {
    Write,
    Done(String),
    Refuse(anyhow::Error),
}

/// What a write of the target came to.
enum Written {
    /// Written: the object as the API server answered the patch (for the
    /// `scale` subresource, the Scale, whose `spec.replicas` is the
    /// object's).
    Patched(Value),
    /// Nothing to write, and why.
    Nothing(String),
}

/// Write one patch to the target, from what it is now: `judge` decides
/// whether to write, `patch` what. Tried again on a conflict. With
/// `apply_checks` (apply's write, not a rollback's), a scale asks
/// `hpa_absent_or_within` again before each try.
async fn write_target<C, A, J, P>(
    ctx: &Ctx<'_, C, A>,
    writes: &mut Writes,
    inputs: &Inputs,
    scale: bool,
    apply_checks: bool,
    judge: J,
    patch: P,
) -> Result<Written>
where
    C: Cluster,
    A: Artifacts,
    J: Fn(Option<&Value>) -> Judge,
    P: Fn(&Value) -> Value,
{
    let o = &inputs.object;
    let ns = o.namespace.as_deref();
    for _ in 0..CONFLICT_TRIES {
        let live = ctx.read(o).await?;
        match judge(live.as_ref()) {
            Judge::Write => {}
            Judge::Done(why) => return Ok(Written::Nothing(why)),
            Judge::Refuse(e) => return Err(e),
        }
        let Some(live) = live else {
            return Err(refuse(
                "write_refused",
                format!("{o} is not there to write to"),
            ));
        };
        // A scale's HorizontalPodAutoscaler, asked again before each try:
        // one added since the plan moves no field of the target, so its
        // resourceVersion would not refuse the write.
        if scale && apply_checks {
            let hpa = precheck::precondition(ctx, "hpa_absent_or_within", inputs, &live).await?;
            if !hpa.ok {
                return Err(refuse(
                    "precondition_failed",
                    format!(
                        "hpa_absent_or_within: {} as apply found it; nothing was written",
                        hpa.detail
                    ),
                ));
            }
        }
        // The resourceVersion is the write's precondition: without one the
        // write would land over whatever is there.
        let Some(rv) = objects::resource_version(&live) else {
            return Err(refuse(
                "write_refused",
                format!("{o} was read with no resourceVersion, so a write could not be held to it"),
            ));
        };
        let mut body = patch(&live);
        body["metadata"] = json!({ "resourceVersion": rv });
        let res = Res::of(o.kind);
        let send = async {
            if scale {
                ctx.cluster
                    .patch_scale(res, ns.unwrap_or_default(), &o.name, &body, false)
                    .await
            } else {
                ctx.cluster.patch(res, ns, &o.name, &body, false).await
            }
        };
        let call = if scale { "patch_scale" } else { "patch" };
        match writes
            .write(
                ctx,
                call,
                write_object(o, objects::uid(&live)),
                Some(rv),
                body.clone(),
                send,
            )
            .await?
        {
            Answer::Done(made) => return Ok(Written::Patched(made)),
            Answer::Refused(e) if e.is_conflict() => continue,
            // The API server's throttling (API Priority and Fairness): the
            // write was not made (`not_written`), so it is read and judged
            // again, and tried again, within the same few tries.
            Answer::Refused(e) if e.is_too_many_requests() => {
                tokio::time::sleep(ctx.poll).await;
                continue;
            }
            Answer::Refused(e) if e.is_admission_denied() => {
                return Err(refuse(
                    "admission_denied",
                    format!(
                        "{o}: an admission policy denied the write, not RBAC: {}",
                        e.message
                    ),
                ))
            }
            Answer::Refused(e) => return Err(refuse("write_refused", format!("{o}: {e}"))),
        }
    }
    Err(refuse(
        "write_conflict",
        format!(
            "{o} changed under (or the API server throttled) each of {CONFLICT_TRIES} writes; \
             nothing was written"
        ),
    ))
}

/// The patch that makes the class's change, from the object as it is now.
fn change_patch(plan: &Plan, live: &Value) -> Value {
    match plan.class {
        Class::Scale => json!({ "spec": { "replicas": plan.change["replicas"] } }),
        Class::Restart => json!({ "spec": { "template": { "metadata": { "annotations": {
            RESTART_ANNOTATION: plan.change["restartedAt"]
        } } } } }),
        Class::Rollback => json!({ "spec": {
            "template": merge_patch_between(&objects::template(live), &plan.change["template"])
        } }),
        Class::CordonDrain => json!({ "spec": { "unschedulable": true } }),
    }
}

/// The patch that puts the before-snapshot's fields back.
fn restore_patch(plan: &Plan, live: &Value) -> Value {
    let before = &plan.before.fields;
    match plan.class {
        Class::Scale => json!({ "spec": { "replicas": before["replicas"] } }),
        // `null` takes away an annotation the template did not have.
        Class::Restart => json!({ "spec": { "template": { "metadata": { "annotations": {
            RESTART_ANNOTATION: before["restartedAt"]
        } } } } }),
        Class::Rollback => json!({ "spec": {
            "template": merge_patch_between(&objects::template(live), &before["template"])
        } }),
        Class::CordonDrain => json!({ "spec": { "unschedulable": before["unschedulable"] } }),
    }
}

/// `apply`: the change, with the plan's checks made again against the
/// object as the write finds it; write `apply/touched.json`, first with no
/// write in it (so a task that ends before its first write says so).
///
/// It holds the plan it applies to what `drift-check` held it to, itself,
/// on the bytes it reads: their sha256 is the intent's (`with.plan.digest`),
/// and a plan past a limit has the gate's approval of those bytes
/// (`with.approval`) or is refused.
pub async fn apply<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    if ctx.class() == Class::CordonDrain {
        // On its own clock from the first call on.
        return apply_drain(ctx).await;
    }
    // The log first: a refusal of the inputs then leaves the task's word
    // that it wrote nothing, not a missing log.
    let mut writes = Writes::new(ctx.with, "apply");
    writes.start(ctx).await?;
    let inputs = ctx.inputs()?;
    let (bytes, plan) = ctx.plan().await?;
    hold_to_intent(ctx, &bytes, &plan).await?;
    let judge = |live: Option<&Value>| {
        let moved = ctx.drift(&plan.before, live);
        if !moved.is_empty() {
            Judge::Refuse(refuse("plan_drift", moved.join("; ")))
        } else if live.is_none() {
            Judge::Refuse(refuse(
                "plan_drift",
                format!(
                    "{} is not there, and a plan acts on an object that is",
                    inputs.object
                ),
            ))
        } else {
            Judge::Write
        }
    };
    let scale = plan.class == Class::Scale;
    // A scale's `hpa_absent_or_within`, asked again before each write, of
    // the count the plan sets (`ops::held_to_plan`).
    let held = ops::held_to_plan(inputs.clone(), &plan);
    write_target(ctx, &mut writes, &held, scale, true, judge, |live| {
        change_patch(&plan, live)
    })
    .await?;
    writes.finish(ctx, true, None).await?;
    // For the summary alone: the write is made and its log complete, so a
    // read that fails here must not fail the task (and start a rollback).
    let after = ctx.read(&inputs.object).await.ok().flatten();
    Ok(json!({
        "applied": plan.change,
        "generation": after.as_ref().and_then(objects::generation),
    }))
}

/// The plan's bytes are the intent's, and its approval (or its want of
/// one) is as `drift-check` found it.
async fn hold_to_intent<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    bytes: &[u8],
    plan: &Plan,
) -> Result<()> {
    let p = ctx.with.plan.as_ref().ok_or_else(|| {
        refuse(
            "plan_digest_mismatch",
            "apply is given no with.plan, so the plan's bytes cannot be held to the intent's digest",
        )
    })?;
    let sha = sha256_hex(bytes);
    if !sha.eq_ignore_ascii_case(&p.digest) {
        return Err(refuse(
            "plan_digest_mismatch",
            format!(
                "plan/plan.json has sha256 {sha} as apply reads it, and the intent recorded {}",
                p.digest
            ),
        ));
    }
    if let Some((code, reason)) = ops::approval_refusal(ctx, plan, &sha).await? {
        return Err(refuse(code, reason));
    }
    Ok(())
}

async fn apply_drain<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    // Told by the compiled task, from its own clock (`with` refuses a drain
    // told none): the step cannot see the engine's deadline itself. Counted
    // from the process's start, so every call before the drain (the log,
    // the plan, the approval, the first reads) comes out of it, and each is
    // held to it as the drain's own are.
    let secs = ctx
        .with
        .timeout_secs
        .context("a drain's apply needs with.timeout_secs")?;
    let deadline = ctx
        .started
        .checked_add(Duration::from_secs(secs))
        .context("with.timeout_secs is past any clock")?;
    let clock = DrainClock::new(deadline, Duration::from_secs(secs));
    let mut log = Writes::new(ctx.with, "apply");
    let writes = &mut log;
    match clock.bounded(writes.start(ctx)).await {
        Some(r) => r?,
        None => {
            return Err(refuse(
                "drain_timeout",
                "the drain's time ran out before its write log was kept; nothing was written \
                 to the cluster",
            ))
        }
    }
    // After the log: a refusal here leaves its word that nothing was written.
    let inputs = &ctx.inputs()?;
    let node = inputs.object.name.clone();
    let Some(read) = clock.bounded(ctx.plan()).await else {
        return drain_timeout(ctx, writes, &clock, 0, &[], Some("reading the plan")).await;
    };
    let (bytes, plan) = read?;
    let plan = &plan;
    let Some(held) = clock.bounded(hold_to_intent(ctx, &bytes, plan)).await else {
        return drain_timeout(ctx, writes, &clock, 0, &[], Some("reading the approval")).await;
    };
    held?;
    let planned = plan
        .blast_radius
        .computed
        .get("pods_to_evict")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    // Never more pods than the limit allows, or, where the plan passed the
    // limit (and a human approved it), than the plan counted.
    let cap = match plan.blast_radius.declared.limits.max_pods.map(u64::from) {
        Some(m) if planned <= m => m,
        _ => planned,
    };
    // The pods the plan named, which the approval covers: a drain evicts
    // these and no other. A pod on the node that the plan did not name
    // (landed before the cordon, or missed) is not evicted; it is listed
    // (`unplanned_pods`), and verify's `no_evictable_pods` judges the node.
    // Each by its key, with the uid the plan saw (`{key, uid, owner}`).
    let planned_uids: BTreeMap<String, Option<String>> = plan
        .change
        .get("evict")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|e| {
                    let key = e.get("key").and_then(Value::as_str)?;
                    Some((key.to_string(), str_at(e, "/uid").map(str::to_string)))
                })
                .collect()
        })
        .unwrap_or_default();
    // The approval covers exactly the pods it named, by uid: a pod under a
    // planned key with another uid (made again since the plan) is not the
    // pod approved, so it is not evicted either. (A plan entry with no uid
    // names its key alone.)
    let in_plan = |p: &Value| match planned_uids.get(&objects::key(p)) {
        Some(Some(u)) => objects::uid(p).as_deref() == Some(u.as_str()),
        Some(None) => true,
        None => false,
    };
    let is_made_again = |p: &Value| {
        planned_uids
            .get(&objects::key(p))
            .is_some_and(|u| u.is_some() && *u != objects::uid(p))
    };
    // A planned key whose pod has another uid now: made again since the
    // plan. Listed (`made_again_pods`) and not evicted; verify's
    // `no_evictable_pods` judges the node.
    let made_again = |pods: &[(Value, PodFate)]| -> Vec<String> {
        pods.iter()
            .filter(|(p, f)| (*f == PodFate::Evict || f.refused()) && is_made_again(p))
            .map(|(p, _)| objects::key(p))
            .collect()
    };
    let unplanned = |pods: &[(Value, PodFate)]| -> Vec<String> {
        pods.iter()
            .filter(|(p, f)| {
                (*f == PodFate::Evict || f.refused()) && !in_plan(p) && !is_made_again(p)
            })
            .map(|(p, _)| objects::key(p))
            .collect()
    };
    let fates = |pods: &[(Value, PodFate)]| -> Result<Vec<Value>> {
        let pods: Vec<(Value, PodFate)> =
            pods.iter().filter(|(p, _)| in_plan(p)).cloned().collect();
        let refused: Vec<String> = pods
            .iter()
            .filter(|(_, f)| f.refused())
            .map(|(p, f)| format!("{} ({})", objects::key(p), f.as_str()))
            .collect();
        if !refused.is_empty() {
            return Err(refuse(
                "unevictable_pods",
                format!("a drain would lose: {}", refused.join(", ")),
            ));
        }
        let evict: Vec<Value> = pods
            .iter()
            .filter(|(_, f)| *f == PodFate::Evict)
            .map(|(p, _)| p.clone())
            .collect();
        if evict.len() as u64 > cap {
            return Err(refuse(
                "max_pods_exceeded",
                format!(
                    "{} pods are on the node to evict, and the plan allows {cap}",
                    evict.len()
                ),
            ));
        }
        Ok(evict)
    };
    // Refused before anything is written.
    let Some(first) = clock
        .bounded(precheck::node_pods(ctx, &node, inputs.allow_local_storage))
        .await
    else {
        return drain_timeout(ctx, writes, &clock, 0, &[], Some("listing the node's pods")).await;
    };
    fates(&first?)?;
    // The pool as apply finds it, not as the plan did: another drain may
    // have cordoned the other nodes since. A dagron runs one compiled drain
    // at a time across every action workflow (the engine's run cap counts
    // by workflow name, `action-apply` for all, and the drain's key, its
    // class); a drain from elsewhere (another dagron, a person) is caught
    // only by this re-check.
    let Some(node_now) = clock.bounded(ctx.read(&inputs.object)).await else {
        return drain_timeout(ctx, writes, &clock, 0, &[], Some("reading the node")).await;
    };
    if let Some(live) = node_now? {
        let Some(pool) = clock
            .bounded(precheck::precondition(
                ctx,
                "not_last_ready_node",
                inputs,
                &live,
            ))
            .await
        else {
            return drain_timeout(ctx, writes, &clock, 0, &[], Some("listing the nodes")).await;
        };
        let pool = pool?;
        if !pool.ok {
            return Err(refuse(
                "precondition_failed",
                format!(
                    "not_last_ready_node: {} as apply found the pool",
                    pool.detail
                ),
            ));
        }
    }

    // Cordon, unless the node was cordoned when planned.
    let judge = |live: Option<&Value>| {
        let moved = ctx.drift(&plan.before, live);
        if !moved.is_empty() {
            Judge::Refuse(refuse("plan_drift", moved.join("; ")))
        } else if live.is_some_and(|n| !objects::node_schedulable(n)) {
            Judge::Done("the node was cordoned when planned".to_string())
        } else {
            Judge::Write
        }
    };
    let cordon = clock
        .bounded(write_target(
            ctx,
            writes,
            inputs,
            false,
            true,
            judge,
            |live| change_patch(plan, live),
        ))
        .await;
    match cordon {
        Some(r) => {
            // The node as the cordon left it: one still schedulable (a
            // mutating webhook or a controller took the cordon back in the
            // same write) would take new pods while it is drained, so the
            // drain stops before it lists or evicts. A node cordoned when
            // planned is not written, and goes on.
            if let Written::Patched(made) = r? {
                if objects::node_schedulable(&made) {
                    let e = refuse(
                        "cordon_not_held",
                        format!(
                            "the cordon of {node} was written, and the node it left is still \
                             schedulable (spec.unschedulable not true): nothing evicted"
                        ),
                    );
                    end_log(ctx, writes, &clock, false, format!("{e:#}")).await?;
                    return Err(e);
                }
            }
        }
        None => {
            writes.mark_last_uncertain("the cordon did not answer in time");
            return drain_timeout(ctx, writes, &clock, 0, &[], Some("the cordon")).await;
        }
    }

    // The pods again, now that no new one lands on the node.
    let mut not_planned = Vec::new();
    let Some(listed) = clock
        .bounded(precheck::node_pods(ctx, &node, inputs.allow_local_storage))
        .await
    else {
        return drain_timeout(ctx, writes, &clock, 0, &[], Some("listing the node's pods")).await;
    };
    let mut remade: Vec<String> = Vec::new();
    // Pods the drain leaves where it never evicts (`kube-system`).
    let excluded_in = |pods: &[(Value, PodFate)]| -> Vec<String> {
        pods.iter()
            .filter(|(_, f)| *f == PodFate::SkipExcludedNamespace)
            .map(|(p, _)| objects::key(p))
            .collect()
    };
    let mut excluded: Vec<String> = Vec::new();
    let evict = match listed.and_then(|p| {
        not_planned = unplanned(&p);
        remade = made_again(&p);
        excluded = excluded_in(&p);
        fates(&p)
    }) {
        Ok(e) => e,
        Err(e) => {
            end_log(
                ctx,
                writes,
                &clock,
                false,
                format!("cordoned, nothing evicted: {e:#}"),
            )
            .await?;
            return Err(e);
        }
    };
    // Every pod the drain set out to evict, in order: the approved ones
    // alone. A pod made again under one's name is listed, not evicted.
    let mut targets: Vec<Value> = evict.clone();
    let mut queue: VecDeque<Value> = evict.into_iter().collect();
    let mut gone = 0usize;
    // Planned pods found, read again, to be none a drain evicts (ended,
    // being deleted, a DaemonSet's or a mirror): left, not waited on.
    let mut skipped: Vec<String> = Vec::new();
    while let Some(pod) = queue.pop_front() {
        let total = targets.len();
        if clock.out() {
            return drain_timeout(ctx, writes, &clock, total, &targets, None).await;
        }
        let ns = objects::namespace(&pod).unwrap_or_default();
        let name = objects::name(&pod);
        let uid = objects::uid(&pod);
        let hung = format!("the eviction of {ns}/{name}");
        let (nsr, namer, uidr) = (&ns, &name, &uid);
        // Each try is held to the pod as read just before it: its uid and its
        // resourceVersion as preconditions, so an owner reference or a volume
        // changed since the judgement refuses the eviction (409) instead of
        // being evicted unjudged.
        let send = move |rv: Option<String>| async move {
            ctx.cluster
                .evict(nsr, namer, uidr.as_deref(), rv.as_deref(), false)
                .await
        };
        // An entry for this pod is open once its first try is sent; a 404 or
        // 409 leaves it pending (uncertain) until a read settles it.
        let mut opened = false;
        let mut pending = false;
        let mut conflicts = 0u32;
        // The 429s in a row this pod's tries were answered: each doubles the
        // pause before the next ([`throttle_wait`]).
        let mut throttled = 0u32;
        loop {
            // Read the pod again, just before the call (by list: the Role
            // lists pods and gets none).
            let Some(read) = clock
                .bounded(ctx.list(Res::Pod, Some(&ns), Some(&format!("metadata.name={name}"))))
                .await
            else {
                return drain_timeout(
                    ctx,
                    writes,
                    &clock,
                    total,
                    &targets,
                    Some(format!("reading {ns}/{name}").as_str()),
                )
                .await;
            };
            let now = match read {
                Ok(pods) => pods.into_iter().next(),
                Err(e) => {
                    // A pending refusal stays uncertain; the log ends before
                    // the error goes up.
                    let evicted = evicted_in(writes);
                    end_log(
                        ctx,
                        writes,
                        &clock,
                        false,
                        format!("evicted {evicted} of {total}; {ns}/{name} could not be read"),
                    )
                    .await?;
                    return Err(e.context(format!("reading {ns}/{name} before its eviction")));
                }
            };
            let same = now.as_ref().filter(|p| objects::uid(p) == uid);
            // The last try was refused (404 or 409), and the pod is now read:
            // that try did not evict it, and the server may have taken a
            // disruption from its budget first. Settled so, on its own entry,
            // which the next try does not reuse: a later answer (a 429) does
            // not erase it.
            if pending {
                let why = if same.is_some() {
                    "read again: the pod is still there, not evicted by this try"
                } else {
                    "read again: the pod is gone or made again"
                };
                let settled = clock
                    .bounded(writes.settle_last(ctx, WriteState::BudgetMaybeDebited, why))
                    .await;
                match settled {
                    Some(r) => r?,
                    None => {
                        return drain_timeout(
                            ctx,
                            writes,
                            &clock,
                            total,
                            &targets,
                            Some("keeping the log"),
                        )
                        .await
                    }
                }
            }
            let Some(live) = same else {
                // Gone, or made again under its name: the pod judged is not
                // there to evict.
                gone += 1;
                // By its uid, where it has one (a pod read without one
                // would match every other such pod).
                if uid.is_some() {
                    targets.retain(|t| objects::uid(t) != uid);
                }
                // One made again under its name, on the node, is not the pod
                // approved: listed, not evicted (verify judges the node).
                if let Some(again) = now.filter(|p| {
                    objects::uid(p) != uid && str_at(p, "/spec/nodeName") == Some(node.as_str())
                }) {
                    let fate = objects::pod_fate(&again, inputs.allow_local_storage);
                    let key = objects::key(&again);
                    if (fate == PodFate::Evict || fate.refused()) && !remade.contains(&key) {
                        remade.push(key);
                    }
                }
                break;
            };
            // The pod judged, as it is now: judged again.
            let fate = objects::pod_fate(live, inputs.allow_local_storage);
            if fate.refused() {
                let e = refuse(
                    "unevictable_pods",
                    format!(
                        "{ns}/{name} is no longer one a drain may evict ({}): its owner or \
                         volumes changed since it was judged",
                        fate.as_str()
                    ),
                );
                let evicted = evicted_in(writes);
                end_log(
                    ctx,
                    writes,
                    &clock,
                    false,
                    format!("evicted {evicted} of {total}: {e:#}"),
                )
                .await?;
                return Err(e);
            }
            if fate != PodFate::Evict {
                // Ended, being deleted, or a DaemonSet's or a mirror now:
                // nothing to evict, and nothing for the last look to wait
                // on. Said apart from the pods evicted.
                skipped.push(format!("{ns}/{name} ({})", fate.as_str()));
                if uid.is_some() {
                    targets.retain(|t| objects::uid(t) != uid);
                }
                break;
            }
            // Read just now, and judged: what this try is held to. The uid
            // precondition holds on every path of the server's eviction; the
            // resourceVersion one does not on all of them. Kubernetes 1.31
            // (`pkg/registry/core/pod/storage/eviction.go`, `Create`): for an
            // unready pod whose budget lets it go (`AlwaysAllow`, or
            // `IfHealthyBudget` with the budget's healthy count met), the
            // server sets the precondition to the resourceVersion of its own
            // read, over the one sent. For such a pod, what guards the
            // judgement is this read, made just before the call, and the
            // server's read a moment later.
            let rv = objects::resource_version(live);
            // The log keeps the resourceVersion each try is held to.
            let call = if opened {
                // The same entry, tried again: one put, its marker.
                clock
                    .bounded(writes.retry_last(ctx, rv.clone(), send(rv)))
                    .await
            } else {
                let object = WriteObject {
                    kind: "Pod".to_string(),
                    namespace: Some(ns.clone()),
                    name: name.clone(),
                    uid: uid.clone(),
                };
                clock
                    .bounded(writes.write_held(
                        ctx,
                        "evict",
                        object,
                        rv.clone(),
                        Value::Null,
                        send(rv),
                    ))
                    .await
            };
            let Some(answer) = call else {
                // Sent, or about to be, and no answer in time: not known.
                writes.mark_last_uncertain("the eviction did not answer in time");
                return drain_timeout(ctx, writes, &clock, total, &targets, Some(hung.as_str()))
                    .await;
            };
            opened = true;
            pending = false;
            // An answer that does not say whether the pod was evicted (a
            // 408, a 5xx, a lost connection: its entry is kept uncertain),
            // or a log that could not be kept: the log is ended, partial,
            // saying so, before the error goes up.
            let answer = match answer {
                Ok(a) => a,
                Err(e) => {
                    let evicted = evicted_in(writes);
                    end_log(
                        ctx,
                        writes,
                        &clock,
                        false,
                        format!("evicted {evicted} of {total}; {ns}/{name}: uncertain ({e:#})"),
                    )
                    .await?;
                    return Err(e);
                }
            };
            match answer {
                Answer::Done(()) => break,
                Answer::Refused(e) if e.is_not_found() || e.is_conflict() => {
                    // Gone, made again, or changed since this try's read:
                    // read again and judge, and the next try is an entry of
                    // its own. A pod still there and changed under each of a
                    // few tries ends the drain, partial, with no further
                    // request.
                    pending = true;
                    opened = false;
                    throttled = 0;
                    {
                        conflicts += 1;
                        if conflicts >= EVICT_CONFLICT_TRIES {
                            writes.mark_last_uncertain(&format!(
                                "the pod changed under each of {EVICT_CONFLICT_TRIES} tries: {e}"
                            ));
                            let evicted = evicted_in(writes);
                            end_log(
                                ctx,
                                writes,
                                &clock,
                                false,
                                format!("evicted {evicted} of {total}; refused at {ns}/{name}"),
                            )
                            .await?;
                            return Err(refuse(
                                "eviction_refused",
                                format!(
                                    "{ns}/{name}: {e}, and the pod changed under each of \
                                     {EVICT_CONFLICT_TRIES} tries; evicted {evicted} of {total}"
                                ),
                            ));
                        }
                    }
                }
                Answer::Refused(e) if e.is_too_many_requests() => {
                    if clock.out() {
                        return drain_timeout(ctx, writes, &clock, total, &targets, None).await;
                    }
                    // A budget that holds the pod (or an API server that
                    // throttles) is asked less often the longer it says no:
                    // the pause doubles with each 429 in a row, up to
                    // [`THROTTLE_CAP`], and never past the drain's time.
                    clock.sleep(throttle_wait(ctx.poll, throttled)).await;
                    throttled = throttled.saturating_add(1);
                    if clock.out() {
                        return drain_timeout(ctx, writes, &clock, total, &targets, None).await;
                    }
                }
                Answer::Refused(e) => {
                    let evicted = evicted_in(writes);
                    end_log(
                        ctx,
                        writes,
                        &clock,
                        false,
                        format!("evicted {evicted} of {total}; refused at {ns}/{name}"),
                    )
                    .await?;
                    let code = if e.is_admission_denied() {
                        "admission_denied"
                    } else {
                        "eviction_refused"
                    };
                    return Err(refuse(
                        code,
                        format!("{ns}/{name}: {e}; evicted {evicted} of {total}"),
                    ));
                }
            }
            if clock.out() {
                return drain_timeout(ctx, writes, &clock, total, &targets, None).await;
            }
        }
    }
    // Until the evicted pods are gone from the node.
    let total = targets.len();
    let uids: Vec<Option<String>> = targets.iter().map(objects::uid).collect();
    let terminating: Vec<String>;
    loop {
        let Some(pods) = clock.bounded(precheck::node_pods(ctx, &node, true)).await else {
            return drain_timeout(
                ctx,
                writes,
                &clock,
                total,
                &targets,
                Some("listing the node's pods"),
            )
            .await;
        };
        let pods = pods?;
        // A pod evicted and terminating (its deletionTimestamp set) is gone
        // for the drain: its grace period is its own, and it is said.
        let ours = |p: &&(Value, PodFate)| uids.contains(&objects::uid(&p.0));
        let left = pods
            .iter()
            .filter(ours)
            .filter(|(p, _)| !objects::terminating(p))
            .count();
        if left == 0 {
            terminating = pods
                .iter()
                .filter(ours)
                .map(|(p, _)| objects::key(p))
                .collect();
            // The last look: a pod first seen here that the plan did not
            // name is reported as well (judged by the same fates), and not
            // evicted.
            let judged: Vec<(Value, PodFate)> = pods
                .iter()
                .map(|(p, _)| (p.clone(), objects::pod_fate(p, inputs.allow_local_storage)))
                .collect();
            for key in unplanned(&judged) {
                if !not_planned.contains(&key) {
                    not_planned.push(key);
                }
            }
            for key in made_again(&judged) {
                if !remade.contains(&key) {
                    remade.push(key);
                }
            }
            for key in excluded_in(&judged) {
                if !excluded.contains(&key) {
                    excluded.push(key);
                }
            }
            break;
        }
        if clock.out() {
            return drain_timeout(ctx, writes, &clock, total, &targets, None).await;
        }
        clock.sleep(ctx.poll).await;
    }
    // Complete: every pod the plan named is evicted or gone. Pods it did
    // not name are said, not evicted.
    let mut notes = Vec::new();
    if !terminating.is_empty() {
        notes.push(format!(
            "evicted and still terminating (their grace period): {}",
            terminating.join(", ")
        ));
    }
    if !not_planned.is_empty() {
        notes.push(format!(
            "not in the approved plan, so not evicted: {}",
            not_planned.join(", ")
        ));
    }
    if !remade.is_empty() {
        notes.push(format!(
            "made again under a planned name since the plan (a pod the approval did not \
             name), so not evicted: {}",
            remade.join(", ")
        ));
    }
    if !skipped.is_empty() {
        notes.push(format!(
            "planned, and read again none a drain evicts, so left: {}",
            skipped.join(", ")
        ));
    }
    let note = notes.join("; ");
    end_log(ctx, writes, &clock, true, note).await?;
    Ok(json!({
        "cordoned": node,
        "evicted": evicted_in(writes),
        "gone_before_eviction": gone,
        "skipped_pods": skipped,
        "skipped": { "excluded_namespace": excluded },
        "unplanned_pods": not_planned,
        "made_again_pods": remade,
        "terminating_pods": terminating,
    }))
}

/// How many tries of one pod's eviction a 404 or 409 may answer: the third
/// such answer ends the drain, partial, with no fourth request.
pub(crate) const EVICT_CONFLICT_TRIES: u32 = 3;

/// End a drain's log, held to what is left of its time (at least the share
/// kept for it): a put that does not answer in time is a failure of the
/// log, and the entries the store already holds stand as they are.
async fn end_log<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    writes: &mut Writes,
    clock: &DrainClock,
    complete: bool,
    note: String,
) -> Result<()> {
    let note = (!note.is_empty()).then_some(note);
    tokio::time::timeout(
        clock.left().max(clock.reserve_share()),
        writes.finish(ctx, complete, note),
    )
    .await
    .map_err(|_| {
        refuse(
            "write_log_failed",
            "the drain's log could not be ended in time",
        )
    })?
}

/// The evictions the log holds as made (`completed`): the count every note
/// says, as a call cut off after its answer but before its own count would
/// leave one out.
fn evicted_in(writes: &Writes) -> usize {
    writes
        .log
        .writes
        .iter()
        .filter(|e| e.call == "evict" && e.state == WriteState::Completed)
        .count()
}

/// A drain out of time: what it did is in the log, which says it is
/// partial, and the task fails, so the rollback uncordons the node.
///
/// `hung` names a call that did not answer within its share of the time.
/// The last look at the node and the log's end are each held to the
/// reserve the drain kept for them.
#[allow(clippy::too_many_arguments)]
async fn drain_timeout<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    writes: &mut Writes,
    clock: &DrainClock,
    total: usize,
    evict: &[Value],
    hung: Option<&str>,
) -> Result<Value> {
    let evicted = evicted_in(writes);
    let node = ctx.with.inputs()?.object.name;
    let still =
        match tokio::time::timeout(clock.reserve_share(), precheck::node_pods(ctx, &node, true))
            .await
        {
            Ok(Ok(pods)) => evict
                .iter()
                .filter(|e| pods.iter().any(|(p, _)| objects::uid(p) == objects::uid(e)))
                .map(objects::key)
                .collect::<Vec<String>>()
                .join(", "),
            Ok(Err(e)) => format!("not known ({e:#})"),
            Err(_) => "not known (the node's pods did not answer in time)".to_string(),
        };
    let hung = hung
        .map(|h| format!("; {h} did not answer in time"))
        .unwrap_or_default();
    let note =
        format!("drain_timeout: evicted {evicted} of {total}; still on the node: {still}{hung}");
    tokio::time::timeout(
        clock.reserve_share(),
        writes.finish(ctx, false, Some(note.clone())),
    )
    .await
    .map_err(|_| {
        refuse(
            "write_log_failed",
            "the drain's log could not be ended in time",
        )
    })??;
    Err(refuse(
        "drain_timeout",
        note.trim_start_matches("drain_timeout: "),
    ))
}

/// The most any one call of a drain waits for its answer.
const CALL_CAP: Duration = Duration::from_secs(20);
/// The most a drain keeps back, of its time, to end partial: a last look at
/// the node and the log's end.
const END_RESERVE: Duration = Duration::from_secs(15);

/// The longest pause between two tries of one pod's eviction that were
/// each answered 429 (unless `poll` is longer).
const THROTTLE_CAP: Duration = Duration::from_secs(30);

/// The pause before the next try of a pod's eviction after `throttled` 429s
/// in a row (the first answered with 0): `poll`, doubled for each before it,
/// at most [`THROTTLE_CAP`] (or `poll`, where that is longer).
pub(crate) fn throttle_wait(poll: Duration, throttled: u32) -> Duration {
    poll.saturating_mul(1u32 << throttled.min(20))
        .min(THROTTLE_CAP.max(poll))
}

/// A drain's time: each call is given what is left less the reserve, and
/// at most [`CALL_CAP`], so one that hangs (an API server, the artifact
/// store) cannot take the time the drain needs to end partial and say so.
struct DrainClock {
    deadline: Instant,
    reserve: Duration,
}

impl DrainClock {
    fn new(deadline: Instant, total: Duration) -> DrainClock {
        DrainClock {
            deadline,
            reserve: (total / 4).min(END_RESERVE),
        }
    }

    /// What the next call may take; `None` once only the reserve is left.
    fn budget(&self) -> Option<Duration> {
        let left = self
            .deadline
            .saturating_duration_since(Instant::now())
            .saturating_sub(self.reserve)
            .min(CALL_CAP);
        (!left.is_zero()).then_some(left)
    }

    fn out(&self) -> bool {
        self.budget().is_none()
    }

    /// What is left of the drain's time, reserve and all.
    fn left(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// A pause between two looks: `poll`, or until the reserve begins,
    /// whichever comes first.
    async fn sleep(&self, poll: Duration) {
        let to_reserve = self.left().saturating_sub(self.reserve);
        tokio::time::sleep(poll.min(to_reserve)).await;
    }

    /// Each of the two calls that end a drain partial: half the reserve.
    fn reserve_share(&self) -> Duration {
        (self.reserve / 2).max(Duration::from_millis(50))
    }

    /// `call`, given its share of the time: `None` where it did not answer
    /// within it (or no time was left to give).
    async fn bounded<F: std::future::Future>(&self, call: F) -> Option<F::Output> {
        let budget = self.budget()?;
        tokio::time::timeout(budget, call).await.ok()
    }
}

/// Put back the before-snapshot's fields, where the target is as apply left
/// it (`plan.after_digest`, its field still this intent's alone): what a
/// rollback and a recovery both do. `maybe_written` `false` is apply's own
/// word that it sent nothing that changed anything: then nothing is
/// written, whatever the target is now. A target gone, replaced, changed
/// since (neither the plan's before nor its after), or a write the API
/// server made into something else, is refused (`rollback_refused`).
async fn restore_target<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    writes: &mut Writes,
    inputs: &Inputs,
    plan: &Plan,
    maybe_written: bool,
) -> Result<Written> {
    let before = plan.before.field_digest.clone();
    let after = plan.after_digest.clone();
    let uid = plan.before.uid.clone();
    let manager = field_manager(&ctx.with.intent);
    let (field, subtree) = class_field(plan.class);
    let judge = |live: Option<&Value>| {
        if !maybe_written {
            // Apply's own log says it sent nothing that changed anything:
            // whatever the target is now, someone else made it so, and it
            // is not this rollback's to undo.
            let now = live.map(|l| digest(&objects::class_fields(plan.class, l)));
            return Judge::Done(if now.as_deref() == Some(before.as_str()) {
                "apply wrote nothing, and the target is as planned".to_string()
            } else {
                format!(
                    "apply wrote nothing; {} is not as planned, and was changed by another \
                     writer, so it is left as it is",
                    inputs.object
                )
            });
        }
        let Some(live) = live else {
            return Judge::Refuse(refuse(
                "rollback_refused",
                format!("{} is gone", inputs.object),
            ));
        };
        if objects::uid(live) != uid {
            return Judge::Refuse(refuse(
                "rollback_refused",
                format!("{} was replaced since the plan", inputs.object),
            ));
        }
        let now = digest(&objects::class_fields(plan.class, live));
        if now == before {
            Judge::Done("already_as_before".to_string())
        } else if now == after && !still_ours(live, &manager, field, subtree) {
            // As apply left it, but no longer by this intent alone: one who
            // changed the field since and set it back (a `kubectl scale` to
            // the same count, a cordon after an uncordon) owns it, or shares
            // it, now, and the value is theirs.
            Judge::Refuse(refuse(
                "rollback_refused",
                format!(
                    "not_ours: {} has the plan's change, and its {} is no longer this \
                     intent's ({manager}) alone by its managedFields: another wrote it \
                     since, and it is not overwritten",
                    inputs.object,
                    field.join(".")
                ),
            ))
        } else if now == after {
            Judge::Write
        } else {
            Judge::Refuse(refuse(
                "rollback_refused",
                format!(
                    "{} changed since apply ({} is neither the plan's before nor its after): it is not overwritten",
                    inputs.object,
                    objects::class_fields(plan.class, live)
                ),
            ))
        }
    };
    let scale = plan.class == Class::Scale;
    write_target(ctx, writes, inputs, scale, false, judge, |live| {
        restore_patch(plan, live)
    })
    .await
    .and_then(|w| match w {
        // Restored only where the object the API server answered has the
        // before-snapshot's fields: a webhook or a default can make the
        // restore something else, which is not overwritten again.
        Written::Patched(made) => {
            let fields = objects::class_fields(plan.class, &made);
            if digest(&fields) == before {
                Ok(Written::Patched(made))
            } else {
                Err(refuse(
                    "rollback_refused",
                    format!(
                        "{} was written, and the API server made it {fields}, not the \
                         before-snapshot's fields",
                        inputs.object
                    ),
                ))
            }
        }
        nothing => Ok(nothing),
    })
}

/// `rollback`: put back what the before-snapshot recorded, where the target
/// is as apply left it; refuse, and say the target is to be quarantined,
/// where anything else changed it since. Write `rollback/rollback.json`.
///
/// It judges by the cluster, not by `apply/touched.json`: a write can
/// commit and its record be lost. The log only says what is reported. The
/// one exception is a log that says, conclusively, that apply sent nothing
/// that changed anything (no entry, or only `not_written` ones): then
/// nothing is restored, whatever the target is now, since whoever changed
/// it was not this action (`nothing_applied`).
pub async fn rollback<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    // The log first, as apply's: a refusal of the inputs then leaves the
    // task's word that it wrote nothing, not a missing log.
    let mut writes = Writes::new(ctx.with, "rollback");
    writes.start(ctx).await?;
    let inputs = ctx.inputs()?;
    // A log that cannot be read (a 5xx, or bytes that are not a log) is not
    // known: apply may have written, and the cluster says what is so.
    let (applied, apply_log_error): (Option<WriteLog>, Option<String>) =
        match ctx.read_doc("apply", docs::TOUCHED).await {
            Ok(doc) => (doc.map(|(_, l)| l), None),
            Err(e) => (None, Some(format!("{e:#}"))),
        };
    let maybe_written = applied.as_ref().is_none_or(|l| l.maybe_written());
    let (_, plan) = ctx.plan().await?;
    let result = restore_target(ctx, &mut writes, &inputs, &plan, maybe_written).await;
    let evictions = |state: fn(docs::WriteState) -> bool| {
        applied.as_ref().map_or(0, |l| {
            l.writes
                .iter()
                .filter(|w| w.call == "evict" && state(w.state))
                .count()
        })
    };
    let evicted = evictions(|s| s == docs::WriteState::Completed);
    let unsure =
        evictions(|s| matches!(s, docs::WriteState::Attempted | docs::WriteState::Uncertain));
    let mut note = String::new();
    if evicted > 0 {
        note.push_str(&format!(
            "; {evicted} pod(s) were evicted, and uncordoning does not bring them back"
        ));
    }
    if unsure > 0 {
        note.push_str(&format!(
            "; {unsure} eviction(s) are not known to have been made or not"
        ));
    }
    if let Some(e) = &apply_log_error {
        note.push_str(&format!(
            "; apply/{} could not be read ({e}), so apply was taken to have maybe written, and the target judged by the cluster",
            docs::TOUCHED
        ));
    }
    let (outcome, quarantine, reason) = match &result {
        Ok(Written::Patched(_)) => (
            "restored",
            false,
            format!("the before-snapshot's fields are back{note}"),
        ),
        Ok(Written::Nothing(why)) if !maybe_written => ("nothing_applied", false, why.clone()),
        Ok(Written::Nothing(_)) => (
            "already_as_before",
            false,
            format!("the target is as the plan found it{note}"),
        ),
        Err(e) => ("refused", true, format!("{e:#}{note}")),
    };
    writes.finish(ctx, result.is_ok(), None).await?;
    let doc = RollbackDoc {
        schema: docs::ROLLBACK_SCHEMA.to_string(),
        outcome: outcome.to_string(),
        quarantine,
        reason: reason.clone(),
        apply_log_error,
    };
    ctx.write_doc(docs::ROLLBACK, &doc).await?;
    match result {
        Ok(_) => Ok(json!({ "outcome": outcome })),
        Err(e) => Err(anyhow::anyhow!("{e:#}; the target is to be quarantined")),
    }
}

/// What one write log of the apply run said, as a recovery reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogSays {
    /// Not there: its task may not have run, or the log is lost.
    Missing,
    /// There, and not read (a 5xx), or not a write log.
    Unreadable,
    /// The task's own word that it wrote nothing that changed anything.
    Nothing,
    /// Writes, each with its outcome known.
    Written,
    /// A write whose outcome is not known.
    Uncertain,
}

impl LogSays {
    fn as_str(self) -> &'static str {
        match self {
            LogSays::Missing => "missing",
            LogSays::Unreadable => "unreadable",
            LogSays::Nothing => "nothing",
            LogSays::Written => "written",
            LogSays::Uncertain => "uncertain",
        }
    }
}

/// The apply run's `task/touched.json`, read through the cross-run route.
async fn apply_run_log<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    run: &str,
    task: &str,
) -> (LogSays, Option<WriteLog>) {
    match ctx.artifacts.get_from_run(run, task, docs::TOUCHED).await {
        Ok(None) => (LogSays::Missing, None),
        Err(_) => (LogSays::Unreadable, None),
        Ok(Some(bytes)) => match serde_json::from_slice::<WriteLog>(&bytes) {
            Err(_) => (LogSays::Unreadable, None),
            Ok(l) if !l.maybe_written() => (LogSays::Nothing, Some(l)),
            Ok(l) if l.uncertain() => (LogSays::Uncertain, Some(l)),
            Ok(l) => (LogSays::Written, Some(l)),
        },
    }
}

/// How many times `recover` reads its target before it takes it as not
/// known, `ctx.poll` apart (a few seconds, well within the task's time).
pub(crate) const RECOVER_READ_TRIES: u32 = 3;

/// The target, read up to [`RECOVER_READ_TRIES`] times where a read fails.
async fn read_target<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    o: &crate::with::ObjectRef,
) -> Result<Option<Value>> {
    let mut tries = 0;
    loop {
        tries += 1;
        match ctx.read(o).await {
            Ok(live) => return Ok(live),
            Err(e) if tries < RECOVER_READ_TRIES => {
                eprintln!("{e:#}: reading it again");
                tokio::time::sleep(ctx.poll).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// For a scale, why its before's count may not be restored: outside the
/// min..max of a HorizontalPodAutoscaler that scales the target (as
/// `hpa_absent_or_within` asks of any scale), `None` where it may (no
/// autoscaler, one that allows it, another class).
async fn restore_outside_hpa<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    inputs: &Inputs,
    plan: &Plan,
    live: Option<&Value>,
) -> Result<Option<String>> {
    let (Class::Scale, Some(live)) = (plan.class, live) else {
        return Ok(None);
    };
    let restored = Inputs {
        replicas: plan.before.fields["replicas"].as_i64(),
        ..inputs.clone()
    };
    let hpa = precheck::precondition(ctx, "hpa_absent_or_within", &restored, live).await?;
    Ok((!hpa.ok).then_some(hpa.detail))
}

/// `recover`: after an apply run that ended without saying what it did
/// (cancelled, past its deadline, its record missing or uncertain), find
/// what the target is, from the apply run's write logs and the cluster,
/// and leave it as the plan's before, or as its after with the checks
/// passing, or say it cannot: `recover/verdict.json` ([`docs::RecoverDoc`]).
///
/// - The apply log's own word that nothing was written (no entry, or only
///   `not_written` ones), no rollback log that says otherwise, and the
///   target at the plan's `before`: nothing written, `rolled_back`.
/// - Otherwise it judges by the cluster. At `before`: not changed, or
///   changed back, `rolled_back`. At
///   `after`: the checks run (`checks`, for `timeout_secs`); passing,
///   `succeeded`; failing, the before-snapshot is restored with its
///   resourceVersion precondition, as a rollback restores it (with
///   `rollback: restore_snapshot` alone), `rolled_back` once the API
///   server's answer has the before's fields, `rollback_failed` where it
///   could not be. At neither, gone, or replaced: `uncertain`, never
///   overwritten (another writer's change is not this recovery's to undo).
/// - `rollback_failed` and `uncertain` say the target is to be quarantined,
///   and fail the task. A `rolled_back` drain says so too where it evicted a
///   pod, or its evictions are not known: on every branch, the node found as
///   before or restored to it, as a restore proves the node's field, not
///   which pods were disrupted, and an uncordon brings none back.
///
/// Its own writes are logged in `recover/touched.json`, as apply's are.
pub async fn recover<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let mut writes = Writes::new(ctx.with, "recover");
    writes.start(ctx).await?;
    let inputs = ctx.inputs()?;
    let (bytes, plan) = ctx.plan().await?;
    // Judged, and restored, as the plan acts (`ops::held_to_plan`).
    let inputs = ops::held_to_plan(inputs, &plan);
    let p = ctx
        .with
        .plan
        .clone()
        .context("op 'recover' needs with.plan")?;
    let sha = sha256_hex(&bytes);
    if !sha.eq_ignore_ascii_case(&p.digest) {
        return Err(refuse(
            "plan_digest_mismatch",
            format!(
                "plan/plan.json has sha256 {sha} as recover reads it, and the intent recorded {}",
                p.digest
            ),
        ));
    }
    let run = ctx
        .with
        .apply_run
        .clone()
        .context("op 'recover' needs with.apply_run")?;
    let (apply, applied) = apply_run_log(ctx, &run, "apply").await;
    let (rolled, _) = apply_run_log(ctx, &run, "rollback").await;
    let nothing_written =
        apply == LogSays::Nothing && matches!(rolled, LogSays::Missing | LogSays::Nothing);
    let logs = json!({ "apply": apply.as_str(), "rollback": rolled.as_str() });
    let evictions_unknown = plan.class == Class::CordonDrain
        && matches!(
            apply,
            LogSays::Missing | LogSays::Unreadable | LogSays::Uncertain
        );
    let evicted = applied.as_ref().map_or(0, |l| {
        l.writes
            .iter()
            .filter(|w| w.call == "evict" && w.state == WriteState::Completed)
            .count()
    });
    // A drain that evicted pods, or whose evictions are not known, is
    // quarantined however the node ends: a restore (or the node found as
    // before) proves the node's field, not which pods were disrupted, and
    // an uncordon brings no evicted pod back.
    let disrupted = evictions_unknown || evicted > 0;
    let disrupted_why = || {
        if evictions_unknown {
            "; which pods the drain evicted is not known (its write log is missing, \
             unreadable or uncertain), and an uncordon brings none back"
                .to_string()
        } else {
            format!("; {evicted} pod(s) were evicted, and an uncordon brings none back")
        }
    };
    // The target, read again on an error (an API server's blip), as
    // `judge_checks` reads each round again: one that cannot be read is not
    // known, and the verdict says why before the task fails.
    let (live, unread) = match read_target(ctx, &inputs.object).await {
        Ok(live) => (live, None),
        Err(e) => (None, Some(format!("{e:#}"))),
    };
    let now = live
        .as_ref()
        .filter(|l| objects::uid(l) == plan.before.uid)
        .map(|l| digest(&objects::class_fields(plan.class, l)));
    let mut checks = Vec::new();
    let (outcome, quarantine, reason) = if let Some(why) = unread {
        (
            "uncertain",
            true,
            format!(
                "{} could not be read {RECOVER_READ_TRIES} times running, so where it is is not \
                 known: {why}",
                inputs.object
            ),
        )
    } else {
        match now {
            Some(d) if d == plan.before.field_digest && nothing_written => (
                "rolled_back",
                false,
                "the apply run's write log says it wrote nothing, and the target is as the plan \
             found it: nothing to undo"
                    .to_string(),
            ),
            Some(d) if d == plan.before.field_digest => (
                "rolled_back",
                disrupted,
                if disrupted {
                    format!("the target is as the plan found it{}", disrupted_why())
                } else {
                    "the target is as the plan found it: not changed, or changed back".to_string()
                },
            ),
            Some(d) if d == plan.after_digest => {
                let timeout = ctx.with.timeout_secs.unwrap_or(300);
                let judged = ops::judge_checks(ctx, &inputs, &plan, timeout).await?;
                let pass = judged.pass();
                checks = judged.results;
                let and_disrupted = || {
                    if disrupted {
                        disrupted_why()
                    } else {
                        String::new()
                    }
                };
                if pass {
                    // A drain at its after with its checks passing proves the
                    // node's state, not which pods the interrupted run evicted:
                    // quarantined all the same where it evicted any, or where
                    // that is not known.
                    (
                        "succeeded",
                        disrupted,
                        format!(
                            "the target is as the plan's after, and the checks pass{}",
                            and_disrupted()
                        ),
                    )
                } else if ctx.with.rollback.is_none() {
                    (
                    "rollback_failed",
                    true,
                    "the target is as the plan's after, its checks fail, and the action has no \
                     rollback to restore it with"
                        .to_string(),
                )
                } else if let Some(why) =
                    restore_outside_hpa(ctx, &inputs, &plan, live.as_ref()).await?
                {
                    // A restore the autoscaler would take back at once is no
                    // restore: not written, and the target not known.
                    (
                        "uncertain",
                        true,
                        format!(
                        "the target is as the plan's after, its checks fail, and the count its \
                         before had is outside what the HorizontalPodAutoscaler keeps: {why}; \
                         nothing was restored"
                    ),
                    )
                } else {
                    match restore_target(ctx, &mut writes, &inputs, &plan, true).await {
                        Ok(Written::Patched(_)) => (
                            "rolled_back",
                            disrupted,
                            format!(
                                "the target was as the plan's after with its checks failing: the \
                             before-snapshot's fields are back{}",
                                and_disrupted()
                            ),
                        ),
                        Ok(Written::Nothing(why)) => (
                            "rolled_back",
                            disrupted,
                            format!(
                                "the checks failed, and the target is as before: {why}{}",
                                and_disrupted()
                            ),
                        ),
                        Err(e) => (
                            "rollback_failed",
                            true,
                            format!("the checks failed, and the restore was refused: {e:#}"),
                        ),
                    }
                }
            }
            _ => (
                "uncertain",
                true,
                match &live {
                    None => format!("{} is gone", inputs.object),
                    Some(l) if objects::uid(l) != plan.before.uid => {
                        format!("{} was replaced since the plan", inputs.object)
                    }
                    Some(l) => format!(
                        "{} is neither the plan's before nor its after ({}): changed by another \
                     writer, or half-written, and not this recovery's to overwrite",
                        inputs.object,
                        objects::class_fields(plan.class, l)
                    ),
                },
            ),
        }
    };
    writes
        .finish(ctx, outcome != "rollback_failed", None)
        .await?;
    let doc = docs::RecoverDoc {
        schema: docs::RECOVER_SCHEMA.to_string(),
        intent: ctx.with.intent.clone(),
        plan_digest: sha,
        outcome: outcome.to_string(),
        quarantine,
        reason: reason.clone(),
        nothing_written,
        logs,
        checks,
        recovered_at: crate::ctx::now(),
    };
    ctx.write_doc(docs::VERDICT, &doc).await?;
    match outcome {
        "rolled_back" | "succeeded" => Ok(json!({ "outcome": outcome, "quarantine": quarantine })),
        code => Err(refuse(
            code,
            format!("{reason}; the target is to be quarantined"),
        )),
    }
}
