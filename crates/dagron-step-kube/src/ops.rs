//! The operations that read: snapshot, check, plan, load-plan, drift-check,
//! verify and record. None of them writes to the cluster (the plan's dry
//! runs are `dryRun=All`). Apply and rollback, which write, are
//! [`crate::write`]'s.

use std::time::Instant;

use anyhow::{Context, Result};
use serde_json::{json, Value};

use crate::artifacts::Artifacts;
use crate::cluster::{Cluster, Res};
use crate::ctx::{now, refuse, Ctx};
use crate::docs::{self, Checks, Drift, LimitCheck, Plan, PlanBlastRadius, Snapshot, Verdict};
use crate::json::{digest, int_at, merge_patch_between, sha256_hex, str_at};
use crate::objects::{self, PodFate, RESTART_ANNOTATION};
use crate::precheck;
use crate::with::{Class, Kind, Limits};

fn kube<T>(
    class: Class,
    r: std::result::Result<T, crate::cluster::KubeError>,
    what: &str,
) -> Result<T> {
    r.map_err(|e| dry_run_error(class, &e, what))
}

/// A dry run that did not answer yes, by why: the class's Role lacks the
/// call (`forbidden`), the API server could not be asked
/// (`cluster_unreachable`), or it refused the change (`dry_run_refused`).
fn dry_run_error(class: Class, e: &crate::cluster::KubeError, what: &str) -> anyhow::Error {
    match e.code {
        Some(403) if e.is_admission_denied() => refuse(
            "admission_denied",
            format!(
                "{what}: an admission policy denied it, not RBAC: {}",
                e.message
            ),
        ),
        Some(403) => refuse(
            "forbidden",
            format!(
                "{what}: {e}; one cause may be that the ServiceAccount {} lacks the RBAC \
                 for it (the chart's actions.rbac grants it)",
                class.service_account()
            ),
        ),
        None => refuse("cluster_unreachable", format!("{what}: {e}")),
        Some(_) => refuse("dry_run_refused", format!("{what}: {e}")),
    }
}

/// `snapshot`: read the target; write `snapshot/snapshot.json`.
pub async fn snapshot<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let inputs = ctx.inputs()?;
    let live = ctx.read(&inputs.object).await?;
    let snap = ctx.snapshot(&inputs.object, live.as_ref());
    ctx.write_doc(docs::SNAPSHOT, &snap).await?;
    Ok(json!({ "exists": snap.exists, "uid": snap.uid, "field_digest": snap.field_digest }))
}

/// The plan run's snapshot, and the target now, refused where it moved
/// between the two.
async fn snapshot_and_live<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    o: &crate::with::ObjectRef,
) -> Result<(Snapshot, Option<Value>)> {
    let (_, snap): (_, Snapshot) = ctx.need_doc("snapshot", docs::SNAPSHOT).await?;
    if snap.class != ctx.class() || &snap.object != o {
        return Err(refuse(
            "plan_mismatch",
            format!(
                "the snapshot is of {}, and this task acts on {o}",
                snap.object
            ),
        ));
    }
    let live = ctx.read(o).await?;
    let moved = ctx.drift(&snap, live.as_ref());
    if !moved.is_empty() {
        return Err(refuse("changed_since_snapshot", moved.join("; ")));
    }
    Ok((snap, live))
}

/// `check`: the preconditions, in order; the first that fails ends the task.
pub async fn check<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let inputs = ctx.inputs()?;
    let (snap, live) = snapshot_and_live(ctx, &inputs.object).await?;
    let mut doc = Checks {
        passed: true,
        checks: Vec::new(),
    };
    let Some(live) = live.filter(|_| snap.exists) else {
        doc.passed = false;
        doc.checks.push(docs::CheckResult {
            name: "object_exists".to_string(),
            ok: false,
            detail: format!("{} does not exist", inputs.object),
        });
        ctx.write_doc(docs::CHECKS, &doc).await?;
        return Err(refuse(
            "precondition_failed",
            format!("object_exists: {} does not exist", inputs.object),
        ));
    };
    for name in &ctx.with.preconditions {
        let r = precheck::precondition(ctx, name, &inputs, &live).await?;
        let failed = !r.ok;
        let detail = r.detail.clone();
        doc.checks.push(r);
        if failed {
            doc.passed = false;
            ctx.write_doc(docs::CHECKS, &doc).await?;
            return Err(refuse("precondition_failed", format!("{name}: {detail}")));
        }
    }
    ctx.write_doc(docs::CHECKS, &doc).await?;
    Ok(json!({ "passed": ctx.with.preconditions }))
}

/// One limit against the plan's number.
fn limit(
    name: &str,
    limit: Option<f64>,
    actual: Option<f64>,
    within: impl Fn(f64, f64) -> bool,
) -> Option<LimitCheck> {
    let limit = limit?;
    Some(LimitCheck {
        name: name.to_string(),
        limit,
        actual,
        within: actual.is_some_and(|a| within(a, limit)),
    })
}

fn limits_for(class: Class, l: &Limits, computed: &Value) -> Vec<LimitCheck> {
    let num = |k: &str| computed.get(k).and_then(Value::as_f64);
    let mut out = Vec::new();
    match class {
        Class::Scale => {
            out.extend(limit(
                "max_delta_ratio",
                l.max_delta_ratio,
                num("delta_ratio"),
                |a, m| a <= m,
            ));
            out.extend(limit(
                "min_replicas",
                l.min_replicas.map(f64::from),
                num("target"),
                |a, m| a >= m,
            ));
            out.extend(limit(
                "max_replicas",
                l.max_replicas.map(f64::from),
                num("target"),
                |a, m| a <= m,
            ));
        }
        Class::Restart | Class::Rollback => {
            out.extend(limit(
                "max_pods",
                l.max_pods.map(f64::from),
                num("pods_restarted"),
                |a, m| a <= m,
            ));
        }
        Class::CordonDrain => {
            out.extend(limit(
                "max_pods",
                l.max_pods.map(f64::from),
                num("pods_to_evict"),
                |a, m| a <= m,
            ));
        }
    }
    out
}

/// What the class's plan computes: the change, the fields it leaves, the
/// dry run's answer, the diff and the numbers.
struct Planned {
    change: Value,
    after_fields: Value,
    dry_run: Value,
    diff: Vec<Value>,
    computed: Value,
}

/// `plan`: a server-side dry run; write `plan/plan.json` and its sha256.
pub async fn plan<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let inputs = ctx.inputs()?;
    let declared = ctx
        .with
        .blast_radius
        .clone()
        .context("op 'plan' needs with.blast_radius")?;
    let (before, live) = snapshot_and_live(ctx, &inputs.object).await?;
    let Some(live) = live else {
        return Err(refuse(
            "precondition_failed",
            format!("object_exists: {} does not exist", inputs.object),
        ));
    };
    let o = &inputs.object;
    let planned = match ctx.class() {
        Class::Scale => {
            let target = inputs.replicas.unwrap_or(objects::replicas(&live));
            plan_scale(ctx, o, &live, target).await?
        }
        Class::Restart => plan_restart(ctx, o, &live, json!(now())).await?,
        Class::Rollback => {
            let rs = match precheck::target_replica_set(ctx, &live, inputs.revision).await? {
                Ok(rs) => rs,
                Err(why) => {
                    return Err(refuse(
                        "precondition_failed",
                        format!("revision_exists: {why}"),
                    ))
                }
            };
            plan_rollback_to(ctx, o, &live, &rs).await?
        }
        Class::CordonDrain => plan_drain(ctx, &inputs, &live, &before).await?,
    };
    write_plan(ctx, &inputs, declared, before, planned, None).await
}

/// `plan-rollback`: a rollback intent's plan. It reads the plan of the
/// intent it undoes (`with.rolls_back`, through dagron-api's cross-run
/// route, held to that plan's digest), and plans, against the target as it
/// is now, the change back to that plan's `before`: as any plan, a server
/// side dry run, so a target edited since is planned against as it is, and
/// drift is caught at apply as for any plan. The plan says what it undoes
/// (`rolls_back`). A drain is not rolled back: its evictions are not undone,
/// and an uncordon is no class's change. Nor a restart: putting its
/// annotation back changes the pod template, which restarts the pods again.
pub async fn plan_rollback<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let inputs = ctx.inputs()?;
    let declared = ctx
        .with
        .blast_radius
        .clone()
        .context("op 'plan-rollback' needs with.blast_radius")?;
    let r = ctx
        .with
        .rolls_back
        .clone()
        .context("op 'plan-rollback' needs with.rolls_back")?;
    if ctx.class() == Class::CordonDrain {
        return Err(refuse(
            "not_rollbackable",
            "a drain is not rolled back: its evictions are not undone, and an uncordon is no \
             action class's change",
        ));
    }
    if ctx.class() == Class::Restart {
        return Err(refuse(
            "not_rollbackable",
            "a restart is not rolled back: its pods restarted are not undone, and putting its \
             annotation back restarts them again",
        ));
    }
    let bytes = ctx
        .artifacts
        .get_from_run(&r.run, "plan", docs::PLAN)
        .await?
        .ok_or_else(|| {
            refuse(
                "missing_artifact",
                format!(
                    "run {}'s plan/plan.json, the plan rolled back, is not there (its \
                     retention, or the decision's copy dropped)",
                    r.run
                ),
            )
        })?;
    let sha = sha256_hex(&bytes);
    if !sha.eq_ignore_ascii_case(&r.digest) {
        return Err(refuse(
            "plan_digest_mismatch",
            format!(
                "run {}'s plan/plan.json has sha256 {sha}, and the intent rolled back recorded {}",
                r.run, r.digest
            ),
        ));
    }
    let original: Plan = serde_json::from_slice(&bytes).map_err(|e| {
        refuse(
            "plan_mismatch",
            format!("the plan rolled back is not a plan: {e}"),
        )
    })?;
    if original.schema != docs::PLAN_SCHEMA
        || original.class != ctx.class()
        || original.target != ctx.with.target
        || original.object != inputs.object
    {
        return Err(refuse(
            "plan_mismatch",
            format!(
                "the plan rolled back is of {} on {} ({}), and this one is of {} on {}",
                original.class.as_str(),
                original.target,
                original.object,
                ctx.class().as_str(),
                ctx.with.target
            ),
        ));
    }
    let (before, live) = snapshot_and_live(ctx, &inputs.object).await?;
    let Some(live) = live else {
        return Err(refuse(
            "precondition_failed",
            format!("object_exists: {} does not exist", inputs.object),
        ));
    };
    if objects::uid(&live) != original.before.uid {
        return Err(refuse(
            "object_replaced",
            format!(
                "{} is not the object the plan rolled back acted on (uid {:?}, and that plan's \
                 {:?}): there is nothing of it to go back to",
                inputs.object,
                objects::uid(&live),
                original.before.uid
            ),
        ));
    }
    if digest(&objects::class_fields(ctx.class(), &live)) == original.before.field_digest {
        return Err(refuse(
            "no_change",
            format!(
                "{} is already as the plan rolled back found it",
                inputs.object
            ),
        ));
    }
    let want = &original.before.fields;
    let o = &inputs.object;
    let planned = match ctx.class() {
        Class::Scale => {
            let Some(target) = want.get("replicas").and_then(Value::as_i64) else {
                return Err(refuse(
                    "plan_mismatch",
                    "the plan rolled back has no replicas in its before",
                ));
            };
            // The count restored is held to the HorizontalPodAutoscaler as
            // any scale's is (`hpa_absent_or_within`): one outside its
            // min..max would be taken back by it at once. Asked here, of
            // the count this plan sets, and again by apply before it writes.
            let restored = crate::with::Inputs {
                replicas: Some(target),
                ..inputs.clone()
            };
            let hpa = precheck::precondition(ctx, "hpa_absent_or_within", &restored, &live).await?;
            if !hpa.ok {
                return Err(refuse(
                    "rollback_outside_hpa",
                    format!(
                        "the rollback would set {target} replicas, outside what the \
                         HorizontalPodAutoscaler keeps: {}",
                        hpa.detail
                    ),
                ));
            }
            plan_scale(ctx, o, &live, target).await?
        }
        Class::Rollback => {
            let to = want.get("template").cloned().unwrap_or(Value::Null);
            let sets = precheck::replica_sets(ctx, &live).await?;
            let Some(rs) = sets
                .into_iter()
                .find(|rs| digest(&objects::template(rs)) == digest(&to))
            else {
                return Err(refuse(
                    "revision_gone",
                    format!(
                        "no ReplicaSet of {o} has the template the plan rolled back found \
                         (revisionHistoryLimit may have pruned it): there is no revision to go \
                         back to"
                    ),
                ));
            };
            plan_rollback_to(ctx, o, &live, &rs).await?
        }
        Class::CordonDrain | Class::Restart => unreachable!("refused above"),
    };
    let rolls_back = json!({ "intent": original.intent, "run": r.run, "digest": sha });
    write_plan(ctx, &inputs, declared, before, planned, Some(rolls_back)).await
}

/// The plan document from what the class's plan computed: its limits
/// judged, written as `plan/plan.json` with the step's sha256 beside it.
async fn write_plan<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    inputs: &crate::with::Inputs,
    declared: crate::with::BlastRadius,
    before: Snapshot,
    planned: Planned,
    rolls_back: Option<Value>,
) -> Result<Value> {
    let limits = limits_for(ctx.class(), &declared.limits, &planned.computed);
    let exceeds = limits
        .iter()
        .filter(|l| !l.within)
        .map(|l| l.name.clone())
        .collect();
    let doc = Plan {
        schema: docs::PLAN_SCHEMA.to_string(),
        class: ctx.class(),
        target: ctx.with.target.clone(),
        intent: ctx.with.intent.clone(),
        inputs: ctx.with.inputs.clone(),
        object: inputs.object.clone(),
        before,
        change: planned.change,
        after_digest: digest(&planned.after_fields),
        after_fields: planned.after_fields,
        dry_run: planned.dry_run,
        diff: planned.diff,
        blast_radius: PlanBlastRadius {
            declared,
            computed: planned.computed,
        },
        limits,
        exceeds,
        planned_at: now(),
        rolls_back,
    };
    let bytes = ctx.write_doc(docs::PLAN, &doc).await?;
    let sha = sha256_hex(&bytes);
    ctx.artifacts
        .put(
            docs::PLAN_SHA256,
            format!("{sha}  plan/{}\n", docs::PLAN).into_bytes(),
        )
        .await?;
    Ok(json!({ "plan_digest": sha, "exceeds": doc.exceeds }))
}

/// A scale's plan: `target` replicas, dry-run through the `scale`
/// subresource.
async fn plan_scale<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    o: &crate::with::ObjectRef,
    live: &Value,
    target: i64,
) -> Result<Planned> {
    let ns = o.namespace.as_deref();
    let res = Res::of(o.kind);
    let current = objects::replicas(live);
    let dry = kube(
        ctx.class(),
        ctx.cluster
            .patch_scale(
                res,
                ns.unwrap_or_default(),
                &o.name,
                &json!({"spec": {"replicas": target}}),
                true,
            )
            .await,
        "the dry run of the scale",
    )?;
    // The server's answer is what apply would make: one that does
    // not hold the target (an admission webhook or policy changed
    // it) is not the plan the approval would cover.
    let made = int_at(&dry, "/spec/replicas");
    if made != Some(target) {
        return Err(refuse(
            "dry_run_mismatch",
            format!(
                "the dry run of the scale to {target} replicas was answered with \
                 spec.replicas {}: admission changes the scale, so it is not planned",
                made.map_or("absent".to_string(), |n| n.to_string())
            ),
        ));
    }
    let delta = target - current;
    let ratio = (current > 0).then(|| delta.unsigned_abs() as f64 / current as f64);
    Ok(Planned {
        change: json!({ "replicas": target }),
        after_fields: json!({ "replicas": target }),
        dry_run: json!({ "replicas": int_at(&dry, "/spec/replicas") }),
        diff: vec![json!({ "path": "spec.replicas", "before": current, "after": target })],
        computed: json!({
            "current": current,
            "target": target,
            "delta": delta,
            "delta_ratio": ratio,
            "pods_started": delta.max(0),
            "pods_stopped": (-delta).max(0),
        }),
    })
}

/// A restart's plan: the template's `restartedAt` annotation set to `at`
/// (`null` takes it away).
async fn plan_restart<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    o: &crate::with::ObjectRef,
    live: &Value,
    at: Value,
) -> Result<Planned> {
    let ns = o.namespace.as_deref();
    let res = Res::of(o.kind);
    // An OnDelete StatefulSet or DaemonSet takes the new template
    // and restarts nothing until each pod is deleted: the restart
    // would be written and never happen.
    if matches!(o.kind, Kind::StatefulSet | Kind::DaemonSet)
        && str_at(live, "/spec/updateStrategy/type") == Some("OnDelete")
    {
        return Err(refuse(
            "on_delete_strategy",
            format!(
                "{o} has updateStrategy OnDelete: a new template restarts no pod, so \
                 k8s.restart acts only on a RollingUpdate one"
            ),
        ));
    }
    // A partitioned StatefulSet replaces only the pods whose ordinal
    // is at or above the partition: a restart would leave the rest
    // as they are, and one past every ordinal restarts nothing.
    let partition = int_at(live, "/spec/updateStrategy/rollingUpdate/partition").unwrap_or(0);
    if o.kind == Kind::StatefulSet && partition > 0 {
        return Err(refuse(
            "partitioned_rollout",
            format!(
                "{o} has rollingUpdate.partition {partition}: a restart replaces only \
                 the pods of ordinal {partition} and up, of {} (none where the \
                 partition is past them all), so k8s.restart refuses it",
                objects::replicas(live)
            ),
        ));
    }
    let patch =
        json!({"spec": {"template": {"metadata": {"annotations": {RESTART_ANNOTATION: at}}}}});
    let dry = kube(
        ctx.class(),
        ctx.cluster.patch(res, ns, &o.name, &patch, true).await,
        "the dry run of the restart",
    )?;
    // As for a scale: a dry run admission answers with another
    // restartedAt (or none) is not the change the plan would cover.
    let made = objects::restarted_at(&dry);
    if made != at {
        return Err(refuse(
            "dry_run_mismatch",
            format!(
                "the dry run of the restart was answered with restartedAt {made}, not \
                 {at}: admission changes it, so it is not planned"
            ),
        ));
    }
    let (_, desired) = objects::ready_and_desired(o.kind, live);
    let budgets = ctx.list(Res::PodDisruptionBudget, ns, None).await?;
    let labels = live.pointer("/spec/template/metadata/labels");
    let pdbs: Vec<Value> = budgets
        .iter()
        .filter(|b| crate::json::selects(b.pointer("/spec/selector"), labels))
        .map(|b| json!({ "name": objects::name(b), "disruptions_allowed": int_at(b, "/status/disruptionsAllowed").unwrap_or(0) }))
        .collect();
    Ok(Planned {
        change: json!({ "restartedAt": at }),
        after_fields: json!({ "restartedAt": at }),
        dry_run: json!({ "generation": objects::generation(&dry), "restartedAt": objects::restarted_at(&dry) }),
        diff: vec![json!({
            "path": format!("spec.template.metadata.annotations.{RESTART_ANNOTATION}"),
            "before": objects::restarted_at(live),
            "after": at,
        })],
        computed: json!({
            "pods_restarted": desired,
            "max_unavailable": live.pointer("/spec/strategy/rollingUpdate/maxUnavailable")
                .or_else(|| live.pointer("/spec/updateStrategy/rollingUpdate/maxUnavailable"))
                .cloned(),
            "pdbs": pdbs,
        }),
    })
}

/// A rollback's plan: the Deployment's template made ReplicaSet `rs`'s.
async fn plan_rollback_to<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    o: &crate::with::ObjectRef,
    live: &Value,
    rs: &Value,
) -> Result<Planned> {
    let ns = o.namespace.as_deref();
    let res = Res::of(o.kind);
    let from = objects::template(live);
    let to = objects::template(rs);
    if digest(&from) == digest(&to) {
        return Err(refuse(
            "no_change",
            format!(
                "the Deployment's template is already revision {:?}'s",
                objects::revision(rs)
            ),
        ));
    }
    let patch = json!({"spec": {"template": merge_patch_between(&from, &to)}});
    let dry = kube(
        ctx.class(),
        ctx.cluster.patch(res, ns, &o.name, &patch, true).await,
        "the dry run of the rollback",
    )?;
    let images = |t: &Value| -> Value {
        t.pointer("/spec/containers")
            .and_then(Value::as_array)
            .map(|cs| {
                cs.iter()
                    .map(|c| {
                        (
                            str_at(c, "/name").unwrap_or_default().to_string(),
                            c.get("image").cloned().unwrap_or(Value::Null),
                        )
                    })
                    .collect::<serde_json::Map<String, Value>>()
            })
            .map(Value::Object)
            .unwrap_or(Value::Null)
    };
    // What the API server would make of the patch (its defaults and
    // admission included) is what the target is after apply: the
    // after-fields, the diff, and what a rollback and a verify
    // judge by. The requested template stays the change.
    let made = objects::template(&dry);
    // The Deployment controller goes back to the selected ReplicaSet
    // only for a template equal to its own (bar the hash label); one
    // that admission changed would roll out a new ReplicaSet, which
    // `on_target_revision` (bound to the selected one's uid) would
    // never find current. Refused here, before any approval, rather
    // than applied and then judged failed.
    if digest(&made) != digest(&to) {
        return Err(refuse(
            "dry_run_mismatch",
            format!(
                "the dry run of the rollback to revision {:?} was answered with another \
                 template than ReplicaSet {}'s (admission changes it), so the rollout \
                 would make a new ReplicaSet, not go back to that one",
                objects::revision(rs),
                objects::name(rs)
            ),
        ));
    }
    Ok(Planned {
        change: json!({
            "revision": objects::revision(rs),
            "replica_set": { "name": objects::name(rs), "uid": objects::uid(rs) },
            "template": to,
            "template_digest": digest(&to),
        }),
        after_fields: json!({ "template": made }),
        dry_run: json!({ "generation": objects::generation(&dry), "template_digest": digest(&made) }),
        diff: vec![
            json!({ "path": "spec.template", "before": digest(&from), "after": digest(&made) }),
            json!({ "path": "spec.template.spec.containers[].image", "before": images(&from), "after": images(&made) }),
        ],
        computed: json!({
            "from_revision": objects::revision(live),
            "to_revision": objects::revision(rs),
            "pods_restarted": objects::replicas(live),
        }),
    })
}

async fn plan_drain<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    inputs: &crate::with::Inputs,
    live: &Value,
    before: &Snapshot,
) -> Result<Planned> {
    let node = &inputs.object.name;
    let pods = precheck::node_pods(ctx, node, inputs.allow_local_storage).await?;
    let refused: Vec<String> = pods
        .iter()
        .filter(|(_, f)| f.refused())
        .map(|(p, f)| format!("{} ({})", objects::key(p), f.as_str()))
        .collect();
    if !refused.is_empty() {
        return Err(refuse(
            "unevictable_pods",
            format!(
                "a drain would lose these, so none is evicted: {} (a pod with an emptyDir needs the input allow_local_storage; one no controller owns is never evicted)",
                refused.join(", ")
            ),
        ));
    }
    let evict: Vec<&Value> = pods
        .iter()
        .filter(|(_, f)| *f == PodFate::Evict)
        .map(|(p, _)| p)
        .collect();
    // Refused here, before anything is written: each pod's eviction is
    // dry-run below, one after another, within this task's time, and the
    // drain's write log (put whole after every entry) must fit an artifact.
    if evict.len() > crate::ctx::DRAIN_MAX_PODS {
        return Err(refuse(
            "too_many_pods",
            format!(
                "{} pods are on the node to evict, and a drain takes at most {} (the plan \
                 dry-runs each eviction in turn, and the write log is kept within {} bytes)",
                evict.len(),
                crate::ctx::DRAIN_MAX_PODS,
                crate::ctx::LOG_MAX_BYTES
            ),
        ));
    }
    let count = |fate: PodFate| pods.iter().filter(|(_, f)| *f == fate).count();
    let cordon = !objects::node_schedulable(live);
    let dry_cordon = if cordon {
        json!("already cordoned")
    } else {
        let d = kube(
            ctx.class(),
            ctx.cluster
                .patch(
                    Res::Node,
                    None,
                    node,
                    &json!({"spec": {"unschedulable": true}}),
                    true,
                )
                .await,
            "the dry run of the cordon",
        )?;
        json!({ "unschedulable": d.pointer("/spec/unschedulable") })
    };
    let mut evictions = Vec::new();
    for p in &evict {
        let ns = objects::namespace(p).unwrap_or_default();
        let uid = objects::uid(p);
        let answer = match ctx
            .cluster
            .evict(&ns, &objects::name(p), uid.as_deref(), None, true)
            .await
        {
            Ok(()) => "allowed".to_string(),
            Err(e) if e.is_too_many_requests() => {
                "a PodDisruptionBudget does not allow it now".to_string()
            }
            Err(e) => {
                return Err(dry_run_error(
                    ctx.class(),
                    &e,
                    &format!("the dry run of evicting {}", objects::key(p)),
                ))
            }
        };
        evictions.push(json!({ "pod": objects::key(p), "dry_run": answer }));
    }
    let touched = precheck::budgets_touched(ctx, &evict).await?;
    let nodes = ctx.list(Res::Node, None, None).await?;
    let pool = nodes
        .iter()
        .filter(|n| objects::node_ready(n) && objects::node_schedulable(n))
        .count()
        .max(1);
    let mut after = before.fields.clone();
    after["unschedulable"] = json!(true);
    let keys: Vec<String> = evict.iter().map(|p| objects::key(p)).collect();
    // Each pod by its key, its uid and its controller: what the approval
    // (the plan's sha256) binds. A pod under the key with another uid at
    // apply is one made again: not the pod approved, so listed and not
    // evicted.
    let named: Vec<Value> = evict
        .iter()
        .map(|p| {
            json!({
                "key": objects::key(p),
                "uid": objects::uid(p),
                "owner": objects::controller(p),
            })
        })
        .collect();
    Ok(Planned {
        change: json!({ "unschedulable": true, "evict": named }),
        after_fields: after,
        dry_run: json!({ "cordon": dry_cordon, "evictions": evictions }),
        diff: vec![
            json!({ "path": "spec.unschedulable", "before": !objects::node_schedulable(live), "after": true }),
        ],
        computed: json!({
            "pods_to_evict": evict.len(),
            "pods": keys,
            "skipped": {
                "daemonset": count(PodFate::SkipDaemonSet),
                "mirror": count(PodFate::SkipMirror),
                "finished": count(PodFate::SkipFinished),
                "terminating": count(PodFate::SkipTerminating),
                // By key: pods the drain leaves where it never evicts.
                "excluded_namespace": pods
                    .iter()
                    .filter(|(_, f)| *f == PodFate::SkipExcludedNamespace)
                    .map(|(p, _)| objects::key(p))
                    .collect::<Vec<_>>(),
            },
            "pdbs": touched.iter().map(|(b, n)| json!({
                "name": objects::key(b),
                "disruptions_allowed": int_at(b, "/status/disruptionsAllowed").unwrap_or(0),
                "pods_on_node": n,
            })).collect::<Vec<_>>(),
            "node_pool": { "ready_schedulable_nodes": pool, "share": 1.0 / pool as f64 },
        }),
    })
}

/// `load-plan`: the plan run's `plan/plan.json` into this run, refused
/// unless its sha256 is the intent's digest.
pub async fn load_plan<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let p = ctx
        .with
        .plan
        .clone()
        .context("op 'load-plan' needs with.plan")?;
    let bytes = ctx
        .artifacts
        .get_from_run(&p.run, "plan", docs::PLAN)
        .await?
        .ok_or_else(|| {
            refuse(
                "missing_artifact",
                format!("run {} has no plan/plan.json", p.run),
            )
        })?;
    let sha = sha256_hex(&bytes);
    if !sha.eq_ignore_ascii_case(&p.digest) {
        return Err(refuse(
            "plan_digest_mismatch",
            format!(
                "run {}'s plan/plan.json has sha256 {sha}, and the intent recorded {}",
                p.run, p.digest
            ),
        ));
    }
    let plan: Plan =
        serde_json::from_slice(&bytes).context("the plan run's plan.json is not a plan")?;
    ctx.hold_to_plan(&plan)?;
    ctx.artifacts.put(docs::PLAN, bytes).await?;
    ctx.artifacts
        .put(
            docs::PLAN_SHA256,
            format!("{sha}  plan/{}\n", docs::PLAN).into_bytes(),
        )
        .await?;
    Ok(json!({ "plan_digest": sha }))
}

/// Whether `approved` (an `approved.sha256`) holds `sha` for the plan.
///
/// The document is `sha256sum` output, as dagron-api's approval of a gate
/// with `binds` writes it (`check_bound_digests` in its
/// `routes/control.rs`: `"{sha}  {task}/{name}\n"`). Read as `sha256sum -c`
/// would: a `*` before the path (binary mode) and a leading `./` are the
/// same path.
pub(crate) fn approval_covers(approved: &[u8], sha: &str) -> bool {
    let want = format!("plan/{}", docs::PLAN);
    String::from_utf8_lossy(approved).lines().any(|l| {
        let mut parts = l.split_whitespace();
        match (parts.next(), parts.next(), parts.next()) {
            (Some(h), Some(path), None) => {
                let path = path.strip_prefix('*').unwrap_or(path);
                let path = path.strip_prefix("./").unwrap_or(path);
                h.eq_ignore_ascii_case(sha) && path == want
            }
            _ => false,
        }
    })
}

/// Why the plan of sha256 `sha` may not be applied for want of an approval,
/// if it may not: the gate (`with.approval`) did not approve these bytes, or
/// the plan passes a limit and the run has no gate. `drift-check` and
/// `apply` both ask.
pub(crate) async fn approval_refusal<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    plan: &Plan,
    sha: &str,
) -> Result<Option<(&'static str, String)>> {
    Ok(match &ctx.with.approval {
        Some(gate) => match ctx.artifacts.get(gate, docs::APPROVED).await? {
            Some(a) if approval_covers(&a, sha) => None,
            Some(_) => Some((
                "approval_does_not_cover_plan",
                format!(
                    "{gate}/{} does not hold the plan's sha256 {sha}",
                    docs::APPROVED
                ),
            )),
            None => Some((
                "approval_does_not_cover_plan",
                format!("{gate} published no {}", docs::APPROVED),
            )),
        },
        None if !plan.exceeds.is_empty() => Some((
            "limits_exceeded_without_approval",
            format!(
                "the plan passes {} and this run has no approval gate: a human decides such a plan",
                plan.exceeds.join(", ")
            ),
        )),
        None => None,
    })
}

/// `drift-check`: read the target again; refuse if it moved since the plan,
/// if an approval does not cover the plan, or if the plan passes a limit
/// with no approval.
pub async fn drift_check<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let inputs = ctx.inputs()?;
    let (bytes, plan) = ctx.plan().await?;
    let sha = sha256_hex(&bytes);
    let mut reasons = Vec::new();
    let mut code = "plan_drift";
    if let Some((c, reason)) = approval_refusal(ctx, &plan, &sha).await? {
        code = c;
        reasons.push(reason);
    }
    let live = ctx.read(&inputs.object).await?;
    let now_snap = ctx.snapshot(&inputs.object, live.as_ref());
    if reasons.is_empty() {
        reasons = ctx.drift(&plan.before, live.as_ref());
    }
    let doc = Drift {
        outcome: if reasons.is_empty() { "ok" } else { "refused" }.to_string(),
        reasons: reasons.clone(),
        now: Some(now_snap),
    };
    ctx.write_doc(docs::DRIFT, &doc).await?;
    if !reasons.is_empty() {
        return Err(refuse(code, reasons.join("; ")));
    }
    Ok(json!({ "plan_digest": sha, "drift": "none" }))
}

/// The target is the one the plan saw (its uid), with the class's fields
/// as the plan's change leaves them (`after_digest`). Its resourceVersion
/// moves all through a rollout, and is not looked at.
fn postcondition<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    plan: &Plan,
    live: Option<&Value>,
) -> docs::CheckResult {
    let name = "postcondition".to_string();
    let (ok, detail) = match live {
        None => (false, format!("{} is gone", plan.object)),
        Some(l) if objects::uid(l) != plan.before.uid => (
            false,
            format!(
                "{} is not the object planned: uid {:?}, and the plan's {:?}",
                plan.object,
                objects::uid(l),
                plan.before.uid
            ),
        ),
        Some(l) => {
            let fields = objects::class_fields(ctx.class(), l);
            if digest(&fields) == plan.after_digest {
                (true, "the plan's change is in place".to_string())
            } else {
                (
                    false,
                    format!(
                        "the fields {} acts on are {fields}, not as the plan's change leaves them",
                        ctx.class().as_str()
                    ),
                )
            }
        }
    };
    docs::CheckResult { name, ok, detail }
}

/// What a run of the checks came to: each check's last result, the last
/// error a round met, and how long it took.
pub(crate) struct Judged {
    pub results: Vec<docs::CheckResult>,
    pub last_error: Option<String>,
    pub elapsed_secs: u64,
}

impl Judged {
    pub fn pass(&self) -> bool {
        self.results.iter().all(|r| r.ok)
    }
}

/// The postcondition and `ctx.with.checks` against the target, in rounds,
/// until all pass or `timeout` seconds are out. What `verify` and
/// `recover` both judge an applied change by.
pub(crate) async fn judge_checks<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    inputs: &crate::with::Inputs,
    plan: &Plan,
    timeout: u64,
) -> Result<Judged> {
    let started = Instant::now();
    let deadline = started
        .checked_add(std::time::Duration::from_secs(timeout))
        .context("with.timeout_secs is past any clock")?;
    // A read or a check that fails (a 5xx, a lost connection) is a round
    // that did not pass, not the end of the wait: the next round asks again,
    // until the deadline. The last such error is in the verdict.
    let mut last_error: Option<String> = None;
    let results = loop {
        // A round is held to the deadline too: one that does not finish in
        // time (a read that hangs) is a failing one, and the last.
        let round =
            tokio::time::timeout(deadline.saturating_duration_since(Instant::now()), async {
                let live = ctx.read(&inputs.object).await?;
                // The object apply changed, still with the plan's change in it:
                // readiness of another object, or of one changed since, is not
                // this action's to report.
                let mut results = vec![postcondition(ctx, plan, live.as_ref())];
                for name in &ctx.with.checks {
                    results.push(precheck::check(ctx, name, inputs, plan, live.as_ref()).await?);
                }
                Ok::<_, anyhow::Error>(results)
            })
            .await;
        let failed = |detail: String| {
            vec![docs::CheckResult {
                name: "read".to_string(),
                ok: false,
                detail,
            }]
        };
        let results = match round {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                last_error = Some(format!("{e:#}"));
                failed(format!("this round could not be judged: {e:#}"))
            }
            Err(_) => {
                last_error = Some("a round did not finish before the deadline".to_string());
                break failed("this round did not finish before the deadline".to_string());
            }
        };
        if results.iter().all(|r| r.ok) || Instant::now() >= deadline {
            break results;
        }
        // Until the next round, or the deadline, whichever comes first.
        tokio::time::sleep(
            ctx.poll
                .min(deadline.saturating_duration_since(Instant::now())),
        )
        .await;
        // No round is begun once the time is out.
        if Instant::now() >= deadline {
            break results;
        }
    };
    Ok(Judged {
        results,
        last_error,
        elapsed_secs: started.elapsed().as_secs(),
    })
}

/// The inputs as the plan acts on them: for a scale, `replicas` the count
/// the plan sets (`change.replicas`), which is the inputs' own for a scale
/// and the before's for a scale's rollback intent (whose inputs are those of
/// the scale it undoes). What `apply`, `verify` and `recover` judge by, so
/// none judges a rollback by the count it undoes.
pub(crate) fn held_to_plan(inputs: crate::with::Inputs, plan: &Plan) -> crate::with::Inputs {
    if plan.class != Class::Scale {
        return inputs;
    }
    crate::with::Inputs {
        replicas: plan.change["replicas"].as_i64().or(inputs.replicas),
        ..inputs
    }
}

/// `verify`: the checks, until all pass or `timeout_secs` is out; write
/// `verify/verdict.json`.
pub async fn verify<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let (_, plan) = ctx.plan().await?;
    let inputs = held_to_plan(ctx.inputs()?, &plan);
    let timeout = ctx.with.timeout_secs.unwrap_or(300);
    let judged = judge_checks(ctx, &inputs, &plan, timeout).await?;
    let pass = judged.pass();
    let results = judged.results;
    let doc = Verdict {
        schema: docs::VERDICT_SCHEMA.to_string(),
        verdict: if pass { "pass" } else { "fail" }.to_string(),
        checks: results.clone(),
        elapsed_secs: judged.elapsed_secs,
        timeout_secs: timeout,
        last_error: judged.last_error,
    };
    ctx.write_doc(docs::VERDICT, &doc).await?;
    if !pass {
        let failed: Vec<String> = results
            .iter()
            .filter(|r| !r.ok)
            .map(|r| format!("{} ({})", r.name, r.detail))
            .collect();
        return Err(refuse(
            "verify_failed",
            format!("after {timeout}s: {}", failed.join("; ")),
        ));
    }
    Ok(json!({ "verdict": "pass", "checks": ctx.with.checks }))
}

/// An artifact for the record: `None` where there is none, and where it
/// could not be read, with why in `unknown`.
async fn record_read<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    task: &str,
    name: &str,
    unknown: &mut Vec<String>,
) -> Option<Vec<u8>> {
    match ctx.artifacts.get(task, name).await {
        Ok(b) => b,
        Err(e) => {
            unknown.push(format!("{task}/{name} could not be read: {e:#}"));
            None
        }
    }
}

/// An artifact for the record, as `T`: one that is there and is not a `T`
/// is unknown too.
async fn record_doc<C: Cluster, A: Artifacts, T: serde::de::DeserializeOwned>(
    ctx: &Ctx<'_, C, A>,
    task: &str,
    name: &str,
    unknown: &mut Vec<String>,
) -> Option<T> {
    let bytes = record_read(ctx, task, name, unknown).await?;
    match serde_json::from_slice(&bytes) {
        Ok(v) => Some(v),
        Err(e) => {
            unknown.push(format!("{task}/{name} is not what its task writes: {e}"));
            None
        }
    }
}

/// `record`: write `record/action.json` from what the run's tasks left.
/// It never fails for what is missing or cannot be read: a missing artifact
/// is part of the account, and one that could not be read (a 5xx, bytes
/// that are not the document) is listed in `unknown` and makes the outcome
/// `uncertain`, to be quarantined. Only the record's own write can fail it.
pub async fn record<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    let w = ctx.with;
    let p = w.plan.clone().context("op 'record' needs with.plan")?;
    let opt = |v: Option<Value>| v.unwrap_or(Value::Null);
    let mut unknown: Vec<String> = Vec::new();

    let plan_bytes = record_read(ctx, "plan", docs::PLAN, &mut unknown).await;
    let plan_sha = plan_bytes.as_deref().map(sha256_hex);
    let plan_doc = json!({
        "run": p.run,
        "digest": p.digest,
        "loaded": plan_bytes.is_some(),
        "digest_ok": plan_sha.as_deref().map(|s| s.eq_ignore_ascii_case(&p.digest)),
    });
    let approval = match &w.approval {
        Some(gate) => {
            let approved = record_read(ctx, gate, docs::APPROVED, &mut unknown).await;
            json!({
                "gate": gate,
                "approved": approved.is_some(),
                "covers_plan": approved.as_deref().zip(plan_sha.as_deref()).map(|(a, s)| approval_covers(a, s)),
            })
        }
        None => json!({ "gate": null }),
    };
    let drift: Option<Value> = record_doc(ctx, "drift_check", docs::DRIFT, &mut unknown).await;
    let applied: Option<docs::WriteLog> =
        record_doc(ctx, "apply", docs::TOUCHED, &mut unknown).await;
    // The verdict and the rollback's document as their types, of this
    // step's schema and an outcome it writes: anything else is unknown.
    let verdict: Option<Value> =
        record_doc::<_, _, docs::Verdict>(ctx, "verify", docs::VERDICT, &mut unknown)
            .await
            .and_then(|v| {
                let ok = v.schema == docs::VERDICT_SCHEMA
                    && matches!(v.verdict.as_str(), "pass" | "fail");
                if !ok {
                    unknown.push(format!(
                        "verify/{} is a '{}' with verdict '{}', not one this step writes",
                        docs::VERDICT,
                        v.schema,
                        v.verdict
                    ));
                }
                ok.then(|| serde_json::to_value(v).unwrap_or(Value::Null))
            });
    let rollback: Option<Value> =
        record_doc::<_, _, docs::RollbackDoc>(ctx, "rollback", docs::ROLLBACK, &mut unknown)
            .await
            .and_then(|r| {
                let ok = r.schema == docs::ROLLBACK_SCHEMA
                    && matches!(
                        r.outcome.as_str(),
                        "restored" | "already_as_before" | "nothing_applied" | "refused"
                    );
                if !ok {
                    unknown.push(format!(
                        "rollback/{} is a '{}' with outcome '{}', not one this step writes",
                        docs::ROLLBACK,
                        r.schema,
                        r.outcome
                    ));
                }
                ok.then(|| serde_json::to_value(r).unwrap_or(Value::Null))
            });
    let rollback_writes: Option<docs::WriteLog> =
        record_doc(ctx, "rollback", docs::TOUCHED, &mut unknown).await;

    // A second attempt that would not start over the first's log: its
    // marker (one that cannot be read is unknown, above all else), and why
    // it refused, in words that follow its `kind`.
    let mut retry_refused = serde_json::Map::new();
    let mut retried = |task: &'static str, bytes: Option<Vec<u8>>| {
        let Some(bytes) = bytes else {
            return false;
        };
        let kind = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| v.get("kind").and_then(Value::as_str).map(str::to_string));
        let says = match kind.as_deref() {
            Some(docs::RETRY_EARLIER_ATTEMPT) => format!(
                "a second attempt of {task} found the first's write log, with writes in it, \
                 and did not start over it: the first's log stands"
            ),
            Some(docs::RETRY_LOG_UNREADABLE) => format!(
                "a second attempt of {task} could not read the write log it found, and did not \
                 start over it: what the first attempt wrote is not known"
            ),
            _ => format!("a second attempt of {task} refused to start, for a reason not said"),
        };
        retry_refused.insert(
            task.to_string(),
            serde_json::json!({ "kind": kind, "says": says }),
        );
        true
    };
    let apply_bytes = record_read(ctx, "apply", docs::RETRY_REFUSED, &mut unknown).await;
    let apply_retried = retried("apply", apply_bytes);
    let rollback_bytes = record_read(ctx, "rollback", docs::RETRY_REFUSED, &mut unknown).await;
    let rollback_retried = retried("rollback", rollback_bytes);

    let verdict_pass = verdict.as_ref().and_then(|v| str_at(v, "/verdict")) == Some("pass");
    let rb_outcome = rollback
        .as_ref()
        .and_then(|r| str_at(r, "/outcome"))
        .map(str::to_string);
    let rb_proven = matches!(
        rb_outcome.as_deref(),
        Some("restored" | "already_as_before")
    );
    let drift_refused = drift.as_ref().and_then(|d| str_at(d, "/outcome")) == Some("refused");
    let (outcome, quarantine) = if !unknown.is_empty() {
        // What the run left could not all be read: what it did is not
        // known, and a missing read is never "nothing happened".
        ("uncertain", true)
    } else if plan_bytes.is_none() {
        // No plan in this run; but an apply or rollback log that shows a
        // write reached (or may have reached) the cluster is evidence
        // enough to quarantine, and so is a second attempt's marker (an
        // earlier attempt's log, or one that could not be read: not known).
        // So is a drift check that cleared apply where apply left no log:
        // apply may have run, and its log be lost.
        let cleared = drift.as_ref().and_then(|d| str_at(d, "/outcome")) == Some("ok");
        // And a rollback that refused (the target changed by another, to
        // be quarantined) says so whatever else is missing.
        (
            "plan_not_loaded",
            apply_retried
                || rollback_retried
                || rb_outcome.as_deref() == Some("refused")
                || (cleared && applied.is_none())
                || [&applied, &rollback_writes]
                    .iter()
                    .any(|l| l.as_ref().is_some_and(|l| l.maybe_written())),
        )
    } else if rollback_writes.as_ref().is_some_and(|l| l.uncertain())
        || rb_outcome.as_deref() == Some("refused")
        || (rollback_retried && !rb_proven)
    {
        ("rollback_failed", true)
    } else if rb_proven {
        // The target's fields are as before, which says nothing of what
        // else apply did (a drain's evictions): only a readable apply log
        // with every write's outcome known clears the quarantine. A
        // missing log, or one with a write uncertain, does not.
        (
            "rolled_back",
            applied.as_ref().is_none_or(|l| l.uncertain()),
        )
    } else if apply_retried && rb_outcome.as_deref() != Some("nothing_applied") {
        // The first attempt's log stands, and the run did not finish what
        // it set out: only the cluster says where the target is, and no
        // rollback judged it (`nothing_applied` is one that did: the
        // target as planned, and no write in the log).
        ("uncertain", true)
    } else if let Some(log) = applied.as_ref().filter(|l| l.maybe_written()) {
        if log.uncertain() {
            ("uncertain", true)
        } else if verdict_pass && log.complete {
            ("succeeded", false)
        } else {
            // Written, and neither verified nor rolled back: what the run
            // left is not known to be right.
            ("uncertain", true)
        }
    } else if applied.is_none() && drift.as_ref().and_then(|d| str_at(d, "/outcome")) == Some("ok")
    {
        // Cleared to apply, and no log: `apply` puts its log before
        // anything else, so either it never started or its log is lost.
        // Which, this task cannot tell; a missing log is never "nothing
        // written" (AGENT-ACTUATOR.md §8.1, A4).
        ("uncertain", true)
    } else if drift_refused {
        ("refused", false)
    } else {
        ("not_applied", false)
    };
    // Pods a drain evicted stay evicted whatever the rollback did: an
    // uncordon brings none back.
    let evicted_irreversibly = applied
        .as_ref()
        .map(|l| {
            l.writes
                .iter()
                .filter(|e| e.call == "evict" && e.state == docs::WriteState::Completed)
                .count() as u64
        })
        .filter(|n| *n > 0 && rb_outcome.is_some());
    let record = docs::Record {
        schema: docs::RECORD_SCHEMA.to_string(),
        unknown,
        evicted_irreversibly,
        retry_refused: (!retry_refused.is_empty()).then_some(Value::Object(retry_refused)),
        workflow: w.workflow.clone().unwrap_or_default(),
        intent: w.intent.clone(),
        class: w.class,
        target: w.target.clone(),
        plan: plan_doc,
        approval,
        drift: opt(drift),
        apply: opt(applied.map(|l| serde_json::to_value(l).unwrap_or(Value::Null))),
        verify: opt(verdict),
        rollback: json!({ "outcome": rb_outcome, "doc": rollback, "writes": rollback_writes }),
        outcome: outcome.to_string(),
        quarantine,
        recorded_at: now(),
    };
    ctx.write_doc(docs::RECORD, &record).await?;
    Ok(json!({ "outcome": outcome, "quarantine": quarantine }))
}
