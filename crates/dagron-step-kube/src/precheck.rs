//! The preconditions (`check`) and the checks after apply (`verify`), by the
//! names the classes declare (`dagron-core`'s `action.rs`, `ClassDef`).

use anyhow::Result;
use serde_json::Value;

use crate::artifacts::Artifacts;
use crate::cluster::{Cluster, Res};
use crate::ctx::Ctx;
use crate::docs::CheckResult;
use crate::json::{int_at, selects, str_at};
use crate::objects::{self, PodFate};
use crate::with::{Inputs, Kind};

fn result(name: &str, ok: bool, detail: impl Into<String>) -> CheckResult {
    CheckResult {
        name: name.to_string(),
        ok,
        detail: detail.into(),
    }
}

/// The ReplicaSets a Deployment owns, by revision: those whose controller
/// owner reference is the Deployment, by its uid. A reference that only
/// names it, or is not the controller, is not ownership. Verify's
/// `on_target_revision` reads through this too.
pub async fn replica_sets<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    deployment: &Value,
) -> Result<Vec<Value>> {
    let ns = objects::namespace(deployment);
    let Some(uid) = objects::uid(deployment) else {
        return Ok(Vec::new());
    };
    // Only the ReplicaSets the Deployment's selector matches (its owned ones
    // carry its template's labels): a namespace of many workloads is not
    // read whole. A selector with matchExpressions, which a label selector
    // string here does not carry, reads the namespace's.
    let match_labels = deployment
        .pointer("/spec/selector/matchLabels")
        .and_then(Value::as_object)
        .filter(|_| {
            deployment
                .pointer("/spec/selector/matchExpressions")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
        })
        .filter(|m| !m.is_empty())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| format!("{k}={v}")))
                .collect::<Vec<_>>()
                .join(",")
        });
    let all = match match_labels {
        Some(selector) => {
            ctx.list_labelled(Res::ReplicaSet, ns.as_deref(), &selector)
                .await?
        }
        None => ctx.list(Res::ReplicaSet, ns.as_deref(), None).await?,
    };
    Ok(all
        .into_iter()
        .filter(|rs| {
            rs.pointer("/metadata/ownerReferences")
                .and_then(Value::as_array)
                .is_some_and(|o| {
                    o.iter().any(|r| {
                        str_at(r, "/uid") == Some(uid.as_str())
                            && r.get("controller").and_then(Value::as_bool) == Some(true)
                    })
                })
        })
        .collect())
}

/// The ReplicaSet a rollback goes to: of the revision asked for, or the
/// newest before the current; with why not where there is none.
pub async fn target_replica_set<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    deployment: &Value,
    revision: Option<i64>,
) -> Result<std::result::Result<Value, String>> {
    let current = objects::revision(deployment);
    let sets = replica_sets(ctx, deployment).await?;
    let found = match revision {
        Some(r) => sets.into_iter().find(|rs| objects::revision(rs) == Some(r)),
        None => sets
            .into_iter()
            .filter(|rs| objects::revision(rs).is_some_and(|r| current.is_none_or(|c| r < c)))
            .max_by_key(|rs| objects::revision(rs).unwrap_or(0)),
    };
    let Some(rs) = found else {
        return Ok(Err(match revision {
            Some(r) => format!(
                "no ReplicaSet of revision {r} is kept (revisionHistoryLimit may have pruned it)"
            ),
            None => format!("no revision before the current ({current:?}) is kept"),
        }));
    };
    if objects::revision(&rs) == current {
        return Ok(Err(format!("revision {current:?} is the current one")));
    }
    Ok(Ok(rs))
}

/// The PodDisruptionBudgets of `ns` (all, with `None`) that select pods
/// labelled `labels`.
fn budgets_for(all: &[Value], ns: Option<&str>, labels: Option<&Value>) -> Vec<Value> {
    all.iter()
        .filter(|p| ns.is_none() || objects::namespace(p).as_deref() == ns)
        .filter(|p| selects(p.pointer("/spec/selector"), labels))
        .cloned()
        .collect()
}

/// What a drain would do with each pod on `node`.
pub async fn node_pods<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    node: &str,
    allow_local_storage: bool,
) -> Result<Vec<(Value, PodFate)>> {
    let pods = ctx
        .list(Res::Pod, None, Some(&format!("spec.nodeName={node}")))
        .await?;
    Ok(pods
        .into_iter()
        .map(|p| {
            let fate = objects::pod_fate(&p, allow_local_storage);
            (p, fate)
        })
        .collect())
}

/// Each budget that covers a pod to evict, with how many of its pods are on
/// the node: `(budget, pods on the node)`.
pub async fn budgets_touched<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    evict: &[&Value],
) -> Result<Vec<(Value, usize)>> {
    let all = ctx.list(Res::PodDisruptionBudget, None, None).await?;
    let mut touched: Vec<(Value, usize)> = Vec::new();
    for pod in evict {
        let ns = objects::namespace(pod);
        for b in budgets_for(
            &all,
            Some(ns.as_deref().unwrap_or_default()),
            pod.pointer("/metadata/labels"),
        ) {
            match touched
                .iter_mut()
                .find(|(t, _)| objects::key(t) == objects::key(&b))
            {
                Some((_, n)) => *n += 1,
                None => touched.push((b, 1)),
            }
        }
    }
    Ok(touched)
}

/// Run one precondition against the live object.
pub async fn precondition<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    name: &str,
    inputs: &Inputs,
    live: &Value,
) -> Result<CheckResult> {
    let o = &inputs.object;
    let ns = o.namespace.as_deref();
    Ok(match name {
        // The live object is there and is the one the snapshot read: the
        // caller has checked both before any precondition runs.
        "object_exists" => result(
            name,
            true,
            format!(
                "{o} exists (uid {})",
                objects::uid(live).unwrap_or_default()
            ),
        ),
        "not_paused" => {
            let paused = o.kind == Kind::Deployment
                && live.pointer("/spec/paused").and_then(Value::as_bool) == Some(true);
            result(
                name,
                !paused,
                if paused {
                    "its rollout is paused (spec.paused)"
                } else {
                    "its rollout is not paused"
                },
            )
        }
        "hpa_absent_or_within" => {
            let want = inputs.replicas.unwrap_or(0);
            let hpas = ctx.list(Res::HorizontalPodAutoscaler, ns, None).await?;
            let mine: Vec<&Value> = hpas
                .iter()
                .filter(|h| {
                    str_at(h, "/spec/scaleTargetRef/kind") == Some(o.kind.as_str())
                        && str_at(h, "/spec/scaleTargetRef/name") == Some(o.name.as_str())
                })
                .collect();
            if mine.is_empty() {
                result(name, true, "no HorizontalPodAutoscaler scales it")
            } else {
                // Every one that scales it (two is a misconfiguration, but
                // each would act): the scale must sit within each range.
                let ranges: Vec<(String, i64, i64)> = mine
                    .iter()
                    .map(|h| {
                        (
                            objects::name(h),
                            int_at(h, "/spec/minReplicas").unwrap_or(1),
                            int_at(h, "/spec/maxReplicas").unwrap_or(i64::MAX),
                        )
                    })
                    .collect();
                let ok = ranges.iter().all(|(_, lo, hi)| (*lo..=*hi).contains(&want));
                let said: Vec<String> = ranges
                    .iter()
                    .map(|(n, lo, hi)| {
                        format!("the HorizontalPodAutoscaler {n} keeps it within {lo}..{hi}")
                    })
                    .collect();
                result(
                    name,
                    ok,
                    format!("{}, and the plan sets {want}", said.join("; ")),
                )
            }
        }
        "pdb_headroom" => {
            let all = ctx.list(Res::PodDisruptionBudget, ns, None).await?;
            let labels = live.pointer("/spec/template/metadata/labels");
            let budgets = budgets_for(&all, ns, labels);
            let short: Vec<String> = budgets
                .iter()
                .filter(|b| int_at(b, "/status/disruptionsAllowed").unwrap_or(0) < 1)
                .map(objects::name)
                .collect();
            if budgets.is_empty() {
                result(name, true, "no PodDisruptionBudget covers its pods")
            } else if short.is_empty() {
                result(
                    name,
                    true,
                    format!(
                        "{} PodDisruptionBudget(s) allow a disruption now",
                        budgets.len()
                    ),
                )
            } else {
                result(
                    name,
                    false,
                    format!("no disruption is allowed now by: {}", short.join(", ")),
                )
            }
        }
        "revision_exists" => match target_replica_set(ctx, live, inputs.revision).await? {
            Ok(rs) => result(
                name,
                true,
                format!(
                    "revision {} is kept, as ReplicaSet {}",
                    objects::revision(&rs).unwrap_or(0),
                    objects::name(&rs)
                ),
            ),
            Err(why) => result(name, false, why),
        },
        "pdbs_allow_eviction" => {
            let pods = node_pods(ctx, &o.name, inputs.allow_local_storage).await?;
            let evict: Vec<&Value> = pods
                .iter()
                .filter(|(_, f)| *f == PodFate::Evict)
                .map(|(p, _)| p)
                .collect();
            let touched = budgets_touched(ctx, &evict).await?;
            let blocked: Vec<String> = touched
                .iter()
                .filter(|(b, _)| int_at(b, "/status/disruptionsAllowed").unwrap_or(0) < 1)
                .map(|(b, n)| format!("{} ({n} of its pods on the node)", objects::key(b)))
                .collect();
            result(
                name,
                blocked.is_empty(),
                if blocked.is_empty() {
                    format!("{} PodDisruptionBudget(s) cover the node's pods, each allowing a disruption", touched.len())
                } else {
                    format!(
                        "these allow no disruption now, so the drain would wait on them: {}",
                        blocked.join(", ")
                    )
                },
            )
        }
        "not_last_ready_node" => {
            let nodes = ctx.list(Res::Node, None, None).await?;
            let others = nodes
                .iter()
                .filter(|n| {
                    objects::name(n) != o.name
                        && objects::node_ready(n)
                        && objects::node_schedulable(n)
                })
                .count();
            result(
                name,
                others > 0,
                format!("{others} other node(s) are Ready and schedulable"),
            )
        }
        other => result(other, false, "this step does not know the precondition"),
    })
}

/// Run one check after apply against the live object.
pub async fn check<C: Cluster, A: Artifacts>(
    ctx: &Ctx<'_, C, A>,
    name: &str,
    inputs: &Inputs,
    plan: &crate::docs::Plan,
    live: Option<&Value>,
) -> Result<CheckResult> {
    let o = &inputs.object;
    let Some(live) = live else {
        return Ok(result(name, false, format!("{o} is gone")));
    };
    Ok(match name {
        "rollout_complete" => {
            let (ok, detail) = objects::rollout_complete(o.kind, live);
            result(name, ok, detail)
        }
        "ready_replicas_eq_target" => {
            let want = plan
                .change
                .get("replicas")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let (ready, desired) = objects::ready_and_desired(o.kind, live);
            result(
                name,
                ready == want && desired == want,
                format!("{ready} ready, {desired} wanted, the plan set {want}"),
            )
        }
        "ready_replicas_eq_desired" => {
            // Ready counts taken before the controller has seen the restart
            // (or while old pods are still the ready ones) say nothing of
            // it: the rollout of the applied generation must be complete as
            // well, whether or not the workflow lists `rollout_complete`.
            let (ready, desired) = objects::ready_and_desired(o.kind, live);
            let (rolled, rollout) = objects::rollout_complete(o.kind, live);
            result(
                name,
                rolled && ready == desired,
                format!("{ready} ready of {desired}; {rollout}"),
            )
        }
        "on_target_revision" => {
            let want_uid = plan
                .change
                .pointer("/replica_set/uid")
                .and_then(Value::as_str);
            let current = objects::revision(live);
            let sets = replica_sets(ctx, live).await?;
            let target = sets
                .iter()
                .find(|rs| objects::uid(rs).as_deref() == want_uid);
            match target {
                Some(rs) if objects::revision(rs) == current && current.is_some() => result(
                    name,
                    true,
                    format!(
                        "ReplicaSet {} is the current one (revision {})",
                        objects::name(rs),
                        current.unwrap_or(0)
                    ),
                ),
                Some(rs) => result(
                    name,
                    false,
                    format!(
                        "ReplicaSet {} is revision {:?}, the Deployment {current:?}",
                        objects::name(rs),
                        objects::revision(rs)
                    ),
                ),
                None => result(name, false, "the ReplicaSet of the target revision is gone"),
            }
        }
        "node_unschedulable" => {
            let ok = !objects::node_schedulable(live);
            result(
                name,
                ok,
                if ok {
                    "the node is cordoned"
                } else {
                    "the node takes new pods"
                },
            )
        }
        "no_evictable_pods" => {
            let pods = node_pods(ctx, &o.name, true).await?;
            // A pod terminating (deletionTimestamp set) is on its way out,
            // in its own grace period: not one left to evict.
            let left: Vec<String> = pods
                .iter()
                .filter(|(_, f)| *f == PodFate::Evict || f.refused())
                .filter(|(p, _)| !objects::terminating(p))
                .map(|(p, _)| objects::key(p))
                .collect();
            result(
                name,
                left.is_empty(),
                if left.is_empty() {
                    "no pod a drain evicts is on the node".to_string()
                } else {
                    format!("still on the node: {}", left.join(", "))
                },
            )
        }
        other => result(other, false, "this step does not know the check"),
    })
}
