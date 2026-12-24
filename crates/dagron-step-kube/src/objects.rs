//! What the step reads off a Kubernetes object: the fields a class may
//! change, whether a rollout is done, and which of a node's pods a drain
//! evicts.

use serde_json::{json, Value};

use crate::json::{int_at, str_at};
use crate::with::{Class, Kind};

/// The annotation `kubectl rollout restart` sets on the pod template.
pub const RESTART_ANNOTATION: &str = "kubectl.kubernetes.io/restartedAt";
/// The revision the Deployment controller writes on a Deployment and its
/// ReplicaSets.
pub const REVISION_ANNOTATION: &str = "deployment.kubernetes.io/revision";
/// The label the Deployment controller adds to a ReplicaSet's template.
pub const POD_TEMPLATE_HASH: &str = "pod-template-hash";
/// The annotation the kubelet puts on a static pod's mirror.
pub const MIRROR_ANNOTATION: &str = "kubernetes.io/config.mirror";

/// `spec.replicas`, which Kubernetes defaults to 1.
pub fn replicas(obj: &Value) -> i64 {
    int_at(obj, "/spec/replicas").unwrap_or(1)
}

pub fn uid(obj: &Value) -> Option<String> {
    str_at(obj, "/metadata/uid").map(str::to_string)
}

pub fn resource_version(obj: &Value) -> Option<String> {
    str_at(obj, "/metadata/resourceVersion").map(str::to_string)
}

pub fn generation(obj: &Value) -> Option<i64> {
    int_at(obj, "/metadata/generation")
}

pub fn name(obj: &Value) -> String {
    str_at(obj, "/metadata/name")
        .unwrap_or_default()
        .to_string()
}

pub fn namespace(obj: &Value) -> Option<String> {
    str_at(obj, "/metadata/namespace").map(str::to_string)
}

/// A Deployment's or ReplicaSet's revision.
pub fn revision(obj: &Value) -> Option<i64> {
    obj.pointer("/metadata/annotations")
        .and_then(|a| a.get(REVISION_ANNOTATION))
        .and_then(Value::as_str)
        .and_then(|r| r.parse().ok())
}

/// The pod template's restart annotation, `null` where there is none.
pub fn restarted_at(obj: &Value) -> Value {
    obj.pointer("/spec/template/metadata/annotations")
        .and_then(|a| a.get(RESTART_ANNOTATION))
        .cloned()
        .unwrap_or(Value::Null)
}

/// A pod template as compared across a Deployment and its ReplicaSets: the
/// ReplicaSet's carries the `pod-template-hash` label, which the
/// Deployment's does not.
pub fn template(obj: &Value) -> Value {
    let mut t = obj
        .pointer("/spec/template")
        .cloned()
        .unwrap_or(Value::Null);
    if let Some(labels) = t
        .pointer_mut("/metadata/labels")
        .and_then(Value::as_object_mut)
    {
        labels.remove(POD_TEMPLATE_HASH);
    }
    t
}

/// The fields of an object the class may change, and nothing else: what the
/// field digest is taken over, and what a rollback restores.
pub fn class_fields(class: Class, obj: &Value) -> Value {
    match class {
        Class::Scale => json!({ "replicas": replicas(obj) }),
        Class::Restart => json!({ "restartedAt": restarted_at(obj) }),
        Class::Rollback => json!({ "template": template(obj) }),
        // `spec.unschedulable` alone, the one field a drain writes. Not the
        // taints: the node lifecycle controller and the kubelet add and take
        // away `node.kubernetes.io/not-ready`, `unreachable` and the
        // `*-pressure` taints on their own, most of all in the incident a
        // drain is for, and counting them would call that drift, fail a
        // verify and refuse the uncordon.
        Class::CordonDrain => json!({
            "unschedulable": obj.pointer("/spec/unschedulable").and_then(Value::as_bool).unwrap_or(false),
        }),
    }
}

/// Whether a rollout of `obj` has finished, as `kubectl rollout status`
/// judges it, with what it saw.
pub fn rollout_complete(kind: Kind, obj: &Value) -> (bool, String) {
    let gen = generation(obj).unwrap_or(0);
    let observed = int_at(obj, "/status/observedGeneration").unwrap_or(0);
    if observed < gen {
        return (
            false,
            format!("the controller has seen generation {observed} of {gen}"),
        );
    }
    let s = |p: &str| int_at(obj, &format!("/status/{p}")).unwrap_or(0);
    match kind {
        Kind::Deployment => {
            let want = replicas(obj);
            let (updated, total, available) =
                (s("updatedReplicas"), s("replicas"), s("availableReplicas"));
            let ok = updated == want && total == updated && available == updated;
            (
                ok,
                format!("{updated} of {want} updated, {total} in all, {available} available"),
            )
        }
        Kind::StatefulSet => {
            let want = replicas(obj);
            let ready = s("readyReplicas");
            let updated = s("updatedReplicas");
            let partition =
                int_at(obj, "/spec/updateStrategy/rollingUpdate/partition").unwrap_or(0);
            let revisions_done = if partition > 0 {
                updated >= want - partition
            } else {
                let cur = str_at(obj, "/status/currentRevision");
                let upd = str_at(obj, "/status/updateRevision");
                upd.is_none() || cur == upd
            };
            (
                ready == want && revisions_done,
                format!("{ready} of {want} ready, {updated} updated"),
            )
        }
        Kind::DaemonSet => {
            let want = s("desiredNumberScheduled");
            let updated = s("updatedNumberScheduled");
            let available = s("numberAvailable");
            (
                updated == want && available == want,
                format!("{updated} of {want} updated, {available} available"),
            )
        }
        Kind::Node => (true, "a node has no rollout".to_string()),
    }
}

/// Ready replicas, and how many are wanted, of a workload.
pub fn ready_and_desired(kind: Kind, obj: &Value) -> (i64, i64) {
    match kind {
        Kind::DaemonSet => (
            int_at(obj, "/status/numberReady").unwrap_or(0),
            int_at(obj, "/status/desiredNumberScheduled").unwrap_or(0),
        ),
        _ => (
            int_at(obj, "/status/readyReplicas").unwrap_or(0),
            replicas(obj),
        ),
    }
}

/// Whether a node is Ready.
pub fn node_ready(node: &Value) -> bool {
    node.pointer("/status/conditions")
        .and_then(Value::as_array)
        .is_some_and(|cs| {
            cs.iter().any(|c| {
                str_at(c, "/type") == Some("Ready") && str_at(c, "/status") == Some("True")
            })
        })
}

/// Whether a node takes new pods.
pub fn node_schedulable(node: &Value) -> bool {
    !node
        .pointer("/spec/unschedulable")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// The namespaces a drain evicts no pod in, whatever the chart's
/// `actions.admissionPolicy.excludedNamespaces` adds.
pub const EXCLUDED_NAMESPACES: &[&str] = &["kube-system"];

/// What a drain does with one pod of the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodFate {
    /// Evicted through the Eviction API.
    Evict,
    /// Left: a DaemonSet's pod, which its controller would put back.
    SkipDaemonSet,
    /// Left: the mirror of a static pod, which the kubelet owns.
    SkipMirror,
    /// Left: a pod that has ended.
    SkipFinished,
    /// Left: a pod already being deleted (its `deletionTimestamp` set),
    /// which ends in its own grace period, managed or not.
    SkipTerminating,
    /// Left: a pod in a namespace a drain never empties
    /// ([`EXCLUDED_NAMESPACES`]: `kube-system`), as a DaemonSet's pod is.
    /// The chart's admission policy denies the drain account any eviction
    /// there; the compiled task is not told the chart's list, so the step
    /// holds this one itself.
    SkipExcludedNamespace,
    /// Refused: a pod with storage that lives and dies with it (an
    /// `emptyDir`, or a generic ephemeral volume, whose claim is deleted
    /// with the pod), whose data an eviction loses.
    RefuseLocalStorage,
    /// Refused: a pod no controller owns, which nothing would start again.
    RefuseUnmanaged,
}

impl PodFate {
    pub fn as_str(self) -> &'static str {
        match self {
            PodFate::Evict => "evict",
            PodFate::SkipDaemonSet => "skip_daemonset",
            PodFate::SkipMirror => "skip_mirror",
            PodFate::SkipFinished => "skip_finished",
            PodFate::SkipTerminating => "skip_terminating",
            PodFate::SkipExcludedNamespace => "skip_excluded_namespace",
            PodFate::RefuseLocalStorage => "refuse_local_storage",
            PodFate::RefuseUnmanaged => "refuse_unmanaged",
        }
    }

    pub fn refused(self) -> bool {
        matches!(self, PodFate::RefuseLocalStorage | PodFate::RefuseUnmanaged)
    }
}

/// Whether an object is being deleted (`metadata.deletionTimestamp` set):
/// for a pod, terminating in its grace period.
pub fn terminating(obj: &Value) -> bool {
    obj.pointer("/metadata/deletionTimestamp")
        .is_some_and(|t| !t.is_null())
}

/// A pod's controller, as `{kind, name, uid}` of its controller owner
/// reference; `null` where none is the controller.
pub fn controller(pod: &Value) -> Value {
    pod.pointer("/metadata/ownerReferences")
        .and_then(Value::as_array)
        .and_then(|o| {
            o.iter()
                .find(|r| r.get("controller").and_then(Value::as_bool) == Some(true))
        })
        .map(|c| json!({ "kind": c.get("kind"), "name": c.get("name"), "uid": c.get("uid") }))
        .unwrap_or(Value::Null)
}

/// What a drain does with `pod`.
pub fn pod_fate(pod: &Value, allow_local_storage: bool) -> PodFate {
    if matches!(str_at(pod, "/status/phase"), Some("Succeeded" | "Failed")) {
        return PodFate::SkipFinished;
    }
    // Before its owner and volumes are judged: a pod being deleted is not
    // one a drain evicts or refuses, whoever owns it.
    if terminating(pod) {
        return PodFate::SkipTerminating;
    }
    if pod
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(MIRROR_ANNOTATION))
        .is_some()
    {
        return PodFate::SkipMirror;
    }
    let controller = pod
        .pointer("/metadata/ownerReferences")
        .and_then(Value::as_array)
        .and_then(|o| {
            o.iter()
                .find(|r| r.get("controller").and_then(Value::as_bool) == Some(true))
        });
    let kind = controller.and_then(|c| str_at(c, "/kind"));
    if kind == Some("DaemonSet") {
        return PodFate::SkipDaemonSet;
    }
    // Before its owner and volumes are judged, as a DaemonSet's pod: the
    // cluster's own namespaces are not a drain's to empty.
    if namespace(pod).is_some_and(|ns| EXCLUDED_NAMESPACES.contains(&ns.as_str())) {
        return PodFate::SkipExcludedNamespace;
    }
    if kind.is_none() {
        return PodFate::RefuseUnmanaged;
    }
    // Storage of the pod's own lifetime: an `emptyDir`, or a generic
    // ephemeral volume (`ephemeral`), whose PersistentVolumeClaim the pod
    // owns and is deleted with it. A claim named by `persistentVolumeClaim`
    // outlives the pod, and does not count.
    let pod_storage = pod
        .pointer("/spec/volumes")
        .and_then(Value::as_array)
        .is_some_and(|vs| {
            vs.iter()
                .any(|v| v.get("emptyDir").is_some() || v.get("ephemeral").is_some())
        });
    if pod_storage && !allow_local_storage {
        return PodFate::RefuseLocalStorage;
    }
    PodFate::Evict
}

/// `namespace/name` of a namespaced object.
pub fn key(obj: &Value) -> String {
    format!("{}/{}", namespace(obj).unwrap_or_default(), name(obj))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deployment_s_rollout_is_done_when_every_replica_is_new_and_available() {
        let d = |gen: i64, og: i64, upd: i64, total: i64, avail: i64| {
            json!({"metadata": {"generation": gen}, "spec": {"replicas": 3},
                   "status": {"observedGeneration": og, "updatedReplicas": upd, "replicas": total, "availableReplicas": avail}})
        };
        assert!(rollout_complete(Kind::Deployment, &d(2, 2, 3, 3, 3)).0);
        assert!(
            !rollout_complete(Kind::Deployment, &d(3, 2, 3, 3, 3)).0,
            "not seen yet"
        );
        assert!(
            !rollout_complete(Kind::Deployment, &d(2, 2, 3, 4, 3)).0,
            "an old pod left"
        );
        assert!(!rollout_complete(Kind::Deployment, &d(2, 2, 2, 3, 3)).0);
        assert!(!rollout_complete(Kind::Deployment, &d(2, 2, 3, 3, 2)).0);
    }

    #[test]
    fn a_statefulset_and_a_daemonset_are_judged_by_their_own_status() {
        let sts = json!({"metadata": {"generation": 1}, "spec": {"replicas": 2},
            "status": {"observedGeneration": 1, "readyReplicas": 2, "updatedReplicas": 2,
                       "currentRevision": "a", "updateRevision": "a"}});
        assert!(rollout_complete(Kind::StatefulSet, &sts).0);
        let mut moving = sts.clone();
        moving["status"]["updateRevision"] = json!("b");
        assert!(!rollout_complete(Kind::StatefulSet, &moving).0);
        let ds = json!({"metadata": {"generation": 4}, "status": {"observedGeneration": 4,
            "desiredNumberScheduled": 3, "updatedNumberScheduled": 3, "numberAvailable": 3, "numberReady": 3}});
        assert!(rollout_complete(Kind::DaemonSet, &ds).0);
        assert_eq!(ready_and_desired(Kind::DaemonSet, &ds), (3, 3));
    }

    #[test]
    fn a_drain_evicts_only_controlled_pods_and_refuses_what_it_would_lose() {
        let owned = |kind: &str| json!([{"kind": kind, "name": "x", "controller": true}]);
        let pod = |owners: Value, volumes: Value| json!({"metadata": {"name": "p", "ownerReferences": owners}, "spec": {"volumes": volumes}, "status": {"phase": "Running"}});
        assert_eq!(
            pod_fate(&pod(owned("ReplicaSet"), json!([])), false),
            PodFate::Evict
        );
        assert_eq!(
            pod_fate(&pod(owned("DaemonSet"), json!([])), false),
            PodFate::SkipDaemonSet
        );
        assert_eq!(
            pod_fate(&pod(json!([]), json!([])), false),
            PodFate::RefuseUnmanaged
        );
        let scratch = json!([{"name": "tmp", "emptyDir": {}}]);
        assert_eq!(
            pod_fate(&pod(owned("ReplicaSet"), scratch.clone()), false),
            PodFate::RefuseLocalStorage
        );
        assert_eq!(
            pod_fate(&pod(owned("ReplicaSet"), scratch), true),
            PodFate::Evict
        );
        let mut done = pod(json!([]), json!([]));
        done["status"]["phase"] = json!("Succeeded");
        assert_eq!(pod_fate(&done, false), PodFate::SkipFinished);
        let mut mirror = pod(json!([]), json!([]));
        mirror["metadata"]["annotations"] = json!({MIRROR_ANNOTATION: "abc"});
        assert_eq!(pod_fate(&mirror, false), PodFate::SkipMirror);
    }

    #[test]
    fn a_node_s_fields_are_unschedulable_alone() {
        let node = json!({"spec": {"unschedulable": true, "taints": [
            {"key": "node.kubernetes.io/unschedulable", "effect": "NoSchedule"},
            {"key": "node.kubernetes.io/not-ready", "effect": "NoExecute"},
            {"key": "dedicated", "value": "gpu", "effect": "NoSchedule"}]}});
        assert_eq!(
            class_fields(Class::CordonDrain, &node),
            json!({"unschedulable": true})
        );
        assert_eq!(
            class_fields(Class::CordonDrain, &json!({"spec": {}})),
            json!({"unschedulable": false})
        );
    }
}
