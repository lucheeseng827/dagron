//! The step's view of the cluster: the few calls its operations make, on
//! objects as raw JSON.
//!
//! Raw JSON, not typed structs, on purpose: a typed object drops every field
//! its version of the API does not know, and a write built from one would
//! drop them on the server too. Every write here is a merge patch of the
//! fields the class changes and nothing else, so a field the step has never
//! heard of is never touched.
//!
//! [`Cluster`] is a trait so each operation can be tested against a fake
//! (`crate::fake`), and so the calls an operation makes are a list the RBAC
//! of its class is checked against ([`crate::rbac`]).

use std::fmt;

use serde_json::Value;

/// What every field manager of the step starts with.
pub const FIELD_MANAGER: &str = "dagron-action";

/// The field manager an intent's writes are made under:
/// `dagron-action-<16 hex digits of its sha256>`, one per intent and within
/// the API server's 128 characters. The object's `managedFields` then say
/// whether a field is still this intent's: a later `kubectl cordon` (manager
/// `kubectl-cordon`) that changed it takes it over, and a rollback leaves
/// such a field alone.
pub fn field_manager(intent: &str) -> String {
    format!(
        "{FIELD_MANAGER}-{}",
        &crate::json::sha256_hex(intent.as_bytes())[..16]
    )
}

/// The JSON pointer, in a `managedFields` entry's `fieldsV1`, of a field at
/// `path` (`["spec", "replicas"]` is `/f:spec/f:replicas`).
fn fields_pointer(path: &[&str]) -> String {
    path.iter()
        .map(|p| format!("/f:{}", p.replace('~', "~0").replace('/', "~1")))
        .collect()
}

/// Whether the field at `path` of `obj` is still `manager`'s alone, by
/// the object's `managedFields`: `manager` lists it, and no other manager
/// does. With `subtree` (a pod template, of whose fields others own the
/// ones this intent did not change), the others counted are only those
/// that wrote anything under `path` at or after this intent's last write.
/// An update that changes a field takes it over; one that writes a field's
/// own value through server-side apply shares it. Either way it is no
/// longer this intent's alone.
pub fn still_ours(obj: &Value, manager: &str, path: &[&str], subtree: bool) -> bool {
    let at = fields_pointer(path);
    let Some(entries) = obj
        .pointer("/metadata/managedFields")
        .and_then(Value::as_array)
    else {
        return false;
    };
    let lists = |e: &&Value| e.pointer(&format!("/fieldsV1{at}")).is_some();
    let time = |e: &Value| {
        e.get("time")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let ours: Vec<&Value> = entries
        .iter()
        .filter(|e| e.get("manager").and_then(Value::as_str) == Some(manager))
        .filter(lists)
        .collect();
    let Some(our_time) = ours.iter().map(|e| time(e)).max() else {
        return false;
    };
    !entries
        .iter()
        .filter(|e| e.get("manager").and_then(Value::as_str) != Some(manager))
        .filter(lists)
        .any(|e| !subtree || time(e) >= our_time)
}

/// The field a class writes, whose ownership a rollback checks, and
/// whether it is a subtree (the template, of which others own the rest).
pub fn class_field(class: crate::with::Class) -> (&'static [&'static str], bool) {
    use crate::with::Class;
    match class {
        Class::Scale => (&["spec", "replicas"], false),
        Class::Restart => (
            &[
                "spec",
                "template",
                "metadata",
                "annotations",
                crate::objects::RESTART_ANNOTATION,
            ],
            false,
        ),
        Class::Rollback => (&["spec", "template"], true),
        Class::CordonDrain => (&["spec", "unschedulable"], false),
    }
}

/// The kinds of object the step reads or writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Res {
    Deployment,
    StatefulSet,
    DaemonSet,
    ReplicaSet,
    Node,
    Pod,
    PodDisruptionBudget,
    HorizontalPodAutoscaler,
}

impl Res {
    /// The API group, as RBAC names it.
    pub fn group(self) -> &'static str {
        match self {
            Res::Deployment | Res::StatefulSet | Res::DaemonSet | Res::ReplicaSet => "apps",
            Res::Node | Res::Pod => "",
            Res::PodDisruptionBudget => "policy",
            Res::HorizontalPodAutoscaler => "autoscaling",
        }
    }

    /// The resource, as RBAC names it.
    pub fn plural(self) -> &'static str {
        match self {
            Res::Deployment => "deployments",
            Res::StatefulSet => "statefulsets",
            Res::DaemonSet => "daemonsets",
            Res::ReplicaSet => "replicasets",
            Res::Node => "nodes",
            Res::Pod => "pods",
            Res::PodDisruptionBudget => "poddisruptionbudgets",
            Res::HorizontalPodAutoscaler => "horizontalpodautoscalers",
        }
    }

    pub fn of(kind: crate::with::Kind) -> Res {
        use crate::with::Kind;
        match kind {
            Kind::Deployment => Res::Deployment,
            Kind::StatefulSet => Res::StatefulSet,
            Kind::DaemonSet => Res::DaemonSet,
            Kind::Node => Res::Node,
        }
    }
}

/// What the API server answered when it refused, or why it could not be
/// asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KubeError {
    /// The HTTP status, where the API server answered.
    pub code: Option<u16>,
    pub reason: String,
    pub message: String,
}

impl KubeError {
    pub fn api(code: u16, reason: &str, message: &str) -> KubeError {
        KubeError {
            code: Some(code),
            reason: reason.to_string(),
            message: message.to_string(),
        }
    }

    /// 403 from admission, not from RBAC: a ValidatingAdmissionPolicy (the
    /// chart's, `actions.admissionPolicy`), or a webhook, denied the
    /// request. The API server says so in the message
    /// ("ValidatingAdmissionPolicy '…' with binding '…' denied request: …",
    /// "admission webhook \"…\" denied the request: …").
    pub fn is_admission_denied(&self) -> bool {
        // The two prefixes the API server writes, and nothing looser: a
        // phrase like "denied by" could stand in an RBAC message too.
        self.code == Some(403)
            && (self.message.contains("ValidatingAdmissionPolicy '")
                || self.message.contains("admission webhook \""))
    }

    /// 409: the object changed since the resourceVersion the write carried.
    pub fn is_conflict(&self) -> bool {
        self.code == Some(409)
    }

    /// 429 on an eviction: a PodDisruptionBudget does not allow it now.
    pub fn is_too_many_requests(&self) -> bool {
        self.code == Some(429)
    }

    pub fn is_not_found(&self) -> bool {
        self.code == Some(404)
    }
}

impl fmt::Display for KubeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.code {
            Some(code) => write!(
                f,
                "the API server answered {code} {}: {}",
                self.reason, self.message
            ),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for KubeError {}

/// The calls the step makes. `ns` is `None` for a cluster-scoped kind, and,
/// for a list, for every namespace.
#[allow(async_fn_in_trait)]
pub trait Cluster {
    /// The object, or `None` where there is none.
    async fn get(&self, res: Res, ns: Option<&str>, name: &str)
        -> Result<Option<Value>, KubeError>;
    /// The objects, with a field selector (`spec.nodeName=…`) where given.
    async fn list(
        &self,
        res: Res,
        ns: Option<&str>,
        field_selector: Option<&str>,
    ) -> Result<Vec<Value>, KubeError>;
    /// The objects of `res` (in `ns`) whose labels a label selector
    /// (`k=v,k2=v2`) matches.
    async fn list_labelled(
        &self,
        res: Res,
        ns: Option<&str>,
        label_selector: &str,
    ) -> Result<Vec<Value>, KubeError>;
    /// A JSON merge patch under the intent's [`field_manager`]; with `dry_run`, the
    /// server's answer and no write (`dryRun=All`).
    async fn patch(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError>;
    /// A merge patch of the object's `scale` subresource.
    async fn patch_scale(
        &self,
        res: Res,
        ns: &str,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError>;
    /// An eviction of a pod (the Eviction API, which PodDisruptionBudgets
    /// hold): 429 where a budget does not allow it now. With `uid`, only the
    /// pod of that uid: one recreated under the same name since it was read
    /// is refused (409), not evicted. With `resource_version`, only the pod
    /// as it was read: one changed since (its owner, its volumes) is refused
    /// (409) too.
    async fn evict(
        &self,
        ns: &str,
        name: &str,
        uid: Option<&str>,
        resource_version: Option<&str>,
        dry_run: bool,
    ) -> Result<(), KubeError>;
}

/// No cluster: what `load-plan` and `record` are given, which read and write
/// only the run's artifacts, so they run (and a record is kept) where the
/// cluster cannot be reached or the task has no identity in it. Any call is
/// an error, which a test would show.
pub struct NoCluster;

impl NoCluster {
    fn refused<T>() -> Result<T, KubeError> {
        Err(KubeError {
            code: None,
            reason: String::new(),
            message: "this operation does not reach the cluster".to_string(),
        })
    }
}

impl Cluster for NoCluster {
    async fn get(&self, _: Res, _: Option<&str>, _: &str) -> Result<Option<Value>, KubeError> {
        Self::refused()
    }
    async fn list(
        &self,
        _: Res,
        _: Option<&str>,
        _: Option<&str>,
    ) -> Result<Vec<Value>, KubeError> {
        Self::refused()
    }
    async fn list_labelled(
        &self,
        _: Res,
        _: Option<&str>,
        _: &str,
    ) -> Result<Vec<Value>, KubeError> {
        Self::refused()
    }
    async fn patch(
        &self,
        _: Res,
        _: Option<&str>,
        _: &str,
        _: &Value,
        _: bool,
    ) -> Result<Value, KubeError> {
        Self::refused()
    }
    async fn patch_scale(
        &self,
        _: Res,
        _: &str,
        _: &str,
        _: &Value,
        _: bool,
    ) -> Result<Value, KubeError> {
        Self::refused()
    }
    async fn evict(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: Option<&str>,
        _: bool,
    ) -> Result<(), KubeError> {
        Self::refused()
    }
}

/// The cluster the task's pod is in, as its ServiceAccount.
pub struct KubeCluster {
    client: kube::Client,
    /// The intent's field manager ([`field_manager`]), every patch's.
    manager: String,
}

impl KubeCluster {
    /// In-cluster config (the pod's ServiceAccount), or the local kubeconfig;
    /// its patches are made under `manager`.
    pub async fn connect(manager: String) -> anyhow::Result<KubeCluster> {
        // kube's rustls client needs a process-wide provider installed before
        // it opens TLS to the API server.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = kube::Client::try_default().await.map_err(|e| {
            anyhow::anyhow!(
                "connecting to the Kubernetes API server (in-cluster ServiceAccount or ~/.kube/config): {e}"
            )
        })?;
        Ok(KubeCluster { client, manager })
    }

    fn api(&self, res: Res, ns: Option<&str>) -> kube::Api<kube::api::DynamicObject> {
        use k8s_openapi::api::{apps, autoscaling, core, policy};
        use kube::discovery::ApiResource;
        let ar = match res {
            Res::Deployment => ApiResource::erase::<apps::v1::Deployment>(&()),
            Res::StatefulSet => ApiResource::erase::<apps::v1::StatefulSet>(&()),
            Res::DaemonSet => ApiResource::erase::<apps::v1::DaemonSet>(&()),
            Res::ReplicaSet => ApiResource::erase::<apps::v1::ReplicaSet>(&()),
            Res::Node => ApiResource::erase::<core::v1::Node>(&()),
            Res::Pod => ApiResource::erase::<core::v1::Pod>(&()),
            Res::PodDisruptionBudget => ApiResource::erase::<policy::v1::PodDisruptionBudget>(&()),
            Res::HorizontalPodAutoscaler => {
                ApiResource::erase::<autoscaling::v2::HorizontalPodAutoscaler>(&())
            }
        };
        match ns {
            Some(ns) => kube::Api::namespaced_with(self.client.clone(), ns, &ar),
            None => kube::Api::all_with(self.client.clone(), &ar),
        }
    }
}

fn kube_error(e: kube::Error) -> KubeError {
    match e {
        kube::Error::Api(s) => KubeError {
            code: Some(s.code),
            reason: s.reason.clone(),
            message: s.message.clone(),
        },
        other => KubeError {
            code: None,
            reason: String::new(),
            message: other.to_string(),
        },
    }
}

/// The most objects one page of a list asks for.
const LIST_PAGE: u32 = 500;

/// Every object `lp` selects, a page of [`LIST_PAGE`] at a time (`limit`,
/// then the server's `continue` token until it gives none): a cluster-wide
/// list of PodDisruptionBudgets, nodes or pods is never one answer of the
/// whole cluster. The pages are of one snapshot (the token holds its
/// resourceVersion); a token the server has let expire (410) is an error, as
/// any other answer is.
async fn list_paged(
    api: &kube::Api<kube::api::DynamicObject>,
    mut lp: kube::api::ListParams,
) -> Result<Vec<Value>, KubeError> {
    lp.limit = Some(LIST_PAGE);
    let mut all = Vec::new();
    loop {
        let page = api.list(&lp).await.map_err(kube_error)?;
        for o in &page.items {
            all.push(to_value(o)?);
        }
        match page.metadata.continue_.filter(|token| !token.is_empty()) {
            Some(token) => lp.continue_token = Some(token),
            None => return Ok(all),
        }
    }
}

fn to_value<T: serde::Serialize>(v: &T) -> Result<Value, KubeError> {
    serde_json::to_value(v).map_err(|e| KubeError {
        code: None,
        reason: String::new(),
        message: format!("the API server's answer: {e}"),
    })
}

/// The body of an eviction: a typed policy/v1 Eviction, not kube's
/// `Api::evict`, which (kube-core 3.1) sends its delete options under
/// `delete_options`, a key the API server ignores, so a uid precondition
/// would be dropped.
fn eviction(
    ns: &str,
    name: &str,
    uid: Option<&str>,
    resource_version: Option<&str>,
) -> k8s_openapi::api::policy::v1::Eviction {
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::{
        DeleteOptions, ObjectMeta, Preconditions,
    };
    let preconditions = (uid.is_some() || resource_version.is_some()).then(|| Preconditions {
        uid: uid.map(str::to_string),
        resource_version: resource_version.map(str::to_string),
    });
    k8s_openapi::api::policy::v1::Eviction {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(ns.to_string()),
            ..ObjectMeta::default()
        },
        delete_options: preconditions.map(|p| DeleteOptions {
            preconditions: Some(p),
            ..DeleteOptions::default()
        }),
    }
}

fn patch_params(dry_run: bool, manager: &str) -> kube::api::PatchParams {
    kube::api::PatchParams {
        dry_run,
        field_manager: Some(manager.to_string()),
        ..kube::api::PatchParams::default()
    }
}

impl Cluster for KubeCluster {
    async fn get(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
    ) -> Result<Option<Value>, KubeError> {
        match self.api(res, ns).get_opt(name).await.map_err(kube_error)? {
            Some(o) => Ok(Some(to_value(&o)?)),
            None => Ok(None),
        }
    }

    async fn list(
        &self,
        res: Res,
        ns: Option<&str>,
        field_selector: Option<&str>,
    ) -> Result<Vec<Value>, KubeError> {
        let lp = kube::api::ListParams {
            field_selector: field_selector.map(str::to_string),
            ..kube::api::ListParams::default()
        };
        list_paged(&self.api(res, ns), lp).await
    }

    async fn list_labelled(
        &self,
        res: Res,
        ns: Option<&str>,
        label_selector: &str,
    ) -> Result<Vec<Value>, KubeError> {
        let lp = kube::api::ListParams::default().labels(label_selector);
        list_paged(&self.api(res, ns), lp).await
    }

    async fn patch(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError> {
        let o = self
            .api(res, ns)
            .patch(
                name,
                &patch_params(dry_run, &self.manager),
                &kube::api::Patch::Merge(patch),
            )
            .await
            .map_err(kube_error)?;
        to_value(&o)
    }

    async fn patch_scale(
        &self,
        res: Res,
        ns: &str,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError> {
        let s = self
            .api(res, Some(ns))
            .patch_scale(
                name,
                &patch_params(dry_run, &self.manager),
                &kube::api::Patch::Merge(patch),
            )
            .await
            .map_err(kube_error)?;
        to_value(&s)
    }

    async fn evict(
        &self,
        ns: &str,
        name: &str,
        uid: Option<&str>,
        resource_version: Option<&str>,
        dry_run: bool,
    ) -> Result<(), KubeError> {
        let api: kube::Api<k8s_openapi::api::core::v1::Pod> =
            kube::Api::namespaced(self.client.clone(), ns);
        let pp = kube::api::PostParams {
            dry_run,
            field_manager: None,
        };
        let body = eviction(ns, name, uid, resource_version);
        api.create_subresource::<_, Value>("eviction", name, &pp, &body)
            .await
            .map_err(kube_error)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    /// The eviction is sent as the API server reads one: `deleteOptions`,
    /// with the uid precondition inside.
    #[test]
    fn an_eviction_carries_its_uid_precondition_as_delete_options() {
        let v = serde_json::to_value(super::eviction("shop", "web-a", Some("u-1"), Some("42")))
            .unwrap();
        assert_eq!(v["kind"], "Eviction");
        assert_eq!(v["apiVersion"], "policy/v1");
        assert_eq!(v["metadata"]["name"], "web-a");
        assert_eq!(v["deleteOptions"]["preconditions"]["uid"], "u-1");
        assert_eq!(v["deleteOptions"]["preconditions"]["resourceVersion"], "42");
        assert!(v.get("delete_options").is_none());
        let v = serde_json::to_value(super::eviction("shop", "web-a", None, None)).unwrap();
        assert!(v.get("deleteOptions").is_none());
    }
}
