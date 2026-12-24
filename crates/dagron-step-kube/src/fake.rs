//! A cluster and an artifact store in memory, for the tests: the API
//! server's rules the step leans on (a resourceVersion precondition, a merge
//! patch, `dryRun`, a generation that moves with the spec, an eviction a
//! budget refuses), and a record of every call, for the RBAC check.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use anyhow::{bail, Result};
use serde_json::{json, Value};

use crate::artifacts::Artifacts;
use crate::cluster::{Cluster, KubeError, Res};
use crate::json::apply_merge_patch;

type Key = (Res, Option<String>, String);

/// What happened, in order, across the cluster and the store.
pub type Events = Rc<RefCell<Vec<String>>>;

pub struct FakeCluster {
    pub objects: RefCell<BTreeMap<Key, Value>>,
    rv: Cell<u64>,
    /// `(group, resource, verb)` of every call, as RBAC names it.
    pub calls: RefCell<BTreeSet<(String, String, String)>>,
    /// Pods (`ns/name`) whose eviction a budget refuses.
    pub blocked: RefCell<BTreeSet<String>>,
    /// The answer the next write gets instead of being made.
    pub fail_next_write: RefCell<Option<KubeError>>,
    /// Run on an object after each write is made (a controller acting).
    #[allow(clippy::type_complexity)]
    pub controller: RefCell<Option<Box<dyn Fn(&mut Value)>>>,
    pub events: Events,
    pub writes: Cell<usize>,
    /// Evictions asked for (dry runs and those a budget refused too).
    pub evict_attempts: Cell<usize>,
    /// Pods (`name`) made again with a new uid just before their eviction.
    pub recreate_before_evict: RefCell<BTreeSet<String>>,
    /// ... and with no controller owning it.
    pub recreate_bare: Cell<bool>,
    /// The answer the next eviction past its budget and uid gets.
    pub fail_next_evict: RefCell<Option<KubeError>>,
    /// Every read fails (503) once a write has been made.
    pub fail_gets_after_write: Cell<bool>,
    /// The field manager the step's patches are made under.
    pub manager: RefCell<String>,
    /// Pods (`name`) deleted just before their eviction reaches them.
    pub vanish_before_evict: RefCell<BTreeSet<String>>,
    /// Lists of pods fail (503) once an eviction (not a dry run) was asked.
    pub fail_pod_lists_after_evict: Cell<bool>,
    evict_requested: Cell<bool>,
    clock: Cell<u64>,
    /// Pods put on their node once an eviction has been made.
    pub land_after_evict: RefCell<Vec<Value>>,
    /// Evictions (not dry runs) never answer: an API server that hangs.
    pub hang_evict: Cell<bool>,
    /// How long each GET takes to answer: a slow API server.
    pub get_delay: Cell<std::time::Duration>,
    /// The answer the next GET gets instead of the object (a 5xx, say).
    pub fail_next_get: RefCell<Option<KubeError>>,
    /// How many GETs to come fail with a 503 (an API server away a while).
    pub fail_gets: Cell<u32>,
    /// An evicted pod stays, terminating (its deletionTimestamp set), as
    /// one with a long grace period does.
    pub terminate_slowly: Cell<bool>,
    /// Pods (`name`) whose owner reference is taken away just before their
    /// eviction reaches them (after the step read them).
    pub orphan_before_evict: RefCell<BTreeSet<String>>,
    /// The next this many evictions past the uid and resourceVersion
    /// checks are refused with a conflict of the server's own.
    pub conflict_evicts: Cell<u32>,
    /// A pod one of those conflicts answered is then held by its budget
    /// (429) from the next try on.
    pub block_after_conflict: Cell<bool>,
    /// A mutating admission: changes what a patch (dry run or not) makes.
    #[allow(clippy::type_complexity)]
    pub admission: RefCell<Option<Box<dyn Fn(&mut Value)>>>,
    /// Pods (`name`) that end (`Succeeded`) just before their eviction
    /// reaches them.
    pub finish_before_evict: RefCell<BTreeSet<String>>,
    /// Namespaces whose evictions (dry runs too) an admission policy
    /// denies, as the chart's `excludedNamespaces` does.
    pub deny_evictions_in: RefCell<BTreeSet<String>>,
}

impl FakeCluster {
    pub fn new(events: Events) -> FakeCluster {
        FakeCluster {
            objects: RefCell::new(BTreeMap::new()),
            rv: Cell::new(100),
            calls: RefCell::new(BTreeSet::new()),
            blocked: RefCell::new(BTreeSet::new()),
            fail_next_write: RefCell::new(None),
            controller: RefCell::new(None),
            events,
            writes: Cell::new(0),
            evict_attempts: Cell::new(0),
            recreate_before_evict: RefCell::new(BTreeSet::new()),
            recreate_bare: Cell::new(false),
            fail_next_evict: RefCell::new(None),
            fail_gets_after_write: Cell::new(false),
            manager: RefCell::new(crate::cluster::field_manager("intent-1")),
            vanish_before_evict: RefCell::new(BTreeSet::new()),
            fail_pod_lists_after_evict: Cell::new(false),
            evict_requested: Cell::new(false),
            clock: Cell::new(0),
            land_after_evict: RefCell::new(Vec::new()),
            hang_evict: Cell::new(false),
            get_delay: Cell::new(std::time::Duration::ZERO),
            fail_next_get: RefCell::new(None),
            fail_gets: Cell::new(0),
            terminate_slowly: Cell::new(false),
            orphan_before_evict: RefCell::new(BTreeSet::new()),
            conflict_evicts: Cell::new(0),
            block_after_conflict: Cell::new(false),
            admission: RefCell::new(None),
            finish_before_evict: RefCell::new(BTreeSet::new()),
            deny_evictions_in: RefCell::new(BTreeSet::new()),
        }
    }

    fn next_rv(&self) -> String {
        self.rv.set(self.rv.get() + 1);
        self.rv.get().to_string()
    }

    /// Put an object, as a controller or a person would: a new
    /// resourceVersion, and a uid if it has none.
    pub fn put(&self, res: Res, mut obj: Value) {
        let ns = obj
            .pointer("/metadata/namespace")
            .and_then(Value::as_str)
            .map(str::to_string);
        let name = obj
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        obj["metadata"]["resourceVersion"] = json!(self.next_rv());
        if obj.pointer("/metadata/uid").is_none() {
            obj["metadata"]["uid"] = json!(format!("uid-{name}"));
        }
        self.objects.borrow_mut().insert((res, ns, name), obj);
    }

    pub fn obj(&self, res: Res, ns: Option<&str>, name: &str) -> Value {
        self.objects.borrow()[&(res, ns.map(str::to_string), name.to_string())].clone()
    }

    /// Change an object in place, as someone else would.
    pub fn edit(&self, res: Res, ns: Option<&str>, name: &str, f: impl FnOnce(&mut Value)) {
        let mut o = self.obj(res, ns, name);
        f(&mut o);
        self.put(res, o);
    }

    fn call(&self, res: Res, sub: &str, verb: &str) {
        let resource = if sub.is_empty() {
            res.plural().to_string()
        } else {
            format!("{}/{sub}", res.plural())
        };
        self.calls
            .borrow_mut()
            .insert((res.group().to_string(), resource, verb.to_string()));
    }

    fn write(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError> {
        if !dry_run {
            if let Some(e) = self.fail_next_write.borrow_mut().take() {
                self.events
                    .borrow_mut()
                    .push(format!("cluster: write {name} failed"));
                return Err(e);
            }
        }
        let key = (res, ns.map(str::to_string), name.to_string());
        let Some(mut obj) = self.objects.borrow().get(&key).cloned() else {
            return Err(KubeError::api(
                404,
                "NotFound",
                &format!("{name} not found"),
            ));
        };
        let mut patch = patch.clone();
        if let Some(rv) = patch.pointer("/metadata/resourceVersion").cloned() {
            if Some(&rv) != obj.pointer("/metadata/resourceVersion") {
                return Err(KubeError::api(
                    409,
                    "Conflict",
                    "the object has been modified",
                ));
            }
            patch["metadata"]
                .as_object_mut()
                .unwrap()
                .remove("resourceVersion");
        }
        let spec_before = obj.get("spec").cloned();
        apply_merge_patch(&mut obj, &patch);
        if let Some(admit) = self.admission.borrow().as_ref() {
            admit(&mut obj);
        }
        // As an Update does: a manager owns the spec fields it changed.
        if !dry_run {
            let mut changed = Vec::new();
            changed_leaves(
                &mut vec!["spec".to_string()],
                spec_before.as_ref().unwrap_or(&Value::Null),
                obj.get("spec").unwrap_or(&Value::Null),
                &mut changed,
            );
            let manager = self.manager.borrow().clone();
            let at = self.tick();
            for path in changed {
                take_path(&mut obj, &manager, &path, &at);
            }
        }
        if obj.get("spec").cloned() != spec_before && res != Res::Node {
            let g = obj
                .pointer("/metadata/generation")
                .and_then(Value::as_i64)
                .unwrap_or(1);
            obj["metadata"]["generation"] = json!(g + 1);
        }
        if dry_run {
            return Ok(obj);
        }
        obj["metadata"]["resourceVersion"] = json!(self.next_rv());
        if let Some(c) = self.controller.borrow().as_ref() {
            c(&mut obj);
        }
        self.writes.set(self.writes.get() + 1);
        self.events
            .borrow_mut()
            .push(format!("cluster: write {name}"));
        self.objects.borrow_mut().insert(key, obj.clone());
        Ok(obj)
    }
}

/// The paths (from `path`) of the leaves that differ between `a` and `b`:
/// objects are walked into, anything else is a leaf.
fn changed_leaves(path: &mut Vec<String>, a: &Value, b: &Value, out: &mut Vec<Vec<String>>) {
    // A map that appears or goes is walked into, as the API server lists
    // its fields, not the map.
    let empty = Value::Object(Default::default());
    let (a, b) = match (a, b) {
        (Value::Null, Value::Object(_)) => (&empty, b),
        (Value::Object(_), Value::Null) => (a, &empty),
        _ => (a, b),
    };
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            let keys: BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                path.push(k.clone());
                changed_leaves(
                    path,
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                    out,
                );
                path.pop();
            }
        }
        _ if a != b => out.push(path.clone()),
        _ => {}
    }
}

/// `manager` takes the field at `path` of `obj` in its `managedFields`
/// (writing at time `at`): an Update that changed it. With `shared`, the
/// others keep it too (a server-side apply of the same value).
pub fn take_path(obj: &mut Value, manager: &str, path: &[String], at: &str) {
    own_path(obj, manager, path, at, false)
}

fn own_path(obj: &mut Value, manager: &str, path: &[String], at: &str, shared: bool) {
    let keys: Vec<String> = path.iter().map(|p| format!("f:{p}")).collect();
    let mut entries: Vec<Value> = obj
        .pointer("/metadata/managedFields")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !shared {
        let parent: String = keys[..keys.len() - 1]
            .iter()
            .map(|k| format!("/{}", k.replace('~', "~0").replace('/', "~1")))
            .collect();
        for e in entries.iter_mut() {
            if let Some(m) = e
                .pointer_mut(&format!("/fieldsV1{parent}"))
                .and_then(Value::as_object_mut)
            {
                m.remove(&keys[keys.len() - 1]);
            }
        }
    }
    let idx = match entries
        .iter()
        .position(|e| e.get("manager").and_then(Value::as_str) == Some(manager))
    {
        Some(i) => i,
        None => {
            entries.push(json!({ "manager": manager, "operation": "Update", "fieldsV1": {} }));
            entries.len() - 1
        }
    };
    let e = &mut entries[idx];
    e["time"] = json!(at);
    let mut node = &mut e["fieldsV1"];
    for k in &keys {
        if node.get(k).is_none() {
            node[k] = json!({});
        }
        node = &mut node[k];
    }
    obj["metadata"]["managedFields"] = Value::Array(entries);
}

impl FakeCluster {
    /// The fake's clock, for `managedFields` times: later each call.
    fn tick(&self) -> String {
        self.clock.set(self.clock.get() + 1);
        format!(
            "2026-12-11T10:{:02}:{:02}Z",
            self.clock.get() / 60,
            self.clock.get() % 60
        )
    }

    /// Someone else (`manager`) sets the field at `path` of an object to
    /// `value`, as `kubectl scale` or `kubectl cordon` would (an Update:
    /// they take it), or, with `shared`, applies the value it has (a
    /// server-side apply that shares it).
    #[allow(clippy::too_many_arguments)] // a test's call says each part
    pub fn write_as(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
        manager: &str,
        path: &[&str],
        value: Value,
        shared: bool,
    ) {
        let at = self.tick();
        let path: Vec<String> = path.iter().map(|p| p.to_string()).collect();
        self.edit(res, ns, name, |o| {
            let mut node = &mut *o;
            for p in &path {
                node = &mut node[p.as_str()];
            }
            *node = value;
            own_path(o, manager, &path, &at, shared);
        });
    }
}

impl Cluster for FakeCluster {
    async fn get(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
    ) -> Result<Option<Value>, KubeError> {
        self.call(res, "", "get");
        if !self.get_delay.get().is_zero() {
            tokio::time::sleep(self.get_delay.get()).await;
        }
        if let Some(e) = self.fail_next_get.borrow_mut().take() {
            return Err(e);
        }
        if self.fail_gets.get() > 0 {
            self.fail_gets.set(self.fail_gets.get() - 1);
            return Err(KubeError::api(503, "ServiceUnavailable", "etcd"));
        }
        if self.fail_gets_after_write.get() && self.writes.get() > 0 {
            return Err(KubeError::api(503, "ServiceUnavailable", "etcd"));
        }
        Ok(self
            .objects
            .borrow()
            .get(&(res, ns.map(str::to_string), name.to_string()))
            .cloned())
    }

    async fn list(
        &self,
        res: Res,
        ns: Option<&str>,
        field: Option<&str>,
    ) -> Result<Vec<Value>, KubeError> {
        self.call(res, "", "list");
        if res == Res::Pod && self.fail_pod_lists_after_evict.get() && self.evict_requested.get() {
            return Err(KubeError::api(503, "ServiceUnavailable", "etcd"));
        }
        let node = field.and_then(|f| f.strip_prefix("spec.nodeName="));
        let named = field.and_then(|f| f.strip_prefix("metadata.name="));
        Ok(self
            .objects
            .borrow()
            .iter()
            .filter(|((r, n, name), o)| {
                *r == res
                    && (ns.is_none() || n.as_deref() == ns)
                    && node.is_none_or(|node| {
                        o.pointer("/spec/nodeName").and_then(Value::as_str) == Some(node)
                    })
                    && named.is_none_or(|want| name == want)
            })
            .map(|(_, o)| o.clone())
            .collect())
    }

    async fn list_labelled(
        &self,
        res: Res,
        ns: Option<&str>,
        label_selector: &str,
    ) -> Result<Vec<Value>, KubeError> {
        self.call(res, "", "list");
        self.events.borrow_mut().push(format!(
            "cluster: list {} labelled {label_selector}",
            res.plural()
        ));
        let want: Vec<(&str, &str)> = label_selector
            .split(',')
            .filter_map(|kv| kv.split_once('='))
            .collect();
        Ok(self
            .objects
            .borrow()
            .iter()
            .filter(|((r, n, _), o)| {
                *r == res
                    && (ns.is_none() || n.as_deref() == ns)
                    && want.iter().all(|(k, v)| {
                        o.pointer("/metadata/labels")
                            .and_then(|l| l.get(*k))
                            .and_then(Value::as_str)
                            == Some(*v)
                    })
            })
            .map(|(_, o)| o.clone())
            .collect())
    }

    async fn patch(
        &self,
        res: Res,
        ns: Option<&str>,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError> {
        self.call(res, "", "patch");
        self.write(res, ns, name, patch, dry_run)
    }

    async fn patch_scale(
        &self,
        res: Res,
        ns: &str,
        name: &str,
        patch: &Value,
        dry_run: bool,
    ) -> Result<Value, KubeError> {
        self.call(res, "scale", "patch");
        let o = self.write(res, Some(ns), name, patch, dry_run)?;
        Ok(
            json!({ "metadata": o["metadata"], "spec": { "replicas": o.pointer("/spec/replicas") } }),
        )
    }

    async fn evict(
        &self,
        ns: &str,
        name: &str,
        uid: Option<&str>,
        resource_version: Option<&str>,
        dry_run: bool,
    ) -> Result<(), KubeError> {
        self.calls.borrow_mut().insert((
            String::new(),
            "pods/eviction".to_string(),
            "create".to_string(),
        ));
        // Every request, whatever it is answered.
        self.evict_attempts.set(self.evict_attempts.get() + 1);
        if !dry_run {
            self.events
                .borrow_mut()
                .push(format!("cluster: evict request {name}"));
            self.evict_requested.set(true);
        }
        if self.deny_evictions_in.borrow().contains(ns) {
            // As Kubernetes 1.31 words a ValidatingAdmissionPolicy's denial.
            return Err(KubeError::api(
                403,
                "Forbidden",
                &format!(
                    "pods \"{name}\" is forbidden: ValidatingAdmissionPolicy 'ns.t.dagron-action-cordon-drain' \
                     with binding 'ns.t.dagron-action-cordon-drain' denied request: the drain account \
                     evicts no pod in namespace {ns}"
                ),
            ));
        }
        // Received and counted, and never answered: nothing is changed.
        if !dry_run && self.hang_evict.get() {
            std::future::pending::<()>().await;
        }
        let key = (Res::Pod, Some(ns.to_string()), name.to_string());
        if !dry_run && self.orphan_before_evict.borrow_mut().remove(name) {
            // Its owner reference taken away since the step read it.
            self.edit(Res::Pod, Some(ns), name, |p| {
                p["metadata"]["ownerReferences"] = json!([])
            });
        }
        if !dry_run && self.finish_before_evict.borrow_mut().remove(name) {
            self.edit(Res::Pod, Some(ns), name, |p| {
                p["status"]["phase"] = json!("Succeeded")
            });
        }
        if !dry_run && self.vanish_before_evict.borrow_mut().remove(name) {
            self.objects.borrow_mut().remove(&key);
        }
        if !dry_run && self.recreate_before_evict.borrow_mut().remove(name) {
            // Its controller made it again, under the same name, since it
            // was listed.
            let mut pod = self.obj(Res::Pod, Some(ns), name);
            pod["metadata"]["uid"] = json!(format!("uid-{name}-again"));
            if self.recreate_bare.get() {
                pod["metadata"]["ownerReferences"] = json!([]);
            }
            self.put(Res::Pod, pod);
        }
        // In the API server's order: the pod is read first (404), the
        // budget refuses next (429, before it writes), and the uid is
        // checked at the delete after it.
        if !self.objects.borrow().contains_key(&key) {
            return Err(KubeError::api(404, "NotFound", "pod not found"));
        }
        if self.blocked.borrow().contains(&format!("{ns}/{name}")) {
            return Err(KubeError::api(
                429,
                "TooManyRequests",
                "Cannot evict pod as it would violate the pod's disruption budget.",
            ));
        }
        if let (Some(uid), Some(pod)) = (uid, self.objects.borrow().get(&key)) {
            if pod.pointer("/metadata/uid").and_then(Value::as_str) != Some(uid) {
                return Err(KubeError::api(
                    409,
                    "Conflict",
                    "Precondition failed: UID in precondition does not match the UID in record",
                ));
            }
        }
        if let (Some(rv), Some(pod)) = (resource_version, self.objects.borrow().get(&key)) {
            if !dry_run
                && pod
                    .pointer("/metadata/resourceVersion")
                    .and_then(Value::as_str)
                    != Some(rv)
            {
                return Err(KubeError::api(
                    409,
                    "Conflict",
                    "Precondition failed: ResourceVersion in precondition does not match",
                ));
            }
        }
        if !dry_run && self.conflict_evicts.get() > 0 {
            self.conflict_evicts.set(self.conflict_evicts.get() - 1);
            if self.block_after_conflict.get() {
                self.blocked.borrow_mut().insert(format!("{ns}/{name}"));
            }
            return Err(KubeError::api(
                409,
                "Conflict",
                "the object has been modified",
            ));
        }
        if !dry_run {
            if let Some(e) = self.fail_next_evict.borrow_mut().take() {
                return Err(e);
            }
        }
        if !dry_run {
            if let Some(e) = self.fail_next_write.borrow_mut().take() {
                return Err(e);
            }
        }
        if !self.objects.borrow().contains_key(&key) {
            return Err(KubeError::api(404, "NotFound", "pod not found"));
        }
        if !dry_run {
            if self.terminate_slowly.get() {
                // A long grace period: the pod stays, terminating.
                let mut pod = self.obj(Res::Pod, Some(ns), name);
                pod["metadata"]["deletionTimestamp"] = json!("2026-12-11T10:00:00Z");
                self.put(Res::Pod, pod);
            } else {
                self.objects.borrow_mut().remove(&key);
            }
            self.writes.set(self.writes.get() + 1);
            self.events
                .borrow_mut()
                .push(format!("cluster: evict {name}"));
            let landing: Vec<Value> = self.land_after_evict.borrow_mut().drain(..).collect();
            for p in landing {
                self.put(Res::Pod, p);
            }
        }
        Ok(())
    }
}

/// Every run's artifacts: `(run, task, name) -> bytes`.
pub type Store = Rc<RefCell<BTreeMap<(String, String, String), Vec<u8>>>>;

/// One task's view of the store.
pub struct MemArtifacts {
    pub store: Store,
    pub run: String,
    pub task: String,
    /// Puts fail from the n-th on (0: every one).
    pub fail_puts_from: Cell<Option<usize>>,
    pub puts: Cell<usize>,
    /// `(task, name)` whose read fails (a 5xx), as there is one or not.
    pub fail_gets: RefCell<BTreeSet<(String, String)>>,
    pub events: Events,
}

impl MemArtifacts {
    pub fn new(store: &Store, events: &Events, run: &str, task: &str) -> MemArtifacts {
        MemArtifacts {
            store: store.clone(),
            run: run.to_string(),
            task: task.to_string(),
            fail_puts_from: Cell::new(None),
            puts: Cell::new(0),
            fail_gets: RefCell::new(BTreeSet::new()),
            events: events.clone(),
        }
    }
}

impl Artifacts for MemArtifacts {
    fn task(&self) -> &str {
        &self.task
    }

    async fn get(&self, task: &str, name: &str) -> Result<Option<Vec<u8>>> {
        if self
            .fail_gets
            .borrow()
            .contains(&(task.to_string(), name.to_string()))
        {
            bail!("GET {task}/{name}: 502 Bad Gateway");
        }
        Ok(self
            .store
            .borrow()
            .get(&(self.run.clone(), task.to_string(), name.to_string()))
            .cloned())
    }

    async fn put(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        let n = self.puts.get();
        self.puts.set(n + 1);
        if self.fail_puts_from.get().is_some_and(|from| n >= from) {
            bail!("PUT {}/{name}: 503 Service Unavailable", self.task);
        }
        let state = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|v| {
                v.pointer("/writes")
                    .and_then(Value::as_array)
                    .and_then(|w| w.last().cloned())
            })
            .and_then(|w| w.get("state").and_then(Value::as_str).map(str::to_string));
        self.events.borrow_mut().push(format!(
            "store: {}/{name}{}",
            self.task,
            state.map(|s| format!(" {s}")).unwrap_or_default()
        ));
        self.store.borrow_mut().insert(
            (self.run.clone(), self.task.clone(), name.to_string()),
            bytes,
        );
        Ok(())
    }

    async fn get_from_run(&self, run: &str, task: &str, name: &str) -> Result<Option<Vec<u8>>> {
        // A read that fails, as of this run's: by `(task, name)`.
        if self
            .fail_gets
            .borrow()
            .contains(&(task.to_string(), name.to_string()))
        {
            bail!("GET runs/{run}/{task}/{name}: 502 Bad Gateway");
        }
        Ok(self
            .store
            .borrow()
            .get(&(run.to_string(), task.to_string(), name.to_string()))
            .cloned())
    }
}
