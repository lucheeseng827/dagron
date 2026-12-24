//! Each operation of each class against a fake cluster: the plan run and the
//! apply run as the compiled workflows run them, task by task, and what each
//! refuses.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use anyhow::Result;
use serde_json::{json, Value};

use crate::cluster::{KubeError, Res};
use crate::ctx::Ctx;
use crate::docs::{self, Plan, WriteLog, WriteState};
use crate::fake::{Events, FakeCluster, MemArtifacts, Store};
use crate::json::sha256_hex;
use crate::objects::{RESTART_ANNOTATION, REVISION_ANNOTATION};
use crate::with::{Class, With};

const NS: &str = "shop";
const PLAN_RUN: &str = "planrun";
const APPLY_RUN: &str = "applyrun";

struct World {
    cluster: FakeCluster,
    store: Store,
    events: Events,
    class: Class,
    inputs: BTreeMap<String, String>,
    target: String,
    /// A drain's `timeout_secs`: ample, so a drain that should finish is
    /// not raced by a loaded machine; a test of running out sets 1.
    drain_secs: Cell<u64>,
}

/// A controller that brings a workload's status up to its spec at once.
fn settle(obj: &mut Value) {
    let gen = obj
        .pointer("/metadata/generation")
        .and_then(Value::as_i64)
        .unwrap_or(1);
    let replicas = obj
        .pointer("/spec/replicas")
        .and_then(Value::as_i64)
        .unwrap_or(1);
    if obj
        .get("spec")
        .and_then(|s| s.get("unschedulable"))
        .is_some()
        || obj.pointer("/spec/podCIDR").is_some()
    {
        return;
    }
    obj["status"] = json!({
        "observedGeneration": gen,
        "replicas": replicas,
        "updatedReplicas": replicas,
        "readyReplicas": replicas,
        "availableReplicas": replicas,
        "currentRevision": "r",
        "updateRevision": "r",
        "desiredNumberScheduled": 3,
        "updatedNumberScheduled": 3,
        "numberAvailable": 3,
        "numberReady": 3,
    });
}

fn workload(kind: &str, name: &str, replicas: i64) -> Value {
    let mut o = json!({
        "apiVersion": "apps/v1",
        "kind": kind,
        "metadata": { "name": name, "namespace": NS, "generation": 1,
                      "annotations": { REVISION_ANNOTATION: "2" } },
        "spec": {
            "replicas": replicas,
            "selector": { "matchLabels": { "app": name } },
            "template": {
                "metadata": { "labels": { "app": name } },
                "spec": { "containers": [ { "name": "app", "image": format!("{name}:v2") } ] }
            }
        }
    });
    settle(&mut o);
    o
}

fn node(name: &str) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": { "name": name },
        "spec": { "podCIDR": "10.0.0.0/24" },
        "status": { "conditions": [ { "type": "Ready", "status": "True" } ] }
    })
}

fn pod(name: &str, node: &str, owner: Option<&str>, volumes: Value) -> Value {
    let owners = match owner {
        Some(kind) => json!([{ "kind": kind, "name": "owner", "uid": "o", "controller": true }]),
        None => json!([]),
    };
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": { "name": name, "namespace": NS, "labels": { "app": "web" }, "ownerReferences": owners },
        "spec": { "nodeName": node, "volumes": volumes },
        "status": { "phase": "Running" }
    })
}

fn budget(name: &str, allowed: i64) -> Value {
    json!({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
        "metadata": { "name": name, "namespace": NS },
        "spec": { "selector": { "matchLabels": { "app": "web" } } },
        "status": { "disruptionsAllowed": allowed }
    })
}

impl World {
    fn new(class: Class, inputs: &[(&str, &str)]) -> World {
        let events: Events = Rc::new(RefCell::new(Vec::new()));
        let inputs: BTreeMap<String, String> = inputs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let target = match class {
            Class::CordonDrain => format!("k8s:node/{}", inputs["node"]),
            _ => format!(
                "k8s:{NS}/{}/{}",
                inputs
                    .get("kind")
                    .map(String::as_str)
                    .unwrap_or("Deployment"),
                inputs["name"]
            ),
        };
        World {
            cluster: FakeCluster::new(events.clone()),
            store: Rc::new(RefCell::new(BTreeMap::new())),
            events,
            class,
            inputs,
            target,
            drain_secs: Cell::new(30),
        }
    }

    fn with(&self, op: &str, extra: Value) -> With {
        let mut w = json!({
            "op": op,
            "class": self.class.as_str(),
            "target": self.target,
            "intent": "intent-1",
        });
        if !matches!(op, "load-plan" | "record") {
            w["inputs"] = json!(self.inputs);
        }
        for (k, v) in extra.as_object().unwrap() {
            w[k] = v.clone();
        }
        With::parse(&w.to_string()).unwrap()
    }

    fn arts(&self, run: &str, task: &str) -> MemArtifacts {
        MemArtifacts::new(&self.store, &self.events, run, task)
    }

    async fn run_with(&self, w: &With, arts: &MemArtifacts) -> Result<Value> {
        let ctx = Ctx {
            with: w,
            cluster: &self.cluster,
            artifacts: arts,
            poll: Duration::from_millis(5),
            cluster_names: vec!["local".to_string()],
            started: std::time::Instant::now(),
        };
        crate::run(&ctx).await
    }

    async fn op(&self, op: &str, run: &str, task: &str, extra: Value) -> Result<Value> {
        let w = self.with(op, extra);
        self.run_with(&w, &self.arts(run, task)).await
    }

    fn doc<T: serde::de::DeserializeOwned>(&self, run: &str, task: &str, name: &str) -> Option<T> {
        self.store
            .borrow()
            .get(&(run.to_string(), task.to_string(), name.to_string()))
            .map(|b| serde_json::from_slice(b).unwrap())
    }

    fn raw(&self, run: &str, task: &str, name: &str) -> Option<Vec<u8>> {
        self.store
            .borrow()
            .get(&(run.to_string(), task.to_string(), name.to_string()))
            .cloned()
    }

    fn put_raw(&self, run: &str, task: &str, name: &str, bytes: &[u8]) {
        self.store.borrow_mut().insert(
            (run.to_string(), task.to_string(), name.to_string()),
            bytes.to_vec(),
        );
    }

    fn preconditions(&self) -> Value {
        json!(self.class.preconditions())
    }

    fn blast(&self, limits: Value) -> Value {
        let scope = if self.class == Class::CordonDrain {
            "node"
        } else {
            "workload"
        };
        json!({ "blast_radius": { "scope": scope, "reversible": true, "data_loss": false, "limits": limits } })
    }

    /// The plan run: snapshot, preconditions, plan. The plan's digest.
    async fn plan(&self, limits: Value) -> Result<String> {
        self.op("snapshot", PLAN_RUN, "snapshot", json!({})).await?;
        self.op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": self.preconditions() }),
        )
        .await?;
        let out = self
            .op("plan", PLAN_RUN, "plan", self.blast(limits))
            .await?;
        Ok(out["plan_digest"].as_str().unwrap().to_string())
    }

    fn plan_ref(&self, digest: &str) -> Value {
        json!({ "plan": { "run": PLAN_RUN, "digest": digest } })
    }

    /// The apply run up to and with apply: load-plan, (gate), drift-check,
    /// apply.
    async fn apply(&self, digest: &str, gate: Option<&str>) -> Result<Value> {
        self.op("load-plan", APPLY_RUN, "plan", self.plan_ref(digest))
            .await?;
        let drift = match gate {
            Some(g) => {
                let sha = sha256_hex(&self.raw(APPLY_RUN, "plan", "plan.json").unwrap());
                self.put_raw(
                    APPLY_RUN,
                    g,
                    "approved.sha256",
                    format!("{sha}  plan/plan.json\n").as_bytes(),
                );
                json!({ "approval": g })
            }
            None => json!({}),
        };
        self.op("drift-check", APPLY_RUN, "drift_check", drift)
            .await?;
        self.op("apply", APPLY_RUN, "apply", self.apply_extra(digest, gate))
            .await
    }

    /// What the compiled apply task is told beside its inputs.
    fn apply_extra(&self, digest: &str, gate: Option<&str>) -> Value {
        let mut extra = self.plan_ref(digest);
        if let Some(g) = gate {
            extra["approval"] = json!(g);
        }
        if self.class == Class::CordonDrain {
            extra["timeout_secs"] = json!(self.drain_secs.get());
        }
        extra
    }

    async fn verify(&self, timeout: u64) -> Result<Value> {
        self.op(
            "verify",
            APPLY_RUN,
            "verify",
            json!({ "checks": self.class.checks(), "timeout_secs": timeout }),
        )
        .await
    }

    async fn rollback(&self) -> Result<Value> {
        self.op(
            "rollback",
            APPLY_RUN,
            "rollback",
            json!({ "rollback": "restore_snapshot" }),
        )
        .await
    }

    async fn record(&self, digest: &str, gate: Option<&str>) -> Result<Value> {
        let mut extra = self.plan_ref(digest);
        extra["workflow"] = json!("wf");
        if let Some(g) = gate {
            extra["approval"] = json!(g);
        }
        self.op("record", APPLY_RUN, "record", extra).await
    }

    fn touched(&self, task: &str) -> Option<WriteLog> {
        self.doc(APPLY_RUN, task, docs::TOUCHED)
    }

    fn deployment(&self) -> Value {
        self.cluster.obj(Res::Deployment, Some(NS), "web")
    }
}

fn code(e: &anyhow::Error) -> String {
    format!("{e:#}").split(':').next().unwrap().to_string()
}

fn scale_world(replicas: &str) -> World {
    let w = World::new(
        Class::Scale,
        &[
            ("namespace", NS),
            ("kind", "Deployment"),
            ("name", "web"),
            ("replicas", replicas),
        ],
    );
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 4));
    *w.cluster.controller.borrow_mut() = Some(Box::new(settle));
    w
}

// ── k8s.scale ────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_scale_is_planned_applied_verified_and_recorded() {
    let w = scale_world("5");
    let digest = w
        .plan(json!({ "max_delta_ratio": 0.5, "min_replicas": 1 }))
        .await
        .unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(
        digest,
        sha256_hex(&w.raw(PLAN_RUN, "plan", "plan.json").unwrap())
    );
    assert_eq!(
        String::from_utf8(w.raw(PLAN_RUN, "plan", "plan.sha256").unwrap()).unwrap(),
        format!("{digest}  plan/plan.json\n")
    );
    assert_eq!(plan.blast_radius.computed["delta"], 1);
    assert_eq!(plan.blast_radius.computed["delta_ratio"], 0.25);
    assert_eq!(plan.dry_run["replicas"], 5);
    assert!(plan.exceeds.is_empty(), "{:?}", plan.limits);
    assert_eq!(w.cluster.writes.get(), 0, "a plan writes nothing");
    assert_eq!(w.deployment()["spec"]["replicas"], 4);

    w.apply(&digest, None).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
    let log = w.touched("apply").unwrap();
    assert_eq!(log.writes.len(), 1);
    assert_eq!(log.writes[0].state, WriteState::Completed);
    assert_eq!(log.writes[0].call, "patch_scale");
    assert!(log.writes[0].from_resource_version.is_some());
    assert!(log.complete);

    w.verify(5).await.unwrap();
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");
    let record: docs::Record = w.doc(APPLY_RUN, "record", docs::RECORD).unwrap();
    assert_eq!(record.plan["digest_ok"], true);
}

#[tokio::test]
async fn a_plan_past_a_limit_is_applied_only_under_a_gate_that_approved_its_bytes() {
    let w = scale_world("9");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.exceeds, ["max_delta_ratio"]);

    // No gate: refused before anything is written.
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "limits_exceeded_without_approval");
    assert_eq!(w.cluster.writes.get(), 0);

    // A gate whose approval names other bytes.
    w.put_raw(
        APPLY_RUN,
        "approve",
        "approved.sha256",
        format!("{}  plan/plan.json\n", "0".repeat(64)).as_bytes(),
    );
    let e = w
        .op(
            "drift-check",
            APPLY_RUN,
            "drift_check",
            json!({ "approval": "approve" }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "approval_does_not_cover_plan");

    // A gate that approved these bytes.
    w.apply(&digest, Some("approve")).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 9);
}

#[tokio::test]
async fn a_status_change_is_no_drift_and_a_spec_change_is() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    // A pod went unready: a new resourceVersion, the same spec.
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["status"]["readyReplicas"] = json!(3)
    });
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // Someone scaled it.
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(6);
        d["metadata"]["generation"] = json!(2);
    });
    let e = w
        .op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_drift");
    let drift: docs::Drift = w.doc(APPLY_RUN, "drift_check", docs::DRIFT).unwrap();
    assert_eq!(drift.outcome, "refused");
    // And apply refuses it too, should it be reached.
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_drift");
    assert_eq!(w.cluster.writes.get(), 0);
}

#[tokio::test]
async fn the_plan_loaded_must_be_the_intent_s_bytes_for_the_run_s_inputs() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    let e = w
        .op("load-plan", APPLY_RUN, "plan", w.plan_ref(&"a".repeat(64)))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_digest_mismatch");
    assert!(w.raw(APPLY_RUN, "plan", "plan.json").is_none());
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    // An apply run given other inputs than the plan's.
    let mut other = w.with("drift-check", json!({}));
    other.inputs.insert("replicas".into(), "7".into());
    let e = w
        .run_with(&other, &w.arts(APPLY_RUN, "drift_check"))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_mismatch");
}

#[tokio::test]
async fn the_write_ahead_marker_is_kept_before_the_write_and_its_outcome_after() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.events.borrow_mut().clear();
    w.apply(&digest, None).await.unwrap();
    let events: Vec<String> = w
        .events
        .borrow()
        .iter()
        .filter(|e| e.contains("touched") || e.starts_with("cluster"))
        .cloned()
        .collect();
    assert_eq!(
        events,
        [
            "store: apply/touched.json",
            "store: apply/touched.json attempted",
            "cluster: write web",
            "store: apply/touched.json completed",
            "store: apply/touched.json completed"
        ],
        "no write yet, marker, write, outcome, then the log's end"
    );
}

#[tokio::test]
async fn an_apply_that_ends_before_its_first_write_says_it_attempted_none() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // The spec moves after the drift check: apply refuses, writing nothing.
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(6)
    });
    let e = w
        .run_with(
            &w.with("apply", w.apply_extra(&digest, None)),
            &w.arts(APPLY_RUN, "apply"),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_drift");
    assert_eq!(w.cluster.writes.get(), 0);
    let log = w
        .touched("apply")
        .expect("the log is kept before anything else");
    assert!(log.writes.is_empty() && !log.complete);
    assert!(!log.maybe_written() && !log.uncertain());
}

#[tokio::test]
async fn a_log_that_cannot_be_started_sends_no_write() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let arts = w.arts(APPLY_RUN, "apply");
    arts.fail_puts_from.set(Some(0));
    let e = w
        .run_with(&w.with("apply", w.apply_extra(&digest, None)), &arts)
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert_eq!(w.cluster.writes.get(), 0, "nothing reached the cluster");
    assert!(w.touched("apply").is_none());
    // Cleared to apply, and no log: the record cannot say nothing was
    // written.
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("uncertain"), Some(true))
    );
}

#[tokio::test]
async fn a_marker_that_cannot_be_kept_sends_no_write() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let arts = w.arts(APPLY_RUN, "apply");
    // Put 0 is the log with no write in it, put 1 the marker.
    arts.fail_puts_from.set(Some(1));
    let e = w
        .run_with(&w.with("apply", w.apply_extra(&digest, None)), &arts)
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert_eq!(w.cluster.writes.get(), 0, "nothing reached the cluster");
    assert_eq!(w.deployment()["spec"]["replicas"], 4);
}

#[tokio::test]
async fn an_outcome_that_cannot_be_kept_leaves_the_marker_attempted() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let arts = w.arts(APPLY_RUN, "apply");
    // Put 0 is the log with no write in it, put 1 the marker, put 2 the
    // outcome.
    arts.fail_puts_from.set(Some(2));
    w.run_with(&w.with("apply", w.apply_extra(&digest, None)), &arts)
        .await
        .unwrap_err();
    assert_eq!(w.cluster.writes.get(), 1);
    let log = w.touched("apply").unwrap();
    assert_eq!(
        log.writes[0].state,
        WriteState::Attempted,
        "uncertain, for a reconciler to judge"
    );
    assert!(log.uncertain());
}

fn retry_refused(w: &World, task: &str) -> bool {
    w.raw(APPLY_RUN, task, docs::RETRY_REFUSED).is_some()
}

#[tokio::test]
async fn a_second_attempt_never_overwrites_a_completed_write_s_log() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let first = w.raw(APPLY_RUN, "apply", docs::TOUCHED).unwrap();
    // The engine runs apply again (its pod was evicted after the write).
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert!(format!("{e:#}").contains("earlier attempt"), "{e:#}");
    assert_eq!(w.cluster.writes.get(), 1, "nothing written again");
    assert_eq!(
        w.raw(APPLY_RUN, "apply", docs::TOUCHED).unwrap(),
        first,
        "the first attempt's log stands"
    );
    assert!(retry_refused(&w, "apply"));
    let marker: Value = w.doc(APPLY_RUN, "apply", docs::RETRY_REFUSED).unwrap();
    assert_eq!(marker["kind"], docs::RETRY_EARLIER_ATTEMPT);
    // No rollback judged it: uncertain, to be quarantined.
    let out = w.record(&digest, None).await.unwrap();
    let record: docs::Record = w.doc(APPLY_RUN, "record", docs::RECORD).unwrap();
    let said = &record.retry_refused.unwrap()["apply"];
    assert_eq!(said["kind"], docs::RETRY_EARLIER_ATTEMPT);
    assert!(said["says"]
        .as_str()
        .unwrap()
        .contains("the first's log stands"));
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("uncertain"), Some(true))
    );
    // A rollback that judged it by the cluster settles it.
    w.rollback().await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);
    assert_eq!(
        w.record(&digest, None).await.unwrap()["outcome"],
        "rolled_back"
    );
}

#[tokio::test]
async fn a_second_attempt_never_overwrites_an_attempted_marker() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let arts = w.arts(APPLY_RUN, "apply");
    // The marker is kept, the outcome is not: the log says attempted.
    arts.fail_puts_from.set(Some(2));
    let with = w.with("apply", w.apply_extra(&digest, None));
    w.run_with(&with, &arts).await.unwrap_err();
    let e = w
        .run_with(&with, &w.arts(APPLY_RUN, "apply"))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert_eq!(w.cluster.writes.get(), 1);
    let log = w.touched("apply").unwrap();
    assert_eq!(log.writes.len(), 1);
    assert_eq!(log.writes[0].state, WriteState::Attempted);
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("uncertain"), Some(true))
    );
}

#[tokio::test]
async fn a_log_that_cannot_be_read_is_never_taken_as_empty() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let with = w.with("apply", w.apply_extra(&digest, None));
    // A 5xx on the read.
    let arts = w.arts(APPLY_RUN, "apply");
    arts.fail_gets
        .borrow_mut()
        .insert(("apply".into(), docs::TOUCHED.into()));
    let e = w.run_with(&with, &arts).await.unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert!(format!("{e:#}").contains("could not be read"), "{e:#}");
    assert_eq!(w.cluster.writes.get(), 0);
    let marker: Value = w.doc(APPLY_RUN, "apply", docs::RETRY_REFUSED).unwrap();
    assert_eq!(marker["kind"], docs::RETRY_LOG_UNREADABLE);
    // Bytes that are not a log.
    w.put_raw(APPLY_RUN, "apply", docs::TOUCHED, b"{\"half\": ");
    let e = w
        .run_with(&with, &w.arts(APPLY_RUN, "apply"))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_log_failed");
    assert_eq!(w.cluster.writes.get(), 0);
    assert_eq!(
        w.raw(APPLY_RUN, "apply", docs::TOUCHED).unwrap(),
        b"{\"half\": ",
        "not overwritten"
    );
    // An earlier attempt's log with no write in it is its word that it
    // sent nothing: a second attempt starts over it.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    let with = w.with("apply", w.apply_extra(&digest, None));
    let arts = w.arts(APPLY_RUN, "apply");
    arts.fail_puts_from.set(Some(1));
    w.run_with(&with, &arts).await.unwrap_err();
    assert!(w.touched("apply").unwrap().writes.is_empty());
    w.run_with(&with, &w.arts(APPLY_RUN, "apply"))
        .await
        .unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
}

#[tokio::test]
async fn a_rollback_whose_apply_log_cannot_be_read_judges_by_the_cluster() {
    for broken in ["unreadable", "corrupt"] {
        let w = scale_world("5");
        let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
        w.apply(&digest, None).await.unwrap();
        let arts = w.arts(APPLY_RUN, "rollback");
        if broken == "unreadable" {
            arts.fail_gets
                .borrow_mut()
                .insert(("apply".into(), docs::TOUCHED.into()));
        } else {
            w.put_raw(APPLY_RUN, "apply", docs::TOUCHED, b"not json");
        }
        let with = w.with("rollback", json!({ "rollback": "restore_snapshot" }));
        let out = w.run_with(&with, &arts).await.unwrap();
        assert_eq!(out["outcome"], "restored", "{broken}");
        assert_eq!(w.deployment()["spec"]["replicas"], 4, "{broken}");
        let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
        assert!(rb.apply_log_error.is_some(), "{broken}");
        assert!(
            rb.reason.contains("could not be read"),
            "{broken}: {}",
            rb.reason
        );
    }
}

#[tokio::test]
async fn apply_holds_the_plan_it_reads_to_the_intent_and_the_gate() {
    // Bytes that are not the intent's.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // plan.json changed in the store after the drift check.
    let mut plan: Value = w.doc(APPLY_RUN, "plan", docs::PLAN).unwrap();
    plan["change"]["replicas"] = json!(50);
    w.put_raw(
        APPLY_RUN,
        "plan",
        docs::PLAN,
        &serde_json::to_vec_pretty(&plan).unwrap(),
    );
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_digest_mismatch");
    assert_eq!(w.cluster.writes.get(), 0);

    // A plan past a limit, with no gate, reached apply.
    let w = scale_world("9");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "limits_exceeded_without_approval");
    // A gate whose approval names other bytes.
    w.put_raw(
        APPLY_RUN,
        "approve",
        "approved.sha256",
        format!("{}  plan/plan.json\n", "0".repeat(64)).as_bytes(),
    );
    let e = w
        .op(
            "apply",
            APPLY_RUN,
            "apply",
            w.apply_extra(&digest, Some("approve")),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "approval_does_not_cover_plan");
    assert_eq!(w.cluster.writes.get(), 0);
    // A with: that names no plan is refused as the step starts.
    let mut raw = json!({
        "op": "apply", "class": "k8s.scale", "target": w.target, "intent": "intent-1",
        "inputs": w.inputs,
    });
    assert!(With::parse(&raw.to_string())
        .unwrap_err()
        .to_string()
        .contains("needs with.plan"));
    raw["plan"] = w.plan_ref(&digest)["plan"].clone();
    With::parse(&raw.to_string()).unwrap();
}

#[tokio::test]
async fn a_rollback_never_undoes_what_another_writer_did_where_apply_wrote_nothing() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // Someone else scales it first, to what the plan would: apply refuses,
    // writing nothing, and says so.
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(5);
        d["metadata"]["generation"] = json!(2);
    });
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_drift");
    let writes = w.cluster.writes.get();
    let out = w.rollback().await.unwrap();
    assert_eq!(out["outcome"], "nothing_applied");
    assert_eq!(w.cluster.writes.get(), writes, "not this action's to undo");
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert!(rb.reason.contains("another writer"), "{}", rb.reason);
    assert!(!rb.quarantine);
}

#[tokio::test]
async fn verify_holds_the_target_to_the_plan_s_change() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    // Someone scaled it again, and it is ready at that.
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(7);
        d["metadata"]["generation"] = json!(3);
        settle(d);
    });
    let e = w.verify(1).await.unwrap_err();
    assert_eq!(code(&e), "verify_failed");
    let verdict: docs::Verdict = w.doc(APPLY_RUN, "verify", docs::VERDICT).unwrap();
    assert_eq!(verdict.checks[0].name, "postcondition");
    assert!(!verdict.checks[0].ok);
    // Replaced under its name: not the object planned.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["metadata"]["uid"] = json!("uid-other")
    });
    w.verify(1).await.unwrap_err();
    let verdict: docs::Verdict = w.doc(APPLY_RUN, "verify", docs::VERDICT).unwrap();
    assert!(verdict.checks[0].detail.contains("not the object planned"));
    // A wait past any clock is refused as the step starts.
    let mut raw = json!({
        "op": "verify", "class": "k8s.scale", "target": w.target, "intent": "i",
        "inputs": w.inputs, "checks": ["rollout_complete"], "timeout_secs": u64::MAX,
    });
    assert!(With::parse(&raw.to_string()).is_err());
    raw["timeout_secs"] = json!(60);
    With::parse(&raw.to_string()).unwrap();
}

#[tokio::test]
async fn load_plan_and_record_need_no_cluster() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    for (op, task, extra) in [
        ("load-plan", "plan", w.plan_ref(&digest)),
        ("record", "record", {
            let mut e = w.plan_ref(&digest);
            e["workflow"] = json!("wf");
            e
        }),
    ] {
        let with = w.with(op, extra);
        let arts = w.arts(APPLY_RUN, task);
        let ctx = Ctx {
            with: &with,
            cluster: &crate::cluster::NoCluster,
            artifacts: &arts,
            poll: Duration::from_millis(5),
            cluster_names: vec!["local".to_string()],
            started: std::time::Instant::now(),
        };
        crate::run(&ctx).await.unwrap();
        assert!(!with.op.uses_cluster());
    }
}

#[tokio::test]
async fn a_408_is_uncertain() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    *w.cluster.fail_next_write.borrow_mut() = Some(KubeError::api(408, "Timeout", "gave up"));
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "write_uncertain");
    assert_eq!(
        w.touched("apply").unwrap().writes[0].state,
        WriteState::Uncertain
    );
}

#[tokio::test]
async fn a_conflict_is_judged_again_and_an_unknown_answer_is_uncertain() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    *w.cluster.fail_next_write.borrow_mut() = Some(KubeError::api(409, "Conflict", "modified"));
    w.apply(&digest, None).await.unwrap();
    let log = w.touched("apply").unwrap();
    let states: Vec<WriteState> = log.writes.iter().map(|e| e.state).collect();
    assert_eq!(states, [WriteState::NotWritten, WriteState::Completed]);

    // The API server's throttling (429) is tried again the same way.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    *w.cluster.fail_next_write.borrow_mut() =
        Some(KubeError::api(429, "TooManyRequests", "throttled"));
    w.apply(&digest, None).await.unwrap();
    let log = w.touched("apply").unwrap();
    let states: Vec<WriteState> = log.writes.iter().map(|e| e.state).collect();
    assert_eq!(states, [WriteState::NotWritten, WriteState::Completed]);

    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    *w.cluster.fail_next_write.borrow_mut() =
        Some(KubeError::api(503, "ServiceUnavailable", "etcd"));
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "write_uncertain");
    assert_eq!(
        w.touched("apply").unwrap().writes[0].state,
        WriteState::Uncertain
    );
    assert_eq!(
        w.record(&digest, None).await.unwrap()["outcome"],
        "uncertain"
    );
}

#[tokio::test]
async fn a_failed_verify_is_rolled_back_to_the_snapshot() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    // The new replica never becomes ready.
    *w.cluster.controller.borrow_mut() = None;
    w.apply(&digest, None).await.unwrap();
    let e = w.verify(1).await.unwrap_err();
    assert_eq!(code(&e), "verify_failed");
    let verdict: docs::Verdict = w.doc(APPLY_RUN, "verify", docs::VERDICT).unwrap();
    assert_eq!(verdict.verdict, "fail");
    w.rollback().await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert_eq!(rb.outcome, "restored");
    assert_eq!(
        w.touched("rollback").unwrap().writes[0].state,
        WriteState::Completed
    );
    assert_eq!(
        w.record(&digest, None).await.unwrap()["outcome"],
        "rolled_back"
    );
}

#[tokio::test]
async fn a_rollback_never_overwrites_a_change_made_since_apply() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(8)
    });
    let before = w.cluster.writes.get();
    let e = w.rollback().await.unwrap_err();
    assert_eq!(code(&e), "rollback_refused");
    assert!(format!("{e:#}").contains("quarantined"));
    assert_eq!(w.cluster.writes.get(), before);
    assert_eq!(w.deployment()["spec"]["replicas"], 8);
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert!(rb.quarantine);
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("rollback_failed"), Some(true))
    );
}

#[tokio::test]
async fn a_rollback_judges_by_the_cluster_not_by_a_missing_log() {
    // The write committed and its log was lost: the object is as the plan
    // would leave it, and there is no apply/touched.json.
    let w = scale_world("5");
    w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    let digest = sha256_hex(&w.raw(PLAN_RUN, "plan", "plan.json").unwrap());
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    // Written by this intent's field manager, as apply would have.
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        &crate::cluster::field_manager("intent-1"),
        &["spec", "replicas"],
        json!(5),
        false,
    );
    assert!(w.touched("apply").is_none());
    w.rollback().await.unwrap();
    assert_eq!(
        w.deployment()["spec"]["replicas"],
        4,
        "restored all the same"
    );

    // Nothing was written, and nothing is.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    let out = w.rollback().await.unwrap();
    assert_eq!(out["outcome"], "already_as_before");
    assert_eq!(w.cluster.writes.get(), 0);
}

#[tokio::test]
async fn an_hpa_out_of_range_and_a_paused_rollout_are_preconditions() {
    let w = scale_world("9");
    w.cluster.put(Res::HorizontalPodAutoscaler, json!({
        "metadata": { "name": "web", "namespace": NS },
        "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": 2, "maxReplicas": 6 }
    }));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: hpa_absent_or_within"),
        "{e:#}"
    );
    let checks: docs::Checks = w.doc(PLAN_RUN, "preconditions", docs::CHECKS).unwrap();
    assert_eq!(checks.checks.len(), 3);
    assert!(!checks.passed);

    let w = scale_world("5");
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["paused"] = json!(true)
    });
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: not_paused"),
        "{e:#}"
    );
}

#[tokio::test]
async fn a_missing_object_and_another_cluster_are_refused() {
    let w = World::new(
        Class::Scale,
        &[
            ("namespace", NS),
            ("kind", "Deployment"),
            ("name", "nope"),
            ("replicas", "2"),
        ],
    );
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": ["object_exists"] }),
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").starts_with("precondition_failed: object_exists"));

    let w = World::new(
        Class::Scale,
        &[
            ("cluster", "prod-eu"),
            ("namespace", NS),
            ("kind", "Deployment"),
            ("name", "web"),
            ("replicas", "2"),
        ],
    );
    let e = w
        .op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "cluster_unknown");
}

// ── k8s.restart ──────────────────────────────────────────────────────────

async fn restart(kind: &str, res: Res) -> World {
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", kind), ("name", "web")],
    );
    w.cluster.put(res, workload(kind, "web", 3));
    *w.cluster.controller.borrow_mut() = Some(Box::new(settle));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 1));
    let digest = w.plan(json!({ "max_pods": 10 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(5).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    let at = w.cluster.obj(res, Some(NS), "web")["spec"]["template"]["metadata"]["annotations"]
        [RESTART_ANNOTATION]
        .clone();
    assert_eq!(at, plan.change["restartedAt"]);
    w
}

#[tokio::test]
async fn a_restart_sets_the_restart_annotation_on_each_kind_and_waits_for_the_rollout() {
    for (kind, res) in [
        ("Deployment", Res::Deployment),
        ("StatefulSet", Res::StatefulSet),
        ("DaemonSet", Res::DaemonSet),
    ] {
        let w = restart(kind, res).await;
        assert_eq!(w.cluster.writes.get(), 1, "{kind}");
        // Restored, the annotation it did not have is gone again.
        w.rollback().await.unwrap();
        let o = w.cluster.obj(res, Some(NS), "web");
        assert!(
            o["spec"]["template"]["metadata"]["annotations"]
                .get(RESTART_ANNOTATION)
                .is_none(),
            "{kind}: {o}"
        );
    }
}

#[tokio::test]
async fn a_restart_of_an_on_delete_workload_is_refused() {
    for (kind, res) in [
        ("StatefulSet", Res::StatefulSet),
        ("DaemonSet", Res::DaemonSet),
    ] {
        let w = World::new(
            Class::Restart,
            &[("namespace", NS), ("kind", kind), ("name", "web")],
        );
        let mut o = workload(kind, "web", 3);
        o["spec"]["updateStrategy"] = json!({ "type": "OnDelete" });
        w.cluster.put(res, o);
        let e = w.plan(json!({ "max_pods": 10 })).await.unwrap_err();
        assert_eq!(code(&e), "on_delete_strategy", "{kind}");
        assert!(w.raw(PLAN_RUN, "plan", docs::PLAN).is_none());
    }
}

#[tokio::test]
async fn a_restart_of_a_partitioned_stateful_set_is_refused() {
    for partition in [1, 3, 9] {
        let w = World::new(
            Class::Restart,
            &[("namespace", NS), ("kind", "StatefulSet"), ("name", "web")],
        );
        let mut o = workload("StatefulSet", "web", 3);
        o["spec"]["updateStrategy"] =
            json!({ "type": "RollingUpdate", "rollingUpdate": { "partition": partition } });
        w.cluster.put(Res::StatefulSet, o);
        let e = w.plan(json!({ "max_pods": 10 })).await.unwrap_err();
        assert_eq!(code(&e), "partitioned_rollout", "{partition}");
    }
    // Partition 0 replaces every pod: a restart as any other.
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", "StatefulSet"), ("name", "web")],
    );
    let mut o = workload("StatefulSet", "web", 3);
    o["spec"]["updateStrategy"] =
        json!({ "type": "RollingUpdate", "rollingUpdate": { "partition": 0 } });
    w.cluster.put(Res::StatefulSet, o);
    w.plan(json!({ "max_pods": 10 })).await.unwrap();
}

#[tokio::test]
async fn a_restart_waits_for_budget_headroom() {
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", "Deployment"), ("name", "web")],
    );
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 3));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 0));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: pdb_headroom"),
        "{e:#}"
    );
}

// ── k8s.rollback ─────────────────────────────────────────────────────────

fn rollback_world(revision: Option<&str>) -> World {
    let mut inputs = vec![("namespace", NS), ("name", "web")];
    if let Some(r) = revision {
        inputs.push(("revision", r));
    }
    let w = World::new(Class::Rollback, &inputs);
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 3));
    let uid = w.deployment()["metadata"]["uid"].clone();
    for (rev, image) in [(1, "web:v1"), (2, "web:v2")] {
        w.cluster.put(Res::ReplicaSet, json!({
            "metadata": { "name": format!("web-{rev}"), "namespace": NS, "uid": format!("rs-{rev}"),
                          "labels": { "app": "web", "pod-template-hash": format!("h{rev}") },
                          "annotations": { REVISION_ANNOTATION: rev.to_string() },
                          "ownerReferences": [ { "kind": "Deployment", "uid": uid, "controller": true } ] },
            "spec": { "template": {
                "metadata": { "labels": { "app": "web", "pod-template-hash": format!("h{rev}") } },
                "spec": { "containers": [ { "name": "app", "image": image } ] } } }
        }));
    }
    // The Deployment controller: a template that is revision 1's makes
    // ReplicaSet web-1 the newest revision.
    *w.cluster.controller.borrow_mut() = Some(Box::new(|d: &mut Value| {
        settle(d);
        if d.pointer("/spec/template/spec/containers/0/image") == Some(&json!("web:v1")) {
            d["metadata"]["annotations"][REVISION_ANNOTATION] = json!("3");
        }
    }));
    w
}

#[tokio::test]
async fn a_rollback_goes_to_the_previous_revision_s_template() {
    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.change["revision"], 1);
    assert_eq!(plan.change["replica_set"]["uid"], "rs-1");
    assert_eq!(plan.diff[1]["after"]["app"], "web:v1");
    assert!(plan.change["template"]["metadata"]["labels"]
        .get("pod-template-hash")
        .is_none());
    w.apply(&digest, None).await.unwrap();
    assert_eq!(
        w.deployment()["spec"]["template"]["spec"]["containers"][0]["image"],
        "web:v1"
    );
    // The ReplicaSet's revision moves with the controller.
    w.cluster.edit(Res::ReplicaSet, Some(NS), "web-1", |rs| {
        rs["metadata"]["annotations"][REVISION_ANNOTATION] = json!("3")
    });
    w.verify(5).await.unwrap();
    // And back again, by the snapshot.
    w.rollback().await.unwrap();
    assert_eq!(
        w.deployment()["spec"]["template"]["spec"]["containers"][0]["image"],
        "web:v2"
    );
}

#[tokio::test]
async fn only_a_replica_set_the_deployment_controls_is_its_revision() {
    let w = rollback_world(None);
    let uid = w.deployment()["metadata"]["uid"].clone();
    // Names the Deployment, and is not its controller.
    w.cluster.put(Res::ReplicaSet, json!({
        "metadata": { "name": "web-x", "namespace": NS, "uid": "rs-x",
                      "labels": { "app": "web" },
                      "annotations": { REVISION_ANNOTATION: "1" },
                      "ownerReferences": [ { "kind": "Deployment", "uid": uid, "controller": false } ] },
        "spec": { "template": {
            "metadata": { "labels": { "app": "web" } },
            "spec": { "containers": [ { "name": "app", "image": "web:evil" } ] } } }
    }));
    w.plan(json!({ "max_pods": 5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.change["replica_set"]["uid"], "rs-1");
    assert_eq!(plan.diff[1]["after"]["app"], "web:v1");
    // The ReplicaSets are read by the Deployment's selector, not the
    // namespace's every one.
    assert!(
        w.events
            .borrow()
            .iter()
            .any(|e| e == "cluster: list replicasets labelled app=web"),
        "{:?}",
        w.events.borrow()
    );
}

#[tokio::test]
async fn a_rollback_to_a_revision_that_is_not_kept_is_refused() {
    let w = rollback_world(Some("7"));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: revision_exists"),
        "{e:#}"
    );
    let w = rollback_world(Some("2"));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("is the current one"), "{e:#}");
}

// ── k8s.cordon-drain ─────────────────────────────────────────────────────

fn drain_world(extra_inputs: &[(&str, &str)]) -> World {
    let mut inputs = vec![("node", "n1")];
    inputs.extend_from_slice(extra_inputs);
    let w = World::new(Class::CordonDrain, &inputs);
    w.cluster.put(Res::Node, node("n1"));
    w.cluster.put(Res::Node, node("n2"));
    w.cluster
        .put(Res::Pod, pod("web-a", "n1", Some("ReplicaSet"), json!([])));
    w.cluster
        .put(Res::Pod, pod("web-b", "n1", Some("ReplicaSet"), json!([])));
    w.cluster
        .put(Res::Pod, pod("agent", "n1", Some("DaemonSet"), json!([])));
    w.cluster
        .put(Res::Pod, pod("web-c", "n2", Some("ReplicaSet"), json!([])));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 1));
    w
}

fn node_pods(w: &World, node: &str) -> BTreeSet<String> {
    w.cluster
        .objects
        .borrow()
        .iter()
        .filter(|((r, _, _), o)| *r == Res::Pod && o["spec"]["nodeName"] == node)
        .map(|((_, _, n), _)| n.clone())
        .collect()
}

#[tokio::test]
async fn a_drain_cordons_and_evicts_all_but_daemonset_pods() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.blast_radius.computed["pods_to_evict"], 2);
    assert_eq!(plan.blast_radius.computed["skipped"]["daemonset"], 1);
    assert_eq!(
        plan.blast_radius.computed["node_pool"]["ready_schedulable_nodes"],
        2
    );
    assert_eq!(plan.dry_run["evictions"][0]["dry_run"], "allowed");
    assert_eq!(node_pods(&w, "n1").len(), 3, "the dry runs evicted nothing");
    w.apply(&digest, None).await.unwrap();
    assert_eq!(
        w.cluster.obj(Res::Node, None, "n1")["spec"]["unschedulable"],
        true
    );
    assert_eq!(node_pods(&w, "n1"), BTreeSet::from(["agent".to_string()]));
    let log = w.touched("apply").unwrap();
    let calls: Vec<&str> = log.writes.iter().map(|e| e.call.as_str()).collect();
    assert_eq!(calls, ["patch", "evict", "evict"]);
    assert!(log.complete);
    w.verify(5).await.unwrap();
    // Rolled back: uncordoned; the pods stay where they went.
    w.rollback().await.unwrap();
    assert_eq!(
        w.cluster.obj(Res::Node, None, "n1")["spec"]["unschedulable"],
        false
    );
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert!(
        rb.reason
            .contains("2 pod(s) were evicted, and uncordoning does not bring them back"),
        "{}",
        rb.reason
    );
}

#[tokio::test]
async fn a_drain_that_a_budget_holds_ends_partial_and_is_uncordoned() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.blocked.borrow_mut().insert(format!("{NS}/web-b"));
    w.drain_secs.set(1);
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "drain_timeout");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(
        log.note.as_deref().unwrap().contains("evicted 1 of 2"),
        "{:?}",
        log.note
    );
    // The pod a budget held is one entry, however many times it was tried.
    let calls: Vec<&str> = log.writes.iter().map(|e| e.call.as_str()).collect();
    assert_eq!(calls, ["patch", "evict", "evict"]);
    let held = &log.writes[2];
    assert_eq!(held.object.name, "web-b");
    assert_eq!(held.state, WriteState::NotWritten);
    assert!(held.retries > 0, "{held:?}");
    assert!(held.answered_at.is_some());
    w.rollback().await.unwrap();
    assert_eq!(
        w.cluster.obj(Res::Node, None, "n1")["spec"]["unschedulable"],
        false
    );
    assert_eq!(
        w.record(&digest, None).await.unwrap()["outcome"],
        "rolled_back"
    );
}

#[tokio::test]
async fn a_drain_judges_the_pool_again_before_it_cordons() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // Another drain cordoned the only other node since the plan.
    w.cluster.edit(Res::Node, None, "n2", |n| {
        n["spec"]["unschedulable"] = json!(true)
    });
    let e = w.apply(&digest, None).await.unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: not_last_ready_node"),
        "{e:#}"
    );
    assert_eq!(w.cluster.writes.get(), 0);
    // And a drain is never run without being told how long it has.
    let mut raw = json!({
        "op": "apply", "class": "k8s.cordon-drain", "target": w.target, "intent": "i",
        "inputs": w.inputs, "plan": w.plan_ref(&digest)["plan"],
    });
    assert!(With::parse(&raw.to_string())
        .unwrap_err()
        .to_string()
        .contains("needs with.timeout_secs"));
    raw["timeout_secs"] = json!(30);
    With::parse(&raw.to_string()).unwrap();
}

#[tokio::test]
async fn a_taint_the_node_s_controllers_move_is_no_drift() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // The node went NotReady and under pressure between plan and apply,
    // as it does in the incident a drain is for.
    let taint = |n: &mut Value| {
        n["spec"]["taints"] = json!([
            { "key": "node.kubernetes.io/not-ready", "effect": "NoExecute" },
            { "key": "node.kubernetes.io/memory-pressure", "effect": "NoSchedule" }
        ])
    };
    w.cluster.edit(Res::Node, None, "n1", taint);
    w.apply(&digest, None).await.unwrap();
    // And again before verify and the rollback.
    w.cluster.edit(
        Res::Node,
        None,
        "n1",
        |n| {
            n["spec"]["taints"] =
                json!([{ "key": "node.kubernetes.io/unreachable", "effect": "NoExecute" }])
        },
    );
    w.verify(5).await.unwrap();
    let out = w.rollback().await.unwrap();
    assert_eq!(out["outcome"], "restored");
    let n1 = w.cluster.obj(Res::Node, None, "n1");
    assert_eq!(n1["spec"]["unschedulable"], false);
    assert_eq!(
        n1["spec"]["taints"][0]["key"], "node.kubernetes.io/unreachable",
        "the controllers' taints are theirs, and left as they are"
    );
    let record = w.record(&digest, None).await.unwrap();
    assert_eq!(record["outcome"], "rolled_back");
    let doc: docs::Record = w.doc(APPLY_RUN, "record", docs::RECORD).unwrap();
    assert_eq!(
        doc.evicted_irreversibly,
        Some(2),
        "an uncordon brings none back"
    );
}

#[tokio::test]
async fn a_record_is_kept_when_an_artifact_cannot_be_read() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(5).await.unwrap();
    let mut extra = w.plan_ref(&digest);
    extra["workflow"] = json!("wf");
    let with = w.with("record", extra);
    let arts = w.arts(APPLY_RUN, "record");
    arts.fail_gets
        .borrow_mut()
        .insert(("verify".into(), docs::VERDICT.into()));
    let out = w.run_with(&with, &arts).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("uncertain"), Some(true)),
        "a verdict not read is not a pass"
    );
    let doc: docs::Record = w.doc(APPLY_RUN, "record", docs::RECORD).unwrap();
    assert_eq!(doc.unknown.len(), 1, "{:?}", doc.unknown);
    assert!(doc.unknown[0].contains("verify/verdict.json could not be read"));
    // Read again, it succeeded.
    assert_eq!(
        w.record(&digest, None).await.unwrap()["outcome"],
        "succeeded"
    );
}

#[tokio::test]
async fn the_gate_s_name_is_held_to_a_task_s() {
    let w = scale_world("5");
    let base = json!({
        "op": "drift-check", "class": "k8s.scale", "target": w.target, "intent": "i",
        "inputs": w.inputs,
    });
    for bad in ["", "../plan", "a/b", "a b", "approve?x"] {
        let mut raw = base.clone();
        raw["approval"] = json!(bad);
        assert!(
            With::parse(&raw.to_string())
                .unwrap_err()
                .to_string()
                .contains("with.approval"),
            "{bad:?}"
        );
    }
    let mut raw = base;
    raw["approval"] = json!("approve");
    With::parse(&raw.to_string()).unwrap();
}

#[tokio::test]
async fn a_held_eviction_is_put_once_a_try_marker_first() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.blocked.borrow_mut().insert(format!("{NS}/web-b"));
    w.drain_secs.set(1);
    let tries_before = w.cluster.evict_attempts.get();
    w.events.borrow_mut().clear();
    w.apply(&digest, None).await.unwrap_err();
    let tries = w.cluster.evict_attempts.get() - tries_before;
    let puts = w
        .events
        .borrow()
        .iter()
        .filter(|e| e.starts_with("store: apply/touched.json"))
        .count();
    // The empty log, the cordon's marker and outcome, web-a's marker and
    // outcome, one put for each try of web-b, and the log's end.
    assert_eq!(puts, 5 + tries - 1 + 1, "{tries} tries");
    // Each try of web-b's is kept as attempted before it is sent.
    let held: Vec<String> = w
        .events
        .borrow()
        .iter()
        .filter(|e| e.starts_with("store: apply/touched.json"))
        .skip(5)
        .cloned()
        .collect();
    assert!(
        held[..held.len() - 1]
            .iter()
            .all(|e| e.ends_with("attempted")),
        "{held:?}"
    );
    assert!(held.last().unwrap().ends_with("not_written"));
    // Every eviction request, each try of it, follows its marker.
    let order: Vec<String> = w
        .events
        .borrow()
        .iter()
        .filter(|e| {
            e.starts_with("store: apply/touched.json") || e.starts_with("cluster: evict request")
        })
        .cloned()
        .collect();
    let requests: Vec<usize> = order
        .iter()
        .enumerate()
        .filter(|(_, e)| e.starts_with("cluster: evict request"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(requests.len(), tries, "{order:?}");
    for i in requests {
        assert!(
            i > 0 && order[i - 1].ends_with("attempted"),
            "request {i} not after its marker: {order:?}"
        );
    }
}

#[tokio::test]
async fn a_409_for_a_pod_still_there_ends_the_drain() {
    // One conflict: the pod is read and judged again, and evicted.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.conflict_evicts.set(1);
    w.apply(&digest, None).await.unwrap();
    assert_eq!(node_pods(&w, "n1"), BTreeSet::from(["agent".to_string()]));
    assert!(!w.touched("apply").unwrap().uncertain());

    // A conflict under each of the tries: the drain ends, partial, at the
    // third, with no fourth request.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.conflict_evicts.set(10);
    let before = w.cluster.evict_attempts.get();
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(w.cluster.evict_attempts.get() - before, 3, "three requests");
    assert_eq!(code(&e), "eviction_refused");
    assert!(
        format!("{e:#}").contains("changed under each of 3 tries"),
        "{e:#}"
    );
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(node_pods(&w, "n1").contains("web-a"), "not counted gone");
    // What the last 409 was is not known: the entry says so, and the run is
    // quarantined whatever the rollback finds. The two before it, the pod
    // read again and still there, are each kept as a budget maybe debited.
    assert!(log.uncertain(), "{:?}", log.writes);
    let states: Vec<WriteState> = log
        .writes
        .iter()
        .filter(|e| e.call == "evict")
        .map(|e| e.state)
        .collect();
    assert_eq!(
        states,
        [
            WriteState::BudgetMaybeDebited,
            WriteState::BudgetMaybeDebited,
            WriteState::Uncertain
        ]
    );
    assert_eq!(w.rollback().await.unwrap()["outcome"], "restored");
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(out["quarantine"], true, "{out}");
}

#[tokio::test]
async fn a_404_for_a_pod_still_there_ends_the_drain_and_one_gone_is_counted() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // A 404 for a pod still there: read and judged again, and tried again.
    *w.cluster.fail_next_evict.borrow_mut() = Some(KubeError::api(404, "NotFound", "not found"));
    w.apply(&digest, None).await.unwrap();
    assert!(!node_pods(&w, "n1").contains("web-a"));
    // Each try its own entry: the refused one stays, the budget maybe
    // debited by it, beside the one that evicted the pod.
    let log = w.touched("apply").unwrap();
    let a: Vec<(WriteState, u32)> = log
        .writes
        .iter()
        .filter(|e| e.object.name == "web-a")
        .map(|e| (e.state, e.retries))
        .collect();
    assert_eq!(
        a,
        [
            (WriteState::BudgetMaybeDebited, 0),
            (WriteState::Completed, 0)
        ]
    );
    assert!(log.writes[1]
        .detail
        .as_deref()
        .unwrap()
        .contains("still there"));

    // A pod that is truly gone is counted gone, and the drain goes on.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster
        .vanish_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(
        (
            out["evicted"].as_u64(),
            out["gone_before_eviction"].as_u64()
        ),
        (Some(1), Some(1))
    );
    let log = w.touched("apply").unwrap();
    assert!(!log.uncertain());
    assert_eq!(log.writes[1].state, WriteState::BudgetMaybeDebited);
}

#[tokio::test]
async fn a_pod_that_cannot_be_read_again_is_uncertain() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    *w.cluster.fail_next_evict.borrow_mut() = Some(KubeError::api(404, "NotFound", "not found"));
    w.cluster.fail_pod_lists_after_evict.set(true);
    let e = w.apply(&digest, None).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("reading shop/web-a before its eviction"),
        "{e:#}"
    );
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(log.uncertain(), "{:?}", log.writes);
    assert!(log.note.as_deref().unwrap().contains("could not be read"));
    w.cluster.fail_pod_lists_after_evict.set(false);
    w.rollback().await.unwrap();
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(out["quarantine"], true, "{out}");
}

#[tokio::test]
async fn a_rollback_never_undoes_a_cordon_another_made_since() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let manager = crate::cluster::field_manager("intent-1");
    let field: &[&str] = &["spec", "unschedulable"];
    let n1 = w.cluster.obj(Res::Node, None, "n1");
    assert!(crate::cluster::still_ours(&n1, &manager, field, false));
    // The operator uncordons, then cordons again for maintenance.
    w.cluster.write_as(
        Res::Node,
        None,
        "n1",
        "kubectl-uncordon",
        field,
        json!(false),
        false,
    );
    w.cluster.write_as(
        Res::Node,
        None,
        "n1",
        "kubectl-cordon",
        field,
        json!(true),
        false,
    );
    let writes = w.cluster.writes.get();
    let e = w.rollback().await.unwrap_err();
    assert_eq!(code(&e), "rollback_refused");
    assert!(format!("{e:#}").contains("not_ours"), "{e:#}");
    assert_eq!(w.cluster.writes.get(), writes);
    assert_eq!(
        w.cluster.obj(Res::Node, None, "n1")["spec"]["unschedulable"],
        true
    );
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert!(rb.quarantine);

    // Another manager applying the same value shares the field: not ours
    // alone, so not uncordoned either.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster.write_as(
        Res::Node,
        None,
        "n1",
        "maintenance-operator",
        field,
        json!(true),
        true,
    );
    let n1 = w.cluster.obj(Res::Node, None, "n1");
    assert!(!crate::cluster::still_ours(&n1, &manager, field, false));
    let e = w.rollback().await.unwrap_err();
    assert!(format!("{e:#}").contains("not_ours"), "{e:#}");
}

#[tokio::test]
async fn a_rollback_never_undoes_a_scale_another_made_since() {
    // We scale to 5; an operator scales to 7, then back to 5.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let field: &[&str] = &["spec", "replicas"];
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        "kubectl-scale",
        field,
        json!(7),
        false,
    );
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        "kubectl-scale",
        field,
        json!(5),
        false,
    );
    let e = w.rollback().await.unwrap_err();
    assert!(format!("{e:#}").contains("not_ours"), "{e:#}");
    assert_eq!(
        w.deployment()["spec"]["replicas"],
        5,
        "the operator's 5 stays"
    );

    // The same for a restart's annotation, and a rollback's template: one
    // who wrote the template since owns part of it.
    let w = restart("Deployment", Res::Deployment).await;
    let at: &[&str] = &[
        "spec",
        "template",
        "metadata",
        "annotations",
        RESTART_ANNOTATION,
    ];
    let now =
        w.deployment()["spec"]["template"]["metadata"]["annotations"][RESTART_ANNOTATION].clone();
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        "kubectl-rollout",
        at,
        now,
        true,
    );
    let e = w.rollback().await.unwrap_err();
    assert!(format!("{e:#}").contains("not_ours"), "{e:#}");

    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let image: &[&str] = &["spec", "template", "spec", "terminationGracePeriodSeconds"];
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        "kubectl-edit",
        image,
        json!(30),
        false,
    );
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["template"]["spec"]
            .as_object_mut()
            .unwrap()
            .remove("terminationGracePeriodSeconds");
    });
    let e = w.rollback().await.unwrap_err();
    assert!(format!("{e:#}").contains("not_ours"), "{e:#}");
}

#[tokio::test]
async fn record_quarantines_what_it_cannot_prove() {
    // Rolled back, and no apply log: the target is back, the rest unknown.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.rollback().await.unwrap();
    w.store.borrow_mut().remove(&(
        APPLY_RUN.to_string(),
        "apply".to_string(),
        docs::TOUCHED.to_string(),
    ));
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("rolled_back"), Some(true))
    );

    // A verdict of another schema is unknown, never a pass.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(5).await.unwrap();
    let mut v: Value = w.doc(APPLY_RUN, "verify", docs::VERDICT).unwrap();
    v["schema"] = json!("something.else/v9");
    w.put_raw(APPLY_RUN, "verify", docs::VERDICT, v.to_string().as_bytes());
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(out["outcome"], "uncertain");
    let doc: docs::Record = w.doc(APPLY_RUN, "record", docs::RECORD).unwrap();
    assert!(
        doc.unknown[0].contains("not one this step writes"),
        "{:?}",
        doc.unknown
    );

    // No plan loaded, and an apply log with a write: quarantined.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.store.borrow_mut().remove(&(
        APPLY_RUN.to_string(),
        "plan".to_string(),
        docs::PLAN.to_string(),
    ));
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("plan_not_loaded"), Some(true))
    );
    // ... and with none, not.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("plan_not_loaded"), Some(false))
    );
    // ... but a drift check that cleared apply, and no apply log (with no
    // second attempt's marker either): apply may have run and its log be
    // lost, so quarantined.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    w.store.borrow_mut().remove(&(
        APPLY_RUN.to_string(),
        "plan".to_string(),
        docs::PLAN.to_string(),
    ));
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("plan_not_loaded"), Some(true))
    );
}

#[tokio::test]
async fn a_completed_apply_is_not_failed_by_its_summary_s_read() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    // Every read after the write fails.
    w.cluster.fail_gets_after_write.set(true);
    let out = w.apply(&digest, None).await.unwrap();
    assert!(out["generation"].is_null(), "{out}");
    let log = w.touched("apply").unwrap();
    assert!(log.complete && !log.uncertain());
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
    // The task succeeded, so the run starts no rollback (`one_failed`).
    assert!(w.raw(APPLY_RUN, "rollback", docs::ROLLBACK).is_none());
}

#[tokio::test]
async fn a_rollback_after_an_uncertain_eviction_stays_quarantined() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    *w.cluster.fail_next_evict.borrow_mut() = Some(KubeError::api(403, "Forbidden", "no"));
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "eviction_refused");
    assert!(
        w.touched("apply").unwrap().uncertain(),
        "a 403 on an eviction is not proof"
    );
    assert_eq!(w.rollback().await.unwrap()["outcome"], "restored");
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("rolled_back"), Some(true))
    );
}

#[tokio::test]
async fn a_restore_the_server_made_something_else_is_refused() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    // A webhook that holds the replicas at 5 whatever is written.
    *w.cluster.controller.borrow_mut() = Some(Box::new(|d: &mut Value| {
        d["spec"]["replicas"] = json!(5);
        settle(d);
    }));
    let e = w.rollback().await.unwrap_err();
    assert_eq!(code(&e), "rollback_refused");
    let rb: docs::RollbackDoc = w.doc(APPLY_RUN, "rollback", docs::ROLLBACK).unwrap();
    assert!(rb.quarantine);
    assert!(
        rb.reason.contains("not the before-snapshot"),
        "{}",
        rb.reason
    );
}

#[tokio::test]
async fn a_pod_made_again_under_its_name_is_not_evicted() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster
        .recreate_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    w.events.borrow_mut().clear();
    let out = w.apply(&digest, None).await.unwrap();
    // The refusal is kept uncertain first, and settled only once the pod is
    // read again and found made again.
    let puts: Vec<String> = w
        .events
        .borrow()
        .iter()
        .filter(|e| e.starts_with("store: apply/touched.json"))
        .cloned()
        .collect();
    let first = puts
        .iter()
        .position(|e| e.ends_with("uncertain"))
        .expect("kept uncertain");
    assert!(
        puts[first + 1].ends_with("refused_budget_maybe_debited"),
        "{puts:?}"
    );
    // The listed pod's eviction was refused by its uid; the pod made again
    // under its name is not the one approved: listed, and not evicted.
    let log = w.touched("apply").unwrap();
    let tried: Vec<(&str, Option<&str>, WriteState)> = log
        .writes
        .iter()
        .filter(|e| e.call == "evict")
        .map(|e| (e.object.name.as_str(), e.object.uid.as_deref(), e.state))
        .collect();
    assert_eq!(
        tried,
        [
            ("web-a", Some("uid-web-a"), WriteState::BudgetMaybeDebited),
            ("web-b", Some("uid-web-b"), WriteState::Completed),
        ]
    );
    assert!(log.writes[1].detail.as_deref().unwrap().contains("409"));
    assert!(!log.uncertain(), "a pod made again is not an unknown");
    assert!(log.complete);
    assert!(
        log.note.as_deref().unwrap().contains("so not evicted"),
        "{:?}",
        log.note
    );
    assert_eq!(out["made_again_pods"], json!([format!("{NS}/web-a")]));
    assert_eq!(out["unplanned_pods"], json!([]));
    assert_eq!(
        node_pods(&w, "n1"),
        BTreeSet::from(["agent", "web-a"].map(String::from)),
        "the pod made again is left"
    );
    assert_eq!(
        w.cluster.obj(Res::Pod, Some(NS), "web-a")["metadata"]["uid"],
        "uid-web-a-again"
    );
    // Verify judges the node: a pod is left on it.
    let e = w.verify(1).await.unwrap_err();
    assert_eq!(code(&e), "verify_failed");
    assert!(format!("{e:#}").contains("web-a"), "{e:#}");

    // One made again that no controller owns is listed and left the same
    // way: the drain does not end on it, as it evicts it not.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster
        .recreate_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    w.cluster.recreate_bare.set(true);
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["made_again_pods"], json!([format!("{NS}/web-a")]));
    assert_eq!(
        w.cluster.obj(Res::Pod, Some(NS), "web-a")["metadata"]["uid"],
        "uid-web-a-again"
    );
}

#[tokio::test]
async fn a_drain_refuses_pods_it_would_lose_unless_local_storage_is_allowed() {
    let w = drain_world(&[]);
    w.cluster.put(Res::Pod, pod("bare", "n1", None, json!([])));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op("plan", PLAN_RUN, "plan", w.blast(json!({ "max_pods": 5 })))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "unevictable_pods");

    let scratch = json!([{ "name": "tmp", "emptyDir": {} }]);
    let w = drain_world(&[]);
    w.cluster.put(
        Res::Pod,
        pod("cache", "n1", Some("ReplicaSet"), scratch.clone()),
    );
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op("plan", PLAN_RUN, "plan", w.blast(json!({ "max_pods": 5 })))
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("refuse_local_storage"), "{e:#}");

    let w = drain_world(&[("allow_local_storage", "true")]);
    w.cluster
        .put(Res::Pod, pod("cache", "n1", Some("ReplicaSet"), scratch));
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    assert!(!node_pods(&w, "n1").contains("cache"));
}

#[tokio::test]
async fn a_drain_evicts_only_the_pods_the_plan_named() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 2 })).await.unwrap();
    // Pods landed on the node after the plan: one a drain would evict, one
    // it would lose. The approval covers neither.
    w.cluster.put(
        Res::Pod,
        pod("web-late", "n1", Some("ReplicaSet"), json!([])),
    );
    w.cluster
        .put(Res::Pod, pod("bare-late", "n1", None, json!([])));
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["evicted"], 2);
    assert_eq!(
        out["unplanned_pods"],
        json!([format!("{NS}/bare-late"), format!("{NS}/web-late")])
    );
    assert_eq!(
        node_pods(&w, "n1"),
        BTreeSet::from(["agent", "bare-late", "web-late"].map(String::from)),
        "not evicted"
    );
    let log = w.touched("apply").unwrap();
    assert!(log.complete);
    assert!(log
        .note
        .as_deref()
        .unwrap()
        .contains("not in the approved plan"));
    let evicted: Vec<&str> = log
        .writes
        .iter()
        .filter(|e| e.call == "evict")
        .map(|e| e.object.name.as_str())
        .collect();
    assert_eq!(evicted, ["web-a", "web-b"]);
    // Verify judges the node: pods are left on it.
    let e = w.verify(1).await.unwrap_err();
    assert_eq!(code(&e), "verify_failed");
    assert!(format!("{e:#}").contains("web-late"), "{e:#}");
    assert!(format!("{e:#}").contains("bare-late"), "{e:#}");
}

#[tokio::test]
async fn a_slow_call_before_the_drain_comes_out_of_its_time() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // Every GET takes 0.6 s: apply's read of the node before the cordon
    // takes most of the drain's 1 s, the cordon's own read cannot fit in
    // what is left, and the drain ends partial, saying so, in time.
    w.cluster.get_delay.set(Duration::from_millis(600));
    w.drain_secs.set(1);
    let started = std::time::Instant::now();
    let e = w
        .op("apply", APPLY_RUN, "apply", w.apply_extra(&digest, None))
        .await
        .unwrap_err();
    assert!(
        // Wide of the 1 s it takes, for a loaded machine: it would
        // otherwise go on reading the node, call after slow call.
        started.elapsed() < Duration::from_millis(7500),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(code(&e), "drain_timeout", "{e:#}");
    assert!(format!("{e:#}").contains("did not answer in time"), "{e:#}");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(log.note.as_deref().unwrap().starts_with("drain_timeout"));
    assert_eq!(w.cluster.writes.get(), 0, "nothing reached the cluster");
}

#[tokio::test]
async fn a_round_of_verify_that_fails_to_read_is_asked_again() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    *w.cluster.fail_next_get.borrow_mut() = Some(KubeError::api(503, "ServiceUnavailable", "etcd"));
    w.verify(5).await.unwrap();
    let verdict: docs::Verdict = w.doc(APPLY_RUN, "verify", docs::VERDICT).unwrap();
    assert_eq!(verdict.verdict, "pass");
    assert!(
        verdict.last_error.as_deref().unwrap().contains("503"),
        "{verdict:?}"
    );
}

#[tokio::test]
async fn the_approval_binds_each_planned_pod_s_uid() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 2 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(
        plan.change["evict"][0],
        json!({ "key": format!("{NS}/web-a"), "uid": "uid-web-a",
                "owner": { "kind": "ReplicaSet", "name": "owner", "uid": "o" } })
    );
    // web-a was made again, under its name, between plan and apply: the
    // approval named the pod it replaced, so it is listed and not evicted.
    w.cluster.edit(Res::Pod, Some(NS), "web-a", |p| {
        p["metadata"]["uid"] = json!("uid-web-a-new")
    });
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["made_again_pods"], json!([format!("{NS}/web-a")]));
    assert_eq!(out["unplanned_pods"], json!([]));
    assert_eq!(out["evicted"], 1);
    let log = w.touched("apply").unwrap();
    assert!(
        log.note.as_deref().unwrap().contains("so not evicted"),
        "{:?}",
        log.note
    );
    assert!(
        !log.writes.iter().any(|e| e.object.name == "web-a"),
        "{:?}",
        log.writes
    );
    assert_eq!(
        w.cluster.obj(Res::Pod, Some(NS), "web-a")["metadata"]["uid"],
        "uid-web-a-new"
    );
}

#[test]
fn approval_covers_what_dagron_api_writes() {
    // dagron-api's writer, by its format string: this crate does not
    // depend on dagron-api (nor on a crate it could share a constant
    // through without a dependency of its own), so its source is read as
    // text, and the line is matched by its shape, `{digest}  {task}/{name}`
    // and a newline, whatever its placeholders are named.
    let src = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../dagron-api/src/routes/control.rs"),
    )
    .unwrap();
    assert!(
        src.contains(r#"APPROVED_DIGESTS_FILE: &str = "approved.sha256";"#),
        "dagron-api's approval document moved: hold approval_covers to it"
    );
    // One placeholder (`{}` or `{name}`) at the start of `s`: what follows.
    fn placeholder(s: &str) -> Option<&str> {
        let rest = s.strip_prefix('{')?;
        let end = rest.find('}')?;
        rest[..end]
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
            .then_some(&rest[end + 1..])
    }
    fn shape(lit: &str) -> Option<bool> {
        let s = placeholder(lit)?.strip_prefix("  ")?;
        let s = placeholder(s)?.strip_prefix('/')?;
        Some(placeholder(s)? == r"\n")
    }
    let line_shape = |lit: &str| shape(lit).unwrap_or(false);
    // Each literal that opens with a placeholder, up to its closing quote.
    let mut literals = src
        .match_indices("\"{")
        .filter_map(|(at, _)| src[at + 1..].split('"').next());
    assert!(
        literals.any(line_shape),
        "dagron-api's approved.sha256 line changed: hold approval_covers to it"
    );
    let sha = "ab".repeat(32);
    for line in [
        format!("{sha}  plan/plan.json\n"),
        format!("{}  plan/plan.json\n", sha.to_uppercase()),
        format!("{sha} *plan/plan.json\n"),
        format!("{sha}  ./plan/plan.json\n"),
        format!("{}  other/x\n{sha}  plan/plan.json\n", "0".repeat(64)),
    ] {
        assert!(
            crate::ops::approval_covers(line.as_bytes(), &sha),
            "{line:?}"
        );
    }
    for line in [
        format!("{sha}  plan/other.json\n"),
        format!("{}  plan/plan.json\n", "0".repeat(64)),
        format!("{sha}\n"),
    ] {
        assert!(
            !crate::ops::approval_covers(line.as_bytes(), &sha),
            "{line:?}"
        );
    }
}

#[tokio::test]
async fn a_terminating_pod_is_gone_for_the_drain_and_said() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // Evicted pods stay, terminating, in a long grace period.
    w.cluster.terminate_slowly.set(true);
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(
        out["terminating_pods"],
        json!([format!("{NS}/web-a"), format!("{NS}/web-b")])
    );
    let log = w.touched("apply").unwrap();
    assert!(log.complete);
    assert!(
        log.note.as_deref().unwrap().contains("still terminating"),
        "{:?}",
        log.note
    );
    // And verify does not count them as left to evict.
    w.verify(5).await.unwrap();
}

#[tokio::test]
async fn inputs_refused_by_apply_leave_an_empty_log() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    let mut with = w.with("apply", w.apply_extra(&digest, None));
    with.inputs.insert("cluster".into(), "prod-eu".into());
    let e = w
        .run_with(&with, &w.arts(APPLY_RUN, "apply"))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "cluster_unknown");
    let log = w.touched("apply").expect("the log was kept first");
    assert!(log.writes.is_empty() && !log.maybe_written());
}

#[tokio::test]
async fn inputs_refused_by_rollback_leave_an_empty_log() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let mut with = w.with("rollback", json!({ "rollback": "restore_snapshot" }));
    with.inputs.insert("cluster".into(), "prod-eu".into());
    let e = w
        .run_with(&with, &w.arts(APPLY_RUN, "rollback"))
        .await
        .unwrap_err();
    assert_eq!(code(&e), "cluster_unknown");
    let log = w.touched("rollback").expect("the log was kept first");
    assert!(log.writes.is_empty() && !log.maybe_written());
}

#[tokio::test]
async fn a_pod_orphaned_between_its_read_and_its_eviction_is_not_evicted() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // Its owner reference is taken away after the drain read it: the
    // eviction's resourceVersion refuses it, and read again it is a pod a
    // drain would lose.
    w.cluster
        .orphan_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "unevictable_pods", "{e:#}");
    assert!(
        format!("{e:#}").contains("owner or volumes changed"),
        "{e:#}"
    );
    assert!(node_pods(&w, "n1").contains("web-a"), "never evicted");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
}

#[tokio::test]
async fn a_hung_eviction_ends_the_drain_partial_in_time() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.hang_evict.set(true);
    w.drain_secs.set(1);
    // The drain has 1 s (`apply_extra`): the hung call is given that less
    // the reserve, and the partial log is still kept.
    w.events.borrow_mut().clear();
    let started = std::time::Instant::now();
    let e = w.apply(&digest, None).await.unwrap_err();
    // The request reached the server (and hung there) after its marker.
    let order: Vec<String> = w
        .events
        .borrow()
        .iter()
        .filter(|e| {
            e.starts_with("store: apply/touched.json") || e.starts_with("cluster: evict request")
        })
        .cloned()
        .collect();
    let request = order
        .iter()
        .position(|e| e == "cluster: evict request web-a")
        .expect("the request was made");
    assert!(order[request - 1].ends_with("attempted"), "{order:?}");
    assert!(
        // Wide of the ~1 s it takes, for a loaded machine: the hung call
        // would otherwise never end.
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(code(&e), "drain_timeout");
    assert!(format!("{e:#}").contains("did not answer in time"), "{e:#}");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    let a = log
        .writes
        .iter()
        .find(|e| e.object.name == "web-a")
        .unwrap();
    assert_eq!(
        a.state,
        WriteState::Uncertain,
        "a hung eviction is not known"
    );
    assert!(log.note.as_deref().unwrap().contains("still on the node"));
}

#[tokio::test]
async fn a_refusal_not_settled_stays_uncertain() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster
        .recreate_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.op("drift-check", APPLY_RUN, "drift_check", json!({}))
        .await
        .unwrap();
    // Puts: the empty log, the cordon's marker and outcome, web-a's marker
    // and its refusal (uncertain); the sixth, its settling, fails, as a
    // task that died there would leave it.
    let arts = w.arts(APPLY_RUN, "apply");
    arts.fail_puts_from.set(Some(5));
    w.run_with(&w.with("apply", w.apply_extra(&digest, None)), &arts)
        .await
        .unwrap_err();
    let log = w.touched("apply").unwrap();
    let a = log
        .writes
        .iter()
        .find(|e| e.object.name == "web-a")
        .unwrap();
    assert_eq!(a.state, WriteState::Uncertain);
    assert!(log.uncertain());
}

#[tokio::test]
async fn a_pod_first_seen_at_the_drain_s_last_look_is_reported() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // A pod lands on the node as the last of the drain's evictions is made
    // (its controller ignores the cordon).
    *w.cluster.controller.borrow_mut() = None;
    w.cluster.land_after_evict.borrow_mut().push(pod(
        "web-landed",
        "n1",
        Some("ReplicaSet"),
        json!([]),
    ));
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["unplanned_pods"], json!([format!("{NS}/web-landed")]));
    assert!(node_pods(&w, "n1").contains("web-landed"), "not evicted");
}

#[tokio::test]
async fn a_drain_needs_another_ready_node_and_budgets_that_allow_it() {
    let w = drain_world(&[]);
    w.cluster.edit(Res::Node, None, "n2", |n| {
        n["spec"]["unschedulable"] = json!(true)
    });
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: not_last_ready_node"),
        "{e:#}"
    );

    let w = drain_world(&[]);
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 0));
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": w.preconditions() }),
        )
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("precondition_failed: pdbs_allow_eviction"),
        "{e:#}"
    );
}

// ── RBAC ─────────────────────────────────────────────────────────────────

/// Every call each class's operations make is one its Role grants, and
/// every grant is used: the Role is exactly the class's verbs.
#[tokio::test]
async fn each_class_calls_only_what_its_role_grants_and_uses_all_of_it() {
    let mut used: BTreeMap<Class, BTreeSet<(String, String, String)>> = BTreeMap::new();
    let mut add = |class: Class, w: &World| {
        used.entry(class)
            .or_default()
            .extend(w.cluster.calls.borrow().iter().cloned());
    };

    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(5).await.unwrap();
    w.rollback().await.unwrap();
    add(Class::Scale, &w);
    let w = World::new(
        Class::Scale,
        &[
            ("namespace", NS),
            ("kind", "StatefulSet"),
            ("name", "web"),
            ("replicas", "5"),
        ],
    );
    w.cluster
        .put(Res::StatefulSet, workload("StatefulSet", "web", 4));
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    add(Class::Scale, &w);

    for (kind, res) in [
        ("Deployment", Res::Deployment),
        ("StatefulSet", Res::StatefulSet),
        ("DaemonSet", Res::DaemonSet),
    ] {
        let w = restart(kind, res).await;
        w.rollback().await.unwrap();
        add(Class::Restart, &w);
    }

    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(1).await.ok();
    w.rollback().await.unwrap();
    add(Class::Rollback, &w);

    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.verify(5).await.unwrap();
    w.rollback().await.unwrap();
    add(Class::CordonDrain, &w);

    for class in Class::ALL {
        let granted: BTreeSet<(String, String, String)> = crate::rbac::grants(*class)
            .iter()
            .map(|(g, r, v)| (g.to_string(), r.to_string(), v.to_string()))
            .collect();
        let used = &used[class];
        let beyond: Vec<_> = used.difference(&granted).collect();
        assert!(
            beyond.is_empty(),
            "{}: calls its Role does not grant: {beyond:?}",
            class.as_str()
        );
        let idle: Vec<_> = granted.difference(used).collect();
        assert!(
            idle.is_empty(),
            "{}: grants no operation uses: {idle:?}",
            class.as_str()
        );
    }
}

#[tokio::test]
async fn a_later_429_does_not_erase_an_earlier_refusal() {
    // web-a's first try is refused (409) after its budget may have been
    // debited; read again it is still there, and from then on its budget
    // holds it (429) until the drain is out of time.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.conflict_evicts.set(1);
    w.cluster.block_after_conflict.set(true);
    w.drain_secs.set(1);
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "drain_timeout", "{e:#}");
    let log = w.touched("apply").unwrap();
    let a: Vec<(WriteState, bool)> = log
        .writes
        .iter()
        .filter(|e| e.object.name == "web-a")
        .map(|e| (e.state, e.retries > 0))
        .collect();
    // The refused try keeps its own entry, whatever the 429s after it.
    assert_eq!(a[0].0, WriteState::BudgetMaybeDebited, "{:?}", log.writes);
    assert_eq!(a.len(), 2, "{:?}", log.writes);
    assert_eq!(a[1].0, WriteState::NotWritten, "{:?}", log.writes);
    // web-a's entries alone (not the cordon's) still say a write may have
    // reached the cluster.
    let only_a = |log: &WriteLog| WriteLog {
        writes: log
            .writes
            .iter()
            .filter(|e| e.object.name == "web-a")
            .cloned()
            .collect(),
        ..log.clone()
    };
    assert!(only_a(&log).maybe_written(), "{:?}", log.writes);

    // A lone 429, with nothing before it, stays `not_written`.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.blocked.borrow_mut().insert(format!("{NS}/web-a"));
    w.drain_secs.set(1);
    w.apply(&digest, None).await.unwrap_err();
    let log = w.touched("apply").unwrap();
    let a: Vec<WriteState> = log
        .writes
        .iter()
        .filter(|e| e.object.name == "web-a")
        .map(|e| e.state)
        .collect();
    assert_eq!(a, [WriteState::NotWritten]);
    assert!(!only_a(&log).maybe_written(), "{:?}", log.writes);
}

#[test]
fn a_pod_held_by_429s_is_asked_less_often() {
    use crate::write::throttle_wait;
    let poll = Duration::from_millis(5);
    let waits: Vec<u128> = (0..5).map(|n| throttle_wait(poll, n).as_millis()).collect();
    assert_eq!(waits, [5, 10, 20, 40, 80]);
    // At most 30 s apart, however long it says no.
    assert_eq!(throttle_wait(poll, 20), Duration::from_secs(30));
    assert_eq!(throttle_wait(poll, u32::MAX), Duration::from_secs(30));
    // A poll longer than that is the pause, not shortened.
    let slow = Duration::from_secs(45);
    assert_eq!(throttle_wait(slow, 3), slow);
}

#[tokio::test]
async fn a_drain_backs_off_a_budget_that_keeps_saying_no() {
    // web-a's budget holds it (429) for the drain's whole time. With the
    // pause doubled from 5 ms at each 429, about 0.75 s of drain (1 s less
    // the reserve) is 7 or 8 tries; at the poll alone it would be over a
    // hundred.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster.blocked.borrow_mut().insert(format!("{NS}/web-a"));
    w.drain_secs.set(1);
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "drain_timeout", "{e:#}");
    let log = w.touched("apply").unwrap();
    let tries: Vec<u32> = log
        .writes
        .iter()
        .filter(|e| e.object.name == "web-a")
        .map(|e| e.retries + 1)
        .collect();
    assert_eq!(tries.len(), 1, "{:?}", log.writes);
    assert!((3..=10).contains(&tries[0]), "{tries:?} tries in 1 s");
}

#[tokio::test]
async fn a_planned_pod_that_ended_is_left_and_not_waited_on() {
    // web-a ends just as its eviction reaches it: the eviction is refused
    // (its resourceVersion moved), and read again it is a pod a drain
    // leaves. The drain does not wait for it to leave the node.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.cluster
        .finish_before_evict
        .borrow_mut()
        .insert("web-a".to_string());
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["evicted"], 1);
    assert_eq!(
        out["skipped_pods"],
        json!([format!("{NS}/web-a (skip_finished)")])
    );
    assert_eq!(out["gone_before_eviction"], 0);
    let log = w.touched("apply").unwrap();
    assert!(log.complete);
    assert!(node_pods(&w, "n1").contains("web-a"), "left, ended");
}

#[tokio::test]
async fn a_terminating_pod_is_left_whoever_owns_it() {
    let w = drain_world(&[]);
    let mut bare = pod("bare", "n1", None, json!([]));
    bare["metadata"]["deletionTimestamp"] = json!("2026-12-11T10:00:00Z");
    w.cluster.put(Res::Pod, bare);
    w.plan(json!({ "max_pods": 5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.blast_radius.computed["skipped"]["terminating"], 1);
    assert_eq!(plan.blast_radius.computed["pods_to_evict"], 2);

    // Not terminating, the same pod is refused.
    let w = drain_world(&[]);
    w.cluster.put(Res::Pod, pod("bare", "n1", None, json!([])));
    let e = w.plan(json!({ "max_pods": 5 })).await.unwrap_err();
    assert_eq!(code(&e), "unevictable_pods");
}

#[tokio::test]
async fn a_generic_ephemeral_volume_is_storage_of_the_pod_s_own() {
    let w = drain_world(&[]);
    w.cluster.put(
        Res::Pod,
        pod(
            "scratch",
            "n1",
            Some("ReplicaSet"),
            json!([{ "name": "s", "ephemeral": { "volumeClaimTemplate": { "spec": {} } } }]),
        ),
    );
    let e = w.plan(json!({ "max_pods": 5 })).await.unwrap_err();
    assert!(format!("{e:#}").contains("refuse_local_storage"), "{e:#}");

    // A claim that outlives the pod is no reason to refuse.
    let w = drain_world(&[]);
    w.cluster.put(
        Res::Pod,
        pod(
            "db",
            "n1",
            Some("StatefulSet"),
            json!([{ "name": "d", "persistentVolumeClaim": { "claimName": "data-db" } }]),
        ),
    );
    w.plan(json!({ "max_pods": 5 })).await.unwrap();
}

#[tokio::test]
async fn a_node_with_more_pods_than_the_log_keeps_is_refused_at_plan() {
    let w = drain_world(&[]);
    for i in 0..crate::ctx::DRAIN_MAX_PODS {
        w.cluster.put(
            Res::Pod,
            pod(&format!("many-{i}"), "n1", Some("ReplicaSet"), json!([])),
        );
    }
    let e = w.plan(json!({ "max_pods": 5000 })).await.unwrap_err();
    assert_eq!(code(&e), "too_many_pods", "{e:#}");
    assert_eq!(w.cluster.writes.get(), 0);
}

#[test]
fn a_full_drain_s_log_fits_its_bound() {
    // Every pod the log is bounded for at its most entries, each at its
    // longest: the log as put. The detail is the worst for escaping: quotes
    // (two bytes each as JSON) and control characters (six), clipped as
    // the log clips it.
    let worst = format!("{}{}", "\"".repeat(1024), "\u{1}".repeat(300));
    let detail = crate::ctx::clip(worst);
    assert!(
        crate::ctx::escaped_len(&detail) <= crate::ctx::DETAIL_MAX_BYTES,
        "{}",
        crate::ctx::escaped_len(&detail)
    );
    assert!(detail.ends_with("..."));
    let controls = crate::ctx::clip("\u{1}".repeat(2000));
    assert!(crate::ctx::escaped_len(&controls) <= crate::ctx::DETAIL_MAX_BYTES);
    assert_eq!(crate::ctx::clip("short".to_string()), "short");
    // The escaped length is serde_json's own, for every kind of character.
    let mixed = "a\"\\\n\t\u{1}\u{1f}\u{7f}é€😀 ".repeat(50);
    assert_eq!(
        crate::ctx::escaped_len(&mixed),
        serde_json::to_string(&mixed).unwrap().len() - 2
    );
    // The note at its worst (a drain's lists of many pods, all escapes),
    // clipped as the log's end clips it.
    let note = crate::ctx::clip_to(
        format!("{}{}", "\"".repeat(20_000), "\u{1}".repeat(5_000)),
        crate::ctx::NOTE_MAX_BYTES,
    );
    assert!(crate::ctx::escaped_len(&note) <= crate::ctx::NOTE_MAX_BYTES);
    let name = "n".repeat(253);
    let mut log = WriteLog {
        schema: docs::WRITES_SCHEMA.to_string(),
        class: Class::CordonDrain,
        target: format!("k8s:node/{name}"),
        intent: "i".repeat(64),
        task: "apply".to_string(),
        writes: Vec::new(),
        complete: false,
        note: Some(note),
    };
    let entries = 2 + crate::ctx::LOG_MAX_PODS * crate::write::EVICT_CONFLICT_TRIES as usize;
    for seq in 0..entries {
        log.writes.push(docs::WriteEntry {
            seq: seq as u32,
            call: "evict".to_string(),
            object: docs::WriteObject {
                kind: "Pod".to_string(),
                namespace: Some("s".repeat(63)),
                name: name.clone(),
                uid: Some("u".repeat(36)),
            },
            from_resource_version: Some("9".repeat(20)),
            change: Value::Null,
            state: WriteState::BudgetMaybeDebited,
            detail: Some(detail.clone()),
            attempted_at: "2026-12-12T00:00:00.000000000Z".to_string(),
            answered_at: Some("2026-12-12T00:00:00.000000000Z".to_string()),
            retries: u32::MAX,
        });
    }
    // As it is put: compact JSON.
    let bytes = serde_json::to_vec(&log).unwrap();
    assert!(
        bytes.len() <= crate::ctx::LOG_MAX_BYTES,
        "{} bytes",
        bytes.len()
    );
}

#[tokio::test]
async fn a_scale_asks_its_autoscaler_again_before_the_write() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    // An autoscaler added since the plan, which keeps it below 5.
    w.cluster.put(Res::HorizontalPodAutoscaler, json!({
        "metadata": { "name": "web", "namespace": NS },
        "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": 1, "maxReplicas": 4 }
    }));
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "precondition_failed", "{e:#}");
    assert!(format!("{e:#}").contains("hpa_absent_or_within"), "{e:#}");
    assert_eq!(w.cluster.writes.get(), 0, "nothing written");
    let log = w.touched("apply").unwrap();
    assert!(!log.maybe_written());
}

#[tokio::test]
async fn every_autoscaler_of_the_target_is_judged() {
    // Two autoscalers scale it: the first allows 5, the second does not.
    let w = scale_world("5");
    for (name, lo, hi) in [("a-wide", 1, 10), ("b-narrow", 1, 4)] {
        w.cluster.put(Res::HorizontalPodAutoscaler, json!({
            "metadata": { "name": name, "namespace": NS },
            "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": lo, "maxReplicas": hi }
        }));
    }
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    let e = w
        .op(
            "check",
            PLAN_RUN,
            "preconditions",
            json!({ "preconditions": ["object_exists", "hpa_absent_or_within"] }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "precondition_failed", "{e:#}");
    assert!(format!("{e:#}").contains("b-narrow"), "{e:#}");

    // Both allow it: it passes.
    let w = scale_world("4");
    for (name, lo, hi) in [("a-wide", 1, 10), ("b-narrow", 1, 4)] {
        w.cluster.put(Res::HorizontalPodAutoscaler, json!({
            "metadata": { "name": name, "namespace": NS },
            "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": lo, "maxReplicas": hi }
        }));
    }
    w.op("snapshot", PLAN_RUN, "snapshot", json!({}))
        .await
        .unwrap();
    w.op(
        "check",
        PLAN_RUN,
        "preconditions",
        json!({ "preconditions": ["object_exists", "hpa_absent_or_within"] }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_dry_run_admission_changes_is_refused() {
    // A scale whose replicas admission changes.
    let w = scale_world("5");
    *w.cluster.admission.borrow_mut() = Some(Box::new(|o: &mut Value| {
        if o["kind"] == "Deployment" {
            o["spec"]["replicas"] = json!(3);
        }
    }));
    let e = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap_err();
    assert_eq!(code(&e), "dry_run_mismatch", "{e:#}");

    // A rollback whose template admission changes: the rollout would make a
    // new ReplicaSet, not go back to the selected one.
    let w = rollback_world(None);
    *w.cluster.admission.borrow_mut() = Some(Box::new(|o: &mut Value| {
        if o["kind"] == "Deployment" {
            o["spec"]["template"]["metadata"]["labels"]["injected"] = json!("yes");
        }
    }));
    let e = w.plan(json!({ "max_pods": 5 })).await.unwrap_err();
    assert_eq!(code(&e), "dry_run_mismatch", "{e:#}");
}

#[tokio::test]
async fn a_restart_s_ready_count_needs_the_rollout_done() {
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", "Deployment"), ("name", "web")],
    );
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 3));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 1));
    // No controller: the restart is written, and the status (every replica
    // ready) is the old generation's.
    let digest = w.plan(json!({ "max_pods": 10 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let e = w
        .op(
            "verify",
            APPLY_RUN,
            "verify",
            json!({ "checks": ["ready_replicas_eq_desired"], "timeout_secs": 1 }),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "verify_failed", "{e:#}");
}

#[tokio::test]
async fn a_drain_leaves_kube_system_s_pods() {
    let w = drain_world(&[]);
    // CoreDNS (a ReplicaSet's) and a pod no controller owns, both in
    // kube-system: left as a DaemonSet's pods are, whoever owns them. The
    // chart's policy denies the drain account any eviction there.
    w.cluster
        .deny_evictions_in
        .borrow_mut()
        .insert("kube-system".to_string());
    for (name, owner) in [("coredns", Some("ReplicaSet")), ("bare-sys", None)] {
        let mut p = pod(name, "n1", owner, json!([{ "name": "t", "emptyDir": {} }]));
        p["metadata"]["namespace"] = json!("kube-system");
        w.cluster.put(Res::Pod, p);
    }
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    let plan: Plan = w.doc(PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(
        plan.blast_radius.computed["skipped"]["excluded_namespace"],
        json!(["kube-system/bare-sys", "kube-system/coredns"])
    );
    assert_eq!(plan.blast_radius.computed["pods_to_evict"], 2);
    let out = w.apply(&digest, None).await.unwrap();
    assert_eq!(out["evicted"], 2);
    assert_eq!(
        out["skipped"]["excluded_namespace"],
        json!(["kube-system/bare-sys", "kube-system/coredns"])
    );
    assert_eq!(out["unplanned_pods"], json!([]));
    let left = node_pods(&w, "n1");
    assert!(
        left.contains("coredns") && left.contains("bare-sys"),
        "{left:?}"
    );
    // Not counted by no_evictable_pods: the drain verifies.
    w.verify(5).await.unwrap();
    // Each eviction's entry carries the resourceVersion it was held to.
    let log = w.touched("apply").unwrap();
    assert!(
        log.writes
            .iter()
            .filter(|e| e.call == "evict")
            .all(|e| e.from_resource_version.is_some()),
        "{:?}",
        log.writes
    );
}

#[tokio::test]
async fn an_eviction_admission_denies_is_said_so() {
    // A namespace the chart's policy excludes, beyond kube-system, which
    // the step is not told: the plan's dry run is denied, and says by what.
    let w = drain_world(&[]);
    w.cluster
        .deny_evictions_in
        .borrow_mut()
        .insert(NS.to_string());
    let e = w.plan(json!({ "max_pods": 5 })).await.unwrap_err();
    assert_eq!(code(&e), "admission_denied", "{e:#}");
    assert!(
        format!("{e:#}").contains("ValidatingAdmissionPolicy"),
        "{e:#}"
    );
    assert!(!format!("{e:#}").contains("lacks the RBAC"), "{e:#}");

    // A 403 that is RBAC's stays `forbidden`.
    let rbac = crate::cluster::KubeError::api(
        403,
        "Forbidden",
        "pods \"web-a\" is forbidden: User \"system:serviceaccount:ns:x\" cannot create resource \"pods/eviction\"",
    );
    assert!(!rbac.is_admission_denied());
    // Only the server's two prefixes count: a webhook's, and a policy's;
    // a looser phrase does not.
    let webhook = crate::cluster::KubeError::api(
        403,
        "Forbidden",
        "admission webhook \"validate.example.com\" denied the request: no",
    );
    assert!(webhook.is_admission_denied());
    let loose = crate::cluster::KubeError::api(403, "Forbidden", "access denied by policy");
    assert!(!loose.is_admission_denied());
    let not_403 = crate::cluster::KubeError::api(
        422,
        "Invalid",
        "ValidatingAdmissionPolicy 'p' with binding 'b' denied request: x",
    );
    assert!(!not_403.is_admission_denied());
}

#[tokio::test]
async fn a_cordon_the_node_does_not_keep_stops_the_drain() {
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    // Admission takes the cordon back in the same write.
    *w.cluster.admission.borrow_mut() = Some(Box::new(|o: &mut Value| {
        if o["kind"] == "Node" {
            o["spec"]["unschedulable"] = json!(false);
        }
    }));
    let before = w.cluster.evict_attempts.get();
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "cordon_not_held", "{e:#}");
    assert_eq!(w.cluster.evict_attempts.get(), before, "nothing evicted");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(log.writes.iter().all(|e| e.call != "evict"));
}

#[tokio::test]
async fn a_restart_s_dry_run_must_hold_its_restarted_at() {
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", "Deployment"), ("name", "web")],
    );
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 3));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 1));
    *w.cluster.admission.borrow_mut() = Some(Box::new(|o: &mut Value| {
        if o["kind"] == "Deployment" {
            o["spec"]["template"]["metadata"]["annotations"][RESTART_ANNOTATION] =
                json!("2000-01-01T00:00:00Z");
        }
    }));
    let e = w.plan(json!({ "max_pods": 10 })).await.unwrap_err();
    assert_eq!(code(&e), "dry_run_mismatch", "{e:#}");
}

#[tokio::test]
async fn a_refused_rollback_quarantines_a_run_with_no_plan_loaded() {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(8)
    });
    assert_eq!(code(&w.rollback().await.unwrap_err()), "rollback_refused");
    // The plan, the drift check and the apply log are all gone: the
    // refusal alone says it.
    for (task, name) in [
        ("plan", docs::PLAN),
        ("drift_check", docs::DRIFT),
        ("apply", docs::TOUCHED),
    ] {
        w.store
            .borrow_mut()
            .remove(&(APPLY_RUN.to_string(), task.to_string(), name.to_string()));
    }
    let out = w.record(&digest, None).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("plan_not_loaded"), Some(true))
    );
}

#[tokio::test]
async fn an_eviction_with_no_answer_ends_the_log_partial() {
    // A 503 on web-a's eviction: whether it was evicted is not known. The
    // log is ended all the same, saying how far the drain got.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    *w.cluster.fail_next_evict.borrow_mut() =
        Some(KubeError::api(503, "ServiceUnavailable", "etcd"));
    let e = w.apply(&digest, None).await.unwrap_err();
    assert_eq!(code(&e), "write_uncertain", "{e:#}");
    let log = w.touched("apply").unwrap();
    assert!(!log.complete);
    assert!(log.uncertain(), "{:?}", log.writes);
    let note = log.note.as_deref().unwrap();
    assert!(
        note.starts_with("evicted 0 of 2;") && note.contains("web-a: uncertain"),
        "{note}"
    );
}

// ── Recovery (A4.3b): `op: recover` after an apply run that ended without
// saying what it did ─────────────────────────────────────────────────────

const RECOVER_RUN: &str = "recoverrun";

impl World {
    /// What the compiled recovery task is told.
    fn recover_extra(&self, digest: &str, rollback: bool) -> Value {
        let mut extra = self.plan_ref(digest);
        extra["apply_run"] = json!(APPLY_RUN);
        extra["checks"] = json!(self.class.checks());
        extra["timeout_secs"] = json!(1);
        if rollback {
            extra["rollback"] = json!("restore_snapshot");
        }
        extra
    }

    /// The recovery run: load-plan, then recover.
    async fn recover(&self, digest: &str, rollback: bool) -> Result<Value> {
        self.op("load-plan", RECOVER_RUN, "plan", self.plan_ref(digest))
            .await?;
        self.op(
            "recover",
            RECOVER_RUN,
            "recover",
            self.recover_extra(digest, rollback),
        )
        .await
    }

    fn recovered(&self) -> docs::RecoverDoc {
        self.doc(RECOVER_RUN, "recover", docs::VERDICT)
            .expect("recover/verdict.json")
    }

    /// The apply run's `task/touched.json`, as `writes` (with the log's
    /// other fields as a real one has them).
    fn put_log(&self, task: &str, writes: Vec<Value>, complete: bool) {
        let log = json!({
            "schema": docs::WRITES_SCHEMA,
            "class": self.class.as_str(),
            "target": self.target,
            "intent": "intent-1",
            "task": task,
            "writes": writes,
            "complete": complete,
        });
        self.put_raw(APPLY_RUN, task, docs::TOUCHED, log.to_string().as_bytes());
    }

    /// The apply log's entries, each set to `state`.
    fn entries_as(&self, state: &str) -> Vec<Value> {
        let log: Value = self.doc(APPLY_RUN, "apply", docs::TOUCHED).unwrap();
        log["writes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                let mut e = e.clone();
                e["state"] = json!(state);
                e
            })
            .collect()
    }
}

/// A scale planned (4 to 5), its apply run's plan loaded: the target still
/// at the plan's before.
async fn scale_planned() -> (World, String) {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    (w, digest)
}

/// A scale applied (4 to 5): the target at the plan's after.
async fn scale_applied() -> (World, String) {
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    (w, digest)
}

#[tokio::test]
async fn a_log_that_says_nothing_was_written_and_the_target_at_before_is_nothing_to_undo() {
    // An empty log (the task ended before its first write), and one whose
    // only entry was refused in a way that wrote nothing.
    for state in [None, Some("not_written")] {
        let (w, digest) = scale_planned().await;
        let writes = match state {
            None => Vec::new(),
            Some(s) => {
                let (a, _) = scale_applied().await;
                let entries = a.entries_as(s);
                w.cluster.writes.set(0);
                entries
            }
        };
        w.put_log("apply", writes, false);
        let before = w.cluster.writes.get();
        let out = w.recover(&digest, true).await.unwrap();
        assert_eq!(out["outcome"], "rolled_back", "{state:?}");
        let doc = w.recovered();
        assert!(doc.nothing_written, "{state:?}");
        assert!(!doc.quarantine);
        assert_eq!(doc.logs["apply"], "nothing");
        assert_eq!(doc.logs["rollback"], "missing");
        assert_eq!(doc.intent, "intent-1");
        assert_eq!(doc.plan_digest, digest);
        assert_eq!(w.cluster.writes.get(), before, "nothing written");
        assert_eq!(w.deployment()["spec"]["replicas"], 4);
        // Its own log, with no write in it.
        let log: WriteLog = w.doc(RECOVER_RUN, "recover", docs::TOUCHED).unwrap();
        assert!(log.writes.is_empty() && log.complete);
    }
}

#[tokio::test]
async fn with_no_log_the_target_is_judged_by_the_cluster() {
    // No log at all: not known, never "nothing written". At before: not
    // changed.
    let (w, digest) = scale_planned().await;
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    let doc = w.recovered();
    assert!(!doc.nothing_written);
    assert_eq!(doc.logs["apply"], "missing");
    assert_eq!(w.cluster.writes.get(), 0);

    // No log, and the write committed: at after, its checks pass.
    let w = scale_world("5");
    let digest = w.plan(json!({ "max_delta_ratio": 0.5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        &crate::cluster::field_manager("intent-1"),
        &["spec", "replicas"],
        json!(5),
        false,
    );
    // Its rollout done, as the controller would have it.
    w.cluster.edit(Res::Deployment, Some(NS), "web", settle);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");
    let doc = w.recovered();
    assert!(doc.checks.iter().all(|c| c.ok), "{:?}", doc.checks);
    assert_eq!(doc.checks[0].name, "postcondition");
}

#[tokio::test]
async fn an_attempted_write_is_judged_by_where_the_target_is() {
    // Attempted, and it did not commit: at before.
    let (w, digest) = scale_planned().await;
    let (a, _) = scale_applied().await;
    w.put_log("apply", a.entries_as("attempted"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    let doc = w.recovered();
    assert!(!doc.nothing_written);
    assert_eq!(doc.logs["apply"], "uncertain");
    assert!(!doc.quarantine, "a scale at before needs no human");

    // Attempted, and it committed: at after, the checks pass.
    let (w, digest) = scale_applied().await;
    w.put_log("apply", w.entries_as("attempted"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
    assert_eq!(w.recovered().logs["apply"], "uncertain");

    // Uncertain (a 5xx answered the write), at after, its checks failing:
    // restored to before with its resourceVersion precondition.
    let (w, digest) = scale_applied().await;
    w.put_log("apply", w.entries_as("uncertain"), false);
    *w.cluster.controller.borrow_mut() = None;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["status"]["readyReplicas"] = json!(4)
    });
    let writes = w.cluster.writes.get();
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(w.deployment()["spec"]["replicas"], 4, "restored");
    assert_eq!(w.cluster.writes.get(), writes + 1);
    let log: WriteLog = w.doc(RECOVER_RUN, "recover", docs::TOUCHED).unwrap();
    assert_eq!(log.writes.len(), 1);
    assert_eq!(log.writes[0].state, WriteState::Completed);
    assert!(log.writes[0].from_resource_version.is_some());
    let doc = w.recovered();
    assert!(!doc.quarantine);
    assert!(doc.checks.iter().any(|c| !c.ok));
}

/// A recovery whose first read of the target fails on a blip reads it
/// again, and goes on; one that cannot read it at all says so in an
/// `uncertain` verdict (quarantined), naming the cause, before it fails.
#[tokio::test]
async fn a_recovery_reads_its_target_again_and_says_why_it_cannot() {
    // Two reads fail, the third answers: recovered as any.
    let (w, digest) = scale_applied().await;
    w.put_log("apply", w.entries_as("attempted"), false);
    w.cluster.fail_gets.set(2);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");

    // Every read fails: uncertain, quarantined, and the verdict says why.
    let (w, digest) = scale_applied().await;
    w.put_log("apply", w.entries_as("attempted"), false);
    w.op("load-plan", RECOVER_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    w.cluster.fail_gets.set(crate::write::RECOVER_READ_TRIES);
    let e = w
        .op(
            "recover",
            RECOVER_RUN,
            "recover",
            w.recover_extra(&digest, true),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "uncertain", "{e:#}");
    let doc = w.recovered();
    assert_eq!(doc.outcome, "uncertain");
    assert!(doc.quarantine);
    assert!(
        doc.reason.contains("could not be read") && doc.reason.contains("503"),
        "{}",
        doc.reason
    );
}

#[tokio::test]
async fn at_after_with_failing_checks_and_no_rollback_is_quarantined() {
    let (w, digest) = scale_applied().await;
    *w.cluster.controller.borrow_mut() = None;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["status"]["readyReplicas"] = json!(4)
    });
    let writes = w.cluster.writes.get();
    let e = w.recover(&digest, false).await.unwrap_err();
    assert_eq!(code(&e), "rollback_failed");
    let doc = w.recovered();
    assert_eq!(doc.outcome, "rollback_failed");
    assert!(doc.quarantine);
    assert_eq!(w.cluster.writes.get(), writes, "nothing written");
    assert_eq!(w.deployment()["spec"]["replicas"], 5);
}

/// A scale's automatic restore asks its HorizontalPodAutoscaler of the
/// count it would restore (the before's, 4): one that excludes it gets no
/// restore, and the target is uncertain and quarantined; one that allows it
/// is restored as any.
#[tokio::test]
async fn a_scale_restore_the_autoscaler_excludes_is_not_made() {
    let failing = || async {
        let (w, digest) = scale_applied().await;
        *w.cluster.controller.borrow_mut() = None;
        w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
            d["status"]["readyReplicas"] = json!(4)
        });
        w.put_log("apply", w.entries_as("uncertain"), false);
        (w, digest)
    };
    let hpa = |w: &World, lo: i64, hi: i64| {
        w.cluster.put(Res::HorizontalPodAutoscaler, json!({
            "metadata": { "name": "web", "namespace": NS },
            "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": lo, "maxReplicas": hi }
        }));
    };
    let (w, digest) = failing().await;
    hpa(&w, 5, 10);
    let writes = w.cluster.writes.get();
    let e = w.recover(&digest, true).await.unwrap_err();
    assert_eq!(code(&e), "uncertain", "{e:#}");
    let doc = w.recovered();
    assert!(doc.quarantine);
    assert!(
        doc.reason.contains("HorizontalPodAutoscaler"),
        "{}",
        doc.reason
    );
    assert_eq!(w.cluster.writes.get(), writes, "nothing written");
    assert_eq!(w.deployment()["spec"]["replicas"], 5);

    let (w, digest) = failing().await;
    hpa(&w, 2, 6);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(w.deployment()["spec"]["replicas"], 4, "restored");
}

#[tokio::test]
async fn a_restore_another_writer_has_taken_over_is_refused_and_quarantined() {
    // At after, the checks failing, and the field someone else's now (a
    // `kubectl scale` to the same count): not overwritten.
    let (w, digest) = scale_applied().await;
    *w.cluster.controller.borrow_mut() = None;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["status"]["readyReplicas"] = json!(4)
    });
    w.cluster.write_as(
        Res::Deployment,
        Some(NS),
        "web",
        "kubectl",
        &["spec", "replicas"],
        json!(5),
        false,
    );
    let writes = w.cluster.writes.get();
    let e = w.recover(&digest, true).await.unwrap_err();
    assert_eq!(code(&e), "rollback_failed");
    let doc = w.recovered();
    assert!(doc.quarantine);
    assert!(doc.reason.contains("not_ours"), "{}", doc.reason);
    assert_eq!(w.cluster.writes.get(), writes);
}

#[tokio::test]
async fn a_target_at_neither_gone_or_replaced_is_uncertain() {
    // Scaled by another to 7 since: neither the plan's before nor after.
    let (w, digest) = scale_applied().await;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["spec"]["replicas"] = json!(7)
    });
    let writes = w.cluster.writes.get();
    let e = w.recover(&digest, true).await.unwrap_err();
    assert_eq!(code(&e), "uncertain");
    let doc = w.recovered();
    assert!(doc.quarantine);
    assert!(doc.reason.contains("neither"), "{}", doc.reason);
    assert_eq!(w.cluster.writes.get(), writes, "never overwritten");
    assert_eq!(w.deployment()["spec"]["replicas"], 7);

    // Replaced: another uid under the name.
    let (w, digest) = scale_applied().await;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["metadata"]["uid"] = json!("another")
    });
    let e = w.recover(&digest, true).await.unwrap_err();
    assert_eq!(code(&e), "uncertain");
    assert!(w.recovered().reason.contains("replaced"));

    // Gone.
    let (w, digest) = scale_applied().await;
    w.cluster
        .objects
        .borrow_mut()
        .retain(|(r, _, _), _| *r != Res::Deployment);
    let e = w.recover(&digest, true).await.unwrap_err();
    assert_eq!(code(&e), "uncertain");
    assert!(w.recovered().reason.contains("gone"));
}

#[tokio::test]
async fn a_log_that_does_not_read_is_not_known() {
    // Not read (a 5xx), and not a log: judged by the cluster, never taken
    // as "nothing written".
    for broken in [true, false] {
        let (w, digest) = scale_planned().await;
        w.op("load-plan", RECOVER_RUN, "plan", w.plan_ref(&digest))
            .await
            .unwrap();
        w.put_log("apply", Vec::new(), false);
        let arts = w.arts(RECOVER_RUN, "recover");
        if broken {
            arts.fail_gets
                .borrow_mut()
                .insert(("apply".to_string(), docs::TOUCHED.to_string()));
        } else {
            w.put_raw(APPLY_RUN, "apply", docs::TOUCHED, b"not a log");
        }
        let with = w.with("recover", w.recover_extra(&digest, true));
        let out = w.run_with(&with, &arts).await.unwrap();
        assert_eq!(out["outcome"], "rolled_back");
        let doc = w.recovered();
        assert_eq!(doc.logs["apply"], "unreadable");
        assert!(!doc.nothing_written);
    }
}

#[tokio::test]
async fn a_rollback_log_that_wrote_is_not_nothing_written() {
    // Apply wrote nothing, and a rollback log says it wrote: at before, it
    // is rolled back by the cluster's word, not the log's silence.
    let (w, digest) = scale_planned().await;
    w.put_log("apply", Vec::new(), true);
    let (a, _) = scale_applied().await;
    w.put_log("rollback", a.entries_as("completed"), true);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    let doc = w.recovered();
    assert!(!doc.nothing_written);
    assert_eq!(doc.logs["rollback"], "written");
}

#[tokio::test]
async fn recovery_holds_its_plan_to_the_intent_s_digest() {
    let (w, digest) = scale_planned().await;
    w.op("load-plan", RECOVER_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    let other = "0".repeat(64);
    let e = w
        .op(
            "recover",
            RECOVER_RUN,
            "recover",
            w.recover_extra(&other, true),
        )
        .await
        .unwrap_err();
    assert_eq!(code(&e), "plan_digest_mismatch");
    assert!(w
        .doc::<Value>(RECOVER_RUN, "recover", docs::VERDICT)
        .is_none());
    assert_eq!(w.cluster.writes.get(), 0);
    // And the with it needs.
    for missing in ["apply_run", "checks", "timeout_secs", "plan"] {
        let mut extra = w.recover_extra(&digest, true);
        extra.as_object_mut().unwrap().remove(missing);
        let mut raw = json!({
            "op": "recover", "class": "k8s.scale", "target": w.target, "intent": "intent-1",
            "inputs": w.inputs,
        });
        for (k, v) in extra.as_object().unwrap() {
            raw[k] = v.clone();
        }
        let e = With::parse(&raw.to_string()).unwrap_err();
        assert!(format!("{e:#}").contains(missing), "{missing}: {e:#}");
    }
}

#[tokio::test]
async fn each_class_is_recovered() {
    // A restart, applied and done: succeeded.
    let w = restart("Deployment", Res::Deployment).await;
    let digest = sha256_hex(&w.raw(PLAN_RUN, "plan", "plan.json").unwrap());
    w.put_log("apply", w.entries_as("attempted"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");

    // A rollback, at after with its checks failing: restored to the
    // template before it.
    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.put_log("apply", w.entries_as("uncertain"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back", "on_target_revision fails");
    assert_eq!(
        w.deployment()["spec"]["template"]["spec"]["containers"][0]["image"],
        "web:v2"
    );

    // A drain cut off with its log lost: the node uncordoned since (by its
    // rollback), at before, and which pods went is not known: quarantined.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.op("load-plan", APPLY_RUN, "plan", w.plan_ref(&digest))
        .await
        .unwrap();
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(out["quarantine"], true);
    assert!(w.recovered().quarantine);

    // A drain whose log says what it evicted: at before, said, and
    // quarantined all the same (an uncordon brings no evicted pod back).
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.op(
        "rollback",
        APPLY_RUN,
        "rollback",
        json!({ "rollback": "restore_snapshot" }),
    )
    .await
    .unwrap();
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(out["quarantine"], true);
    let doc = w.recovered();
    assert!(doc.quarantine);
    assert!(
        doc.reason.contains("2 pod(s) were evicted"),
        "{}",
        doc.reason
    );

    // A drain at after with its checks failing (a pod evictable on the node
    // again), restored: the node is uncordoned, and as it evicted pods (its
    // log says two), quarantined.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster
        .put(Res::Pod, pod("web-z", "n1", Some("ReplicaSet"), json!([])));
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(out["quarantine"], true, "{:?}", w.recovered().reason);
    let doc = w.recovered();
    assert!(doc.reason.contains("before-snapshot"), "{}", doc.reason);
    assert!(
        doc.reason.contains("2 pod(s) were evicted"),
        "{}",
        doc.reason
    );

    // The same restore with its evictions not known (the log uncertain):
    // quarantined.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.put_log("apply", w.entries_as("uncertain"), false);
    w.cluster
        .put(Res::Pod, pod("web-z", "n1", Some("ReplicaSet"), json!([])));
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "rolled_back");
    assert_eq!(out["quarantine"], true);
    assert!(
        w.recovered().reason.contains("is not known"),
        "{}",
        w.recovered().reason
    );

    // A drain at after (cordoned, its pods gone): its checks pass, and as
    // its log says it evicted pods (which the checks do not prove were
    // only the plan's), quarantined all the same.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");
    assert_eq!(out["quarantine"], true);
    assert!(
        w.recovered().reason.contains("2 pod(s) were evicted"),
        "{}",
        w.recovered().reason
    );

    // Its evictions not known (the log uncertain): quarantined too.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.put_log("apply", w.entries_as("uncertain"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(out["outcome"], "succeeded");
    assert_eq!(out["quarantine"], true);

    // A scale at after, its checks passing: no quarantine.
    let (w, digest) = scale_applied().await;
    w.put_log("apply", w.entries_as("attempted"), false);
    let out = w.recover(&digest, true).await.unwrap();
    assert_eq!(
        (out["outcome"].as_str(), out["quarantine"].as_bool()),
        (Some("succeeded"), Some(false))
    );
}

// ── Rollback intents: `op: plan-rollback` ───────────────────────────────────

const ROLLBACK_PLAN_RUN: &str = "rbplanrun";
const ROLLBACK_APPLY_RUN: &str = "rbapplyrun";

impl World {
    /// A rollback intent's plan run: snapshot, preconditions, plan-rollback
    /// of the plan run `PLAN_RUN`'s plan (of `digest`).
    async fn plan_rollback(&self, digest: &str) -> Result<String> {
        let w_as = |op: &str, extra: Value| {
            let mut w = self.with(op, extra);
            w.intent = "intent-2".to_string();
            w
        };
        let run = |w: With, task: &'static str| async move {
            self.run_with(&w, &self.arts(ROLLBACK_PLAN_RUN, task)).await
        };
        run(w_as("snapshot", json!({})), "snapshot").await?;
        run(
            w_as("check", json!({ "preconditions": ["object_exists"] })),
            "preconditions",
        )
        .await?;
        let mut extra = self.blast(json!({}));
        extra["rolls_back"] = json!({ "run": PLAN_RUN, "digest": digest });
        let out = run(w_as("plan-rollback", extra), "plan").await?;
        Ok(out["plan_digest"].as_str().unwrap().to_string())
    }

    /// The rollback intent's apply run: load-plan, drift-check, apply.
    async fn apply_rollback(&self, digest: &str) -> Result<Value> {
        let w_as = |op: &str, extra: Value| {
            let mut w = self.with(op, extra);
            w.intent = "intent-2".to_string();
            w
        };
        let plan = json!({ "plan": { "run": ROLLBACK_PLAN_RUN, "digest": digest } });
        self.run_with(
            &w_as("load-plan", plan.clone()),
            &self.arts(ROLLBACK_APPLY_RUN, "plan"),
        )
        .await?;
        self.run_with(
            &w_as("drift-check", json!({})),
            &self.arts(ROLLBACK_APPLY_RUN, "drift_check"),
        )
        .await?;
        self.run_with(
            &w_as("apply", plan),
            &self.arts(ROLLBACK_APPLY_RUN, "apply"),
        )
        .await
    }
}

#[tokio::test]
async fn a_rollback_intent_plans_the_target_back_to_the_plan_s_before() {
    let (w, digest) = scale_applied().await;
    let rb = w.plan_rollback(&digest).await.unwrap();
    let plan: Plan = w.doc(ROLLBACK_PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.change["replicas"], 4);
    assert_eq!(plan.before.fields["replicas"], 5, "planned against now");
    assert_eq!(plan.intent, "intent-2");
    assert_eq!(
        plan.rolls_back,
        Some(json!({ "intent": "intent-1", "run": PLAN_RUN, "digest": digest }))
    );
    assert_eq!(plan.blast_radius.computed["delta"], -1);
    assert_eq!(
        w.deployment()["spec"]["replicas"],
        5,
        "a plan writes nothing"
    );
    // Applied as any plan.
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);

    // A restart's is refused: its annotation put back would restart the
    // pods again (`a_rollback_is_refused_what_it_cannot_undo`'s step half).
    let w = restart("Deployment", Res::Deployment).await;
    let digest = sha256_hex(&w.raw(PLAN_RUN, "plan", "plan.json").unwrap());
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "not_rollbackable");

    // A rollback's: back to the ReplicaSet of the template it left.
    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let rb = w.plan_rollback(&digest).await.unwrap();
    let plan: Plan = w.doc(ROLLBACK_PLAN_RUN, "plan", docs::PLAN).unwrap();
    assert_eq!(plan.change["replica_set"]["uid"], "rs-2");
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(
        w.deployment()["spec"]["template"]["spec"]["containers"][0]["image"],
        "web:v2"
    );
}

/// An operation this step does not know (what a step from an earlier
/// release makes of `recover` or `plan-rollback`, which it never had) is
/// refused as the step starts, before anything is read or written: the
/// task fails, and its run with it (closed).
#[test]
fn an_operation_the_step_does_not_know_is_refused_at_its_start() {
    let w = scale_world("5");
    let raw = |op: &str| {
        json!({
            "op": op, "class": "k8s.scale", "target": w.target, "intent": "i",
            "inputs": w.inputs,
        })
        .to_string()
    };
    let e = With::parse(&raw("recover-twice")).unwrap_err();
    assert!(format!("{e:#}").contains("unknown variant"), "{e:#}");
    assert!(With::parse(&raw("snapshot")).is_ok());
}

/// A scale's rollback is held to its HorizontalPodAutoscaler as any scale
/// is, by the count it restores (the plan rolled back's before, 4; the
/// scale it undoes set 5): with none, and with the count within one, it is
/// planned and applied; outside one, refused at plan time
/// (`rollback_outside_hpa`); and apply asks again, of that count.
#[tokio::test]
async fn a_scale_s_rollback_is_held_to_its_autoscaler() {
    let hpa = |w: &World, lo: i64, hi: i64| {
        w.cluster.put(Res::HorizontalPodAutoscaler, json!({
            "metadata": { "name": "web", "namespace": NS },
            "spec": { "scaleTargetRef": { "kind": "Deployment", "name": "web" }, "minReplicas": lo, "maxReplicas": hi }
        }));
    };
    // No autoscaler.
    let (w, digest) = scale_applied().await;
    let rb = w.plan_rollback(&digest).await.unwrap();
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);

    // One that keeps it within 2..6: 4 is in it.
    let (w, digest) = scale_applied().await;
    hpa(&w, 2, 6);
    let rb = w.plan_rollback(&digest).await.unwrap();
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);

    // One that keeps it within 5..10: 4 is not, refused before any plan.
    let (w, digest) = scale_applied().await;
    hpa(&w, 5, 10);
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "rollback_outside_hpa", "{e:#}");
    assert!(w.raw(ROLLBACK_PLAN_RUN, "plan", "plan.json").is_none());

    // Apply asks again, of the count it restores: an autoscaler of 5..10
    // added since the plan refuses it, nothing written; one of 1..4 (which
    // the scale undone, to 5, would be outside) does not.
    let (w, digest) = scale_applied().await;
    let rb = w.plan_rollback(&digest).await.unwrap();
    hpa(&w, 5, 10);
    let writes = w.cluster.writes.get();
    let e = w.apply_rollback(&rb).await.unwrap_err();
    assert_eq!(code(&e), "precondition_failed", "{e:#}");
    assert!(format!("{e:#}").contains("hpa_absent_or_within"), "{e:#}");
    assert_eq!(w.cluster.writes.get(), writes, "nothing written");
    let (w, digest) = scale_applied().await;
    let rb = w.plan_rollback(&digest).await.unwrap();
    hpa(&w, 1, 4);
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);
}

/// A scale's rollback intent is judged by the count it restores (the plan's
/// `change.replicas`, 4), never the count of the scale it undoes (its
/// inputs', 5): verify after its apply passes there, and a recovery of it
/// finds the target at its after and its checks passing.
#[tokio::test]
async fn a_scale_s_rollback_is_judged_by_the_count_it_restores() {
    let (w, digest) = scale_applied().await;
    let rb = w.plan_rollback(&digest).await.unwrap();
    w.apply_rollback(&rb).await.unwrap();
    assert_eq!(w.deployment()["spec"]["replicas"], 4);
    let w_as = |op: &str, extra: Value| {
        let mut with = w.with(op, extra);
        with.intent = "intent-2".to_string();
        with
    };
    let out = w
        .run_with(
            &w_as(
                "verify",
                json!({ "checks": w.class.checks(), "timeout_secs": 1 }),
            ),
            &w.arts(ROLLBACK_APPLY_RUN, "verify"),
        )
        .await
        .unwrap();
    let verdict: docs::Verdict = w.doc(ROLLBACK_APPLY_RUN, "verify", docs::VERDICT).unwrap();
    assert_eq!(verdict.verdict, "pass", "{out} {:?}", verdict.checks);

    // Its recovery: the target at the rollback plan's after, judged so.
    let plan = json!({ "plan": { "run": ROLLBACK_PLAN_RUN, "digest": rb } });
    w.run_with(
        &w_as("load-plan", plan.clone()),
        &w.arts(RECOVER_RUN, "plan"),
    )
    .await
    .unwrap();
    let mut extra = plan;
    extra["apply_run"] = json!(ROLLBACK_APPLY_RUN);
    extra["checks"] = json!(w.class.checks());
    extra["timeout_secs"] = json!(1);
    extra["rollback"] = json!("restore_snapshot");
    let out = w
        .run_with(&w_as("recover", extra), &w.arts(RECOVER_RUN, "recover"))
        .await
        .unwrap();
    assert_eq!(out["outcome"], "succeeded", "{:?}", w.recovered().reason);
    assert_eq!(
        w.deployment()["spec"]["replicas"],
        4,
        "left at the restored count"
    );
}

#[tokio::test]
async fn a_rollback_plan_is_refused_what_it_cannot_undo() {
    // Already as before.
    let (w, digest) = scale_planned().await;
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "no_change");

    // Another digest than the plan's.
    let (w, _) = scale_applied().await;
    let e = w.plan_rollback(&"0".repeat(64)).await.unwrap_err();
    assert_eq!(code(&e), "plan_digest_mismatch");

    // The plan gone.
    let (w, digest) = scale_applied().await;
    w.store.borrow_mut().remove(&(
        PLAN_RUN.to_string(),
        "plan".to_string(),
        "plan.json".to_string(),
    ));
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "missing_artifact");

    // The object replaced since.
    let (w, digest) = scale_applied().await;
    w.cluster.edit(Res::Deployment, Some(NS), "web", |d| {
        d["metadata"]["uid"] = json!("another")
    });
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "object_replaced");

    // A rollback whose template's ReplicaSet is pruned.
    let w = rollback_world(None);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    w.cluster
        .objects
        .borrow_mut()
        .retain(|(r, _, n), _| !(*r == Res::ReplicaSet && n == "web-2"));
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "revision_gone");

    // A drain is not rolled back.
    let w = drain_world(&[]);
    let digest = w.plan(json!({ "max_pods": 5 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "not_rollbackable");
    assert_eq!(
        w.cluster.obj(Res::Node, None, "n1")["spec"]["unschedulable"],
        true
    );

    // Nor a restart: its annotation put back would restart the pods again.
    let w = World::new(
        Class::Restart,
        &[("namespace", NS), ("kind", "Deployment"), ("name", "web")],
    );
    w.cluster
        .put(Res::Deployment, workload("Deployment", "web", 3));
    w.cluster.put(Res::PodDisruptionBudget, budget("web", 1));
    let digest = w.plan(json!({ "max_pods": 10 })).await.unwrap();
    w.apply(&digest, None).await.unwrap();
    let applied = w.cluster.obj(Res::Deployment, Some(NS), "web");
    let e = w.plan_rollback(&digest).await.unwrap_err();
    assert_eq!(code(&e), "not_rollbackable");
    assert_eq!(w.cluster.obj(Res::Deployment, Some(NS), "web"), applied);
}
