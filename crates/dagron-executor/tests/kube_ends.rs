//! How a task's pod ended, named, on a real cluster (R3): a task container
//! the OOM killer ended is `host-oom`, saying the task's memory limit; and a
//! pod the taint manager deletes for a `NoExecute` taint it does not tolerate
//! is `preemption`, ended at once, not waited out. The node lost with its
//! pods is tests/kube_node_lost.rs, which tests/k3s.sh runs last: a cluster
//! whose one node is deleted is not one to run more tests on.
//!
//! Skips, saying so, unless `DAGRON_KUBE_LIVE` names a namespace the
//! kubeconfig reaches. The task image is alpine:3.20. The two tests take the
//! node in turn: the taint one puts a `NoExecute` taint of its own on it,
//! which evicts every pod there that does not tolerate it, not only the
//! test's, so it also skips unless `DAGRON_KUBE_LIVE_NODE_TAINT=1` says the
//! node may be tainted. It takes the taint off again however the attempt
//! ends; a test process killed outright leaves it, as it leaves its pod.
#![cfg(feature = "kubernetes")]

use std::time::{Duration, Instant};

use dagron_core::dag::ResourceRequirements;
use dagron_core::fault::FaultClass;
use dagron_executor::executor::{ExecContext, Executor, TaskIdentity, LABEL_TASK_ID};
use dagron_executor::kube_executor::KubeExecutor;
use k8s_openapi::api::core::v1::{Node, Pod};
use kube::api::{Api, ListParams, Patch, PatchParams};

const TASK_IMAGE: &str = "alpine:3.20";

/// One test at a time: they share the node.
static NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Cluster {
    namespace: String,
    client: kube::Client,
}

async fn cluster() -> Option<Cluster> {
    let Ok(namespace) = std::env::var("DAGRON_KUBE_LIVE") else {
        eprintln!("DAGRON_KUBE_LIVE names no namespace - skipping");
        return None;
    };
    dagron_executor::install_crypto_provider();
    let client = kube::Client::try_default()
        .await
        .expect("DAGRON_KUBE_LIVE is set, so a kubeconfig that reaches a cluster");
    Some(Cluster { namespace, client })
}

async fn executor(c: &Cluster) -> KubeExecutor {
    KubeExecutor::connect(TASK_IMAGE, &c.namespace)
        .await
        .expect("the executor reaches the namespace")
}

fn task(command: &str, timeout_secs: u64) -> ExecContext {
    let mut ctx = ExecContext::new(
        vec!["sh".into(), "-c".into(), command.into()],
        Some(timeout_secs),
        Some(TASK_IMAGE.into()),
    );
    ctx.identity = Some(TaskIdentity {
        task_id: uuid::Uuid::new_v4().to_string(),
        run_id: uuid::Uuid::new_v4().to_string(),
        attempt: 1,
        fence: 1,
        installation: None,
    });
    ctx
}

fn task_id(ctx: &ExecContext) -> String {
    ctx.identity.as_ref().unwrap().task_id.clone()
}

/// The task's pod once it runs, and the node it runs on.
async fn running(c: &Cluster, task_id: &str) -> (String, String) {
    let pods: Api<Pod> = Api::namespaced(c.client.clone(), &c.namespace);
    let selector = format!("{LABEL_TASK_ID}={task_id}");
    for _ in 0..180 {
        let list = pods
            .list(&ListParams::default().labels(&selector))
            .await
            .unwrap();
        for pod in list.items {
            let phase = pod.status.as_ref().and_then(|s| s.phase.clone());
            if phase.as_deref() == Some("Running") {
                let node = pod.spec.as_ref().and_then(|s| s.node_name.clone()).unwrap();
                return (pod.metadata.name.unwrap(), node);
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("the task's pod never ran");
}

#[tokio::test]
async fn a_task_container_the_oom_killer_ended_is_host_oom_with_its_limit() {
    let Some(c) = cluster().await else { return };
    let _node = NODE.lock().await;
    let exec = executor(&c).await;
    // `tail` keeps the line it is reading, and /dev/zero has no end of line:
    // it grows until the limit stops it. `exec`: it is the container's own
    // process the OOM killer ends, not a child the shell outlives.
    let mut ctx = task("echo growing; exec tail /dev/zero", 120);
    ctx.resources = Some(ResourceRequirements {
        limits: [("memory".to_string(), "32Mi".to_string())].into(),
        ..ResourceRequirements::default()
    });
    let out = exec
        .execute(&ctx)
        .await
        .expect("an OOM-killed task is a result");
    assert!(!out.success, "{}", out.output);
    let fault = out.fault.expect("the cluster named the end");
    assert_eq!(fault.class, FaultClass::HostOom, "{}", out.output);
    assert!(
        out.output.contains("the task's container was OOMKilled")
            && out.output.contains("its memory limit is 32Mi"),
        "{}",
        out.output
    );
}

/// The taint this test puts on the node, and takes off.
const TAINT_KEY: &str = "dagron-test/ends";

async fn set_taint(c: &Cluster, node: &str, on: bool) {
    let nodes: Api<Node> = Api::all(c.client.clone());
    let current = nodes.get(node).await.unwrap();
    let version = current.metadata.resource_version.clone();
    let mut taints: Vec<serde_json::Value> = current
        .spec
        .and_then(|s| s.taints)
        .unwrap_or_default()
        .into_iter()
        .filter(|t| t.key != TAINT_KEY)
        .map(|t| serde_json::to_value(t).unwrap())
        .collect();
    if on {
        taints.push(serde_json::json!({"key": TAINT_KEY, "value": "yes", "effect": "NoExecute"}));
    }
    nodes
        .patch(
            node,
            &PatchParams::default(),
            // The patch replaces the list, so only over the node as it was
            // read: a taint the cluster added since fails it, not lost.
            &Patch::Merge(serde_json::json!({
                "metadata": {"resourceVersion": version},
                "spec": {"taints": taints},
            })),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_pod_the_taint_manager_deletes_is_preemption_at_once() {
    let Some(c) = cluster().await else { return };
    if std::env::var("DAGRON_KUBE_LIVE_NODE_TAINT").as_deref() != Ok("1") {
        eprintln!("DAGRON_KUBE_LIVE_NODE_TAINT is not 1: the node may not be tainted - skipping");
        return;
    }
    let _node = NODE.lock().await;
    let exec = std::sync::Arc::new(executor(&c).await);
    // Ends by itself in 10 minutes: what ends it sooner is the cluster.
    let ctx = task("echo up; sleep 600", 900);
    let id = task_id(&ctx);
    let mut run = {
        let exec = exec.clone();
        tokio::spawn(async move { exec.execute(&ctx).await })
    };
    let (_pod, node) = running(&c, &id).await;
    let tainted = Instant::now();
    set_taint(&c, &node, true).await;
    let out = tokio::time::timeout(Duration::from_secs(120), &mut run).await;
    let took = tainted.elapsed();
    // Off again before anything is asserted: the node is the other tests' too.
    set_taint(&c, &node, false).await;
    if out.is_err() {
        run.abort();
    }
    let out = out
        .expect("the attempt ended on the cluster's word, not its own timeout")
        .unwrap()
        .expect("a pod the cluster stopped is a result");
    assert!(!out.success, "{}", out.output);
    let fault = out.fault.expect("the cluster named the end");
    assert_eq!(fault.class, FaultClass::Preemption, "{}", out.output);
    assert!(
        out.output
            .contains("the task's pod was stopped by the cluster (DeletionByTaintManager"),
        "{}",
        out.output
    );
    // At once: the taint manager deletes the pod as the taint lands, and the
    // executor sees it go, rather than waiting out anything of its own.
    assert!(
        took < Duration::from_secs(30),
        "ended {took:?} after the taint"
    );
    eprintln!("ended {:.1} s after the taint", took.as_secs_f64());
}
