//! A task's pod lost with its node, on a real cluster (R3): the Node object
//! is deleted while the task runs, as a cloud deletes a node it has lost.
//! The pod garbage collector then deletes the pod it left, marking it
//! `DisruptionTarget` `DeletionByPodGC`, and the attempt ends as `node-fail`,
//! which is retried, on the cluster's word rather than its own timeout.
//!
//! **It deletes the cluster's node.** A kubelet does not register its node
//! again until it restarts, so tests/k3s.sh runs this test last, alone, and
//! nothing on that cluster after it. Skips, saying so, unless
//! `DAGRON_KUBE_LIVE` names a namespace and `DAGRON_KUBE_LIVE_NODE_LOSS=1`
//! says the node may go.
#![cfg(feature = "kubernetes")]

use std::time::{Duration, Instant};

use dagron_core::fault::FaultClass;
use dagron_executor::executor::{ExecContext, Executor, TaskIdentity, LABEL_TASK_ID};
use dagron_executor::kube_executor::KubeExecutor;
use k8s_openapi::api::core::v1::{Node, Pod};
use kube::api::{Api, DeleteParams, ListParams};

const TASK_IMAGE: &str = "alpine:3.20";

#[tokio::test]
async fn a_pod_lost_with_its_node_is_node_fail() {
    let Ok(namespace) = std::env::var("DAGRON_KUBE_LIVE") else {
        eprintln!("DAGRON_KUBE_LIVE names no namespace - skipping");
        return;
    };
    if std::env::var("DAGRON_KUBE_LIVE_NODE_LOSS").as_deref() != Ok("1") {
        eprintln!("DAGRON_KUBE_LIVE_NODE_LOSS is not 1: the node may not be deleted - skipping");
        return;
    }
    dagron_executor::install_crypto_provider();
    let client = kube::Client::try_default()
        .await
        .expect("DAGRON_KUBE_LIVE is set, so a kubeconfig that reaches a cluster");
    let exec = std::sync::Arc::new(
        KubeExecutor::connect(TASK_IMAGE, &namespace)
            .await
            .expect("the executor reaches the namespace"),
    );
    // Ends by itself in 10 minutes: what ends it sooner is the cluster.
    let mut ctx = ExecContext::new(
        vec!["sh".into(), "-c".into(), "echo up; sleep 600".into()],
        Some(900),
        Some(TASK_IMAGE.into()),
    );
    let task_id = uuid::Uuid::new_v4().to_string();
    ctx.identity = Some(TaskIdentity {
        task_id: task_id.clone(),
        run_id: uuid::Uuid::new_v4().to_string(),
        attempt: 1,
        fence: 1,
        installation: None,
    });
    let mut run = {
        let exec = exec.clone();
        tokio::spawn(async move { exec.execute(&ctx).await })
    };

    // Its pod, running, and the node under it.
    let pods: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let selector = format!("{LABEL_TASK_ID}={task_id}");
    let mut node = None;
    for _ in 0..180 {
        let list = pods
            .list(&ListParams::default().labels(&selector))
            .await
            .unwrap();
        node = list.items.into_iter().find_map(|p| {
            let running = p.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Running");
            running.then(|| p.spec.and_then(|s| s.node_name)).flatten()
        });
        if node.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let node = node.expect("the task's pod never ran");

    let nodes: Api<Node> = Api::all(client.clone());
    nodes.delete(&node, &DeleteParams::default()).await.unwrap();
    let lost = Instant::now();
    // The collector waits out a quarantine of its own (40 s) for a node that
    // was just deleted, then runs every 20 s.
    let out = tokio::time::timeout(Duration::from_secs(240), &mut run).await;
    if out.is_err() {
        run.abort();
    }
    let out = out
        .expect("the attempt ended on the cluster's word, not its own timeout")
        .unwrap()
        .expect("a pod lost with its node is a result");
    assert!(!out.success, "{}", out.output);
    let fault = out.fault.expect("the cluster named the end");
    assert_eq!(fault.class, FaultClass::NodeFail, "{}", out.output);
    assert!(
        out.output
            .contains("the task's pod was lost with its node (DeletionByPodGC"),
        "{}",
        out.output
    );
    eprintln!(
        "ended {:.1} s after the node was deleted",
        lost.elapsed().as_secs_f64()
    );
}
