//! dagron-step-kube — one operation of an action on Kubernetes.
//!
//! Run as a `step: kube-action@1` task, which an action workflow compiles:
//! it reads `DAGRON_STEP_WITH` (the task's `with:`), reaches the cluster as
//! the task's ServiceAccount, and keeps what it found and did in the run's
//! artifacts (`DAGRON_ARTIFACTS_API`). It prints one JSON line, the
//! operation's summary, and exits 0; or says `code: detail` on stderr and
//! exits 1.
//!
//! - `DAGRON_ACTION_CLUSTER`: the names this cluster answers to, comma
//!   separated (default `local`); an action whose `cluster` input names
//!   another is refused.
//! - `DAGRON_ACTION_POLL_MS`: between two looks while waiting (default 2000,
//!   at least 100).
//!
//! Nothing sets either on a compiled task today: a compiled task's env is
//! the step catalogue's and the variables the engine gives such a task at
//! dispatch (`dagron-core`'s `steps::ACTION_TASK_ENGINE_ENV`); variables an
//! operator sets on the engine, these two among them, are not forwarded, so
//! the defaults hold and only `cluster: local` (or no `cluster` input) runs.

use std::process::ExitCode;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use dagron_step_kube::artifacts::{DirArtifacts, HttpArtifacts};
use dagron_step_kube::cluster::{field_manager, Cluster, KubeCluster, NoCluster};
use dagron_step_kube::ctx::{Ctx, DEFAULT_CLUSTER};
use dagron_step_kube::{run, with};

/// The shortest pause between two looks at the cluster.
const MIN_POLL_MS: u64 = 100;

#[tokio::main]
async fn main() -> ExitCode {
    // First: a drain's time is counted from here, so everything the task
    // does before it (connecting, the log, the plan) comes out of it.
    let started = Instant::now();
    if dagron_logging::version_requested("dagron-step-kube") {
        return ExitCode::SUCCESS;
    }
    dagron_logging::init_step("dagron-step-kube");
    match start(started).await {
        Ok(summary) => {
            println!("{summary}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("kube-action: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn start(started: Instant) -> Result<serde_json::Value> {
    let with = with::from_env()?;
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
    let task = env("DAGRON_TASK").unwrap_or_else(|| with.op.task().to_string());
    let cluster_names: Vec<String> = env("DAGRON_ACTION_CLUSTER")
        .unwrap_or_else(|| DEFAULT_CLUSTER.to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    // At least 100 ms: a 0 would ask the API server without a pause.
    let poll = Duration::from_millis(
        env("DAGRON_ACTION_POLL_MS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(2000)
            .max(MIN_POLL_MS),
    );
    let label = |r: Result<serde_json::Value>| {
        r.map(|mut s| {
            if let Some(m) = s.as_object_mut() {
                m.insert("op".into(), with.op.as_str().into());
                m.insert("class".into(), with.class.as_str().into());
            }
            s
        })
    };
    let (api, token, dir) = (
        env("DAGRON_ARTIFACTS_API"),
        env("DAGRON_ARTIFACTS_TOKEN"),
        env("DAGRON_ARTIFACTS"),
    );
    // The store is settled before the cluster is reached.
    match (&api, &token, &dir) {
        (None, _, None) => {
            return Err(anyhow!(
                "no artifact store: the task needs `artifact_api: true` (DAGRON_ARTIFACTS_API and \
                 DAGRON_ARTIFACTS_TOKEN), as every compiled action task has; each operation reads \
                 what the one before it left there"
            ))
        }
        (Some(_), None, _) => {
            return Err(anyhow!(
                "DAGRON_ARTIFACTS_API is set and DAGRON_ARTIFACTS_TOKEN is not"
            ))
        }
        _ => {}
    }
    let artifacts: Store = match (api, token, dir) {
        (Some(api), Some(token), _) => Store::Http(HttpArtifacts::new(&api, &token, &task)?),
        (None, _, Some(dir)) => Store::Dir(DirArtifacts::new(dir, &task)),
        (Some(_), None, _) | (None, _, None) => unreachable!("refused above"),
    };
    // `load-plan` and `record` never reach the cluster, so they need no
    // connection to it: a record is kept where the cluster is unreachable.
    let r = if with.op.uses_cluster() {
        let cluster = KubeCluster::connect(field_manager(&with.intent)).await?;
        artifacts
            .run(&with, &cluster, poll, cluster_names, started)
            .await
    } else {
        artifacts
            .run(&with, &NoCluster, poll, cluster_names, started)
            .await
    };
    label(r)
}

enum Store {
    Http(HttpArtifacts),
    Dir(DirArtifacts),
}

impl Store {
    async fn run<C: Cluster>(
        &self,
        with: &with::With,
        cluster: &C,
        poll: Duration,
        cluster_names: Vec<String>,
        started: Instant,
    ) -> Result<serde_json::Value> {
        match self {
            Store::Http(artifacts) => {
                run(&Ctx {
                    with,
                    cluster,
                    artifacts,
                    poll,
                    cluster_names,
                    started,
                })
                .await
            }
            Store::Dir(artifacts) => {
                run(&Ctx {
                    with,
                    cluster,
                    artifacts,
                    poll,
                    cluster_names,
                    started,
                })
                .await
            }
        }
    }
}
