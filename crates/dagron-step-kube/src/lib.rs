//! `dagron-step-kube`: one operation of an action on Kubernetes, as an
//! action workflow (`action:`) compiles it into a `step: kube-action@1`
//! task.
//!
//! The classes are `k8s.restart`, `k8s.scale`, `k8s.rollback` and
//! `k8s.cordon-drain`; the operations `snapshot`, `check`, `plan`,
//! `load-plan`, `drift-check`, `apply`, `verify`, `rollback`, `record`,
//! `recover` and `plan-rollback`.
//! The contract of each is the doc comment on `OPS` in `dagron-core`'s
//! `action.rs`; the documents each leaves are [`docs`]'s.
//!
//! The step is the hands, not the policy: what may run, in what order, under
//! which identity and with whose approval is dagron's. What the step holds
//! itself to all the same:
//!
//! - it acts only on the object its inputs name, in the cluster it runs in;
//! - it writes nothing in `snapshot`, `check`, `plan` (dry runs only),
//!   `load-plan`, `drift-check`, `verify` or `record`;
//! - it applies only a plan whose bytes the intent's digest names, made for
//!   the same inputs, with an approval covering those bytes where the run
//!   has a gate, and not a plan that passes a limit where it has none:
//!   `drift-check` refuses any other, and `apply` checks the same again on
//!   the bytes it applies (their sha256 against `with.plan.digest`, the
//!   gate's `approved.sha256` against them, or `exceeds` with no gate);
//! - every write carries the resourceVersion it was judged at, is a merge
//!   patch of the class's fields alone, and is logged before it is sent
//!   ([`docs::WriteLog`]);
//! - a rollback restores the before-snapshot, and only over the state apply
//!   left: it never deletes what apply touched, and never overwrites a
//!   change made since.

pub mod artifacts;
pub mod cluster;
pub mod ctx;
pub mod docs;
pub mod json;
pub mod objects;
pub mod ops;
pub mod precheck;
pub mod rbac;
pub mod with;
pub mod write;

#[cfg(test)]
mod fake;
#[cfg(test)]
mod tests;

use anyhow::Result;
use serde_json::Value;

use artifacts::Artifacts;
use cluster::Cluster;
use ctx::Ctx;
use with::Op;

/// Run the task's operation. `Ok` is its summary, the one line the step
/// prints; `Err` is its refusal, `code: detail`.
pub async fn run<C: Cluster, A: Artifacts>(ctx: &Ctx<'_, C, A>) -> Result<Value> {
    match ctx.with.op {
        Op::Snapshot => ops::snapshot(ctx).await,
        Op::Check => ops::check(ctx).await,
        Op::Plan => ops::plan(ctx).await,
        Op::LoadPlan => ops::load_plan(ctx).await,
        Op::DriftCheck => ops::drift_check(ctx).await,
        Op::Apply => write::apply(ctx).await,
        Op::Verify => ops::verify(ctx).await,
        Op::Rollback => write::rollback(ctx).await,
        Op::Record => ops::record(ctx).await,
        Op::Recover => write::recover(ctx).await,
        Op::PlanRollback => ops::plan_rollback(ctx).await,
    }
}
