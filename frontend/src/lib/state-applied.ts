// The State plans view's Applied tab, as logic with no React in it — what
// `npm run check:state` holds to its word.
//
// An applied plan is a rebuild run that a state plan made. dagron-api records
// every run `POST /api/state/plans/submit` makes as the `plan` source's, so
// `GET /api/runs?source=plan` lists them, whoever submitted them. Each such run's
// spec carries the plan's provenance on every task's `input` (S15, S17): its
// kind, target, commit, repository, and the CI run that made it. That CI run is
// where the approval is: a person at the gate, the gate's timeout, or — with no
// gate decided and an `auto-approved.sha256` among its artifacts — the target's
// `auto_approve` (S20).

import yaml from "js-yaml";
import { provenance, type Provenance } from "@/lib/state-pending";
import type { TaskRow } from "@/types/dagron";

/// The trigger source dagron-api records a state plan's rebuild run under.
export const PLAN_SOURCE = "plan";

/// The artifact the reviewed-apply pipeline's `plan` job writes for a plan its
/// verdict lets through without review: the envelope's digest, in place of a
/// reviewer's.
export const AUTO_APPROVED_ARTIFACT = "auto-approved.sha256";

/// What a rebuild run's spec says about the plan it came from.
export type AppliedPlan = {
  from: Provenance;
  /// The models it rebuilds, in the spec's order.
  models: string[];
};

/// Read a rebuild run's spec. The models are its tasks' `input.model`; where the
/// plan came from is any task's `input.provenance`, read as the Pending tab reads
/// an envelope's — tags included, for a plan made before the block existed.
/// Null for a spec that is not a state plan's.
export function appliedOfSpec(text: string): AppliedPlan | null {
  let spec: unknown;
  try {
    spec = yaml.load(text);
  } catch {
    return null;
  }
  if (!isObject(spec) || !Array.isArray(spec.tasks)) return null;
  const inputs = spec.tasks.map((t) => (isObject(t) && isObject(t.input) ? t.input : null));
  // A move has a few tasks for each model.
  const models = [...new Set(inputs.flatMap((i) => (i && typeof i.model === "string" ? [i.model] : [])))];
  if (models.length === 0) return null;
  const block = inputs.find((i) => i && isObject(i.provenance))?.provenance;
  const tags = Array.isArray(spec.tags) ? spec.tags : [];
  return {
    from: provenance({ plan: { models: [] }, options: { tags }, provenance: isObject(block) ? block : undefined }),
    models,
  };
}

/// Whether a spec is the check of what a plan rebuilt: its tasks say which model each
/// compares. dagron-api records its run under `PLAN_SOURCE` too, and it applied nothing.
export function isCheckSpec(text: string): boolean {
  let spec: unknown;
  try {
    spec = yaml.load(text);
  } catch {
    return false;
  }
  const tasks = isObject(spec) && Array.isArray(spec.tasks) ? spec.tasks : [];
  return tasks.some((t) => isObject(t) && isObject(t.input) && typeof t.input.checked_model === "string");
}

/// Each run's plan, from `GET /api/runs/specs` — whose groups list every run
/// that ran one spec. A run whose spec is not a state plan's is left out.
export function appliedByRun(groups: { yaml: string; run_ids: string[] }[]): Map<string, AppliedPlan> {
  const out = new Map<string, AppliedPlan>();
  for (const g of groups) {
    const plan = appliedOfSpec(g.yaml);
    if (plan) for (const id of g.run_ids) out.set(id, plan);
  }
  return out;
}

/// Who let an applied plan through.
export type Approval =
  /// A person approved it at the gate.
  | { by: "person"; who: string; comment: string | null; at: string | null }
  /// The gate's `approval_timeout_secs` ran out, and its `approval_on_timeout`
  /// was `approve`.
  | { by: "timeout"; at: string | null }
  /// No gate was decided: the target's `auto_approve` let it through, and the
  /// `plan` job left the digest it judged.
  | { by: "policy" }
  /// The CI run has neither — a plan applied some other way than the reviewed
  /// apply's pipeline.
  | { by: "none" }
  /// What could not be read, and why.
  | { by: "unknown"; why: string };

/// Who let a plan through, from the CI run that made it: its tasks, and its
/// artifact listing — `null` where the listing could not be read (the one-node
/// build has none). A gate that approved is the answer; the latest, where a
/// rerun asked more than once. A gate that rejected is not: a rejected plan is
/// not applied by that run.
export function approvalOf(tasks: Pick<TaskRow, "status" | "decided_by" | "decision_comment" | "finished_at">[], artifacts: { name: string }[] | null): Approval {
  const approved = tasks
    .filter((t) => t.decided_by && t.status === "succeeded")
    .sort((a, b) => (a.finished_at ?? "").localeCompare(b.finished_at ?? ""));
  const gate = approved[approved.length - 1];
  if (gate) {
    return gate.decided_by === "timeout"
      ? { by: "timeout", at: gate.finished_at ?? null }
      : { by: "person", who: gate.decided_by as string, comment: gate.decision_comment || null, at: gate.finished_at ?? null };
  }
  if (artifacts === null) return { by: "unknown", why: "its pipeline run's artifacts could not be listed" };
  return artifacts.some((a) => a.name === AUTO_APPROVED_ARTIFACT) ? { by: "policy" } : { by: "none" };
}

/// One line for an approval, as the Applied tab shows it.
export function approvalWords(a: Approval, target: string | null): string {
  switch (a.by) {
    case "person":
      return `approved by ${a.who}${a.comment ? ` — “${a.comment}”` : ""}`;
    case "timeout":
      return "approved when its gate timed out (approval_on_timeout: approve)";
    case "policy":
      return `auto-approved under ${target ? `${target}'s` : "the target's"} auto_approve — no reviewer`;
    case "none":
      return "no approval on record: its pipeline run decided no gate and wrote no auto-approval";
    case "unknown":
      return `approval not known: ${a.why}`;
  }
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}
