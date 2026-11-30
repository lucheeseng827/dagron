/// How a task's earlier attempts read, wherever they are listed: the run
/// page's drawer and the full-page log say the same of each.

import type { TaskAttemptLog } from "@/types/dagron";

/// What replaced an attempt, as it is said.
const REPLACED_BY: Record<string, string> = {
  rerun: "rerun",
  retry: "retried",
  clear: "cleared",
};

/// What an earlier attempt was, and the colour it is drawn in.
///
/// A loop pass that simply hadn't converged yet is not a failure, and colouring
/// them the same is how a healthy 30-iteration poll reads as 30 errors. An
/// attempt a rerun, a retry or a clear replaced says how it had ended, and
/// what replaced it. One that had succeeded (a clear's) is not an error.
export function attemptReads(a: Pick<TaskAttemptLog, "reason" | "status">): { label: string; color: string } {
  const loop = a.reason === "iteration";
  const replaced = a.reason === "rerun" || a.reason === "retry" || a.reason === "clear";
  const ended = a.status ?? "ended";
  const label = loop ? "loop pass" : replaced ? `${ended}, then ${REPLACED_BY[a.reason] ?? a.reason}` : "failed";
  const color = loop
    ? "var(--blue)"
    : replaced && ended === "succeeded"
      ? "var(--green)"
      : replaced && ended !== "failed"
        ? "var(--muted)"
        : "var(--red)";
  return { label, color };
}

/// Whether an earlier attempt failed: whether its log opens at the failure.
export function attemptFailed(a: Pick<TaskAttemptLog, "reason" | "status">): boolean {
  return a.reason === "failed" || a.status === "failed";
}
