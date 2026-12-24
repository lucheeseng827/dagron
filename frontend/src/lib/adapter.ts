// Bridge dagron shapes ↔ dagron view types, and the shared status palette.
//
// dagron task_runs lack started_at / sort_order / message (they have output,
// attempt, scheduled_at, finished_at), so we derive them here.

import type { TaskRow, TaskStatus } from "@/types/dagron";
import { duration } from "@/lib/time";

/// dagron Step shape consumed by StepTimeline-like components.
export interface Step {
  id: string;
  name: string;
  status: TaskStatus;
  started_at?: string;
  finished_at?: string;
  sort_order: number;
  message?: string;
}

/// Map a dagron TaskRow + its array index → a Step.
/// sort_order derives from array order (caller passes topologically/sorted rows);
/// output → message; scheduled_at → started_at fallback.
export function toStep(task: TaskRow, index: number): Step {
  return {
    id: task.id,
    name: task.name,
    status: task.status,
    started_at: task.scheduled_at ?? undefined,
    finished_at: task.finished_at ?? undefined,
    sort_order: index,
    message: task.output ?? undefined,
  };
}

/// CSS color for each task/run status — used by the timeline, DAG nodes, and
/// status dots. Accepts a plain string (any status the API may return) and falls
/// back to grey for unknown values, so callers don't need unsafe `as` casts.
/// Status hues come from the CSS tokens in globals.css rather than being
/// duplicated as hex here — the two copies had already drifted. The MAPPING is
/// deliberately unchanged: operators read these colours daily, and rotating a
/// familiar vocabulary buys nothing but re-learning.
export function statusColor(status: string): string {
  switch (status) {
    case "succeeded":
      return "var(--green)";
    case "failed":
      return "var(--red)";
    case "running":
      return "var(--blue)";
    case "ready":
      return "var(--amber)";
    case "pending":
      return "var(--dim)";
    case "cancelled":
    case "skipped":
      return "var(--muted-status)";
    case "awaiting_approval":
      return "var(--purple)"; // a human gate, distinct from machine states
    default:
      return "var(--dim)";
  }
}

/// What of a run says whether it is stopping, or waits.
type RunReading = {
  status: string;
  stopping_as?: string | null;
  queued_at?: string | null;
  admitted_at?: string | null;
};

/// Whether a run waits for its workflow's `max_active_runs` (`when_full`):
/// it was made, reads `running`, and has started nothing.
export function runWaits(run: RunReading): boolean {
  return run.status === "running" && !!run.queued_at && !run.admitted_at;
}

/// What a run reads as: its status, or "stopping" for a running run that was
/// cancelled, or passed its deadline, and whose work has not stopped yet, or
/// "queued" for one that waits for its workflow's cap. The status itself
/// stays `running` through both, which is what it is.
export function runReads(run: RunReading): string {
  if (run.status === "running" && run.stopping_as) return "stopping";
  return runWaits(run) ? "queued" : run.status;
}

/// The colour a run is drawn in: its status's, and a waiting run's is the
/// colour of what has not started.
export function runColor(run: RunReading): string {
  return statusColor((runWaits(run) && !run.stopping_as ? "pending" : run.status) as TaskStatus);
}

/// What a run's duration reads: "queued" while it waits for its workflow's
/// cap, since it has started nothing to time; else its time so far, or in all.
export function runDuration(run: RunReading & { created_at: string; finished_at?: string | null }): string {
  return runWaits(run) ? "queued" : duration(run.created_at, run.finished_at ?? null);
}

/// Human label for a status (title-cased; underscores become spaces).
export function statusLabel(status: TaskStatus): string {
  if (status === "awaiting_approval") return "Awaiting approval";
  return status.charAt(0).toUpperCase() + status.slice(1);
}

/// Why a task is waiting, or `null` if it isn't.
///
/// Every park form — the time / HTTP / dataset wait sensors and the
/// sub-workflow trigger — deliberately leaves the row `running` with no lease
/// (no extra status, no CHECK rebuild server-side). The cost is that a parked
/// task and a hung one are indistinguishable in a status column, so the API
/// carries the reason and this turns it into something readable. `runLink` is
/// set only for a sub-workflow trigger: the child run is navigable.
///
/// A hand-back is the one reason on a `ready` row: the Kubernetes namespace
/// ResourceQuota refused the pod, the namespace's network sentinel had no pod
/// up or moved, or the executor's API failed the dispatch, so the task went
/// back to the queue instead of parking, and without the reason it reads as a
/// task nobody is claiming. The label names which ([`queuedOn`]).
export interface WaitingOn {
  /// Short badge text, e.g. "Waiting on dataset".
  label: string;
  /// The specific thing waited on (URI, endpoint, wake time, child run id, or
  /// a hand-back's last refusal).
  detail: string;
  /// Run id to link to, when the thing waited on is a run.
  runLink?: string;
  /// Set only on a `ready` row handed back to wait: what it waits on, as its
  /// refusal begins (`dagron_core::quota_wait::waiting_on`).
  queued?: QueuedOn;
}

/// What a task handed back to the queue waits on.
export type QueuedOn = "quota" | "sentinel" | "api";

/// The refusal prefixes the engine reads a hand-back's cause by: those of
/// crates/dagron-core/src/quota_wait.rs. `npm run check:queued` holds these
/// to scripts/queued-prefixes.json, which a dagron-core test holds to the
/// Rust constants. Anything else is quota's.
export const QUEUED_PREFIXES = {
  NOT_STARTED: "not started: ",
  SENTINEL_WAIT: "waiting on the namespace's network sentinel",
  API_WAIT: "waiting on the executor's API",
} as const;

export function queuedOn(detail: string | null | undefined): QueuedOn {
  const { NOT_STARTED, SENTINEL_WAIT, API_WAIT } = QUEUED_PREFIXES;
  let said = (detail ?? "").trimStart();
  if (said.startsWith(NOT_STARTED)) said = said.slice(NOT_STARTED.length);
  if (said.startsWith(SENTINEL_WAIT)) return "sentinel";
  if (said.startsWith(API_WAIT)) return "api";
  return "quota";
}

const QUEUED_LABEL: Record<QueuedOn, string> = {
  quota: "Waiting on quota",
  sentinel: "Waiting on network sentinel",
  api: "Waiting on executor API",
};

export function waitingOn(
  task:
    | Pick<
        TaskRow,
        | "status"
        | "wake_at"
        | "wait_url"
        | "wait_dataset"
        | "sub_run_id"
        | "quota_wait_since"
        | "quota_wait_detail"
        | "stop_requested_at"
      >
    | null
    | undefined,
): WaitingOn | null {
  // A hand-back sits on a `ready` row, so it is checked before the parked
  // forms. The API sends these fields only while the task is waiting, so
  // unlike a sensor's wake_at there is no stale value to filter out here.
  if (task?.status === "ready" && task.quota_wait_since) {
    const queued = queuedOn(task.quota_wait_detail);
    return {
      label: QUEUED_LABEL[queued],
      detail: task.quota_wait_detail || task.quota_wait_since,
      queued,
    };
  }
  // Only a live row is parked: a resolved sensor keeps its wake_at/wait_url for
  // the record, and showing "waiting" on a succeeded task would be a lie.
  if (!task || task.status !== "running") return null;
  // Asked to stop, and still running: its container, pod or process is being
  // stopped, and the task is cancelled once that is gone. Without this it
  // reads as a task that ignored the cancel.
  if (task.stop_requested_at) {
    return { label: "Stopping", detail: `asked to stop at ${task.stop_requested_at}` };
  }
  if (task.sub_run_id) {
    return { label: "Waiting on sub-workflow", detail: task.sub_run_id, runLink: task.sub_run_id };
  }
  if (task.wait_dataset) return { label: "Waiting on dataset", detail: task.wait_dataset };
  if (task.wait_url) return { label: "Waiting on endpoint", detail: task.wait_url };
  if (task.wake_at) return { label: "Waiting until", detail: task.wake_at };
  return null;
}
