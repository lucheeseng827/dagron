"use client";

import { useState } from "react";
import { useToast } from "@/components/Toasts";
import { approveTask, clearTask, rejectTask, retryTask } from "@/lib/dagron-api";
import type { TaskStatus } from "@/types/dagron";

const CLEARABLE = new Set(["succeeded", "failed", "skipped", "cancelled"]);

/// What can be done to one task from where its log is read: approve or reject
/// a gate, retry a failure, clear it and what is downstream of it. The run's
/// drawer and the full-page log offer the same buttons, with the same
/// confirms, from here.
export default function TaskActions({
  runId,
  task,
  disabled,
  onDone,
  onError,
}: {
  runId: string;
  task: { task_id: string; name: string; status: TaskStatus };
  /// Held off while something else on the page is in flight.
  disabled?: boolean;
  /// After an action, ok or not: the caller refetches. SSE will too; this is
  /// the nudge in case its events are delayed.
  onDone: () => void;
  onError: (message: string) => void;
}) {
  const toast = useToast();
  const [busy, setBusy] = useState(false);
  const off = busy || disabled;

  const act = async (fn: () => Promise<unknown>, okMsg: string) => {
    setBusy(true);
    try {
      await fn();
      toast(okMsg);
    } catch (e) {
      onError(String(e));
      toast(String(e), "error");
    } finally {
      setBusy(false);
    }
    onDone();
  };

  const tid = task.task_id;
  return (
    <>
      {task.status === "awaiting_approval" && (
        <>
          <button
            onClick={() => void act(() => approveTask(runId, tid), "Gate approved")}
            disabled={off}
            className="dy-btn dy-btn-primary"
          >
            ✓ Approve
          </button>
          <button
            onClick={() => {
              if (!confirm("Reject this approval gate? The task fails and dependents skip.")) return;
              void act(() => rejectTask(runId, tid), "Gate rejected");
            }}
            disabled={off}
            className="dy-btn dy-btn-danger"
          >
            ✕ Reject
          </button>
        </>
      )}
      {(task.status === "failed" || task.status === "cancelled") && (
        <button
          onClick={() => void act(() => retryTask(runId, tid), "Task retrying")}
          disabled={off}
          className="dy-btn dy-btn-primary"
        >
          Retry task
        </button>
      )}
      {CLEARABLE.has(task.status) && (
        <button
          onClick={() => {
            if (!confirm(`Clear "${task.name}" and re-run it plus everything downstream of it?`)) return;
            void act(() => clearTask(runId, tid), "Task cleared — downstream re-running");
          }}
          disabled={off}
          className="dy-btn"
          title="Reset this task and everything downstream of it, then re-run"
        >
          ↺ Clear + downstream
        </button>
      )}
    </>
  );
}
