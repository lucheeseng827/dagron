"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import Link from "next/link";
import LogFilterBar from "@/components/logview/LogFilterBar";
import LogLines, { type RenderedLine } from "@/components/logview/LogLines";
import TaskIterations from "@/components/logview/TaskIterations";
import CiLogView from "@/components/ci/CiLogView";
import { hasCiSteps } from "@/lib/ci-log";
import { statusColor, statusLabel, type WaitingOn } from "@/lib/adapter";
import {
  DEFAULT_LOG_LIMIT,
  isEmptyFilter,
  lineTime,
  taskDuration,
  type LogFilterState,
} from "@/lib/log-filter";
import { useTaskLogTail } from "@/lib/task-tail";
import { absTime, fromNow } from "@/lib/time";
import type { TaskLogs } from "@/types/dagron";

export interface TaskPanelProps {
  runId: string;
  taskId: string | null;
  onClose: () => void;
  /// Render extra controls (e.g. retry/approve buttons) in the panel header.
  actions?: (logs: TaskLogs) => React.ReactNode;
  /// Why this task is parked, from the run detail (`waitingOn`). A parked task
  /// is `running` with no logs and no lease, so without this the panel shows a
  /// spinner-shaped nothing and the task reads as hung.
  waiting?: WaitingOn | null;
  /// Scheduling facts from the run detail that the logs endpoint doesn't carry:
  /// the pool the task drew a slot from, its dispatch priority, and whether it
  /// was served from the memoization cache.
  pool?: string | null;
  priority?: number;
  cacheHit?: boolean;
  /// Approval gate decision from the run detail: who decided (`timeout` when the
  /// sweep did) and the reason they gave.
  decidedBy?: string | null;
  decisionComment?: string | null;
  /// The log filter, shared with the run's workflow log view so switching
  /// between them doesn't silently change what you're looking at.
  filter: LogFilterState;
  onFilterChange: (next: LogFilterState) => void;
}

/// Right-side drawer: task detail + logs for the clicked node, tailed live
/// (`useTaskLogTail`). A quick look: the log at full width, with a way around
/// it, is the full-page log the header links to.
export default function TaskPanel({
  runId,
  taskId,
  onClose,
  actions,
  waiting,
  pool,
  priority,
  cacheHit,
  decidedBy,
  decisionComment,
  filter,
  onFilterChange,
}: TaskPanelProps) {
  const { logs, output, lines, seen, error } = useTaskLogTail(runId, taskId, filter);
  const paneRef = useRef<HTMLDivElement | null>(null);
  const preRef = useRef<HTMLPreElement | null>(null);
  const stepsRef = useRef<HTMLDivElement | null>(null);
  // A CI job's log reads by step. The raw text is one click away, for the
  // reader who wants it whole, or as the runner wrote it.
  const [raw, setRaw] = useState(false);

  const filtering = isEmptyFilter(filter) ? false : true;

  // Follow-scroll: stick to the bottom while new output streams in, but only
  // when the user is already near the bottom — don't fight an upward scroll.
  const steps = !filtering && hasCiSteps(output);
  useEffect(() => {
    const el = filtering ? paneRef.current : steps && !raw ? stepsRef.current : preRef.current;
    if (!el) return;
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 60;
    if (nearBottom) el.scrollTop = el.scrollHeight;
  }, [output, lines, filtering, steps, raw]);

  const rendered: RenderedLine[] = useMemo(
    () =>
      lines.map((l, i) => ({
        key: `${l.n}:${i}`,
        n: l.n,
        level: l.level,
        text: l.text,
        matched: l.matched,
        // One task in this pane, so every fallback time is its start.
        time: lineTime(l.ts, {
          started: logs?.started_at,
          within: taskDuration(logs?.started_at, logs?.finished_at),
        }),
      })),
    [lines, logs?.started_at, logs?.finished_at],
  );

  if (!taskId) return null;

  const streaming = logs != null && !logs.eof;

  return (
    <aside
      style={{
        width: 380,
        borderLeft: "1px solid rgba(255,255,255,0.08)",
        background: "var(--card)",
        padding: "1rem",
        overflow: "auto",
        display: "flex",
        flexDirection: "column",
        gap: "0.75rem",
      }}
    >
      <div style={{ display: "flex", gap: 6, alignItems: "center" }}>
        <strong style={{ flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
          {logs?.name ?? "Task"}
        </strong>
        {/* The drawer is a quick look. The full page has the width a log
            needs, and its steps, a find and links to lines to get around it. */}
        <Link
          href={`/runs/job/?id=${encodeURIComponent(runId)}&task=${encodeURIComponent(logs?.name ?? taskId)}`}
          className="dy-pill"
          title="Open this task's log full page: every step, find in the log, links to lines"
          style={{ whiteSpace: "nowrap" }}
        >
          ⤢ Full log
        </Link>
        <button onClick={onClose} className="dy-pill" style={{ cursor: "pointer" }} aria-label="Close">
          ✕
        </button>
      </div>
      {/* Once the logs load, the filter bar owns error display — a rejected
          filter belongs next to the box that caused it. This only covers the
          case where there's no pane to attach it to. */}
      {error && !logs && <p style={{ color: "var(--red)" }}>{error}</p>}
      {logs && (
        <>
          <div style={{ display: "flex", gap: "1rem", fontSize: 13, alignItems: "center" }}>
            <span style={{ color: statusColor(logs.status) }}>{statusLabel(logs.status)}</span>
            <span style={{ color: "var(--muted)" }}>attempt {logs.attempt}</span>
            {streaming && (
              <span style={{ color: "var(--blue)", fontSize: 11, display: "inline-flex", alignItems: "center", gap: 5 }}>
                <span className="dy-dot dy-dot-sm" style={{ background: "var(--blue)" }} />
                tailing
              </span>
            )}
          </div>
          {(cacheHit || pool || (priority ?? 0) !== 0) && (
            <div style={{ display: "flex", gap: 6, flexWrap: "wrap", fontSize: 11 }}>
              {cacheHit && (
                <span className="dy-pill" title="Served from the memoization cache — no worker, no secrets, no artifacts">
                  ⚡ cached
                </span>
              )}
              {pool && (
                <span className="dy-pill" title={`Drew a slot from concurrency pool "${pool}"`}>
                  pool {pool}
                </span>
              )}
              {(priority ?? 0) !== 0 && (
                <span className="dy-pill" title="Dispatch priority among simultaneously-ready tasks (higher goes first)">
                  priority {priority}
                </span>
              )}
            </div>
          )}
          {(decidedBy || decisionComment) && (
            <div style={{ fontSize: 12.5, color: "var(--dim)" }}>
              {decidedBy && (
                <span>
                  Decided by <strong>{decidedBy}</strong>
                </span>
              )}
              {decisionComment && <div style={{ whiteSpace: "pre-wrap", marginTop: 2 }}>“{decisionComment}”</div>}
            </div>
          )}
          {waiting && (
            <div
              style={{
                display: "flex",
                flexDirection: "column",
                gap: 4,
                padding: "0.6rem 0.7rem",
                borderRadius: 6,
                border: "1px solid rgba(88,166,255,0.35)",
                background: "rgba(88,166,255,0.10)",
                fontSize: 12.5,
              }}
            >
              <span style={{ color: "var(--blue)", display: "inline-flex", alignItems: "center", gap: 6 }}>
                <span aria-hidden>⏸</span>
                {waiting.label}
                {/* A time sensor's deadline is the one detail that reads better
                    relative than absolute — "in 4m" answers "is it stuck?". */}
                {waiting.runLink === undefined && waiting.label === "Waiting until" && (
                  <span style={{ color: "var(--muted)" }}>{fromNow(waiting.detail)}</span>
                )}
              </span>
              {waiting.runLink ? (
                <Link href={`/runs/detail/?id=${waiting.runLink}`} className="mono" style={{ color: "var(--blue)", wordBreak: "break-all" }}>
                  {waiting.detail}
                </Link>
              ) : (
                <span className="mono" style={{ color: "var(--muted)", wordBreak: "break-all" }} title={absTime(waiting.detail)}>
                  {waiting.detail}
                </span>
              )}
              <span style={{ color: "var(--dim)", fontSize: 11 }}>
                {/* A hand-back is not a park: the row is `ready`, not `running`. */}
                {waiting.queued
                  ? `Back in the queue — the pod never started, so no attempt was used. Retried ${
                      waiting.queued === "quota"
                        ? "as the quota frees up"
                        : waiting.queued === "sentinel"
                          ? "once the network sentinel has a pod up and stands still"
                          : "once the executor's API answers and any earlier attempt is gone"
                    }.`
                  : "Parked — holds no worker slot. It stays “running” until this resolves."}
              </span>
            </div>
          )}
          {actions && <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>{actions(logs)}</div>}
          {/* The pane below shows ONE attempt — `task_runs.output` is a single
              column every attempt overwrites. For a `repeat:` loop that is the
              last pass; for a retried task it is the attempt that passed. This
              is where the rest of them are, and it stays closed (and unfetched)
              until asked: the pane below polls, and this must not. */}
          <TaskIterations
            runId={runId}
            taskId={logs.task_id}
            attempt={logs.attempt}
            earlier={logs.earlier_attempts ?? Math.max(logs.attempt - 1, 0)}
            filter={filter}
          />
          <LogFilterBar
            value={filter}
            onChange={onFilterChange}
            compact
            error={error}
            summary={{ ...seen, limit: filter.limit || DEFAULT_LOG_LIMIT }}
          />
          {/* Two panes on purpose. Unfiltered output stays a plain `<pre>` — the
              raw text, copyable in one selection, exactly as before. A filtered
              view needs per-line structure (source line number, level colour,
              dimmed context), which a single text blob can't carry. */}
          {steps && (
            <div style={{ display: "flex", gap: 4, alignItems: "center", fontSize: 11 }}>
              {(["steps", "raw"] as const).map((v) => (
                <button
                  key={v}
                  onClick={() => setRaw(v === "raw")}
                  className={`dy-pill ${raw === (v === "raw") ? "dy-pill-active" : ""}`}
                  style={{ cursor: "pointer" }}
                  title={v === "raw" ? "The log as it was written, the step runner's own lines among it" : "The log by step, with what the job said of its tests"}
                >
                  {v === "raw" ? "Raw" : "By step"}
                </button>
              ))}
            </div>
          )}
          {filtering ? (
            <LogLines
              ref={paneRef}
              lines={rendered}
              fold={false}
              style={{ minHeight: 80, maxHeight: "60vh" }}
              empty="No lines match this filter."
            />
          ) : steps && !raw ? (
            <div ref={stepsRef} style={{ maxHeight: "60vh", overflow: "auto" }}>
              <CiLogView output={output} running={streaming} />
            </div>
          ) : (
            <pre
              ref={preRef}
              style={{
                background: "var(--bg)",
                padding: "0.75rem",
                borderRadius: 6,
                fontSize: 12,
                whiteSpace: "pre-wrap",
                wordBreak: "break-word",
                minHeight: 80,
                maxHeight: "60vh",
                overflow: "auto",
              }}
            >
              {output || "(no output)"}
            </pre>
          )}
        </>
      )}
    </aside>
  );
}
