"use client";

import { useEffect, useRef, useState } from "react";
import { statusColor } from "@/lib/adapter";
import { attemptReads } from "@/lib/attempts";
import { getTaskAttempts } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { absTime, timeAgo } from "@/lib/time";
import type { TaskAttempts } from "@/types/dagron";

export interface AttemptsState {
  data: TaskAttempts | null;
  error: string | null;
  loading: boolean;
  retry: () => void;
}

/// A task's earlier attempts, read when `want`: once per `key`, and never
/// polled. The current attempt's log tails; this is the history behind it,
/// one request when a reader asks for it, the same bargain the drawer's
/// iterations make. Change `key` when the history may have grown (a new
/// attempt started).
export function useTaskAttempts(runId: string, taskId: string | null, want: boolean, key: string): AttemptsState {
  const [tries, setTries] = useState(0);
  const [got, setGot] = useState<{ key: string; data: TaskAttempts | null; error: string | null } | null>(null);
  // What was last asked for. An answer for anything else is late: the reader
  // has moved on, and it must not land under the job they moved to.
  const asked = useRef<string | null>(null);
  const full = `${runId}:${taskId}:${key}:${tries}`;

  useEffect(() => {
    if (!want || !taskId || asked.current === full) return;
    asked.current = full;
    getTaskAttempts(runId, taskId).then(
      (data) => asked.current === full && setGot({ key: full, data, error: null }),
      (e) => asked.current === full && setGot({ key: full, data: null, error: errMsg(e) }),
    );
  }, [want, full, runId, taskId]);

  const mine = got?.key === full ? got : null;
  return {
    data: mine?.data ?? null,
    error: mine?.error ?? null,
    loading: want && taskId != null && mine == null,
    retry: () => setTries((t) => t + 1),
  };
}

/// The attempt a job's log is shown for: the current one, which tails, or one
/// of those it replaced. A pill in the job's header that says which is shown,
/// and opens onto the rest.
export default function AttemptPicker({
  current,
  currentStatus,
  earlier,
  viewing,
  open,
  onOpenChange,
  attempts,
  onPick,
}: {
  /// The current attempt's number.
  current: number;
  currentStatus: string;
  /// How many attempts are behind the current one.
  earlier: number;
  /// The earlier attempt shown, or null for the current one.
  viewing: number | null;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  attempts: AttemptsState;
  onPick: (attempt: number | null) => void;
}) {
  const ref = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);

  // Close on a click outside or Escape. A disclosure of plain buttons, not a
  // menu: Tab moves through it, and nothing promises arrow keys it lacks.
  // Escape and a pick hand focus back to the pill, since the button that had
  // it is gone with the panel.
  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (ref.current && !ref.current.contains(e.target as Node)) onOpenChange(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return;
      onOpenChange(false);
      trigger.current?.focus();
    };
    window.addEventListener("mousedown", onDown);
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("mousedown", onDown);
      window.removeEventListener("keydown", onKey);
    };
  }, [open, onOpenChange]);

  const { data, error, loading } = attempts;
  const pick = (attempt: number | null) => {
    onPick(attempt);
    trigger.current?.focus();
  };
  // Newest first: the one before the current is the one a reader most often
  // wants, to see what the retry changed.
  const list = data ? [...data.attempts].reverse() : [];
  return (
    <div ref={ref} style={{ position: "relative" }}>
      <button
        ref={trigger}
        type="button"
        className={`dy-pill ${viewing != null ? "dy-pill-active" : ""}`}
        style={{ cursor: "pointer", fontSize: 12, padding: "3px 10px" }}
        aria-expanded={open}
        onClick={() => onOpenChange(!open)}
        title={`${earlier} earlier ${earlier === 1 ? "attempt" : "attempts"} — show the log of another`}
      >
        <span aria-hidden style={{ color: "var(--blue)" }}>
          ⟳
        </span>
        <span className="mono">
          attempt {viewing ?? current}
          {viewing != null && ` of ${current}`}
        </span>
        <span aria-hidden style={{ color: "var(--dim)" }}>
          ▾
        </span>
      </button>
      {open && (
        <div role="group" aria-label="Attempts" className="dy-attempts">
          <AttemptItem
            n={current}
            label="current"
            color={statusColor(currentStatus)}
            detail={currentStatus}
            on={viewing == null}
            onClick={() => pick(null)}
          />
          {loading ? (
            <p className="dy-attempts-note">Loading earlier attempts…</p>
          ) : error ? (
            <p className="dy-attempts-note" style={{ color: "var(--red)" }} role="alert">
              {error}{" "}
              <button type="button" className="dy-logfind-btn" onClick={attempts.retry}>
                Try again
              </button>
            </p>
          ) : list.length === 0 ? (
            // Not an error, and worth saying: retention can be off, and
            // "nothing was kept" reads just like "nothing happened" unless the
            // difference is named.
            <p className="dy-attempts-note">
              No earlier output was kept for this task. Retention is off when
              <code style={{ margin: "0 4px" }}>DAGRON_ATTEMPT_LOG_BYTES=0</code>.
            </p>
          ) : (
            list.map((a) => {
              const reads = attemptReads(a);
              return (
                <AttemptItem
                  key={a.attempt}
                  n={a.attempt}
                  label={reads.label}
                  color={reads.color}
                  detail={`${timeAgo(a.finished_at)} · ${a.total.toLocaleString()} ${a.total === 1 ? "line" : "lines"}`}
                  title={`finished ${absTime(a.finished_at)}`}
                  tailOnly={a.retention_truncated}
                  on={viewing === a.attempt}
                  onClick={() => pick(a.attempt)}
                />
              );
            })
          )}
          {data?.evicted && data.attempts.length > 0 && (
            // `evicted` only knows the history does not start at 1: usually
            // the retention window, but also a run that had retention turned
            // on part way. Name the likely cause without asserting it.
            <p className="dy-attempts-note" style={{ color: "var(--amber)" }}>
              Attempts before #{data.attempts[0].attempt} were not kept — usually the retention window (
              <code>DAGRON_ATTEMPT_LOG_KEEP</code>).
            </p>
          )}
        </div>
      )}
    </div>
  );
}

/// One attempt in the list: its number, how it ended, and when; pressed for
/// the one shown.
function AttemptItem({
  n,
  label,
  color,
  detail,
  title,
  tailOnly,
  on,
  onClick,
}: {
  n: number;
  label: string;
  color: string;
  detail: string;
  title?: string;
  tailOnly?: boolean;
  on: boolean;
  onClick: () => void;
}) {
  return (
    <button type="button" aria-pressed={on} className="dy-attempts-item" onClick={onClick} title={title}>
      <span className="dy-dot dy-dot-sm" style={{ background: color, flex: "none" }} />
      <span className="mono" style={{ color: "var(--muted)", minWidth: 28 }}>
        #{n}
      </span>
      <span style={{ color }}>{label}</span>
      <span className="dy-jobnav-meta" style={{ marginLeft: "auto" }}>
        {detail}
      </span>
      {tailOnly && (
        <span className="dy-pill" style={{ fontSize: 10, padding: "0 6px" }} title="Only the end of this attempt's output was kept (DAGRON_ATTEMPT_LOG_BYTES)">
          tail only
        </span>
      )}
    </button>
  );
}
