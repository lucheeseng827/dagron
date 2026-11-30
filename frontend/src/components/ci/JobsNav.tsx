"use client";

import { useMemo, useState } from "react";
import { statusColor, statusLabel } from "@/lib/adapter";
import { jobStatus, type JobRow } from "@/lib/ci-jobs";
import { duration } from "@/lib/time";
import type { GraphNode, TaskStatus } from "@/types/dagron";

/// Past this many jobs the list gets a box to narrow it by name.
const FILTER_FROM = 8;

/// The full-page log's sidebar: a run's jobs, each instance of a job that ran
/// as several under it, and under the one being read, `outline` — its steps.
/// A job is a task, so picking one is picking whose log is read.
export default function JobsNav({
  heading,
  rows,
  nodes,
  selected,
  onSelect,
  outline,
}: {
  heading: string;
  rows: JobRow[];
  /// The run's tasks, for each one's time.
  nodes: GraphNode[];
  selected: string | null;
  onSelect: (taskId: string) => void;
  outline: React.ReactNode;
}) {
  const [q, setQ] = useState("");
  const byId = useMemo(() => new Map(nodes.map((n) => [n.id, n])), [nodes]);
  const shown = useMemo(() => {
    const term = q.trim().toLowerCase();
    if (!term) return rows;
    return rows.filter(
      (r) =>
        r.job.toLowerCase().includes(term) ||
        r.cells.some((c) => c.name.toLowerCase().includes(term) || (c.values ?? "").toLowerCase().includes(term)),
    );
  }, [rows, q]);
  const failed = nodes.filter((n) => n.status === "failed").length;

  const item = (id: string, name: string, status: string, sub: boolean, extra?: React.ReactNode, about?: string) => {
    const node = byId.get(id);
    const on = id === selected;
    return (
      <div key={id}>
        <button
          type="button"
          className={`dy-jobnav-item ${sub ? "dy-jobnav-sub" : ""}`}
          aria-current={on ? "true" : undefined}
          onClick={() => onSelect(id)}
          title={`${about ?? name}: ${statusLabel(status as TaskStatus)}`}
        >
          <span className="dy-dot dy-dot-sm" style={{ background: statusColor(status), flex: "none" }} />
          <span className="dy-jobnav-name">{name}</span>
          {extra}
          {node && <span className="dy-jobnav-meta">{taskTime(node)}</span>}
        </button>
        {on && outline}
      </div>
    );
  };

  return (
    <nav className="dy-jobnav" aria-label={heading}>
      <div className="dy-jobnav-head">
        <span>{heading}</span>
        <span style={{ textTransform: "none", letterSpacing: 0, fontWeight: 500 }}>
          {nodes.length}
          {failed > 0 && <span style={{ color: "var(--red)" }}> · {failed} failed</span>}
        </span>
      </div>
      {rows.length > FILTER_FROM && (
        <input
          value={q}
          onChange={(e) => setQ(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              setQ("");
              e.currentTarget.blur();
            }
          }}
          placeholder={`Filter ${heading.toLowerCase()}…`}
          aria-label={`Filter ${heading.toLowerCase()} by name`}
          style={{ fontSize: 12, padding: "5px 8px", margin: "0 4px 6px" }}
        />
      )}
      {shown.length === 0 && <p className="dy-empty" style={{ padding: "4px 8px", fontSize: 12 }}>Nothing matches.</p>}
      {shown.map((row) => {
        // A job that is one task is that task.
        if (row.cells.length === 1 && row.cells[0].label === "" && !row.head) {
          const c = row.cells[0];
          return item(c.id, row.job, c.status, false);
        }
        const status = jobStatus(row);
        const bad = row.cells.filter((c) => c.status === "failed").length;
        const count = (
          <span className="dy-jobnav-meta" style={{ color: bad ? "var(--red)" : undefined }}>
            {bad ? `${bad}/${row.cells.length} failed` : row.cells.length}
          </span>
        );
        return (
          <div key={row.job} className="dy-jobnav-group">
            {/* A job with instances: the task bearing its name, where there is
                one, is the one that waits for them all. */}
            {row.head ? (
              item(row.head.id, row.job, status, false, count)
            ) : (
              <div className="dy-jobnav-item dy-jobnav-label" title={`${row.job}: ${statusLabel(status as TaskStatus)}`}>
                <span className="dy-dot dy-dot-sm" style={{ background: statusColor(status), flex: "none" }} />
                <span className="dy-jobnav-name">{row.job}</span>
                {count}
              </div>
            )}
            {/* An instance by its item's values where the run's spec has
                them, which say more than its index. */}
            {row.cells.map((c) =>
              item(
                c.id,
                c.values || c.label || c.name,
                c.status,
                true,
                undefined,
                c.values ? `${c.name} ${JSON.stringify(c.item)}` : c.name,
              ),
            )}
          </div>
        );
      })}
    </nav>
  );
}

/// How long a task ran, or nothing where it has not started.
function taskTime(n: GraphNode): string {
  if (!n.scheduled_at) return "";
  if (!n.finished_at) return n.status === "running" ? "…" : "";
  return duration(n.scheduled_at, n.finished_at);
}
