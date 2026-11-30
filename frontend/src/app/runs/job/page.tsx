"use client";

import { Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import Link from "next/link";
import yaml from "js-yaml";
import { useRouteId } from "@/lib/route-id";
import AttemptPicker, { useTaskAttempts } from "@/components/ci/AttemptPicker";
import JobLog, { StepOutline, useJobLog } from "@/components/ci/JobLog";
import JobsNav from "@/components/ci/JobsNav";
import LiveToggle from "@/components/LiveToggle";
import TaskActions from "@/components/TaskActions";
import TriggerBadge from "@/components/TriggerBadge";
import TriggerSummary from "@/components/TriggerSummary";
import { getRun, getRunGraph, getRunSpec } from "@/lib/dagron-api";
import { subscribeRun } from "@/lib/dagron-stream";
import { runColor, runDuration, runReads, statusColor, statusLabel } from "@/lib/adapter";
import { attemptFailed, attemptReads } from "@/lib/attempts";
import { fanOutItems, firstJob, jobOrder, jobRows, withValues } from "@/lib/ci-jobs";
import { useLiveUpdates, type ConnStatus } from "@/lib/live";
import { EMPTY_FILTER } from "@/lib/log-filter";
import { useTaskLogTail } from "@/lib/task-tail";
import { absTime, duration, timeAgo } from "@/lib/time";
import type { GraphResponse, RunDetail } from "@/types/dagron";

export default function JobLogPage() {
  // useRouteId() calls useSearchParams(), which suspends during prerender;
  // the static export build fails without this boundary.
  return (
    <Suspense fallback={null}>
      <JobLogPageInner />
    </Suspense>
  );
}

/// A run's job logs, full page: `/runs/job/?id=<run>&task=<job>#L<line>`.
///
/// The run page holds a task's log in a drawer beside the graph, which is
/// right for a look and wrong for reading a build log: a 380px column, a
/// filter bar, the task's facts and its actions all in it. This page is the
/// log alone — the jobs down the side, the one being read with its steps
/// under it, and the rest of the width for its lines — and the ways around a
/// long one: to a step, a find's next match, the failure, a line by link.
function JobLogPageInner() {
  const id = useRouteId();
  const [run, setRun] = useState<RunDetail | null>(null);
  const [graph, setGraph] = useState<GraphResponse | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [live] = useLiveUpdates();
  const [conn, setConn] = useState<ConnStatus>("offline");
  const [error, setError] = useState<string | null>(null);
  const findRef = useRef<HTMLInputElement | null>(null);
  // An earlier attempt being read (?attempt=N), or null for the current one.
  const [viewAttempt, setViewAttempt] = useState<number | null>(null);
  const [attemptsOpen, setAttemptsOpen] = useState(false);

  // Debounced refetch, and a ticket per load so a slow answer for the run
  // this page showed before can't land under the one it shows now (see the
  // run page, which this follows).
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const reqGen = useRef(0);
  const refetch = useCallback(() => {
    const gen = ++reqGen.current;
    if (timer.current) clearTimeout(timer.current);
    timer.current = setTimeout(() => {
      Promise.all([getRun(id), getRunGraph(id)])
        .then(([r, g]) => {
          if (gen !== reqGen.current) return;
          setRun(r);
          setGraph(g);
          setError(null);
          // The job asked for (?task=<name or id>), else the one a reader
          // came for. Once: after that the reader picks.
          setSelected((s) => {
            if (s != null && g.nodes.some((n) => n.id === s)) return s;
            const want = new URLSearchParams(window.location.search).get("task");
            const hit = want ? g.nodes.find((n) => n.id === want || n.name === want) : undefined;
            return hit?.id ?? firstJob(jobRows(g.nodes), new Map(g.nodes.map((n) => [n.id, n.status])));
          });
        })
        .catch((e) => {
          if (gen !== reqGen.current) return;
          setError(String(e));
        });
    }, 150);
  }, [id]);

  useEffect(() => {
    setSelected(null);
    const a = Number(new URLSearchParams(window.location.search).get("attempt"));
    setViewAttempt(Number.isInteger(a) && a > 0 ? a : null);
    refetch();
  }, [refetch]);

  useEffect(
    () => () => {
      if (timer.current) clearTimeout(timer.current);
    },
    [],
  );

  // Live updates keep the jobs' statuses current; the log tails on its own.
  useEffect(() => {
    if (!live) {
      setConn("paused");
      return;
    }
    setConn("offline");
    return subscribeRun(id, {
      onEvent: () => refetch(),
      onResync: () => refetch(),
      onStatus: (s) => {
        setConn(s);
        if (s === "live") refetch();
      },
    });
  }, [id, refetch, live]);

  // What each instance of a fanned-out job was made from, read from the
  // run's spec once: an instance is named by its index, which says little.
  const [items, setItems] = useState<Map<string, unknown[]>>(() => new Map());
  useEffect(() => {
    let alive = true;
    setItems(new Map());
    getRunSpec(id)
      .then((spec) => alive && setItems(fanOutItems(yaml.load(spec.yaml))))
      .catch(() => undefined);
    return () => {
      alive = false;
    };
  }, [id]);

  const rows = useMemo(() => withValues(jobRows(graph?.nodes ?? []), items), [graph, items]);
  const order = useMemo(() => jobOrder(rows), [rows]);
  const node = graph?.nodes.find((n) => n.id === selected) ?? null;

  // The tail restarts when the job goes round again: one that reached its end
  // has stopped polling, and would never show a retry's output.
  // Followed by its log stream: a running job's lines show as it writes them.
  const tail = useTaskLogTail(id, selected, EMPTY_FILTER, node?.attempt, { follow: true });
  // The tail answers for the job it was asked about; for a moment after a new
  // pick it still holds the last one's.
  const logs = tail.logs && tail.logs.task_id === selected ? tail.logs : null;
  const running = logs != null && !logs.eof;

  // The attempts behind the current one. The list is read when the picker
  // opens or one is asked for by link, and again once a new attempt starts.
  const earlier = logs ? (logs.earlier_attempts ?? Math.max(logs.attempt - 1, 0)) : 0;
  const attempts = useTaskAttempts(
    id,
    selected,
    logs != null && (attemptsOpen || viewAttempt != null),
    `${logs?.attempt}:${earlier}`,
  );
  const past = viewAttempt != null;
  const shown = past ? (attempts.data?.attempts.find((a) => a.attempt === viewAttempt) ?? null) : null;

  // An earlier attempt reads as the current one does — by step, with a find
  // and links to its lines — but it is over: nothing tails, and the view
  // opens at its failure if it had one.
  const log = useJobLog({
    taskKey: `${selected ?? ""}#${viewAttempt ?? "current"}`,
    output: past ? (shown?.output ?? "") : logs ? tail.output : "",
    running: past ? false : running,
    failed: past ? shown != null && attemptFailed(shown) : logs?.status === "failed",
    loaded: past ? shown != null : logs != null,
  });

  const pickAttempt = useCallback((n: number | null, keepHash = false) => {
    // A link to a line is to that attempt's line: another attempt drops it.
    const url = new URL(window.location.href);
    if (!keepHash) url.hash = "";
    if (n == null) url.searchParams.delete("attempt");
    else url.searchParams.set("attempt", String(n));
    window.history.replaceState(null, "", url.toString());
    setViewAttempt(n);
    setAttemptsOpen(false);
  }, []);

  // An attempt asked for that the history does not hold is not shown as an
  // empty log: the current one asked for by number is the current one, its
  // lines the ones linked; any other has gone (the retention window).
  useEffect(() => {
    const data = attempts.data;
    if (viewAttempt == null || !data || shown) return;
    pickAttempt(null, viewAttempt === data.current_attempt);
  }, [attempts.data, viewAttempt, shown, pickAttempt]);

  // The job in the URL, so the address is a link to it.
  useEffect(() => {
    if (!node) return;
    const url = new URL(window.location.href);
    if (url.searchParams.get("task") === node.name) return;
    url.searchParams.set("task", node.name);
    window.history.replaceState(null, "", url.toString());
  }, [node]);

  const selectedRef = useRef(selected);
  selectedRef.current = selected;
  const select = useCallback((tid: string) => {
    if (tid === selectedRef.current) return;
    // A link to a line, or to an attempt, is that job's: picking another
    // drops it.
    const url = new URL(window.location.href);
    url.hash = "";
    url.searchParams.delete("attempt");
    window.history.replaceState(null, "", url.toString());
    setViewAttempt(null);
    setAttemptsOpen(false);
    setSelected(tid);
  }, []);

  // The keyboard. Not while typing, and not with a modifier, which is the
  // browser's (and ⌘K's, ⌘B's).
  const keys = useRef({ log, order, selected, select });
  keys.current = { log, order, selected, select };
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.metaKey || e.ctrlKey || e.altKey || e.defaultPrevented) return;
      const t = e.target as HTMLElement | null;
      if (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName))) return;
      const { log, order, selected, select } = keys.current;
      const pick = (dir: number) => {
        const at = selected ? order.indexOf(selected) : -1;
        const next = order[at + dir];
        if (next) select(next);
      };
      const act: Record<string, () => void> = {
        "/": () => findRef.current?.focus(),
        n: () => log.find.step(1),
        N: () => log.find.step(-1),
        j: () => pick(1),
        k: () => pick(-1),
        "]": () => log.jumpStep(1),
        "[": () => log.jumpStep(-1),
        e: () => log.jumpToFailure(),
        g: () => log.toEdge(false),
        G: () => log.toEdge(true),
        w: () => log.setWrap(!log.wrap),
        r: () => log.ci && log.setRaw(!log.raw),
        "?": () => log.setHelp(!log.help),
      };
      if (log.help) act.Escape = () => log.setHelp(false);
      const fn = act[e.key];
      if (!fn) return;
      e.preventDefault();
      fn();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const ci = run?.trigger_kind === "ci" || log.ci;
  const back = `/runs/detail/?id=${encodeURIComponent(id)}${ci ? "&view=jobs" : ""}${
    node ? `&task=${encodeURIComponent(node.name)}` : ""
  }`;
  // The graph's word on the job, not the tail's: SSE keeps the graph current,
  // and a tail that reached its end has stopped reading — after a retry it
  // would still say "failed", and offer the retry again.
  const status = node?.status ?? logs?.status;

  return (
    <div style={{ display: "flex", flexDirection: "column", height: "100vh" }}>
      <header className="dy-loghead">
        <Link href={back} className="dy-iconbtn" title="Back to the run" aria-label="Back to the run">
          ←
        </Link>
        <strong style={{ fontSize: 14.5, whiteSpace: "nowrap" }}>
          <Link href={back} style={{ color: "var(--fg)" }} title="The run">
            {run?.name ?? "Run"}
          </Link>{" "}
          <span className="mono" style={{ color: "var(--muted)" }}>
            {id.slice(0, 8)}
          </span>
        </strong>
        {run && (
          <span style={{ display: "inline-flex", alignItems: "center", gap: 7, color: runColor(run), fontSize: 13 }}>
            <span className="dy-dot" style={{ background: runColor(run) }} />
            {runReads(run)}
          </span>
        )}
        {run && <TriggerBadge kind={run.trigger_kind} />}
        {run?.trigger && <TriggerSummary trigger={run.trigger} />}
        {run && (
          <span
            className="mono"
            style={{ fontSize: 12, color: "var(--muted)", whiteSpace: "nowrap" }}
            title={`started ${absTime(run.created_at)}${run.finished_at ? `\nfinished ${absTime(run.finished_at)}` : ""}`}
          >
            {runDuration(run)}
          </span>
        )}
        <div style={{ flex: 1 }} />
        <LiveToggle status={conn} onRefresh={refetch} />
      </header>

      {(error ?? (logs && tail.error)) && (
        <p style={{ color: "var(--red)", padding: "8px 24px", margin: 0 }} role="alert">
          {error ?? tail.error}
        </p>
      )}

      <div style={{ flex: 1, minHeight: 0, display: "flex" }}>
        <JobsNav
          heading={ci ? "Jobs" : "Tasks"}
          rows={rows}
          nodes={graph?.nodes ?? []}
          selected={selected}
          onSelect={select}
          outline={<StepOutline log={log} />}
        />
        <main style={{ flex: 1, minWidth: 0, display: "flex", flexDirection: "column" }}>
          <div className="dy-jobhead">
            {node ? (
              <>
                <span className="dy-dot" style={{ background: statusColor(status ?? "pending"), flex: "none" }} />
                <strong className="dy-jobhead-name" title={node.name}>
                  {node.name}
                </strong>
                <span style={{ color: statusColor(status ?? "pending"), fontSize: 13, whiteSpace: "nowrap" }}>
                  {statusLabel(status ?? "pending")}
                </span>
                {logs && earlier > 0 && (
                  <AttemptPicker
                    current={logs.attempt}
                    currentStatus={status ?? logs.status}
                    earlier={earlier}
                    viewing={viewAttempt}
                    open={attemptsOpen}
                    onOpenChange={setAttemptsOpen}
                    attempts={attempts}
                    onPick={pickAttempt}
                  />
                )}
                <span className="dy-jobhead-meta">
                  {[
                    logs && earlier < 1 && <span key="attempt">attempt {logs.attempt}</span>,
                    // How long it took, once it has: while it runs, "tailing"
                    // beside this says so. Of the current attempt only.
                    !past && logs?.started_at && logs.finished_at && (
                      <span key="took" title={`started ${absTime(logs.started_at)}\nfinished ${absTime(logs.finished_at)}`}>
                        {duration(logs.started_at, logs.finished_at)}
                      </span>
                    ),
                    node.cache_hit && (
                      <span key="cached" title="Served from the memoization cache">
                        ⚡ cached
                      </span>
                    ),
                  ]
                    .filter(Boolean)
                    .flatMap((part, i) => (i ? [" · ", part] : [part]))}
                </span>
                {running && !past && (
                  <span style={{ color: "var(--blue)", fontSize: 11.5, display: "inline-flex", alignItems: "center", gap: 5 }}>
                    <span className="dy-dot dy-dot-sm" style={{ background: "var(--blue)" }} />
                    tailing
                  </span>
                )}
                <div style={{ flex: 1 }} />
                <span style={{ display: "inline-flex", gap: 6, flexWrap: "wrap" }}>
                  <TaskActions
                    runId={id}
                    task={{ task_id: node.id, name: node.name, status: node.status }}
                    onDone={refetch}
                    onError={setError}
                  />
                </span>
              </>
            ) : (
              <span style={{ color: "var(--dim)" }}>{graph ? "This run has no jobs yet." : "Loading…"}</span>
            )}
          </div>
          {past && (
            <div className="dy-attempt-note" role="status">
              <span aria-hidden style={{ color: "var(--blue)" }}>
                ⟳
              </span>
              {shown ? (
                <>
                  <span>
                    An earlier attempt: <strong className="mono">#{shown.attempt}</strong> of{" "}
                    {attempts.data?.current_attempt ?? logs?.attempt}
                  </span>
                  <span style={{ color: attemptReads(shown).color }}>{attemptReads(shown).label}</span>
                  <span style={{ color: "var(--dim)" }} title={absTime(shown.finished_at)}>
                    finished {timeAgo(shown.finished_at)}
                  </span>
                  {shown.retention_truncated && (
                    <span style={{ color: "var(--amber)" }} title="DAGRON_ATTEMPT_LOG_BYTES">
                      only its end was kept: line 1 is where the kept part starts
                    </span>
                  )}
                </>
              ) : (
                <span>An earlier attempt: #{viewAttempt}</span>
              )}
              <button type="button" className="dy-pill" style={{ cursor: "pointer", marginLeft: "auto" }} onClick={() => pickAttempt(null)}>
                Back to the current attempt
              </button>
            </div>
          )}
          <JobLog
            log={log}
            findRef={findRef}
            fileName={`${run?.name ?? id.slice(0, 8)}-${node?.name ?? "task"}${past ? `-attempt-${viewAttempt}` : ""}.log`.replace(
              /[^\w.-]+/g,
              "_",
            )}
            empty={
              past ? (
                attempts.error ? (
                  <span style={{ color: "var(--red)" }}>{attempts.error}</span>
                ) : !shown ? (
                  "Loading the attempt…"
                ) : (
                  "This attempt wrote no output."
                )
              ) : tail.error ? (
                <span style={{ color: "var(--red)" }}>{tail.error}</span>
              ) : !node ? null : !logs ? (
                "Loading…"
              ) : status === "pending" || status === "ready" ? (
                "This job has not started yet."
              ) : running ? (
                "Waiting for the job's first output…"
              ) : (
                "This job wrote no output."
              )
            }
          />
        </main>
      </div>
    </div>
  );
}
