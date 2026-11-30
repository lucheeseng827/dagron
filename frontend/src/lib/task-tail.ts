"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { getTaskLogs } from "@/lib/dagron-api";
import { subscribeTaskLog } from "@/lib/dagron-stream";
import { follow, shown, startFollow, type FollowState } from "@/lib/log-follow";
import { EMPTY_FILTER, type LogFilterState } from "@/lib/log-filter";
import type { LogLine, TaskLogs } from "@/types/dagron";

const TAIL_INTERVAL_MS = 2000;

export interface TaskTail {
  logs: TaskLogs | null;
  /// The output so far: the whole of it unfiltered, the matching text with a
  /// filter set.
  output: string;
  /// Filtered lines; empty without a filter.
  lines: LogLine[];
  /// Running totals over every slice fetched so far. The server reports these
  /// per slice; a tailing pane needs them for the whole task, or the summary
  /// would reset to "0 of 12 lines" on each poll.
  seen: { total: number; matched: number; truncated: boolean };
  error: string | null;
}

/// One task's log, tailed live: after the initial full fetch, output past
/// `next_offset` is polled and appended until the task is terminal (`eof`) —
/// no full-refetch flicker. Shared by the task drawer and the full-page log
/// so the two can't drift into tailing differently.
///
/// With a filter set, the server applies it *inside* each tailed slice, so the
/// tail keeps working: only matching new lines are appended, while
/// `next_offset` still advances over the raw text. Changing the filter
/// restarts from offset 0 — the earlier slices were filtered under the old
/// predicate, and re-deriving them client-side would need the raw output the
/// filter exists to avoid fetching.
///
/// `epoch` restarts the tail when it changes: a caller that knows the task
/// went round again (its attempt moved) passes it, since a tail that reached
/// `eof` has stopped polling and would never see the new attempt's output.
///
/// `follow` reads a running task's new output as it is written, from its log
/// stream (`…/logs/stream`), in place of a poll every two seconds: a line
/// shows when it is written, and nothing is asked while nothing is written.
/// Only unfiltered: a filtered tail polls as before. Where the stream will
/// not open (refused, as a 4xx), it polls too. See `log-follow.ts` for how
/// the read text and the streamed one are kept without a seam.
export function useTaskLogTail(
  runId: string,
  taskId: string | null,
  filter: LogFilterState,
  epoch?: string | number,
  opts: { follow?: boolean } = {},
): TaskTail {
  const [logs, setLogs] = useState<TaskLogs | null>(null);
  const [output, setOutput] = useState("");
  const [lines, setLines] = useState<LogLine[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [seen, setSeen] = useState({ total: 0, matched: 0, truncated: false });
  // Tail cursor lives in a ref so the poll interval reads the latest value.
  const offsetRef = useRef(0);
  // Re-key the fetch effect on the filter's serialized form: a new object with
  // the same fields must not restart the tail.
  const filterKey = useMemo(() => JSON.stringify(filter), [filter]);
  const following = !!opts.follow && filterKey === JSON.stringify(EMPTY_FILTER);

  useEffect(() => {
    if (!taskId) {
      setLogs(null);
      return;
    }
    let live = true;
    let timer: ReturnType<typeof setInterval> | null = null;
    let unsubscribe: (() => void) | null = null;
    // In-flight guard: if a poll outlives the 2s interval (slow endpoint), the
    // next tick must not start a second fetch from the same offset — two
    // concurrent reads of the same delta would append duplicated output.
    let inFlight = false;
    // Drop the previous task's logs immediately so stale status/output/actions
    // (and a misdirected retry) can't show while the new fetch is in flight.
    setLogs(null);
    setOutput("");
    setLines([]);
    setSeen({ total: 0, matched: 0, truncated: false });
    setError(null);
    offsetRef.current = 0;

    const stop = () => {
      if (timer) clearInterval(timer);
      timer = null;
      unsubscribe?.();
      unsubscribe = null;
    };

    const applyFull = (l: TaskLogs) => {
      setLogs(l);
      setOutput(l.output ?? "");
      setLines(l.lines ?? []);
      setSeen({ total: l.total, matched: l.matched, truncated: l.truncated });
      offsetRef.current = l.next_offset;
    };

    const poll = async () => {
      if (inFlight) return;
      inFlight = true;
      try {
        const l = await getTaskLogs(runId, taskId, offsetRef.current, filter);
        if (!live) return;
        if (l.next_offset < offsetRef.current) {
          // Output shrank — the task was retried/cleared and restarted from
          // scratch. Resync with a full fetch instead of appending garbage.
          const fresh = await getTaskLogs(runId, taskId, undefined, filter);
          if (!live) return;
          applyFull(fresh);
        } else {
          setLogs((prev) => (prev ? { ...prev, ...l, output: prev.output } : l));
          if (l.output) setOutput((o) => o + l.output);
          if (l.lines?.length) setLines((prev) => [...prev, ...l.lines!]);
          setSeen((s) => ({
            total: s.total + l.total,
            matched: s.matched + l.matched,
            truncated: s.truncated || l.truncated,
          }));
          offsetRef.current = l.next_offset;
        }
        if (l.eof) stop();
      } catch (e) {
        if (live) setError(String(e));
        stop();
      } finally {
        inFlight = false;
      }
    };

    // The log read whole, then polled from where it ends until the task's
    // log is over: where a follow ended, or could not go on.
    // A read that fails is tried again, backed off to 30 s, while the view is
    // open: the log is not left frozen once the API is back.
    const readThenPoll = (tries = 0) => {
      getTaskLogs(runId, taskId, undefined, filter)
        .then((l) => {
          if (!live) return;
          setError(null);
          applyFull(l);
          if (!l.eof && !timer) timer = setInterval(poll, TAIL_INTERVAL_MS);
        })
        .catch((e) => {
          if (!live) return;
          setError(String(e));
          setTimeout(() => live && readThenPoll(tries + 1), Math.min(30_000, TAIL_INTERVAL_MS * 2 ** tries));
        });
    };

    // The log followed by its stream: what was read, then the stream's text
    // once it has caught up with it. At the writing's end, one more read
    // gives the task's status and the counts of what it printed.
    const followStream = (read: string, attempt?: number) => {
      let state: FollowState = startFollow(read, attempt);
      // One render a frame, however many pieces the frame brought: a log
      // replayed from its start comes in many.
      let frame: number | null = null;
      const show = () => {
        if (frame != null) return;
        frame = requestAnimationFrame(() => {
          frame = null;
          if (live) setOutput(shown(state));
        });
      };
      // At the stream's end, what it showed is put up at once and no frame
      // is left to put it up again over the read that follows.
      const settle = () => {
        if (frame != null) cancelAnimationFrame(frame);
        frame = null;
        if (live) setOutput(shown(state));
      };
      unsubscribe = subscribeTaskLog(runId, taskId, {
        onStart: (d) => {
          state = follow(state, { kind: "start", why: d.why, attempt: d.attempt });
          show();
        },
        onLog: (d) => {
          if (typeof d.text !== "string" || !d.text) return;
          state = follow(state, { kind: "log", text: d.text });
          show();
        },
        onEnd: () => {
          settle();
          unsubscribe?.();
          unsubscribe = null;
          readThenPoll();
        },
        onRefused: () => {
          if (!live) return;
          unsubscribe = null;
          settle();
          // The read is taken again before polling from its end: what the
          // stream showed (or a new attempt it began) is not the read's.
          readThenPoll();
        },
      });
    };

    getTaskLogs(runId, taskId, undefined, filter)
      .then((l) => {
        if (!live) return;
        applyFull(l);
        if (l.eof) return;
        if (following) followStream(l.output ?? "", l.attempt);
        else timer = setInterval(poll, TAIL_INTERVAL_MS);
      })
      .catch((e) => live && setError(String(e)));

    return () => {
      live = false;
      stop();
    };
    // `filter` is covered by `filterKey`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [runId, taskId, filterKey, epoch, following]);

  return { logs, output, lines, seen, error };
}
