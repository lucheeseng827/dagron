"use client";

import { memo, useCallback, useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { CiReport, TONE } from "@/components/ci/CiLogView";
import { hasCiReport, hasCiSteps, parseCiLog, stepReads, type CiStep } from "@/lib/ci-log";
import {
  HITS_MAX,
  commandLevel,
  findHits,
  findPattern,
  firstFailed,
  groupKey,
  lineHash,
  logSections,
  openByDefault,
  parseLineHash,
  reveal,
  sectionGroups,
  targetSection,
  type LineRange,
  type LogHit,
  type LogSection,
  type Target,
} from "@/lib/job-log";
import { groupOf, shownLines, type GroupMark } from "@/lib/log-groups";

/// Lines drawn per block. A block off screen is skipped by the browser
/// (`content-visibility: auto`), so a log of fifty thousand lines costs about
/// what the screenful in view costs — without a virtual list's own scroll
/// arithmetic to get wrong, and with every line still in the page for the
/// browser's own find and for a link to land on.
const CHUNK = 200;
/// A line's height unwrapped, in px: what a skipped block is taken to measure.
const LINE_PX = 18;
/// Within this of the bottom, the view follows a running job's new output.
const FOLLOW_PX = 80;

const WRAP_KEY = "dagron.jobLog.wrap";
const NONE: Record<string, boolean> = {};
const NO_HITS: LogHit[] = [];
const NO_GROUPS = new Set<string>();
const NO_MARKS: GroupMark[] = [];

export interface JobLogInput {
  /// Whose log it is. What the reader opened, and where the view was put
  /// when the log came in, are each task's own.
  taskKey: string;
  output: string;
  /// Its task is still running: a step with no end is running, not cut off.
  running: boolean;
  failed: boolean;
  /// This task's first fetch has answered, so where to put the view can be
  /// decided.
  loaded: boolean;
}

export type JobLogState = ReturnType<typeof useJobLog>;

/// The full-page log's state: the sections drawn, which are open, a find in
/// them, the lines a link names, and the ways around the log — to a step, a
/// hit, a line, the failure, either end. One object, because the steps in
/// the sidebar and the log beside them read and move the same view.
export function useJobLog({ taskKey, output, running, failed, loaded }: JobLogInput) {
  const paneRef = useRef<HTMLDivElement | null>(null);
  const ci = useMemo(() => hasCiSteps(output), [output]);
  const parsed = useMemo(() => (ci ? parseCiLog(output) : null), [ci, output]);
  const [raw, setRaw] = useState(false);
  const sections = useMemo(() => logSections(output, raw ? null : parsed), [output, raw, parsed]);
  // A step's `::group::` lines fold, as on the run page's Logs tab. Not in
  // the raw log, which is the log as it was written.
  const groups = useMemo(
    () => (raw ? sections.map((s) => s.lines.map((): GroupMark => ({}))) : sectionGroups(sections)),
    [sections, raw],
  );

  // Wrapped unless this browser was told otherwise: a long line read across
  // a scrollbar is a line read in pieces.
  const [wrap, setWrapState] = useState(true);
  useEffect(() => {
    try {
      setWrapState(window.localStorage.getItem(WRAP_KEY) !== "0");
    } catch {
      /* storage unavailable — wrapped */
    }
  }, []);
  const setWrap = useCallback((on: boolean) => {
    setWrapState(on);
    try {
      window.localStorage.setItem(WRAP_KEY, on ? "1" : "0");
    } catch {
      /* storage unavailable — not kept */
    }
  }, []);
  const [help, setHelp] = useState(false);

  // What the reader opened or closed, by section key (`s<i>`) or group key
  // (`g<line>`), for this task alone: the next job's step 2 is not this one's.
  const [chosen, setChosen] = useState({ task: taskKey, open: NONE });
  const opened = chosen.task === taskKey ? chosen.open : NONE;
  const setOpen = useCallback(
    (keys: string[], value: boolean) =>
      setChosen((c) => {
        const open = { ...(c.task === taskKey ? c.open : NONE) };
        for (const k of keys) open[k] = value;
        return { task: taskKey, open };
      }),
    [taskKey],
  );

  // ── find ──
  // In the browser, over the log already here: unlike the filter, which the
  // server applies so as not to fetch what it drops, this hides nothing, and
  // only says where the text is.
  const [query, setQuery] = useState("");
  const [caseSensitive, setCaseSensitive] = useState(false);
  const [regex, setRegex] = useState(false);
  const deferred = useDeferredValue(query);
  const pattern = useMemo(() => findPattern(deferred, { caseSensitive, regex }), [deferred, caseSensitive, regex]);
  const found = useMemo(() => {
    if (!(pattern instanceof RegExp)) return { hits: NO_HITS, capped: false };
    // Only what is drawn is a hit: not an `::endgroup::` line, and not the
    // `::group::` before a group's title. Refused before the cap is counted,
    // so they take no place of a hit that is drawn.
    return findHits(sections, pattern, HITS_MAX, (h) => {
      const m = groups[h.section]?.[h.line];
      return !m?.end && !(m?.header && h.at < m.header.at);
    });
  }, [pattern, sections, groups]);
  const bySection = useMemo(() => {
    const m = new Map<number, LogHit[]>();
    for (const h of found.hits) {
      const list = m.get(h.section);
      if (list) list.push(h);
      else m.set(h.section, [h]);
    }
    return m;
  }, [found]);
  // The groups a hit is in, which are open until the reader folds them, as a
  // step with a hit is.
  const hitGroups = useMemo(() => {
    if (!found.hits.length) return NO_GROUPS;
    const keys = new Set<string>();
    for (const h of found.hits) {
      const header = groupOf(groups[h.section] ?? [], h.line);
      if (header >= 0) keys.add(groupKey(sections[h.section], header));
    }
    return keys;
  }, [found, groups, sections]);
  const [current, setCurrent] = useState(0);
  const hit = found.hits.length ? found.hits[Math.min(current, found.hits.length - 1)] : null;

  /// Whether section `i` is drawn open: as the reader left it, else open
  /// where it failed or holds a hit.
  const isOpen = useCallback(
    (i: number) => {
      const s = sections[i];
      return opened[s.key] ?? (openByDefault(s, running) || bySection.has(i));
    },
    [sections, opened, running, bySection],
  );
  /// Whether the group of key `key` is unfolded: as the reader left it, else
  /// where a hit is in it. Folded otherwise, as GitHub folds them.
  const isGroupOpen = useCallback((key: string) => opened[key] ?? hitGroups.has(key), [opened, hitGroups]);

  // ── moving the view ──
  // A move is asked for here and made once the sections it opens are drawn:
  // a line in a closed step is not in the page until the step is open.
  const [target, setTarget] = useState<Target | null>(null);
  // Which section the top of the view is in, for the outline to mark and for
  // `[`/`]` to step from — or, after a move to a line or a step, that one's
  // section until the reader scrolls: a line is moved to the view's middle,
  // and the step above it may still have the top.
  const [spy, setSpyState] = useState<{ section: number; past: boolean }>({ section: -1, past: false });
  const spyNow = useRef(spy);
  const setSpy = useCallback((next: { section: number; past: boolean }) => {
    spyNow.current = next;
    setSpyState((s) => (s.section === next.section && s.past === next.past ? s : next));
  }, []);
  const readSpy = useCallback(() => {
    const pane = paneRef.current;
    if (!pane) return { section: -1, past: false };
    const top = pane.getBoundingClientRect().top;
    let section = -1;
    let past = false;
    for (const el of pane.querySelectorAll<HTMLElement>("[data-section]")) {
      const d = el.getBoundingClientRect().top - top;
      if (d > 1) break;
      section = Number(el.dataset.section);
      past = d < -1;
    }
    return { section, past };
  }, []);
  const held = useRef(false);
  const moving = useRef(false);
  const sectionsNow = useRef(sections);
  sectionsNow.current = sections;
  useEffect(() => {
    const pane = paneRef.current;
    if (!target || !pane) return;
    const to = targetSection(sectionsNow.current, target);
    held.current = to != null;
    if (to != null) setSpy({ section: to, past: false });
    moving.current = true;
    // A block not drawn yet is taken to be one row a line; drawn, wrapped
    // lines make it taller, and what was scrolled to moves. So the move is
    // made again each frame until the log has held still for a few — a block
    // scrolled into view is drawn a frame or two after, not at once — or
    // until enough frames have gone by: a running job's log may never hold.
    let raf = 0;
    let frames = 0;
    let still = 0;
    let height = -1;
    const move = () => {
      if (target.kind === "edge") pane.scrollTop = target.end ? pane.scrollHeight : 0;
      else {
        const el =
          target.kind === "line"
            ? pane.querySelector<HTMLElement>(`[data-n="${target.n}"]`)
            : pane.querySelector<HTMLElement>(`[data-section="${target.index}"]`);
        el?.scrollIntoView({ block: target.kind === "line" ? target.block : "start" });
      }
      still = pane.scrollHeight === height ? still + 1 : 0;
      height = pane.scrollHeight;
      if (still < 3 && frames++ < 30) raf = requestAnimationFrame(move);
      // The scroll the last move made is told a frame after it: the reader's
      // own scrolling starts after that. A move to an end names no section,
      // so the outline reads the view it left.
      else
        raf = requestAnimationFrame(() => {
          moving.current = false;
          if (!held.current) setSpy(readSpy());
        });
    };
    move();
    return () => {
      cancelAnimationFrame(raf);
      moving.current = false;
    };
  }, [target, setSpy, readSpy]);

  /// Bring line `n` into view, opening its step and the group it is in. A
  /// line the steps do not show (one of the runner's own) is in the raw log,
  /// so that is shown instead.
  const revealLine = useCallback(
    (n: number, block: ScrollLogicalPosition = "center") => {
      const at = reveal(sections, groups, n);
      if (at) setOpen(at.open, true);
      else if (!raw) setRaw(true);
      else return false;
      setTarget({ kind: "line", n: at?.n ?? n, block });
      return true;
    },
    [sections, groups, raw, setOpen],
  );

  const jumpToSection = useCallback(
    (i: number) => {
      if (!sections[i]) return;
      setOpen([sections[i].key], true);
      setTarget({ kind: "section", index: i });
    },
    [sections, setOpen],
  );

  /// A step by its place among the log's segments, in either view: its
  /// section by step, the runner's line that started it raw.
  const jumpToStep = useCallback(
    (segment: number, step: CiStep) => (raw ? revealLine(step.at, "start") : jumpToSection(segment)),
    [raw, revealLine, jumpToSection],
  );

  /// The end of the first step that failed, where what failed it usually is;
  /// in a log that is not by step, the end of the log.
  const jumpToFailure = useCallback(() => {
    const i = firstFailed(sections, running);
    if (i < 0) {
      if (failed) setTarget({ kind: "edge", end: true });
      return;
    }
    const s = sections[i];
    if (s.ns.length) revealLine(s.ns[s.ns.length - 1], "end");
    else jumpToSection(i);
  }, [sections, running, failed, revealLine, jumpToSection]);

  const toEdge = useCallback((end: boolean) => setTarget({ kind: "edge", end }), []);

  const stuck = useRef(true);
  const frame = useRef(0);
  const onScroll = useCallback(() => {
    const pane = paneRef.current;
    if (pane) stuck.current = pane.scrollHeight - pane.scrollTop - pane.clientHeight < FOLLOW_PX;
    // A move's own scrolling keeps the section it moved to.
    if (moving.current || frame.current) return;
    frame.current = requestAnimationFrame(() => {
      frame.current = 0;
      if (moving.current) return;
      held.current = false;
      setSpy(readSpy());
    });
  }, [readSpy, setSpy]);
  useEffect(() => () => cancelAnimationFrame(frame.current), []);

  /// The next step, or the previous one — or the top of this one, where the
  /// view is part way down it.
  const jumpStep = useCallback(
    (dir: 1 | -1) => {
      const { section, past } = held.current ? spyNow.current : readSpy();
      const steps = sections.flatMap((s, i) => (s.step ? [i] : []));
      const next =
        dir > 0
          ? steps.find((i) => i > section)
          : past && sections[section]?.step
            ? section
            : steps.filter((i) => i < section).pop();
      if (next != null) jumpToSection(next);
    },
    [sections, readSpy, jumpToSection],
  );

  const goToHit = useCallback(
    (index: number) => {
      const h = found.hits[index];
      if (!h) return;
      setCurrent(index);
      revealLine(sections[h.section].ns[h.line], "center");
    },
    [found, sections, revealLine],
  );
  const stepHit = useCallback(
    (dir: 1 | -1) => {
      const n = found.hits.length;
      if (n) goToHit((Math.min(current, n - 1) + dir + n) % n);
    },
    [found, current, goToHit],
  );
  // A new find goes to its first hit. Not on a new poll of a running job:
  // hits it adds come after the ones being read.
  const latestGoToHit = useRef(goToHit);
  latestGoToHit.current = goToHit;
  useEffect(() => {
    setCurrent(0);
    latestGoToHit.current(0);
  }, [pattern, raw]);
  // Another job's hits count from its first; where its view starts is the
  // placing below's to say, so this does not move it.
  useEffect(() => setCurrent(0), [taskKey]);

  // ── a link to lines ──
  const [selection, setSelection] = useState<LineRange | null>(null);
  const anchor = useRef<number | null>(null);
  useEffect(() => {
    const sel = parseLineHash(window.location.hash);
    setSelection(sel);
    anchor.current = sel?.from ?? null;
  }, [taskKey]);
  /// Mark line `n`, or with shift from the line marked first to `n`, and name
  /// it in the URL's hash so the address is a link to it.
  const selectLine = useCallback((n: number, extend: boolean) => {
    const from = extend && anchor.current != null ? anchor.current : n;
    if (!extend) anchor.current = n;
    const range = { from: Math.min(from, n), to: Math.max(from, n) };
    setSelection(range);
    const url = new URL(window.location.href);
    url.hash = lineHash(range);
    window.history.replaceState(null, "", url.toString());
  }, []);

  // Where the view starts, once per task, when its log first comes in: the
  // lines a link names; else a failed job's failure; else a running job's
  // newest output; else the top.
  const placed = useRef<string | null>(null);
  useEffect(() => {
    if (!loaded || placed.current === taskKey) return;
    placed.current = taskKey;
    const sel = parseLineHash(window.location.hash);
    if (sel && revealLine(sel.from)) return;
    if (failed) jumpToFailure();
    else toEdge(running);
    // Once per task: the moves it makes are read as they are at that moment.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [loaded, taskKey]);

  // Follow a running job's new output, while the reader is at the bottom.
  useEffect(() => {
    const pane = paneRef.current;
    if (pane && running && stuck.current) pane.scrollTop = pane.scrollHeight;
  }, [output, running]);

  const steps = sections.some((s) => s.step != null);
  return {
    paneRef,
    onScroll,
    output,
    parsed,
    sections,
    groups,
    running,
    failed,
    ci,
    raw,
    setRaw,
    wrap,
    setWrap,
    help,
    setHelp,
    isOpen,
    isGroupOpen,
    setOpen,
    /// Every step open, or not: what "expand all" would change.
    allOpen: !steps || sections.every((s, i) => s.step == null || isOpen(i)),
    setAll: (open: boolean) =>
      setOpen(
        sections.flatMap((s) => (s.step ? [s.key] : [])),
        open,
      ),
    find: {
      query,
      setQuery,
      caseSensitive,
      setCaseSensitive,
      regex,
      setRegex,
      invalid: pattern === "invalid",
      hits: found.hits,
      capped: found.capped,
      current: hit ? Math.min(current, found.hits.length - 1) : -1,
      hit,
      step: stepHit,
    },
    bySection,
    spy: spy.section,
    selection,
    selectLine,
    revealLine,
    jumpToSection,
    jumpToStep,
    jumpToFailure,
    hasFailure: firstFailed(sections, running) >= 0 || failed,
    jumpStep,
    toEdge,
  };
}

// ── the log ──────────────────────────────────────────────────────────────────

export default function JobLog({
  log,
  findRef,
  fileName,
  empty,
}: {
  log: JobLogState;
  findRef: React.RefObject<HTMLInputElement | null>;
  /// What a download of the log is called.
  fileName: string;
  /// Said in place of the log while there is none.
  empty: React.ReactNode;
}) {
  const { sections, find } = log;
  const toggle = log.setOpen;
  const onLine = log.selectLine;
  const report = log.parsed && !log.raw && hasCiReport(log.parsed) ? log.parsed : null;
  return (
    <div style={{ flex: 1, minHeight: 0, display: "flex", flexDirection: "column", position: "relative" }}>
      <Toolbar log={log} findRef={findRef} fileName={fileName} />
      {log.help && <KeysHelp onClose={() => log.setHelp(false)} />}
      <div
        ref={log.paneRef}
        onScroll={log.onScroll}
        className="dy-log"
        data-wrap={log.wrap ? "on" : "off"}
        // A region, not role="log": that is a live region, and a screen reader
        // reading out each poll of a build log is noise. Focusable, so the
        // keyboard scrolls it.
        role="region"
        aria-label="Log"
        tabIndex={0}
      >
        {sections.length === 0 ? (
          <div className="dy-log-empty">{empty}</div>
        ) : (
          <>
            {report && (
              <div className="dy-log-report">
                <CiReport log={report} />
              </div>
            )}
            {sections.map((s, i) => (
              <Section
                key={s.key}
                section={s}
                index={i}
                marks={log.groups[i] ?? NO_MARKS}
                open={log.isOpen(i)}
                isGroupOpen={log.isGroupOpen}
                running={log.running}
                hits={log.bySection.get(i)}
                hit={find.hit?.section === i ? find.hit : null}
                selection={log.selection}
                onToggle={toggle}
                onLine={onLine}
              />
            ))}
          </>
        )}
      </div>
    </div>
  );
}

function Toolbar({
  log,
  findRef,
  fileName,
}: {
  log: JobLogState;
  findRef: React.RefObject<HTMLInputElement | null>;
  fileName: string;
}) {
  const { find } = log;
  const count = find.invalid
    ? "invalid pattern"
    : find.query === ""
      ? ""
      : find.hits.length === 0
        ? "no matches"
        : `${(find.current + 1).toLocaleString()} of ${find.hits.length.toLocaleString()}${find.capped ? "+" : ""}`;
  return (
    <div className="dy-logbar">
      <div className="dy-logfind" role="search">
        <span aria-hidden style={{ color: "var(--dim)" }}>
          ⌕
        </span>
        <input
          ref={findRef}
          value={find.query}
          onChange={(e) => find.setQuery(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              find.step(e.shiftKey ? -1 : 1);
            } else if (e.key === "Escape") {
              e.preventDefault();
              if (find.query) find.setQuery("");
              else e.currentTarget.blur();
            }
          }}
          placeholder="Find in log…"
          aria-label="Find in log"
          title="Find in this log ( / ) — Enter for the next match, Shift+Enter for the one before"
          spellCheck={false}
          aria-invalid={find.invalid || undefined}
        />
        {count && (
          <span
            className="mono"
            role="status"
            style={{ fontSize: 11, color: find.invalid ? "var(--amber)" : "var(--dim)", whiteSpace: "nowrap" }}
            title={find.capped ? "Only the first matches are marked" : undefined}
          >
            {count}
          </span>
        )}
        <button
          type="button"
          className="dy-logfind-btn"
          onClick={() => find.step(-1)}
          disabled={!find.hits.length}
          title="Previous match (Shift+Enter)"
          aria-label="Previous match"
        >
          ↑
        </button>
        <button
          type="button"
          className="dy-logfind-btn"
          onClick={() => find.step(1)}
          disabled={!find.hits.length}
          title="Next match (Enter)"
          aria-label="Next match"
        >
          ↓
        </button>
        <button
          type="button"
          className="dy-logfind-btn"
          aria-pressed={find.caseSensitive}
          onClick={() => find.setCaseSensitive(!find.caseSensitive)}
          title="Match case"
        >
          Aa
        </button>
        <button
          type="button"
          className="dy-logfind-btn mono"
          aria-pressed={find.regex}
          onClick={() => find.setRegex(!find.regex)}
          title="Regular expression"
        >
          .*
        </button>
      </div>

      {log.ci && (
        <div className="dy-seg" role="group" aria-label="Show the log">
          {(["steps", "raw"] as const).map((v) => (
            <button
              key={v}
              type="button"
              aria-pressed={log.raw === (v === "raw")}
              onClick={() => log.setRaw(v === "raw")}
              title={
                v === "raw"
                  ? "The log as it was written, the step runner's own lines among it"
                  : "The log by step, with what the job said of its tests"
              }
            >
              {v === "raw" ? "Raw" : "By step"}
            </button>
          ))}
        </div>
      )}

      <div style={{ flex: 1 }} />

      {log.hasFailure && (
        <button type="button" className="dy-pill" style={{ cursor: "pointer", color: "var(--red)" }} onClick={log.jumpToFailure} title="The end of the first step that failed ( e )">
          ✕ Failure
        </button>
      )}
      {log.ci && !log.raw && (
        <button
          type="button"
          className="dy-pill"
          style={{ cursor: "pointer" }}
          onClick={() => log.setAll(!log.allOpen)}
          title={log.allOpen ? "Close every step" : "Open every step"}
        >
          {log.allOpen ? "Collapse all" : "Expand all"}
        </button>
      )}
      <button
        type="button"
        className={`dy-pill ${log.wrap ? "dy-pill-active" : ""}`}
        style={{ cursor: "pointer" }}
        aria-pressed={log.wrap}
        onClick={() => log.setWrap(!log.wrap)}
        title="Wrap long lines ( w )"
      >
        Wrap
      </button>
      <button type="button" className="dy-iconbtn" onClick={() => log.toEdge(false)} title="Top ( g )" aria-label="Top">
        <Glyph d="M5 4h14M12 20V9m-5 5 5-5 5 5" />
      </button>
      <button type="button" className="dy-iconbtn" onClick={() => log.toEdge(true)} title="Bottom ( G )" aria-label="Bottom">
        <Glyph d="M5 20h14M12 4v11m-5-5 5 5 5-5" />
      </button>
      <button
        type="button"
        className="dy-iconbtn"
        onClick={() => download(log.output, fileName)}
        disabled={log.output === ""}
        title="Download the log as it was written"
        aria-label="Download the log"
      >
        <Glyph d="M12 3v12m-5-5 5 5 5-5M4 17v3h16v-3" />
      </button>
      <button
        type="button"
        className={`dy-iconbtn ${log.help ? "dy-iconbtn-on" : ""}`}
        onClick={() => log.setHelp(!log.help)}
        title="Keyboard shortcuts ( ? )"
        aria-label="Keyboard shortcuts"
        aria-expanded={log.help}
      >
        ?
      </button>
    </div>
  );
}

const KEYS: [string, string][] = [
  ["/", "Find in the log"],
  ["Enter · Shift+Enter", "Next · previous match"],
  ["n · N", "Next · previous match"],
  ["j · k", "Next · previous job"],
  ["] · [", "Next · previous step"],
  ["e", "The failure"],
  ["g · G", "Top · bottom"],
  ["w", "Wrap long lines"],
  ["r", "By step · raw"],
  ["Click a line number", "Link to the line; Shift-click for a range"],
  ["Esc", "Leave the find box"],
];

function KeysHelp({ onClose }: { onClose: () => void }) {
  return (
    <div className="dy-loghelp" role="dialog" aria-label="Keyboard shortcuts">
      <div style={{ display: "flex", alignItems: "center", marginBottom: 6 }}>
        <strong style={{ fontSize: 12.5 }}>Keyboard</strong>
        <button type="button" onClick={onClose} className="dy-logfind-btn" style={{ marginLeft: "auto" }} aria-label="Close">
          ✕
        </button>
      </div>
      <dl>
        {KEYS.map(([k, what]) => (
          <div key={k}>
            <dt>
              <kbd className="dy-kbd">{k}</kbd>
            </dt>
            <dd>{what}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

function Glyph({ d }: { d: string }) {
  return (
    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
      <path d={d} />
    </svg>
  );
}

function download(text: string, name: string) {
  const url = URL.createObjectURL(new Blob([text], { type: "text/plain;charset=utf-8" }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ── a section ────────────────────────────────────────────────────────────────

const Section = memo(function Section({
  section,
  index,
  marks,
  open,
  isGroupOpen,
  running,
  hits,
  hit,
  selection,
  onToggle,
  onLine,
}: {
  section: LogSection;
  index: number;
  /// Its lines' places among its `::group::`s, a mark to a line.
  marks: GroupMark[];
  open: boolean;
  isGroupOpen: (key: string) => boolean;
  running: boolean;
  hits: LogHit[] | undefined;
  /// The hit being read, where it is in this section.
  hit: LogHit | null;
  selection: LineRange | null;
  onToggle: (keys: string[], open: boolean) => void;
  onLine: (n: number, extend: boolean) => void;
}) {
  const step = section.step;
  const reads = step ? stepReads(step, running) : null;
  const color = reads ? TONE[reads.tone] : undefined;
  // Whether the marked lines reach into this section: one that holds none of
  // them draws as if nothing were marked, and so is not drawn again.
  const ns = section.ns;
  const marked =
    selection && ns.length && selection.from <= ns[ns.length - 1] && selection.to >= ns[0] ? selection : null;
  const chunks: React.ReactNode[] = [];
  if (open) {
    // The lines drawn: not those of a folded group, nor an `::endgroup::`.
    const shown = shownLines(marks, (header) => isGroupOpen(groupKey(section, header)));
    const all = hits ?? NO_HITS;
    let h = 0;
    for (let from = 0; from < shown.length; from += CHUNK) {
      const idx = shown.slice(from, from + CHUNK);
      const first = idx[0];
      const last = idx[idx.length - 1];
      while (h < all.length && all[h].line < first) h++;
      const start = h;
      while (h < all.length && all[h].line <= last) h++;
      const mine = start === h ? NO_HITS : all.slice(start, h);
      const inChunk = hit && hit.line >= first && hit.line <= last;
      const sel = marked && marked.from <= ns[last] && marked.to >= ns[first];
      // Each header's size and whether it is open: what a fold changes.
      const folds = idx
        .flatMap((i) => {
          const head = marks[i]?.header;
          return head ? [`${i}:${head.size}:${isGroupOpen(groupKey(section, i)) ? 1 : 0}`] : [];
        })
        .join(",");
      chunks.push(
        <Chunk
          key={from}
          lines={section.lines}
          ns={ns}
          idx={idx}
          marks={marks}
          folds={folds}
          hits={mine}
          hitsSig={mine === NO_HITS ? "" : mine.map((x) => `${x.line}:${x.at}:${x.len}`).join(",")}
          hitLine={inChunk ? hit.line : -1}
          hitAt={inChunk ? hit.at : -1}
          selFrom={sel ? marked.from : -1}
          selTo={sel ? marked.to : -1}
          onLine={onLine}
          onFold={onToggle}
          isGroupOpen={isGroupOpen}
        />,
      );
    }
  }
  return (
    <section className="dy-log-sect" data-section={index}>
      {step && reads && (
        <button
          type="button"
          className="dy-log-stephead"
          aria-expanded={open}
          onClick={() => onToggle([section.key], !open)}
          title={open ? "Close this step" : "Open this step"}
          data-skipped={step.skipped ? "" : undefined}
        >
          <span aria-hidden style={{ color: "var(--dim)", width: 10, flex: "none" }}>
            {open ? "▾" : "▸"}
          </span>
          <span className="dy-dot dy-dot-sm" style={{ background: color, flex: "none" }} />
          <span className="dy-log-stepname">
            {step.n}. {step.name}
          </span>
          {hits && hits.length > 0 && (
            <span className="dy-log-stephits" title="Matches of the find in this step">
              {hits.length} found
            </span>
          )}
          <span className="dy-log-stepmeta">
            {step.skipped
              ? "did not run"
              : `${section.lines.length.toLocaleString()} ${section.lines.length === 1 ? "line" : "lines"}`}
          </span>
          <span style={{ color, whiteSpace: "nowrap", fontSize: 11.5 }}>{reads.label}</span>
        </button>
      )}
      {open && step && section.lines.length === 0 && (
        <div className="dy-log-none">{step.skipped ? "(did not run)" : "(no output)"}</div>
      )}
      {chunks}
    </section>
  );
});

interface ChunkProps {
  lines: string[];
  ns: number[];
  /// The lines it draws, by index, in order.
  idx: number[];
  marks: GroupMark[];
  /// Its group headers as text, each one's size and whether it is open.
  folds: string;
  hits: LogHit[];
  /// The hits as text: what tells one chunk's hits from another's, since a
  /// new poll hands every chunk a new array.
  hitsSig: string;
  hitLine: number;
  hitAt: number;
  selFrom: number;
  selTo: number;
  onLine: (n: number, extend: boolean) => void;
  onFold: (keys: string[], open: boolean) => void;
  /// Whether a group is unfolded, by its key. Not compared: `folds` says
  /// what it answers for this chunk's headers.
  isGroupOpen: (key: string) => boolean;
}

/// Whether a chunk would draw the same: each poll of a running job parses its
/// log afresh, and redrawing every line already read on each one would cost
/// the most where there is the most to read.
function sameChunk(a: ChunkProps, b: ChunkProps): boolean {
  if (
    a.idx.length !== b.idx.length ||
    a.folds !== b.folds ||
    a.hitsSig !== b.hitsSig ||
    a.hitLine !== b.hitLine ||
    a.hitAt !== b.hitAt ||
    a.selFrom !== b.selFrom ||
    a.selTo !== b.selTo ||
    a.onLine !== b.onLine ||
    a.onFold !== b.onFold
  )
    return false;
  for (let k = 0; k < a.idx.length; k++) {
    const i = a.idx[k];
    if (i !== b.idx[k] || a.lines[i] !== b.lines[i] || a.ns[i] !== b.ns[i]) return false;
  }
  return true;
}

/// `text` with the find's hits in it marked, from `offset` on: a group's
/// header draws its title, which starts past its `::group::`.
function marked(
  text: string,
  hits: LogHit[],
  line: number,
  hitLine: number,
  hitAt: number,
  offset = 0,
): React.ReactNode {
  const parts: React.ReactNode[] = [];
  let last = offset;
  for (const { at, len } of hits) {
    if (at < offset) continue;
    if (at > last) parts.push(text.slice(last, at));
    parts.push(
      <mark key={at} className={line === hitLine && at === hitAt ? "dy-log-hit dy-log-hit-cur" : "dy-log-hit"}>
        {text.slice(at, at + len)}
      </mark>,
    );
    last = at + len;
  }
  if (last < text.length) parts.push(text.slice(last));
  return parts;
}

const Chunk = memo(function Chunk({
  lines,
  ns,
  idx,
  marks,
  hits,
  hitLine,
  hitAt,
  selFrom,
  selTo,
  onLine,
  onFold,
  isGroupOpen,
}: ChunkProps) {
  const rows: React.ReactNode[] = [];
  let h = 0;
  for (const i of idx) {
    const n = ns[i];
    const text = lines[i];
    while (h < hits.length && hits[h].line < i) h++;
    const start = h;
    while (h < hits.length && hits[h].line === i) h++;
    const mine = hits.slice(start, h);
    const head = marks[i]?.header;
    const number = (
      <a
        className="dy-log-n"
        href={`#L${n}`}
        onClick={(e) => {
          e.preventDefault();
          onLine(n, e.shiftKey);
        }}
        title={`Line ${n} — click for a link to it, Shift-click for a range`}
      >
        {n}
      </a>
    );
    const sel = n >= selFrom && n <= selTo ? "" : undefined;
    if (head) {
      // A group's header: its title, folding the lines up to its end under it.
      const key = `g${n}`;
      const open = isGroupOpen(key);
      rows.push(
        <div key={n} className="dy-log-line dy-log-group" data-n={n} data-sel={sel}>
          {number}
          <button
            type="button"
            className="dy-log-text dy-log-fold"
            aria-expanded={open}
            onClick={() => onFold([key], !open)}
            title={open ? "Fold this group" : "Unfold this group"}
          >
            <span aria-hidden className="dy-log-foldmark">
              {open ? "▾" : "▸"}
            </span>
            <strong>{head.title ? marked(text, mine, i, hitLine, hitAt, head.at) : "group"}</strong>
            <span className="dy-log-foldsize">
              {" "}
              ({head.size.toLocaleString()} {head.size === 1 ? "line" : "lines"})
            </span>
          </button>
        </div>,
      );
      continue;
    }
    rows.push(
      <div key={n} className="dy-log-line" data-n={n} data-sel={sel} data-cmd={commandLevel(text) ?? undefined}>
        {number}
        <span className="dy-log-text">{mine.length ? marked(text, mine, i, hitLine, hitAt) : text || " "}</span>
      </div>,
    );
  }
  return (
    <div className="dy-log-chunk" style={{ containIntrinsicBlockSize: `auto ${idx.length * LINE_PX}px` }}>
      {rows}
    </div>
  );
}, sameChunk);

// ── the steps, for the sidebar ───────────────────────────────────────────────

/// The job's steps as a list to move by: each opens and goes to its step,
/// the one the view is in is marked, and each says what a find hit in it.
export function StepOutline({ log }: { log: JobLogState }) {
  const segments = log.parsed?.segments ?? [];
  if (!segments.some((s) => s.kind === "step")) return null;
  return (
    <ol className="dy-steps" aria-label="Steps">
      {segments.map((segment, i) => {
        if (segment.kind !== "step") return null;
        const step = segment.step;
        const reads = stepReads(step, log.running);
        const found = log.raw ? 0 : (log.bySection.get(i)?.length ?? 0);
        return (
          <li key={i}>
            <button
              type="button"
              onClick={() => log.jumpToStep(i, step)}
              aria-current={!log.raw && log.spy === i ? "step" : undefined}
              title={`${step.n}. ${step.name} — ${reads.label}`}
            >
              <span className="dy-dot dy-dot-sm" style={{ background: TONE[reads.tone], flex: "none" }} />
              <span className="dy-jobnav-name">{step.name}</span>
              {found > 0 && <span className="dy-log-stephits">{found}</span>}
            </button>
          </li>
        );
      })}
    </ol>
  );
}
