/// A task's log as the full-page log view reads it: the sections it draws,
/// each line with its number in the output as written, what a find in it
/// hits, and the lines a link names.
///
/// A line's number is its place in the output as the task wrote it, runner's
/// lines and all — the number the filtered views show too ("line N of the
/// unfiltered output"). So a link to a line names the same line whether the
/// log is read by step or raw, and the by-step view skipping the runner's
/// lines does not move it.
///
/// Nothing here touches the DOM, so `npm run check:ci` holds it.

import { stepReads, type CiLog, type CiStep } from "@/lib/ci-log";
import { drawnAt, groupMarks, groupOf, type GroupMark } from "@/lib/log-groups";

export interface LogSection {
  /// The section's place among the log's segments. A tailed log only grows
  /// at its end, so this stays the section's own from one poll to the next,
  /// and what the reader opened stays open.
  key: string;
  /// The step it is, or null for lines outside any step, and for the raw log.
  step: CiStep | null;
  lines: string[];
  /// Each line's number in the output as written, 1-based.
  ns: number[];
}

/// The sections to draw: a CI job's steps and the lines between them, as
/// `log` read them, or with no `log`, every line of `output` as one section.
export function logSections(output: string, log: CiLog | null): LogSection[] {
  if (log) {
    return log.segments.map((segment, i) =>
      segment.kind === "step"
        ? { key: `s${i}`, step: segment.step, lines: segment.step.lines, ns: segment.step.ns }
        : { key: `s${i}`, step: null, lines: segment.lines, ns: segment.ns },
    );
  }
  if (output === "") return [];
  const lines = output.split("\n");
  // A log that ends in a newline has no line after it.
  if (lines[lines.length - 1] === "") lines.pop();
  return [
    {
      key: "raw",
      step: null,
      lines: lines.map((l) => (l.endsWith("\r") ? l.slice(0, -1) : l)),
      ns: lines.map((_, i) => i + 1),
    },
  ];
}

/// Whether a section is open before the reader opens or closes it: a step
/// that succeeded is closed, as what a reader came for is the one that did
/// not, and one that never ran, which holds nothing; everything else is
/// open.
export function openByDefault(section: LogSection, running: boolean): boolean {
  if (section.step == null) return true;
  const tone = stepReads(section.step, running).tone;
  return tone !== "ok" && tone !== "skipped";
}

// ── groups ───────────────────────────────────────────────────────────────────

/// Each section's `::group::` lines, a mark to a line (`groupMarks`): a
/// group is a step's own, and ends where its step does.
export function sectionGroups(sections: LogSection[]): GroupMark[][] {
  return sections.map((s) => groupMarks(s.lines));
}

/// A group's key, by its header's line number: its own from one poll to the
/// next, and apart from a section's (`s<i>`).
export function groupKey(section: LogSection, header: number): string {
  return `g${section.ns[header]}`;
}

/// What has to be open for line `n` to be seen, and the line drawn for it:
/// its section, the group it is in, and itself, or for an `::endgroup::`,
/// which is not drawn, the line before. Null for a line no section holds.
export function reveal(
  sections: LogSection[],
  groups: GroupMark[][],
  n: number,
): { section: number; open: string[]; n: number } | null {
  const at = locate(sections, n);
  if (!at) return null;
  const s = sections[at.section];
  const marks = groups[at.section] ?? [];
  const open = [s.key];
  const header = groupOf(marks, at.line);
  if (header >= 0) open.push(groupKey(s, header));
  return { section: at.section, open, n: s.ns[drawnAt(marks, at.line)] ?? n };
}

// ── workflow commands ────────────────────────────────────────────────────────

export type CommandLevel = "debug" | "notice" | "warning" | "error";

/// The level of a GitHub workflow command a line is — `::debug::`,
/// `::notice`, `::warning` or `::error`, with or without properties —
/// or null. A GitHub workflow's job reads them as it runs (annotations, and
/// `::debug::` printed only where debug is on); a native pipeline's does
/// not, and prints them as they are. Either way the log draws them apart.
export function commandLevel(text: string): CommandLevel | null {
  const m = /^\s*::(debug|notice|warning|error)(?: .*?)?::/.exec(text);
  return m ? (m[1] as CommandLevel) : null;
}

/// The index of the step that failed the job, or -1: the first that failed
/// and stopped it, else the first that failed and let it go on.
export function firstFailed(sections: LogSection[], running: boolean): number {
  const failed = (s: LogSection) => s.step != null && stepReads(s.step, running).tone === "failed";
  const stopped = sections.findIndex((s) => failed(s) && !s.step!.continued);
  return stopped >= 0 ? stopped : sections.findIndex(failed);
}

/// A move of the view: to a line, to a section's top, to either end.
export type Target =
  | { kind: "line"; n: number; block: ScrollLogicalPosition }
  | { kind: "section"; index: number }
  | { kind: "edge"; end: boolean };

/// The section a move goes to, which is the one the reader is in once it is
/// made: the outline marks it, though the view's top may still show the end
/// of the one before (a line is moved to the view's middle; the log may end
/// before a short last step reaches its top). Null for a move to an end,
/// where what is at the top of the view says.
export function targetSection(sections: LogSection[], target: Target): number | null {
  if (target.kind === "section") return sections[target.index] ? target.index : null;
  if (target.kind === "line") return locate(sections, target.n)?.section ?? null;
  return null;
}

/// Where line `n` is drawn: its section and its place in it.
export function locate(sections: LogSection[], n: number): { section: number; line: number } | null {
  for (let s = 0; s < sections.length; s++) {
    const ns = sections[s].ns;
    if (ns.length === 0 || n < ns[0] || n > ns[ns.length - 1]) continue;
    const line = ns.indexOf(n);
    if (line >= 0) return { section: s, line };
  }
  return null;
}

// ── find ─────────────────────────────────────────────────────────────────────

/// One place a find hit: a line of a section, and where in its text.
export interface LogHit {
  section: number;
  line: number;
  at: number;
  len: number;
}

/// Hits past this are not kept. A one-letter find over a large log hits on
/// most lines, and marking every one of them helps nobody; the count says it
/// stopped.
export const HITS_MAX = 5000;

/// The pattern a find asks for. Text is matched as written, unless `regex`;
/// `"invalid"` for a regex that does not compile, null for no find at all.
export function findPattern(
  query: string,
  opts: { caseSensitive: boolean; regex: boolean },
): RegExp | "invalid" | null {
  if (query === "") return null;
  const source = opts.regex ? query : query.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  try {
    return new RegExp(source, opts.caseSensitive ? "g" : "gi");
  } catch {
    return "invalid";
  }
}

/// Every place `re` matches in `sections`, in reading order, up to `max`. A
/// match of nothing (a regex like `x*`) marks nothing, so it is not a hit,
/// nor is one `keep` refuses (one in what is not drawn): neither counts
/// toward `max`.
export function findHits(
  sections: LogSection[],
  re: RegExp,
  max = HITS_MAX,
  keep: (hit: LogHit) => boolean = () => true,
): { hits: LogHit[]; capped: boolean } {
  const hits: LogHit[] = [];
  for (let s = 0; s < sections.length; s++) {
    const lines = sections[s].lines;
    for (let i = 0; i < lines.length; i++) {
      for (const m of lines[i].matchAll(re)) {
        if (m[0] === "") continue;
        const hit = { section: s, line: i, at: m.index ?? 0, len: m[0].length };
        if (!keep(hit)) continue;
        if (hits.length === max) return { hits, capped: true };
        hits.push(hit);
      }
    }
  }
  return { hits, capped: false };
}

// ── a link to lines ──────────────────────────────────────────────────────────

export interface LineRange {
  from: number;
  to: number;
}

/// The lines a URL's hash names: `#L12`, or `#L12-L20` (either way round).
export function parseLineHash(hash: string): LineRange | null {
  const m = /^#?L(\d+)(?:-L?(\d+))?$/.exec(hash);
  if (!m) return null;
  const a = Number(m[1]);
  const b = m[2] != null ? Number(m[2]) : a;
  if (a < 1 || b < 1) return null;
  return { from: Math.min(a, b), to: Math.max(a, b) };
}

/// The hash that names `range`.
export function lineHash(range: LineRange): string {
  return range.from === range.to ? `#L${range.from}` : `#L${range.from}-L${range.to}`;
}
