// What the example gallery says about a starter, read from its spec rather than
// written beside it, so a badge cannot drift from the workflow it describes:
// what it needs before it runs, whether the visual editor can edit it, and the
// shape of its graph for the card's thumbnail.

import yaml from "js-yaml";
import { visualSupport } from "@/lib/spec-support";

/// Something a starter needs, or does, that a person picking it should know.
export interface StarterBadge {
  label: string;
  /// The card's tooltip: why the badge is there.
  detail: string;
  tone: "note" | "warn";
}

export interface StarterFacts {
  /// Tasks as written (a template call or a fan-out is one task here).
  tasks: number;
  /// Each task's column in the thumbnail: the length of its longest chain of
  /// dependencies. A fan-out draws as `copies` boxes (its items, up to four),
  /// `dynamic` when the count is only known at run time; a hook draws after
  /// every other task, which is where the engine runs it.
  layers: { name: string; depth: number; copies: number; dynamic: boolean; hook: boolean }[];
  /// `dashed` for a hook's edges, which the engine wires rather than the spec.
  edges: { source: string; target: string; dashed?: boolean }[];
  badges: StarterBadge[];
  /// The visual editor can edit it; otherwise it opens in YAML.
  visual: boolean;
}

interface RawTask {
  name?: unknown;
  depends_on?: unknown;
  type?: unknown;
  step?: unknown;
  workflow_ref?: unknown;
  hook?: unknown;
  with_items?: unknown;
  with_param?: unknown;
  with_output_of?: unknown;
}

export function starterFacts(spec: string): StarterFacts {
  let doc: Record<string, unknown> = {};
  try {
    doc = (yaml.load(spec) ?? {}) as Record<string, unknown>;
  } catch {
    // A starter that does not parse fails crates/dagron-core/tests/ui_starters.rs.
  }
  const tasks = (Array.isArray(doc.tasks) ? doc.tasks : []) as RawTask[];
  const named = tasks.filter((t) => t && typeof t.name === "string") as (RawTask & { name: string })[];
  const names = new Set(named.map((t) => t.name));

  const deps = new Map<string, string[]>();
  for (const t of named) {
    const list = Array.isArray(t.depends_on) ? t.depends_on.filter((d): d is string => typeof d === "string" && names.has(d)) : [];
    deps.set(t.name, list);
  }
  const depth = new Map<string, number>();
  const depthOf = (n: string, seen: Set<string> = new Set()): number => {
    if (depth.has(n)) return depth.get(n)!;
    if (seen.has(n)) return 0; // a cycle: the parser refuses it; draw it flat
    seen.add(n);
    const d = Math.max(-1, ...(deps.get(n) ?? []).map((p) => depthOf(p, seen))) + 1;
    depth.set(n, d);
    return d;
  };
  const isHook = (t: RawTask) => typeof t.hook === "string";
  const body = named.filter((t) => !isHook(t));
  const last = Math.max(0, ...body.map((t) => depthOf(t.name)));
  const layers = named.map((t) => {
    const items = Array.isArray(t.with_items) ? t.with_items.length : 0;
    const dynamic = !items && (typeof t.with_param === "string" || typeof t.with_output_of === "string");
    return {
      name: t.name,
      depth: isHook(t) ? last + 1 : depthOf(t.name),
      copies: items ? Math.min(items, 4) : dynamic ? 3 : 1,
      dynamic,
      hook: isHook(t),
    };
  });
  const edges: StarterFacts["edges"] = named.flatMap((t) =>
    (deps.get(t.name) ?? []).map((source) => ({ source, target: t.name })),
  );
  // A hook is wired by the engine to every task: drawn from the ones nothing
  // else waits for, so the picture shows it running last.
  // A hook that also lists one of them in depends_on keeps that drawn edge, not
  // a second dashed one over it.
  const waitedOn = new Set(edges.map((e) => e.source));
  const drawn = new Set(edges.map((e) => `${e.source}>${e.target}`));
  for (const h of named.filter(isHook)) {
    for (const t of body.filter((b) => !waitedOn.has(b.name) && !drawn.has(`${b.name}>${h.name}`))) {
      edges.push({ source: t.name, target: h.name, dashed: true });
    }
  }

  const badges: StarterBadge[] = [];
  const refs = named.map((t) => t.workflow_ref).filter((r): r is string => typeof r === "string");
  if (refs.length) {
    badges.push({
      label: `Save ${refs.join(", ")} first`,
      detail: `Chains the saved workflow ${refs.join(", ")}: save that one before running this.`,
      tone: "warn",
    });
  }
  if (named.some((t) => typeof t.step === "string")) {
    badges.push({
      label: "Docker executor",
      detail: "A step task runs in its step's image: the Docker or Kubernetes executor, not the local one.",
      tone: "warn",
    });
  }
  if (named.some((t) => t.type === "approval")) {
    badges.push({ label: "Waits for a person", detail: "Pauses at an approval gate until someone approves or rejects it.", tone: "note" });
  }
  if (named.some((t) => t.type === "wait")) {
    badges.push({
      label: "Sensor",
      detail: "Holds a task until a time passes, a URL answers or a dataset lands. A URL sensor needs the engine to reach that URL.",
      tone: "note",
    });
  }
  if (Array.isArray(doc.on_datasets)) {
    badges.push({
      label: "Starts on a dataset",
      detail: "Runs by itself when a watched dataset is produced, without a schedule: save a workflow that produces it too.",
      tone: "note",
    });
  }
  if (doc.parameters && typeof doc.parameters === "object") {
    badges.push({ label: "Parameters", detail: "Takes values when you start a run; the spec holds the defaults.", tone: "note" });
  }

  const visual = visualSupport(spec).ok;
  if (!visual) {
    badges.push({
      label: "YAML only",
      detail: "Uses fields the visual editor cannot edit yet, so it opens in the YAML tab.",
      tone: "warn",
    });
  }

  return { tasks: named.length, layers, edges, badges, visual };
}
