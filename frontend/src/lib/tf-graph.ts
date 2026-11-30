// A Terraform/OpenTofu plan as a graph: `dagron-step-tf graph` reads a saved
// plan's `show -json` and writes `dagron.tfgraph.v1` as an artifact named
// `tfgraph.json`; the Approvals page and run detail draw it. Each instance
// carries its change attribute by attribute, masked where `plan` masks
// (sensitive values, values known only after apply).

import type { PendingApproval } from "@/types/dagron";

export const TF_GRAPH_ARTIFACT = "tfgraph.json";
export const TF_GRAPH_FORMAT = "dagron.tfgraph.v1";

export type TfAction =
  | "create"
  | "update"
  | "replace"
  | "delete"
  | "import"
  | "move"
  | "read"
  | "forget"
  | "no-op"
  | "mixed"
  | "unknown";

/// One attribute's change: `+` added, `-` removed, `~` changed, ` ` unchanged
/// (an import's adopted object). Values are as `plan` prints them.
export type TfDiffLine = { op: "+" | "-" | "~" | " "; path: string; before?: string; after?: string; forces?: boolean };
export type TfInstance = {
  address: string;
  key: string;
  action: TfAction;
  reason?: string;
  /// The address before this plan (a `moved` block).
  moved_from?: string;
  import_id?: string;
  diff?: TfDiffLine[];
  unchanged?: number;
};
export type TfNode = {
  id: string;
  mode: string;
  type: string;
  name: string;
  module?: string;
  action: TfAction;
  instances: TfInstance[];
};
export type TfEdge = { source: string; target: string };
export type TfGraph = {
  format: string;
  terraform_version?: string;
  summary: Partial<Record<TfAction, number>>;
  nodes: TfNode[];
  edges: TfEdge[];
  /// The root outputs the plan changes, by name only.
  outputs?: { name: string; action: TfAction }[];
};

/// How each action reads: a glyph so it never rests on colour alone.
const ACTIONS: Record<TfAction, { glyph: string; color: string; label: string }> = {
  create: { glyph: "+", color: "var(--green)", label: "create" },
  update: { glyph: "~", color: "var(--amber)", label: "update" },
  // Red as delete is: the object is destroyed. The glyph and a solid border
  // (delete's is dashed) tell the two apart.
  replace: { glyph: "±", color: "var(--red)", label: "replace" },
  delete: { glyph: "−", color: "var(--red)", label: "delete" },
  import: { glyph: "←", color: "var(--blue)", label: "import" },
  read: { glyph: "≡", color: "var(--muted)", label: "read" },
  forget: { glyph: "⊘", color: "var(--muted-status)", label: "forget" },
  // A new address for the same object (a `moved` block): nothing is destroyed.
  move: { glyph: "→", color: "var(--blue)", label: "move" },
  "no-op": { glyph: "·", color: "var(--muted-status)", label: "unchanged" },
  mixed: { glyph: "*", color: "var(--fg)", label: "mixed" },
  unknown: { glyph: "?", color: "var(--dim)", label: "unknown action" },
};

/// A step newer than this console may name an action it does not know.
export function actionMeta(a: string): { glyph: string; color: string; label: string } {
  return ACTIONS[a as TfAction] ?? ACTIONS.unknown;
}

/// The order the counts read in, as Terraform says them.
export const SUMMARY_ORDER: TfAction[] = ["create", "update", "replace", "delete", "import", "move", "read", "forget", "unknown"];

/// The plan's counts with none of the zeros: `[["create", 7], ["import", 1]]`.
export function summaryOf(g: TfGraph): [TfAction, number][] {
  return SUMMARY_ORDER.map((a) => [a, g.summary[a] ?? 0] as [TfAction, number]).filter(([, n]) => n > 0);
}

const str = (v: unknown): v is string => typeof v === "string";

/// Whether `n` has every field the graph draws from. The file is a task's
/// artifact and any task can write one by that name: a node without them
/// would throw while rendering, and take the whole Approvals page (every
/// gate on it) down with it. Fields a newer step adds are ignored, and an
/// action this console does not know still draws (`actionMeta`).
/// A diff line the resource panel can print: the op and path, and its values
/// as text where there are any.
function isDiffLine(l: unknown): boolean {
  const o = l as Partial<Record<keyof TfDiffLine, unknown>> | null;
  return (
    !!o &&
    str(o.op) &&
    str(o.path) &&
    (o.before === undefined || str(o.before)) &&
    (o.after === undefined || str(o.after)) &&
    (o.forces === undefined || typeof o.forces === "boolean")
  );
}

function isNode(n: unknown): n is TfNode {
  const o = n as Partial<Record<keyof TfNode, unknown>> | null;
  return (
    !!o &&
    str(o.id) &&
    str(o.mode) &&
    str(o.type) &&
    str(o.name) &&
    str(o.action) &&
    (o.module === undefined || str(o.module)) &&
    Array.isArray(o.instances) &&
    o.instances.every((i: Partial<Record<keyof TfInstance, unknown>> | null) => {
      return (
        !!i &&
        str(i.address) &&
        str(i.key) &&
        str(i.action) &&
        (i.reason === undefined || str(i.reason)) &&
        (i.import_id === undefined || str(i.import_id)) &&
        (i.unchanged === undefined || typeof i.unchanged === "number") &&
        (i.diff === undefined || (Array.isArray(i.diff) && i.diff.every(isDiffLine)))
      );
    })
  );
}

export function parseTfGraph(bytes: Uint8Array): { graph: TfGraph } | { error: string } {
  let v: unknown;
  try {
    v = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    return { error: `${TF_GRAPH_ARTIFACT} is not JSON` };
  }
  const g = v as Partial<TfGraph> | null;
  if (!g || g.format !== TF_GRAPH_FORMAT) return { error: `not a ${TF_GRAPH_FORMAT} document` };
  if (!Array.isArray(g.nodes) || !Array.isArray(g.edges)) return { error: "the graph has no nodes or edges list" };
  const bad = g.nodes.findIndex((n) => !isNode(n));
  if (bad >= 0) return { error: `node ${bad} of the graph is not a resource this page can draw` };
  // The page reads each output's name and action: one without them would throw.
  const outputs: unknown = g.outputs;
  if (
    outputs !== undefined &&
    !(Array.isArray(outputs) && outputs.every((o) => !!o && str((o as { name?: unknown }).name) && str((o as { action?: unknown }).action)))
  ) {
    return { error: "the graph's outputs are not a list of named changes" };
  }
  // An edge to a node that is not drawn would point at nothing.
  const ids = new Set(g.nodes.map((n) => n.id));
  return {
    graph: {
      format: g.format,
      terraform_version: g.terraform_version,
      summary: g.summary ?? {},
      nodes: g.nodes,
      edges: g.edges.filter((e) => ids.has(e.source) && ids.has(e.target)),
      outputs: Array.isArray(g.outputs) ? g.outputs : [],
    },
  };
}

/// What the graph says when it has no resource to draw: a plan that changes
/// only root outputs does not change "nothing".
export function emptyMessage(g: TfGraph): string {
  return (g.outputs?.length ?? 0) > 0
    ? "No resource changes: the plan changes only the root outputs listed above."
    : "The plan changes nothing.";
}

/// The plan graph a gate shows, or null when it shows none.
export function tfGraphOf(gate: PendingApproval): PendingApproval["show"][number] | null {
  return gate.show.find((s) => s.path.split("/")[1] === TF_GRAPH_ARTIFACT) ?? null;
}

/// Whether a node answers a search: its address, its type, or any instance's
/// address, without regard to case. An empty search matches everything.
export function matches(node: TfNode, query: string): boolean {
  const q = query.trim().toLowerCase();
  if (!q) return true;
  return (
    node.id.toLowerCase().includes(q) ||
    node.type.toLowerCase().includes(q) ||
    node.instances.some((i) => i.address.toLowerCase().includes(q) || (i.moved_from ?? "").toLowerCase().includes(q))
  );
}

/// The instances the plan changes. A node groups a resource's every instance,
/// and the ones left alone (two clusters beside the third being added) are
/// context, not change.
export function changedInstances(node: TfNode): TfInstance[] {
  return node.instances.filter((i) => i.action !== "no-op");
}

/// The changed instances' keys on one line (`["az-a"] ["az-b"]`), or "" for a
/// resource with neither `count` nor `for_each`. When they do not all do the
/// same, each key carries its own action: `~["az-a"] −["az-b"]`.
export function keysLine(node: TfNode): string {
  return changedInstances(node)
    .filter((i) => i.key)
    .map((i) => (node.action === "mixed" ? actionMeta(i.action).glyph : "") + i.key)
    .join(" ");
}

/// The node's count badge: `×3` when every instance changes, `1 of 3` when
/// some are left alone, nothing for a single instance.
export function countBadge(node: TfNode): string | null {
  const total = node.instances.length;
  const changed = changedInstances(node).length;
  if (total <= 1) return null;
  return changed === total ? `×${total}` : `${changed} of ${total}`;
}

/// What hovering a node says: each changed instance, its action, and why.
export function instancesTitle(node: TfNode): string {
  const lines = changedInstances(node).map(
    (i) =>
      `${actionMeta(i.action).glyph} ${i.address}  ${actionMeta(i.action).label}${i.reason ? ` (${i.reason})` : ""}${i.moved_from ? ` (from ${i.moved_from})` : ""}`,
  );
  const same = node.instances.length - lines.length;
  return same > 0 ? [...lines, `· ${same} unchanged`].join("\n") : lines.join("\n");
}

/// A diff line as `plan` prints it: `~ input = "a" -> "b"`.
export function lineText(l: TfDiffLine): string {
  const value = l.before !== undefined && l.after !== undefined ? `${l.before} -> ${l.after}` : (l.after ?? l.before ?? "");
  return `${l.op} ${l.path} = ${value}${l.forces ? "  # forces replacement" : ""}`;
}

/// Whether any instance carries a diff: a graph made with `--no-values`, or by
/// a step before diffs, has none to show.
export function hasDiffs(g: TfGraph): boolean {
  return g.nodes.some((n) => n.instances.some((i) => (i.diff?.length ?? 0) > 0 || (i.unchanged ?? 0) > 0));
}

/// The top-level module call a resource is in (`module.net` for
/// `module.net.module.subnet`), or null at the root. Addresses carry no keys
/// here, and a call's name has no dot.
export function topModule(node: TfNode): string | null {
  return node.module ? node.module.split(".").slice(0, 2).join(".") : null;
}

/// From this many resources, a plan with modules is first drawn by module: at
/// ~80 nodes, a graph fitted to the screen is too small to read.
export const GROUP_FROM = 40;

export type TfModuleGroup = { id: string; members: TfNode[]; counts: [TfAction, number][] };

/// The graph with each top-level module not in `open` drawn as one node: its
/// resources, counted by action. An edge into or out of a collapsed module is
/// drawn once from or to the module; one inside it is not drawn.
export function groupByModule(
  g: TfGraph,
  open: ReadonlySet<string>,
): { resources: TfNode[]; groups: TfModuleGroup[]; edges: TfEdge[] } {
  const into = new Map<string, string>();
  const groups = new Map<string, TfNode[]>();
  const resources: TfNode[] = [];
  for (const n of g.nodes) {
    const m = topModule(n);
    if (m && !open.has(m)) {
      into.set(n.id, m);
      const members = groups.get(m);
      if (members) members.push(n);
      else groups.set(m, [n]);
    } else resources.push(n);
  }
  const seen = new Set<string>();
  const edges: TfEdge[] = [];
  for (const e of g.edges) {
    const source = into.get(e.source) ?? e.source;
    const target = into.get(e.target) ?? e.target;
    const id = `${source}->${target}`;
    if (source === target || seen.has(id)) continue;
    seen.add(id);
    edges.push({ source, target });
  }
  return {
    resources,
    groups: [...groups].map(([id, members]) => ({
      id,
      members,
      counts: [...SUMMARY_ORDER, "mixed" as TfAction]
        .map((a) => [a, members.filter((n) => n.action === a).length] as [TfAction, number])
        .filter(([, k]) => k > 0),
    })),
    edges,
  };
}
