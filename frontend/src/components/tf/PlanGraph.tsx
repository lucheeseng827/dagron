"use client";

// A Terraform/OpenTofu plan drawn as what it changes: one node per resource
// (its count/for_each instances inside), an edge from what a change waits on to
// the change. Read from the `tfgraph.json` artifact `dagron-step-tf graph`
// writes; see src/lib/tf-graph.ts.

import { useEffect, useMemo, useState } from "react";
import { Background, Controls, Handle, Position, ReactFlow, type Edge, type Node, type NodeProps } from "@xyflow/react";
import "@xyflow/react/dist/style.css";

import { layout } from "@/components/dag/layout";
import { getArtifactBytes, runArtifactExists, runArtifactUrl } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { digestHex, verify } from "@/lib/state-pending";
import {
  actionMeta,
  changedInstances,
  countBadge,
  emptyMessage,
  GROUP_FROM,
  groupByModule,
  hasDiffs,
  instancesTitle,
  lineText,
  keysLine,
  matches,
  parseTfGraph,
  summaryOf,
  TF_GRAPH_ARTIFACT,
  topModule,
  type TfAction,
  type TfDiffLine,
  type TfGraph,
  type TfModuleGroup,
  type TfNode,
} from "@/lib/tf-graph";

const W = 250;
// Three fixed 16px rows, 8px padding, 1px border: declared, so dagre reserves
// what the node really draws (see components/dag/layout.ts).
const ROW = 16;
const H = 3 * ROW + 2 * 8 + 2;

const MONO = { fontFamily: "var(--font-mono)" } as const;
const CLIP = { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", lineHeight: `${ROW}px` } as const;

type PlanNodeData = { node: TfNode; dim: boolean; picked: boolean };

function PlanNode({ data, sourcePosition, targetPosition }: NodeProps) {
  const { node, dim, picked } = data as PlanNodeData;
  const meta = actionMeta(node.action);
  const keys = keysLine(node);
  const badge = countBadge(node);
  return (
    <div
      title={instancesTitle(node)}
      style={{
        width: "100%",
        height: "100%",
        boxSizing: "border-box",
        padding: "8px 10px",
        background: "var(--card)",
        border: "1px solid var(--border-strong)",
        borderLeft: `4px solid ${meta.color}`,
        // A resource going away reads as going away without its colour.
        borderStyle: node.action === "delete" ? "dashed" : "solid",
        borderRadius: 6,
        color: "var(--fg)",
        fontSize: 12,
        opacity: dim ? 0.25 : 1,
        outline: picked ? "2px solid var(--accent)" : "none",
        outlineOffset: 2,
        cursor: "pointer",
      }}
    >
      <Handle type="target" position={targetPosition ?? Position.Top} />
      <div style={{ ...CLIP, ...MONO, color: "var(--muted)", fontSize: 11 }}>
        {node.module ? `${node.module} · ` : ""}
        {node.mode === "data" ? "data." : ""}
        {node.type}
      </div>
      <div style={{ ...CLIP, ...MONO, fontWeight: 600, fontSize: 13, display: "flex", gap: 6 }}>
        <span style={{ color: meta.color }} aria-label={meta.label}>
          {meta.glyph}
        </span>
        <span style={{ overflow: "hidden", textOverflow: "ellipsis" }}>{node.name}</span>
        {badge && (
          <span className="dy-pill" style={{ padding: "0 6px", fontSize: 11, lineHeight: "14px" }}>
            {badge}
          </span>
        )}
      </div>
      <div style={{ ...CLIP, ...MONO, color: "var(--dim)", fontSize: 11 }}>
        {keys || meta.label}
        {!keys && node.instances[0]?.reason ? ` · ${node.instances[0].reason}` : ""}
      </div>
      <Handle type="source" position={sourcePosition ?? Position.Bottom} />
    </div>
  );
}

type ModuleNodeData = { group: TfModuleGroup; dim: boolean; picked: boolean };

/// A top-level module, collapsed: its resources counted by action. A click
/// opens it.
function ModuleNode({ data, sourcePosition, targetPosition }: NodeProps) {
  const { group, dim, picked } = data as ModuleNodeData;
  return (
    <div
      title={`${group.id}: ${group.members.length} resource${group.members.length === 1 ? "" : "s"}; click to open`}
      style={{
        width: "100%",
        height: "100%",
        boxSizing: "border-box",
        padding: "8px 10px",
        background: "var(--panel)",
        border: "1px solid var(--border-strong)",
        borderLeft: "4px double var(--muted)",
        borderRadius: 6,
        color: "var(--fg)",
        fontSize: 12,
        opacity: dim ? 0.25 : 1,
        outline: picked ? "2px solid var(--accent)" : "none",
        outlineOffset: 2,
        cursor: "pointer",
        // A stack of cards: more than one resource is inside.
        boxShadow: "3px 3px 0 -1px var(--card), 3px 3px 0 0 var(--border-strong)",
      }}
    >
      <Handle type="target" position={targetPosition ?? Position.Top} />
      <div style={{ ...CLIP, ...MONO, color: "var(--muted)", fontSize: 11 }}>module ▸</div>
      <div style={{ ...CLIP, ...MONO, fontWeight: 600, fontSize: 13 }}>{group.id.replace(/^module\./, "")}</div>
      <div style={{ ...CLIP, ...MONO, fontSize: 11, display: "flex", gap: 8 }}>
        {group.counts.map(([a, n]) => (
          <span key={a} style={{ color: actionMeta(a).color }} aria-label={`${n} ${actionMeta(a).label}`}>
            {actionMeta(a).glyph}
            {n}
          </span>
        ))}
      </div>
      <Handle type="source" position={sourcePosition ?? Position.Bottom} />
    </div>
  );
}

const nodeTypes = { plan: PlanNode, module: ModuleNode };

/// The graph from one `tfgraph.json`. `listedSha256`, when the gate pins the
/// file, is checked against the bytes read, so a plan that changed after the
/// page listed it says so instead of being drawn as if it were the one bound.
export default function PlanGraph({
  url,
  listedSha256,
  height = 460,
}: {
  url: string;
  listedSha256?: string | null;
  height?: number;
}) {
  const [graph, setGraph] = useState<TfGraph | null>(null);
  const [changed, setChanged] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [only, setOnly] = useState<TfAction | null>(null);
  const [picked, setPicked] = useState<string | null>(null);
  // By module: null until the reader chooses, then theirs.
  const [grouping, setGrouping] = useState<boolean | null>(null);
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  // The module opened last: the view fits to its resources, not the plan.
  const [focus, setFocus] = useState<string | null>(null);
  // Another plan opens as a plan does, closed and with nothing picked: what
  // was open, and picked (which would open its module again), was the last
  // one's. Its graph, error and digest verdict go too, so "Reading the plan…"
  // shows until the new one is read, not the old one to click on. (A
  // re-listed digest of the same plan keeps the view.)
  useEffect(() => {
    setGraph(null);
    setError(null);
    setChanged(false);
    setOpen(new Set());
    setFocus(null);
    setPicked(null);
  }, [url]);

  useEffect(() => {
    const ctl = new AbortController();
    (async () => {
      try {
        const bytes = await getArtifactBytes(url, ctl.signal);
        const parsed = parseTfGraph(bytes);
        if (ctl.signal.aborted) return;
        if ("error" in parsed) {
          setError(parsed.error);
          return;
        }
        if (listedSha256) setChanged(verify(listedSha256, await digestHex(bytes)) === "changed");
        setGraph(parsed.graph);
        setError(null);
      } catch (e) {
        if (!ctl.signal.aborted) setError(errMsg(e));
      }
    })();
    return () => ctl.abort();
  }, [url, listedSha256]);

  const hasModules = useMemo(() => (graph?.nodes ?? []).some((n) => n.module), [graph]);
  const grouped = hasModules && (grouping ?? (graph?.nodes.length ?? 0) >= GROUP_FROM);

  // A resource picked (here or in the list) inside a closed module opens it.
  const pickedNodeNow = graph?.nodes.find((n) => n.id === picked);
  const pickedTop = pickedNodeNow ? topModule(pickedNodeNow) : null;
  useEffect(() => {
    if (grouped && pickedTop && !open.has(pickedTop)) {
      setOpen(new Set([...open, pickedTop]));
      setFocus(pickedTop);
    }
  }, [grouped, pickedTop, open]);

  // Laid out once per graph and set of open modules: a search dims nodes and
  // never moves them.
  const laid = useMemo(() => {
    if (!graph) return null;
    const g = grouped ? groupByModule(graph, open) : { resources: graph.nodes, groups: [], edges: graph.edges };
    const nodes: Node[] = [
      ...g.resources.map((n) => ({
        id: n.id,
        type: "plan",
        position: { x: 0, y: 0 },
        width: W,
        height: H,
        data: { node: n, dim: false, picked: false },
      })),
      ...g.groups.map((m) => ({
        id: m.id,
        type: "module",
        position: { x: 0, y: 0 },
        width: W,
        height: H,
        data: { group: m, dim: false, picked: false },
      })),
    ];
    const edges: Edge[] = g.edges.map((e) => ({ id: `${e.source}->${e.target}`, source: e.source, target: e.target }));
    return { nodes: layout(nodes, edges, "TB"), edges };
  }, [graph, grouped, open]);

  const shown = useMemo(() => {
    if (!laid) return null;
    const lit = (n: TfNode) => matches(n, query) && (only === null || n.action === only || n.instances.some((i) => i.action === only));
    return laid.nodes.map((n) => {
      const d = n.data as PlanNodeData | ModuleNodeData;
      const on = "group" in d ? d.group.members.some(lit) : lit(d.node);
      return { ...n, data: { ...d, dim: !on, picked: n.id === picked } };
    });
  }, [laid, query, only, picked]);

  if (error) return <p style={{ color: "var(--red)", fontSize: 13, margin: 0 }}>Plan graph: {error}</p>;
  if (!graph || !laid || !shown) return <p className="dy-empty" style={{ margin: 0 }}>Reading the plan…</p>;

  const counts = summaryOf(graph);
  const pickedNode = graph.nodes.find((n) => n.id === picked) ?? null;
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8, width: "100%" }}>
      {changed && (
        <p style={{ color: "var(--red)", fontSize: 13, margin: 0 }}>
          This plan changed after the page listed it. Reload before deciding: approving sends the digest that was listed, and the server will
          refuse it.
        </p>
      )}
      <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", fontSize: 12.5 }}>
        <div className="dy-seg" role="group" aria-label="Show only one action">
          <button type="button" aria-pressed={only === null} onClick={() => setOnly(null)}>
            all {graph.nodes.length}
          </button>
          {counts.map(([a, n]) => (
            <button key={a} type="button" aria-pressed={only === a} onClick={() => setOnly(only === a ? null : a)}>
              <span style={{ color: actionMeta(a).color }}>{actionMeta(a).glyph}</span> {n} {actionMeta(a).label}
            </button>
          ))}
        </div>
        {(graph.summary["no-op"] ?? 0) > 0 && <span style={{ color: "var(--dim)" }}>{graph.summary["no-op"]} unchanged, not drawn</span>}
        <input
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="Find a resource by address or type"
          aria-label="Find a resource by address or type"
          style={{ flex: "1 1 220px", minWidth: 0 }}
        />
        {hasModules && (
          <label style={{ display: "flex", gap: 4, alignItems: "center", color: "var(--dim)" }}>
            <input
              type="checkbox"
              checked={grouped}
              onChange={(e) => {
                setGrouping(e.target.checked);
                setOpen(new Set());
                setFocus(null);
              }}
            />
            Group by module
          </label>
        )}
        {grouped && open.size > 0 && (
          <button type="button" className="dy-btn" onClick={() => (setOpen(new Set()), setFocus(null), setPicked(null))}>
            Close {open.size} module{open.size === 1 ? "" : "s"}
          </button>
        )}
        {graph.terraform_version && <span style={{ color: "var(--dim)" }}>planned by {graph.terraform_version}</span>}
        {/* Names only: an output's value is what the graph keeps out. */}
        {(graph.outputs?.length ?? 0) > 0 && (
          <span style={{ color: "var(--dim)", flexBasis: "100%" }}>
            Outputs:{" "}
            {graph.outputs!.map((o) => (
              <span key={o.name} className="mono" style={{ marginRight: 10 }}>
                <span style={{ color: actionMeta(o.action).color }}>{actionMeta(o.action).glyph}</span> {o.name}
              </span>
            ))}
          </span>
        )}
      </div>
      {graph.nodes.length === 0 ? (
        <p className="dy-empty" style={{ margin: 0 }}>
          {emptyMessage(graph)}
        </p>
      ) : (
        <div style={{ height, border: "1px solid var(--border)", borderRadius: 6 }}>
          <ReactFlow
            // Drawn anew, and fitted, when a module opens or closes.
            key={grouped ? [...open].sort().join(" ") : "flat"}
            nodes={shown}
            edges={laid.edges}
            nodeTypes={nodeTypes}
            fitView
            // A plan of three resources is not drawn three times life size, and a
            // plan of eighty fits: React Flow will not zoom out past 0.5 unless told.
            minZoom={0.05}
            fitViewOptions={{
              maxZoom: 1,
              minZoom: 0.05,
              nodes: focus && grouped ? graph.nodes.filter((n) => topModule(n) === focus).map((n) => ({ id: n.id })) : undefined,
            }}
            nodesDraggable={false}
            nodesConnectable={false}
            onNodeClick={(_, n) =>
              n.type === "module" ? (setOpen(new Set([...open, n.id])), setFocus(n.id)) : setPicked(n.id === picked ? null : n.id)
            }
            proOptions={{ hideAttribution: true }}
          >
            <Background />
            <Controls showInteractive={false} />
          </ReactFlow>
        </div>
      )}
      {graph.nodes.length > 0 && (
        <label style={{ display: "flex", gap: 8, alignItems: "center", fontSize: 12.5, color: "var(--dim)" }}>
          Changes of
          <select value={picked ?? ""} onChange={(e) => setPicked(e.target.value || null)} style={{ flex: "1 1 auto", minWidth: 0 }}>
            <option value="">a resource: click one in the graph, or pick it here</option>
            {graph.nodes.map((n) => (
              <option key={n.id} value={n.id}>
                {actionMeta(n.action).glyph} {n.id}
              </option>
            ))}
          </select>
        </label>
      )}
      {pickedNode && <ResourceChanges node={pickedNode} withValues={hasDiffs(graph)} />}
    </div>
  );
}

const OP_COLOR: Record<TfDiffLine["op"], string> = {
  "+": "var(--green)",
  "-": "var(--red)",
  "~": "var(--amber)",
  " ": "var(--muted)",
};

/// One resource's change, instance by instance, as `plan` prints it.
function ResourceChanges({ node, withValues }: { node: TfNode; withValues: boolean }) {
  return (
    <div
      aria-label={`Changes of ${node.id}`}
      style={{
        ...MONO,
        fontSize: 12,
        lineHeight: "18px",
        background: "var(--bg)",
        border: "1px solid var(--border)",
        borderRadius: 6,
        padding: "8px 12px",
        maxHeight: 360,
        overflow: "auto",
      }}
    >
      {!withValues && (
        <p style={{ margin: "0 0 6px", color: "var(--dim)" }}>
          This graph was made without values (<code>dagron-step-tf graph --no-values</code>, or a step before 0.12): only the actions are known.
        </p>
      )}
      {changedInstances(node).map((i) => {
        const meta = actionMeta(i.action);
        return (
          <div key={i.address} style={{ marginBottom: 8 }}>
            <div style={{ color: "var(--fg)", fontWeight: 600 }}>
              <span style={{ color: meta.color }}>{meta.glyph}</span> {i.address}{" "}
              <span style={{ color: "var(--dim)", fontWeight: 400 }}>
                {meta.label}
                {i.reason ? ` · ${i.reason}` : ""}
                {i.import_id ? ` · imported from "${i.import_id}"` : ""}
                {i.moved_from ? ` · moved from ${i.moved_from}` : ""}
              </span>
            </div>
            {(i.diff ?? []).map((l) => (
              <div key={l.path} style={{ color: OP_COLOR[l.op], whiteSpace: "pre-wrap", overflowWrap: "anywhere", paddingLeft: 12 }}>
                {lineText(l)}
              </div>
            ))}
            {(i.unchanged ?? 0) > 0 && (
              <div style={{ color: "var(--dim)", paddingLeft: 12 }}>
                # ({i.unchanged} unchanged attribute{i.unchanged === 1 ? "" : "s"} hidden)
              </div>
            )}
          </div>
        );
      })}
      {node.instances.length > changedInstances(node).length && (
        <div style={{ color: "var(--dim)" }}>
          · {node.instances.length - changedInstances(node).length} more instance
          {node.instances.length - changedInstances(node).length === 1 ? "" : "s"} of this resource, unchanged
        </div>
      )}
    </div>
  );
}

/// Run detail: the selected task's plan graph, when it wrote one. Nothing at
/// all for a task that did not, or where the check cannot be made.
export function TaskPlanGraph({ runId, task }: { runId: string; task: string }) {
  const [has, setHas] = useState(false);
  useEffect(() => {
    let current = true;
    setHas(false);
    runArtifactExists(runId, task, TF_GRAPH_ARTIFACT)
      .then((e) => current && setHas(e))
      .catch(() => {});
    return () => {
      current = false;
    };
  }, [runId, task]);
  if (!has) return null;
  return (
    <details open style={{ padding: "8px 24px" }}>
      <summary style={{ cursor: "pointer", color: "var(--dim)", fontSize: 13 }}>
        Plan graph of <span className="mono">{task}</span>
      </summary>
      <div style={{ marginTop: 8 }}>
        <PlanGraph url={runArtifactUrl(runId, task, TF_GRAPH_ARTIFACT)} height={420} />
      </div>
    </details>
  );
}
