"use client";

// The catalogue: the example gallery on the New workflow screen, and the place
// the block rail's "Browse" leads. One search over two kinds of thing:
//
//   * Workflows: every starter as a card with its description, the shape of its
//     graph and what it needs before it runs. Picking one loads it.
//   * Blocks: the block rail's pieces (a task, or a run setting) as cards with
//     their descriptions. Picking one adds it to the workflow being edited, as a
//     click on the rail does.
//
// The rail stays beside the canvas for dragging blocks into place; this is
// where both are found, described, and searched together.

import { useEffect, useMemo, useRef, useState } from "react";
import { STARTERS, STARTER_CATEGORIES, type Starter } from "@/lib/starters";
import { starterFacts, type StarterFacts } from "@/lib/starter-facts";
import { galleryAutoOpenChoice, setGalleryAutoOpen } from "@/lib/gallery-prefs";
import { SNIPPETS, SNIPPET_CATEGORIES, type Snippet } from "@/lib/palette";

const ALL = "All" as const;

export default function StarterGallery({
  onPick,
  onBlank,
  onClose,
  autoOpenDefault,
  initialQuery = "",
  onAddBlock,
  allowWorkflows = true,
}: {
  onPick: (s: Starter) => void;
  /// Start from the editor's blank workflow instead.
  onBlank: () => void;
  onClose: () => void;
  /// Whether it opens by itself when this browser has made no choice: while
  /// the workspace has no saved workflows.
  autoOpenDefault: boolean;
  /// The search it opens on (the block rail's, when opened from there).
  initialQuery?: string;
  /// Add a block to the workflow being edited; returns why it could not be.
  onAddBlock?: (s: Snippet) => string | undefined;
  /// False on a saved workflow's page, where loading a whole example would
  /// replace it: the catalogue then lists blocks only.
  allowWorkflows?: boolean;
}) {
  const [query, setQuery] = useState(initialQuery);
  const [view, setView] = useState<"workflows" | "blocks">(allowWorkflows ? "workflows" : "blocks");
  const [category, setCategory] = useState<string>(ALL);
  const [blockError, setBlockError] = useState<string | null>(null);
  // What happens now: this browser's choice, else the workspace's default. A
  // choice made here outlasts that default (gallery-prefs.ts).
  const [autoOpen, setAutoOpen] = useState(() => galleryAutoOpenChoice() ?? autoOpenDefault);
  const search = useRef<HTMLInputElement>(null);
  const dialog = useRef<HTMLDivElement>(null);
  const facts = useMemo(() => new Map(STARTERS.map((s) => [s.id, starterFacts(s.spec)])), []);
  // The latest onClose, read when a key is pressed: the parent passes a new
  // function each render, and the effects below must not re-run for it (each
  // re-run would move focus back to the search box).
  const close = useRef(onClose);
  close.current = onClose;

  // Focus moves into the dialog once, and back to what had it when it closes.
  useEffect(() => {
    const before = document.activeElement as HTMLElement | null;
    search.current?.focus();
    return () => before?.focus?.();
  }, []);

  // Esc closes; Tab stays within the dialog (it is modal).
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") return close.current();
      if (e.key !== "Tab" || !dialog.current) return;
      const focusable = dialog.current.querySelectorAll<HTMLElement>("button, input");
      if (focusable.length === 0) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (e.shiftKey && document.activeElement === first) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && document.activeElement === last) {
        e.preventDefault();
        first.focus();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const q = query.trim().toLowerCase();
  // One search over both kinds; the toggle says how many of each match.
  const workflowMatches = allowWorkflows
    ? STARTERS.filter((s) => !q || `${s.label} ${s.description} ${s.category} ${s.spec}`.toLowerCase().includes(q))
    : [];
  const blockMatches = onAddBlock
    ? SNIPPETS.filter((b) => !q || `${b.label} ${b.description} ${b.category}`.toLowerCase().includes(q))
    : [];
  const categories: readonly string[] = view === "workflows" ? STARTER_CATEGORIES : SNIPPET_CATEGORIES;
  const inView = (c: string) => category === ALL || c === category;
  const groups =
    view === "workflows"
      ? STARTER_CATEGORIES.map((c) => [c, workflowMatches.filter((s) => s.category === c && inView(c))] as const)
      : [];
  const blockGroups =
    view === "blocks"
      ? SNIPPET_CATEGORIES.map((c) => [c, blockMatches.filter((b) => b.category === c && inView(c))] as const)
      : [];
  const nothing = [...groups, ...blockGroups].every(([, list]) => list.length === 0);
  const switchView = (v: "workflows" | "blocks") => {
    setView(v);
    setCategory(ALL);
    setBlockError(null);
  };

  return (
    <div
      role="presentation"
      // Only a press that starts on the backdrop closes it: a drag that starts
      // in the dialog (selecting search text) and ends outside does not.
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
      style={{
        position: "fixed",
        inset: 0,
        zIndex: 50,
        background: "rgba(0,0,0,0.6)",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        padding: 16,
      }}
    >
      <div
        ref={dialog}
        role="dialog"
        aria-modal="true"
        aria-label="Start from an example"
        style={{
          width: "min(1120px, 100%)",
          height: "min(860px, 92vh)",
          display: "flex",
          flexDirection: "column",
          background: "var(--panel)",
          border: "1px solid var(--border)",
          borderRadius: 12,
          overflow: "hidden",
          boxShadow: "0 20px 60px rgba(0,0,0,0.5)",
        }}
      >
        <header style={{ padding: "16px 20px 12px", borderBottom: "1px solid var(--border)" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
            <div style={{ flex: 1 }}>
              <strong style={{ fontSize: 17 }}>{!allowWorkflows ? "Add a block" : onAddBlock ? "Examples and blocks" : "Start from an example"}</strong>
              <div style={{ color: "var(--muted)", fontSize: 13, marginTop: 2 }}>
                {view === "workflows"
                  ? "Each workflow shows a single feature; the badges say what one needs before it runs. Pick one to load it into the editor."
                  : "Each block is a task, or a change to the workflow as a whole. Pick one to add it to this workflow."}
              </div>
            </div>
            {allowWorkflows && (
              <button className="dy-btn" onClick={onBlank} title="Start from a two-step workflow instead">
                Blank workflow
              </button>
            )}
            <button className="dy-btn" onClick={onClose} aria-label="Close">
              ✕
            </button>
          </div>
          <div style={{ display: "flex", gap: 8, marginTop: 12, flexWrap: "wrap", alignItems: "center" }}>
            <input
              ref={search}
              value={query}
              onChange={(e) => {
                setQuery(e.target.value);
                setBlockError(null);
              }}
              placeholder="Search workflows and blocks (approval, fan-out, s3, retry…)"
              aria-label="Search examples"
              style={{
                flex: "1 1 260px",
                background: "var(--bg)",
                color: "var(--fg)",
                border: "1px solid var(--border)",
                borderRadius: 8,
                padding: "7px 10px",
              }}
            />
          </div>
          <div style={{ display: "flex", gap: 8, marginTop: 10, flexWrap: "wrap", alignItems: "center" }}>
            {allowWorkflows && onAddBlock && (
              <div className="dy-seg" style={{ display: "flex", gap: 4, marginRight: 6 }}>
                {(["workflows", "blocks"] as const).map((v) => (
                  <button
                    key={v}
                    aria-pressed={view === v}
                    onClick={() => switchView(v)}
                    className={`dy-pill ${view === v ? "dy-pill-active" : ""}`}
                    style={{ cursor: "pointer" }}
                  >
                    {v === "workflows" ? `Workflows (${workflowMatches.length})` : `Blocks (${blockMatches.length})`}
                  </button>
                ))}
              </div>
            )}
            {[ALL, ...categories].map((c) => (
              <button
                key={c}
                onClick={() => setCategory(c)}
                className={`dy-pill ${category === c ? "dy-pill-active" : ""}`}
                aria-pressed={category === c}
                style={{ cursor: "pointer" }}
              >
                {c}
              </button>
            ))}
          </div>
        </header>

        <div style={{ flex: 1, overflowY: "auto", padding: "8px 20px 12px" }}>
          {nothing && (
            <p style={{ color: "var(--muted)", marginTop: 24 }}>
              No {view === "workflows" ? "workflow" : "block"} matches “{query}”
              {view === "workflows" && blockMatches.length > 0 ? `, but ${blockMatches.length} blocks do.` : "."}
              {view === "blocks" && workflowMatches.length > 0 ? ` ${workflowMatches.length} workflows do.` : ""}
            </p>
          )}
          {blockError && <p style={{ color: "var(--red)", marginTop: 12 }}>{blockError}</p>}
          {blockGroups.filter(([, list]) => list.length > 0).map(([cat, list]) => (
            <section key={cat} style={{ marginTop: 14 }}>
              <h2 style={{ fontSize: 12, letterSpacing: 1, textTransform: "uppercase", color: "var(--muted)", margin: "0 0 8px" }}>
                {cat}
              </h2>
              <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(220px, 1fr))", gap: 10 }}>
                {list.map((b) => (
                  <BlockCard key={b.id} block={b} onPick={() => setBlockError(onAddBlock?.(b) ?? null)} />
                ))}
              </div>
            </section>
          ))}
          {groups.filter(([, list]) => list.length > 0).map(([cat, list]) => (
            <section key={cat} style={{ marginTop: 14 }}>
              <h2 style={{ fontSize: 12, letterSpacing: 1, textTransform: "uppercase", color: "var(--muted)", margin: "0 0 8px" }}>
                {cat}
              </h2>
              <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(250px, 1fr))", gap: 12 }}>
                {list.map((s) => (
                  <Card key={s.id} starter={s} facts={facts.get(s.id)!} onPick={() => onPick(s)} />
                ))}
              </div>
            </section>
          ))}
        </div>
        {allowWorkflows && (
          <footer style={{ padding: "10px 20px", borderTop: "1px solid var(--border)", fontSize: 13, color: "var(--muted)" }}>
            <label style={{ display: "inline-flex", alignItems: "center", gap: 8, cursor: "pointer" }}>
              <input
                type="checkbox"
                checked={autoOpen}
                onChange={(e) => {
                  setAutoOpen(e.target.checked);
                  setGalleryAutoOpen(e.target.checked);
                }}
              />
              Show examples when I start a new workflow
            </label>
            <span style={{ marginLeft: 8 }}>· the Examples button opens them any time.</span>
          </footer>
        )}
      </div>
    </div>
  );
}

function Card({ starter, facts, onPick }: { starter: Starter; facts: StarterFacts; onPick: () => void }) {
  return (
    <button onClick={onPick} className="dy-starter-card">
      <Thumbnail facts={facts} />
      <strong style={{ fontSize: 14 }}>{starter.label}</strong>
      <span style={{ color: "var(--muted)", fontSize: 12.5, lineHeight: 1.4 }}>{starter.description}</span>
      <span style={{ display: "flex", gap: 6, flexWrap: "wrap", marginTop: "auto" }}>
        <Badge tone="note" title="Tasks as written; a fan-out or a template call counts once">
          {facts.tasks} {facts.tasks === 1 ? "task" : "tasks"}
        </Badge>
        {facts.badges.map((b) => (
          <Badge key={b.label} tone={b.tone} title={b.detail}>
            {b.label}
          </Badge>
        ))}
      </span>
    </button>
  );
}

function BlockCard({ block, onPick }: { block: Snippet; onPick: () => void }) {
  return (
    <button onClick={onPick} className="dy-starter-card" style={{ gap: 6 }}>
      <strong style={{ fontSize: 13.5 }}>+ {block.label}</strong>
      <span style={{ color: "var(--muted)", fontSize: 12.5, lineHeight: 1.4 }}>{block.description}</span>
      <span style={{ display: "flex", gap: 6, marginTop: "auto" }}>
        <Badge
          tone="note"
          title={
            block.kind === "task"
              ? "Adds a task after the workflow's last tasks"
              : "Changes the workflow as a whole: a setting for every run, or a template with its call"
          }
        >
          {block.kind === "task" ? "Task" : "Workflow-level"}
        </Badge>
      </span>
    </button>
  );
}

function Badge({ tone, title, children }: { tone: "note" | "warn"; title: string; children: React.ReactNode }) {
  return (
    <span
      title={title}
      style={{
        fontSize: 11,
        padding: "2px 7px",
        borderRadius: 999,
        border: `1px solid ${tone === "warn" ? "var(--accent)" : "var(--border)"}`,
        color: tone === "warn" ? "var(--accent)" : "var(--muted)",
        background: tone === "warn" ? "var(--accent-soft)" : "transparent",
        whiteSpace: "nowrap",
      }}
    >
      {children}
    </span>
  );
}

/// The graph's shape: one column per depth, one box per task. A fan-out draws
/// as its copies stacked in its column (dashed when the count is only known at
/// run time), and edges go to and from every copy, which is how it runs.
function Thumbnail({ facts }: { facts: StarterFacts }) {
  const W = 226;
  const H = 64;
  const cols = Math.max(1, ...facts.layers.map((l) => l.depth + 1));
  // One slot per copy: a fan-out of three takes three rows of its column.
  type Slot = { name: string; copy: number; dynamic: boolean; hook: boolean };
  const byCol = new Map<number, Slot[]>();
  for (const l of facts.layers) {
    const slots = Array.from({ length: l.copies }, (_, copy) => ({ name: l.name, copy, dynamic: l.dynamic, hook: l.hook }));
    byCol.set(l.depth, [...(byCol.get(l.depth) ?? []), ...slots]);
  }
  const rows = Math.max(1, ...[...byCol.values()].map((s) => s.length));
  // Boxes shrink to fit a wide or tall graph, never below a sliver.
  const box = { w: Math.max(4, Math.min(44, (W - 8) / cols - 10)), h: Math.max(3, Math.min(12, H / rows - 3)) };
  const pos = new Map<string, { x: number; y: number; slot: Slot }[]>();
  for (const [col, slots] of byCol) {
    slots.forEach((slot, i) => {
      const x = 4 + ((W - 8) / cols) * col + ((W - 8) / cols - box.w) / 2;
      const y = ((i + 1) * H) / (slots.length + 1) - box.h / 2;
      pos.set(slot.name, [...(pos.get(slot.name) ?? []), { x, y, slot }]);
    });
  }
  return (
    <svg width="100%" viewBox={`0 0 ${W} ${H}`} aria-hidden style={{ background: "var(--panel)", borderRadius: 6 }}>
      {facts.edges.flatMap((e) =>
        (pos.get(e.source) ?? []).flatMap((a, i) =>
          (pos.get(e.target) ?? []).map((b, j) => (
            <line
              key={`${e.source}-${i}-${e.target}-${j}`}
              x1={a.x + box.w}
              y1={a.y + box.h / 2}
              x2={b.x}
              y2={b.y + box.h / 2}
              stroke="var(--muted)"
              strokeWidth={1}
              strokeDasharray={e.dashed ? "2 2" : undefined}
            />
          )),
        ),
      )}
      {[...pos.values()].flat().map(({ x, y, slot }) => (
        <rect
          key={`${slot.name}-${slot.copy}`}
          x={x}
          y={y}
          width={box.w}
          height={box.h}
          rx={3}
          fill={slot.hook ? "transparent" : "var(--accent-soft)"}
          stroke="var(--accent)"
          strokeWidth={1}
          strokeDasharray={slot.dynamic || slot.hook ? "3 2" : undefined}
        >
          <title>{slot.hook ? `${slot.name} (hook: runs after every other task)` : slot.name}</title>
        </rect>
      ))}
    </svg>
  );
}
