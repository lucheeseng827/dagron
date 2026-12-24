"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import WorkflowLifecycle from "@/components/WorkflowLifecycle";
import type { WorkflowState } from "@/types/dagron";
import { useRouter } from "next/navigation";
import Editor from "@monaco-editor/react";
import "@/lib/monaco"; // self-host the Monaco runtime (air-gap; no CDN)
import ScheduleDrawer from "@/components/ScheduleDrawer";
import RunWorkflowDialog from "@/components/RunWorkflowDialog";
import EditableDag from "@/components/dag/EditableDag";
import WorkflowLoopBar from "@/components/dag/WorkflowLoopBar";
import { applyLoopBody, loopBodyModel, readWorkflowLoop } from "@/lib/workflow-loop";
// `@ee/*` resolves to src/ee here and to the src/ee-stub signpost in the public
// mirror, where src/ee is stripped. That fallback — not an import guard — is why
// this file can name the enterprise control and still build open.
import RecipeImageField from "@ee/RecipeImageField";
import { modelToYaml, parseModel } from "@/lib/spec-model";
import { visualSupport } from "@/lib/spec-support";
import dynamic from "next/dynamic";
import {
  createWorkflow,
  deleteWorkflow,
  getMe,
  getWorkflow,
  listWorkflows,
  syncWorkflowToGit,
  updateWorkflow,
  type Me,
} from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { shouldAutoOpenGallery } from "@/lib/gallery-prefs";
import { applySnippet } from "@/lib/palette";

// Loaded only when it is shown: the edit page never shows it, and the starter
// specs it carries need not hold up either page's first paint.
const StarterGallery = dynamic(() => import("@/components/StarterGallery"), { ssr: false });

const SAMPLE = `name: my-workflow
tasks:
  - name: prepare
    command: ["echo", "prepare"]
  - name: process
    command: ["echo", "process"]
    depends_on: [prepare]
`;

/// Create (id undefined) or edit a first-class workflow. Two synced views: a
/// YAML editor and an editable visual DAG (round-tripped through spec-model).
export default function WorkflowEditor({ id }: { id?: string }) {
  const router = useRouter();
  const isNew = !id;
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [spec, setSpec] = useState(isNew ? SAMPLE : "");
  // The example gallery opens by itself on a new workflow while the workspace
  // has no saved workflows, or when this browser asked for it
  // (gallery-prefs.ts): a first-time user meets the examples rather than a
  // blank editor, and a returning one is not stopped by them each time.
  const [gallery, setGallery] = useState(false);
  // The search the gallery opens on, when opened from the block rail.
  const [galleryQuery, setGalleryQuery] = useState("");
  // Whether the spec or the name has been changed here yet (see `decide`).
  const touched = useRef(false);
  useEffect(() => {
    if (spec !== SAMPLE || name !== "") touched.current = true;
  }, [spec, name]);
  // How many workflows are saved, which sets the gallery's default.
  const [savedCount, setSavedCount] = useState<number | null>(null);
  useEffect(() => {
    if (!isNew) return;
    let live = true;
    const decide = (n: number) => {
      if (!live) return;
      setSavedCount(n);
      // Not over work already begun: a slow answer must not cover a spec or a
      // name the person has started on.
      if (touched.current) return;
      if (shouldAutoOpenGallery(n)) setGallery(true);
    };
    listWorkflows()
      .then((rows) => decide(rows.length))
      // A failed list reads as an empty workspace: the gallery offering
      // examples is the safer mistake on a New workflow page.
      .catch(() => decide(0));
    return () => {
      live = false;
    };
  }, [isNew]);
  // The spec as last loaded from an example (or the blank sample): anything
  // else in the editor is the person's own, which picking an example asks
  // before replacing.
  const [loadedSpec, setLoadedSpec] = useState(SAMPLE);
  const loadSpec = (next: string) => {
    if (spec !== loadedSpec && spec !== next && !window.confirm("Replace your changes with this example?")) return;
    setSpec(next);
    setLoadedSpec(next);
    setGallery(false);
  };
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(!isNew);
  const [view, setView] = useState<"yaml" | "visual">("visual");
  const [prUrl, setPrUrl] = useState<string | null>(null);
  // The name and description as loaded: a proposal carries the spec alone, so
  // a change to either field above is not in it, and says so.
  const loaded = useRef({ name: "", description: "" });
  const [descNotProposed, setDescNotProposed] = useState(false);
  // Lifecycle state + current version, read back from the API rather than
  // assumed: an edit must not silently reactivate a workflow someone paused.
  const [wfState, setWfState] = useState<WorkflowState | undefined>();
  const [wfVersion, setWfVersion] = useState<number | undefined>();
  // Delete is admin-only in the API (403 otherwise), so the button is hidden rather than left
  // to fail. Save, Run and Sync to Git are not gated; neither is the lifecycle control above,
  // which is how a non-admin stops a workflow — `retired` keeps the schedules delete would
  // cascade away.
  const [me, setMe] = useState<Me | null>(null);
  const isAdmin = me?.groups?.includes("admin") ?? false;
  useEffect(() => {
    getMe().then(setMe).catch(() => {});
  }, []);

  // Live parse for the visual editor; the model is derived from the YAML spec.
  const parsed = useMemo(() => parseModel(spec), [spec]);
  // …and a separate question: would the canvas be telling the truth? A spec
  // using features the visual model can't represent (fan-out, sensors, hooks)
  // locks Visual mode rather than letting an edit quietly corrupt it.
  const support = useMemo(() => visualSupport(spec), [spec]);
  const locked = !support.ok;
  // Is this spec wrapped in a whole-workflow loop? Drives both the loop bar and
  // what the canvas edits — the body's tasks rather than the wrapper's one call.
  const wfLoop = useMemo(() => (parsed.model ? readWorkflowLoop(parsed.model) : null), [parsed.model]);

  // Loading a workflow that uses those features while sitting on the Visual tab
  // must move the user, not present a graph they can edit into nonsense.
  useEffect(() => {
    if (locked) setView("yaml");
  }, [locked]);

  const load = useCallback(() => {
    if (!id) return;
    getWorkflow(id)
      .then((w) => {
        setName(w.name);
        setSpec(w.spec);
        setDescription(w.description ?? "");
        loaded.current = { name: w.name, description: w.description ?? "" };
        setWfState(w.state);
        setWfVersion(w.version);
      })
      .catch((e) => setError(errMsg(e)))
      .finally(() => setLoading(false));
  }, [id]);

  useEffect(() => {
    if (!id) return;
    load();
  }, [id, load]);

  const onSave = async () => {
    setBusy(true);
    setError(null);
    try {
      if (isNew) {
        const w = await createWorkflow(spec, name || undefined, description || undefined);
        router.push(`/workflows/detail/?id=${w.id}`);
      } else {
        await updateWorkflow(id!, spec, name || undefined, description || undefined);
        // Re-read state/version rather than assume: the save just bumped the
        // version, and the lifecycle panel (and any open history) must not
        // keep showing the pre-save numbers.
        load();
      }
    } catch (e) {
      setError(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  const [running, setRunning] = useState(false);
  const onRun = () => id && setRunning(true);

  const onDelete = async () => {
    if (!id || !confirm("Delete this workflow?")) return;
    setBusy(true);
    try {
      await deleteWorkflow(id);
      router.push("/workflows");
    } catch (e) {
      setError(errMsg(e));
      setBusy(false);
    }
  };

  // Propose the edit as a pull request: the spec in the editor goes to git, and
  // nothing is saved here. A git-managed workflow refuses a save (409), so
  // saving first would stop the proposal; and git's definition stays in force
  // until the PR merges and the pull brings it back.
  const onSyncGit = async () => {
    if (!id) return;
    setError(null);
    setPrUrl(null);
    // The server refuses a proposal that renames (422); the name field is not
    // sent at all, so a rename there would otherwise vanish without a word.
    if (name.trim() && name.trim() !== loaded.current.name) {
      setError(
        `A proposal keeps the workflow's name ('${loaded.current.name}'): put the name field back. ` +
          "To rename it, rename it in git, or create a new workflow.",
      );
      return;
    }
    setBusy(true);
    try {
      const { pr_url } = await syncWorkflowToGit(id, spec);
      setPrUrl(pr_url);
      setDescNotProposed(description.trim() !== loaded.current.description.trim());
    } catch (e) {
      setError(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  if (loading) return <div className="dy-page">Loading…</div>;

  return (
    <div style={{ display: "flex", flexDirection: "column", height: "100vh", padding: "20px 24px" }}>
      {running && id && <RunWorkflowDialog workflowId={id} onClose={() => setRunning(false)} />}
      <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 12 }}>
        <h1 className="dy-h1" style={{ margin: 0 }}>
          {isNew ? "New workflow" : "Edit workflow"}
        </h1>
        <input
          value={name}
          onChange={(e) => setName(e.target.value)}
          placeholder="name (optional — derived from spec)"
          style={{ background: "var(--bg)", color: "var(--fg)", border: "1px solid var(--border)", borderRadius: 8, padding: "7px 10px", minWidth: 220 }}
        />
        <input
          value={description}
          onChange={(e) => setDescription(e.target.value)}
          placeholder="description (optional)"
          style={{ background: "var(--bg)", color: "var(--fg)", border: "1px solid var(--border)", borderRadius: 8, padding: "7px 10px", minWidth: 240 }}
        />
        {isNew && (
          <button
            className="dy-btn"
            onClick={() => {
              setGalleryQuery("");
              setGallery(true);
            }}
            title="Browse example workflows to start from"
          >
            Examples
          </button>
        )}
        {gallery && (
          <StarterGallery
            onPick={(s) => loadSpec(s.spec)}
            onBlank={() => loadSpec(SAMPLE)}
            onClose={() => setGallery(false)}
            autoOpenDefault={(savedCount ?? 0) === 0}
            initialQuery={galleryQuery}
            allowWorkflows={isNew}
            onAddBlock={(block) => {
              // Into what the canvas is editing, as the rail's insert does:
              // the loop's body when the workflow repeats, else the workflow.
              const editing = wfLoop && parsed.model ? modelToYaml(loopBodyModel(parsed.model, wfLoop)) : spec;
              const added = applySnippet(editing, block);
              if (added.spec === undefined) return added.error;
              if (wfLoop) {
                const body = parseModel(added.spec).model;
                if (!body) return "the block could not be added to the loop's body";
                setSpec(modelToYaml(applyLoopBody(wfLoop, body)));
              } else {
                setSpec(added.spec);
              }
              setGallery(false);
              return undefined;
            }}
          />
        )}
        <div className="dy-seg" style={{ display: "flex", gap: 4, background: "var(--panel)", border: "1px solid var(--border)", borderRadius: 8, padding: 3 }}>
          {(["visual", "yaml"] as const).map((v) => {
            const disabled = v === "visual" && locked;
            return (
              <button
                key={v}
                onClick={() => !disabled && setView(v)}
                disabled={disabled}
                className={`dy-pill ${view === v ? "dy-pill-active" : ""}`}
                style={{
                  cursor: disabled ? "not-allowed" : "pointer",
                  textTransform: "capitalize",
                  opacity: disabled ? 0.5 : 1,
                }}
                title={
                  disabled
                    ? "This workflow uses features the visual editor can't edit — use the YAML tab."
                    : undefined
                }
              >
                {v}
              </button>
            );
          })}
        </div>
        <div style={{ flex: 1 }} />
        {!isNew && (
          <>
            <button onClick={onSyncGit} disabled={busy} className="dy-btn" title="Open a pull request with this DAG as edited here. It is not saved: the workflow changes when the pull request merges">
              Sync to Git
            </button>
            <button onClick={onRun} disabled={busy} className="dy-btn dy-btn-primary">
              ▶ Run
            </button>
            {isAdmin && (
              <button onClick={onDelete} disabled={busy} className="dy-btn dy-btn-danger">
                Delete
              </button>
            )}
          </>
        )}
        <button onClick={onSave} disabled={busy} className="dy-btn dy-btn-primary">
          {busy ? "Saving…" : "Save"}
        </button>
      </div>

      {error && <p style={{ color: "var(--red)", marginBottom: 8 }}>{error}</p>}
      {locked && <VisualLockedNotice reasons={support.reasons} />}
      {/* Saved workflows only: a workflow that does not exist yet has no state
          to change and no history to show. */}
      {!isNew && (
        <WorkflowLifecycle
          id={id!}
          state={wfState}
          version={wfVersion}
          onChanged={load}
        />
      )}
      {prUrl && (
        <p style={{ marginBottom: 8 }}>
          Pull request opened (nothing was saved here: the workflow changes when it merges):{" "}
          <a href={prUrl} target="_blank" rel="noreferrer">
            {prUrl}
          </a>
          {descNotProposed && " The description is not part of the spec, so the change to it was not proposed."}
        </p>
      )}

      {/* Visual mode only. The bar rewrites the spec wholesale, which in the
          YAML view would reformat the text under the user's cursor — and "don't
          make me edit YAML for this" is the point of the control. */}
      {view === "visual" && parsed.model && (
        <WorkflowLoopBar model={parsed.model} onChange={(m) => setSpec(modelToYaml(m))} />
      )}

      <div style={{ flex: 1, minHeight: 320, border: "1px solid var(--border)", borderRadius: 10, overflow: "hidden" }}>
        {view === "yaml" ? (
          <Editor
            height="100%"
            defaultLanguage="yaml"
            theme="vs-dark"
            value={spec}
            onChange={(v) => setSpec(v ?? "")}
            options={{ minimap: { enabled: false }, fontSize: 13, tabSize: 2, scrollBeyondLastLine: false }}
          />
        ) : parsed.model ? (
          // A looping workflow is drawn as the graph the user wrote, not as the
          // single `loop-pass` node the spec holds: the canvas edits the loop's
          // *body*, and `applyLoopBody` folds each edit back into the wrapper.
          // `key` re-seeds the canvas when the loop is added or removed, since
          // the task list it's drawing is swapped wholesale at that moment.
          <EditableDag
            key={wfLoop ? "loop-body" : "top-level"}
            model={wfLoop ? loopBodyModel(parsed.model, wfLoop) : parsed.model}
            onChange={(m) => setSpec(modelToYaml(wfLoop ? applyLoopBody(wfLoop, m) : m))}
            imageField={(ctx) => <RecipeImageField {...ctx} />}
            onBrowse={(q) => {
              setGalleryQuery(q);
              setGallery(true);
            }}
          />
        ) : (
          <div style={{ padding: 16, color: "var(--red)" }}>
            Can&apos;t render graph: {parsed.error}. Fix it in the YAML view.
          </div>
        )}
      </div>

      {!isNew && id && <ScheduleDrawer workflowId={id} />}
    </div>
  );
}

/// Why Visual mode is off. The headline is the whole message for most people;
/// the field list is there for the one who wants to know which line to change,
/// capped so a fan-out over twenty tasks doesn't push the editor off screen.
function VisualLockedNotice({ reasons }: { reasons: string[] }) {
  const SHOWN = 4;
  return (
    <div
      style={{
        marginBottom: 8,
        padding: "9px 12px",
        borderRadius: 8,
        border: "1px solid rgba(210,153,34,0.45)",
        background: "rgba(210,153,34,0.10)",
        fontSize: 13,
      }}
    >
      <span style={{ color: "var(--amber)" }}>
        This workflow uses features the visual editor can&apos;t edit — use the YAML tab.
      </span>
      {reasons.length > 0 && (
        <ul style={{ margin: "6px 0 0", paddingLeft: 20, color: "var(--muted)", fontSize: 12 }}>
          {reasons.slice(0, SHOWN).map((r) => (
            <li key={r}>{r}</li>
          ))}
          {reasons.length > SHOWN && <li>…and {reasons.length - SHOWN} more</li>}
        </ul>
      )}
    </div>
  );
}
