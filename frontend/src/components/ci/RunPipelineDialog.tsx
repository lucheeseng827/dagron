"use client";

// Run one of a repository's pipelines by hand: the ref, the pipeline (those
// whose `on:` takes `dispatch`), and its inputs. What runs, and with what
// right, is dagron-ci's to decide, as for the same request from a terminal;
// see src/lib/run-pipeline.ts.

import { useEffect, useRef, useState } from "react";
import Link from "next/link";
import { listDispatchable, requestCiRun } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import type { CiRunAnswer } from "@/lib/tf-lock";
import {
  fullRef,
  initialValues,
  keyFor,
  problems,
  runRequest,
  type Dispatchable,
  type DispatchListing,
} from "@/lib/run-pipeline";

export default function RunPipelineDialog({
  repo,
  refs,
  onClose,
}: {
  /// `host/owner/name`.
  repo: string;
  /// The refs the page knows, for the picker: branches and tags.
  refs: string[];
  onClose: () => void;
}) {
  const [ref, setRef] = useState(refs.includes("refs/heads/main") ? "refs/heads/main" : (refs[0] ?? "refs/heads/main"));
  const [listing, setListing] = useState<DispatchListing | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [file, setFile] = useState<string>("");
  const [values, setValues] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [asked, setAsked] = useState<CiRunAnswer | null>(null);
  // One key per request: a double click, or a send that timed out and is sent
  // again, is the same run; a changed request is a new one (keyFor).
  const lastKey = useRef<{ body: string; key: string } | null>(null);
  const mint = () => `console-${crypto.randomUUID?.() ?? Math.random().toString(36).slice(2)}`;
  const dialog = useRef<HTMLDivElement>(null);

  // Focus moves into the dialog when it opens, stays in it (Tab and
  // Shift+Tab wrap), and goes back to what opened it when it closes. The
  // dialog itself holds it when no control can: while a run is asked for,
  // every control is disabled, the pressed Run button included, and a
  // browser drops focus from a control that becomes disabled.
  useEffect(() => {
    const opener = document.activeElement as HTMLElement | null;
    (dialog.current?.querySelector<HTMLElement>("input, select, button") ?? dialog.current)?.focus();
    return () => opener?.focus?.();
  }, []);
  const keepFocus = (e: React.KeyboardEvent) => {
    if (e.key !== "Tab" || !dialog.current) return;
    const all = Array.from(
      dialog.current.querySelectorAll<HTMLElement>(
        "a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), summary, [tabindex]:not([tabindex='-1'])",
      ),
    );
    if (all.length === 0) {
      e.preventDefault();
      dialog.current.focus();
      return;
    }
    const [first, last] = [all[0], all[all.length - 1]];
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault();
      first.focus();
    } else if (!all.includes(document.activeElement as HTMLElement)) {
      // On the dialog itself: into its controls, from the end Tab goes to.
      e.preventDefault();
      (e.shiftKey ? last : first).focus();
    }
  };
  useEffect(() => {
    const at = document.activeElement as HTMLButtonElement | null;
    if (busy && (!at || !dialog.current?.contains(at) || at.disabled)) dialog.current?.focus();
  }, [busy]);

  useEffect(() => {
    let current = true;
    setLoading(true);
    setError(null);
    listDispatchable(repo, fullRef(ref))
      .then((l) => {
        if (!current) return;
        setListing(l);
        const first = l.pipelines[0];
        setFile(first?.file ?? "");
        setValues(first ? initialValues(first) : {});
      })
      .catch((e) => current && (setListing(null), setError(errMsg(e))))
      .finally(() => current && setLoading(false));
    return () => {
      current = false;
    };
  }, [repo, ref]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && !busy && onClose();
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose, busy]);

  const pipeline: Dispatchable | undefined = listing?.pipelines.find((p) => p.file === file);
  const wrong = pipeline ? problems(pipeline, values) : {};

  const run = async () => {
    if (!pipeline || !listing) return;
    setBusy(true);
    setError(null);
    try {
      const body = runRequest(listing, pipeline, values);
      lastKey.current = keyFor(lastKey.current, body, mint);
      setAsked(await requestCiRun(body, lastKey.current.key));
    } catch (e) {
      setError(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      style={{ position: "fixed", inset: 0, zIndex: 50, background: "rgba(0,0,0,0.6)", display: "flex", alignItems: "center", justifyContent: "center", padding: 24 }}
      onClick={busy ? undefined : onClose}
      role="presentation"
    >
      <div
        ref={dialog}
        onClick={(e) => e.stopPropagation()}
        onKeyDown={keepFocus}
        role="dialog"
        aria-modal="true"
        aria-label="Run pipeline"
        aria-busy={busy}
        tabIndex={-1}
        style={{ outline: "none", width: "min(640px, 94vw)", maxHeight: "88vh", overflow: "auto", background: "var(--panel)", border: "1px solid var(--border)", borderRadius: 12, boxShadow: "0 20px 60px rgba(0,0,0,0.5)" }}
      >
        <header style={{ padding: "14px 18px", borderBottom: "1px solid var(--border)" }}>
          <strong style={{ fontSize: 15 }}>Run pipeline</strong>
          <div style={{ color: "var(--muted)", fontSize: 12, marginTop: 2 }}>
            A pipeline of <span className="mono">{repo}</span> whose <span className="mono">on:</span> takes{" "}
            <span className="mono">dispatch</span>, run at a ref as you. Its environment&apos;s policy and its approvals still decide.
          </div>
        </header>
        <div style={{ padding: 18, display: "flex", flexDirection: "column", gap: 14, fontSize: 13 }}>
          <label style={{ display: "flex", flexDirection: "column", gap: 4 }}>
            <span style={{ color: "var(--dim)" }}>Ref</span>
            <input
              list="run-pipeline-refs"
              value={ref}
              onChange={(e) => setRef(e.target.value)}
              disabled={busy || asked !== null}
              className="mono"
            />
            <datalist id="run-pipeline-refs">
              {refs.map((r) => (
                <option key={r} value={r} />
              ))}
            </datalist>
            {listing && (
              <span style={{ color: "var(--dim)", fontSize: 12 }}>
                at <span className="mono">{listing.sha.slice(0, 12)}</span>
              </span>
            )}
          </label>

          {loading && <p className="dy-empty" style={{ margin: 0 }}>Reading the ref&apos;s pipelines…</p>}
          {listing && listing.pipelines.length === 0 && !loading && (
            <p style={{ margin: 0 }}>No pipeline at this ref takes a dispatch.</p>
          )}
          {listing && listing.pipelines.length > 0 && (
            <label style={{ display: "flex", flexDirection: "column", gap: 4 }}>
              <span style={{ color: "var(--dim)" }}>Pipeline</span>
              <select
                value={file}
                disabled={busy || asked !== null}
                onChange={(e) => {
                  const p = listing.pipelines.find((x) => x.file === e.target.value);
                  setFile(e.target.value);
                  setValues(p ? initialValues(p) : {});
                }}
              >
                {listing.pipelines.map((p) => (
                  <option key={p.file} value={p.file}>
                    {p.name} ({p.file})
                  </option>
                ))}
              </select>
            </label>
          )}

          {pipeline &&
            pipeline.inputs.map((i) => (
              <label key={i.name} style={{ display: "flex", flexDirection: "column", gap: 4 }}>
                <span>
                  <span className="mono">{i.name}</span>
                  {i.required && <span style={{ color: "var(--red)" }}> *</span>}
                  {i.description && <span style={{ color: "var(--dim)" }}> · {i.description}</span>}
                </span>
                <input
                  value={values[i.name] ?? ""}
                  placeholder={i.default ?? ""}
                  aria-invalid={wrong[i.name] ? true : undefined}
                  disabled={busy || asked !== null}
                  onChange={(e) => setValues((v) => ({ ...v, [i.name]: e.target.value }))}
                />
                {wrong[i.name] && <span style={{ color: "var(--red)", fontSize: 12 }}>{wrong[i.name]}</span>}
              </label>
            ))}

          {listing && listing.others.length > 0 && (
            <details style={{ color: "var(--dim)", fontSize: 12 }}>
              <summary>{listing.others.length} other pipeline file{listing.others.length === 1 ? "" : "s"}, not offered</summary>
              <ul style={{ margin: "6px 0 0", paddingLeft: 18 }}>
                {listing.others.map((o) => (
                  <li key={o.file}>
                    <span className="mono">{o.file}</span>: {o.why}
                  </li>
                ))}
              </ul>
            </details>
          )}

          {error && <p style={{ color: "var(--red)", margin: 0 }}>{error}</p>}
          {asked && (
            <p style={{ margin: 0, color: asked.state === "failed" || asked.state === "skipped" ? "var(--red)" : undefined }}>
              {asked.state === "failed" || asked.state === "skipped" ? (
                <>dagron-ci did not start it ({asked.state}): {asked.reason || "no reason given"}</>
              ) : (asked.engine_runs ?? []).length > 0 ? (
                (asked.engine_runs ?? []).map((r) => (
                  <Link key={r.id} href={`/runs/detail/?id=${encodeURIComponent(r.id)}`} style={{ color: "var(--blue)", marginRight: 10 }}>
                    Open run {r.id.slice(0, 12)}
                  </Link>
                ))
              ) : (
                <>Queued as dagron-ci event <span className="mono">{asked.id.slice(0, 12)}</span>: its run appears in Runs once started.</>
              )}
            </p>
          )}
        </div>
        <footer style={{ display: "flex", justifyContent: "flex-end", gap: 8, padding: "12px 18px", borderTop: "1px solid var(--border)" }}>
          <button onClick={onClose} disabled={busy} className="dy-btn">
            {asked ? "Close" : "Cancel"}
          </button>
          {!asked && (
            <button
              onClick={run}
              disabled={busy || loading || !pipeline || Object.keys(wrong).length > 0}
              className="dy-btn dy-btn-primary"
            >
              {busy ? "Asking…" : "▶ Run"}
            </button>
          )}
        </footer>
      </div>
    </div>
  );
}
