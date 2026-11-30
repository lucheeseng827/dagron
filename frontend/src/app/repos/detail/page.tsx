"use client";

import { Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import Link from "next/link";
import { useSearchParams } from "next/navigation";
import { listRepoRefs } from "@/lib/dagron-api";
import { runColor, runReads } from "@/lib/adapter";
import { useLiveUpdates } from "@/lib/live";
import { absTime, timeAgo } from "@/lib/time";
import { ForgeKindPicker, ForgeLink } from "@/components/ForgeLink";
import RunPipelineDialog from "@/components/ci/RunPipelineDialog";
import { commitUrl, forgeRepoOf, refUrl, repoUrl, type ForgeKind, type ForgeRepo } from "@/lib/forge";
import { useForgeKind } from "@/lib/forge-prefs";
import type { RefRuns } from "@/types/dagron";

const TERMINAL = new Set(["succeeded", "failed", "cancelled"]);
const GRID = "minmax(160px, 1.1fr) 110px minmax(90px, 0.6fr) 110px minmax(220px, 2fr)";
/// How often a repository with a run in flight is read again.
const POLL_MS = 5000;

export default function RepoPage() {
  // useSearchParams() suspends during prerender; the static export build
  // fails without this boundary.
  return (
    <Suspense fallback={null}>
      <RepoPageInner />
    </Suspense>
  );
}

type Kind = "pulls" | "branches" | "tags" | "other";

const TITLES: Record<Kind, string> = {
  pulls: "Pull requests",
  branches: "Branches",
  tags: "Tags",
  other: "Other refs",
};

function kindOf(r: RefRuns): Kind {
  if (r.pr != null) return "pulls";
  if (r.ref.startsWith("refs/heads/")) return "branches";
  if (r.ref.startsWith("refs/tags/")) return "tags";
  return "other";
}

/// A ref as a person names it: a branch or a tag by its name, a pull request
/// by its number.
function shortRef(r: RefRuns): string {
  if (r.pr != null) return `#${r.pr}`;
  return r.ref.replace(/^refs\/(heads|tags)\//, "");
}

/// A repository's branches and pull requests, each with the runs for its
/// latest commit: the latest run of each pipeline for that commit, whether
/// a push started it or someone asked for it by hand.
///
/// It is read from the runs' own records, so a branch is here once CI has
/// run for it, and reads as its last run did. A pull request, a branch, a tag
/// and a commit open on the forge the record names. What is named is the
/// submitting service's word about another system, so each link is built in
/// src/lib/forge.ts from parts that pass a strict shape, only ever to
/// `https://` on the repository's own host; the author stays text.
function RepoPageInner() {
  const repo = useSearchParams().get("repo") ?? "";
  const [refs, setRefs] = useState<RefRuns[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [live] = useLiveUpdates();
  const [running, setRunning] = useState(false);
  // Where the repository is: its forge's host and path, and which kind of
  // forge that is — by the host's name, or as chosen here for one it does
  // not say.
  const forge = useMemo(() => forgeRepoOf(repo), [repo]);
  const { kind: forgeKind, choose } = useForgeKind(forge?.host ?? null);
  // The repository on screen. An answer for another one is dropped: going
  // from one repository to the next, the first's answer may come last, and
  // would put its refs under the second's name.
  const shown = useRef(repo);
  shown.current = repo;

  const load = useCallback(() => {
    if (!repo) return;
    const asked = repo;
    listRepoRefs(asked, 200)
      .then((rows) => {
        if (shown.current !== asked) return;
        setRefs(rows);
        setError(null);
      })
      .catch((e) => {
        if (shown.current === asked) setError(String(e));
      });
  }, [repo]);

  useEffect(() => {
    setRefs(null);
    load();
  }, [load]);

  // Read again while a run is in flight, and not otherwise: a repository at
  // rest changes only when something is pushed, and Refresh is one click.
  const active = useMemo(
    () => (refs ?? []).some((r) => r.runs.some((run) => !TERMINAL.has(run.status))),
    [refs],
  );
  useEffect(() => {
    if (!live || !active) return;
    const timer = setInterval(load, POLL_MS);
    return () => clearInterval(timer);
  }, [live, active, load]);

  const groups = useMemo(() => {
    const by: Record<Kind, RefRuns[]> = { pulls: [], branches: [], tags: [], other: [] };
    for (const r of refs ?? []) by[kindOf(r)].push(r);
    return by;
  }, [refs]);

  if (!repo) {
    return (
      <div className="dy-page dy-page-wide">
        <p className="dy-empty">
          No repository named. <Link href="/repos">Repositories</Link>
        </p>
      </div>
    );
  }

  return (
    <div className="dy-page dy-page-wide">
      <div className="dy-pagehead">
        <div style={{ minWidth: 0 }}>
          <h1 className="dy-h1 mono" style={{ marginBottom: 0, overflow: "hidden", textOverflow: "ellipsis" }}>
            <ForgeLink href={forge ? repoUrl(forge) : null} style={{ color: "inherit" }}>
              {repo}
            </ForgeLink>
          </h1>
          <p className="dy-subtitle">
            <Link href="/repos">Repositories</Link> · each branch and pull request, with the runs for its latest commit.
          </p>
          {forge && !forgeKind && <ForgeKindPicker host={forge.host} onChoose={choose} />}
        </div>
        <div style={{ display: "flex", gap: 10, alignItems: "center" }}>
          <Link href={`/runs/?trigger=ci&repo=${encodeURIComponent(repo)}`} className="dy-btn" title="Every run for this repository, newest first">
            All runs
          </Link>
          <button onClick={load} className="dy-btn">
            Refresh
          </button>
          <button onClick={() => setRunning(true)} className="dy-btn dy-btn-primary" title="Run a pipeline that takes a dispatch, at a branch or tag">
            ▶ Run pipeline
          </button>
        </div>
      </div>
      {running && (
        <RunPipelineDialog
          repo={repo}
          refs={[...groups.branches, ...groups.tags].map((r) => r.ref)}
          onClose={() => setRunning(false)}
        />
      )}

      {error && <p style={{ color: "var(--red)" }}>{error}</p>}

      {refs != null && refs.length === 0 && !error && (
        <p className="dy-empty">No run names this repository. A branch is listed once CI has run for it.</p>
      )}

      {(Object.keys(TITLES) as Kind[]).map((kind) =>
        groups[kind].length === 0 ? null : (
          <section key={kind} style={{ marginBottom: 22 }}>
            <h2 style={{ fontSize: 13, fontWeight: 600, color: "var(--muted)", margin: "0 0 8px" }}>
              {TITLES[kind]} <span style={{ color: "var(--dim)", fontWeight: 400 }}>{groups[kind].length}</span>
            </h2>
            <div className="dy-card" style={{ padding: 0, overflow: "hidden" }}>
              <div
                style={{
                  display: "grid",
                  gridTemplateColumns: GRID,
                  gap: 12,
                  padding: "11px 18px",
                  borderBottom: "1px solid var(--border)",
                  fontSize: 11,
                  fontWeight: 600,
                  color: "var(--dim)",
                  textTransform: "uppercase",
                  letterSpacing: "0.05em",
                }}
              >
                <div>{kind === "pulls" ? "Pull request" : "Ref"}</div>
                <div>Commit</div>
                <div>By</div>
                <div>Latest</div>
                <div>Runs</div>
              </div>
              {groups[kind].map((r) => (
                <RefRow key={r.ref} r={r} forge={forge} kind={forgeKind} />
              ))}
            </div>
          </section>
        ),
      )}
    </div>
  );
}

function RefRow({ r, forge, kind }: { r: RefRuns; forge: ForgeRepo | null; kind: ForgeKind | null }) {
  const at = forge && kind ? { forge, kind } : null;
  return (
    <div
      style={{
        display: "grid",
        gridTemplateColumns: GRID,
        gap: 12,
        alignItems: "center",
        padding: "10px 18px",
        borderBottom: "1px solid var(--border)",
        fontSize: 13.5,
      }}
    >
      <ForgeLink
        href={at && refUrl(at.forge, at.kind, r.ref, r.pr)}
        className="mono"
        style={{ fontWeight: 600, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}
        title={r.ref}
      >
        {shortRef(r)}
      </ForgeLink>
      <ForgeLink
        href={at && r.sha ? commitUrl(at.forge, at.kind, r.sha) : null}
        className="mono"
        style={{ color: "var(--muted)" }}
        title={r.sha ?? undefined}
      >
        {r.sha ? r.sha.slice(0, 10) : "—"}
      </ForgeLink>
      <span style={{ color: "var(--muted)", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
        {r.actor ?? "—"}
      </span>
      <span style={{ color: "var(--muted)" }} title={absTime(r.at)}>
        {timeAgo(r.at)}
      </span>
      <span style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
        {r.runs.map((run) => (
          <Link
            key={run.id}
            href={`/runs/detail/?id=${run.id}`}
            className="dy-pill"
            title={`${run.name ?? "run"}: ${runReads(run)}`}
            style={{ display: "inline-flex", alignItems: "center", gap: 6 }}
          >
            <span className="dy-dot dy-dot-sm" style={{ background: runColor(run) }} />
            {run.name ?? run.id.slice(0, 8)}
          </Link>
        ))}
      </span>
    </div>
  );
}
