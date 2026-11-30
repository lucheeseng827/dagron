"use client";

// One plan waiting for a decision: read it, then approve or reject it.
//
// Nothing here is pasted or typed except the comment. The page fetches the
// envelope the gate binds, hashes the bytes it fetched, explains those bytes,
// shows the setup they carry, and — on approval — sends back the hash of what
// it explained. The gateway refuses the approval (409) unless the stored bytes
// still have that hash, and the pipeline's apply job runs nothing else
// (`sha256sum -c review/approved.sha256`). So "the plan someone read" and "the
// plan that runs" are one plan by construction, not by care.

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import Link from "next/link";
import { useToast } from "@/components/Toasts";
import { ForgeLink } from "@/components/ForgeLink";
import { Explanation } from "@/components/state/Explanation";
import {
  approveTask,
  explainStatePlan,
  getArtifactBytes,
  getRun,
  listApprovals,
  listRunArtifacts,
  rejectTask,
} from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { commitUrl, forgeRepoOf, repoUrl } from "@/lib/forge";
import { useForgeKind } from "@/lib/forge-prefs";
import { absTime, timeAgo } from "@/lib/time";
import {
  approvalDigests,
  digestHex,
  envelopeOf,
  parseEnvelope,
  provenance,
  rebuildRunArtifact,
  setupOf,
  sqlByModel,
  verify,
  type Envelope,
  type Provenance,
} from "@/lib/state-pending";
import type { PendingApproval, RunDetail, StateExplanation } from "@/types/dagron";

type Loaded = {
  gate: PendingApproval;
  /// The envelope's `<task>/<name>`, and the hash of the bytes this page read.
  path: string;
  digest: string;
  verified: "match" | "changed" | "missing";
  envelope: Envelope;
  /// Null for an empty plan: the API answers 422, "nothing to rebuild".
  explanation: StateExplanation | null;
};

export function PendingPlan({ runId, taskId }: { runId: string; taskId: string }) {
  const toast = useToast();
  const [loaded, setLoaded] = useState<Loaded | null>(null);
  const [gone, setGone] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [comment, setComment] = useState("");
  const [busy, setBusy] = useState(false);
  const [decided, setDecided] = useState<"approved" | "rejected" | null>(null);

  const load = useCallback(
    async (signal: AbortSignal) => {
      setError(null);
      try {
        const gate = (await listApprovals()).find((g) => g.run_id === runId && g.task_id === taskId);
        if (signal.aborted) return;
        if (!gate) {
          setGone(true);
          return;
        }
        const entry = envelopeOf(gate);
        if (!entry) {
          setError("This gate binds no state-envelope.json, so it is not a state plan's. Decide it on the Approvals page.");
          return;
        }
        const bytes = await getArtifactBytes(entry.url, signal);
        const digest = await digestHex(bytes);
        const parsed = parseEnvelope(bytes);
        if ("error" in parsed) {
          setError(parsed.error);
          return;
        }
        let explanation: StateExplanation | null = null;
        try {
          explanation = await explainStatePlan(parsed.envelope);
        } catch (e) {
          if (!errMsg(e).startsWith("422")) throw e;
        }
        if (signal.aborted) return;
        setLoaded({ gate, path: entry.path, digest, verified: verify(entry.sha256, digest), envelope: parsed.envelope, explanation });
      } catch (e) {
        if (!signal.aborted) setError(errMsg(e));
      }
    },
    [runId, taskId],
  );

  useEffect(() => {
    const ctl = new AbortController();
    load(ctl.signal);
    return () => ctl.abort();
  }, [load]);

  const decide = async (approve: boolean) => {
    if (!loaded) return;
    const { gate } = loaded;
    if (
      !approve &&
      !confirm(
        "Reject this plan? Nothing rebuilds and committed state stays where it is, so these models come back in the next plan. To keep a change out of the warehouse, revert it.",
      )
    ) {
      return;
    }
    setBusy(true);
    try {
      if (approve) await approveTask(gate.run_id, gate.task_id, comment, approvalDigests(gate, loaded.path, loaded.digest));
      else await rejectTask(gate.run_id, gate.task_id, comment);
      setDecided(approve ? "approved" : "rejected");
      toast(approve ? "Approved: apply runs exactly these bytes" : "Rejected");
    } catch (e) {
      toast(errMsg(e), "error");
    } finally {
      setBusy(false);
    }
  };

  const back = (
    <Link href="/state/" style={{ color: "var(--blue)", fontSize: 13 }}>
      ← Pending
    </Link>
  );

  if (gone && !decided) {
    return (
      <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
        {back}
        <div className="dy-card">
          This plan is not waiting for a decision any more: it was decided, its approval timed out, or its run was
          cancelled.
        </div>
        <FollowThrough runId={runId} />
      </div>
    );
  }
  if (error) {
    return (
      <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
        {back}
        <div className="dy-card" style={{ color: "var(--red)" }}>
          {error}
        </div>
      </div>
    );
  }
  if (!loaded) {
    return (
      <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
        {back}
        <div className="dy-card dy-empty">Fetching the plan the gate binds…</div>
      </div>
    );
  }

  const { gate, envelope, explanation, verified, digest } = loaded;
  const from = provenance(envelope);
  const canApprove = gate.can_approve && verified === "match" && explanation !== null;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
      {back}

      <div className="dy-card" style={{ display: "flex", flexDirection: "column", gap: 6 }}>
        <PlanHeading from={from} />
        <div style={{ fontSize: 12.5, color: "var(--dim)" }} title={gate.since ? absTime(gate.since) : undefined}>
          waiting {gate.since ? timeAgo(gate.since).replace(" ago", "") : "—"} on{" "}
          <Link
            href={`/runs/detail/?id=${encodeURIComponent(gate.run_id)}&task=${encodeURIComponent(gate.task_name)}`}
            className="mono"
            style={{ color: "var(--blue)" }}
          >
            {gate.workflow_name ?? "run"} / {gate.task_name}
          </Link>
        </div>
        {gate.message && <div style={{ whiteSpace: "pre-wrap" }}>{gate.message}</div>}
        <div style={{ fontSize: 12.5, color: verified === "match" ? "var(--dim)" : "var(--red)" }}>
          {verified === "match" && (
            <>
              Reading <span className="mono">{loaded.path}</span>, sha256{" "}
              <span className="mono" title={digest}>
                {digest.slice(0, 16)}
              </span>{" "}
              — the bytes the gate binds. Approving sends back this hash.
            </>
          )}
          {verified === "changed" && (
            <>
              The bytes fetched (sha256 <span className="mono">{digest.slice(0, 16)}</span>) are not the ones the gate
              lists. Reload before deciding.
            </>
          )}
          {verified === "missing" && <>The gate lists no digest for {loaded.path} yet, so there is nothing to approve.</>}
        </div>
      </div>

      {explanation ? (
        <Explanation explanation={explanation} sql={sqlByModel(envelope)} />
      ) : (
        <div className="dy-card dy-empty">Nothing to rebuild — this plan is empty.</div>
      )}

      <SetupCard envelope={envelope} />

      {decided ? (
        <>
          <div className="dy-card">
            {decided === "approved" ? (
              <>
                <strong>Approved.</strong> The pipeline&apos;s apply job checks these bytes against your hash, submits
                them, and waits for the rebuild;{" "}
                {from.kind === "restate"
                  ? "a restatement has no commit job — the target's committed state stays as it is."
                  : "its commit job advances the target's state once the rebuild has succeeded."}
              </>
            ) : (
              <>
                <strong>Rejected.</strong> Nothing rebuilds.{" "}
                {from.kind === "restate"
                  ? "Dispatch the restatement again to ask anew."
                  : "These models come back in the next plan for this target."}
              </>
            )}
          </div>
          <FollowThrough runId={gate.run_id} />
        </>
      ) : (
        <div className="dy-card" style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
          <input
            value={comment}
            onChange={(e) => setComment(e.target.value)}
            placeholder="Comment (optional, recorded with your decision)"
            maxLength={2000}
            aria-label="Comment"
            style={{ flex: "1 1 280px", minWidth: 0 }}
          />
          {(gate.approvers.length > 0 || gate.not_triggerer) && (
            <span style={{ fontSize: 12.5, color: "var(--dim)", flexBasis: "100%" }}>
              {gate.approvers.length > 0 && (
                <>
                  Who may decide: <span className="mono">{gate.approvers.join(", ")}</span>
                </>
              )}
              {gate.approvers.length > 0 && gate.not_triggerer && " · "}
              {gate.not_triggerer && "whoever pushed the merge may not approve its rebuild"}
            </span>
          )}
          <div style={{ marginLeft: "auto", display: "flex", gap: 8 }}>
            <button
              onClick={() => decide(true)}
              disabled={busy || !canApprove}
              className="dy-btn dy-btn-primary"
              title={
                !gate.can_approve
                  ? "You are not allowed to approve this gate"
                  : verified !== "match"
                    ? "The bytes read here are not the ones the gate binds"
                    : explanation === null
                      ? "An empty plan has nothing to approve"
                      : "Approve exactly the plan shown on this page"
              }
            >
              ✓ Approve
            </button>
            <button
              onClick={() => decide(false)}
              disabled={busy || !gate.can_reject}
              className="dy-btn dy-btn-danger"
              title={gate.can_reject ? undefined : "You are not allowed to reject this gate"}
            >
              ✕ Reject
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

/// What the plan is and where it came from: a rebuild or a restatement, for
/// which target, at which commit of which repository — the commit and the
/// repository linked to their forge, as the Repositories page links them.
function PlanHeading({ from }: { from: Provenance }) {
  const forge = forgeRepoOf(from.repo);
  const { kind } = useForgeKind(forge?.host ?? null);
  const what = from.kind === "restate" ? "Restatement" : "Rebuild";
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
      <div style={{ fontWeight: 600, fontSize: 16 }}>
        {from.target ? (
          <>
            {what} for {from.target}
          </>
        ) : (
          `${what}`
        )}
        {from.commit && (
          <span className="mono" style={{ fontWeight: 400 }}>
            {" "}
            <span style={{ color: "var(--muted)" }}>at</span>{" "}
            <ForgeLink
              href={forge && kind ? commitUrl(forge, kind, from.commit) : null}
              title={from.commit}
              style={forge && kind ? undefined : { color: "var(--muted)" }}
            >
              {from.commit.slice(0, 12)}
            </ForgeLink>
          </span>
        )}
      </div>
      {(from.repo || from.kind === "restate") && (
        <div style={{ fontSize: 12.5, color: "var(--dim)" }}>
          {from.repo && (
            <>
              in{" "}
              <ForgeLink href={forge ? repoUrl(forge) : null} className="mono">
                {from.repo}
              </ForgeLink>
            </>
          )}
          {from.repo && from.kind === "restate" && " · "}
          {from.kind === "restate" && "a restatement neither reads nor advances the target's committed state"}
        </div>
      )}
    </div>
  );
}

/// The setup the plan runs with, read-only. It came from the target manifest
/// and is part of the bytes being approved: a command changed after review would
/// change the hash.
function SetupCard({ envelope }: { envelope: Envelope }) {
  const s = setupOf(envelope);
  const row = (label: string, value: ReactNode) => (
    <>
      <dt style={{ color: "var(--dim)" }}>{label}</dt>
      <dd style={{ margin: 0, minWidth: 0, overflowWrap: "anywhere" }}>{value}</dd>
    </>
  );
  return (
    <div className="dy-card">
      <div className="dy-subtitle" style={{ marginBottom: 8 }}>
        What runs for each model — from the target manifest, and part of what you approve
      </div>
      <dl style={{ display: "grid", gridTemplateColumns: "max-content 1fr", gap: "6px 16px", margin: 0, fontSize: 13 }}>
        {row("Command", <code className="mono">{JSON.stringify(s.command)}</code>)}
        {s.env.length > 0 &&
          row(
            "Env",
            <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
              {s.env.map(([k, v]) => (
                <code key={k} className="mono">
                  {k}={v}
                </code>
              ))}
            </div>,
          )}
        {s.secretEnv.length > 0 &&
          row(
            "Secrets",
            <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
              {s.secretEnv.map(([k, secret]) => (
                <span key={k}>
                  <code className="mono">{k}</code> from secret <code className="mono">{secret}</code>
                </span>
              ))}
            </div>,
          )}
        {row(
          "Ordering",
          <>
            {s.ordering}
            {s.graphModels !== null && <span style={{ color: "var(--dim)" }}> · project graph of {s.graphModels} models</span>}
          </>,
        )}
        {(s.maxAttempts !== null || s.timeoutSecs !== null) &&
          row(
            "Per model",
            [s.maxAttempts !== null && `${s.maxAttempts} attempts`, s.timeoutSecs !== null && `${s.timeoutSecs}s timeout`]
              .filter(Boolean)
              .join(" · "),
          )}
        {s.workflowName && row("Run", <span className="mono">{s.workflowName}</span>)}
        {s.tags.length > 0 && row("Tags", <span className="mono">{s.tags.join(", ")}</span>)}
      </dl>
    </div>
  );
}

const TERMINAL = new Set(["succeeded", "failed", "cancelled"]);
const RUN_ID = /^[A-Za-z0-9-]{1,64}$/;

/// Where the pipeline is now: its jobs' statuses, and the rebuild run once the
/// apply job has written its id (`rebuild-run`). Polls until the pipeline's run
/// is over.
function FollowThrough({ runId }: { runId: string }) {
  const [run, setRun] = useState<RunDetail | null>(null);
  const [rebuild, setRebuild] = useState<string | null>(null);
  const found = useRef<string | null>(null);

  useEffect(() => {
    let over = false;
    const tick = async () => {
      try {
        const r = await getRun(runId);
        if (over) return;
        setRun(r);
        if (!found.current) {
          const listing = await listRunArtifacts(runId).catch(() => null);
          const at = listing && rebuildRunArtifact(listing);
          if (at) {
            const bytes = await getArtifactBytes(
              `/api/runs/${encodeURIComponent(runId)}/artifacts/${encodeURIComponent(at.task)}/${encodeURIComponent(at.name)}`,
            );
            const id = new TextDecoder().decode(bytes).trim().split("\n")[0];
            if (RUN_ID.test(id)) {
              found.current = id;
              setRebuild(id);
            }
          }
        }
        if (TERMINAL.has(r.status)) over = true;
      } catch {
        // The next tick tries again.
      }
    };
    tick();
    const t = setInterval(() => {
      if (!over) tick();
    }, 5_000);
    return () => {
      over = true;
      clearInterval(t);
    };
  }, [runId]);

  if (!run) return null;
  return (
    <div className="dy-card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
      <div className="dy-subtitle">
        Where it is now —{" "}
        <Link href={`/runs/detail/?id=${encodeURIComponent(runId)}`} style={{ color: "var(--blue)" }}>
          {run.name ?? "the pipeline's run"}
        </Link>{" "}
        is {run.status}
      </div>
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
        {run.tasks.map((t) => (
          <span key={t.id} className="dy-pill mono">
            {t.name}: {t.status.replace("_", " ")}
          </span>
        ))}
      </div>
      {rebuild && (
        <div style={{ fontSize: 13 }}>
          Rebuild run:{" "}
          <Link href={`/runs/detail/?id=${encodeURIComponent(rebuild)}`} className="mono" style={{ color: "var(--blue)" }}>
            {rebuild}
          </Link>
        </div>
      )}
    </div>
  );
}
