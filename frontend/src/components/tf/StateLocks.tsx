"use client";

// Run detail: a Terraform state lock one of the run's jobs was blocked by, and
// the way to ask for its release without leaving dagron. Asking starts the
// repository's unlock pipeline, which waits for an approval (who may decide is
// the pipeline's): nothing is released by this button alone.

import { useEffect, useState } from "react";
import Link from "next/link";
import { getArtifactBytes, listRunArtifacts, requestCiRun, runArtifactUrl } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { parseTfLock, TF_LOCK_ARTIFACT, unlockOutcome, unlockRequest, type TfLock } from "@/lib/tf-lock";
import type { RunTrigger } from "@/types/dagron";

export default function StateLocks({ runId, trigger }: { runId: string; trigger: RunTrigger | null | undefined }) {
  // Each lock with the run it was read from: a card pairs a lock with this
  // run's trigger (its repository and ref), never with another run's.
  const [locks, setLocks] = useState<{ runId: string; lock: TfLock }[]>([]);
  useEffect(() => {
    let current = true;
    setLocks([]);
    const found: { runId: string; lock: TfLock }[] = [];
    (async () => {
      try {
        // Every page: a lock.json may sort past the first.
        let after: string | undefined;
        do {
          const page = await listRunArtifacts(runId, after);
          for (const a of page.artifacts.filter((a) => a.name === TF_LOCK_ARTIFACT)) {
            const parsed = parseTfLock(a.task, await getArtifactBytes(runArtifactUrl(runId, a.task, a.name)));
            if ("lock" in parsed) found.push({ runId, lock: parsed.lock });
          }
          after = page.next ?? undefined;
        } while (after && current);
        if (current) setLocks(found);
      } catch {
        // No index (the SQLite build), or a page that failed: what the pages
        // before it found is still shown.
        if (current) setLocks(found);
      }
    })();
    return () => {
      current = false;
    };
  }, [runId]);
  const mine = locks.filter((l) => l.runId === runId);
  if (mine.length === 0) return null;
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8, padding: "8px 24px" }}>
      {mine.map(({ lock: l }) => (
        <LockCard key={`${runId}/${l.task}/${l.id}`} lock={l} trigger={trigger} />
      ))}
    </div>
  );
}

function LockCard({ lock, trigger }: { lock: TfLock; trigger: RunTrigger | null | undefined }) {
  const [busy, setBusy] = useState(false);
  const [asked, setAsked] = useState<ReturnType<typeof unlockOutcome> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const request = unlockRequest(lock, trigger);

  const ask = async () => {
    if (!request) return;
    if (
      !confirm(
        `Ask for the release of the "${lock.stack}" stack's state lock ${lock.id}?\n\n` +
          "It starts the repository's unlock pipeline, which waits for an approver. Releasing a lock " +
          "its holder still has lets two applies write one state: approve only once no apply of this " +
          "stack is running anywhere.",
      )
    ) {
      return;
    }
    setBusy(true);
    setError(null);
    try {
      setAsked(unlockOutcome(await requestCiRun(request.body, request.key)));
    } catch (e) {
      setError(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="dy-card" role="status" style={{ borderLeft: "4px solid var(--red)", display: "flex", flexDirection: "column", gap: 6 }}>
      <div style={{ fontWeight: 600 }}>
        🔒 The <span className="mono">{lock.stack}</span> stack&apos;s state is locked
        <span style={{ color: "var(--dim)", fontWeight: 400 }}> · {lock.task} waited for it, and gave up</span>
      </div>
      <div className="mono" style={{ fontSize: 12.5, color: "var(--muted)", display: "grid", gridTemplateColumns: "max-content 1fr", columnGap: 12 }}>
        <span>held by</span>
        <span>{lock.who || "—"}</span>
        <span>for</span>
        <span>{lock.operation || "—"}</span>
        <span>since</span>
        <span>{lock.created || "—"}</span>
        <span>lock id</span>
        <span>{lock.id}</span>
      </div>
      <div style={{ fontSize: 13 }}>
        If its holder is still at work, wait and run this again. If nobody holds it any more (a job killed while it
        applied), ask for its release: an approver confirms, and the{" "}
        <span className="mono">{lock.unlock_pipeline}</span> pipeline releases it, on the record.
      </div>
      <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
        <button
          className="dy-btn dy-btn-danger"
          onClick={ask}
          disabled={busy || !request || (asked !== null && asked.kind !== "failed")}
          title={request ? undefined : "This run was not started by dagron-ci, so there is no repository to ask"}
        >
          {asked && asked.kind !== "failed" ? "Unlock requested" : busy ? "Asking…" : "Request unlock"}
        </button>
        {asked && (
          <span style={{ fontSize: 13, color: asked.kind === "failed" ? "var(--red)" : undefined }}>
            {asked.text}
            {asked.kind !== "failed" && (
              <>
                {": "}
                <Link href="/approvals/" style={{ color: "var(--blue)" }}>
                  Approvals
                </Link>
              </>
            )}
          </span>
        )}
        {error && <span style={{ color: "var(--red)", fontSize: 13 }}>{error}</span>}
      </div>
    </div>
  );
}
