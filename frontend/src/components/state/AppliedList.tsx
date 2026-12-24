"use client";

// The Applied tab: every rebuild a state plan made, newest first, and who let
// each one through — a person at its gate, the gate's timeout, or the target's
// auto_approve. Pending shows what waits for a decision; a plan the policy let
// through never waited, so this is where it is seen.
//
// No endpoint of its own: `GET /api/runs?source=plan` lists the rebuild runs,
// `GET /api/runs/specs` reads their provenance in one call, and the CI run each
// names says how it was approved (see src/lib/state-applied.ts).

import { useCallback, useEffect, useRef, useState } from "react";
import Link from "next/link";
import { ForgeLink } from "@/components/ForgeLink";
import { runColor, runReads } from "@/lib/adapter";
import { getRun, getRunSpecs, listRunArtifacts, listRuns } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { commitUrl, forgeRepoOf, repoUrl } from "@/lib/forge";
import { useForgeKind } from "@/lib/forge-prefs";
import { absTime, timeAgo } from "@/lib/time";
import { appliedByRun, approvalOf, approvalWords, isCheckSpec, PLAN_SOURCE, type AppliedPlan, type Approval } from "@/lib/state-applied";
import type { RunSummary } from "@/types/dagron";

/// Rows a page adds.
const PAGE = 25;

export function AppliedList() {
  const [runs, setRuns] = useState<RunSummary[] | null>(null);
  const [plans, setPlans] = useState<Map<string, AppliedPlan>>(() => new Map());
  // The runs that check what a plan rebuilt: listed with the rebuilds, and none of them.
  const [checks, setChecks] = useState<Set<string>>(() => new Set());
  const [shown, setShown] = useState(PAGE);
  const [older, setOlder] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // Run ids whose spec has been asked for: a spec never changes, so each is read
  // once however often the list is.
  const asked = useRef(new Set<string>());

  const load = useCallback(async () => {
    try {
      // One more than is shown, to know whether there is an older page.
      const list = await listRuns({ source: PLAN_SOURCE, limit: shown + 1 });
      const page = list.slice(0, shown);
      setRuns(page);
      setOlder(list.length > shown);
      setError(null);
      const missing = page.map((r) => r.id).filter((id) => !asked.current.has(id));
      if (missing.length > 0) {
        missing.forEach((id) => asked.current.add(id));
        try {
          const specs = await getRunSpecs(missing);
          const found = appliedByRun(specs);
          setPlans((had) => new Map([...had, ...found]));
          const checking = specs.filter((g) => isCheckSpec(g.yaml)).flatMap((g) => g.run_ids);
          setChecks((had) => new Set([...had, ...checking]));
        } catch {
          // Asked again on the next load.
          missing.forEach((id) => asked.current.delete(id));
        }
      }
    } catch (e) {
      setError(errMsg(e));
    }
  }, [shown]);

  useEffect(() => {
    load();
    // A rebuild that is running finishes; a merge adds one.
    const t = setInterval(load, 15_000);
    return () => clearInterval(t);
  }, [load]);

  if (error) {
    return (
      <div className="dy-card" style={{ color: "var(--red)" }}>
        {error}
      </div>
    );
  }
  if (runs === null) return <div className="dy-card dy-empty">Loading…</div>;
  if (runs.length === 0) {
    return (
      <div className="dy-card">
        <p className="dy-empty" style={{ margin: 0 }}>
          No state plan has been applied yet. A plan is applied when its rebuild is submitted through{" "}
          <code className="mono">POST /api/state/plans/submit</code> — by the reviewed-apply pipeline&apos;s{" "}
          <code className="mono">apply</code> job, once someone approved it under Pending or the target&apos;s{" "}
          <code className="mono">auto_approve</code> let it through.
        </p>
      </div>
    );
  }
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
      {runs
        .filter((r) => !checks.has(r.id))
        .map((r) => (
          <AppliedRow key={r.id} run={r} plan={plans.get(r.id)} />
        ))}
      {older && (
        <button type="button" className="dy-btn" style={{ alignSelf: "center" }} onClick={() => setShown((n) => n + PAGE)}>
          Show older
        </button>
      )}
    </div>
  );
}

/// One applied plan: what it rebuilt, where it came from, who let it through,
/// and how its rebuild is going.
function AppliedRow({ run, plan }: { run: RunSummary; plan: AppliedPlan | undefined }) {
  const from = plan?.from;
  const ciRun = from?.ciRun ?? null;
  const [approval, setApproval] = useState<Approval | null>(null);
  const forge = forgeRepoOf(from?.repo ?? null);
  const { kind } = useForgeKind(forge?.host ?? null);
  const known = plan !== undefined;

  useEffect(() => {
    if (!known) return;
    if (!ciRun) {
      setApproval({ by: "unknown", why: "the plan names no CI run" });
      return;
    }
    let live = true;
    // A pipeline run's decision does not change once its plan is applied, so it
    // is read once per row.
    Promise.all([getRun(ciRun), listRunArtifacts(ciRun).then((l) => l.artifacts).catch(() => null)])
      .then(([ci, artifacts]) => {
        if (live) setApproval(approvalOf(ci.tasks, artifacts));
      })
      .catch((e) => {
        if (live) setApproval({ by: "unknown", why: `its pipeline run could not be read (${errMsg(e)})` });
      });
    return () => {
      live = false;
    };
  }, [known, ciRun]);

  const what = from?.kind === "restate" ? "Restatement" : "Rebuild";
  const models = plan?.models ?? [];
  return (
    <div className="dy-card" style={{ display: "flex", gap: 14, alignItems: "flex-start", flexWrap: "wrap" }}>
      <span className="dy-dot" style={{ background: runColor(run), marginTop: 6 }} />
      <div style={{ minWidth: 0, flex: "1 1 320px", display: "flex", flexDirection: "column", gap: 3 }}>
        <div style={{ fontWeight: 600 }}>
          {from?.target ? `${what} for ${from.target}` : (run.name ?? "State plan")}
          {known && (
            <span style={{ color: "var(--muted)", fontWeight: 400 }}>
              {" "}
              · {models.length} model{models.length === 1 ? "" : "s"}
            </span>
          )}
        </div>
        <ApprovalLine approval={approval} target={from?.target ?? null} known={known} />
        <div style={{ fontSize: 12.5, color: "var(--dim)", overflowWrap: "anywhere" }}>
          {from?.commit && (
            <>
              commit{" "}
              <ForgeLink
                href={forge && kind ? commitUrl(forge, kind, from.commit) : null}
                title={from.commit}
                className="mono"
              >
                {from.commit.slice(0, 12)}
              </ForgeLink>
              {from.repo && (
                <>
                  {" "}
                  in{" "}
                  <ForgeLink href={forge ? repoUrl(forge) : null} className="mono">
                    {from.repo}
                  </ForgeLink>
                </>
              )}{" "}
              ·{" "}
            </>
          )}
          <span title={absTime(run.created_at)}>{timeAgo(run.created_at)}</span>
          {models.length > 0 && (
            <>
              {" "}
              · <span className="mono">{models.slice(0, 3).join(", ")}</span>
              {models.length > 3 && ` and ${models.length - 3} more`}
            </>
          )}
        </div>
        <div style={{ display: "flex", gap: 14, fontSize: 13 }}>
          <Link href={`/runs/detail/?id=${encodeURIComponent(run.id)}`} style={{ color: "var(--blue)" }}>
            Rebuild run
          </Link>
          {ciRun && (
            <Link href={`/runs/detail/?id=${encodeURIComponent(ciRun)}`} style={{ color: "var(--blue)" }}>
              Pipeline run
            </Link>
          )}
        </div>
      </div>
      <span className="dy-pill mono" style={{ color: runColor(run) }}>
        {runReads(run)}
      </span>
    </div>
  );
}

/// Who let the plan through, in a line — a policy's approval set apart from a
/// person's, since nobody read it.
function ApprovalLine({ approval, target, known }: { approval: Approval | null; target: string | null; known: boolean }) {
  if (!known || approval === null) {
    return <div style={{ fontSize: 13, color: "var(--dim)" }}>Reading who approved it…</div>;
  }
  const color =
    approval.by === "person" ? "var(--fg)" : approval.by === "policy" || approval.by === "timeout" ? "var(--amber)" : "var(--dim)";
  const at = "at" in approval && approval.at ? approval.at : null;
  return (
    <div style={{ fontSize: 13, color }} title={at ? absTime(at) : undefined}>
      {approvalWords(approval, target)}
    </div>
  );
}
