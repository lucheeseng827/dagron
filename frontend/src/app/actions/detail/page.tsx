"use client";

// One action intent: its plan (the change, field by field), its blast
// radius, its decision and reasons, and how it ended. Its buttons are the
// API's word on what this caller may ask of it now (`intent.may`); a route
// may still refuse for what only it reads, and says why.

import { Suspense, useCallback, useEffect, useRef, useState } from "react";
import Link from "next/link";
import { useRouteId } from "@/lib/route-id";
import { useToast } from "@/components/Toasts";
import {
  confirmStopped,
  executeIntent,
  getArtifactBytes,
  getIntent,
  getIntentPlan,
  rollbackIntent,
  runArtifactUrl,
  withdrawIntent,
} from "@/lib/dagron-api";
import {
  endedOn,
  intentColor,
  intentLabel,
  planBytes,
  readPlan,
  sha256Hex,
  shown,
  type PlanSummary,
} from "@/lib/actions";
import { errMsg } from "@/lib/err";
import { absTime } from "@/lib/time";
import type { ActionIntent } from "@/types/dagron";

/// The plan as fetched: what it says, and whether its bytes are the ones
/// the intent was decided on (their sha256 its `plan_digest`).
interface Fetched {
  plan: PlanSummary | null;
  digest: string;
}

function RunLink({ id, label }: { id: string | null; label: string }) {
  if (!id) return null;
  return (
    <div>
      {label}:{" "}
      <Link href={`/runs/detail/?id=${encodeURIComponent(id)}`} className="mono" style={{ color: "var(--blue)" }}>
        {id.slice(0, 8)}
      </Link>
    </div>
  );
}

/// One intent's page, for the id it is keyed by: what it holds is that
/// intent's alone, and a load begun for an earlier one is never applied.
function Detail({ id }: { id: string }) {
  const toast = useToast();
  // The load that is current: one that ends after another began is dropped.
  const current = useRef(0);
  const [intent, setIntent] = useState<ActionIntent | null>(null);
  const [fetched, setFetched] = useState<Fetched | null>(null);
  const [planError, setPlanError] = useState<string | null>(null);
  const [digestError, setDigestError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    if (!id) return;
    const mine = ++current.current;
    const still = () => current.current === mine;
    try {
      const i = await getIntent(id);
      if (!still()) return;
      setIntent(i);
      setError(null);
      if (i.plan_digest) {
        try {
          // The plan run's artifact, else the plan its decision kept.
          const bytes = await planBytes(
            () => getArtifactBytes(runArtifactUrl(i.plan_run, "plan", "plan.json")),
            () => getIntentPlan(i.intent_id),
          );
          const plan = readPlan(JSON.parse(new TextDecoder().decode(bytes)));
          // The digest is asked apart: a page with no digest to hand still
          // shows the plan, and says why it is not executed.
          let digest = "";
          let digestWhy: string | null = null;
          try {
            digest = await sha256Hex(bytes);
          } catch (e) {
            digestWhy = errMsg(e);
          }
          if (!still()) return;
          setDigestError(digestWhy);
          setFetched({ plan, digest });
          setPlanError(null);
        } catch (e) {
          if (!still()) return;
          setFetched(null);
          setPlanError(errMsg(e));
        }
      }
    } catch (e) {
      if (still()) setError(errMsg(e));
    }
  }, [id]);

  useEffect(() => {
    load();
  }, [load]);

  const act = async (what: string, run: () => Promise<unknown>) => {
    setBusy(true);
    try {
      await run();
      toast(what);
    } catch (e) {
      toast(errMsg(e), "error");
    } finally {
      setBusy(false);
    }
    load();
  };

  if (error) return <div className="dy-page"><p style={{ color: "var(--red)" }}>{error}</p></div>;
  if (!intent) return <div className="dy-page"><p className="dy-empty">Loading…</p></div>;

  const may = intent.may;
  // What is executed is the plan this page showed: only where its bytes are
  // the ones the intent was decided on.
  const shownIsDecided = !!fetched && !!intent.plan_digest && fetched.digest === intent.plan_digest;
  const plan = fetched?.plan ?? null;
  const ended = endedOn(intent);

  return (
    <div className="dy-page">
      <div className="dy-pagehead">
        <div>
          <h1 className="dy-h1" style={{ marginBottom: 0 }}>
            <span className="dy-dot" style={{ background: intentColor(intent.state) }} /> {intent.workflow.name}
          </h1>
          <p className="dy-subtitle">
            <span className="mono">{intent.target}</span> · {intentLabel(intent.state)}
            {intent.kind === "rollback" && intent.rolls_back && (
              <>
                {" · rolls back "}
                <Link href={`/actions/detail/?id=${encodeURIComponent(intent.rolls_back)}`} style={{ color: "var(--blue)" }}>
                  {intent.rolls_back.slice(0, 8)}
                </Link>
              </>
            )}
          </p>
        </div>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
          {may?.execute && (
            <button
              className="dy-btn dy-btn-primary"
              disabled={busy || !shownIsDecided}
              title={shownIsDecided ? undefined : (digestError ?? "The plan shown is not the one decided on")}
              onClick={() => act("Executed", () => executeIntent(intent.intent_id, intent.plan_digest as string))}
            >
              Execute
            </button>
          )}
          {may?.withdraw && (
            <button
              className="dy-btn"
              disabled={busy}
              onClick={() => confirm("Withdraw this intent? Its runs are called off.") && act("Withdrawn", () => withdrawIntent(intent.intent_id))}
            >
              Withdraw
            </button>
          )}
          {may?.rollback && (
            <button
              className="dy-btn"
              disabled={busy}
              onClick={() => {
                const reason = prompt("Why roll it back?");
                if (reason) act("Rollback proposed", () => rollbackIntent(intent.intent_id, reason));
              }}
            >
              Roll back
            </button>
          )}
          {may?.confirm_stopped && (
            <button
              className="dy-btn dy-btn-danger"
              disabled={busy}
              onClick={() => {
                const reason = prompt("What did you check (its old pods or containers gone)?");
                if (reason) act("Stop confirmed", () => confirmStopped(intent.intent_id, reason));
              }}
            >
              Confirm stopped
            </button>
          )}
        </div>
      </div>

      <div className="dy-card" style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(240px, 1fr))", gap: 8, fontSize: 13 }}>
        <div>Proposed by: {intent.proposed_by}</div>
        <div title={absTime(intent.created_at)}>Proposed: {absTime(intent.created_at)}</div>
        <div>Reason: {intent.reason}</div>
        {intent.incident && <div>Incident: {intent.incident}</div>}
        <div>Plan expires: {absTime(intent.plan_expires_at)}</div>
        {intent.executed_by && <div>Executed by: {intent.executed_by}</div>}
        <RunLink id={intent.plan_run} label="Plan run" />
        <RunLink id={intent.apply_run} label="Apply run" />
        <RunLink id={intent.recover_run} label="Recovery run" />
        {intent.inputs && (
          <div>
            Inputs:{" "}
            <span className="mono">
              {Object.entries(intent.inputs)
                .map(([k, v]) => `${k}=${v}`)
                .join(", ")}
            </span>
          </div>
        )}
      </div>

      {ended && (
        <div className="dy-card" style={{ fontSize: 13 }}>
          <strong>{intent.refusal ? "Refused" : "Verdict"}:</strong> <span className="mono">{ended}</span>
        </div>
      )}

      <div className="dy-card">
        <h2 style={{ fontSize: 15, marginTop: 0 }}>Plan</h2>
        {!intent.plan_digest && <p className="dy-empty">No plan yet.</p>}
        {planError && <p style={{ color: "var(--red)" }}>The plan could not be read: {planError}</p>}
        {digestError && <p style={{ color: "var(--red)" }}>{digestError}</p>}
        {fetched && !plan && <p style={{ color: "var(--red)" }}>The plan does not read as one.</p>}
        {intent.plan_digest && (
          <p style={{ fontSize: 12.5, color: "var(--dim)" }}>
            sha256 <span className="mono">{intent.plan_digest}</span>
            {fetched && !digestError && !shownIsDecided && <span style={{ color: "var(--red)" }}> — the plan read is not this one</span>}
          </p>
        )}
        {plan && (
          <table className="dy-table">
            <thead>
              <tr>
                <th>Field</th>
                <th>Before</th>
                <th>After</th>
              </tr>
            </thead>
            <tbody>
              {plan.changes.map((c) => (
                <tr key={c.path}>
                  <td className="mono">{c.path}</td>
                  <td className="mono" style={{ color: "var(--red)" }}>{c.before}</td>
                  <td className="mono" style={{ color: "var(--green)" }}>{c.after}</td>
                </tr>
              ))}
              {plan.changes.length === 0 && (
                <tr>
                  <td colSpan={3} className="dy-empty">
                    No field changes.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        )}
      </div>

      {plan && (
        <div className="dy-card" style={{ fontSize: 13 }}>
          <h2 style={{ fontSize: 15, marginTop: 0 }}>Blast radius</h2>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
            <div>
              <div style={{ color: "var(--dim)" }}>Declared</div>
              {Object.entries(plan.declared).map(([k, v]) => (
                <div key={k} className="mono">
                  {k}: {v}
                </div>
              ))}
            </div>
            <div>
              <div style={{ color: "var(--dim)" }}>Computed</div>
              {Object.entries(plan.computed).map(([k, v]) => (
                <div key={k} className="mono">
                  {k}: {v}
                </div>
              ))}
            </div>
          </div>
          {plan.limits.length > 0 && (
            <table className="dy-table" style={{ marginTop: 8 }}>
              <thead>
                <tr>
                  <th>Limit</th>
                  <th>Value</th>
                  <th>Limit</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {plan.limits.map((l) => (
                  <tr key={l.name}>
                    <td className="mono">{l.name}</td>
                    <td className="mono">{l.value}</td>
                    <td className="mono">{l.limit}</td>
                    <td style={{ color: l.within ? "var(--green)" : "var(--red)" }}>{l.within ? "within" : "exceeded"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}

      {intent.decision && (
        <div className="dy-card" style={{ fontSize: 13 }}>
          <h2 style={{ fontSize: 15, marginTop: 0 }}>Decision</h2>
          <div>
            <strong>{intent.decision.decision}</strong> by policy <span className="mono">{intent.decision.policy}</span>{" "}
            <span style={{ color: "var(--dim)" }}>{absTime(intent.decision.decided_at)}</span>
          </div>
          {intent.decision.approvers.length > 0 && (
            <div>
              Approvers: <span className="mono">{intent.decision.approvers.join(", ")}</span>
            </div>
          )}
          <div>
            Reasons: <span className="mono">{shown(intent.decision.reasons)}</span>
          </div>
        </div>
      )}
    </div>
  );
}

/// The page keyed by its id: another intent's is a page of its own, with
/// nothing of the one before.
function Keyed() {
  const id = useRouteId();
  return <Detail key={id} id={id} />;
}

export default function IntentDetailPage() {
  return (
    <Suspense fallback={<div className="dy-page"><p className="dy-empty">Loading…</p></div>}>
      <Keyed />
    </Suspense>
  );
}
