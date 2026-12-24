"use client";

// An action's gate on the approvals page: the plan it binds, field by field,
// and the limits it exceeds. What is shown is the bytes the gate binds (the
// apply run's staged `plan/plan.json`, else the plan the intent's decision
// kept), checked against the digest the gate approves (`sha256`) before they
// are shown; the page approves that digest, and only once it is checked here
// (`onVerified`). A digest that changes is read and checked again.

import { useEffect, useState } from "react";
import { getArtifactBytes, getIntentPlan } from "@/lib/dagron-api";
import { planBytes, readPlan, sha256Hex, type PlanSummary } from "@/lib/actions";
import { errMsg } from "@/lib/err";

export interface GateArtifact {
  url: string;
  /// The digest the gate binds now, as the approvals list read it.
  sha256: string | null;
}

export default function ActionGatePlan({
  intentId,
  artifact,
  onVerified,
}: {
  intentId: string;
  artifact: GateArtifact | null;
  /// The digest of the bytes shown, once checked against the gate's; `null`
  /// while there is none (loading, or it could not be read or checked).
  onVerified: (digest: string | null) => void;
}) {
  const [plan, setPlan] = useState<PlanSummary | null>(null);
  const [error, setError] = useState<string | null>(null);
  const url = artifact?.url ?? null;
  const want = artifact?.sha256 ?? null;

  useEffect(() => {
    let live = true;
    onVerified(null);
    setPlan(null);
    setError(null);
    (async () => {
      try {
        if (!url) throw new Error("the gate binds no plan to show");
        if (!want) throw new Error("the plan the gate binds is not there yet");
        const bytes = await planBytes(
          () => getArtifactBytes(url),
          () => getIntentPlan(intentId),
        );
        const digest = await sha256Hex(bytes);
        if (digest !== want) throw new Error("the plan read is not the one the gate binds: read again");
        const read = readPlan(JSON.parse(new TextDecoder().decode(bytes)));
        if (!read) throw new Error("the plan does not read as one");
        if (!live) return;
        setPlan(read);
        onVerified(digest);
      } catch (e) {
        if (live) setError(errMsg(e));
      }
    })();
    return () => {
      live = false;
    };
    // `onVerified` is the page's setter for this gate: the bytes are read
    // again when what the gate binds changes, not when it does.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [intentId, url, want]);

  if (error)
    return (
      <div style={{ color: "var(--red)", fontSize: 12.5 }}>
        The plan could not be shown, so this gate is not approved from here: {error}
      </div>
    );
  if (!plan) return <div style={{ color: "var(--dim)", fontSize: 12.5 }}>Reading the plan…</div>;
  return (
    <details open>
      <summary style={{ cursor: "pointer", color: "var(--dim)" }}>
        The change to <span className="mono">{plan.target}</span> (sha256 {want?.slice(0, 12)})
      </summary>
      <table className="dy-table" style={{ marginTop: 6 }}>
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
        </tbody>
      </table>
      {plan.exceeds.length > 0 && (
        <div style={{ color: "var(--red)", fontSize: 12.5 }}>
          Exceeds its limits: <span className="mono">{plan.exceeds.join(", ")}</span>
        </div>
      )}
    </details>
  );
}
