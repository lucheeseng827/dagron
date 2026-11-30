"use client";

// The Pending tab: every state plan waiting for someone to decide it.
//
// A plan is waiting when a run is parked on an approval gate that binds a
// `state-envelope.json` — the reviewed-apply pipeline (examples/state) uploads
// one after each merge. So the list is `GET /api/approvals`, narrowed; there is
// no endpoint of its own, and no list to keep in step with the Approvals page.

import { useCallback, useEffect, useState } from "react";
import Link from "next/link";
import { getArtifactBytes, listApprovals } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { absTime, timeAgo } from "@/lib/time";
import { envelopeOf, gateHref, parseEnvelope, provenance, stateGates, type Provenance } from "@/lib/state-pending";
import type { PendingApproval } from "@/types/dagron";

export function PendingList() {
  const [gates, setGates] = useState<PendingApproval[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(() => {
    listApprovals()
      .then((all) => {
        setGates(stateGates(all));
        setError(null);
      })
      .catch((e) => setError(errMsg(e)));
  }, []);

  useEffect(() => {
    load();
    // Gates are decided elsewhere too — other reviewers, timeouts — so poll, as
    // the Approvals page does.
    const t = setInterval(load, 10_000);
    return () => clearInterval(t);
  }, [load]);

  if (error) {
    return (
      <div className="dy-card" style={{ color: "var(--red)" }}>
        {error}
      </div>
    );
  }
  if (gates === null) return <div className="dy-card dy-empty">Loading…</div>;
  if (gates.length === 0) {
    return (
      <div className="dy-card">
        <p className="dy-empty" style={{ margin: 0 }}>
          No plan is waiting for a decision. A plan arrives here when a pipeline parks on an approval that binds a{" "}
          <code className="mono">state-envelope.json</code> — one that <code className="mono">dagron-state envelope</code>{" "}
          made from a target manifest and the planner&apos;s output. <code className="mono">examples/state</code> is such a
          pipeline. Plans already applied — approved here, or let through by a target&apos;s{" "}
          <code className="mono">auto_approve</code> — are under Applied. To read a plan by hand, use the Scratchpad.
        </p>
      </div>
    );
  }
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
      {gates.map((g) => (
        <PendingRow key={g.task_id} gate={g} />
      ))}
    </div>
  );
}

/// One waiting plan. Its target, commit and size come from the envelope itself,
/// read here; the list above needs nothing but the gate.
function PendingRow({ gate }: { gate: PendingApproval }) {
  const [about, setAbout] = useState<{ from: Provenance; models: number } | null>(null);
  // Keyed on the URL, not the gate: every poll hands back new gate objects, and
  // a bound envelope's bytes cannot change while its gate waits.
  const url = envelopeOf(gate)?.url;

  useEffect(() => {
    const ctl = new AbortController();
    if (!url) return;
    getArtifactBytes(url, ctl.signal)
      .then((bytes) => {
        const parsed = parseEnvelope(bytes);
        if ("envelope" in parsed) {
          setAbout({ from: provenance(parsed.envelope), models: parsed.envelope.plan.models.length });
        }
      })
      // The row still opens without its summary; the plan page says what failed.
      .catch(() => undefined);
    return () => ctl.abort();
  }, [url]);

  return (
    <Link href={gateHref(gate)} className="dy-card" style={{ display: "flex", gap: 14, alignItems: "center", flexWrap: "wrap", color: "inherit" }}>
      <span className="dy-dot" style={{ background: "#a371f7" }} />
      <div style={{ minWidth: 0, flex: "1 1 320px" }}>
        <div style={{ fontWeight: 600 }}>
          {about?.from.target ? (
            <>
              {about.from.kind === "restate" ? "Restatement" : "Rebuild"} for {about.from.target}
            </>
          ) : (
            gate.workflow_name ?? "State plan"
          )}
          {about && (
            <span style={{ color: "var(--muted)", fontWeight: 400 }}>
              {" "}
              · {about.models} model{about.models === 1 ? "" : "s"}
            </span>
          )}
        </div>
        <div style={{ fontSize: 12.5, color: "var(--dim)", marginTop: 2 }} title={gate.since ? absTime(gate.since) : undefined}>
          {about?.from.commit && (
            <>
              commit <span className="mono">{about.from.commit.slice(0, 12)}</span> ·{" "}
            </>
          )}
          waiting {gate.since ? timeAgo(gate.since).replace(" ago", "") : "—"} · {gate.workflow_name ?? "unknown workflow"} /{" "}
          {gate.task_name}
        </div>
      </div>
      <span className="dy-pill" style={{ color: gate.can_approve ? "var(--blue)" : "var(--dim)" }}>
        {gate.can_approve ? "you may decide" : gate.can_reject ? "you may reject" : "view only"}
      </span>
    </Link>
  );
}
