"use client";

// State plans (dagron-state): what a SQL change rebuilds — which models, why, and
// via which columns — and, for a plan a pipeline is holding for review, the
// decision to run it.
//
// Three tabs:
//
// * **Pending** (the default) — plans parked on an approval gate that binds a
//   `state-envelope.json`. Opening one (`?run=&task=`) fetches the bound bytes,
//   explains them and approves their hash. Nothing is pasted: the envelope was
//   assembled from the target's manifest by `dagron-state envelope` in CI.
// * **Applied** (`?tab=applied`) — every rebuild a state plan made, and who let
//   it through: a person at its gate, or the target's `auto_approve`.
// * **Scratchpad** (`?tab=scratchpad`) — paste a plan and explain it. Explain
//   only; it runs nothing.
//
// See docs/STATE_PLAN_USECASES.md, "Reviewed apply".

import { Suspense } from "react";
import { useRouter, useSearchParams } from "next/navigation";
import { AppliedList } from "@/components/state/AppliedList";
import { PendingList } from "@/components/state/PendingList";
import { PendingPlan } from "@/components/state/PendingPlan";
import { Scratchpad } from "@/components/state/Scratchpad";

type Tab = "pending" | "applied" | "scratchpad";

const TABS: [Tab, string][] = [
  ["pending", "Pending"],
  ["applied", "Applied"],
  ["scratchpad", "Scratchpad"],
];

export default function StatePlansPage() {
  // useSearchParams() suspends during prerender; the static export build fails
  // without this boundary.
  return (
    <Suspense fallback={null}>
      <StatePlans />
    </Suspense>
  );
}

function StatePlans() {
  const params = useSearchParams();
  const router = useRouter();
  const run = params.get("run") ?? "";
  const task = params.get("task") ?? "";
  const asked = params.get("tab");
  // A plan opened by its gate (`?run=&task=`) is Pending's, whatever tab is named.
  const tab: Tab = run && task ? "pending" : asked === "applied" || asked === "scratchpad" ? asked : "pending";

  return (
    <div className="dy-page">
      <div className="dy-pagehead" style={{ marginBottom: 16 }}>
        <div>
          <h1 className="dy-h1" style={{ marginBottom: 0 }}>
            State plans
          </h1>
          <p className="dy-subtitle">
            What a SQL change rebuilds — which models, why, and via which columns. A plan reaches the warehouse only
            once someone approves the exact plan shown, or its target&apos;s auto_approve lets a small one through.
          </p>
        </div>
        <div className="dy-seg" role="group" aria-label="State plans view">
          {TABS.map(([t, label]) => (
            <button
              key={t}
              type="button"
              aria-pressed={tab === t}
              onClick={() => router.push(t === "pending" ? "/state/" : `/state/?tab=${t}`)}
            >
              {label}
            </button>
          ))}
        </div>
      </div>

      {tab === "scratchpad" ? (
        <Scratchpad />
      ) : tab === "applied" ? (
        <AppliedList />
      ) : run && task ? (
        <PendingPlan key={`${run}/${task}`} runId={run} taskId={task} />
      ) : (
        <PendingList />
      )}
    </div>
  );
}
