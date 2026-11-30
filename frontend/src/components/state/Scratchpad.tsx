"use client";

// The Scratchpad: paste a plan, read what it would rebuild. Explain only.
//
// This used to be the whole page, with a command box and a Submit button — and
// a pasted plan was how a rebuild reached the warehouse. Pasting is where the
// common mistakes enter (yesterday's plan, another target's, a partial copy that
// is still JSON, a command retyped without a flag), so running a plan no longer
// starts here: it arrives under Pending, from a pipeline that joined a target
// manifest with the planner's output, and is approved by its hash. What is left
// is the part pasting is good for — reading a plan by hand.

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Explanation } from "@/components/state/Explanation";
import { explainStatePlan } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { sqlByModel, type Envelope } from "@/lib/state-pending";
import type { StateExplanation } from "@/types/dagron";

const PLACEHOLDER = `{
  "models": [
    { "name": "stg_orders", "reason": "directly_changed", "unit": "full_model" },
    {
      "name": "mart_revenue",
      "reason": { "downstream": { "because_of": "stg_orders", "via_columns": ["amount"] } },
      "unit": "full_model"
    }
  ]
}`;

/// The command an explanation compiles with when the input names none. The
/// explanation never shows a command, so this one is never seen — the CLI's
/// `explain` does the same.
const EXPLAIN_ONLY_COMMAND = ["sh", "-c", "echo {{ model }}"];

/// "Nothing to rebuild" is the planner's *good* outcome, and the API says so with
/// a 422 rather than a 400. It must not reach the user as a red error.
function isEmptyPlan(e: unknown): boolean {
  return errMsg(e).startsWith("422");
}

export function Scratchpad() {
  const [raw, setRaw] = useState("");
  const [sequential, setSequential] = useState(false);
  const [explanation, setExplanation] = useState<StateExplanation | null>(null);
  const [empty, setEmpty] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  // Wrap the planner's bare output, or pass an envelope through with its own
  // options. Kept in a memo so a parse error surfaces while typing.
  const envelope = useMemo(() => {
    if (!raw.trim()) return null;
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return null;
    }
    // JSON.parse happily returns null, 5 or "text" — none of which can be probed
    // for a `plan` key.
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
    const obj = parsed as Record<string, unknown>;
    const base = obj.plan !== undefined ? obj : { plan: obj };
    const prior = (base.options ?? {}) as Record<string, unknown>;
    const hasCommand = Array.isArray(prior.command_template) && prior.command_template.length > 0;
    return {
      ...base,
      options: {
        ...prior,
        command_template: hasCommand ? prior.command_template : EXPLAIN_ONLY_COMMAND,
        ...(sequential ? { ordering: "sequential" } : {}),
      },
    };
  }, [raw, sequential]);

  const malformed = raw.trim().length > 0 && envelope === null;

  // Which explain is current. An edit makes every answer still on its way
  // describe a plan that is no longer in the box, so each answer is taken only
  // if nothing has been asked or edited since it was asked.
  const asked = useRef(0);

  // An edit makes the explanation on screen describe a plan that is no longer
  // in the box.
  useEffect(() => {
    asked.current++;
    setExplanation(null);
    setEmpty(false);
    setBusy(false);
  }, [raw, sequential]);

  const onExplain = useCallback(() => {
    if (!envelope) return;
    const mine = ++asked.current;
    const current = () => asked.current === mine;
    setBusy(true);
    setError(null);
    setEmpty(false);
    explainStatePlan(envelope)
      .then((ex) => {
        if (current()) setExplanation(ex);
      })
      .catch((e) => {
        if (!current()) return;
        setExplanation(null);
        if (isEmptyPlan(e)) setEmpty(true);
        else setError(errMsg(e));
      })
      .finally(() => {
        if (current()) setBusy(false);
      });
  }, [envelope]);

  // The SQL each model runs, when the pasted plan carries it (`--sql`). Read off
  // the same input the explanation is of: an edit clears the explanation first.
  const sql = useMemo(() => (envelope ? sqlByModel(envelope as unknown as Envelope) : undefined), [envelope]);

  return (
    <>
      <div className="dy-card" style={{ marginBottom: 16 }}>
        <p className="dy-subtitle" style={{ marginTop: 0 }}>
          Explain only: nothing pasted here runs. A plan that should reach the warehouse comes from a pipeline that joins
          the target&apos;s manifest with the planner&apos;s output (<code className="mono">dagron-state envelope</code>),
          and waits under Pending for someone to approve it.
        </p>
        <label className="dy-subtitle" htmlFor="plan-json">
          Planner output — <code className="mono">freshet plan --json</code>, or a full
          <code className="mono"> {"{plan, graph, options}"} </code> envelope
        </label>
        <textarea
          id="plan-json"
          value={raw}
          onChange={(e) => setRaw(e.target.value)}
          placeholder={PLACEHOLDER}
          spellCheck={false}
          className="mono"
          rows={12}
          style={{ width: "100%", marginTop: 8, resize: "vertical" }}
        />
        {malformed && <p style={{ color: "var(--red)", marginTop: 8 }}>That is not valid JSON.</p>}
        <div style={{ display: "flex", gap: 16, marginTop: 12, flexWrap: "wrap", alignItems: "center" }}>
          <label style={{ display: "flex", gap: 6, alignItems: "center" }}>
            <input type="checkbox" checked={sequential} onChange={(e) => setSequential(e.target.checked)} />
            <span title="Chain the plan in order instead of deriving edges: shows what a sequential run would wait on.">
              As a sequential run
            </span>
          </label>
          <button
            onClick={onExplain}
            disabled={busy || !envelope}
            className="dy-btn"
            style={{ marginLeft: "auto", cursor: busy ? "wait" : "pointer" }}
          >
            Explain
          </button>
        </div>
      </div>

      {error && (
        <div className="dy-card" style={{ marginBottom: 16, color: "var(--red)" }}>
          {error}
        </div>
      )}
      {empty && (
        <div className="dy-card dy-empty" style={{ marginBottom: 16 }}>
          Nothing to rebuild — every model matches its committed state.
        </div>
      )}
      {explanation && <Explanation explanation={explanation} sql={sql} />}
    </>
  );
}
