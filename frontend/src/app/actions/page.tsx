"use client";

// Action intents (docs/AGENT-ACTUATOR.md §8.4, A4.4): the ones this caller
// reads, newest first. Which those are is the API's: an admin's are all of
// them; anyone else's, their own and those whose decision names them.

import { useCallback, useEffect, useRef, useState } from "react";
import Link from "next/link";
import { listIntents } from "@/lib/dagron-api";
import { INTENT_STATES, intentColor, intentLabel, nextCursor } from "@/lib/actions";
import { errMsg } from "@/lib/err";
import { absTime, timeAgo } from "@/lib/time";
import type { ActionIntent } from "@/types/dagron";

export default function ActionsPage() {
  const [rows, setRows] = useState<ActionIntent[]>([]);
  const [next, setNext] = useState<string | null>(null);
  const [state, setState] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  // The request that is current: a response to an earlier one (another
  // filter, a page before it was changed) is dropped.
  const current = useRef(0);

  const load = useCallback(
    async (cursor: string | null) => {
      const mine = ++current.current;
      setLoading(true);
      try {
        const page = await listIntents({ state: state || undefined, cursor });
        if (current.current !== mine) return;
        setRows((r) => (cursor ? [...r, ...page.intents] : page.intents));
        setNext(nextCursor(page));
        setError(null);
      } catch (e) {
        if (current.current === mine) setError(errMsg(e));
      } finally {
        if (current.current === mine) setLoading(false);
      }
    },
    [state],
  );

  // A filter changed: the list begins again, its cursor dropped.
  useEffect(() => {
    setRows([]);
    setNext(null);
    load(null);
  }, [load]);

  return (
    <div className="dy-page">
      <div className="dy-pagehead">
        <div>
          <h1 className="dy-h1" style={{ marginBottom: 0 }}>
            Actions
          </h1>
          <p className="dy-subtitle">
            Changes proposed through an action: each one&apos;s plan, its decision, and how it ended.
          </p>
        </div>
        <select value={state} onChange={(e) => setState(e.target.value)} aria-label="State">
          <option value="">every state</option>
          {INTENT_STATES.map((s) => (
            <option key={s} value={s}>
              {intentLabel(s)}
            </option>
          ))}
        </select>
      </div>
      {error && <p style={{ color: "var(--red)" }}>{error}</p>}
      <table className="dy-table">
        <thead>
          <tr>
            <th>State</th>
            <th>Action</th>
            <th>Target</th>
            <th>Proposed by</th>
            <th>Proposed</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((i) => (
            <tr key={i.intent_id}>
              <td>
                <span className="dy-dot" style={{ background: intentColor(i.state) }} />{" "}
                <Link href={`/actions/detail/?id=${encodeURIComponent(i.intent_id)}`} style={{ color: "var(--blue)" }}>
                  {intentLabel(i.state)}
                </Link>
                {i.kind === "rollback" && <span style={{ color: "var(--dim)" }}> (rollback)</span>}
              </td>
              <td>
                {i.workflow.name} <span className="mono" style={{ color: "var(--dim)" }}>{i.class}</span>
              </td>
              <td className="mono">{i.target}</td>
              <td>{i.proposed_by}</td>
              <td title={absTime(i.created_at)}>{i.created_at ? timeAgo(i.created_at) : "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {rows.length === 0 && !error && !loading && (
        <div className="dy-card">
          <p className="dy-empty" style={{ margin: 0 }}>
            No intent you may read{state ? ` is ${intentLabel(state as ActionIntent["state"])}` : ""}.
          </p>
        </div>
      )}
      {next && (
        <button className="dy-btn" onClick={() => load(next)} disabled={loading}>
          More
        </button>
      )}
    </div>
  );
}
