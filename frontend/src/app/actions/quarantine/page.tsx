"use client";

// Quarantined targets (an admin's: the API answers anyone else 403): what an
// action left in a state it could not vouch for, held from every change
// until an admin has looked at it and clears it, naming the quarantine
// reviewed (its quarantining intent and revision).

import { useCallback, useEffect, useRef, useState } from "react";
import Link from "next/link";
import { useToast } from "@/components/Toasts";
import { clearQuarantine, listQuarantine } from "@/lib/dagron-api";
import { errMsg } from "@/lib/err";
import { absTime } from "@/lib/time";
import type { QuarantineRow } from "@/types/dagron";

export default function QuarantinePage() {
  const toast = useToast();
  const [rows, setRows] = useState<QuarantineRow[]>([]);
  const [truncated, setTruncated] = useState(false);
  const [cleared, setCleared] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);

  // The request that is current, and the filter as it is now: a response to
  // an earlier request is dropped, and a reload after a clear asks with the
  // filter that is current then.
  const current = useRef(0);
  const clearedNow = useRef(cleared);
  clearedNow.current = cleared;
  const load = useCallback(() => {
    const mine = ++current.current;
    listQuarantine(clearedNow.current)
      .then((r) => {
        if (current.current !== mine) return;
        setRows(r.quarantine);
        setTruncated(r.truncated);
        setError(null);
      })
      .catch((e) => {
        if (current.current === mine) setError(errMsg(e));
      });
  }, []);

  useEffect(() => {
    load();
  }, [load, cleared]);

  const clear = async (q: QuarantineRow) => {
    const reason = prompt(`Why is ${q.target} safe now? (what you checked)`);
    if (!reason) return;
    setBusy(q.target);
    try {
      await clearQuarantine(q.target, q.intent_id, q.revision, reason);
      toast(`Cleared ${q.target}`);
    } catch (e) {
      toast(errMsg(e), "error");
    } finally {
      setBusy(null);
    }
    load();
  };

  return (
    <div className="dy-page">
      <div className="dy-pagehead">
        <div>
          <h1 className="dy-h1" style={{ marginBottom: 0 }}>
            Quarantine
          </h1>
          <p className="dy-subtitle">
            Targets an action left in a state it could not vouch for: no change is made to one until it is cleared.
          </p>
        </div>
        <label style={{ fontSize: 13 }}>
          <input type="checkbox" checked={cleared} onChange={(e) => setCleared(e.target.checked)} /> cleared ones too
        </label>
      </div>
      {error && <p style={{ color: "var(--red)" }}>{error}</p>}
      {truncated && <p style={{ color: "var(--dim)" }}>Only the newest are shown.</p>}
      <table className="dy-table">
        <thead>
          <tr>
            <th>Target</th>
            <th>Why</th>
            <th>Intent</th>
            <th>Since</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {rows.map((q) => (
            <tr key={q.target}>
              <td className="mono">{q.target}</td>
              <td>
                {q.reason?.code && <span className="mono">{q.reason.code}</span>}
                {q.reason?.message && <span>: {q.reason.message}</span>}
              </td>
              <td>
                <Link href={`/actions/detail/?id=${encodeURIComponent(q.intent_id)}`} className="mono" style={{ color: "var(--blue)" }}>
                  {q.intent_id.slice(0, 8)}
                </Link>{" "}
                <span style={{ color: "var(--dim)" }}>rev {q.revision}</span>
              </td>
              <td title={absTime(q.quarantined_at)}>{absTime(q.quarantined_at)}</td>
              <td>
                {q.cleared_at ? (
                  <span style={{ color: "var(--dim)" }}>
                    cleared by {q.cleared_by}: {q.clear_reason}
                  </span>
                ) : (
                  <button className="dy-btn dy-btn-danger" disabled={busy === q.target} onClick={() => clear(q)}>
                    Clear
                  </button>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {rows.length === 0 && !error && (
        <div className="dy-card">
          <p className="dy-empty" style={{ margin: 0 }}>
            No target is quarantined.
          </p>
        </div>
      )}
    </div>
  );
}
