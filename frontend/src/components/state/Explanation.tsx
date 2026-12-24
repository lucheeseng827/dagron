"use client";

// One state plan's explanation, as the State plans view shows it on either tab:
// the summary, the warnings, the per-model table, and the markdown and Mermaid a
// pull request takes.
//
// The warnings are the reason this is its own component. `explain` returns, per
// model, whether the planner widened a write and whether the statements are
// atomic — and a reviewer approving a rebuild needs those more than anything
// else on the page. The PR comment has always shown them; this table did not.

import { useToast } from "@/components/Toasts";
import type { StateExplanation } from "@/types/dagron";
import type { PlanModel } from "@/lib/state-pending";

// Only an http(s) link is made one: dagron-state checked it, and this keeps any
// other scheme from becoming a link even so.
const asLink = (url?: string) => (url && /^https?:\/\//i.test(url) ? url : undefined);

const REASON_COLOR: Record<string, string> = {
  directly_changed: "var(--amber, #b45309)",
  downstream: "var(--blue)",
};

/// The engine's `writes` and `widened` sentences are written for markdown, with
/// names in backticks. Shown as text here, so each backticked name becomes code.
function Inline({ text }: { text: string }) {
  return (
    <>
      {text.split("`").map((part, i) =>
        i % 2 === 1 ? (
          <code key={i} className="mono">
            {part}
          </code>
        ) : (
          part
        ),
      )}
    </>
  );
}

export function Explanation({
  explanation,
  sql,
}: {
  explanation: StateExplanation;
  /// The SQL each model runs, when the plan carries it: shown per row, so the
  /// statements being approved can be read where they are approved.
  sql?: Map<string, NonNullable<PlanModel["sql"]>>;
}) {
  const toast = useToast();
  const rows = explanation.rows;
  const nonAtomic = rows.filter((r) => r.non_atomic);
  const widened = rows.filter((r) => r.widened);
  const showWrites = rows.some((r) => r.writes);
  const dialect = rows.find((r) => r.sql_dialect)?.sql_dialect;
  const statements = rows.reduce((n, r) => n + (r.sql_statements ?? 0), 0);

  const copy = (text: string, what: string) => {
    navigator.clipboard
      .writeText(text)
      .then(() => toast(`${what} copied`))
      .catch(() => toast("Copy failed", "error"));
  };

  return (
    <>
      <div className="dy-card" style={{ marginBottom: 16 }}>
        <strong>{explanation.summary}</strong>
        {asLink(explanation.plan_url) && (
          <div className="dy-subtitle" style={{ marginTop: 4 }}>
            <a href={asLink(explanation.plan_url)} target="_blank" rel="noopener noreferrer">
              The plan, where it is shown ↗
            </a>
          </div>
        )}
        {dialect && (
          <div className="dy-subtitle" style={{ marginTop: 4 }}>
            Rendered as <span className="mono">{dialect}</span> SQL: {statements} statement
            {statements === 1 ? "" : "s"} across {rows.length} model{rows.length === 1 ? "" : "s"}.
          </div>
        )}
      </div>

      {explanation.cold && (
        <div className="dy-card" role="alert" style={{ marginBottom: 16, borderColor: "var(--amber)" }}>
          <strong style={{ color: "var(--amber)" }}>A cold plan: made with no committed state, so every model rebuilds.</strong>{" "}
          Nothing says any of them was built before. Check that the target&apos;s state was not lost before approving it;
          once it has run and been committed, later plans rebuild only what changed.
        </div>
      )}

      {explanation.warnings && explanation.warnings.length > 0 && (
        <div className="dy-card" role="alert" style={{ marginBottom: 16, borderColor: "var(--amber)" }}>
          <strong style={{ color: "var(--amber)" }}>The planner warns about this project.</strong> A model it names may
          be missing from this plan, or run beside the model it meant: check each before approving.
          <ul style={{ margin: "8px 0 0", paddingLeft: 20 }}>
            {explanation.warnings.map((w, i) => (
              <li key={`${i}:${w.model}:${w.table}`}>
                <Inline text={w.message} />
              </li>
            ))}
          </ul>
        </div>
      )}

      {(nonAtomic.length > 0 || widened.length > 0) && (
        <div
          className="dy-card"
          role="alert"
          style={{ marginBottom: 16, borderColor: "var(--amber)", display: "flex", flexDirection: "column", gap: 10 }}
        >
          {nonAtomic.length > 0 && (
            <div>
              <strong style={{ color: "var(--red)" }}>
                {nonAtomic.length} model{nonAtomic.length === 1 ? " is" : "s are"} written by statements that are not
                atomic
              </strong>{" "}
              — a run that fails part-way leaves the relation half-written until it is rerun:{" "}
              {nonAtomic.map((r, i) => (
                <span key={r.task}>
                  {i > 0 && ", "}
                  <code className="mono">{r.model}</code>
                  {r.sql_dialect && <span style={{ color: "var(--dim)" }}> ({r.sql_dialect})</span>}
                </span>
              ))}
            </div>
          )}
          {widened.map((r) => (
            <div key={r.task}>
              <strong style={{ color: "var(--amber)" }}>
                <code className="mono">{r.model}</code> was widened
              </strong>{" "}
              to <Inline text={r.writes ?? "a full rebuild"} />: <Inline text={r.widened ?? ""} />.
            </div>
          ))}
        </div>
      )}

      <div className="dy-card" style={{ marginBottom: 16, overflowX: "auto" }}>
        <table className="dy-table">
          <thead>
            <tr>
              <th>Model</th>
              <th>Why</th>
              <th>Unit</th>
              <th>Waits on</th>
              {showWrites && <th>Writes</th>}
              {sql && sql.size > 0 && <th>SQL</th>}
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => {
              const statementsOf = sql?.get(row.model);
              return (
                <tr key={row.task}>
                  <td className="mono">
                    {asLink(row.link) ? (
                      <a href={asLink(row.link)} target="_blank" rel="noopener noreferrer" title="This model in the plan">
                        {row.model}
                      </a>
                    ) : (
                      row.model
                    )}
                  </td>
                  <td>
                    <span className="dy-pill" style={{ color: REASON_COLOR[row.reason] }}>
                      {row.reason === "directly_changed" ? "directly changed" : "downstream"}
                    </span>
                    {row.because_of && (
                      <span style={{ marginLeft: 8 }}>
                        of <code className="mono">{row.because_of}</code>
                        {row.via_columns.length > 0 && (
                          <>
                            {" "}
                            via <code className="mono">{row.via_columns.join(", ")}</code>
                          </>
                        )}
                      </span>
                    )}
                  </td>
                  <td>{row.unit}</td>
                  <td className="mono">{row.depends_on.join(", ") || "—"}</td>
                  {showWrites && (
                    <td style={{ color: row.widened ? "var(--amber)" : undefined }}>
                      {row.widened ? "⚠ " : ""}
                      {row.writes ? <Inline text={row.writes} /> : "—"}
                    </td>
                  )}
                  {sql && sql.size > 0 && (
                    <td>
                      {statementsOf ? (
                        <details>
                          <summary style={{ cursor: "pointer", color: row.non_atomic ? "var(--red)" : undefined }}>
                            {statementsOf.statements.length} statement{statementsOf.statements.length === 1 ? "" : "s"}
                            {row.non_atomic ? " · not atomic" : ""}
                          </summary>
                          <pre className="mono" style={{ whiteSpace: "pre-wrap", margin: "6px 0 0", maxWidth: 560 }}>
                            {statementsOf.statements.map((s) => `${s};`).join("\n")}
                          </pre>
                        </details>
                      ) : (
                        "—"
                      )}
                    </td>
                  )}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      <div className="dy-card">
        {/* A flex row, not `.dy-bar`: that class is a 5px progress track with
            overflow hidden, and it hid these buttons entirely. */}
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8, flexWrap: "wrap", marginBottom: 8 }}>
          <span className="dy-subtitle">For a pull request</span>
          <div style={{ display: "flex", gap: 8 }}>
            <button className="dy-btn" onClick={() => copy(explanation.markdown, "Markdown")}>
              Copy markdown
            </button>
            <button className="dy-btn" onClick={() => copy(explanation.mermaid, "Mermaid")}>
              Copy Mermaid
            </button>
          </div>
        </div>
        {/* Rendered as source, not as a diagram: GitHub renders Mermaid
            natively in a comment, so the useful artifact here is text to
            paste — not a second diagramming library in this bundle. */}
        <pre className="mono" style={{ overflowX: "auto", margin: 0 }}>
          {explanation.mermaid}
        </pre>
      </div>
    </>
  );
}
