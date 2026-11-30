"use client";

// Relative / Absolute switch for a run list's time column. The choice is the
// viewer's, kept in this browser (lib/shell-prefs), and shared by every run
// list that shows it: the Runs page, and a workflow's runs.

import { useAbsoluteTimes } from "@/lib/shell-prefs";

export default function TimeFormatToggle() {
  const [absolute, setAbsolute] = useAbsoluteTimes();
  return (
    <div
      role="group"
      aria-label="Time format"
      style={{ display: "flex", gap: 3, background: "var(--panel)", border: "1px solid var(--border)", borderRadius: 8, padding: 3 }}
    >
      {([false, true] as const).map((abs) => (
        <button
          key={String(abs)}
          type="button"
          onClick={() => setAbsolute(abs)}
          className={`dy-pill ${absolute === abs ? "dy-pill-active" : ""}`}
          style={{ cursor: "pointer" }}
          aria-pressed={absolute === abs}
          title={abs ? "Show local date and time, e.g. 30 Oct 23:19:54" : "Show time since, e.g. 2h ago"}
        >
          {abs ? "Absolute" : "Relative"}
        </button>
      ))}
    </div>
  );
}
