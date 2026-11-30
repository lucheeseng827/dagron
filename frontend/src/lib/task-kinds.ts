// What a task does beyond running a command, phrased for its node on the
// canvas: a sensor, an approval gate, a cached result, a hook, values read
// from earlier tasks. These rows are what lets the visual editor edit such a
// task honestly (see spec-support.ts): the node says what the engine will do
// with it, where a bare box would read as a plain command step.

import type { Task } from "@/lib/spec-model";

export interface KindRow {
  badge: string;
  title: string;
}

export function describeKinds(t: Task): KindRow[] {
  const rows: KindRow[] = [];
  const type = t._extra?.type;
  if (type === "approval") {
    const msg = typeof t._extra?.approval_message === "string" ? t._extra.approval_message : "";
    rows.push({
      badge: "✋ approval gate",
      title: `Pauses until someone approves or rejects it${msg ? `: “${msg}”` : ""}.`,
    });
  }
  if (t.wait) {
    const w = t.wait;
    const [badge, title] =
      w.for !== undefined
        ? [`⏳ waits ${w.for}`, `A sensor: holds for ${w.for}, without a worker, then lets the next tasks run.`]
        : w.until !== undefined
          ? [`⏳ until ${w.until}`, `A sensor: holds until ${w.until}.`]
          : w.url !== undefined
            ? [`⏳ until URL answers`, `A sensor: polls ${w.url} until it answers 2xx. The engine must be able to reach it.`]
            : [`⏳ until dataset lands`, `A sensor: holds until ${w.dataset} is produced.`];
    rows.push({ badge, title });
  }
  if (t.cache) {
    rows.push({
      badge: "⛁ cached",
      title: `A rerun with the key “${t.cache.key}” reuses the recorded output instead of running${
        t.cache.max_age_secs ? `, for ${t.cache.max_age_secs}s` : ""
      }.`,
    });
  }
  if (t.env_from && t.env_from.length) {
    const from = [...new Set(t.env_from.map((e) => e.task))].join(", ");
    rows.push({
      badge: `↤ reads ${from}`,
      title: t.env_from.map((e) => `$${e.name} = ${e.task}'s ${e.read === "status" ? "status" : "last line"}`).join("; "),
    });
  }
  if (t.hook) {
    rows.push({
      badge: t.hook === "on_failure" ? "⚑ on failure · after all" : "⚑ on exit · after all",
      title:
        t.hook === "on_failure"
          ? "A hook: runs once every other task has finished and one failed. The engine wires it to every task; the canvas doesn't draw those edges."
          : "A hook: runs once every other task has finished, whatever happened. The engine wires it to every task; the canvas doesn't draw those edges.",
    });
  }
  return rows;
}
