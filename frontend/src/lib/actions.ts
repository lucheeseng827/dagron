// The actions console's reading of an intent and its plan
// (docs/AGENT-ACTUATOR.md §8.4, A4.4). Pure: what the pages show, from what
// the API answered. What a caller may do is the API's word (`intent.may`),
// never decided here.

import type { ActionIntent, IntentState } from "@/types/dagron";

/// Every state an intent is ever in, in the order it moves through them.
export const INTENT_STATES: readonly IntentState[] = [
  "proposed",
  "planned",
  "awaiting_execute",
  "awaiting_approval",
  "applying",
  "verifying",
  "recovering",
  "succeeded",
  "rolled_back",
  "rollback_failed",
  "denied",
  "rejected",
  "approval_timeout",
  "refused",
  "withdrawn",
];

/// The states an intent ends in: it moves no more.
export const FINAL_STATES: ReadonlySet<IntentState> = new Set<IntentState>([
  "succeeded",
  "rolled_back",
  "rollback_failed",
  "denied",
  "rejected",
  "approval_timeout",
  "refused",
  "withdrawn",
]);

/// The colour a state is drawn in: green done, red failed, amber a human's,
/// blue in flight, grey ended without a change.
export function intentColor(state: IntentState): string {
  switch (state) {
    case "succeeded":
      return "var(--green)";
    case "rollback_failed":
    case "refused":
    case "denied":
    case "rejected":
      return "var(--red)";
    case "awaiting_execute":
    case "awaiting_approval":
    case "recovering":
      return "var(--amber, #d29922)";
    case "proposed":
    case "planned":
    case "applying":
    case "verifying":
      return "var(--blue)";
    default:
      return "var(--muted)";
  }
}

/// A state as words.
export function intentLabel(state: IntentState): string {
  return state.replace(/_/g, " ");
}

/// One field a plan changes, as its plan says it.
export interface PlanChange {
  path: string;
  before: string;
  after: string;
}

/// One limit a plan was judged against (`LimitCheck`): its value, the
/// limit, and whether the plan is within it.
export interface PlanLimit {
  name: string;
  value: string;
  limit: string;
  /// Whether the plan is within it; one it exceeds needs a human.
  within: boolean;
}

/// What the console shows of a plan (`plan/plan.json`).
export interface PlanSummary {
  target: string;
  changes: PlanChange[];
  /// The blast radius the action declares, and the one the plan computed.
  declared: Record<string, string>;
  computed: Record<string, string>;
  limits: PlanLimit[];
  /// The limits it exceeds: a plan with any needs a human.
  exceeds: string[];
  plannedAt: string | null;
  /// A rollback's plan: the intent it undoes.
  rollsBack: string | null;
}

/// A value as one line of text: a string as it is, anything else as JSON,
/// absent as an em dash.
export function shown(v: unknown): string {
  if (v === undefined || v === null) return "—";
  if (typeof v === "string") return v;
  return JSON.stringify(v);
}

function flat(v: unknown): Record<string, string> {
  if (!v || typeof v !== "object" || Array.isArray(v)) return {};
  const out: Record<string, string> = {};
  for (const [k, x] of Object.entries(v as Record<string, unknown>)) {
    if (x && typeof x === "object" && !Array.isArray(x)) {
      for (const [k2, y] of Object.entries(x as Record<string, unknown>)) out[`${k}.${k2}`] = shown(y);
    } else {
      out[k] = shown(x);
    }
  }
  return out;
}

/// Read a plan document, as the step wrote it. What does not read as one is
/// `null`: the page says the plan could not be read, never shows half of it.
export function readPlan(doc: unknown): PlanSummary | null {
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) return null;
  const p = doc as Record<string, unknown>;
  if (typeof p.target !== "string" || !Array.isArray(p.diff)) return null;
  const changes: PlanChange[] = [];
  for (const d of p.diff as unknown[]) {
    if (!d || typeof d !== "object") return null;
    const c = d as Record<string, unknown>;
    if (typeof c.path !== "string") return null;
    changes.push({ path: c.path, before: shown(c.before), after: shown(c.after) });
  }
  const blast = (p.blast_radius ?? {}) as Record<string, unknown>;
  const limits: PlanLimit[] = Array.isArray(p.limits)
    ? (p.limits as unknown[]).flatMap((l) => {
        if (!l || typeof l !== "object") return [];
        const x = l as Record<string, unknown>;
        return [
          {
            name: shown(x.name),
            value: shown(x.actual),
            limit: shown(x.limit),
            within: x.within === true,
          },
        ];
      })
    : [];
  const rolls = p.rolls_back as Record<string, unknown> | undefined;
  return {
    target: p.target,
    changes,
    declared: flat(blast.declared),
    computed: flat(blast.computed),
    limits,
    exceeds: Array.isArray(p.exceeds) ? (p.exceeds as unknown[]).map(shown) : [],
    plannedAt: typeof p.planned_at === "string" ? p.planned_at : null,
    rollsBack: rolls && typeof rolls.intent === "string" ? rolls.intent : null,
  };
}

/// The refusal or verdict an intent ended on, as one line: its code and its
/// message; `null` where it has none.
export function endedOn(intent: Pick<ActionIntent, "refusal" | "verdict">): string | null {
  const r = intent.refusal as { code?: unknown; message?: unknown } | null;
  if (r && typeof r === "object" && (r.code || r.message)) {
    return [r.code, r.message].filter(Boolean).map(shown).join(": ");
  }
  const v = intent.verdict as { outcome?: unknown; reason?: unknown } | null;
  if (v && typeof v === "object" && (v.outcome || v.reason)) {
    return [v.outcome, v.reason].filter(Boolean).map(shown).join(": ");
  }
  return null;
}

/// Said where the browser gives no digest: `crypto.subtle` is there only in
/// a secure context (HTTPS, or localhost).
export const NEEDS_HTTPS =
  "the plan digest check needs HTTPS: this page is not served over it, so the plan shown cannot be checked against the one decided on, and it is not executed or approved from here";

/// The sha256 of `bytes`, hex. Throws {@link NEEDS_HTTPS} where the browser
/// gives no digest: what is not checked is never taken as checked.
export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  if (typeof crypto === "undefined" || !crypto.subtle) throw new Error(NEEDS_HTTPS);
  const d = await crypto.subtle.digest("SHA-256", bytes as BufferSource);
  return Array.from(new Uint8Array(d), (b) => b.toString(16).padStart(2, "0")).join("");
}

/// The bytes of a plan, from `first`, else from `fallback` where `first`
/// found none (`404` or `410`, a `status` on what it threw): the plan run's
/// artifact, then the plan its decision kept. Any other failure (a `403`, a
/// `5xx`, the network) is the caller's to show, never hidden behind the
/// fallback.
export async function planBytes(
  first: () => Promise<Uint8Array>,
  fallback: () => Promise<Uint8Array>,
): Promise<Uint8Array> {
  try {
    return await first();
  } catch (e) {
    const status =
      e && typeof e === "object" && "status" in e ? (e as { status?: unknown }).status : undefined;
    if (status === 404 || status === 410) return await fallback();
    throw e;
  }
}

/// The cursor of a list's next page, as the API gave it, or `null`.
export function nextCursor(page: { next: string | null }): string | null {
  return typeof page.next === "string" && page.next.length > 0 ? page.next : null;
}
