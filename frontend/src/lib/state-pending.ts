// The State plans view's Pending tab, as logic with no React in it — what
// `npm run check:state` holds to its word.
//
// A plan waiting for a decision is an approval gate whose bound artifacts
// include a `state-envelope.json`: what `dagron-state envelope` writes and the
// reviewed-apply pipeline uploads (examples/state). Nothing is pasted; the page
// fetches those bytes, hashes them, explains them and approves that hash —
// so what was read is what was approved, and `apply` runs nothing else.

import type { PendingApproval } from "@/types/dagron";

/// The artifact name a state-plan gate binds, under whichever job wrote it.
export const ENVELOPE_ARTIFACT = "state-envelope.json";

/// The artifact name the apply job writes the rebuild run's id under.
export const REBUILD_RUN_ARTIFACT = "rebuild-run";

export type ShowEntry = PendingApproval["show"][number];

/// The bound envelope a gate shows, or null when the gate is not a state plan's.
export function envelopeOf(gate: PendingApproval): ShowEntry | null {
  return gate.show.find((s) => s.bound && s.path.split("/")[1] === ENVELOPE_ARTIFACT) ?? null;
}

/// The gates, of all those waiting, that are state plans', oldest first as listed.
export function stateGates(gates: PendingApproval[]): PendingApproval[] {
  return gates.filter((g) => envelopeOf(g) !== null);
}

/// Where a gate's plan opens. Query parameters, not a path segment: the
/// console is a static export (see src/lib/route-id.ts).
export function gateHref(gate: { run_id: string; task_id: string }): string {
  return `/state/?run=${encodeURIComponent(gate.run_id)}&task=${encodeURIComponent(gate.task_id)}`;
}

// ── The envelope ─────────────────────────────────────────────────────────────

export type Envelope = {
  plan: { models: PlanModel[]; next_state?: unknown };
  graph?: Record<string, string[]>;
  options?: Record<string, unknown>;
  provenance?: Record<string, unknown>;
};

export type PlanModel = {
  name: string;
  sql?: { dialect: string; statements: string[]; atomic: boolean };
};

/// Read fetched bytes as an envelope. The shape is checked only as far as this
/// page reads it; the API's explain is what checks the rest.
export function parseEnvelope(bytes: Uint8Array): { envelope: Envelope } | { error: string } {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch (e) {
    return { error: `the bound envelope is not JSON: ${e instanceof Error ? e.message : String(e)}` };
  }
  const plan = isObject(value) ? value.plan : undefined;
  if (!isObject(plan) || !Array.isArray(plan.models)) {
    return { error: "the bound file is not a plan envelope: it has no plan.models" };
  }
  return { envelope: value as Envelope };
}

/// Where a plan came from: its kind, the target it is for, and the commit,
/// repository and CI run that made it.
export type Provenance = {
  kind: "plan" | "restate";
  target: string | null;
  repo: string | null;
  commit: string | null;
  ciRun: string | null;
};

/// The envelope's `provenance` block (`dagron-state envelope --commit … --repo …
/// --ci-run … [--restate]`). An envelope from before that block existed said the
/// same things in tags — `target.<name>`, `sha.<commit>`, `ci-run.<id>` — which
/// are read where the block is missing, so a plan already waiting reads as it did.
export function provenance(envelope: Envelope): Provenance {
  const tags = strings(envelope.options?.tags);
  const tag = (prefix: string) => tags.find((t) => t.startsWith(prefix) && t.length > prefix.length)?.slice(prefix.length) ?? null;
  const p = isObject(envelope.provenance) ? envelope.provenance : {};
  const str = (v: unknown) => (typeof v === "string" && v.length > 0 ? v : null);
  return {
    kind: p.kind === "restate" || tags.includes("state-restate") ? "restate" : "plan",
    target: str(p.target) ?? tag("target."),
    repo: str(p.repo),
    commit: str(p.commit) ?? tag("sha."),
    ciRun: str(p.ci_run) ?? tag("ci-run."),
  };
}

/// The setup the plan runs with — the target manifest's options as the envelope
/// carries them — for showing, never for editing.
export type Setup = {
  workflowName: string | null;
  command: string[];
  env: [string, string][];
  secretEnv: [string, string][];
  ordering: string;
  maxAttempts: number | null;
  timeoutSecs: number | null;
  tags: string[];
  graphModels: number | null;
};

export function setupOf(envelope: Envelope): Setup {
  const o = envelope.options ?? {};
  const pairs = (v: unknown): [string, string][] =>
    isObject(v) ? Object.entries(v).filter((e): e is [string, string] => typeof e[1] === "string") : [];
  const graph = envelope.graph;
  return {
    workflowName: typeof o.workflow_name === "string" ? o.workflow_name : null,
    command: strings(o.command_template),
    env: pairs(o.env),
    secretEnv: pairs(o.secret_env),
    ordering: typeof o.ordering === "string" ? o.ordering : "derived",
    maxAttempts: typeof o.max_attempts === "number" ? o.max_attempts : null,
    timeoutSecs: typeof o.timeout_secs === "number" ? o.timeout_secs : null,
    tags: strings(o.tags),
    graphModels: isObject(graph)
      ? new Set([...Object.keys(graph), ...Object.values(graph).flatMap((ups) => strings(ups))]).size
      : null,
  };
}

/// The rendered SQL each model runs, by model name, when the plan carries it.
export function sqlByModel(envelope: Envelope): Map<string, NonNullable<PlanModel["sql"]>> {
  const out = new Map<string, NonNullable<PlanModel["sql"]>>();
  // Pasted input reaches here too (the Scratchpad), so nothing about its shape
  // is taken for granted: no models array, no SQL.
  const models: unknown = isObject(envelope?.plan) ? envelope.plan.models : undefined;
  if (!Array.isArray(models)) return out;
  for (const m of models as PlanModel[]) {
    if (m && typeof m.name === "string" && isObject(m.sql) && Array.isArray(m.sql.statements)) {
      out.set(m.name, m.sql);
    }
  }
  return out;
}

// ── The digest ───────────────────────────────────────────────────────────────

/// Whether the bytes this page fetched are the ones the gate lists. Approve is
/// offered only on "match": the hash sent back is of the bytes explained here.
export function verify(listed: string | null, computed: string): "match" | "changed" | "missing" {
  if (!listed) return "missing";
  return listed.toLowerCase() === computed.toLowerCase() ? "match" : "changed";
}

/// The digests an approval sends: every bound artifact the gate lists, with the
/// envelope's taken from the bytes this page read rather than from the listing.
export function approvalDigests(gate: PendingApproval, envelopePath: string, envelopeDigest: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const s of gate.show) if (s.bound && s.sha256) out[s.path] = s.sha256;
  out[envelopePath] = envelopeDigest;
  return out;
}

/// Hex SHA-256: the browser's own where it has one, else {@link sha256Hex}.
///
/// `crypto.subtle` exists only in a secure context — HTTPS, or localhost — and a
/// console reached over plain HTTP on a private network has none. The check
/// cannot be skipped there, so it is done in script instead.
export async function digestHex(bytes: Uint8Array): Promise<string> {
  const subtle = globalThis.crypto?.subtle;
  if (subtle) {
    try {
      return hex(new Uint8Array(await subtle.digest("SHA-256", bytes as BufferSource)));
    } catch {
      // A subtle that refuses falls through to the script below.
    }
  }
  return sha256Hex(bytes);
}

const K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

const rotr = (x: number, n: number) => (x >>> n) | (x << (32 - n));

/// SHA-256 (FIPS 180-4), in script. Checked against node:crypto by
/// `npm run check:state`, across every padding boundary.
export function sha256Hex(bytes: Uint8Array): string {
  const h = new Uint32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
  // The message, a 1 bit, zeros, and its length in bits as 64 bits big-endian,
  // to a whole number of 64-byte blocks.
  const padded = new Uint8Array(((bytes.length + 9 + 63) >> 6) << 6);
  padded.set(bytes);
  padded[bytes.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(bytes.length / 0x20000000), false);
  view.setUint32(padded.length - 4, (bytes.length << 3) >>> 0, false);

  const w = new Uint32Array(64);
  for (let off = 0; off < padded.length; off += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getUint32(off + i * 4, false);
    for (let i = 16; i < 64; i++) {
      const s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, k] = h;
    for (let i = 0; i < 64; i++) {
      const t1 = (k + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) >>> 0;
      const t2 = ((rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      k = g;
      g = f;
      f = e;
      e = (d + t1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (t1 + t2) >>> 0;
    }
    h[0] = (h[0] + a) >>> 0;
    h[1] = (h[1] + b) >>> 0;
    h[2] = (h[2] + c) >>> 0;
    h[3] = (h[3] + d) >>> 0;
    h[4] = (h[4] + e) >>> 0;
    h[5] = (h[5] + f) >>> 0;
    h[6] = (h[6] + g) >>> 0;
    h[7] = (h[7] + k) >>> 0;
  }
  return Array.from(h, (x) => x.toString(16).padStart(8, "0")).join("");
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

// ── After the decision ───────────────────────────────────────────────────────

/// The rebuild run's id, from the run's artifact listing: whichever job wrote a
/// `rebuild-run`, its first line. Null until one has.
export function rebuildRunArtifact(listing: { artifacts?: { task: string; name: string }[] }): { task: string; name: string } | null {
  return listing.artifacts?.find((a) => a.name === REBUILD_RUN_ARTIFACT) ?? null;
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function strings(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
}
