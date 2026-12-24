#!/usr/bin/env node
// Hold the State plans view's Pending tab to what it promises.
//
//     npm run check:state
//
// A plan waiting for a decision is an approval gate that binds a
// `state-envelope.json`. The page fetches those bytes, hashes them, and
// approves that hash — so the hash has to be SHA-256 exactly as dagron-api
// takes it, in a browser with `crypto.subtle` and in one without (a console
// served over plain HTTP on a private network has none). The rest is reading
// the envelope `dagron-state envelope` writes: its target, commit and setup.
//
// No test framework, matching the other check scripts.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const {
  ENVELOPE_ARTIFACT,
  approvalDigests,
  digestHex,
  envelopeOf,
  gateHref,
  parseEnvelope,
  provenance,
  rebuildRunArtifact,
  setupOf,
  sha256Hex,
  sqlByModel,
  stateGates,
  verify,
} = await import("@/lib/state-pending");
const { getArtifactBytes } = await import("@/lib/dagron-api");

const node = (bytes) => createHash("sha256").update(bytes).digest("hex");

// ── SHA-256, in script ───────────────────────────────────────────────────────

// Every length across the padding boundaries — 55/56 (the length no longer fits
// the first block), 63/64/65, 119/120 — and then some.
for (let n = 0; n <= 200; n++) {
  const bytes = Uint8Array.from({ length: n }, (_, i) => (i * 31 + n) & 0xff);
  assert.equal(sha256Hex(bytes), node(bytes), `sha256 of ${n} bytes`);
}
assert.equal(
  sha256Hex(new TextEncoder().encode("abc")),
  "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
  "FIPS 180-2's own vector",
);
const big = Uint8Array.from({ length: 1_000_003 }, (_, i) => (i ^ (i >>> 8)) & 0xff);
assert.equal(sha256Hex(big), node(big), "a megabyte, as a large plan with rendered SQL can be");

// The browser's own where it has one; the script's where it does not.
assert.equal(await digestHex(big), node(big), "crypto.subtle");
const subtle = Object.getOwnPropertyDescriptor(globalThis, "crypto");
Object.defineProperty(globalThis, "crypto", { value: undefined, configurable: true });
try {
  assert.equal(globalThis.crypto, undefined, "the check really runs without crypto");
  assert.equal(await digestHex(big), node(big), "no crypto.subtle: plain HTTP on a private network");
} finally {
  Object.defineProperty(globalThis, "crypto", subtle);
}

// ── Which gates are state plans' ─────────────────────────────────────────────

const gate = (task_id, show) => ({
  run_id: "0190f0a0-0000-7000-8000-000000000001",
  task_id,
  task_name: "review",
  workflow_name: "state-prod",
  since: null,
  message: null,
  show,
  approvers: [],
  not_triggerer: true,
  can_approve: true,
  can_reject: true,
});
const envelopeEntry = {
  path: `plan/${ENVELOPE_ARTIFACT}`,
  url: "/api/runs/0190f0a0-0000-7000-8000-000000000001/artifacts/plan/state-envelope.json",
  bound: true,
  sha256: "a".repeat(64),
};
const statePlan = gate("t-state", [{ path: "plan/explain.md", url: "/api/runs/x/artifacts/plan/explain.md", bound: false, sha256: null }, envelopeEntry]);
const terraform = gate("t-tf", [{ path: "plan/tfplan", url: "/api/runs/x/artifacts/plan/tfplan", bound: true, sha256: "b".repeat(64) }]);
const shownNotBound = gate("t-shown", [{ ...envelopeEntry, bound: false }]);
const lookalike = gate("t-look", [{ ...envelopeEntry, path: "plan/not-state-envelope.json" }]);

assert.deepEqual(stateGates([terraform, statePlan, shownNotBound, lookalike]), [statePlan], "only a gate that binds the envelope");
assert.equal(envelopeOf(statePlan), envelopeEntry);
assert.equal(envelopeOf(terraform), null);
assert.equal(
  gateHref(statePlan),
  "/state/?run=0190f0a0-0000-7000-8000-000000000001&task=t-state",
  "a query, not a path segment: the console is a static export",
);

// ── The digest sent back ─────────────────────────────────────────────────────

assert.equal(verify("ABCD", "abcd"), "match", "hex case does not matter");
assert.equal(verify("abcd", "abce"), "changed");
assert.equal(verify(null, "abcd"), "missing");

// The envelope's hash is the one this page computed, never the listing's; any
// other bound artifact keeps the listing's.
const both = gate("t-both", [envelopeEntry, { path: "plan/extra.txt", url: "/api/runs/x/artifacts/plan/extra.txt", bound: true, sha256: "c".repeat(64) }]);
assert.deepEqual(approvalDigests(both, "plan/state-envelope.json", "d".repeat(64)), {
  "plan/state-envelope.json": "d".repeat(64),
  "plan/extra.txt": "c".repeat(64),
});

// ── The envelope `dagron-state envelope` writes ──────────────────────────────

// The example's own sample plan, wrapped the way the CLI wraps it.
const plan = JSON.parse(readFileSync(new URL("../../examples/state/sample-plan.json", import.meta.url), "utf8"));
const envelope = {
  plan,
  graph: { stg_orders: [], stg_customers: [], mart_revenue: ["stg_orders", "stg_customers"] },
  options: {
    workflow_name: "state-plan-prod",
    command_template: ["dagron-step-sql"],
    ordering: "derived",
    max_attempts: 3,
    timeout_secs: 3600,
    env: { SQL_ENGINE: "{{ dialect }}", SQL_STATEMENT: "{{ sql }}" },
    secret_env: { SQL_PASSWORD: "WAREHOUSE_PROD_PASSWORD" },
    tags: ["state-plan", "target.prod", "sha.4b4708e725f29891d22b4c96af9f0a403ff51c7c", "ci-run.0190f0a0-0000-7000-8000-000000000009"],
  },
};
const parsed = parseEnvelope(new TextEncoder().encode(JSON.stringify(envelope)));
assert.ok("envelope" in parsed, JSON.stringify(parsed));
// An envelope from before the provenance block said it in tags: still read.
assert.deepEqual(provenance(parsed.envelope), {
  kind: "plan",
  target: "prod",
  repo: null,
  commit: "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
  ciRun: "0190f0a0-0000-7000-8000-000000000009",
});
assert.deepEqual(
  provenance({ plan: { models: [] }, options: { tags: ["target.", "sha:abc"] } }),
  { kind: "plan", target: null, repo: null, commit: null, ciRun: null },
  "an empty or colon tag names nothing",
);

// The block, as `dagron-state envelope` writes it, wins over any tag.
const withBlock = {
  plan: { models: [] },
  options: { tags: ["state-plan", "target.prod", "state-restate", "sha.ffffffff"] },
  provenance: {
    kind: "restate",
    target: "prod",
    repo: "github.com/acme/analytics",
    commit: "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
    ci_run: "0190f0a0-0000-7000-8000-000000000009",
  },
};
assert.deepEqual(provenance(withBlock), {
  kind: "restate",
  target: "prod",
  repo: "github.com/acme/analytics",
  commit: "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
  ciRun: "0190f0a0-0000-7000-8000-000000000009",
});
// A block that is not an object, or holds values that are not strings, says nothing.
assert.deepEqual(
  provenance({ plan: { models: [] }, provenance: { kind: 5, commit: 7, repo: "" } }),
  { kind: "plan", target: null, repo: null, commit: null, ciRun: null },
);
assert.equal(provenance({ plan: { models: [] }, provenance: "restate" }).kind, "plan");
assert.equal(provenance({ plan: { models: [] }, options: { tags: ["state-restate"] } }).kind, "restate", "a restatement's tag, without the block");

const setup = setupOf(parsed.envelope);
assert.deepEqual(setup.command, ["dagron-step-sql"]);
assert.deepEqual(setup.secretEnv, [["SQL_PASSWORD", "WAREHOUSE_PROD_PASSWORD"]], "a secret's name, never a value");
assert.deepEqual(setup.env, [["SQL_ENGINE", "{{ dialect }}"], ["SQL_STATEMENT", "{{ sql }}"]], "the template as the manifest wrote it");
assert.equal(setup.graphModels, 3, "keys and upstreams, each once");
assert.equal(setup.maxAttempts, 3);
assert.equal(setupOf({ plan: { models: [] } }).ordering, "derived", "the API's default when none is given");

const sql = sqlByModel(parsed.envelope);
// Pasted input (the Scratchpad) reaches this too: a plan with no models array,
// or none at all, is no SQL rather than a throw.
for (const pasted of [{ plan: {} }, { plan: { models: 5 } }, { plan: null }, {}]) {
  assert.equal(sqlByModel(pasted).size, 0, JSON.stringify(pasted));
}
assert.deepEqual([...sql.keys()], ["stg_orders", "mart_revenue"]);
assert.equal(sql.get("stg_orders").statements.length, 3);

for (const [bytes, why] of [
  [new TextEncoder().encode("not json"), "is not JSON"],
  [new TextEncoder().encode('{"models": []}'), "has no plan.models"],
  [new TextEncoder().encode("[1]"), "has no plan.models"],
  [new Uint8Array([0x7b, 0xff, 0x7d]), "is not JSON"],
]) {
  const r = parseEnvelope(bytes);
  assert.ok("error" in r && r.error.includes(why), `${JSON.stringify(r)} should say ${why}`);
}

// ── After the decision ───────────────────────────────────────────────────────

assert.deepEqual(
  rebuildRunArtifact({ artifacts: [{ task: "plan", name: "verdict" }, { task: "apply", name: "rebuild-run" }] }),
  { task: "apply", name: "rebuild-run" },
  "whichever job wrote it",
);
assert.equal(rebuildRunArtifact({ artifacts: [] }), null);
assert.equal(rebuildRunArtifact({}), null);

// ── Fetching the bytes ───────────────────────────────────────────────────────

// Only this API's artifact routes: a listing is not a reason to send the
// session's cookie elsewhere.
const realFetch = globalThis.fetch;
let asked = null;
globalThis.fetch = async (url, init) => {
  asked = { url, init };
  return new Response(new Uint8Array([1, 2, 3]), { status: 200 });
};
try {
  await assert.rejects(getArtifactBytes("https://evil.example/x"), /not an artifact of this API/);
  await assert.rejects(getArtifactBytes("/api/approvals"), /not an artifact of this API/);
  assert.equal(asked, null, "nothing was fetched for either");
  const bytes = await getArtifactBytes(envelopeEntry.url);
  assert.deepEqual([...bytes], [1, 2, 3], "the bytes as sent, not text");
  assert.equal(asked.url, envelopeEntry.url);
  assert.equal(asked.init.credentials, "same-origin");
} finally {
  globalThis.fetch = realFetch;
}

// ── Applied ──────────────────────────────────────────────────────────────────

const { AUTO_APPROVED_ARTIFACT, PLAN_SOURCE, appliedByRun, appliedOfSpec, approvalOf, approvalWords, isCheckSpec } = await import(
  "@/lib/state-applied"
);
const { listRuns } = await import("@/lib/dagron-api");

// A rebuild run's spec, as `dagron-state plan` compiles the shipped example
// (examples/state) and dagron-api stores it: each task's input carries the model
// and the plan's provenance.
const rebuildSpec = `name: state-plan-prod
tags:
- state-plan
- target.prod
tasks:
- name: stg_orders
  command:
  - dagron-step-sql
  input:
    model: stg_orders
    provenance:
      ci_run: 0190f0a0-0000-7000-8000-000000000009
      commit: 4b4708e725f29891d22b4c96af9f0a403ff51c7c
      kind: plan
      repo: github.com/acme/analytics
      target: prod
    reason: directly_changed
    unit: full_model
- name: mart_revenue
  command:
  - dagron-step-sql
  depends_on:
  - stg_orders
  input:
    because_of: stg_orders
    model: mart_revenue
    provenance:
      ci_run: 0190f0a0-0000-7000-8000-000000000009
      commit: 4b4708e725f29891d22b4c96af9f0a403ff51c7c
      kind: plan
      repo: github.com/acme/analytics
      target: prod
    reason: downstream
    unit: full_model
`;
assert.deepEqual(appliedOfSpec(rebuildSpec), {
  from: {
    kind: "plan",
    target: "prod",
    repo: "github.com/acme/analytics",
    commit: "4b4708e725f29891d22b4c96af9f0a403ff51c7c",
    ciRun: "0190f0a0-0000-7000-8000-000000000009",
  },
  models: ["stg_orders", "mart_revenue"],
});

// A rebuild made before the provenance block said where it came from in tags,
// and a restatement says so in either.
const tagged = `name: state-plan-prod
tags: [state-plan, target.prod, state-restate, sha.4b4708e, ci-run.r1]
tasks:
- { name: fct_events, command: [run], input: { model: fct_events, unit: partitions, partitions: [2026-09-01] } }
`;
assert.deepEqual(appliedOfSpec(tagged).from, { kind: "restate", target: "prod", repo: null, commit: "4b4708e", ciRun: "r1" });

// Anything else is not a state plan's spec.
assert.equal(appliedOfSpec("name: by-hand\ntasks:\n- { name: a, command: [\"true\"] }\n"), null, "no task names a model");
assert.equal(appliedOfSpec("tasks: [unclosed"), null, "not YAML");
assert.equal(appliedOfSpec("just a string"), null);

// The check of a rebuild is submitted beside it and recorded under the same source. It
// applied nothing, so the tab leaves its run out.
const checkSpec = `name: state-check-prod
tasks:
- { name: stg_orders__check, command: [dagron-step-sql, parity], input: { checked_model: stg_orders } }
`;
assert.equal(appliedOfSpec(checkSpec), null);
assert.equal(isCheckSpec(checkSpec), true);
for (const other of [rebuildSpec, tagged, "tasks: [unclosed", "just a string", "name: x\ntasks: []\n"]) {
  assert.equal(isCheckSpec(other), false, other.slice(0, 40));
}

// A move has a few tasks for each model, and names each model once.
const moveSpec = `name: move
tasks:
- { name: events__export, command: [run], input: { model: events } }
- { name: events__load, command: [run], input: { model: events } }
- { name: daily__export, command: [run], input: { model: daily } }
`;
assert.deepEqual(appliedOfSpec(moveSpec).models, ["events", "daily"]);

// Grouped specs (`GET /api/runs/specs`) come back per run; a run whose spec is
// not a plan's is left out.
const byRun = appliedByRun([
  { yaml: rebuildSpec, run_ids: ["r-a", "r-b"] },
  { yaml: "name: x\ntasks: []\n", run_ids: ["r-c"] },
]);
assert.deepEqual([...byRun.keys()], ["r-a", "r-b"]);
assert.equal(byRun.get("r-b").models.length, 2);

// Who let it through, from the pipeline run its provenance names.
const ciTask = (over) => ({ status: "succeeded", decided_by: null, decision_comment: null, finished_at: null, ...over });
assert.deepEqual(
  approvalOf(
    [ciTask({ decided_by: null }), ciTask({ decided_by: "alice", decision_comment: "looks right", finished_at: "2026-10-31T10:00:00Z" })],
    [],
  ),
  { by: "person", who: "alice", comment: "looks right", at: "2026-10-31T10:00:00Z" },
);
// A rerun that asked twice: the later approval is the one that let it through.
assert.equal(
  approvalOf(
    [
      ciTask({ decided_by: "bob", finished_at: "2026-10-31T09:00:00Z" }),
      ciTask({ decided_by: "carol", finished_at: "2026-10-31T11:00:00Z" }),
    ],
    null,
  ).who,
  "carol",
);
// A rejection is not an approval; nor is a gate still open.
assert.deepEqual(approvalOf([ciTask({ status: "failed", decided_by: "dave" })], []), { by: "none" });
assert.deepEqual(approvalOf([ciTask({ status: "awaiting_approval" })], [{ name: AUTO_APPROVED_ARTIFACT }]), { by: "policy" });
assert.deepEqual(approvalOf([ciTask({ decided_by: "timeout", finished_at: "t" })], []), { by: "timeout", at: "t" });
// No gate decided: the policy's digest says auto_approve let it through.
assert.deepEqual(
  approvalOf([ciTask({})], [{ task: "plan", name: "verdict" }, { task: "plan", name: AUTO_APPROVED_ARTIFACT }]),
  { by: "policy" },
);
assert.deepEqual(approvalOf([ciTask({})], [{ name: "verdict" }]), { by: "none" });
assert.deepEqual(approvalOf([ciTask({})], null), { by: "unknown", why: "its pipeline run's artifacts could not be listed" });

assert.equal(approvalWords({ by: "person", who: "alice", comment: null, at: null }, "prod"), "approved by alice");
assert.equal(
  approvalWords({ by: "policy" }, "prod"),
  "auto-approved under prod's auto_approve — no reviewer",
  "the policy's approval says nobody read it",
);

// The list asks dagron-api for the plan source's runs.
globalThis.fetch = async (url) => {
  asked = { url };
  return new Response("[]", { status: 200, headers: { "content-type": "application/json" } });
};
try {
  await listRuns({ source: PLAN_SOURCE, limit: 26 });
  assert.equal(asked.url, "/api/runs?source=plan&limit=26");
} finally {
  globalThis.fetch = realFetch;
}

console.log("check:state ok");
