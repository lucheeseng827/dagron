#!/usr/bin/env node
// Hold the actions console's reading of a plan and an intent to what the
// step and the API write (crates/dagron-step-kube/src/docs.rs `Plan`,
// docs/API.md's intent).
//
//     npm run check:actions
//
// No test framework, matching the other checks: Node strips the types and
// the assertions are `assert`.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { readPlan, endedOn, nextCursor, intentLabel, FINAL_STATES, INTENT_STATES, shown, sha256Hex, planBytes } = await import(
  "@/lib/actions"
);

// A scale's plan, as the step writes it.
const plan = {
  schema: "dagron.action.plan.v1",
  class: "k8s.scale",
  target: "k8s:shop/Deployment/web",
  intent: "i1",
  inputs: { replicas: "6" },
  object: {},
  before: { fields: { replicas: 4 } },
  change: { replicas: 6 },
  after_fields: { replicas: 6 },
  after_digest: "d",
  dry_run: {},
  diff: [{ path: "spec.replicas", before: 4, after: 6 }],
  blast_radius: {
    declared: { scope: "namespace", reversible: true, data_loss: false, limits: { max_pods: 5 } },
    computed: { delta: 2, pods: 2 },
  },
  limits: [
    { name: "max_pods", limit: 5, actual: 2, within: true },
    { name: "max_ratio", limit: 0.25, actual: null, within: false },
  ],
  exceeds: ["max_ratio"],
  planned_at: "2026-12-13T00:00:00Z",
};
const read = readPlan(plan);
assert.equal(read.target, "k8s:shop/Deployment/web");
assert.deepEqual(read.changes, [{ path: "spec.replicas", before: "4", after: "6" }]);
assert.equal(read.declared["limits.max_pods"], "5");
assert.equal(read.declared.reversible, "true");
assert.equal(read.computed.delta, "2");
assert.deepEqual(read.limits[0], { name: "max_pods", value: "2", limit: "5", within: true });
assert.deepEqual(read.limits[1], { name: "max_ratio", value: "—", limit: "0.25", within: false });
assert.deepEqual(read.exceeds, ["max_ratio"]);
assert.equal(read.rollsBack, null);
assert.equal(readPlan({ ...plan, rolls_back: { intent: "i0", run: "r", digest: "x" } }).rollsBack, "i0");

// What does not read as a plan is none: never half of one.
for (const bad of [null, [], "x", { target: "t" }, { ...plan, diff: [{ before: 1 }] }, { ...plan, diff: [3] }]) {
  assert.equal(readPlan(bad), null, JSON.stringify(bad));
}

// How it ended: its refusal first, else its verdict.
assert.equal(endedOn({ refusal: { code: "plan_expired", message: "too late" }, verdict: null }), "plan_expired: too late");
assert.equal(endedOn({ refusal: null, verdict: { outcome: "rolled_back", reason: "verify failed" } }), "rolled_back: verify failed");
assert.equal(endedOn({ refusal: null, verdict: null }), null);

assert.equal(nextCursor({ next: "2026|i1" }), "2026|i1");
assert.equal(nextCursor({ next: null }), null);
assert.equal(nextCursor({ next: "" }), null);
assert.equal(intentLabel("awaiting_execute"), "awaiting execute");
assert.equal(shown(undefined), "—");
assert.equal(shown({ a: 1 }), '{"a":1}');

// Every state the API has, and the final ones among them
// (dagron_core::action_intent::IntentState).
assert.equal(INTENT_STATES.length, 15);
assert.equal(new Set(INTENT_STATES).size, 15);
for (const s of ["succeeded", "rolled_back", "rollback_failed", "denied", "rejected", "approval_timeout", "refused", "withdrawn"]) {
  assert.ok(FINAL_STATES.has(s), s);
}
for (const s of ["proposed", "planned", "awaiting_execute", "awaiting_approval", "applying", "verifying", "recovering"]) {
  assert.ok(!FINAL_STATES.has(s), s);
}

// A plan's digest, as the API's (sha256, hex); the plan run's bytes, else
// the plan its decision kept.
assert.equal(
  await sha256Hex(new TextEncoder().encode("abc")),
  "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
);
const kept = new Uint8Array([1]);
const failed = (status) => Object.assign(new Error(`${status}: no`), { status });
assert.equal(await planBytes(async () => { throw failed(404); }, async () => kept), kept);
assert.equal(await planBytes(async () => { throw failed(410); }, async () => kept), kept);
for (const thrown of [failed(403), failed(500), new Error("network")]) {
  await assert.rejects(planBytes(async () => { throw thrown; }, async () => kept), (e) => e === thrown);
}
assert.equal((await planBytes(async () => new Uint8Array([2]), async () => kept))[0], 2);

console.log("check:actions ok");
