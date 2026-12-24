#!/usr/bin/env node
// Hold the console's reading of a handed-back task to the engine's.
//
//     npm run check:queued
//
// A `ready` task handed back to wait carries its last refusal
// (`quota_wait_detail`), and the badge names what it waits on by how that
// refusal begins: `queuedOn` in src/lib/adapter.ts, a copy of
// `dagron_core::quota_wait::waiting_on`. The refusals below are the executor's
// own, as `Backpressure` writes them (crates/dagron-executor/src/executor.rs,
// kube_clearing.rs, kube_executor.rs); where one changes there, change it here.
//
// No test framework, matching `check-recipe-vectors.mjs`: Node strips the types
// and the assertions are `assert`.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { queuedOn, waitingOn, QUEUED_PREFIXES } = await import("@/lib/adapter");

// The prefixes themselves: the console's copy equals the fixture, which
// `the_console_reads_the_same_prefixes` in dagron-core holds to the Rust
// constants.
const { readFile } = await import("node:fs/promises");
const fixture = JSON.parse(
  await readFile(new URL("./queued-prefixes.json", import.meta.url), "utf8"),
);
assert.deepEqual({ ...QUEUED_PREFIXES }, fixture, "adapter.ts QUEUED_PREFIXES vs queued-prefixes.json");

const QUOTA =
  "not started: pod refused by namespace ResourceQuota 'tenant-quota' (requested: limits.cpu=550m, used: limits.cpu=3750m, limited: limits.cpu=4)";
const SENTINEL_MOVED =
  "not started: waiting on the namespace's network sentinel: this task asked for the allowlist 'narrow' (isolation.network: allow:narrow), and the network sentinel did not stand still. The task was not started: tried again later";
const SENTINEL_DOWN =
  "not started: waiting on the namespace's network sentinel: this task asked for the allowlist 'narrow', and in namespace 'dagron' no sentinel pod is up. The task was not started. This engine has read it with no pod up for 30 s: tried again later, until that is 600 s (DAGRON_KUBE_SENTINEL_WAIT_SECS)";
const API_UNREAD =
  "not started: waiting on the executor's API: this task asked for the allowlist 'narrow', and in namespace 'dagron' its pod 'sched-1' could not be read (no answer in 10 s): tried again later";
const API_EARLIER =
  "not started: waiting on the executor's API: an earlier attempt of this task may still be running: no answer";

const cases = [
  [QUOTA, "quota"],
  [SENTINEL_MOVED, "sentinel"],
  [SENTINEL_DOWN, "sentinel"],
  [API_UNREAD, "api"],
  [API_EARLIER, "api"],
  // Without the `not started: ` prefix, as the engine also reads it.
  [SENTINEL_MOVED.slice("not started: ".length), "sentinel"],
  [API_EARLIER.slice("not started: ".length), "api"],
  // Only how it begins: a quota refusal that names a sentinel, or the API,
  // further on is still quota's.
  [`${QUOTA} (waiting on the namespace's network sentinel)`, "quota"],
  [`not started: pod refused by quota; waiting on the executor's API later`, "quota"],
  // Nothing said is quota's, as the engine's fallback.
  ["", "quota"],
  [null, "quota"],
  [undefined, "quota"],
];
for (const [detail, want] of cases) {
  assert.equal(queuedOn(detail), want, `queuedOn(${JSON.stringify(detail)})`);
}

// The badge.
const ready = (detail) => ({
  status: "ready",
  quota_wait_since: "2026-12-12T00:00:00Z",
  quota_wait_detail: detail,
});
assert.deepEqual(waitingOn(ready(QUOTA)), {
  label: "Waiting on quota",
  detail: QUOTA,
  queued: "quota",
});
assert.equal(waitingOn(ready(SENTINEL_MOVED)).label, "Waiting on network sentinel");
assert.equal(waitingOn(ready(API_EARLIER)).label, "Waiting on executor API");
assert.equal(waitingOn(ready(API_EARLIER)).queued, "api");
// A row that is not ready is not handed back, whatever it carries.
assert.equal(waitingOn({ ...ready(QUOTA), status: "succeeded" }), null);

console.log(`check-queued: ${cases.length + 6} checks passed`);
