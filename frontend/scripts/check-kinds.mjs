#!/usr/bin/env node
// Hold the visual editor to the task kinds it claims to edit, and the example
// gallery to what it says about each starter.
//
//     npm run check:kinds
//
// The claims checked, through the real modules:
//
//   1. **Every starter opens in Visual and round-trips.** Each spec in
//      `starters.ts` passes `visualSupport`, and parse → `modelToYaml` → parse
//      gives back the same document. A starter that locked, or changed on the
//      way through the editor, would be a gallery card that lies.
//   2. **A shape the model can't read back locks.** `wait`, `cache`,
//      `env_from` and `hook` are modeled fields; a value in any other shape
//      must lock the tab rather than be dropped or changed on a save.
//   3. **The rows on the nodes.** An approval gate, a sensor, a cache,
//      env_from and a hook each say what they do (`describeKinds`).
//   4. **The thumbnails.** A fan-out draws its copies, a fan-out counted at
//      run time draws dashed, and a hook draws last without doubled edges.
//   5. **The gallery's default.** Unset, it opens by itself only for an empty
//      workspace; a choice made in this browser overrides that.
//
// No test framework, matching `check-loops.mjs`: Node strips the types and the
// assertions are `assert`.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

// gallery-prefs reads localStorage; Node has none, so this is the browser's.
const store = new Map();
globalThis.localStorage = {
  getItem: (k) => (store.has(k) ? store.get(k) : null),
  setItem: (k, v) => store.set(k, String(v)),
  removeItem: (k) => store.delete(k),
};

const yaml = (await import("js-yaml")).default;
const { modelToYaml, parseModel } = await import("@/lib/spec-model");
const { visualSupport } = await import("@/lib/spec-support");
const { STARTERS } = await import("@/lib/starters");
const { describeKinds } = await import("@/lib/task-kinds");
const { starterFacts } = await import("@/lib/starter-facts");
const { setGalleryAutoOpen, shouldAutoOpenGallery } = await import("@/lib/gallery-prefs");

let checks = 0;
const sorted = (v) =>
  Array.isArray(v)
    ? v.map(sorted)
    : v && typeof v === "object"
      ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sorted(v[k])]))
      : v;
const same = (a, b) => JSON.stringify(sorted(a)) === JSON.stringify(sorted(b));

// 1. Every starter: Visual, and a lossless round trip.
for (const s of STARTERS) {
  const support = visualSupport(s.spec);
  assert.ok(support.ok, `starter ${s.id} locks the visual editor: ${support.reasons.join("; ")}`);
  const { model, error } = parseModel(s.spec);
  assert.ok(model, `starter ${s.id} does not parse into the model: ${error}`);
  assert.ok(same(yaml.load(modelToYaml(model)), yaml.load(s.spec)), `starter ${s.id} changes on a round trip`);
  checks += 2;
}

// 2. Shapes the model can't read back lock the tab.
const task = (fields) => `name: x\ntasks:\n  - { name: b, command: ["true"] }\n  - { name: a, depends_on: [b], ${fields} }\n`;
const locks = {
  "a wait with two kinds": task(`type: wait, wait: { for: 30s, url: "http://x" }`),
  "a wait without type: wait": task(`command: ["true"], wait: { for: 30s }`),
  "type: wait without a wait": task(`type: wait`),
  "a wait kind that isn't a string": task(`type: wait, wait: { for: 30 }`),
  "a cache without a key": task(`command: ["true"], cache: { max_age_secs: 5 }`),
  "a negative cache age": task(`command: ["true"], cache: { key: k, max_age_secs: -1 }`),
  "a fractional cache age": task(`command: ["true"], cache: { key: k, max_age_secs: 1.5 }`),
  "a cache with another key": task(`command: ["true"], cache: { key: k, ttl: 5 }`),
  "an env_from read that isn't one": task(`command: ["true"], env_from: [{ name: X, task: b, read: all }]`),
  "an env_from entry with another key": task(`command: ["true"], env_from: [{ name: X, task: b, read: status, as: y }]`),
  "a hook that isn't one": task(`command: ["true"], hook: on_success`),
};
for (const [why, spec] of Object.entries(locks)) {
  assert.ok(!visualSupport(spec).ok, `${why} should lock the visual editor`);
  checks++;
}
// And the shapes it does read stay open and round-trip, a zero cache age too.
for (const spec of [
  task(`command: ["true"], cache: { key: k, max_age_secs: 0 }`),
  task(`command: ["true"], env_from: [{ name: X, task: b, read: last_line }], hook: on_exit`),
  task(`type: wait, wait: { dataset: "s3://lake/x" }`),
]) {
  assert.ok(visualSupport(spec).ok, `should open in Visual:\n${spec}`);
  assert.ok(same(yaml.load(modelToYaml(parseModel(spec).model)), yaml.load(spec)), `should round-trip:\n${spec}`);
  checks += 2;
}

// 3. The rows on the nodes.
const rows = (id) => {
  const { model } = parseModel(STARTERS.find((s) => s.id === id).spec);
  return Object.fromEntries(model.tasks.map((t) => [t.name, describeKinds(t).map((r) => r.badge)]));
};
assert.deepEqual(rows("approval-gate").review, ["✋ approval gate"]);
assert.deepEqual(rows("wait-sensor")["cool-down"], ["⏳ waits 30s"]);
assert.deepEqual(rows("wait-sensor")["wait-for-api"], ["⏳ until URL answers"]);
assert.deepEqual(rows("cached-task").expensive_lookup, ["⛁ cached"]);
assert.deepEqual(rows("cached-task").use_it, ["↤ reads expensive_lookup"]);
assert.deepEqual(rows("failure-hooks").alert, ["⚑ on failure · after all"]);
assert.deepEqual(rows("hello").greet, []);
checks += 7;

// 4. The thumbnails.
const facts = (id) => starterFacts(STARTERS.find((s) => s.id === id).spec);
const layer = (f, name) => f.layers.find((l) => l.name === name);
assert.equal(layer(facts("template-fanout"), "process").copies, 3, "with_items over three draws three");
assert.equal(layer(facts("template-fanout"), "process").dynamic, false);
assert.equal(layer(facts("runtime-fanout"), "process").dynamic, true, "with_output_of is counted at run time");
const hooks = facts("failure-hooks");
const alert = layer(hooks, "alert");
assert.ok(alert.hook && alert.depth > Math.max(...hooks.layers.filter((l) => !l.hook).map((l) => l.depth)), "a hook draws last");
assert.ok(hooks.edges.some((e) => e.target === "alert" && e.dashed), "a hook's edges are dashed");
// A hook that also depends on a task gets that one edge, not a dashed one over it.
const both = starterFacts(`name: x
tasks:
  - { name: a, command: ["true"] }
  - { name: h, command: ["true"], hook: on_exit, depends_on: [a] }
`);
const keys = both.edges.map((e) => `${e.source}>${e.target}`);
assert.equal(new Set(keys).size, keys.length, `doubled thumbnail edges: ${keys.join(", ")}`);
checks += 6;

// 5. The gallery's default, and a choice overriding it.
assert.equal(shouldAutoOpenGallery(0), true, "an empty workspace opens it");
assert.equal(shouldAutoOpenGallery(3), false, "a workspace with workflows does not");
setGalleryAutoOpen(true);
assert.equal(shouldAutoOpenGallery(3), true, "opting in opens it anyway");
setGalleryAutoOpen(false);
assert.equal(shouldAutoOpenGallery(0), false, "opting out keeps it closed");
checks += 4;

// The command's field keeps what is typed while it says what the workflow has:
// letter by letter, a space between two words is not lost.
{
  const { parseCommand, shownCommand } = await import("@/lib/spec-model");
  for (const line of ["echo hello world", 'sh -c "echo a  b"', "echo 'it is' ", "a\\ b "]) {
    let typed = "";
    for (const key of line) {
      typed = shownCommand(parseCommand(typed), typed) + key;
      assert.equal(shownCommand(parseCommand(typed), typed), typed);
    }
    assert.equal(typed, line);
  }
  // Changed from elsewhere (the YAML tab), it shows the workflow's.
  assert.equal(shownCommand(["ls", "-l"], "echo "), "ls -l");
}

console.log(`check:kinds — ${checks} checks passed (${STARTERS.length} starters)`);
