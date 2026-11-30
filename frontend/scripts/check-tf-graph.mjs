#!/usr/bin/env node
// Hold the plan graph's reading of `dagron.tfgraph.v1` to what it promises.
//
//     npm run check:tf-graph
//
// `dagron-step-tf graph` writes the document (crates/dagron-step-tf); the
// Approvals page and run detail draw it. A gate shows it when it lists a
// `<task>/tfgraph.json`; an action this console does not know still draws; an
// edge to a node that is not there is dropped rather than drawn to nothing.
//
// No test framework, matching the other check scripts.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { actionMeta, changedInstances, countBadge, emptyMessage, hasDiffs, keysLine, lineText, matches, parseTfGraph, summaryOf, tfGraphOf, instancesTitle } = await import("@/lib/tf-graph");

const bytes = (v) => new TextEncoder().encode(typeof v === "string" ? v : JSON.stringify(v));

// The shape the step writes for tests/fixtures/tofu-1.13-change.json, cut down.
const doc = {
  format: "dagron.tfgraph.v1",
  terraform_version: "1.13.9",
  summary: { delete: 1, "no-op": 4, replace: 1, update: 2 },
  nodes: [
    {
      id: "terraform_data.public_subnet",
      mode: "managed",
      type: "terraform_data",
      name: "public_subnet",
      action: "mixed",
      instances: [
        { address: 'terraform_data.public_subnet["az-a"]', key: '["az-a"]', action: "update" },
        { address: 'terraform_data.public_subnet["az-b"]', key: '["az-b"]', action: "delete", reason: "delete_because_each_key" },
      ],
    },
    { id: "terraform_data.vpc", mode: "managed", type: "terraform_data", name: "vpc", action: "replace", instances: [{ address: "terraform_data.vpc", key: "", action: "replace" }] },
    { id: "module.net.terraform_data.sg", mode: "managed", type: "terraform_data", name: "sg", module: "module.net", action: "update", instances: [{ address: "module.net.terraform_data.sg", key: "", action: "update" }] },
  ],
  edges: [
    { source: "terraform_data.vpc", target: "module.net.terraform_data.sg" },
    { source: "terraform_data.vpc", target: "terraform_data.public_subnet" },
    { source: "terraform_data.vpc", target: "terraform_data.lb" },
  ],
};

const parsed = parseTfGraph(bytes(doc));
assert.ok("graph" in parsed, JSON.stringify(parsed));
const g = parsed.graph;
assert.equal(g.edges.length, 2, "the edge to lb, which is not a node, is dropped");
assert.deepEqual(summaryOf(g), [["update", 2], ["replace", 1], ["delete", 1]], "Terraform's order, no zeros, no unchanged");

const [subnet, vpc, sg] = g.nodes;
assert.equal(keysLine(subnet), '~["az-a"] −["az-b"]', "a mixed node says each key's action");
assert.equal(keysLine({ ...subnet, action: "create" }), '["az-a"] ["az-b"]');
assert.equal(keysLine(vpc), "");
assert.match(instancesTitle(subnet), /az-b.*delete \(delete_because_each_key\)/);

assert.ok(matches(sg, "MODULE.NET"), "case does not matter");
assert.ok(matches(subnet, "az-b"), "an instance's address answers");
assert.ok(matches(vpc, "terraform_data"), "the type answers");
assert.ok(matches(vpc, "  "), "an empty search matches everything");
assert.ok(!matches(vpc, "subnet"));

assert.equal(actionMeta("create").glyph, "+");
assert.equal(actionMeta("some-future-action").label, "unknown action", "a newer step's action still draws");

assert.deepEqual(parseTfGraph(bytes("{")), { error: "tfgraph.json is not JSON" });
assert.deepEqual(parseTfGraph(bytes({ format: "dagron.state-envelope.v1" })), { error: "not a dagron.tfgraph.v1 document" });
assert.ok("error" in parseTfGraph(bytes({ format: "dagron.tfgraph.v1", nodes: [] })));
// A node the page would throw on is refused, not drawn: a render error would take the
// whole Approvals page, every gate on it, down with it.
for (const broken of [
  { ...doc.nodes[1], type: undefined },
  { ...doc.nodes[1], instances: undefined },
  { ...doc.nodes[1], instances: [{ address: "x" }] },
  null,
]) {
  const r = parseTfGraph(bytes({ ...doc, nodes: [doc.nodes[0], broken] }));
  assert.deepEqual(r, { error: "node 1 of the graph is not a resource this page can draw" }, JSON.stringify(broken));
}
assert.ok("graph" in parseTfGraph(bytes({ ...doc, nodes: [{ ...doc.nodes[1], added_by_a_newer_step: 1 }] })), "an extra field is fine");
// The resource panel's fields are checked too: `(i.diff ?? []).map` throws on a diff
// that is not a list, and that is the same whole-page crash.
const withInstance = (extra) => ({ ...doc, nodes: [{ ...doc.nodes[1], instances: [{ ...doc.nodes[1].instances[0], ...extra }] }] });
for (const broken of [{ diff: "a" }, { diff: [{ op: "~" }] }, { unchanged: "3" }, { import_id: 7 }]) {
  assert.ok("error" in parseTfGraph(bytes(withInstance(broken))), JSON.stringify(broken));
}
assert.ok(
  "graph" in parseTfGraph(bytes(withInstance({ diff: [{ op: "~", path: "a", before: "1", after: "2", forces: true }], unchanged: 2, import_id: "i-1" }))),
  "a well-formed diff draws",
);

const gate = (paths) => ({ show: paths.map((path) => ({ path, url: `/api/runs/r/artifacts/${path}`, bound: false, sha256: null })) });
assert.equal(tfGraphOf(gate(["plan/plan.txt", "plan/tfgraph.json"]))?.path, "plan/tfgraph.json");
assert.equal(tfGraphOf(gate(["plan/plan.txt"])), null);
assert.equal(tfGraphOf(gate(["tfgraph.json/plan.txt"])), null, "the name, not the task, is what says it");

// The diff lines read as `plan` prints them.
assert.equal(lineText({ op: "~", path: "input", before: '"a"', after: "(known after apply)" }), '~ input = "a" -> (known after apply)');
assert.equal(lineText({ op: "+", path: "triggers_replace", after: '"v2"', forces: true }), '+ triggers_replace = "v2"  # forces replacement');
assert.equal(lineText({ op: "-", path: "id", before: '"x"' }), '- id = "x"');
assert.equal(lineText({ op: " ", path: "b64_url", before: '"p-9hUg"' }), '  b64_url = "p-9hUg"', "an import's adopted attribute");
assert.equal(hasDiffs(g), false, "this graph was made without values");
const withDiff = { ...g, nodes: [{ ...vpc, instances: [{ ...vpc.instances[0], diff: [], unchanged: 2 }] }] };
assert.equal(hasDiffs(withDiff), true, "only unchanged attributes still means values were read");

// A module scaled from 2 to 3: the node is the one new instance, not "mixed".
const scaled = {
  id: "module.cluster.terraform_data.cp", type: "terraform_data", name: "cp", mode: "managed", action: "create",
  instances: [
    { address: "module.cluster[0].terraform_data.cp", key: "[0]", action: "no-op" },
    { address: "module.cluster[1].terraform_data.cp", key: "[1]", action: "no-op" },
    { address: "module.cluster[2].terraform_data.cp", key: "[2]", action: "create" },
  ],
};
assert.equal(countBadge(scaled), "1 of 3");
assert.equal(keysLine(scaled), "[2]", "the unchanged instances are not listed as change");
assert.equal(changedInstances(scaled).length, 1);
assert.match(instancesTitle(scaled), /· 2 unchanged$/);
assert.equal(countBadge({ ...scaled, instances: scaled.instances.slice(2) }), null);
assert.equal(countBadge({ ...scaled, instances: scaled.instances.map((i) => ({ ...i, action: "create" })) }), "×3");

// A move reads as one, and is found by its old address.
const moved = {
  id: "module.application.random_password.t", type: "random_password", name: "t", mode: "managed", action: "move",
  instances: [{ address: "module.application.random_password.t", key: "", action: "move", moved_from: "module.app.random_password.t" }],
};
assert.equal(actionMeta("move").label, "move");
assert.ok(matches(moved, "module.app."), "searching the old address finds the moved resource");
assert.match(instancesTitle(moved), /from module\.app\.random_password\.t/);

// The outputs the plan changes survive parsing (names only, as the step writes them).
const withOutputs = parseTfGraph(bytes({ ...doc, outputs: [{ name: "db_conn", action: "update" }] }));
assert.deepEqual(withOutputs.graph.outputs, [{ name: "db_conn", action: "update" }]);
assert.deepEqual(parsed.graph.outputs, [], "a graph from a step before outputs has none");
// The page reads each output's name and action: a malformed one is refused, not drawn.
for (const outputs of [[null], [{ name: "x" }], [{ action: "update" }], "db_conn", [{ name: 1, action: "update" }]]) {
  assert.ok("error" in parseTfGraph(bytes({ ...doc, outputs })), JSON.stringify(outputs));
}
// A plan that changes only outputs does not say it changes nothing.
const outputsOnly = { ...doc, nodes: [], edges: [], outputs: [{ name: "db_conn", action: "update" }] };
assert.match(emptyMessage(parseTfGraph(bytes(outputsOnly)).graph), /only the root outputs/);
assert.equal(emptyMessage(parseTfGraph(bytes({ ...doc, nodes: [], edges: [] })).graph), "The plan changes nothing.");

// A state lock a job gave up on, and the request that releases it.
const { parseTfLock, unlockOutcome, unlockRequest } = await import("@/lib/tf-lock");
const lockDoc = { format: "dagron.tflock.v1", stack: "network", id: "e94e3f57-95b3-4e4f-86d9-96d9a0e72d2b",
  who: "runner@node-7", operation: "OperationTypeApply", created: "2026-11-11 17:55:29 +0000 UTC", unlock_pipeline: "terraform-unlock" };
const lk = parseTfLock("plan_network", bytes(lockDoc));
assert.ok("lock" in lk, JSON.stringify(lk));
const ci = { kind: "ci", forge_host: "github.com", repo: "acme/infra", ref: "refs/heads/main" };
assert.deepEqual(unlockRequest(lk.lock, ci), {
  body: { repo: "github.com/acme/infra", ref: "refs/heads/main", pipeline: "terraform-unlock",
          inputs: { stack: "network", lock_id: "e94e3f57-95b3-4e4f-86d9-96d9a0e72d2b" } },
  key: "unlock-network-e94e3f57-95b3-4e4f-86d9-96d9a0e72d2b",
});
assert.equal(unlockRequest(lk.lock, { ...ci, kind: "manual" }), null, "a run dagron-ci did not start has no repository to ask");
assert.equal(unlockRequest(lk.lock, { ...ci, repo: "github.com/acme/infra" }).body.repo, "github.com/acme/infra");
// Nothing outside what unlock.sh takes is ever asked for.
assert.ok("error" in parseTfLock("p", bytes({ ...lockDoc, id: "x; rm -rf /" })));
assert.ok("error" in parseTfLock("p", bytes({ ...lockDoc, stack: "../prod" })));
assert.ok("error" in parseTfLock("p", bytes({ ...lockDoc, id: "-force" })), "an id that is a flag, as unlock.sh refuses");
assert.ok("error" in parseTfLock("p", bytes({ ...lockDoc, format: "other" })));

// What became of a request is what dagron-ci says, not that it answered 2xx.
assert.equal(unlockOutcome({ id: "01ab", state: "new" }).kind, "queued", "queued: no run yet, no approval to point at");
assert.match(unlockOutcome({ id: "01ab", state: "new" }).text, /queued as dagron-ci event 01ab, not yet started/);
const started = unlockOutcome({ id: "01ab", state: "done", engine_runs: [{ id: "run-0123456789abcdef" }] });
assert.equal(started.kind, "started");
assert.match(started.text, /run run-01234567 started; check Approvals for a pending request/, "a run is not proof of an approval waiting");
// Asked again, a request answers with its event however that ended (a 200).
const failed = unlockOutcome({ id: "01ab", state: "failed", reason: "no pipeline terraform-unlock at refs/heads/main" });
assert.equal(failed.kind, "failed");
assert.match(failed.text, /did not start it \(failed\): no pipeline terraform-unlock/);
assert.equal(unlockOutcome({ id: "01ab", state: "skipped", reason: "" }).kind, "failed");

// Grouping by module: a module's resources become one node, its edges one each way.
{
  const { groupByModule, topModule } = await import("@/lib/tf-graph");
  const n = (id, action, module) => ({ id, mode: "managed", type: "t", name: id, module, action, instances: [] });
  const g = {
    format: "dagron.tfgraph.v1",
    summary: {},
    nodes: [
      n("a.root", "create"),
      n("module.net.t.vpc", "create", "module.net"),
      n("module.net.module.sub.t.s", "update", "module.net.module.sub"),
      n("module.net.t.rt", "create", "module.net"),
      n("module.app.t.web", "replace", "module.app"),
    ],
    edges: [
      { source: "a.root", target: "module.net.t.vpc" },
      { source: "a.root", target: "module.net.t.rt" },
      { source: "module.net.t.vpc", target: "module.net.module.sub.t.s" },
      { source: "module.net.t.rt", target: "module.app.t.web" },
      { source: "module.net.module.sub.t.s", target: "module.app.t.web" },
    ],
  };
  assert.equal(topModule(g.nodes[2]), "module.net");
  assert.equal(topModule(g.nodes[0]), null);
  const shut = groupByModule(g, new Set());
  assert.deepEqual(shut.resources.map((r) => r.id), ["a.root"]);
  assert.deepEqual(
    shut.groups.map((m) => [m.id, m.members.length, m.counts]),
    [
      ["module.net", 3, [["create", 2], ["update", 1]]],
      ["module.app", 1, [["replace", 1]]],
    ],
  );
  // Deduped, and none inside a module.
  assert.deepEqual(shut.edges, [
    { source: "a.root", target: "module.net" },
    { source: "module.net", target: "module.app" },
  ]);
  const one = groupByModule(g, new Set(["module.net"]));
  assert.deepEqual(one.resources.map((r) => r.id), ["a.root", "module.net.t.vpc", "module.net.module.sub.t.s", "module.net.t.rt"]);
  assert.deepEqual(one.edges.length, 5);
  assert.ok(one.edges.some((e) => e.source === "module.net.t.rt" && e.target === "module.app"));
}

// "Run pipeline" (N8): the form's inputs, and the request it sends.
{
  const { fullRef, initialValues, keyFor, problems, runRequest, MAX_INPUT_BYTES } = await import("@/lib/run-pipeline");
  const deploy = {
    file: "deploy.yaml",
    name: "deploy",
    inputs: [
      { name: "channel", description: null, default: "beta", required: false },
      { name: "stack", description: "which stack", default: null, required: true },
    ],
  };
  const v = initialValues(deploy);
  assert.deepEqual(v, { channel: "beta", stack: "" });
  assert.deepEqual(problems(deploy, v), { stack: "required" });
  assert.deepEqual(problems(deploy, { ...v, stack: "   " }), { stack: "required" });
  assert.deepEqual(problems(deploy, { ...v, stack: "net" }), {});
  // Bytes, not characters: four-byte characters count four.
  assert.deepEqual(problems(deploy, { stack: "x", channel: "😀".repeat(MAX_INPUT_BYTES / 4 + 1) }), { channel: `at most ${MAX_INPUT_BYTES} bytes` });
  // Empty inputs are left to the pipeline's default; undeclared ones never sent.
  // The commit the form was read from is the one run, whatever the ref does next.
  const listing = { repo: "github.com/acme/infra", ref: "refs/heads/main", sha: "a1b2c3" };
  const body = runRequest(listing, deploy, { channel: "", stack: "net", lock_id: "x" });
  assert.deepEqual(body, {
    repo: "github.com/acme/infra",
    ref: "refs/heads/main",
    sha: "a1b2c3",
    pipeline: "deploy.yaml",
    inputs: { stack: "net" },
  });
  // The same request sent again keeps its key; a changed one gets a new one.
  let n = 0;
  const mint = () => `k${++n}`;
  const first = keyFor(null, body, mint);
  assert.equal(first.key, "k1");
  assert.equal(keyFor(first, { ...body }, mint).key, "k1", "a retry of the same request is the same run");
  assert.equal(keyFor(first, { ...body, inputs: { stack: "app" } }, mint).key, "k2", "another request is another run");
  assert.equal(fullRef(" main "), "refs/heads/main");
  assert.equal(fullRef("refs/tags/v1"), "refs/tags/v1");
}

console.log("check:tf-graph ok");
