#!/usr/bin/env node
// Hold the console's reading of a CI job's log, and of a run's jobs, to what
// the step runner writes and the engine names.
//
//     npm run check:ci
//
// The run page shows a job's log by step, with its report beside it, by
// reading the lines dagron-ci-exec writes among the job's own
// (`::dagron-ci::…`, crates/dagron-ci-exec/README.md). dagron-ci reads the
// same lines for a check run (crates/dagron-ci/src/said.rs), and holds them
// to bounds whatever wrote them, since a step can print any of them. The
// console must agree with it: what one shows and the other posts is one
// report. A run's jobs are read from its tasks' names, the one thing that
// says which task is an instance of which job.
//
// No test framework, matching the other check scripts.

import assert from "node:assert/strict";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const { parseCiLog, hasCiSteps, hasCiReport, stepReads, countsLine, SKIPPED_LINE } = await import("@/lib/ci-log");
const { jobRows, hasInstances, jobStatus, jobOrder, firstJob, fanOutItems, itemLabel, withValues } = await import(
  "@/lib/ci-jobs"
);
const {
  logSections,
  openByDefault,
  firstFailed,
  locate,
  findPattern,
  findHits,
  parseLineHash,
  lineHash,
  sectionGroups,
  groupKey,
  reveal,
  targetSection,
  commandLevel,
} = await import("@/lib/job-log");
const { groupMarks, hasGroups, shownLines, drawnAt, groupOf } = await import("@/lib/log-groups");
const { attemptReads, attemptFailed } = await import("@/lib/attempts");

// ── A job's log, by step ─────────────────────────────────────────────────────

const output = [
  "Cloning into '.'...",
  "::dagron-ci::step::1::start::install",
  "added 12 packages",
  "::dagron-ci::warning::no timeout(1) in this image",
  "::dagron-ci::step::1::end::0",
  "::dagron-ci::step::2::start::flaky",
  "this step fails on purpose",
  "::dagron-ci::step::2::end::7",
  "::dagron-ci::step::2::continued",
  "::dagron-ci::step::3::start::test",
  "echo ::dagron-ci::step::9::end::0",
  "1 failed\r",
  "::dagron-ci::step::3::end::1",
  '::dagron-ci::report::{"tests":12,"failures":1,"errors":0,"skipped":2,"findings":1,"more_annotations":0,"more_failed":0,"problems":["lint.sarif could not be read: no such file"]}',
  '::dagron-ci::annotation::{"path":"src/lib.rs","start_line":7,"end_line":9,"level":"failure","title":"t.bad","message":"left != right"}',
  '::dagron-ci::failed::{"name":"t.bad","message":"left != right\\nat line 7"}',
  '::dagron-ci::summary::"## Built\\n\\n"',
  '::dagron-ci::summary::"3 crates."',
  '::dagron-ci::result::{"protocol":1,"exit_code":1}',
  '::dagron-ci::job::{"outputs":{},"result":"failure"}',
  "::dagron-ci::newer::something a later runner says",
  "",
].join("\n");

assert.equal(hasCiSteps(output), true);
assert.equal(hasCiSteps("plain output\nof a task\n"), false);
assert.equal(hasCiSteps("echo ::dagron-ci::step::1::start::x"), false, "a marker is a line's beginning");

const log = parseCiLog(output);
assert.deepEqual(
  log.segments.map((s) => (s.kind === "step" ? `step ${s.step.n} ${s.step.name}` : `lines ${s.lines.length}`)),
  ["lines 1", "step 1 install", "step 2 flaky", "step 3 test"],
  "the log in its order: what came before the steps, then each step",
);
const [before, install, flaky, test] = log.segments;
assert.deepEqual(before.lines, ["Cloning into '.'..."]);
assert.deepEqual(
  install.step.lines,
  ["added 12 packages", "warning: no timeout(1) in this image"],
  "what the runner says to a reader stands where it was said",
);
assert.deepEqual([install.step.code, install.step.continued], [0, false]);
assert.deepEqual([flaky.step.code, flaky.step.continued], [7, true], "a step that failed and let the job go on");
assert.deepEqual(
  test.step.lines,
  ["echo ::dagron-ci::step::9::end::0", "1 failed"],
  "a line that only holds a marker is the step's own, and a carriage return is not part of a line",
);
assert.equal(test.step.code, 1);
assert.equal(
  log.segments.flatMap((s) => (s.kind === "step" ? s.step.lines : s.lines)).some((l) => l.includes("::dagron-ci::result")),
  false,
  "what is for a machine, and what this does not know, is left out",
);

// Each line keeps its number in the output as written, so a link to one
// names the same line by step as raw: the runner's lines between them are
// counted, and not shown.
assert.deepEqual(before.ns, [1]);
assert.deepEqual([install.step.at, install.step.ns], [2, [3, 4]], "a step starts at its runner's line");
assert.deepEqual([flaky.step.at, flaky.step.ns], [6, [7]]);
assert.deepEqual([test.step.at, test.step.ns], [10, [11, 12]]);

assert.deepEqual(stepReads(install.step, false), { label: "ok", tone: "ok" });
assert.deepEqual(stepReads(flaky.step, false), { label: "failed, exit 7 (the job went on)", tone: "failed" });
assert.deepEqual(stepReads(test.step, false), { label: "failed, exit 1", tone: "failed" });
assert.deepEqual(stepReads({ ...test.step, code: 124 }, false), { label: "timed out", tone: "failed" });

// A step whose end is not in the log yet: running while its task is, and
// said not to have ended once the task is over.
const tailing = parseCiLog("::dagron-ci::step::1::start::build\ncompiling");
assert.deepEqual(tailing.segments[0].step.lines, ["compiling"]);
assert.deepEqual(stepReads(tailing.segments[0].step, true), { label: "running", tone: "running" });
assert.deepEqual(stepReads(tailing.segments[0].step, false), { label: "did not end", tone: "unknown" });

// A job that ran no step (its condition did not hold) has a log of the
// runner's lines alone, each for a machine. A reader is told that it ran
// none, in place of a log with nothing in it.
const skipped = [
  "::dagron-ci::job::skipped",
  '::dagron-ci::result::{"exit_code":0,"protocol":3,"result":"skipped"}',
  '::dagron-ci::job::{"outputs":{},"result":"skipped"}',
  "",
].join("\n");
assert.equal(hasCiSteps(skipped), true);
assert.deepEqual(parseCiLog(skipped).segments, [{ kind: "lines", lines: [SKIPPED_LINE], ns: [1] }]);

// ── What the job said of itself ──────────────────────────────────────────────

assert.equal(hasCiReport(log), true);
assert.equal(hasCiReport(tailing), false);
assert.deepEqual(log.counts, {
  tests: 12,
  failures: 1,
  errors: 0,
  skipped: 2,
  findings: 1,
  more_annotations: 0,
  more_failed: 0,
  problems: ["lint.sarif could not be read: no such file"],
});
assert.equal(countsLine(log.counts), "12 tests: 1 failed, 0 errors, 2 skipped; 1 finding");
assert.deepEqual(log.annotations, [
  { path: "src/lib.rs", start_line: 7, end_line: 9, level: "failure", title: "t.bad", message: "left != right" },
]);
assert.deepEqual(log.failed, [{ name: "t.bad", message: "left != right\nat line 7" }]);
assert.equal(log.summary, "## Built\n\n3 crates.");

// The lines are a job's own word, on a stream its steps write to: what they
// may say is held to bounds here, as dagron-ci holds it for a check run.
const at = (path, line) =>
  `::dagron-ci::annotation::${JSON.stringify({ path, start_line: line, level: "shout", title: "t", message: "" })}`;
const outside = [
  at("/etc/passwd", 1),
  at("../secrets", 1),
  at("a/../../b", 1),
  at("a\\b", 1),
  at("", 1),
  at("src/lib.rs", 0),
  at("src/lib.rs", -4),
  at("src/lib.rs", 1.5),
  "::dagron-ci::annotation::not json",
  "::dagron-ci::annotation::[1,2]",
].join("\n");
assert.deepEqual(parseCiLog(outside).annotations, [], "a place outside the repository, and no place, is no annotation");
const kept = parseCiLog(at("src/lib.rs", 3)).annotations[0];
assert.deepEqual([kept.level, kept.message, kept.end_line], ["notice", "(no message)", 3]);
const many = parseCiLog(Array.from({ length: 59 }, (_, i) => at("src/lib.rs", i + 1)).join("\n"));
assert.equal(many.annotations.length, 50, "no more than a check run takes");
assert.equal(many.counts.more_annotations, 9, "and the rest is counted");
const long = parseCiLog(`::dagron-ci::failed::${JSON.stringify({ name: "n".repeat(5000), message: "m".repeat(5000) })}`);
assert.ok([...long.failed[0].name].length <= 160 && [...long.failed[0].message].length <= 400);
const big = parseCiLog(Array.from({ length: 20 }, () => `::dagron-ci::summary::${JSON.stringify("é".repeat(3000))}`).join("\n"));
assert.equal(big.summary.length, 32 * 1024, "a summary is kept to its size");

// ── A run's jobs ─────────────────────────────────────────────────────────────

const t = (name, status = "succeeded") => ({ id: `t-${name}`, name, status });
const rows = jobRows([
  t("lint"),
  t("test.linux-18", "failed"),
  t("test.linux-20"),
  t("test.macos-20", "running"),
  t("build.strategy.matrix"),
  t("build"),
  t("build.a"),
  t("build.b"),
  t("docs.site"),
]);
assert.deepEqual(
  rows.map((r) => [r.job, r.head?.name ?? null, r.cells.map((c) => c.label)]),
  [
    ["lint", null, [""]],
    ["test", null, ["linux-18", "linux-20", "macos-20"]],
    ["build.strategy.matrix", null, [""]],
    ["build", "build", ["a", "b"]],
    ["docs.site", null, [""]],
  ],
  "a job a row, in the order of its first task; a name alone with a dot in it is a job of that name",
);
assert.equal(hasInstances(rows), true);
assert.equal(hasInstances(jobRows([t("lint"), t("test"), t("docs.site")])), false);
assert.equal(jobStatus(rows[1]), "failed", "a job reads as the worst of its instances");
assert.equal(jobStatus(rows[3]), "succeeded");
assert.equal(jobStatus(jobRows([t("only", "running")])[0]), "running");
assert.equal(rows[1].cells[0].id, "t-test.linux-18", "a cell is its task");

const order = jobOrder(rows);
assert.deepEqual(
  order,
  ["t-lint", "t-test.linux-18", "t-test.linux-20", "t-test.macos-20", "t-build.strategy.matrix", "t-build", "t-build.a", "t-build.b", "t-docs.site"],
  "the next job is the next one listed: a job's own task, then its instances",
);
const statuses = (pairs) => new Map(Object.entries(pairs));
assert.equal(firstJob(rows, statuses({ "t-test.macos-20": "running", "t-test.linux-18": "failed" })), "t-test.linux-18");
assert.equal(
  firstJob(rows, statuses({ "t-build": "failed", "t-build.b": "failed" })),
  "t-build.b",
  "of a job with instances, the instance that failed, not the task that waited for it",
);
assert.equal(firstJob(rows, statuses({ "t-test.macos-20": "running" })), "t-test.macos-20");
assert.equal(firstJob(rows, statuses({})), "t-lint");
assert.equal(firstJob([], statuses({})), null);

// ── The full-page log ────────────────────────────────────────────────────────

const sections = logSections(output, log);
assert.deepEqual(
  sections.map((s) => [s.key, s.step?.name ?? null, s.ns]),
  [
    ["s0", null, [1]],
    ["s1", "install", [3, 4]],
    ["s2", "flaky", [7]],
    ["s3", "test", [11, 12]],
  ],
  "by step, a section a segment, its key its place",
);
assert.deepEqual(
  sections.map((s) => openByDefault(s, false)),
  [true, false, true, true],
  "a step that succeeded is closed; one that failed, and lines outside any step, are open",
);
assert.equal(firstFailed(sections, false), 3, "the step that failed the job, not one it went on past");
assert.equal(firstFailed(sections.slice(0, 3), false), 2, "else the first that failed at all");
assert.equal(firstFailed(logSections("a\nb\n", null), false), -1);
assert.deepEqual(locate(sections, 12), { section: 3, line: 1 });
assert.equal(locate(sections, 5), null, "a runner's line is not drawn by step");

const raw = logSections("one\r\ntwo\n\nfour\n", null);
assert.deepEqual(raw, [{ key: "raw", step: null, lines: ["one", "two", "", "four"], ns: [1, 2, 3, 4] }], "raw, every line, numbered from 1");
assert.deepEqual(logSections("", null), []);
assert.deepEqual(locate(raw, 3), { section: 0, line: 2 });

// A find is over what is drawn, marks nothing for a match of nothing, and
// says it stopped where it stops.
assert.equal(findPattern("", { caseSensitive: false, regex: false }), null);
assert.equal(findPattern("(", { caseSensitive: false, regex: true }), "invalid");
const plain = findPattern("a.b", { caseSensitive: false, regex: false });
assert.deepEqual(
  findHits([{ key: "raw", step: null, lines: ["a.b A.B", "axb"], ns: [1, 2] }], plain).hits,
  [
    { section: 0, line: 0, at: 0, len: 3 },
    { section: 0, line: 0, at: 4, len: 3 },
  ],
  "text is matched as written, and case is not",
);
const cased = findPattern("A", { caseSensitive: true, regex: false });
assert.equal(findHits([{ key: "raw", step: null, lines: ["aAa"], ns: [1] }], cased).hits.length, 1);
const empty = findPattern("x*", { caseSensitive: false, regex: true });
assert.deepEqual(
  findHits([{ key: "raw", step: null, lines: ["abxxc"], ns: [1] }], empty).hits,
  [{ section: 0, line: 0, at: 2, len: 2 }],
);
assert.deepEqual(
  findHits(sections, findPattern("fail", { caseSensitive: false, regex: false })).hits.map((h) => [h.section, h.line]),
  [
    [2, 0],
    [3, 1],
  ],
  "in reading order, each hit at its section and line",
);
const capped = findHits([{ key: "raw", step: null, lines: ["aaaa", "aaaa"], ns: [1, 2] }], findPattern("a", { caseSensitive: false, regex: false }), 5);
assert.deepEqual([capped.hits.length, capped.capped], [5, true]);

// A link to lines: `#L12`, `#L12-L20`, either way round.
assert.deepEqual(parseLineHash("#L12"), { from: 12, to: 12 });
assert.deepEqual(parseLineHash("#L20-L12"), { from: 12, to: 20 });
assert.deepEqual(parseLineHash("L3-7"), { from: 3, to: 7 });
for (const bad of ["", "#", "#L", "#L0", "#Lx", "#12", "#L1-L0", "#L1-"]) assert.equal(parseLineHash(bad), null, bad);
assert.equal(lineHash({ from: 4, to: 4 }), "#L4");
assert.equal(lineHash({ from: 4, to: 9 }), "#L4-L9");

// ── Groups, folded ───────────────────────────────────────────────────────────

// A `::group::` line heads the lines up to its `::endgroup::`, or up to the
// next `::group::` (GitHub's do not nest); the end is not drawn.
{
  const texts = ["before", "::group::Build", "a", "b", "::endgroup::", "between", "  ::group::Test", "c", "::group::Next", "d"];
  const marks = groupMarks(texts);
  assert.equal(hasGroups(marks), true);
  assert.equal(hasGroups(groupMarks(["x", "y"])), false);
  assert.deepEqual(marks[1].header, { title: "Build", size: 2, at: 9 });
  assert.deepEqual([marks[2].within, marks[3].within, marks[4].end], [1, 1, true]);
  assert.equal(marks[5].within, undefined, "after its end, a line is in no group");
  assert.deepEqual(marks[6].header, { title: "Test", size: 1, at: 11 }, "an indented header: its title after the command");
  assert.deepEqual(marks[8].header, { title: "Next", size: 1, at: 9 }, "a group ends at the next one");
  // Folded, a group is its header; open, its lines too.
  assert.deepEqual(shownLines(marks, () => false), [0, 1, 5, 6, 8]);
  assert.deepEqual(shownLines(marks, (h) => h === 1), [0, 1, 2, 3, 5, 6, 8]);
  // An `::endgroup::` is drawn as the line before it, in the group it ends.
  assert.equal(drawnAt(marks, 4), 3);
  assert.deepEqual([groupOf(marks, 2), groupOf(marks, 4), groupOf(marks, 1), groupOf(marks, 5)], [1, 1, -1, -1]);
  // Each owner's groups are its own, where several's lines come in turn.
  const merged = groupMarks(["::group::A", "::group::B", "a", "b"], (i) => ["t1", "t2", "t1", "t2"][i]);
  assert.deepEqual([merged[2].within, merged[3].within], [0, 1]);
}

// The full-page log folds a step's groups: a link to a line in one, or a find
// hit in one, opens it, and an `::endgroup::` linked to lands on the line
// before it.
const grouped = [
  "::dagron-ci::step::1::start::deps",
  "::group::Resolving",
  "resolved alpha",
  "resolved beta",
  "::endgroup::",
  "::debug::cache key k",
  "ready",
  "::dagron-ci::step::1::end::0",
].join("\n");
{
  const sections = logSections(grouped, parseCiLog(grouped));
  const groups = sectionGroups(sections);
  assert.equal(sections.length, 1);
  assert.deepEqual(groups[0][0].header, { title: "Resolving", size: 2, at: 9 });
  assert.equal(groupKey(sections[0], 0), "g2", "a group is keyed by its header's line");
  assert.deepEqual(reveal(sections, groups, 4), { section: 0, open: ["s0", "g2"], n: 4 });
  assert.deepEqual(reveal(sections, groups, 5), { section: 0, open: ["s0", "g2"], n: 4 }, "an end is drawn as the line before");
  assert.deepEqual(reveal(sections, groups, 7), { section: 0, open: ["s0"], n: 7 });
  assert.equal(reveal(sections, groups, 1), null, "a runner's line is in no section");
  // A hit in a folded group is in that group, which a hit opens.
  const { hits } = findHits(sections, findPattern("beta", { caseSensitive: false, regex: false }));
  assert.equal(hits.length, 1);
  assert.equal(groupOf(groups[hits[0].section], hits[0].line), 0);
}

// Workflow commands a job prints are drawn apart: a native pipeline's job
// does not read them, and prints them as they are.
assert.equal(commandLevel("::debug::cache key k"), "debug");
assert.equal(commandLevel("  ::warning file=README.md,line=1::style: too short"), "warning");
assert.equal(commandLevel("::error file=a.rs,line=2,title=t::suite failed"), "error");
assert.equal(commandLevel("::notice::25 tests passed"), "notice");
for (const not of ["::group::x", "::endgroup::", "::dagron-ci::error::x", "error: x", "a ::debug::x", "::warningx::y"]) {
  assert.equal(commandLevel(not), null, not);
}

// ── Steps that never ran ─────────────────────────────────────────────────────

// The runner's result lists every step; those it never started are steps of
// the log too, in their place, skipped, as GitHub shows them.
const failing = [
  "::dagron-ci::step::1::start::setup",
  "::group::preparing fixtures",
  "loaded fixture users",
  "::endgroup::",
  "::dagron-ci::step::1::end::0",
  "::dagron-ci::step::2::start::flaky-lint",
  "linting (allowed to fail)",
  "::warning file=README.md,line=1::style: heading is too short",
  "::dagron-ci::step::2::end::7",
  "::dagron-ci::step::2::continued",
  "::dagron-ci::step::3::start::unit",
  ...Array.from({ length: 33 }, (_, i) => `test suite_a::case_${i + 1} ... ok`),
  "test suite_b::parses_dates ... FAILED",
  "::error file=README.md,line=1::suite_b::parses_dates failed",
  "::dagron-ci::step::3::end::1",
  '::dagron-ci::result::{"exit_code":1,"protocol":1,"steps":[{"n":1,"name":"setup","outcome":"success"},{"n":2,"name":"flaky-lint","outcome":"failure"},{"n":3,"name":"unit","outcome":"failure"},{"conclusion":"skipped","n":4,"name":"integration","outcome":"skipped"},{"conclusion":"skipped","n":5,"name":"report","outcome":"skipped"}]}',
].join("\n");
{
  const parsed = parseCiLog(failing);
  const names = parsed.segments.map((s) => (s.kind === "step" ? `${s.step.n}.${s.step.name}${s.step.skipped ? "-" : ""}` : "lines"));
  assert.deepEqual(names, ["1.setup", "2.flaky-lint", "3.unit", "4.integration-", "5.report-"]);
  const integration = parsed.segments[3].step;
  assert.deepEqual(stepReads(integration, false), { label: "skipped", tone: "skipped" });
  assert.deepEqual([integration.lines, integration.code], [[], null]);
  assert.equal(integration.at, failing.split("\n").length, "raw, a skipped step is at the result");
  const sections = logSections(failing, parsed);
  assert.equal(openByDefault(sections[3], false), false, "a skipped step holds nothing to open");
  assert.equal(firstFailed(sections, false), 2, "the failure is the step that stopped the job, not one skipped after");

  // A link to a line: the outline marks the step it is in, however much of
  // the one before is above it in the view.
  const n = 44;
  assert.equal(failing.split("\n")[n - 1], "test suite_a::case_33 ... ok");
  assert.equal(targetSection(sections, { kind: "line", n, block: "center" }), 2);
  assert.equal(sections[2].step.name, "unit");
  assert.equal(targetSection(sections, { kind: "section", index: 4 }), 4);
  assert.equal(targetSection(sections, { kind: "section", index: 9 }), null);
  assert.equal(targetSection(sections, { kind: "edge", end: true }), null, "at an end, the view's top says");

  // A step the log has is the log's word on it, whatever the result says;
  // one skipped before the first that ran goes before it.
  const before = parseCiLog(
    [
      "::dagron-ci::step::2::start::b",
      "::dagron-ci::step::2::end::0",
      '::dagron-ci::result::{"steps":[{"n":1,"name":"a","outcome":"skipped"},{"n":2,"name":"b","outcome":"skipped"}]}',
    ].join("\n"),
  );
  assert.deepEqual(
    before.segments.map((s) => [s.step.n, s.step.skipped]),
    [
      [1, true],
      [2, false],
    ],
  );
}

// ── A matrix's instances ─────────────────────────────────────────────────────

// By index, whatever order the tasks came in; labelled by their items' values
// where the run's spec has them.
{
  const tasks = ["test.1", "test.2", "test.10", "test.0", "lint"].map((name) => ({ id: name, name, status: "succeeded" }));
  const rows = jobRows(tasks);
  assert.deepEqual(
    rows[0].cells.map((c) => c.label),
    ["0", "1", "2", "10"],
  );
  // Labels that are not indices keep their order.
  assert.deepEqual(
    jobRows(["b.z", "b.a"].map((name) => ({ id: name, name, status: "succeeded" })))[0].cells.map((c) => c.label),
    ["z", "a"],
  );

  const spec = {
    tasks: [
      {
        name: "test",
        with_items: [
          { target: "linux-amd64", level: 1 },
          { target: "linux-arm64", level: 2 },
          { target: "wasm32", level: 3 },
        ],
      },
      { name: "keyed", instance_key: "{{ item }}", with_items: ["a", "b"] },
      { name: "lint" },
    ],
  };
  const items = fanOutItems(spec);
  assert.deepEqual([...items.keys()], ["test"], "an instance_key names its instances already");
  assert.equal(fanOutItems(null).size, 0);
  assert.equal(itemLabel({ target: "wasm32", level: 3 }), "wasm32, 3");
  assert.equal(itemLabel(["x", 2]), "x, 2");
  assert.equal(itemLabel("solo"), "solo");
  const labelled = withValues(rows, items);
  assert.deepEqual(
    labelled[0].cells.map((c) => c.values),
    ["linux-amd64, 1", "linux-arm64, 2", "wasm32, 3", undefined],
  );
  assert.deepEqual(labelled[0].cells[2].item, { target: "wasm32", level: 3 });
  assert.equal(labelled[1], rows[1], "a job with no items is as it was");

  // A fan-out of one item: its one instance is labelled as the job's, by
  // the spec, where a task of that name alone would read as a job.
  const one = withValues(
    jobRows([{ id: "b0", name: "build.0", status: "succeeded" }, { id: "x", name: "lint.0", status: "succeeded" }]),
    fanOutItems({ tasks: [{ name: "build", with_items: [{ os: "linux" }] }, { name: "lint.0" }] }),
  );
  assert.deepEqual(
    one.map((r) => [r.job, r.cells.map((c) => [c.label, c.values])]),
    [
      ["build", [["0", "linux"]]],
      ["lint.0", [["", undefined]]],
    ],
    "a task the spec declares by its whole name stays itself",
  );
}

// Hits in what is not drawn take no place under the cap.
{
  const sections = [{ key: "s0", step: null, lines: ["::endgroup::", "::endgroup::", "endgroup here"], ns: [1, 2, 3] }];
  const re = findPattern("endgroup", { caseSensitive: false, regex: false });
  const kept = findHits(sections, re, 1, (h) => h.line === 2);
  assert.deepEqual([kept.hits.map((h) => h.line), kept.capped], [[2], false]);
  assert.deepEqual(findHits(sections, re, 1).capped, true, "with no keep, every match counts");
}

// An earlier attempt reads as what it was, where the drawer and the full page
// list them, and its log opens at the failure only where it failed.
assert.deepEqual(attemptReads({ reason: "iteration" }), { label: "loop pass", color: "var(--blue)" }, "a loop pass is not a failure");
assert.deepEqual(attemptReads({ reason: "failed" }), { label: "failed", color: "var(--red)" });
assert.deepEqual(attemptReads({ reason: "retry", status: "failed" }), { label: "failed, then retried", color: "var(--red)" });
assert.deepEqual(attemptReads({ reason: "clear", status: "succeeded" }), { label: "succeeded, then cleared", color: "var(--green)" });
assert.deepEqual(attemptReads({ reason: "rerun", status: "cancelled" }), { label: "cancelled, then rerun", color: "var(--muted)" });
assert.deepEqual(attemptReads({ reason: "rerun" }), { label: "ended, then rerun", color: "var(--muted)" });
assert.deepEqual(
  [
    attemptFailed({ reason: "failed" }),
    attemptFailed({ reason: "retry", status: "failed" }),
    attemptFailed({ reason: "iteration" }),
    attemptFailed({ reason: "clear", status: "succeeded" }),
  ],
  [true, true, false, false],
);

console.log(
  "ok — a job's log is read by step, its report held to bounds, a run's jobs told from its tasks' names, the full-page log found, linked into, folded by group, its skipped steps shown, its matrix in order and its earlier attempts told apart",
);
