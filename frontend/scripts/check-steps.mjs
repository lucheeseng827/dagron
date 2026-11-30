#!/usr/bin/env node
// Hold the Clean CSV block to the spec it claims to write.
//
//     npm run check:steps            # check
//     npm run check:steps -- --write # rewrite the fixtures after a deliberate change
//
// The block is built through the real modules (palette → spec model → YAML),
// and what it writes is pinned in `scripts/fixtures/`, which the engine side
// reads too, so this file proves the console writes it and those tests prove
// dagron and the step take it:
//
//   - `crates/dagron-core/src/steps.rs` (`the_console_s_clean_csv_block_expands`)
//     expands `clean-csv-block.yaml` as a run would;
//   - `crates/dagron-step-csv/tests/examples.rs` runs `dagron-step-csv --check`
//     with its recipe against every sample, and parses `clean-csv-appended.yaml`
//     (the starter with one of each step the panel offers appended).
//
// Also checked here: the block round-trips through the visual editor without
// locking it or writing a `command:` beside `step:`, and the panel's step
// reference covers every step the recipe schema declares.
//
// No test framework, matching `check-loops.mjs`.

import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { register } from "node:module";

register("./alias-hook.mjs", import.meta.url);

const yaml = (await import("js-yaml")).default;
const { applySnippet, snippetById } = await import("@/lib/palette");
const { modelToYaml, parseModel } = await import("@/lib/spec-model");
const { visualSupport } = await import("@/lib/spec-support");
const { CLEAN_CSV_RECIPE, CLEAN_CSV_STEP, appendStep, parseWith, recipeText, stepReference, withText } = await import(
  "@/lib/steps"
);

const write = process.argv.includes("--write");
const fixture = (name) => new URL(`./fixtures/${name}`, import.meta.url);
let checks = 0;

function pinned(name, text) {
  if (write) {
    writeFileSync(fixture(name), text);
    console.log(`  wrote scripts/fixtures/${name}`);
    return;
  }
  let have;
  try {
    have = readFileSync(fixture(name), "utf8");
  } catch {
    assert.fail(`scripts/fixtures/${name} is missing: run with --write`);
  }
  assert.equal(text, have, `scripts/fixtures/${name} is not what the console writes: run with --write, and check the engine-side tests`);
  checks++;
}

// ── The block, as the palette writes it into an empty editor ────────────────
const snippet = snippetById("clean-csv");
assert.ok(snippet && snippet.kind === "task", "the palette has a clean-csv task block");
assert.equal(snippet.category, "Data engineering");
const { spec, error } = applySnippet("", snippet);
assert.equal(error, undefined);
pinned("clean-csv-block.yaml", spec);

const doc = yaml.load(spec);
const task = doc.tasks[0];
assert.equal(task.step, CLEAN_CSV_STEP);
assert.equal(task.command, undefined, "a step task writes no command: the step supplies it");
assert.deepEqual(Object.keys(task.with).sort(), ["input", "output", "recipe"]);
assert.equal(task.with.recipe, CLEAN_CSV_RECIPE);
checks += 4;

// ── Round-trip and the visual editor ────────────────────────────────────────
const parsed = parseModel(spec);
assert.ok(parsed.model, parsed.error);
assert.equal(modelToYaml(parsed.model), spec, "the block reads back as itself");
assert.equal(parsed.model.tasks[0].step, CLEAN_CSV_STEP);
const support = visualSupport(spec);
assert.ok(support.ok, `the visual editor locks on its own block: ${support.reasons.join("; ")}`);
// A step task chained after another keeps both, and still writes no command.
const two = applySnippet(spec, snippet);
assert.equal(yaml.load(two.spec).tasks[1].depends_on[0], "clean-csv");
assert.equal(yaml.load(two.spec).tasks[1].command, undefined);
checks += 6;

// A recipe written as structure (the YAML view) shows as YAML in the panel.
assert.equal(recipeText([{ dedupe: ["id"] }]), "- dedupe:\n    - id\n");
assert.equal(recipeText("- dedupe: [id]\n"), "- dedupe: [id]\n");
checks += 2;

// ── The step reference, drawn from the recipe schema ────────────────────────
const schema = JSON.parse(
  readFileSync(new URL("../../crates/dagron-recipe/schema/recipe.v1.json", import.meta.url), "utf8"),
);
const reference = stepReference(schema);
assert.deepEqual(
  reference.map((r) => r.name),
  ["rename", "select", "drop", "transform", "replace", "filter", "cast", "derive", "split", "dedupe"],
);
for (const r of reference) {
  assert.ok(r.description && r.example, `${r.name} has a description and an example`);
}
checks += 1 + reference.length;

// Appending each step to the starter keeps it one list, each step last, at the
// list's indent; the Rust side parses the result with the real parser.
let appended = CLEAN_CSV_RECIPE;
for (const r of reference) {
  appended = appendStep(appended, r);
  const steps = yaml.load(appended).steps;
  assert.deepEqual(Object.keys(steps.at(-1)), [r.name], `${r.name} is appended as the last step`);
  checks++;
}
assert.equal(yaml.load(appended).steps.length, 1 + reference.length);
pinned("clean-csv-appended.yaml", appended);
// The starter's comment block stays at the end, below the steps.
assert.match(appended, /- transform: \{ "\*": trim \}\n  - rename: /);
assert.ok(appended.trimEnd().endsWith("#   - dedupe:  [id]"), appended);
// A bare list stays a bare list, and an empty recipe becomes one.
assert.deepEqual(yaml.load(appendStep("- dedupe: [id]\n", reference[0])).length, 2);
assert.equal(appendStep("", reference.at(-1)), "- dedupe: [id]\n");
// A step written as a block list is not where the next step goes.
const nested = appendStep("steps:\n  - dedupe:\n      - id\n", reference[0]);
assert.deepEqual(yaml.load(nested).steps.map((s) => Object.keys(s)[0]), ["dedupe", "rename"]);
assert.deepEqual(yaml.load(nested).steps[0].dedupe, ["id"]);
// A key after the list keeps the list whole.
const keyed = appendStep("steps:\n  - dedupe: [id]\non_invalid: fail\n", reference[0]);
assert.equal(yaml.load(keyed).on_invalid, "fail");
assert.equal(yaml.load(keyed).steps.length, 2);
// Flow style is read and written back.
const flowed = appendStep("version: 1\nsteps: [{ dedupe: [id] }]\n", reference[0]);
assert.deepEqual(yaml.load(flowed).steps.map((s) => Object.keys(s)[0]), ["dedupe", "rename"]);
assert.equal(yaml.load(flowed).version, 1);
checks += 12;

// A step with no form of its own (`sql-export`, `http-extract`): its `with:`
// edited as YAML text, read back as the mapping it says, structure kept.
const extract = {
  url: "{{ reviews_api }}",
  params: { day: "{{ ds }}" },
  auth: { bearer: "REVIEWS_API_TOKEN" },
  paginate: { cursor: { from: "next_cursor", param: "cursor" } },
  max_pages: 500,
  output: "{{ lake }}/raw/reviews.ndjson",
};
assert.deepEqual(parseWith(withText(extract)), { with: extract });
assert.equal(withText({}), "");
assert.equal(withText(undefined), "");
assert.deepEqual(parseWith(""), { with: {} });
assert.match(parseWith("- url").error, /a mapping/);
assert.match(parseWith("url: [").error, /not YAML/);
// An alias inside its own anchor holds itself: refused here, not left to
// break the panel when it is written out.
assert.match(parseWith("params: &p { again: *p }").error, /refers to itself/);
assert.deepEqual(parseWith("a: &x { k: 1 }\nb: *x").with, { a: { k: 1 }, b: { k: 1 } }, "an alias that does not");
// No recipe schema: no step reference.
assert.deepEqual(stepReference(null), []);
checks += 9;

console.log(`check:steps: ${checks} checks passed`);
