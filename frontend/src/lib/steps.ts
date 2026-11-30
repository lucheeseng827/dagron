// Step tasks (`step: csv-clean`, configured by `with:`): the Clean CSV block's
// starter, and the pure helpers behind its panel. No React here, so
// `scripts/check-steps.mjs` can hold them to what dagron reads.
//
// dagron checks a step task's `with:` by the step's own rules when the
// workflow is saved; the panel asks the same check early through
// `POST /api/steps/check`. The step reference the panel shows is drawn from the
// recipe's JSON Schema, served by `GET /api/steps`: a step the language gains
// shows up here without a console change.

import yaml from "js-yaml";

/// The step the Clean CSV block runs (`dagron-step-csv`).
export const CLEAN_CSV_STEP = "csv-clean";

/// A recipe that runs on any CSV (it names no column), with the rest of the
/// language a comment away. `--check` passes it against every sample in
/// `examples/etl/declarative` (the engine-side test reads the same block
/// through `scripts/fixtures/clean-csv-block.yaml`).
export const CLEAN_CSV_RECIPE = `version: 1
steps:
  - transform: { "*": trim }
# Add steps in order, one key each, e.g.:
#   - rename:  { Email: email }
#   - filter:  { id: not_null, email: "*@*.*" }
#   - cast:    { id: int, amount: decimal(2), signup_date: date }
#   - dedupe:  [id]
`;

/// What the Clean CSV block writes into `with:`. Paths, or object-store URLs
/// (`s3://`, `gs://`, `az://`); `{{ name }}` takes a workflow parameter.
export function cleanCsvWith(): Record<string, unknown> {
  return { input: "/data/input.csv", output: "/data/out/clean.csv", recipe: CLEAN_CSV_RECIPE };
}

/// A step as `GET /api/steps` describes it.
export interface StepInfo {
  name: string;
  versions: number[];
  with: string[];
  description: string;
  /// The JSON Schema of `with.recipe`; `null` for a step that takes no recipe
  /// (`sql-export`, `http-extract`).
  recipe_schema: Record<string, unknown> | null;
}

/// `POST /api/steps/check`'s verdict.
export interface StepCheck {
  ok: boolean;
  error?: string;
}

/// One entry of the panel's step reference.
export interface RecipeStepDoc {
  name: string;
  description: string;
  /// The schema's first example, as one line of flow YAML.
  example: string;
}

/// The recipe as the panel's text box shows it: text as written, structure
/// (written in the YAML view) as YAML.
export function recipeText(recipe: unknown): string {
  if (recipe === undefined || recipe === null) return "";
  if (typeof recipe === "string") return recipe;
  return yaml.dump(recipe, { lineWidth: -1 });
}

/// One value as flow YAML on one line: `{ Email: email }`, `[id]`.
export function flow(value: unknown): string {
  return yaml.dump(value, { flowLevel: 0, lineWidth: -1 }).trim();
}

/// The steps a recipe schema declares, each with its description and first
/// example, in the schema's order.
export function stepReference(schema: Record<string, unknown> | null | undefined): RecipeStepDoc[] {
  const defs = (schema?.["$defs"] ?? {}) as Record<string, Record<string, unknown>>;
  const props = (defs.step?.properties ?? {}) as Record<string, unknown>;
  return Object.keys(props).map((name) => {
    const def = defs[name] ?? {};
    const examples = Array.isArray(def.examples) ? def.examples : [];
    return {
      name,
      description: typeof def.description === "string" ? def.description : "",
      example: examples.length ? flow(examples[0]) : "",
    };
  });
}

/// Append a step to a recipe written as text, as the last step: on the line
/// after the list's last item, at the list's indent, so comments and keys
/// after the list stay where they are. A recipe whose steps are not a block
/// list (`steps: [...]`, or nothing yet) is read and written back instead.
export function appendStep(text: string, step: RecipeStepDoc): string {
  const line = `- ${step.name}: ${step.example || "{}"}`;
  if (text.trim() === "") return `${line}\n`;
  const lines = text.replace(/\s+$/, "").split("\n");
  const indentOf = (l: string) => l.length - l.trimStart().length;
  const isItem = (l: string) => /^\s*- /.test(l);
  // The steps are the list items nearest the margin; an item further in
  // belongs to a step (`dedupe:` written as a block list).
  const items = lines.map((l, i) => ({ l, i })).filter(({ l }) => isItem(l));
  if (items.length) {
    const indent = Math.min(...items.map(({ l }) => indentOf(l)));
    const last = items.filter(({ l }) => indentOf(l) === indent).at(-1)!.i;
    let at = last + 1;
    while (at < lines.length) {
      const l = lines[at];
      if (l.trim() === "" || l.trimStart().startsWith("#") || indentOf(l) <= indent) break;
      at++;
    }
    lines.splice(at, 0, `${" ".repeat(indent)}${line}`);
    return `${lines.join("\n")}\n`;
  }
  const added = yaml.load(line);
  let doc: unknown;
  try {
    doc = yaml.load(text);
  } catch {
    return `${text.replace(/\s+$/, "")}\n${line}\n`;
  }
  if (Array.isArray(doc)) return yaml.dump([...doc, ...(added as unknown[])], { lineWidth: -1 });
  if (doc && typeof doc === "object" && Array.isArray((doc as Record<string, unknown>).steps)) {
    const d = doc as Record<string, unknown>;
    return yaml.dump({ ...d, steps: [...(d.steps as unknown[]), ...(added as unknown[])] }, { lineWidth: -1 });
  }
  return `${text.replace(/\s+$/, "")}\n${line}\n`;
}

/// A step task's whole `with:` as YAML, for the panel of a step that has no
/// form of its own (`sql-export`, `http-extract`): edited as text, checked by
/// dagron as it is saved.
export function withText(w: Record<string, unknown> | undefined): string {
  if (!w || Object.keys(w).length === 0) return "";
  return yaml.dump(w, { lineWidth: -1 });
}

/// The `with:` a YAML text says, or why it says none: a mapping, as dagron
/// takes it.
export function parseWith(text: string): { with: Record<string, unknown> } | { error: string } {
  let doc: unknown;
  try {
    doc = yaml.load(text);
  } catch (e) {
    return { error: `not YAML: ${(e as Error).message.split("\n")[0]}` };
  }
  if (doc === undefined || doc === null) return { with: {} };
  if (typeof doc !== "object" || Array.isArray(doc)) return { error: "with: is a mapping (key: value, one per line)" };
  // An alias inside its own anchor (`params: &p { again: *p }`) is a mapping
  // that holds itself, which no JSON (and no `with:`) can be.
  try {
    JSON.stringify(doc);
  } catch {
    return { error: "with: refers to itself (a YAML alias inside its own anchor)" };
  }
  return { with: doc as Record<string, unknown> };
}
