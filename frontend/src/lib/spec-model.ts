// Structured, editable workflow model + lossless YAML round-trip.
//
// The visual editor mutates a `WorkflowModel`; the YAML tab edits text. This
// module is the bridge: parseModel (YAML -> model) and modelToYaml (model ->
// YAML), plus pure update helpers and a cycle check so the graph editor can keep
// the DAG acyclic. The shape mirrors the engine's dag::TaskSpec.

import yaml from "js-yaml";

export interface Task {
  name: string;
  command: string[];
  depends_on: string[];
  max_attempts?: number;
  retry_delay_secs?: number;
  timeout_secs?: number;
  /// Container image to run the command in (engine `docker_image`); unset means
  /// the host executor.
  docker_image?: string;
  /// When this task fires relative to its deps' outcomes (engine `trigger_rule`).
  /// One of TRIGGER_RULES; unset means the default `all_success`.
  trigger_rule?: string;
  /// Chain another *saved* workflow as this step. A task is either a leaf
  /// (`command`) or a call (`workflow_ref`) — the server inlines the referenced
  /// workflow at run time. Mutually exclusive with `command`.
  workflow_ref?: string;
  /// Call a `templates:` sub-DAG declared in the same spec (engine `template`) —
  /// the DAG-of-DAGs pattern. Like `workflow_ref` this is a *call*, not a leaf:
  /// mutually exclusive with `command`, and expanded into the template's tasks
  /// (named `<task>.<inner>`) when the run is created.
  template?: string;
  /// Arguments for the called template, filling its declared `parameters`.
  /// Only meaningful with `template`.
  arguments?: Record<string, string>;
  /// Run a step dagron knows (engine `step`, e.g. `csv-clean`): a leaf whose
  /// command and image the step supplies. Mutually exclusive with `command`.
  step?: string;
  /// The step's configuration (engine `with`), checked by dagron on save by
  /// the step's own rules. Only meaningful with `step`.
  with?: Record<string, unknown>;
  /// Fan-out over a literal list (engine `with_items`): the expander turns this
  /// task into one row per item at run-creation time, named `<task>.<index>`.
  /// Mutually exclusive with `with_param`. See `loop-model.ts` for the loop
  /// vocabulary the editor presents over this.
  with_items?: unknown[];
  /// Fan-out over a parameter holding a JSON array (engine `with_param`), e.g.
  /// `"{{ shards }}"`. Mutually exclusive with `with_items`.
  with_param?: string;
  /// Fan-out over an upstream task's **output** (engine `with_output_of`),
  /// named by that task. Unlike the two above this is resolved at run time, by
  /// a sweep that reads the producer's stdout and inserts the instance rows —
  /// so the count is not knowable when the run is created. The named task must
  /// also be in `depends_on`.
  with_output_of?: string;
  /// Per-instance name template for a fan-out (engine `instance_key`), e.g.
  /// `"{{ item.region }}"` → `sync.us-east-1`. Only meaningful alongside
  /// `with_items` / `with_param`.
  instance_key?: string;
  /// Loop-in-place operator (engine `repeat`): re-run this task after each
  /// success until `until` holds. Unlike fan-out this is *sequential* and
  /// resolved by the engine at run time, not by the expander.
  repeat?: RepeatSpec;
  /// What a sensor waits for (engine `wait:`, with `type: wait`): exactly one
  /// of a duration, a time, a URL that answers, or a dataset that lands. A
  /// sensor runs no command.
  wait?: WaitSpec;
  /// Reuse a recorded output for the same key instead of running (engine
  /// `cache:`). The node says so, since a cache hit skips the command.
  cache?: CacheSpec;
  /// Variables given from earlier tasks (engine `env_from:`): each names a
  /// task this one depends on and what of it is read.
  env_from?: EnvFrom[];
  /// A hook (engine `hook:`): `on_failure` or `on_exit`. It runs after every
  /// other task, wired by the engine rather than by `depends_on`.
  hook?: string;
  /// Spec keys this editor doesn't model (e.g. `env`, `input`, `type: approval`
  /// knobs) preserved verbatim so the visual round-trip is lossless — switching
  /// to the visual tab never silently drops a field. Fields the *visual model*
  /// cannot honestly represent (sensors, gangs, …) don't rely on this: they
  /// lock the visual tab outright, see `spec-support.ts`.
  _extra?: Record<string, unknown>;
}

/// `repeat:` — the engine's loop-in-place operator. `until` is evaluated after
/// each success with `{{ output }}` (the task's stdout) and `{{ attempt }}` (the
/// 1-based iteration) bound; running out of `max_iterations` **fails** the task.
export interface RepeatSpec {
  until: string;
  max_iterations: number;
  delay_secs?: number;
}

/// `wait:` — exactly one of these is set. `for` is a duration (`30s`, `5m`),
/// `until` a time, `url` an endpoint that must answer 2xx, `dataset` a dataset
/// that must be produced.
export interface WaitSpec {
  for?: string;
  until?: string;
  url?: string;
  dataset?: string;
}
export const WAIT_KINDS = ["for", "until", "url", "dataset"] as const;
export type WaitKind = (typeof WAIT_KINDS)[number];

/// `cache:` — the key a result is recorded under, and how long it stays good.
export interface CacheSpec {
  key: string;
  max_age_secs?: number;
}

/// One `env_from:` entry: the variable `name` is given what is `read` of the
/// earlier `task` (its `status`, or the `last_line` it printed).
export interface EnvFrom {
  name: string;
  task: string;
  read: string;
}
/// A `cache.max_age_secs` the model keeps as written: a whole number of seconds,
/// zero or more (the engine's is unsigned). Shared with spec-support, which
/// locks the tab on any other value rather than let the round-trip change it.
export const isCacheAge = (v: unknown): v is number => typeof v === "number" && Number.isInteger(v) && v >= 0;

export const ENV_FROM_READS = ["last_line", "status"] as const;
export const HOOK_KINDS = ["on_failure", "on_exit"] as const;

/// A `templates:` entry — a reusable sub-DAG a task calls with `template:`.
/// Its tasks live in their own namespace (`depends_on` inside a template refers
/// to the template's own tasks), so they are modeled but edited separately from
/// the main graph.
export interface Template {
  name: string;
  /// Default parameter values, overridable per call via the task's `arguments`.
  parameters?: Record<string, string>;
  tasks: Task[];
  _extra?: Record<string, unknown>;
}

/// Engine trigger-rule vocabulary (see dagron-core `trigger_rule_ready`), in the
/// order shown by pickers. The first entry is the engine default.
export const TRIGGER_RULES = [
  "all_success",
  "all_done",
  "one_failed",
  "all_failed",
  "none_failed",
] as const;

export interface WorkflowModel {
  name: string;
  tasks: Task[];
  /// Reusable sub-DAGs (`templates:`) callable from a task's `template:`.
  templates: Template[];
  /// Top-level spec keys this editor doesn't model (e.g. `parameters`, `tags`),
  /// preserved verbatim across the visual round-trip.
  _extra?: Record<string, unknown>;
}

/// Task keys the editor models directly; everything else rides in `Task._extra`.
export const KNOWN_TASK_KEYS = new Set([
  "name",
  "command",
  "depends_on",
  "max_attempts",
  "retry_delay_secs",
  "timeout_secs",
  "docker_image",
  "trigger_rule",
  "workflow_ref",
  "template",
  "arguments",
  "step",
  "with",
  "with_items",
  "with_param",
  "with_output_of",
  "instance_key",
  "repeat",
  "wait",
  "cache",
  "env_from",
  "hook",
]);

/// Top-level keys the editor models directly.
export const KNOWN_SPEC_KEYS = new Set(["name", "tasks", "templates"]);

const num = (v: unknown): number | undefined =>
  typeof v === "number" && Number.isFinite(v) ? v : undefined;

/// Collect the keys of `src` not in `known` into a plain object (or undefined if
/// none) — the bag of fields preserved verbatim through the round-trip.
function extraKeys(src: Record<string, unknown>, known: (k: string) => boolean): Record<string, unknown> | undefined {
  const out: Record<string, unknown> = {};
  for (const k of Object.keys(src)) if (!known(k)) out[k] = src[k];
  return Object.keys(out).length ? out : undefined;
}

/// A string→string map (a `parameters:` / `arguments:` block), or undefined when
/// the value isn't one. Non-string scalars are stringified — YAML `count: 3`
/// parses as a number but the engine's parameter maps are string-valued.
function strMap(v: unknown): Record<string, string> | undefined {
  if (!v || typeof v !== "object" || Array.isArray(v)) return undefined;
  const out: Record<string, string> = {};
  for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
    if (val != null && typeof val !== "object") out[k] = String(val);
  }
  return out;
}

/// Parse a `repeat:` block, or undefined when the value isn't one the editor
/// models. A value that reaches here in the wrong shape is not silently
/// normalized: `spec-support.ts` value-checks the same key and locks the visual
/// tab, so the round-trip never gets the chance to drop it.
function parseRepeat(v: unknown): RepeatSpec | undefined {
  if (!v || typeof v !== "object" || Array.isArray(v)) return undefined;
  const r = v as Record<string, unknown>;
  if (typeof r.until !== "string") return undefined;
  const max = num(r.max_iterations);
  if (max == null) return undefined;
  const delay = num(r.delay_secs);
  return { until: r.until, max_iterations: max, ...(delay ? { delay_secs: delay } : {}) };
}

/// Parse a `wait:` block, or undefined when it isn't exactly one string kind
/// (spec-support locks the tab on the same check, so nothing is dropped).
function parseWait(v: unknown): WaitSpec | undefined {
  if (!v || typeof v !== "object" || Array.isArray(v)) return undefined;
  const r = v as Record<string, unknown>;
  const set = WAIT_KINDS.filter((k) => typeof r[k] === "string");
  if (set.length !== 1 || Object.keys(r).length !== 1) return undefined;
  return { [set[0]]: r[set[0]] as string };
}

function parseCache(v: unknown): CacheSpec | undefined {
  if (!v || typeof v !== "object" || Array.isArray(v)) return undefined;
  const r = v as Record<string, unknown>;
  if (typeof r.key !== "string") return undefined;
  return { key: r.key, ...(isCacheAge(r.max_age_secs) ? { max_age_secs: r.max_age_secs } : {}) };
}

function parseEnvFrom(v: unknown): EnvFrom[] | undefined {
  if (!Array.isArray(v)) return undefined;
  const out: EnvFrom[] = [];
  for (const e of v) {
    const r = e as Record<string, unknown>;
    if (!r || typeof r.name !== "string" || typeof r.task !== "string" || typeof r.read !== "string") return undefined;
    out.push({ name: r.name, task: r.task, read: r.read });
  }
  return out;
}

/// Parse one task entry. Returns an error string instead of a task when the
/// entry is unusable as a graph node.
function parseTask(rawUnknown: unknown): { task?: Task; error?: string } {
  const raw = rawUnknown as Record<string, unknown>;
  if (!raw || typeof raw.name !== "string") {
    return { error: "every task needs a string `name`" };
  }
  const command = Array.isArray(raw.command) ? raw.command.map((c) => String(c)) : [];
  const depends_on = Array.isArray(raw.depends_on)
    ? raw.depends_on.filter((d): d is string => typeof d === "string")
    : [];
  return {
    task: {
      name: raw.name,
      command,
      depends_on,
      max_attempts: num(raw.max_attempts),
      retry_delay_secs: num(raw.retry_delay_secs),
      timeout_secs: num(raw.timeout_secs),
      docker_image: typeof raw.docker_image === "string" ? raw.docker_image : undefined,
      trigger_rule: typeof raw.trigger_rule === "string" ? raw.trigger_rule : undefined,
      workflow_ref: typeof raw.workflow_ref === "string" ? raw.workflow_ref : undefined,
      template: typeof raw.template === "string" ? raw.template : undefined,
      arguments: strMap(raw.arguments),
      step: typeof raw.step === "string" ? raw.step : undefined,
      with:
        raw.with && typeof raw.with === "object" && !Array.isArray(raw.with)
          ? (raw.with as Record<string, unknown>)
          : undefined,
      with_items: Array.isArray(raw.with_items) ? (raw.with_items as unknown[]) : undefined,
      with_param: typeof raw.with_param === "string" ? raw.with_param : undefined,
      with_output_of: typeof raw.with_output_of === "string" ? raw.with_output_of : undefined,
      instance_key: typeof raw.instance_key === "string" ? raw.instance_key : undefined,
      repeat: parseRepeat(raw.repeat),
      wait: parseWait(raw.wait),
      cache: parseCache(raw.cache),
      env_from: parseEnvFrom(raw.env_from),
      hook: typeof raw.hook === "string" ? raw.hook : undefined,
      _extra: extraKeys(raw, (k) => KNOWN_TASK_KEYS.has(k)),
    },
  };
}

/// Parse a task list, rejecting duplicate names (they are the graph node ids).
function parseTasks(rawTasks: unknown[]): { tasks?: Task[]; error?: string } {
  const tasks: Task[] = [];
  const seen = new Set<string>();
  for (const rawUnknown of rawTasks) {
    const { task, error } = parseTask(rawUnknown);
    if (!task) return { error };
    if (seen.has(task.name)) return { error: `duplicate task name: ${task.name}` };
    seen.add(task.name);
    tasks.push(task);
  }
  return { tasks };
}

/// Parse a YAML spec into the editable model, or return an error string.
export function parseModel(specYaml: string): { model?: WorkflowModel; error?: string } {
  let doc: Record<string, unknown>;
  try {
    doc = (yaml.load(specYaml) ?? {}) as Record<string, unknown>;
  } catch (e) {
    return { error: e instanceof Error ? e.message : "invalid YAML" };
  }
  if (!doc || typeof doc !== "object" || !Array.isArray(doc.tasks)) {
    return { error: "spec must have a `tasks:` list" };
  }
  const { tasks, error } = parseTasks(doc.tasks as unknown[]);
  if (!tasks) return { error };

  const templates: Template[] = [];
  if (doc.templates !== undefined) {
    if (!Array.isArray(doc.templates)) {
      return { error: "`templates:` must be a list" };
    }
    const seen = new Set<string>();
    for (const rawUnknown of doc.templates as unknown[]) {
      const raw = rawUnknown as Record<string, unknown>;
      if (!raw || typeof raw.name !== "string") {
        return { error: "every template needs a string `name`" };
      }
      if (seen.has(raw.name)) return { error: `duplicate template name: ${raw.name}` };
      seen.add(raw.name);
      if (!Array.isArray(raw.tasks)) {
        return { error: `template '${raw.name}' needs a \`tasks:\` list` };
      }
      const inner = parseTasks(raw.tasks as unknown[]);
      if (!inner.tasks) return { error: `template '${raw.name}': ${inner.error}` };
      templates.push({
        name: raw.name,
        parameters: strMap(raw.parameters),
        tasks: inner.tasks,
        _extra: extraKeys(raw, (k) => k === "name" || k === "parameters" || k === "tasks"),
      });
    }
  }

  return {
    model: {
      name: typeof doc.name === "string" ? doc.name : "",
      tasks,
      templates,
      _extra: extraKeys(doc, (k) => KNOWN_SPEC_KEYS.has(k)),
    },
  };
}

/// Serialize the model back to YAML, omitting empty/default optionals so the
/// output stays clean and diff-friendly. Unmodeled keys in `_extra` are merged
/// back so nothing the editor doesn't understand is lost.
export function modelToYaml(model: WorkflowModel): string {
  const obj: Record<string, unknown> = {};
  if (model.name) obj.name = model.name;
  for (const [k, v] of Object.entries(model._extra ?? {})) {
    if (!KNOWN_SPEC_KEYS.has(k)) obj[k] = v;
  }
  // Templates precede the tasks that call them, as in the engine's examples.
  if (model.templates.length) {
    obj.templates = model.templates.map((tpl) => {
      const o: Record<string, unknown> = { name: tpl.name };
      if (tpl.parameters && Object.keys(tpl.parameters).length) o.parameters = tpl.parameters;
      for (const [k, v] of Object.entries(tpl._extra ?? {})) o[k] = v;
      o.tasks = tpl.tasks.map(taskToYaml);
      return o;
    });
  }
  obj.tasks = model.tasks.map(taskToYaml);
  return yaml.dump(obj, { lineWidth: 100, noRefs: true });
}

/// Serialize one task. Preserves authored values losslessly: a call field
/// (`workflow_ref` / `template`) is emitted whenever present (even ""), and
/// `command` unless an empty array is superseded by a call or by an approval
/// gate (a command-less leaf by definition — `command: []` would be a semantic
/// no-op the engine tolerates but the docs say not to write).
function taskToYaml(t: Task): Record<string, unknown> {
  const o: Record<string, unknown> = { name: t.name };
  const isApproval = t._extra?.type === "approval";
  // A sensor waits; it has no command to write.
  const isSensor = t._extra?.type === "wait";
  const isCall = t.workflow_ref !== undefined || t.template !== undefined;
  // A step task's command is the step's to supply: an empty `command: []`
  // beside `step:` would read as a second kind of task.
  const isStep = t.step !== undefined;
  if (t.workflow_ref !== undefined) o.workflow_ref = t.workflow_ref;
  if (t.template !== undefined) o.template = t.template;
  if (t.arguments && Object.keys(t.arguments).length) o.arguments = t.arguments;
  if (t.step !== undefined) o.step = t.step;
  if (t.with !== undefined) o.with = t.with;
  if (t.command.length > 0 || (!isCall && !isApproval && !isStep && !isSensor)) o.command = t.command;
  if (t.wait) o.wait = t.wait;
  if (t.hook) o.hook = t.hook;
  if (t.depends_on.length) o.depends_on = t.depends_on;
  // Loop operators sit between "what it runs" and "how it retries": a fan-out
  // decides how many rows exist, `repeat` decides how often one of them runs.
  if (t.with_items !== undefined) o.with_items = t.with_items;
  if (t.with_param !== undefined) o.with_param = t.with_param;
  if (t.with_output_of !== undefined) o.with_output_of = t.with_output_of;
  // `instance_key` only labels a fan-out; emitting it alone is a spec the
  // engine rejects ("instance_key without with_items/with_param").
  if (
    t.instance_key &&
    (t.with_items !== undefined || t.with_param !== undefined || t.with_output_of !== undefined)
  ) {
    o.instance_key = t.instance_key;
  }
  if (t.repeat) {
    o.repeat = {
      until: t.repeat.until,
      max_iterations: t.repeat.max_iterations,
      ...(t.repeat.delay_secs ? { delay_secs: t.repeat.delay_secs } : {}),
    };
  }
  if (t.max_attempts != null) o.max_attempts = t.max_attempts;
  if (t.retry_delay_secs != null) o.retry_delay_secs = t.retry_delay_secs;
  if (t.timeout_secs != null) o.timeout_secs = t.timeout_secs;
  if (t.docker_image) o.docker_image = t.docker_image;
  if (t.trigger_rule) o.trigger_rule = t.trigger_rule;
  if (t.cache) o.cache = t.cache;
  if (t.env_from && t.env_from.length) o.env_from = t.env_from;
  for (const [k, v] of Object.entries(t._extra ?? {})) {
    if (!KNOWN_TASK_KEYS.has(k)) o[k] = v;
  }
  return o;
}

/// Tokenize a command line into argv, respecting single/double quotes and
/// backslash escapes so commands like `python -c "print(\"x y\")"` round-trip.
/// Single quotes are literal; double quotes and unquoted runs honor `\` escapes.
export function parseCommand(line: string): string[] {
  const out: string[] = [];
  let cur = "";
  let started = false; // distinguishes "" (empty arg) from no arg
  let quote: '"' | "'" | null = null;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (quote === "'") {
      if (ch === "'") quote = null;
      else cur += ch;
      continue;
    }
    if (quote === '"') {
      if (ch === "\\" && (line[i + 1] === '"' || line[i + 1] === "\\")) {
        cur += line[++i];
      } else if (ch === '"') {
        quote = null;
      } else {
        cur += ch;
      }
      continue;
    }
    // unquoted
    if (ch === "\\" && i + 1 < line.length) {
      cur += line[++i];
      started = true;
    } else if (ch === '"' || ch === "'") {
      quote = ch;
      started = true;
    } else if (/\s/.test(ch)) {
      if (started) {
        out.push(cur);
        cur = "";
        started = false;
      }
    } else {
      cur += ch;
      started = true;
    }
  }
  if (started || quote) out.push(cur);
  return out;
}

/// Render argv back to a single editable line. Args with whitespace, quotes, or
/// backslashes are double-quoted with `"` and `\` escaped, so parseCommand round-trips.
export function formatCommand(argv: string[]): string {
  return argv
    .map((a) => {
      if (a === "") return '""';
      if (!/[\s"'\\]/.test(a)) return a;
      return `"${a.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
    })
    .join(" ");
}

/// What the command's field shows: the text as it was `typed`, for as long as it
/// reads as the workflow's `command`. Drawn from the command alone, the space
/// just typed after a word is gone, as the command has no place for it.
export function shownCommand(command: string[], typed: string | undefined): string {
  if (typed !== undefined && JSON.stringify(parseCommand(typed)) === JSON.stringify(command)) return typed;
  return formatCommand(command);
}

/// True if adding `from -> to` (to depends_on from) would create a cycle, or if
/// the edge is a self-loop. Used to reject illegal dependency edges.
export function wouldCycle(tasks: Task[], from: string, to: string): boolean {
  if (from === to) return true;
  // Edge means `to depends_on from`. A cycle exists if `from` already (transitively)
  // depends on `to`. Walk dependencies of `from`.
  const byName = new Map(tasks.map((t) => [t.name, t]));
  const seen = new Set<string>();
  const stack = [from];
  while (stack.length) {
    const cur = stack.pop()!;
    if (cur === to) return true;
    if (seen.has(cur)) continue;
    seen.add(cur);
    const t = byName.get(cur);
    if (t) stack.push(...t.depends_on);
  }
  return false;
}

/// Splice `task` (already uniquely named) into the dependency edge
/// `source -> target`: the new task depends on `source`, and `target`'s
/// dependency on `source` is rewired to the new task, so `source -> task ->
/// target`. Other tasks that depend on `source` keep their direct edge. The
/// result is acyclic whenever the input was: the new node's only edges replace
/// an existing path.
export function spliceTask(tasks: Task[], source: string, target: string, task: Task): Task[] {
  return [
    ...tasks.map((t) =>
      t.name === target
        ? { ...t, depends_on: t.depends_on.map((d) => (d === source ? task.name : d)) }
        : t,
    ),
    { ...task, depends_on: [source] },
  ];
}

/// Generate a fresh unique task name ("task-1", "task-2", …).
export function nextTaskName(tasks: Task[]): string {
  const names = new Set(tasks.map((t) => t.name));
  for (let i = 1; ; i++) {
    const n = `task-${i}`;
    if (!names.has(n)) return n;
  }
}
