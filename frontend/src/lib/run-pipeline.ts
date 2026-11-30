// "Run pipeline": a repository's pipelines that take a `dispatch`, offered with
// their inputs as a form, and run at a ref. dagron-ci lists them
// (`GET /api/ci/pipelines`, relayed as the caller) and runs one
// (`POST /api/ci/runs`); what may be run, and with which environment's
// secrets, is dagron-ci's and the environment's policy's to say, never this
// page's.

/// One input a pipeline's `on.dispatch.inputs` declares.
export type DispatchInput = {
  name: string;
  description: string | null;
  default: string | null;
  required: boolean;
};

/// A pipeline a dispatch of the ref could run.
export type Dispatchable = { file: string; name: string; inputs: DispatchInput[] };

/// What dagron-ci says a ref holds.
export type DispatchListing = {
  repo: string;
  ref: string;
  sha: string;
  pipelines: Dispatchable[];
  /// The ref's other pipeline files, and why none of them is offered.
  others: { file: string; why: string }[];
};

/// dagron-ci's bound on one input's value.
export const MAX_INPUT_BYTES = 4096;

/// The form's first values: each input's default, or empty.
export function initialValues(p: Dispatchable): Record<string, string> {
  return Object.fromEntries(p.inputs.map((i) => [i.name, i.default ?? ""]));
}

/// Why the form cannot be sent yet, input by input; empty when it can.
export function problems(p: Dispatchable, values: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const i of p.inputs) {
    const v = values[i.name] ?? "";
    if (i.required && v.trim() === "") out[i.name] = "required";
    else if (new TextEncoder().encode(v).length > MAX_INPUT_BYTES) out[i.name] = `at most ${MAX_INPUT_BYTES} bytes`;
  }
  return out;
}

/// The run request: the pipeline by its file, at the commit the listing read
/// it from (`sha`: the form is that commit's file's, and a ref that moves on
/// before Run is pressed does not change what runs), and the inputs that have
/// a value. An input left empty is not sent, so the pipeline's own default
/// stands; one the pipeline does not declare is never sent.
export function runRequest(
  listing: Pick<DispatchListing, "repo" | "ref" | "sha">,
  p: Dispatchable,
  values: Record<string, string>,
): { repo: string; ref: string; sha: string; pipeline: string; inputs: Record<string, string> } {
  const declared = new Set(p.inputs.map((i) => i.name));
  const inputs = Object.fromEntries(
    Object.entries(values).filter(([name, v]) => declared.has(name) && v !== ""),
  );
  return { repo: listing.repo, ref: listing.ref, sha: listing.sha, pipeline: p.file, inputs };
}

/// The idempotency key to send `body` with: the same key for the same request
/// sent again (a double click, a send that timed out), a new one for a
/// different request (another input, ref or pipeline after a refusal), which
/// dagron-ci would otherwise answer with the first one's event.
export function keyFor(
  last: { body: string; key: string } | null,
  body: unknown,
  mint: () => string,
): { body: string; key: string } {
  const serialized = JSON.stringify(body);
  return last && last.body === serialized ? last : { body: serialized, key: mint() };
}

/// A ref as the run API takes it: a branch's or tag's full name. A bare name
/// is a branch.
export function fullRef(ref: string): string {
  const r = ref.trim();
  return r.startsWith("refs/") ? r : `refs/heads/${r}`;
}
