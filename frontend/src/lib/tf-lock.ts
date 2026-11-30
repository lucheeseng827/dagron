// A Terraform/OpenTofu state lock a run's job was blocked by: `lock.json`, which
// the job writes when the lock is not released in time (examples/ci/terraform,
// infra/ci/lib.sh). Run detail shows it, and asks for its release: a run of the
// repository's unlock pipeline, which waits for an approval before it acts.

import type { RunTrigger } from "@/types/dagron";

export const TF_LOCK_ARTIFACT = "lock.json";
export const TF_LOCK_FORMAT = "dagron.tflock.v1";

export type TfLock = {
  /// The task that wrote it, from its artifact's place.
  task: string;
  stack: string;
  id: string;
  who: string;
  operation: string;
  created: string;
  unlock_pipeline: string;
};

/// The characters `infra/ci/unlock.sh` takes, so nothing else is ever asked for.
const STACK = /^[a-z0-9_-]+$/;
// Not starting with "-": to force-unlock, that would be a flag.
const LOCK_ID = /^[A-Za-z0-9_.:][A-Za-z0-9_.:-]*$/;
const PIPELINE = /^[A-Za-z0-9_.-]+$/;

export function parseTfLock(task: string, bytes: Uint8Array): { lock: TfLock } | { error: string } {
  let v: Record<string, unknown>;
  try {
    v = JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    return { error: `${TF_LOCK_ARTIFACT} is not JSON` };
  }
  if (!v || v.format !== TF_LOCK_FORMAT) return { error: `not a ${TF_LOCK_FORMAT} document` };
  const s = (k: string) => (typeof v[k] === "string" ? (v[k] as string) : "");
  const lock: TfLock = {
    task,
    stack: s("stack"),
    id: s("id"),
    who: s("who"),
    operation: s("operation"),
    created: s("created"),
    unlock_pipeline: s("unlock_pipeline"),
  };
  if (!STACK.test(lock.stack)) return { error: `not a stack name: ${JSON.stringify(lock.stack)}` };
  if (!LOCK_ID.test(lock.id)) return { error: `not a lock id: ${JSON.stringify(lock.id)}` };
  if (!PIPELINE.test(lock.unlock_pipeline)) return { error: "it names no pipeline that releases it" };
  return { lock };
}

/// What dagron-ci answered a run request with: the event it queued, and as
/// far as it got (`state`, `reason`, the engine runs it started).
export type CiRunAnswer = {
  id: string;
  state?: string;
  reason?: string | null;
  engine_runs?: { id: string; status?: string }[];
};

/// What became of a request, as the answer says: started (a run), not started
/// (skipped or failed, and why), or queued (dagron-ci has not got to it yet).
/// A request asked again answers with the same event, however that ended, so
/// a 200 is not a start. This is the answer at the time of asking, no more: a
/// started run is not yet an approval waiting (that is the run's to reach),
/// and what becomes of a queued request later is on the run's page, not here.
export function unlockOutcome(a: CiRunAnswer): { kind: "started" | "failed" | "queued"; text: string } {
  const runs = (a.engine_runs ?? []).map((r) => r.id).filter(Boolean);
  if (a.state === "failed" || a.state === "skipped") {
    return { kind: "failed", text: `dagron-ci did not start it (${a.state}): ${a.reason || "no reason given"}` };
  }
  if (runs.length > 0) {
    return {
      kind: "started",
      text: `run ${runs.map((r) => r.slice(0, 12)).join(", ")} started; check Approvals for a pending request`,
    };
  }
  return {
    kind: "queued",
    text: `queued as dagron-ci event ${a.id.slice(0, 12)}, not yet started: if it starts, its approval appears in Approvals`,
  };
}

/// What `POST /api/ci/runs` is asked to release it: the unlock pipeline, of the
/// run's own repository, at the run's own ref (main, for a deploy: the ref the
/// environment that holds the state's credentials admits). Null where the run
/// was not dagron-ci's, so there is no repository to ask.
export function unlockRequest(
  lock: TfLock,
  trigger: RunTrigger | null | undefined,
): { body: { repo: string; ref: string; pipeline: string; inputs: { stack: string; lock_id: string } }; key: string } | null {
  if (!trigger || trigger.kind !== "ci" || !trigger.repo || !trigger.ref) return null;
  // The run API takes HOST/OWNER/NAME; a trigger record keeps the host apart.
  const repo =
    trigger.forge_host && !trigger.repo.startsWith(`${trigger.forge_host}/`)
      ? `${trigger.forge_host}/${trigger.repo}`
      : trigger.repo;
  return {
    body: {
      repo,
      ref: trigger.ref,
      pipeline: lock.unlock_pipeline,
      inputs: { stack: lock.stack, lock_id: lock.id },
    },
    // One request for one lock: asked twice (two people, a double click), it is
    // the same run.
    key: `unlock-${lock.stack}-${lock.id}`,
  };
}
