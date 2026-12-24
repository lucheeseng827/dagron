// Typed dagron-api client — typed dagron-api client:
// base "/api" (Next rewrite → dagron-api), bearer from localStorage, generic fetch.

import type { StepCheck, StepInfo } from "@/lib/steps";
import type {
  ApiToken,
  ArchivedRunDoc,
  ArchivedRunSummary,
  AuditEntry,
  BackfillView,
  Dataset,
  DatasetEvent,
  CreatedToken,
  DayBucket,
  DeadLetter,
  EnrolInput,
  EnrolResult,
  LinkState,
  EnvironmentView,
  GitAuthInput,
  GitRepo,
  GitRepoList,
  GraphResponse,
  HealthResponse,
  MetricsResponse,
  NotificationSettings,
  NotifyTestResult,
  PendingApproval,
  ActionIntent,
  IntentPage,
  QuarantineRow,
  RefRuns,
  RunDetail,
  RunLogs,
  RunSource,
  SearchResponse,
  RunSpecGroup,
  RunSummary,
  Schedule,
  ScheduleOptions,
  StateCompiled,
  StateExplanation,
  StateSubmitted,
  TaskAttempts,
  TaskLogs,
  TaskResolution,
  UserView,
  WorkflowState,
  WorkflowVersion,
  Workflow,
  WorkflowRow,
} from "@/types/dagron";
import { errorBody, HttpStatusError } from "@/lib/err";
import { toParams, type LogFilterState } from "@/lib/log-filter";
import type { RunOrder } from "@/lib/run-order";

const BASE = "/api";

// The session lives in an HttpOnly `dagron_session` cookie set by dagron-api on
// login, so it is never readable by JS (XSS can't exfiltrate it). Every call
// goes same-origin through the Next `/api` rewrite, so the browser attaches the
// cookie automatically; `credentials: "same-origin"` makes that explicit.

/// Self-contained login: exchange email + password for a session cookie.
/// Throws on bad credentials (401).
export async function login(email: string, password: string): Promise<void> {
  const res = await fetch(`${BASE}/login`, {
    method: "POST",
    credentials: "same-origin",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  });
  if (!res.ok) {
    if (res.status === 401) throw new Error("Invalid email or password.");
    throw new Error(`${res.status}: ${await errorBody(res)}`);
  }
}

/// Clear the session server-side. The cookie is HttpOnly, so JS can't drop it —
/// the server expires it via Set-Cookie.
export async function logout(): Promise<void> {
  await fetch(`${BASE}/logout`, { method: "POST", credentials: "same-origin" }).catch(() => {});
}

/// Validated session claims, as returned by `GET /api/me`.
export interface Me {
  sub: string;
  email: string;
  name: string;
  groups: string[];
  exp: number;
}

/// Fetch the current user's claims (for the sidebar identity chip).
export const getMe = (): Promise<Me> => apiFetch(`/me`);

/// The steps a task may name with `step:`, each with its recipe schema.
export const listSteps = (): Promise<StepInfo[]> => apiFetch(`/steps`);

/// Check a step task's `with:` by the step's own rules, as saving would.
export const checkStep = (step: string, withValue: Record<string, unknown> | undefined): Promise<StepCheck> =>
  apiFetch(`/steps/check`, { method: "POST", body: JSON.stringify({ step, with: withValue }) });

export type SessionState = "authed" | "unauthed" | "error";

/// Classify the current session by probing `/api/me` (the HttpOnly cookie can't
/// be inspected from JS). Only a 401 means "not signed in"; network/proxy
/// failures and 5xx map to "error" so a transient backend blip doesn't bounce an
/// already-authenticated user to the sign-in form.
export async function checkSession(): Promise<SessionState> {
  try {
    const res = await fetch(`${BASE}/me`, { credentials: "same-origin" });
    if (res.ok) return "authed";
    if (res.status === 401) return "unauthed";
    return "error";
  } catch {
    return "error";
  }
}

// Only when a body is actually going out: a bodyless call (runWorkflow,
// deleteWorkflow, syncWorkflowToGit, …) must not claim Content-Type: application/json
// with zero bytes behind it — an `Option<Json<_>>` extractor on the server tells a
// bodyless call apart from a malformed one by that header's absence, and a stray
// "application/json" on an empty request turns "no body" into a 400 JSON parse error.
function defaultHeaders(hasBody: boolean): Record<string, string> {
  return hasBody ? { "Content-Type": "application/json" } : {};
}

async function apiFetch<T>(path: string, options?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    credentials: "same-origin",
    ...options,
    headers: { ...defaultHeaders(options?.body != null), ...(options?.headers as Record<string, string>) },
  });
  if (!res.ok) {
    throw new Error(`${res.status}: ${await errorBody(res)}`);
  }
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

// ── reads ──────────────────────────────────────────────────────────────────
export function listRuns(params?: {
  status?: string;
  /// Workflow (definition) name, exact match.
  name?: string;
  /// Trigger kind: manual | schedule | backfill | ci.
  trigger?: string;
  /// The repository a run's trigger record names, `host/owner/name`.
  repo?: string;
  /// The event a run's trigger record names, by its id at its source: a CI
  /// event's runs, one for each pipeline it started.
  event?: string;
  /// The source a run's trigger record names: `plan` for the rebuilds state
  /// plans made.
  source?: string;
  limit?: number;
  offset?: number;
  /// `started_desc` (the server's default, newest first) or `started_asc`.
  /// Oldest first pages by `offset` only: the API refuses it with a cursor.
  order?: RunOrder;
}, signal?: AbortSignal): Promise<RunSummary[]> {
  const qs = new URLSearchParams();
  if (params?.status) qs.set("status", params.status);
  if (params?.name) qs.set("name", params.name);
  if (params?.trigger) qs.set("trigger", params.trigger);
  if (params?.repo) qs.set("repo", params.repo);
  if (params?.event) qs.set("event", params.event);
  if (params?.source) qs.set("source", params.source);
  if (params?.limit != null) qs.set("limit", String(params.limit));
  if (params?.offset != null) qs.set("offset", String(params.offset));
  if (params?.order) qs.set("order", params.order);
  const q = qs.toString();
  return apiFetch(`/runs${q ? `?${q}` : ""}`, { signal });
}

/// The repositories runs came from, the one with the latest run first.
export const listRunSources = (limit?: number): Promise<RunSource[]> =>
  apiFetch(`/runs/sources${limit != null ? `?limit=${limit}` : ""}`);

/// A repository's refs, each with the runs for its latest commit, the ref
/// with the latest run first. `repo` is `host/owner/name`, as
/// `listRunSources` gives it.
export const listRepoRefs = (repo: string, limit?: number): Promise<RefRuns[]> => {
  const qs = new URLSearchParams({ repo });
  if (limit != null) qs.set("limit", String(limit));
  return apiFetch(`/runs/refs?${qs.toString()}`);
};

export const getRun = (id: string): Promise<RunDetail> =>
  apiFetch(`/runs/${encodeURIComponent(id)}`);

export const getRunGraph = (id: string): Promise<GraphResponse> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/graph`);

/// One of the artifacts a GitHub workflow's jobs uploaded, which the
/// engine keeps, complete.
export interface WorkflowArtifact {
  id: number;
  name: string;
  size_bytes: number | null;
  sha256: string | null;
  created_at: string;
  expires_at: string;
  /// Whether the engine signed its SLSA provenance as it was finalized.
  provenance: boolean;
}

/// A run's workflow artifacts, by name.
export const listWorkflowArtifacts = (id: string): Promise<WorkflowArtifact[]> =>
  apiFetch<{ run_id: string; artifacts: WorkflowArtifact[] }>(
    `/runs/${encodeURIComponent(id)}/workflow-artifacts`,
  ).then((r) => r.artifacts);

/// Where a run's workflow artifact's zip is downloaded from.
export const workflowArtifactUrl = (id: string, name: string): string =>
  `${BASE}/runs/${encodeURIComponent(id)}/workflow-artifacts/${encodeURIComponent(name)}`;

/// Where its signed provenance is downloaded from, for `cosign
/// verify-blob-attestation` against the zip.
export const workflowArtifactProvenanceUrl = (id: string, name: string): string =>
  `${workflowArtifactUrl(id, name)}/provenance`;

/// The stored DAG spec (YAML) this run was created from — used to pre-fill the
/// "re-run with changes" editor.
export const getRunSpec = (id: string): Promise<{ yaml: string; name: string | null }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/spec`);

/// The specs behind many runs in one call, **grouped by content**: each entry is
/// one distinct spec and the runs created from it. Every run snapshots its own
/// definition row, so a page of runs nobody edited between is one group — which
/// is both the saving and the answer to "did this change?".
///
/// The server caps the batch (400 past its limit) and leaves unknown run ids out
/// of the response rather than failing the call, so a page containing an
/// archived run still answers for the rest.
export const getRunSpecs = (ids: string[]): Promise<RunSpecGroup[]> =>
  apiFetch(`/runs/specs?ids=${ids.map(encodeURIComponent).join(",")}`);

/// Task logs. Pass `offset` (a prior response's `next_offset`) to tail: only
/// output past that char offset comes back, until `eof`.
///
/// `filter` is the shared log filter grammar (see `@/lib/log-filter`), applied
/// *within* the tailed slice — so a tailing client with a filter set appends
/// only the new matching lines, while `next_offset` keeps advancing over the raw
/// text and toggling the filter mid-tail never loses or repeats output.
export const getTaskLogs = (
  id: string,
  tid: string,
  offset?: number,
  filter?: LogFilterState,
): Promise<TaskLogs> => {
  const p = filter ? toParams(filter) : new URLSearchParams();
  if (offset != null) p.set("offset", String(offset));
  const q = p.toString();
  return apiFetch(
    `/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/logs${q ? `?${q}` : ""}`,
  );
};

/// The iterations the task log can't show: a task's superseded attempts.
///
/// A separate request from `getTaskLogs` on purpose — that one *polls*, once
/// every couple of seconds for as long as a task is running, and attaching a
/// history to every poll would multiply the tail's cost by the size of the
/// history. Fetch this when a reader asks for the iterations.
export const getTaskAttempts = (
  id: string,
  tid: string,
  filter?: LogFilterState,
): Promise<TaskAttempts> => {
  const q = filter ? toParams(filter).toString() : "";
  return apiFetch(
    `/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/attempts${q ? `?${q}` : ""}`,
  );
};

/// Workflow logs: every task's output in one run, merged and attributed, with
/// the same filter grammar applied server-side. `tasks`/`statuses` narrow which
/// tasks are read at all (the filter then narrows which of their lines survive).
export const getRunLogs = (
  id: string,
  filter?: LogFilterState,
  scope?: { tasks?: string[]; statuses?: string[] },
): Promise<RunLogs> => {
  const p = filter ? toParams(filter) : new URLSearchParams();
  if (scope?.tasks?.length) p.set("task", scope.tasks.join(","));
  if (scope?.statuses?.length) p.set("status", scope.statuses.join(","));
  const q = p.toString();
  return apiFetch(`/runs/${encodeURIComponent(id)}/logs${q ? `?${q}` : ""}`);
};

// ── control ──────────────────────────────────────────────────────────────────
export const submitRun = (yaml: string): Promise<{ run_id: string }> =>
  apiFetch(`/runs`, { method: "POST", body: JSON.stringify({ yaml }) });

/// `cancelled`: tasks called off. `stopping`: how many of them a worker still
/// holds, asked to stop; the run reads running until their work is gone.
/// Absent from an API older than the stop request.
export const cancelRun = (id: string): Promise<{ cancelled: number; stopping?: number }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/cancel`, { method: "POST" });

/// Re-trigger: start a fresh run from this run's stored definition (any state).
export const resubmitRun = (id: string): Promise<{ run_id: string }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/resubmit`, { method: "POST" });

export const retryTask = (id: string, tid: string): Promise<{ retried: boolean }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/retry`, {
    method: "POST",
  });

/// Clear + downstream: reset a completed task (even a succeeded one) and every
/// terminal task depending on it, re-arming the run to re-run that sub-DAG.
export const clearTask = (
  id: string,
  tid: string,
): Promise<{ run_id: string; task_id: string; cleared: number }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/clear`, {
    method: "POST",
  });

// Human approval gate (#19): resolve a task parked in `awaiting_approval`.
// Approve lets the DAG continue; reject fails the task (and, per trigger rules,
// its dependents). Mirrors POST /runs/:id/tasks/:tid/{approve,reject}.
// The optional `comment` is recorded on the gate next to the approver's identity.
// `digests` (`<task>/<name>` -> sha256) is what the approver reviewed of a gate's bound artifacts.
const decisionInit = (comment?: string, digests?: Record<string, string>): RequestInit => {
  const body: { comment?: string; digests?: Record<string, string> } = {};
  if (comment?.trim()) body.comment = comment.trim();
  if (digests && Object.keys(digests).length > 0) body.digests = digests;
  return Object.keys(body).length > 0 ? { method: "POST", body: JSON.stringify(body) } : { method: "POST" };
};

export const approveTask = (
  id: string,
  tid: string,
  comment?: string,
  digests?: Record<string, string>,
): Promise<{ run_id: string; task_id: string; resolution: TaskResolution; decided_by?: string; comment?: string }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/approve`, decisionInit(comment, digests));

/// Reject a gate: the task fails and `all_success` dependents skip.
export const rejectTask = (
  id: string,
  tid: string,
  comment?: string,
): Promise<{ run_id: string; task_id: string; resolution: TaskResolution; decided_by?: string; comment?: string }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(tid)}/reject`, decisionInit(comment));

// Cascade rerun a failed/cancelled run from its failure frontier: only the
// failed/cancelled tasks (and what they blocked) re-run; succeeded tasks are
// left intact. Optional `params` is deep-merged into each reset task's input.
export const rerunRun = (
  id: string,
  params?: Record<string, unknown>,
): Promise<{ run_id: string; rerun: number }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/rerun`, {
    method: "POST",
    body: JSON.stringify(params ? { params } : {}),
  });

// ── observability + dead-letters ─────────────────────────────────────────────
export const getMetrics = (): Promise<MetricsResponse> => apiFetch(`/metrics`);

/// Per-day run outcomes + duration stats for the Metrics charts and the
/// workflow detail trend. Optional `name` scopes to one workflow.
export const getMetricsTimeseries = (days = 14, name?: string): Promise<DayBucket[]> =>
  apiFetch(`/metrics/timeseries?days=${days}${name ? `&name=${encodeURIComponent(name)}` : ""}`);

/// Rich health for the sidebar widget: DB, scheduler leadership, attention counters.
export const getHealth = (): Promise<HealthResponse> => apiFetch(`/health`);

/// Every approval gate parked in `awaiting_approval`, oldest first.
export const listApprovals = (): Promise<PendingApproval[]> => apiFetch(`/approvals`);

// ── actions (A4.4) ───────────────────────────────────────────────────────────

/// A page of the intents this caller reads, newest first.
export const listIntents = (params?: { state?: string; cursor?: string | null }): Promise<IntentPage> => {
  const q = new URLSearchParams();
  if (params?.state) q.set("state", params.state);
  if (params?.cursor) q.set("cursor", params.cursor);
  const s = q.toString();
  return apiFetch(`/actions/intents${s ? `?${s}` : ""}`);
};

/// One intent, with what this caller may ask of it (`may`).
export const getIntent = (id: string): Promise<ActionIntent> =>
  apiFetch(`/actions/intents/${encodeURIComponent(id)}`);

const json = (body: unknown): RequestInit => ({ method: "POST", body: JSON.stringify(body) });

export const withdrawIntent = (id: string): Promise<ActionIntent> =>
  apiFetch(`/actions/intents/${encodeURIComponent(id)}/withdraw`, { method: "POST" });

/// Execute an intent on the plan this page showed (its digest).
export const executeIntent = (id: string, planDigest: string): Promise<ActionIntent> =>
  apiFetch(`/actions/intents/${encodeURIComponent(id)}/execute`, json({ plan_digest: planDigest }));

/// Propose a rollback of a succeeded intent: a new intent, planned back.
export const rollbackIntent = (id: string, reason: string): Promise<ActionIntent> =>
  apiFetch(`/actions/intents/${encodeURIComponent(id)}/rollback`, json({ reason }));

/// An admin's word that an intent's runs' old work is gone.
export const confirmStopped = (id: string, reason: string): Promise<ActionIntent> =>
  apiFetch(`/actions/intents/${encodeURIComponent(id)}/confirm-stopped`, json({ reason }));

/// The plan an intent was decided on, as its decision kept it: for when its
/// plan run's artifact is gone. Its bytes; the caller checks their digest.
export async function getIntentPlan(id: string): Promise<Uint8Array> {
  const res = await fetch(`${BASE}/actions/intents/${encodeURIComponent(id)}/plan`, { credentials: "same-origin" });
  if (!res.ok) throw new HttpStatusError(res.status, `${res.status}: ${await errorBody(res)}`);
  return new Uint8Array(await res.arrayBuffer());
}

/// The quarantined targets (an admin's), and the cleared ones with `cleared`.
export const listQuarantine = (cleared = false): Promise<{ quarantine: QuarantineRow[]; truncated: boolean }> =>
  apiFetch(`/actions/quarantine${cleared ? "?cleared=true" : ""}`);

/// Clear a target's quarantine, as reviewed: its quarantining intent and revision.
export const clearQuarantine = (
  target: string,
  intentId: string,
  revision: number,
  reason: string,
): Promise<QuarantineRow> =>
  apiFetch(
    `/actions/quarantine/${encodeURIComponent(target)}/clear`,
    json({ intent_id: intentId, revision, reason }),
  );

export const listDeadLetters = (limit = 100): Promise<DeadLetter[]> =>
  apiFetch(`/dead-letters?limit=${limit}`);

export const redriveDeadLetter = (
  id: string,
): Promise<{ run_id: string; redriven_from: string }> =>
  apiFetch(`/dead-letters/${encodeURIComponent(id)}/redrive`, { method: "POST" });

export const discardDeadLetter = (id: string): Promise<void> =>
  apiFetch(`/dead-letters/${encodeURIComponent(id)}`, { method: "DELETE" });

// ── archived runs (hot/cold split) ───────────────────────────────────────────
export const listArchivedRuns = (params?: {
  name?: string;
  limit?: number;
  offset?: number;
}, signal?: AbortSignal): Promise<ArchivedRunSummary[]> => {
  const qs = new URLSearchParams();
  if (params?.name) qs.set("name", params.name);
  if (params?.limit != null) qs.set("limit", String(params.limit));
  if (params?.offset != null) qs.set("offset", String(params.offset));
  const q = qs.toString();
  return apiFetch(`/archive/runs${q ? `?${q}` : ""}`, { signal });
};

/// Full archive document for one run. 404 = never archived; 410 = compacted to
/// Parquet (the error body carries the part-file path).
export const getArchivedRun = (id: string): Promise<ArchivedRunDoc> =>
  apiFetch(`/archive/runs/${encodeURIComponent(id)}`);

// ── datasets (data-aware scheduling) ─────────────────────────────────────────
/// The dataset registry, most recently updated first, each row carrying the
/// workflows subscribed to it via `on_datasets:`.
export const listDatasets = (limit = 100): Promise<Dataset[]> =>
  apiFetch(`/datasets?limit=${limit}`);

/// The append-only lineage ledger, newest first; `uri` scopes it to one dataset.
export const listDatasetEvents = (uri?: string, limit = 100): Promise<DatasetEvent[]> =>
  apiFetch(`/datasets/events?limit=${limit}${uri ? `&uri=${encodeURIComponent(uri)}` : ""}`);

// ── workflows (first-class) ──────────────────────────────────────────────────
/// The stored workflows. `includeCi` adds, after them, the pipelines a CI
/// service compiled (`source: "ci"`): rows to read, with no detail behind them,
/// so a caller that links every row to a workflow's page must not ask for them.
export const listWorkflows = (opts?: { includeCi?: boolean }): Promise<WorkflowRow[]> =>
  apiFetch(`/workflows${opts?.includeCi ? "?include=ci" : ""}`);

/// One workflow's run history (matched by definition name), newest first.
export const listWorkflowRuns = (
  id: string,
  limit = 50,
  offset = 0,
): Promise<RunSummary[]> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}/runs?limit=${limit}&offset=${offset}`);

export const getWorkflow = (id: string): Promise<Workflow> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}`);

export const createWorkflow = (
  spec: string,
  name?: string,
  description?: string,
): Promise<Workflow> =>
  apiFetch(`/workflows`, { method: "POST", body: JSON.stringify({ spec, name, description }) });

export const updateWorkflow = (
  id: string,
  spec: string,
  name?: string,
  description?: string,
): Promise<Workflow> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}`, {
    method: "PUT",
    body: JSON.stringify({ spec, name, description }),
  });

export const deleteWorkflow = (id: string): Promise<void> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}`, { method: "DELETE" });

export const runWorkflow = (
  id: string,
  parameters?: Record<string, string>,
): Promise<{ run_id: string; workflow_id: string }> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}/run`, {
    method: "POST",
    ...(parameters && Object.keys(parameters).length ? { body: JSON.stringify({ parameters }) } : {}),
  });

/// Open a pull request that commits a workflow's raw DAG spec to the
/// configured GitOps repo: `spec`, the edit proposed, when given (it is not
/// saved here, so a git-managed workflow can be changed by pull request), else
/// the stored spec. Returns the PR URL and branch.
export const syncWorkflowToGit = (
  id: string,
  spec?: string,
): Promise<{ pr_url: string; branch: string; path: string }> =>
  apiFetch(`/workflows/${encodeURIComponent(id)}/sync-to-git`, {
    method: "POST",
    ...(spec !== undefined ? { body: JSON.stringify({ spec }) } : {}),
  });

// ── schedules ────────────────────────────────────────────────────────────────
export const listSchedules = (workflowId?: string): Promise<Schedule[]> =>
  apiFetch(`/schedules${workflowId ? `?workflow_id=${encodeURIComponent(workflowId)}` : ""}`);

export const createSchedule = (
  workflow_id: string,
  cron_expr: string,
  options?: ScheduleOptions,
): Promise<Schedule> =>
  apiFetch(`/schedules`, {
    method: "POST",
    body: JSON.stringify({ workflow_id, cron_expr, enabled: true, ...options }),
  });

export const updateSchedule = (
  id: string,
  patch: { cron_expr?: string } & ScheduleOptions,
): Promise<Schedule> =>
  apiFetch(`/schedules/${encodeURIComponent(id)}`, { method: "PUT", body: JSON.stringify(patch) });

export const deleteSchedule = (id: string): Promise<void> =>
  apiFetch(`/schedules/${encodeURIComponent(id)}`, { method: "DELETE" });

// ── backfills (paced jobs) ───────────────────────────────────────────────────
export const listBackfills = (scheduleId?: string, limit = 100): Promise<BackfillView[]> =>
  apiFetch(
    `/backfills?limit=${limit}${scheduleId ? `&schedule_id=${encodeURIComponent(scheduleId)}` : ""}`,
  );

export const createBackfill = (
  schedule_id: string,
  from: string,
  to: string,
  max_runs?: number,
): Promise<BackfillView> =>
  apiFetch(`/backfills`, {
    method: "POST",
    body: JSON.stringify({ schedule_id, from, to, ...(max_runs ? { max_runs } : {}) }),
  });

export const getBackfill = (id: string): Promise<BackfillView> =>
  apiFetch(`/backfills/${encodeURIComponent(id)}`);

export const cancelBackfill = (id: string): Promise<{ id: string; cancelled: boolean }> =>
  apiFetch(`/backfills/${encodeURIComponent(id)}/cancel`, { method: "POST" });

// ── admin: users + audit trail ───────────────────────────────────────────────
/// Dead-letter policy. Only the retry count is settable: STREAM_DLQ_PATH is a
/// path on the engine own host and stays deployment configuration, because a
/// form that picks where a server process writes files is a footgun.
/// `null` means unset — the engine keeps using DEAD_LETTER_MAX_ATTEMPTS.
export const getDeadLetterSettings = (): Promise<{ max_attempts: number } | null> =>
  apiFetch(`/settings/dead-letters`);

export const putDeadLetterSettings = (
  maxAttempts: number,
): Promise<{ max_attempts: number }> =>
  apiFetch(`/settings/dead-letters`, {
    method: "PUT",
    body: JSON.stringify({ max_attempts: maxAttempts }),
  });

export const listTokens = (): Promise<ApiToken[]> => apiFetch(`/tokens`);

/// Mint a token. The response is the only time the plaintext exists — the
/// caller must show it immediately, because nothing can retrieve it later.
export const createToken = (
  name: string,
  expiresInDays: number | null,
): Promise<CreatedToken> =>
  apiFetch(`/tokens`, {
    method: "POST",
    body: JSON.stringify({ name, expires_in_days: expiresInDays }),
  });

export const revokeToken = (id: string): Promise<void> =>
  apiFetch(`/tokens/${id}`, { method: "DELETE" });

/// Record what a human decided about a run. `status` is what the engine did;
/// this is what was done about it, and it is what lets the attention queue
/// drain instead of merely ageing out.
export const setTriage = (
  runId: string,
  state: "acknowledged" | "resolved" | "ignored",
  note?: string,
): Promise<unknown> =>
  apiFetch(`/runs/${runId}/triage`, {
    method: "POST",
    body: JSON.stringify({ state, note: note || null }),
  });

/// Undo a triage decision, putting the run back in the queue. Humans mis-click,
/// and without this the only way back would be to fail the run again.
export const clearTriage = (runId: string): Promise<unknown> =>
  apiFetch(`/runs/${runId}/triage`, { method: "DELETE" });

/// A workflow's definition history, newest first.
export const listWorkflowVersions = (id: string): Promise<WorkflowVersion[]> =>
  apiFetch(`/workflows/${id}/versions`);

/// Pause, retire or reactivate. Leaves the workflow's schedules alone — a
/// paused workflow resumes on exactly the schedule it had.
export const setWorkflowState = (
  id: string,
  state: WorkflowState,
): Promise<{ id: string; state: WorkflowState }> =>
  apiFetch(`/workflows/${id}/state`, {
    method: "POST",
    body: JSON.stringify({ state }),
  });

export const listUsers = (): Promise<UserView[]> => apiFetch(`/users`);

export const createUser = (
  email: string,
  name: string,
  password: string,
  groups: string[],
): Promise<{ id: string }> =>
  apiFetch(`/users`, { method: "POST", body: JSON.stringify({ email, name, password, groups }) });

export const listAudit = (limit = 100, offset = 0): Promise<AuditEntry[]> =>
  apiFetch(`/audit?limit=${limit}&offset=${offset}`);

// ── instance settings: notification defaults ─────────────────────────────────
export const getNotificationSettings = (): Promise<NotificationSettings> =>
  apiFetch(`/settings/notifications`);

export const saveNotificationSettings = (
  s: NotificationSettings,
): Promise<NotificationSettings> =>
  apiFetch(`/settings/notifications`, { method: "PUT", body: JSON.stringify(s) });

/// Send a test message to each enabled target in `s` (unsaved edits included).
export const testNotificationSettings = (s: NotificationSettings): Promise<NotifyTestResult> =>
  apiFetch(`/settings/notifications/test`, { method: "POST", body: JSON.stringify(s) });

// ── environments (variable sets + write-only secrets) ────────────────────────
export const listEnvironments = (): Promise<EnvironmentView[]> => apiFetch(`/environments`);

export const createEnvironment = (
  name: string,
  description?: string,
  variables?: Record<string, string>,
): Promise<EnvironmentView> =>
  apiFetch(`/environments`, { method: "POST", body: JSON.stringify({ name, description, variables }) });

export const updateEnvironment = (
  id: string,
  patch: { description?: string; variables?: Record<string, string> },
): Promise<EnvironmentView> =>
  apiFetch(`/environments/${encodeURIComponent(id)}`, { method: "PUT", body: JSON.stringify(patch) });

export const deleteEnvironment = (id: string): Promise<void> =>
  apiFetch(`/environments/${encodeURIComponent(id)}`, { method: "DELETE" });

/// Set (upsert) a secret value — write-only: never readable back.
export const putEnvironmentSecret = (id: string, name: string, value: string): Promise<void> =>
  apiFetch(`/environments/${encodeURIComponent(id)}/secrets/${encodeURIComponent(name)}`, {
    method: "PUT",
    body: JSON.stringify({ value }),
  });

export const deleteEnvironmentSecret = (id: string, name: string): Promise<void> =>
  apiFetch(`/environments/${encodeURIComponent(id)}/secrets/${encodeURIComponent(name)}`, {
    method: "DELETE",
  });

// ── global search (⌘K palette) ───────────────────────────────────────────────
export const globalSearch = (q: string, limit = 8): Promise<SearchResponse> =>
  apiFetch(`/search?q=${encodeURIComponent(q)}&limit=${limit}`);

// ── GitOps repository registry ───────────────────────────────────────────────
export const listGitRepos = (): Promise<GitRepoList> => apiFetch(`/git-repos`);

export const connectGitRepo = (body: {
  url: string;
  branch?: string;
  path?: string;
  auto_sync?: boolean;
  /// Optional credential stored with the repo. Omit for a public repository.
  auth?: GitAuthInput;
}): Promise<GitRepo> => apiFetch(`/git-repos`, { method: "POST", body: JSON.stringify(body) });

/// Set or rotate a repository's credential. Write-only: the API stores it
/// encrypted and never returns it, so the response carries only the hint.
export const setGitRepoAuth = (id: string, auth: GitAuthInput): Promise<GitRepo> =>
  apiFetch(`/git-repos/${encodeURIComponent(id)}/auth`, {
    method: "PUT",
    body: JSON.stringify(auth),
  });

/// Remove a repository's credential — it falls back to public / worker-wide token access.
export const clearGitRepoAuth = (id: string): Promise<GitRepo> =>
  apiFetch(`/git-repos/${encodeURIComponent(id)}/auth`, { method: "DELETE" });

export const syncGitRepo = (id: string): Promise<GitRepo> =>
  apiFetch(`/git-repos/${encodeURIComponent(id)}/sync`, { method: "POST" });

export const disconnectGitRepo = (id: string): Promise<void> =>
  apiFetch(`/git-repos/${encodeURIComponent(id)}`, { method: "DELETE" });

// ── agent: natural-language spec generation ────────────────────────────────
//
// dagron-api exposes no generator in the OSS build — natural-language → DAG
// lives in `dagron-ai` and is reached today only through `dagron-mcp-ee`'s
// `dagron_generate_and_submit` tool (docs/MCP.md, "Coverage — the agent-API gap"). The
// console therefore *asks* rather than assumes, and the agent dock adapts to
// the answer instead of shipping a Send button that cannot work.

/// True when something is mounted at `/ai/generate`.
///
/// A GET is the cheap question: **404** means no such route (the OSS build),
/// **405** means the route is there and wants a POST — which is the answer we
/// are actually after. A network failure is treated as absent; the dock's
/// fallback path is useful either way, and a console that guesses "available"
/// and then fails on Send is worse than one that guesses the other way.
///
/// So the check is for the answers that actually prove a route, not for the
/// absence of one: `!== 404` would read 401, 403, 500 and every proxy error
/// page as "available" and light up Send on a console whose POST is going to
/// fail anyway — the exact failure this probe exists to avoid.
export async function probeAiGenerator(): Promise<boolean> {
  try {
    const res = await fetch(`${BASE}/ai/generate`, {
      method: "GET",
      credentials: "same-origin",
      headers: defaultHeaders(false),
    });
    return res.status === 405 || res.ok;
  } catch {
    return false;
  }
}

/// Ask the generator for a workflow spec. Callers should have seen
/// `probeAiGenerator()` return true first — this throws like any other call
/// when the route is absent.
export async function aiGenerate(prompt: string): Promise<string> {
  const r = await apiFetch<{ yaml?: string; text?: string }>(`/ai/generate`, {
    method: "POST",
    body: JSON.stringify({ prompt }),
  });
  return r.yaml ?? r.text ?? "";
}

// ── archive ────────────────────────────────────────────────────────────────

/// Archive one terminal run now, rather than waiting for the retention window.
///
/// **Destructive**: on success the run is durably in the archive sink and gone
/// from the hot store, so it leaves `/api/runs` and appears under
/// `/api/archive/runs`. Admin-only; `501` when no sink is configured, `409`
/// when the run is still live.
export const archiveRun = (id: string): Promise<{ run_id: string; archived: boolean; purged: number }> =>
  apiFetch(`/runs/${encodeURIComponent(id)}/archive`, { method: "POST" });

// ── fleet link (enterprise; OSS answers 403 with a signpost) ────────────────

/// Link + licence state of this instance. Admin only.
export const getLinkState = (): Promise<LinkState> => apiFetch(`/link`);

/// Enrol this instance as a unit of a control plane's org. The API makes the one
/// outbound call; the credential comes back once and is never stored here.
///
/// Generic in the result: `EnrolResult` is the shape an open build can describe,
/// and the enterprise console asks for its own wider one. Keeping the widening
/// on the caller's side is what lets this file, and the type it names, ship
/// without carrying enterprise-only fields.
export const enrolUnit = <R extends EnrolResult = EnrolResult>(input: EnrolInput): Promise<R> =>
  apiFetch(`/link/enrol`, { method: "POST", body: JSON.stringify(input) });

// ── state plans (dagron-state) ───────────────────────────────────────────────
/// Explain a state plan: why each model rebuilds. Read-only — this is the surface
/// a reviewer hits from a pull request, so it never has a side effect.
///
/// `envelope` is the planner's own JSON, either bare or wrapped as
/// `{plan, graph?, options?}`; the caller wraps it before sending.
export const explainStatePlan = (envelope: unknown): Promise<StateExplanation> =>
  apiFetch(`/state/plans/explain`, { method: "POST", body: JSON.stringify(envelope) });

/// An artifact's bytes, exactly as stored, by the API path a listing gave
/// (`GET /api/approvals` → `show[].url`). Bytes rather than text, because the
/// State plans view hashes what it read and approves that hash: a decode and
/// re-encode would be a second copy that is not the one the gate binds.
export async function getArtifactBytes(url: string, signal?: AbortSignal): Promise<Uint8Array> {
  // Only this API's own artifact routes: the path comes from a listing, and a
  // listing is not a reason to send this session's cookie anywhere else.
  if (!url.startsWith(`${BASE}/runs/`)) throw new Error(`not an artifact of this API: ${url}`);
  const res = await fetch(url, { credentials: "same-origin", signal });
  if (!res.ok) throw new HttpStatusError(res.status, `${res.status}: ${await errorBody(res)}`);
  return new Uint8Array(await res.arrayBuffer());
}

/// Where a task's artifact is read from: the same path `GET /api/approvals`
/// gives in `show[].url`, so {@link getArtifactBytes} accepts it.
export const runArtifactUrl = (runId: string, task: string, name: string): string =>
  `${BASE}/runs/${encodeURIComponent(runId)}/artifacts/${encodeURIComponent(task)}/${encodeURIComponent(name)}`;

/// Whether a task wrote an artifact. Any store: a file a task wrote into
/// `$DAGRON_ARTIFACTS` is found here, where the index's listing has only uploads.
export const runArtifactExists = (runId: string, task: string, name: string): Promise<boolean> =>
  apiFetch<{ exists: boolean }>(
    `/runs/${encodeURIComponent(runId)}/artifacts/${encodeURIComponent(task)}/${encodeURIComponent(name)}/exists`,
  ).then((r) => r.exists);

/// Ask dagron-ci for a run of a repository's pipelines, as this session's user:
/// `POST /api/ci/runs`, which dagron-api relays to dagron-ci's run API. `key`
/// makes a repeat the same run (`Idempotency-Key`).
export const requestCiRun = (
  body: { repo: string; ref: string; sha?: string; pipeline?: string; inputs?: Record<string, string> },
  key?: string,
): Promise<import("@/lib/tf-lock").CiRunAnswer> =>
  apiFetch(`/ci/runs`, { method: "POST", body: JSON.stringify(body), headers: key ? { "Idempotency-Key": key } : undefined });

/// The pipelines at a ref of a repository (`host/owner/name`) that a dispatch
/// could run, with their inputs; read by dagron-ci as the caller.
export const listDispatchable = (repo: string, ref: string): Promise<import("@/lib/run-pipeline").DispatchListing> =>
  apiFetch(`/ci/pipelines?${new URLSearchParams({ repo, ref })}`);

/// A run's artifacts that are complete, by task and name (Postgres build).
/// One page; `after` is the `next` of the page before.
export const listRunArtifacts = (
  runId: string,
  after?: string,
): Promise<{ artifacts: { task: string; name: string; size_bytes: number; sha256: string | null }[]; next: string | null }> =>
  apiFetch(`/runs/${encodeURIComponent(runId)}/artifacts${after ? `?after=${encodeURIComponent(after)}` : ""}`);

/// Compile a state plan to workflow YAML without submitting it.
export const compileStatePlan = (envelope: unknown): Promise<StateCompiled> =>
  apiFetch(`/state/plans`, { method: "POST", body: JSON.stringify(envelope) });

/// Compile and submit a state plan, returning the created run.
export const submitStatePlan = (envelope: unknown): Promise<StateSubmitted> =>
  apiFetch(`/state/plans/submit`, { method: "POST", body: JSON.stringify(envelope) });
