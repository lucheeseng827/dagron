// dagron-api contracts — mirror the Rust structs in dagron-api/src/routes/*.

export type TaskStatus =
  | "pending"
  | "ready"
  | "running"
  | "awaiting_approval"
  | "succeeded"
  | "failed"
  | "skipped"
  | "cancelled";

export type RunStatus = "pending" | "running" | "succeeded" | "failed" | "cancelled";

/// The status a run that is being stopped will take once its work has: it
/// was cancelled, or passed its deadline, while a worker held one of its
/// tasks. Set only on a `running` run; absent or null on every other.
export type StoppingAs = "cancelled" | "failed";

/// Outcome of resolving a `type: approval` gate — mirrors the OpenAPI
/// `resolution: { enum: [approved, rejected] }` on the approve/reject routes.
export type TaskResolution = "approved" | "rejected";

/// What started a run: the kind its trigger record names. Every run has a
/// record, written when the run is made. A run from before that has its kind
/// decided as it was: a backfill, a schedule's fire, or else manual.
export type TriggerKind =
  | "manual"
  | "api"
  | "schedule"
  | "backfill"
  | "dataset"
  | "workflow"
  | "source"
  | "ci";

/// A run's trigger record: what started it, as whatever started it wrote it
/// down. `principal` is what submitted the run: a caller the API
/// authenticated (`user:…`, `ci:…`), or the engine itself.
export interface RunTrigger {
  kind: TriggerKind;
  principal: string;
  /// Who caused it at the source: the person who asked, the pusher, a pull
  /// request's author. A parent run's, for a run its task started.
  actor: string | null;
  trust: string | null;
  /// What it came from, where that is no repository: a schedule, a cron
  /// entry, a dataset, a parent run's task, a source, a dead letter.
  source: string | null;
  forge_host: string | null;
  /// `owner/name` on that forge.
  repo: string | null;
  ref: string | null;
  sha: string | null;
  base_sha: string | null;
  pr: number | null;
  /// The id of the event at its source: a fire's time, a backfill's date, a
  /// source's position, a CI service's event.
  event_id: string | null;
}

export interface RunSummary {
  id: string;
  definition_id: string;
  status: RunStatus;
  /// Absent from an API older than the stop request.
  stopping_as?: StoppingAs | null;
  /// A run that waits for its workflow's `max_active_runs` (`when_full`) has
  /// the first and not the second: it reads `running`, and has started
  /// nothing. Absent from an API older than the queue.
  queued_at?: string | null;
  admitted_at?: string | null;
  /// The team the run is counted against where `MAX_INFLIGHT_RUNS_PER_TEAM`
  /// caps each team's runs: its workflow's `team:`, or `default`. What
  /// `?team=` narrows the list to. Absent from an API older than the cap.
  team?: string;
  created_at: string;
  finished_at: string | null;
  /// Workflow/DAG name (from the run's definition); may be null for legacy rows.
  name: string | null;
  trigger_kind: TriggerKind;
  /// What a human decided about this run — acknowledged / resolved / ignored,
  /// or absent for one nobody has looked at yet. `status` is what the engine
  /// did; this is what was done about it.
  triage_state?: "acknowledged" | "resolved" | "ignored";
  triage_note?: string;
  triaged_at?: string;
  triaged_by?: string;
  /// Whether the engine's wall clock was trustworthy when this run was
  /// recorded. Absent/null for runs the engine never assessed.
  clock_confidence?: "synced" | "drifted" | "unknown" | null;
}

export type GitRepoState = "Synced" | "OutOfSync" | "Syncing";

/// `GET /api/git-repos` — repos plus whether a GitOps worker is alive.
///
/// Syncing runs in the separate `dagron-gitops` container, so a deployment can
/// have repositories configured and nothing to act on them. Surfacing that is
/// the point: the page used to promise "Auto-sync ON" while every sync failed.
export interface GitRepoList {
  repos: GitRepo[];
  worker_online: boolean;
  /// Whether the API can encrypt a credential at all. False means
  /// DAGRON_ENV_SECRET_KEY (or a KEK provider) is unset, so the credential form
  /// would only ever 503 — the page says so instead of offering it.
  credentials_configured: boolean;
}

/// How the GitOps worker authenticates to a repository.
///
/// `token` is HTTPS (a PAT, a GitHub App installation token, a GitLab project
/// access token); `ssh` is a private key (a deploy key). Which one is legal
/// follows from the repo's URL, and the API rejects the mismatch rather than
/// storing a credential that could never be used.
export type GitAuthKind = "none" | "token" | "ssh";

/// Write-only credential payload. Nothing here is ever returned by the API —
/// reads get `auth_kind` / `auth_username` / `auth_hint` instead.
export interface GitAuthInput {
  kind: GitAuthKind;
  username?: string;
  token?: string;
  ssh_private_key?: string;
  known_hosts?: string;
}

export interface GitRepo {
  id: string;
  name: string;
  url: string;
  branch: string;
  rev: string | null;
  state: GitRepoState;
  auto_sync: number; // 0/1
  workflow_count: number;
  drift: number;
  last_message: string | null;
  last_synced_at: string | null;
  created_at: string;
  auth_kind: GitAuthKind;
  auth_username: string | null;
  /// Non-secret identifier for the stored credential — `••••cdef` for a token,
  /// `ssh-ed25519 SHA256:…` for a key (the same fingerprint the forge shows next
  /// to the deploy key).
  auth_hint: string | null;
  auth_known_hosts: string | null;
  auth_updated_at: string | null;
}

export interface TaskRow {
  id: string;
  name: string;
  status: TaskStatus;
  attempt: number;
  /// The end of the task's output (its stdout): its last 16384 characters.
  /// The whole is `GET …/tasks/{tid}/output`, a window at a time.
  output: string | null;
  /// The whole output's length in characters; absent from an older API.
  output_chars?: number | null;
  /// `output` is the end of a longer text; absent from an older API.
  output_truncated?: boolean;
  scheduled_at: string | null;
  /// When the latest attempt began: the time a worker claimed it. Null until
  /// one does, and on a task none does (a gate, a sensor, a cache hit);
  /// absent from an older API.
  started_at?: string | null;
  finished_at: string | null;
  /// When a `running` task was asked to stop (its run was cancelled or
  /// passed its deadline while a worker held it). It is `cancelled` once its
  /// work is gone. Null on every other row; absent from an older API.
  stop_requested_at?: string | null;
  /// Why a parked task is parked — at most one is set. Every park form (time /
  /// HTTP / dataset sensor, sub-workflow trigger) keeps the row `running` with
  /// no lease, so without these a parked task and a hung one look identical.
  wake_at: string | null;
  wait_url: string | null;
  wait_dataset: string | null;
  sub_run_id: string | null;
  /// Scheduling metadata: the named pool the task drew a slot from (#21), its
  /// dispatch priority (#25), and whether it was served from the memoization
  /// store rather than executed (#22) — which explains a 0s success.
  pool: string | null;
  priority: number;
  cache_hit: boolean;
  /// Approval gate decision: who resolved it (`timeout` when the sweep did) and why.
  decided_by?: string | null;
  decision_comment?: string | null;
  /// Why a `ready` task is not being dispatched: the executor handed it back
  /// unstarted (a full Kubernetes namespace ResourceQuota, the network
  /// sentinel, or the executor's API: the refusal begins with which, read by
  /// `queuedOn`), so it is back in the queue with no attempt consumed. When
  /// the wait began, the last refusal, and the refusals so far — set only
  /// while the task waits.
  quota_wait_since?: string | null;
  quota_wait_detail?: string | null;
  quota_waits?: number;
}

/// A dataset in the registry: current state plus who consumes it.
export interface Dataset {
  uri: string;
  updated_at: string;
  last_run_id: string | null;
  last_task: string | null;
  updates: number;
  /// Workflows subscribed via `on_datasets:` — the runs this dataset wakes.
  consumers: string[];
}

/// One entry of the append-only lineage ledger.
export interface DatasetEvent {
  id: number;
  uri: string;
  workflow: string | null;
  run_id: string | null;
  task_id: string | null;
  task_name: string | null;
  source: string;
  at: string;
}

export interface RunDetail {
  /// What a human decided about this run — see RunSummary.triage_state.
  triage_state?: "acknowledged" | "resolved" | "ignored";
  triage_note?: string;
  triaged_at?: string;
  triaged_by?: string;
  /// Clock confidence at record time — see RunSummary.clock_confidence.
  clock_confidence?: "synced" | "drifted" | "unknown" | null;
  clock_offset_ms?: number | null;
  clock_source?: string | null;
  id: string;
  definition_id: string;
  status: RunStatus;
  input: string | null;
  output: string | null;
  created_at: string;
  finished_at: string | null;
  /// Workflow/DAG name for the header + backlink; null for legacy rows.
  name: string | null;
  /// Set while a `running` run is being stopped: what it will end as, and
  /// when it was asked. Absent from an API older than the stop request.
  stopping_as?: StoppingAs | null;
  stop_requested_at?: string | null;
  /// When a run that arrived at a full `max_active_runs` began to wait
  /// (`when_full`), and when it was let in. With the first and not the
  /// second it waits, and has started nothing. Absent from an API older
  /// than the queue.
  queued_at?: string | null;
  admitted_at?: string | null;
  /// The run's team — see RunSummary.team.
  team?: string;
  trigger_kind: TriggerKind;
  /// What the run was started for, when its submitter said; absent from an
  /// API older than the record.
  trigger?: RunTrigger | null;
  tasks: TaskRow[];
}

export interface GraphNode {
  id: string;
  name: string;
  status: TaskStatus;
  attempt: number;
  scheduled_at: string | null;
  finished_at: string | null;
  /// Park reason, if any — a parked node is `running` forever until the thing it
  /// waits on happens, which on a graph is indistinguishable from a stuck task.
  wake_at: string | null;
  wait_url: string | null;
  wait_dataset: string | null;
  sub_run_id: string | null;
  /// Resolved from the memoization store instead of executed (#22).
  cache_hit: boolean;
  /// Hand-back wait, if any — set only while a `ready` node is back in the
  /// queue because the executor handed it back unstarted (quota, network
  /// sentinel or executor API; the refusal says which).
  quota_wait_since?: string | null;
  quota_wait_detail?: string | null;
}

export interface GraphEdge {
  source: string;
  target: string;
}

export interface GraphResponse {
  nodes: GraphNode[];
  edges: GraphEdge[];
}

/// Level the API inferred from a log line's head. Best-effort — task output is
/// whatever the command printed, so `plain` is the common case.
export type LogLevel = "error" | "warn" | "info" | "debug" | "trace" | "plain";

/// One line of a filtered log view (see crates/dagron-api/src/routes/logs.rs).
export interface LogLine {
  /// 1-based line number in the task's *unfiltered* output, so a filtered line
  /// can still be located in the raw log.
  n: number;
  level: LogLevel;
  /// The RFC3339 stamp the line itself carried, parsed off the front and
  /// removed from `text` (so filters match the message). Absent for ordinary
  /// output — fall back to the owning task's `started_at`.
  ts?: string;
  text: string;
  /// False for a neighbour kept only by `context=N` — rendered dimmed.
  matched: boolean;
}

/// A merged workflow-log line, attributed to the task that printed it.
export interface RunLogLine extends LogLine {
  task_id: string;
  task: string;
  attempt: number;
  /// Where the line starts in its task's whole log, in characters: with
  /// `task_id` and `attempt`, a key that holds as the log grows. `n` counts
  /// from the task's `offset` for a cut task, which moves on as it grows.
  /// Absent for the end of a log the log store keeps, and from an older API.
  at?: number;
}

/// Per-task rollup returned with the workflow log view: every task in the run,
/// selected or not, so the task picker needs no second request.
export interface RunLogTask {
  id: string;
  name: string;
  status: TaskStatus;
  attempt: number;
  /// Inside the request's task/status scope.
  selected: boolean;
  /// Raw line count (0 for an unselected task — its output isn't read).
  total: number;
  /// Lines the filter matched in this task.
  matched: number;
  /// This task's log was read from past its start: only its end (at most
  /// 1 Mi characters, from a line's start) is in the view, and its lines' `n`
  /// count from `offset`. Absent from an older API.
  cut?: boolean;
  /// Where the read began and the whole log's length, in characters, as the
  /// task view has them. Absent for an unselected task and for the end of a
  /// log the log store keeps.
  offset?: number;
  size?: number;
  /// When the task started/finished (RFC3339). Most output carries no time of
  /// its own, so this window bounds every line the task printed — and is as
  /// tight as the task was short.
  started_at?: string;
  finished_at?: string;
}

/// GET /api/runs/:id/logs — the whole run's output as one filtered stream.
export interface RunLogs {
  run_id: string;
  tasks: RunLogTask[];
  lines: RunLogLine[];
  /// Raw lines across the selected tasks.
  total: number;
  /// Lines matched across the selected tasks, *before* the line cap.
  matched: number;
  /// True when the line cap dropped lines that matched.
  truncated: boolean;
  /// True when any selected task's log was read from past its start (its
  /// `cut`). Absent from an older API.
  cut?: boolean;
  /// True once every selected task is terminal: the view is final.
  eof: boolean;
  /// Whether any filter was in effect (an unfiltered view still caps).
  filtered: boolean;
  /// Effective line cap, echoed so the UI can offer "raise the limit".
  limit: number;
}

export interface TaskLogs {
  task_id: string;
  name: string;
  status: TaskStatus;
  /// When the task started/finished (RFC3339). A line with no `ts` of its own
  /// was printed somewhere inside this window.
  started_at?: string;
  finished_at?: string;
  /// The task's attempts so far, counted through its life: a rerun or a clear
  /// does not set it back.
  attempt: number;
  /// How many attempts are behind the one shown. Not `attempt - 1` for a task
  /// a rerun put back that has not started again. Absent from the engine's
  /// own API and from a dagron-api older than the field.
  earlier_attempts?: number;
  output: string | null;
  /// Char offset this response starts at (tail metadata, see routes/logs.rs).
  offset: number;
  /// Resume point for the next tail poll — the full output's char length,
  /// or with `?window=`, where the window ended. Always counted on the *raw*
  /// text, so a filter can't desync tailing.
  next_offset: number;
  /// The whole output's length in characters; absent from an older API.
  size?: number;
  /// True once the task is terminal: no more output will arrive.
  eof: boolean;
  /// Filtered lines; absent when no filter was requested.
  lines?: LogLine[];
  /// Raw lines in the slice this response covers.
  total: number;
  /// Lines the filter matched in that slice, before the line cap.
  matched: number;
  truncated: boolean;
  filtered: boolean;
}

/// One superseded attempt of a task — a `repeat:` iteration whose `until` had
/// not held yet, or an attempt that failed and was retried.
///
/// These used to be unreadable: `task_runs.output` is a single column that
/// every attempt overwrites, so the log showed one pass of a loop and one
/// attempt of a retry. They are now retained as a bounded tail — see
/// `docs/ITERATION-LOGS.md` for why it is a tail and not the whole thing.
export interface TaskAttemptLog {
  /// 1-based, the same counter `TaskLogs.attempt` reports.
  attempt: number;
  /// `iteration` — a loop pass — or `failed`, an attempt that errored and a
  /// worker retried. `rerun`, `retry` or `clear`: an attempt a person
  /// replaced, by that; `status` then says how it had ended.
  reason: "iteration" | "failed" | "rerun" | "retry" | "clear";
  /// How a replaced attempt had ended: failed, cancelled, succeeded, skipped.
  status?: string;
  /// When a replaced attempt was queued.
  scheduled_at?: string;
  output: string;
  /// Output was dropped to fit the retention cap. Distinct from `truncated`,
  /// which is the *filter's* line cap on this response.
  retention_truncated: boolean;
  finished_at: string;
  lines?: LogLine[];
  total: number;
  matched: number;
  truncated: boolean;
}

/// GET /api/runs/:id/tasks/:tid/attempts — the iterations the log view can't show.
export interface TaskAttempts {
  task_id: string;
  name: string;
  /// The attempt on the task row. Deliberately *not* in `attempts`: its output
  /// is in `task_runs.output`, whole, and the log pane above already shows it.
  current_attempt: number;
  /// Oldest first.
  attempts: TaskAttemptLog[];
  /// The history does not start at attempt 1 — earlier attempts existed and
  /// are not here, either because the retention window dropped them or because
  /// the response hit its read cap. A history that silently starts at
  /// iteration 51 would be a lie either way.
  evicted: boolean;
  filtered: boolean;
}

/// SSE event payload from GET /api/runs/:id/stream (one run) and
/// GET /api/events/stream (account-wide, feeds the list pages' live mode).
export interface TaskEvent {
  run_id: string;
}

export interface StatusCount {
  status: string;
  count: number;
}

export interface MetricsResponse {
  runs_by_status: StatusCount[];
  tasks_by_status: StatusCount[];
  dead_letters: number;
  /// How old the counts of the finished statuses are, in seconds: they are
  /// read less often than the rest (DAGRON_METRICS_HISTORY_CACHE_SECS).
  history_age_secs: number;
}

export interface DeadLetter {
  id: string;
  payload: string;
  error: string;
  source: string;
  failures: number;
  first_seen_at: string;
  last_error_at: string;
}

export interface WorkflowSummary {
  id: string;
  name: string;
  created_at: string;
  updated_at: string;
}

export interface Workflow extends WorkflowSummary {
  spec: string;
  description: string | null;
  /// Lifecycle: active / paused / retired.
  state?: WorkflowState;
  /// Current definition version; the history is /workflows/{id}/versions.
  version?: number;
  tags?: string[];
  /// The spec's `parameters:` defaults.
  parameters?: Record<string, string>;
  /// The spec's `param_schema:`, enforced when a run is triggered.
  param_schema?: Record<string, ParamRule>;
}

export interface ParamRule {
  required?: boolean;
  enum?: string[];
  /// Must match the whole value.
  pattern?: string;
  description?: string;
}

/// One entry in a workflow's definition history. Append-only: an edit adds a
/// version, it never rewrites one.
/// One distinct spec and the runs created from it — `GET /api/runs/specs`.
/// Grouped by content server-side because every run snapshots its own
/// definition row, so N runs of an unedited workflow are N copies of one spec.
export interface RunSpecGroup {
  yaml: string;
  name: string | null;
  /// The requested runs that ran this exact spec, in the order asked for.
  run_ids: string[];
}

export interface WorkflowVersion {
  id: string;
  version: number;
  name: string;
  spec: string;
  created_at: string;
  created_by?: string;
}

/// Workflow lifecycle. `paused` and `retired` both refuse to run and neither
/// touches the workflow's schedules — that is the difference from deleting,
/// which cascades them away.
export type WorkflowState = "active" | "paused" | "retired";

/// Enriched Workflows-list row (definition + schedule + recent-run digest).
export interface WorkflowRow {
  /// Lifecycle state of the workflow itself — not `paused`, which is about a
  /// single schedule being disabled.
  state?: WorkflowState;
  id: string;
  name: string;
  description: string | null;
  /// `ci` is a pipeline a CI service compiled from a repository: listed only
  /// when asked for, and not a stored workflow. Its `id` is no workflow's, its
  /// description is the repository, and nothing about it is changed here.
  source: "git" | "manual" | "ci";
  created_at: string;
  updated_at: string;
  schedule_id: string | null;
  cron_expr: string | null;
  next_fire_at: string | null;
  paused: boolean;
  has_schedule: boolean;
  last_status: RunStatus | null;
  last_at: string | null;
  history: TaskStatus[];
  success_rate: number | null;
  run_count: number;
  /** Organizational labels declared in the spec (#26). */
  tags: string[];
}

export interface Schedule {
  id: string;
  workflow_id: string;
  workflow_name: string;
  cron_expr: string;
  /// IANA timezone the cron is evaluated in (default "UTC").
  timezone: string;
  /// Per-fire `when:` gate expression; null = always fire.
  when_expr: string | null;
  /// `stopStrategy` auto-stop expression; null = never auto-stop.
  stop_expr: string | null;
  /// Set when the stopStrategy tripped (read-only).
  stopped_at: string | null;
  stop_reason: string | null;
  enabled: boolean;
  catchup: boolean;
  catchup_window_secs: number | null;
  catchup_max_runs: number | null;
  next_fire_at: string | null;
  last_fired_at: string | null;
  created_at: string;
  updated_at: string;
}

/// Optional fields accepted by create/update schedule.
export interface ScheduleOptions {
  timezone?: string;
  when_expr?: string;
  stop_expr?: string;
  enabled?: boolean;
  catchup?: boolean;
  catchup_window_secs?: number | null;
  catchup_max_runs?: number | null;
}

// ── wired-backend types (approvals, backfills, archive, health, admin) ───────

export interface PendingApproval {
  /// The action intent whose apply run's gate this is: its plan, blast radius
  /// and decision are read there (`/actions/detail?id=`). `null` for any other gate.
  intent_id: string | null;
  run_id: string;
  task_id: string;
  task_name: string;
  workflow_name: string | null;
  since: string | null;
  /// The workflow author's note to the approver (`approval_message`).
  message: string | null;
  /// Artifacts to review before deciding (`approval_show`); `url` is an API path.
  /// `bound` ones are pinned by `binds`: approving sends back their `sha256`.
  show: { path: string; url: string; bound: boolean; sha256: string | null }[];
  /// Who may decide (`approvers`); empty means anyone signed in.
  approvers: string[];
  /// Whoever started the run may not approve it (`not_triggerer`).
  not_triggerer: boolean;
  /// Whether the caller may approve / reject this gate (server-computed).
  can_approve: boolean;
  can_reject: boolean;
}

/// An action intent's state (docs/API.md, `GET /api/actions/intents/{id}`).
export type IntentState =
  | "proposed"
  | "planned"
  | "denied"
  | "awaiting_execute"
  | "awaiting_approval"
  | "rejected"
  | "approval_timeout"
  | "applying"
  | "verifying"
  | "recovering"
  | "succeeded"
  | "rolled_back"
  | "rollback_failed"
  | "refused"
  | "withdrawn";

/// What the caller may ask of an intent now, as its routes answer it: the
/// console's buttons follow this, never rules of their own.
export interface IntentMay {
  withdraw: boolean;
  execute: boolean;
  rollback: boolean;
  confirm_stopped: boolean;
}

/// An intent's decision: the policy's verdict on its plan, and its gate.
export interface IntentDecision {
  decision: string;
  plan_digest: string;
  reasons: unknown;
  approvers: string[];
  approval_timeout_secs: number | null;
  policy: string;
  policy_digest: string | null;
  decided_at: string;
}

/// `GET /api/actions/intents/{id}` (with `may`), and each of the list's.
export interface ActionIntent {
  intent_id: string;
  state: IntentState;
  workflow: { id: string; name: string; version: number; spec_sha256: string };
  class: string;
  target: string;
  inputs: Record<string, string> | null;
  reason: string;
  incident: string | null;
  proposed_by: string;
  plan_run: string;
  plan_digest: string | null;
  plan_expires_at: string;
  apply_run: string | null;
  executed_by: string | null;
  executed_at: string | null;
  refusal: unknown;
  verdict: unknown;
  kind: "change" | "rollback";
  rolls_back: string | null;
  recover_run: string | null;
  decision: IntentDecision | null;
  created_at: string | null;
  updated_at: string | null;
  /// Only on `GET …/intents/{id}`.
  may?: IntentMay;
  /// In the list, one whose stored record does not read: shown by what does.
  corrupt?: boolean;
}

/// `GET /api/actions/intents`: a page, newest first.
export interface IntentPage {
  intents: ActionIntent[];
  next: string | null;
}

/// One target's quarantine (`GET /api/actions/quarantine`, an admin's).
export interface QuarantineRow {
  target: string;
  intent_id: string;
  reason: { code?: string; message?: string } | null;
  quarantined_at: string;
  cleared_by: string | null;
  cleared_at: string | null;
  clear_reason: string | null;
  revision: number;
}

export type BackfillStatus = "running" | "completed" | "cancelled";

export interface BackfillView {
  id: string;
  schedule_id: string;
  cron_expr: string;
  timezone: string;
  range_from: string;
  range_to: string;
  cursor: string;
  status: BackfillStatus;
  max_runs: number;
  requested: number;
  fired: number;
  created_at: string;
  updated_at: string;
}

export interface ArchivedRunSummary {
  run_id: string;
  name: string;
  status: string;
  created_at: string | null;
  finished_at: string | null;
  archived_at: string;
  compacted_at: string | null;
  parquet_path: string | null;
}

/// `dagron.run-archive.v1` document served by GET /api/archive/runs/:id.
export interface ArchivedRunDoc {
  format: string;
  run: {
    id: string;
    status: string;
    created_at?: string | null;
    finished_at?: string | null;
    output?: string | null;
  };
  definition?: { name?: string | null; spec?: string | null } | null;
  tasks?: Array<{
    id: string;
    name: string;
    status: string;
    attempt?: number;
    output?: string | null;
    scheduled_at?: string | null;
    finished_at?: string | null;
  }>;
  index: ArchivedRunSummary;
}

export interface HealthResponse {
  api: string;
  /// Build edition: "oss" | "enterprise" — gates enterprise-only screens
  /// (audit log, viewer role) in the chrome.
  edition: string;
  db: string;
  scheduler_leader: boolean;
  leader_holder: string | null;
  active_runs: number;
  awaiting_approvals: number;
  dead_letters: number;
}

export interface DayBucket {
  day: string;
  succeeded: number;
  failed: number;
  cancelled: number;
  active: number;
  avg_duration_secs: number | null;
  max_duration_secs: number | null;
}

/// A personal access token as the API returns it — prefix only, never the
/// secret. The plaintext exists exactly once, in the CreatedToken below.
export interface ApiToken {
  id: string;
  name: string;
  /// The cleartext head, e.g. `dgp_D-5E8bxXpY` — enough to match a token
  /// against the one you copied, useless as a credential.
  prefix: string;
  created_at: string;
  expires_at?: string;
  last_used_at?: string;
  revoked_at?: string;
}

/// The one response that carries the secret. Shown once and never retrievable:
/// only its hash is stored.
export interface CreatedToken {
  id: string;
  name: string;
  prefix: string;
  token: string;
  expires_at?: string;
}

export interface UserView {
  id: string;
  email: string;
  name: string;
  groups: string[];
  created_at: string;
}

export interface AuditEntry {
  id: string;
  at: string;
  user_email: string;
  method: string;
  path: string;
  status: number;
}

/// Notification event names accepted by both the notify spec and the global
/// defaults' `on` lists.
export type NotifyEvent = "succeeded" | "failed" | "cancelled" | "deadline_exceeded";

/// Instance-wide notification defaults (Settings → Notifications). Empty `on`
/// lists mean each target's built-in default: Slack = incidents only, webhook =
/// every event. The engine applies these to every run on top of any
/// per-workflow `notify:` block.
export interface NotificationSettings {
  slack_enabled: boolean;
  slack_webhook_url: string;
  slack_on: NotifyEvent[];
  webhook_enabled: boolean;
  webhook_url: string;
  webhook_on: NotifyEvent[];
}

export interface NotifyTestResult {
  slack: string;
  webhook: string;
}

// ── environments (variable sets + write-only secrets) ────────────────────────

export interface EnvironmentView {
  id: string;
  name: string;
  description: string | null;
  /// Plain variables, templatable as {{ env.NAME }} in workflow specs.
  variables: Record<string, string>;
  /// Secret names only — values are write-only by design.
  secret_names: string[];
  /// Whether the server can store secrets (DAGRON_ENV_SECRET_KEY configured).
  secrets_configured: boolean;
  created_at: string;
  updated_at: string;
}

// ── global search (⌘K palette) ───────────────────────────────────────────────

export interface SearchWorkflowHit {
  id: string;
  name: string;
  description: string | null;
}

export interface SearchRunHit {
  id: string;
  name: string | null;
  status: string;
  created_at: string;
}

export interface SearchScheduleHit {
  id: string;
  workflow_id: string;
  workflow_name: string;
  cron_expr: string;
  enabled: number;
}

export interface SearchResponse {
  query: string;
  workflows: SearchWorkflowHit[];
  runs: SearchRunHit[];
  schedules: SearchScheduleHit[];
}

// ── fleet link (enterprise routes; this build signposts) ────────────────────

/// The offline licence as this API verified it. `present && !valid` is the case
/// that stops the control plane at start — `error` says why.
export interface LicenceState {
  present: boolean;
  valid: boolean;
  /// "env" | "file" | "none"
  source: string;
  required: boolean;
  error?: string;
  subject?: string;
  plan?: string;
  /// `-1` means unlimited, the licence's own spelling.
  max_workspaces?: number;
  max_tasks_per_day?: number;
  max_concurrent_runs?: number;
  max_units?: number;
  iat?: number;
  exp?: number;
}

export interface LinkState {
  edition: string;
  fleet: {
    /// `DAGRON_FLEET_URL` is set in this instance's environment.
    configured: boolean;
    url: string | null;
    host: string | null;
    token_set: boolean;
    /// Outbox evidence: is anything actually leaving? Null when the table is unreadable.
    outbox: { pending: number; dead: number; last_delivered_at: string | null } | null;
  };
  licence: LicenceState;
  /// A suggestion for the serial field (pod/host name); never a decision.
  serial_hint: string;
}

export interface EnrolInput {
  control_plane_url: string;
  join_token: string;
  serial: string;
  labels?: Record<string, string>;
}

/// The unit credential, returned exactly once, with the configuration to apply
/// rendered in the three shapes an operator actually writes it down in.
///
/// The *open* half of the shape: what any build can describe. The tenancy
/// identity a control plane stamps on a unit is not here — no open build ever
/// sees it (`POST /api/link/enrol` answers `403` without the `enterprise`
/// feature), and this file ships to the public repo. The enterprise console
/// widens the shape on its own side, which is why `enrolUnit` is generic in
/// its result rather than asserting one here.
export interface EnrolResult {
  unit_id: string | null;
  workspace_id: string | null;
  serial: string;
  re_enrolled: boolean;
  control_plane_url: string;
  token: string;
  config: { env: string; helm_values: string; systemd: string };
}

// ── state plans (dagron-state) ───────────────────────────────────────────────
/// One model's line in a state-plan explanation. `model` is the name the planner
/// knows; `task` is the sanitized name it becomes in the run, and the two differ
/// whenever a model name carries characters a dagron task name cannot.
export interface StateExplainRow {
  model: string;
  task: string;
  reason: "directly_changed" | "downstream";
  because_of: string | null;
  via_columns: string[];
  unit: string;
  depends_on: string[];
  /// What the rebuild does to the relation, e.g. "insert_overwrite over 2
  /// partitions on `dt`". Absent when the plan declares nothing (contract v3).
  writes?: string;
  /// Why the planner widened the declared write, when it did — a warning: two
  /// partitions became the whole table.
  widened?: string;
  /// The dialect the planner rendered this model's SQL for, and how many
  /// statements that is (contract v4).
  sql_dialect?: string;
  sql_statements?: number;
  /// The statements are not all-or-nothing: a run that fails part-way leaves
  /// the relation half-written until it is rerun. Absent means atomic.
  non_atomic?: boolean;
  /// Where this model is shown in the plan, when the envelope says where the plan
  /// is (`dagron-state envelope --links`): what its task carries as
  /// `FRESHET_PLAN_URL`. Absent otherwise.
  link?: string;
}

/// The rendered explanation of a state plan. `markdown` and `mermaid` are for
/// pasting into a pull request; `rows` is what the console lays out itself.
export interface StateExplanation {
  summary: string;
  markdown: string;
  mermaid: string;
  rows: StateExplainRow[];
  /// Where the plan is shown, when the envelope says (`options.links.url`).
  plan_url?: string;
  /// Where the plan came from, as its envelope said (`dagron-state envelope`).
  provenance?: {
    kind: "plan" | "restate";
    target?: string;
    repo?: string;
    commit?: string;
    ci_run?: string;
  };
  /// The planner made the plan with no committed state to diff against, so every
  /// model rebuilds (contract `planner-embed/6`). Absent on a warm plan.
  cold?: boolean;
  /// The planner's own warnings (contract `planner-embed/8`): a table a model
  /// reads that is one edit from a model or source, most likely a typo. The model
  /// named can be missing from `rows`, which is why they are shown first. Absent
  /// when there are none.
  warnings?: {
    code: string;
    /// The sentence to show, with names in backticks.
    message: string;
    /// `undeclared_table`'s: the model, the table its SQL names, and the names one
    /// edit from it. Another kind may leave them out.
    model?: string;
    table?: string;
    candidates?: string[];
  }[];
}

/// A compiled-but-unsubmitted state plan.
export interface StateCompiled {
  yaml: string;
  model_count: number;
  models: string[];
}

/// A state plan that became a run.
export interface StateSubmitted {
  run_id: string;
  model_count: number;
  models: string[];
}

/// A repository that runs came from, as their trigger records name it
/// (`GET /api/runs/sources`).
export interface RunSource {
  /// `host/owner/name`: what narrows a run list, and a ref list, to it.
  repo: string;
  runs: number;
  last_run_at: string;
}

/// One run of an event, as a repository's ref lists it.
export interface RefRun {
  id: string;
  /// The workflow's name: a CI pipeline's.
  name: string | null;
  status: RunStatus;
  created_at: string;
  finished_at: string | null;
  stopping_as?: StoppingAs | null;
  queued_at?: string | null;
  admitted_at?: string | null;
}

/// One of a repository's refs, with the runs for its latest commit
/// (`GET /api/runs/refs`): the latest run of each workflow for the commit
/// of the latest run on the ref.
export interface RefRuns {
  ref: string;
  /// The pull request's number, where the ref is one's.
  pr: number | null;
  sha: string | null;
  /// Who caused the latest run's event at its source.
  actor: string | null;
  /// The latest run's event, by its id at its source: what narrows a run
  /// list to that event's runs.
  event_id: string | null;
  /// When the latest run was made.
  at: string;
  runs: RefRun[];
}
