// Starter workflows offered on the "New workflow" screen so a first-time user
// isn't faced with a blank editor. Each is a complete DAG spec, grouped by what
// it shows (`category`), one feature at a time. All but the "Steps" group run on
// the local executor (`dagron dev`) as written; a step task runs in its step's
// image, so it needs the Docker or Kubernetes executor.
//
// Every spec here is parsed by dagron's own parser in a test
// (crates/dagron-core/tests/ui_starters.rs), so a starter that stops being a
// valid workflow fails the build rather than the person who picked it.
// See docs/WORKFLOW_UI_GUIDE.md for the editor itself.

/// The groups the picker shows, in order.
export const STARTER_CATEGORIES = [
  "Basics",
  "Composition",
  "Control flow",
  "Reliability",
  "People and time",
  "Data",
  "Operations",
  "Steps",
] as const;

export type StarterCategory = (typeof STARTER_CATEGORIES)[number];

export interface Starter {
  id: string;
  /// The picker's group.
  category: StarterCategory;
  label: string;
  /// One-line description shown next to the option.
  description: string;
  /// The YAML spec loaded into the editor.
  spec: string;
}

export const STARTERS: Starter[] = [
  {
    id: "hello",
    category: "Basics",
    label: "Hello world",
    description: "A single task that prints a message — the smallest runnable workflow.",
    spec: `name: hello-world
tasks:
  - name: greet
    command: ["sh", "-c", "echo hello from dagron"]
`,
  },
  {
    id: "sequence",
    category: "Basics",
    label: "Two-step sequence",
    description: "prepare → process: the second task waits for the first.",
    spec: `name: my-workflow
tasks:
  - name: prepare
    command: ["sh", "-c", "echo prepare"]
  - name: process
    command: ["sh", "-c", "echo process"]
    depends_on: [prepare]
`,
  },
  {
    id: "diamond",
    category: "Basics",
    label: "Diamond (fan-out / fan-in)",
    description: "a → {b, c} → d: b and c run in parallel, d waits for both.",
    spec: `name: diamond
tasks:
  - name: a
    command: ["sh", "-c", "echo a"]
  - name: b
    command: ["sh", "-c", "echo b"]
    depends_on: [a]
  - name: c
    command: ["sh", "-c", "echo c"]
    depends_on: [a]
  - name: d
    command: ["sh", "-c", "echo d"]
    depends_on: [b, c]
    max_attempts: 3
    retry_delay_secs: 1
`,
  },
  {
    id: "etl-child",
    category: "Composition",
    label: "Reusable sub-workflow (etl)",
    description: "A build → process → publish pipeline meant to be chained from another workflow.",
    spec: `name: etl
tasks:
  - name: build
    command: ["sh", "-c", "echo build"]
  - name: process
    command: ["sh", "-c", "echo process"]
    depends_on: [build]
  - name: publish
    command: ["sh", "-c", "echo publish"]
    depends_on: [process]
`,
  },
  {
    id: "dag-of-dags",
    category: "Composition",
    label: "DAG of DAGs (template call)",
    description:
      "A reusable sub-DAG declared inline and called as one step — no second workflow to save first.",
    spec: `name: dag-of-dags

# A template is a reusable sub-DAG. Unlike \`workflow_ref\` (which chains another
# SAVED workflow), a template lives in this spec, so this example runs on its own.
templates:
  - name: etl
    tasks:
      - { name: build,   command: ["sh", "-c", "echo build"] }
      - { name: process, command: ["sh", "-c", "echo process"], depends_on: [build] }
      - { name: publish, command: ["sh", "-c", "echo publish"], depends_on: [process] }

tasks:
  - { name: prepare, command: ["sh", "-c", "echo prepare"] }
  # Expands to run-etl.build → run-etl.process → run-etl.publish when the run starts.
  - { name: run-etl, template: etl, depends_on: [prepare] }
  - { name: notify,  command: ["sh", "-c", "echo done"], depends_on: [run-etl] }
`,
  },
  {
    id: "chained",
    category: "Composition",
    label: "Chained workflows (calls etl)",
    description: "prepare → [runs the saved 'etl' workflow] → notify. Save the 'etl' starter first.",
    spec: `name: nightly
tasks:
  - name: prepare
    command: ["sh", "-c", "echo prepare"]
  # This step chains another SAVED workflow by name. Save the "etl" starter
  # first, then run this one — dagron inlines etl's tasks (build/process/publish)
  # right here when the run starts.
  - name: run-etl
    workflow_ref: etl
    depends_on: [prepare]
  - name: notify
    command: ["sh", "-c", "echo done"]
    depends_on: [run-etl]
`,
  },

  // ── Composition ──────────────────────────────────────────────────────────
  {
    id: "template-fanout",
    category: "Composition",
    label: "Template fan-out (with_items)",
    description: "One template called once per item: three shards processed in parallel.",
    spec: `name: fanout-map

# A template is a reusable sub-DAG; with_items calls it once per item, and
# {{ item }} is that call's item. Three calls run in parallel.
templates:
  - name: handler
    parameters: { shard: "0" }
    tasks:
      - { name: run, command: ["sh", "-c", "echo handling shard {{ shard }}"] }

tasks:
  - name: process
    template: handler
    with_items: ["alpha", "beta", "gamma"]
    arguments: { shard: "{{ item }}" }
  - name: report
    command: ["sh", "-c", "echo all shards done"]
    depends_on: [process]
`,
  },

  // ── Control flow ─────────────────────────────────────────────────────────
  {
    id: "parameters-when",
    category: "Control flow",
    label: "Parameters and conditions (when)",
    description: "Run parameters with defaults; a task runs only when its condition holds.",
    spec: `name: conditional-deploy

# Defaults for a manual run; override any of them when you start a run.
parameters:
  env: staging
  run_tests: "true"

tasks:
  - name: build
    command: ["sh", "-c", "echo building for {{ env }}"]
  - name: test
    when: "{{ run_tests }} == true"
    command: ["sh", "-c", "echo running tests"]
    depends_on: [build]
  # Skipped (not failed) unless env is prod.
  - name: deploy-prod
    when: "{{ env }} == prod"
    command: ["sh", "-c", "echo deploying to prod"]
    depends_on: [test]
  - name: deploy-staging
    when: "{{ env }} != prod"
    command: ["sh", "-c", "echo deploying to staging"]
    depends_on: [test]
`,
  },
  {
    id: "branch-on-output",
    category: "Control flow",
    label: "Branch on a task's output",
    description: "A check prints a value; the next task runs only if it says so.",
    spec: `name: branch-on-output

tasks:
  - name: check
    command: ["sh", "-c", "echo changes"]
  # A task's output is its last line of stdout.
  - name: apply
    when: "{{ tasks.check.output }} == changes"
    command: ["sh", "-c", "echo applying the changes"]
    depends_on: [check]
  - name: nothing-to-do
    when: "{{ tasks.check.output }} != changes"
    command: ["sh", "-c", "echo no changes"]
    depends_on: [check]
`,
  },
  {
    id: "runtime-fanout",
    category: "Control flow",
    label: "Fan-out from a task's output",
    description: "One task lists the work at run time; the next runs once per item it printed.",
    spec: `name: runtime-fanout

tasks:
  # Prints a JSON array; its items are known only once it has run.
  - name: discover
    command: ["sh", "-c", "echo '[\\"2026-01\\", \\"2026-02\\", \\"2026-03\\"]'"]
  - name: process
    command: ["sh", "-c", "echo processing partition {{ item }}"]
    depends_on: [discover]
    with_output_of: discover
    instance_key: "{{ item }}"
  - name: report
    command: ["sh", "-c", "echo all partitions done"]
    depends_on: [process]
`,
  },

  // ── Reliability ──────────────────────────────────────────────────────────
  {
    id: "retries-timeouts",
    category: "Reliability",
    label: "Retries and timeouts",
    description: "Defaults for every task, time limits, and a best-effort task the run carries on past.",
    spec: `name: retries-and-timeouts

# Applied to every task unless the task sets its own.
task_defaults:
  max_attempts: 3
  retry_delay_secs: 5
  retry_max_delay_secs: 60

# The whole run's time limit.
run_timeout_secs: 1800

tasks:
  - name: fetch
    command: ["sh", "-c", "echo fetching"]
    timeout_secs: 120
  # Best effort: its failure is recorded but does not fail the run.
  - name: optional-enrich
    command: ["sh", "-c", "echo enriching; exit 1"]
    allow_failure: true
    max_attempts: 1
    depends_on: [fetch]
  # A failed dependency skips a task unless its trigger_rule says otherwise:
  # all_done runs it once optional-enrich has finished, whatever its outcome.
  - name: load
    command: ["sh", "-c", "echo loading"]
    trigger_rule: all_done
    depends_on: [optional-enrich]
`,
  },
  {
    id: "failure-hooks",
    category: "Reliability",
    label: "Cleanup and failure hooks",
    description: "A cleanup that always runs, and a notifier that runs only when something failed.",
    spec: `name: with-hooks

tasks:
  - name: work
    command: ["sh", "-c", "echo working"]
  # all_done: runs once work has finished, whether it succeeded or failed.
  - name: cleanup
    trigger_rule: all_done
    command: ["sh", "-c", "echo removing temporary files"]
    depends_on: [work]
  # A hook needs no depends_on: on_failure runs once every other task is
  # finished and at least one failed; on_exit would run either way.
  - name: alert
    hook: on_failure
    allow_failure: true
    command: ["sh", "-c", "echo run $DAGRON_RUN_ID failed"]
`,
  },

  // ── People and time ──────────────────────────────────────────────────────
  {
    id: "approval-gate",
    category: "People and time",
    label: "Approval gate",
    description: "The run pauses for a person to approve before the deploy continues.",
    spec: `name: approve-then-deploy

tasks:
  - name: plan
    command: ["sh", "-c", "echo planned 3 changes"]
  # Waits in the console (Runs, then the run) for Approve or Reject.
  - name: review
    type: approval
    depends_on: [plan]
    approval_message: "Apply the planned changes?"
    approval_timeout_secs: 3600
    approval_on_timeout: reject
  - name: deploy
    command: ["sh", "-c", "echo deploying"]
    depends_on: [review]
`,
  },
  {
    id: "wait-sensor",
    category: "People and time",
    label: "Wait for a time or a URL",
    description: "Sensors that hold a task until a delay passes or an endpoint answers.",
    spec: `name: wait-then-run

tasks:
  # A sensor waits without holding a worker.
  - name: cool-down
    type: wait
    wait: { for: 30s }
  - name: wait-for-api
    type: wait
    wait: { url: "https://example.com/" }
    depends_on: [cool-down]
  - name: run
    command: ["sh", "-c", "echo the wait is over"]
    depends_on: [wait-for-api]
`,
  },

  // ── Data ─────────────────────────────────────────────────────────────────
  {
    id: "dataset-producer",
    category: "Data",
    label: "Produce a dataset",
    description: "A task declares the dataset it wrote; workflows that watch it start on their own.",
    spec: `name: orders-ingest

parameters:
  ds: "2026-11-21"

tasks:
  - name: ingest
    command: ["sh", "-c", "echo writing orders for {{ ds }}"]
    # Announced when the task succeeds: lineage, and a trigger for consumers.
    produces: ["s3://lake/raw/orders/{{ ds }}"]
`,
  },
  {
    id: "dataset-consumer",
    category: "Data",
    label: "Run when a dataset lands",
    description: "Starts by itself whenever a watched dataset is produced (save the producer too).",
    spec: `name: orders-report

# Runs whenever a task anywhere produces a matching dataset; no schedule.
on_datasets:
  - s3://lake/raw/orders

parameters:
  trigger_dataset: ""   # filled in with the dataset that started the run

tasks:
  - name: report
    command: ["sh", "-c", "echo building the report from {{ trigger_dataset }}"]
`,
  },
  {
    id: "cached-task",
    category: "Data",
    label: "Cache a task's result",
    description: "A costly task's output is reused for the same key instead of running again.",
    spec: `name: cached-lookup

parameters:
  day: "2026-11-21"

tasks:
  # A rerun with the same key reuses the recorded output for a day.
  - name: expensive_lookup
    command: ["sh", "-c", "echo looked up {{ day }}"]
    cache:
      key: "lookup-{{ day }}"
      max_age_secs: 86400
  # env_from hands an earlier task's last line to this one as a variable.
  - name: use_it
    command: ["sh", "-c", "echo got $LOOKUP"]
    env_from: [{ name: LOOKUP, task: expensive_lookup, read: last_line }]
    depends_on: [expensive_lookup]
`,
  },

  // ── Operations ───────────────────────────────────────────────────────────
  {
    id: "concurrency-sla",
    category: "Operations",
    label: "One at a time, with an SLA",
    description: "Runs queue behind each other, and the run alerts if it takes too long.",
    spec: `name: nightly-rollup

# One run at a time; a run that arrives while one is running waits its turn.
max_active_runs: 1
when_full: queue

# Soft deadline: the run is flagged late after 30 minutes, not stopped.
deadline: { in: 30m }

tags: [nightly, finance]

tasks:
  - name: rollup
    command: ["sh", "-c", "echo rolling up; sleep 5"]
  - name: publish
    command: ["sh", "-c", "echo published"]
    depends_on: [rollup]
`,
  },
  {
    id: "run-result",
    category: "Operations",
    label: "A run's result",
    description: "The run's output is one task's output, for callers and parent workflows.",
    spec: `name: score-model

# The run's output is this task's output (by default it is the last task's).
result_from: verdict

tasks:
  - name: evaluate
    command: ["sh", "-c", "echo 0.93"]
  - name: verdict
    command: ["sh", "-c", "echo pass"]
    depends_on: [evaluate]
  - name: archive
    command: ["sh", "-c", "echo archived"]
    depends_on: [verdict]
`,
  },

  // ── Steps (Docker or Kubernetes executor) ────────────────────────────────
  {
    id: "step-csv-clean",
    category: "Steps",
    label: "Clean a CSV (step: csv-clean)",
    description: "A declarative cleaning recipe instead of a script. Needs the Docker executor.",
    spec: `name: orders-clean

parameters:
  input: /data/samples/orders_clean/input.csv
  output: /data/out/orders_clean.csv

tasks:
  # A step task runs dagron's csv-clean image; with: is its whole config,
  # checked when the workflow is saved.
  - name: clean
    step: csv-clean
    with:
      input: "{{ input }}"
      output: "{{ output }}"
      recipe:
        version: 1
        steps:
          - rename: { Email: email }
          - transform: { "*": trim, email: lower }
          - filter: { id: not_null, email: "*@*.*" }
          - cast: { id: int, amount: decimal(2) }
          - dedupe: [id]
`,
  },
];
