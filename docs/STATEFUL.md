# Stateful jobs: which pattern

A dagron run is finite and its tasks keep nothing between runs. A job that
needs to remember something from one run to the next (how far it has read,
which window it is on, what was said last) keeps that state in one of five
places. This page names the five, says what each costs, and says which to
choose. The pages it draws on keep the detail:
[STREAMING.md](STREAMING.md), [DATASETS.md](DATASETS.md),
[BACKFILL_USECASES.md](BACKFILL_USECASES.md),
[STATE_PLAN_USECASES.md](STATE_PLAN_USECASES.md),
[AI_WORKLOADS.md](AI_WORKLOADS.md) and [AGENTS.md](AGENTS.md).

| Pattern | The state is | dagron keeps it | Choose it for |
|---|---|---|---|
| [Window](#window) | the run's logical time, `{{ scheduled_time }}` / `{{ ds }}` | yes: the schedule, and one run per slot | anything that can be cut by time: daily loads, hourly aggregates, a minute's micro-batch |
| [Cursor](#cursor) | a position to read on from: a watermark, an offset, a connector's state | only for an Airbyte connector's `state:` file | an incremental extract whose source cannot be cut by time, or reads too much when it is |
| [Batch source](#batch-source) | a stream's committed offset | yes: `source_offsets`, committed with the run (for MQTT, only with `MQTT_POSITION_FIELD`) | events arriving on their own: a file or pipe of lines, an MQTT topic |
| [Long-running task](#long-running-task-and-services) | the task's own memory, and its checkpoints | the checkpoint pointer, across one task's retries | work that is long by nature (a training job, a soak); not, as a first choice, a consumer |
| [Conversation](#conversation) | a JSON state document, an inbox and a step journal, under a key | yes | something that waits on people or agents across many turns: a ticket, an approval, an agent |

Not here, said once: windowed joins and stateful operators over a live
stream. A run is a micro-batch, not a dataflow; Flink and its peers do that,
and dagron schedules around them.

## Delivery, for all five

Run **creation** is exactly once wherever dagron keeps the position: a
stream line's offset commits in the same transaction as the run it becomes,
and so does an MQTT message's id where `MQTT_POSITION_FIELD` names one
(without it, MQTT is at least once: a redelivered message is a second run); a
schedule slot is claimed once in a ledger, so a backfill and a catch-up never
both run it; a submit with an `Idempotency-Key` returns the run it made the
first time. A task's **effects** are at least once: a task killed after its
write and before its success runs again. So every pattern below writes so
that doing it twice is doing it once.

The one way dagron gives a task to make an effect once is
`DAGRON_IDEMPOTENCY_KEY`, in every task's environment: `<run id>:<task
id>:<attempt>`. It is the same when a lost worker's task is handed out again
(a runner or an engine that died, a lease that lapsed) and new for each retry
and each rerun, so the far side, or the task's own ledger, keyed by it makes
an attempt's effect once however often its worker is lost. Where an effect
must be once for the task whatever its retries, key it by `DAGRON_RUN_ID` and
`DAGRON_TASK_ID` alone. Then, by the shape of the write:

- overwrite a window's output (`…/ds={{ ds }}/…`, a temporary file and a
  rename, `INSERT OVERWRITE` of the partition);
- upsert by a natural key, or keep a ledger of keys applied
  ([example 05](../examples/streaming/README.md)), or pass
  `DAGRON_IDEMPOTENCY_KEY` as the far side's own idempotency key (a payment
  API's, a queue's deduplication id);
- in a conversation, pass `ctx.idempotency_key` to the far side
  ([AGENTS.md](AGENTS.md)).

## Window

The run's logical time is its state, and the schedule keeps it. Cron and
schedule fires, backfills and catch-ups all bind `{{ scheduled_time }}`,
`{{ ds }}` (the UTC day) and `{{ ds_nodash }}` the same way, so a replay of
March writes March's partitions, not today's
([DATASETS.md](DATASETS.md#partitioning-a-dataset-uri-by-the-fires-date)).

```yaml
name: orders-daily
tasks:
  - name: export
    command: ["dagron-step-sql"]
    env:
      - { name: SQL_ENGINE,    value: postgres }
      - { name: SQL_DSN,       value: "postgres://etl@shop-db:5432/shop" }
      - { name: SQL_MODE,      value: export }
      - { name: SQL_STATEMENT, value: "SELECT * FROM orders WHERE updated_at >= date '{{ ds }}' AND updated_at < date '{{ ds }}' + 1" }
      - { name: SQL_OUTPUT,    value: "s3://lake/raw/orders/ds={{ ds }}/orders.parquet" }
```

`{{ ds }}` is spliced into the statement as text. Hold it to a date in the
workflow, as [dagron-step-sql](../crates/dagron-step-sql/README.md) shows (with
the password from a secret), and never splice a parameter a caller can set
freely into SQL this way.

What dagron does for a window, by name in
[BACKFILL_USECASES.md](BACKFILL_USECASES.md#mechanism-cheat-sheet):

- a missed window is a **backfill** (M1, by hand over `[from, to]`) or a
  **catch-up** (M2, `catchup` on the schedule with `AUTO_BACKFILL=1`);
- a failed window is a **rerun** (M4) of the failed part only;
- one slot is one run, however many ask for it (M6);
- a wide backfill waits its turn at `MAX_INFLIGHT_RUNS` (M7).

A window down to the minute is a micro-batch:
[example 04](../examples/streaming/README.md) aggregates the 60 seconds that
end at `{{ scheduled_time }}`, every minute.

**Late data.** A window that closes before its data lands is run again for
its slot (M1) once the data is in, or scheduled later in the first place
([DE-9](BACKFILL_USECASES.md#de-9--late-arriving-data-lands-hours-after-the-partition-closes)).

**Choose a window first.** It needs no state of yours, a replay is a
backfill, and two runs of one window cannot both happen. Leave it only when
the source cannot be cut by time, or reading a whole window each time costs
too much.

## Cursor

The state is a position (a watermark column's last value, an offset, a page
token) that the next run reads on from.

**What dagron keeps today: an Airbyte connector's `state:`.** A connector
step given `with: state:` (a path or a URL) reads an `incremental` stream
from where the last run left it, and writes the source's last state back
when the run's output lands; a state it fails to write fails the run
([dagron-step-connector](../crates/dagron-step-connector/README.md)). The
same page has the rules: **one run at a time per state file**, since two
runs of it at once both read the same state and the later save wins (rows
read twice, none lost); and a re-run into an output the state already landed
is refused, so reading a window again means putting the old state back.

`dagron-step-sql export` and `dagron-step-http` keep no cursor: give them a
window (`{{ ds }}` in the query, `updated_since: "{{ ds }}"` in the request)
and they are a [window](#window) instead. `paginate: cursor:` on an HTTP
extract walks one run's pages, nothing more.

**A cursor of your own** (a watermark table, a state file in a bucket) holds
if you keep three rules, the same three the planner's state keeps in
[STATE_PLAN_USECASES.md](STATE_PLAN_USECASES.md) (§0, DP-2, DP-5):

1. **Advance it only after the effect has landed**: in the run's last task,
   or after the run has `succeeded`. Advanced early, a failure loses rows;
   advanced late, a retry reads some twice, which idempotent writes absorb.
2. **One writer at a time**: `max_active_runs: 1` on the workflow, with
   `when_full: queue` so a second run waits instead of being refused. A
   schedule's or a backfill's fire waits for the slot too
   ([CONFIG.md](CONFIG.md), the workflow keys).
3. **Losing it is safe; moving it is a decision**: a lost cursor reads from
   the start; rewinding is a write you make on purpose and record.

## Batch source

The state is a stream's position, and dagron keeps it
([STREAMING.md](STREAMING.md)):

- `SOURCE=stream` follows an NDJSON file or a named pipe, a run per line. The
  line's offset commits in the same transaction as the run (or the dead
  letter) it accounts for, so a crash and a restart create no run twice; a
  line that does not parse is dead-lettered rather than wedging the stream.
  A directory of shards splits across engines, one consumer per shard.
- `SOURCE=mqtt` subscribes to a broker topic, a run per message, acked once
  the run is made. It is at least once unless `MQTT_POSITION_FIELD` names a
  monotonic id in the payload; then the id commits with the run, and a
  redelivered message is acked and skipped.

**One run per event.** There is no knob for "N events or T seconds per run"
in this build. For batches:

- have the producer write one line per batch (a file's name, a range of
  ids), and let the run read the batch; or
- land the events where they arrive, and run a [window](#window) over them
  (example 04).

Kafka, NATS, SQS and Redis are not sources in this build; selecting one is a
startup error ([STREAMING.md](STREAMING.md#source-kinds-this-build-does-not-have)).
A bridge that appends lines is one command
(`kcat -C -b broker -t orders -u > events.pipe`), and the offset dagron keeps
is then the pipe's, not the broker's. **Rewinding** is deleting the
`source_offsets` row, the authoritative cursor (the `.offset` file is only a
mirror).

## Long-running task, and `services:`

**A task may run for hours.** Workers renew a running task's lease while it
runs; a worker that dies stops renewing, and the task is dispatched again
elsewhere. A task that reports checkpoints is told on its next attempt where
it left off (`DAGRON_RESUME_FROM`) ([AI_WORKLOADS.md](AI_WORKLOADS.md)). The
state is the task's own, plus the checkpoint pointer, which lasts across one
task's attempts and not across runs.

That suits work that is long by nature. **It is not the first choice for a
consumer that never ends**: its position is its own to keep, a re-dispatch
replays from its last checkpoint, and every hour of it holds a worker slot.
Run the consumer where it belongs (beside the broker) and have it append
lines to a stream, or write what it consumes and let windows read it.

**`services:` is not a long-running service.** It starts containers beside
one task (a database for its tests, an emulator) and removes them when the
task ends, however it ends; each attempt gets its own
([HOWTO.md §10](HOWTO.md#10-a-container-beside-a-task-services)). It holds
no state between runs, and is no place for a consumer.

## Conversation

The state is a JSON document under a conversation's id and a key of yours
(`ticket-T-1`), with an inbox of events and a journal of the steps taken, and
dagron keeps all three ([AGENTS.md](AGENTS.md)). A Python handler reads and
writes `ctx.state`; a step it takes runs once per journal key, however often
the handler is woken; it can wait for an event or sleep durably, holding no
worker. A workflow reaches one with a task of `type: agent`, whose
`agent.key` (`"ticket-{{ ticket }}"`) keeps one conversation across every
run that names it.

Choose it when the job is many turns with waits between them: an approval, a
support ticket, an agent that is asked again later. It needs Postgres and the
Python worker; on SQLite the routes answer and nothing serves them. A
workflow that loops (`repeat: until`, a child run per turn) is the older
shape of the same thing ([LOOPS.md](LOOPS.md)).

## Choosing

```text
Can the work be cut by time?                     → window
   …and data lands late?                         → window, re-run its slot (M1)
Does an Airbyte source offer incremental?        → cursor: the connector's state:
Must it read on from a position, not a time?     → cursor of your own, three rules
Do events arrive on their own?                   → batch source (stream, mqtt)
   …from Kafka, NATS or SQS?                     → a bridge into a stream, or land
                                                   them and run a window
Is the work long by nature?                      → a long-running task, checkpointed
Does it wait on people or agents, turn by turn?  → conversation
Does a task need a database beside it?           → services:, for that task only
```

Whichever it is, write so that twice is once ([above](#delivery-for-all-five)).

## Not in this build

Each of these is planned; until it lands, the patterns above are the way:

- a key dagron gives each task, the same on every attempt, for the side its
  effects reach;
- a cursor dagron keeps for `dagron-step-sql` exports and `dagron-step-http`
  extracts, advanced in the transaction that records the run's success, with
  a lock so that a run holding a cursor excludes another and a backfill reads
  a range of its own;
- batch sources for Kafka and SQS, a batch of events per run;
- a recorded rewind command, in place of deleting a `source_offsets` row;
- a window that reopens by itself for a late event.
