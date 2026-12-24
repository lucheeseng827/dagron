# Agents and conversations

An **agent** in dagron is a handler of yours that keeps a conversation going:
it is sent messages, calls models and tools, starts workflow runs, sleeps and
waits, and survives being killed at any point without doing a recorded step
twice. dagron keeps the conversation (its inbox, its state and a journal of
every step the handler ran) and hands it to a worker of yours, as it hands a
task to a runner. This page is the reference for that, as dagron 0.12.0 has
it: conversations and their journal, the worker and `ctx.llm`, the
`type: agent` task, the agent registry and an agent's isolation floor, and the
routes and settings involved.

The contracts are in the code: `dagron_core::conversation`
([`conversation.rs`](../crates/dagron-core/src/conversation.rs)) and
`dagron_core::agent` ([`agent.rs`](../crates/dagron-core/src/agent.rs)); the
worker is the Python SDK's ([`sdks/python/dagron.py`](../sdks/python/dagron.py)).
Each route's request and answer are in [API.md](API.md).

Contents: [the pieces](#the-pieces) · [a conversation](#a-conversation) ·
[serving an agent](#serving-an-agent-the-worker) ·
[the handler and its journal](#the-handler-and-its-journal) ·
[`ctx.llm`](#ctxllm-a-model-call) ·
[`type: agent`](#a-workflow-asks-an-agent-type-agent) ·
[the registry](#the-agent-registry) · [isolation floors](#an-agents-isolation-floor) ·
[routes](#routes) · [settings](#settings) · [limits](#what-0120-does-not-do)

## The pieces

| Piece | What it is | Who makes it |
|---|---|---|
| **Agent** | A name, `[a-z0-9_-]`, 1 to 58 characters, so that `agent-<name>` fits a runner label. A conversation belongs to one. | Whoever writes the handler |
| **Conversation** | An inbox of events, a JSON state document and a step journal, under an id (and an optional key of yours). | `POST /api/conversations`, or a `type: agent` task |
| **Worker** | A process of yours that serves one or more agents: it claims their conversations with work over the runner protocol and runs the handler. | `dagron.worker(agent).run()` (Python SDK) |
| **Handler** | `def on_message(ctx, message)`: run once for each `message` event, in order. What it returns answers the message. | You |
| **Registry** | An admin's list of agents. Registering an agent is the grant that lets its conversations start runs, and where its isolation floor is set. | `PUT /api/agents/{name}` (admin) |

What needs what:

- **dagron-api, Postgres or one node.** A conversation is served by a worker
  over the runner protocol (`/runner/v1`), which dagron-api serves on either
  build. On one node (SQLite), a runner session serves agents alone (one
  with no `agents` is refused: the engine runs every task there), and a
  waiting claim looks for work each second rather than being woken
  ([ONE_NODE.md](ONE_NODE.md#3-what-it-serves)).
- **The Python SDK** for the worker (`pip install dagron-sdk`, standard
  library only). The TypeScript SDK has the client calls (`createConversation`,
  `sendEvent`, `conversationEvents`, `conversationJournal`,
  `closeConversation`, `registerAgent`, `getAgent`, `listAgents`,
  `unregisterAgent`) and no worker.
- **The registry only to start runs.** An agent that is not registered still
  has conversations: they keep their inbox, journal and claim, and answer
  messages. They start no run (`ctx.workflow`, `ctx.task`: `403`).

## A conversation

A conversation is made for an agent, with an optional **key** of yours (1 to
200 bytes, no control characters) and an optional starting **state** (any
JSON object; `{}` when absent). A second make with the same key for the same
agent answers `200` with the first conversation, unchanged, so a key is how
you keep talking to the same one.

```bash
curl -s -X POST "$API/api/conversations" -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"agent":"triage","key":"ticket-T-1"}'
# -> 201 {"id":"…","agent":"triage","key":"ticket-T-1","status":"open","state":{},
#         "event_seq":0,"read_seq":0,"seen_seq":0,…}
```

Its **inbox** is a numbered list of events. Each has a `kind`: `message` (the
default) is a turn of the handler; any other kind (`[A-Za-z0-9_.-]`, 1 to 64)
is a signal the handler can wait for. An event appended under an
`idempotency_key` is appended once: a repeat answers `200` with the first
event's `seq` and `duplicate: true`.

```bash
curl -s -X POST "$API/api/conversations/$ID/events" -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' \
  -d '{"payload":{"ticket":"T-1","question":"Which team owns this ticket?"},"idempotency_key":"q1"}'
# -> 201 {"seq":1,"duplicate":false}
```

From the Python client the same is `client.create_conversation("triage",
key="ticket-T-1")` and `client.send_event(id, payload)`;
`client.conversation_events(id)` and `client.conversation_journal(id)` read the
inbox and the journal, oldest first, a page at a time (`after`, `limit` 1 to
1000).

A conversation is `open` until it is **closed** (`POST
/api/conversations/{id}/close`): then it takes no event (`409`) and is not
claimed again; a step in flight may still finish. There is no delete.

Three marks say how far it has got: `event_seq`, the last event given out;
`seen_seq`, the last an activation looked at; `read_seq`, the last the
handler finished. It is **claimable** while it is open and an event has come
that no activation has seen, or its timer (`wake_at`) has passed.

| Cap | Size |
|---|---|
| The state document | 256 KiB of JSON |
| An event's payload | 64 KiB of JSON |
| A journal entry's output | 64 KiB of JSON |
| A message's answer (a `type: agent` task's output) | 64 KiB |
| A step key | 200 bytes |
| An agent's description in the registry | 1024 bytes, no control characters but newline and tab |

## Serving an agent: the worker

A worker is a runner: it enrols with a join token and holds a runner
credential. What lets it serve an agent is a **label**, `agent-<name>`, given
to it by the join token an admin mints.

1. **An admin mints a join token** whose labels include `agent-<name>` for
   each agent the worker will serve (signed in, not with an API token):

   ```bash
   curl -s -X POST "$API/api/runners/join-tokens" -b cookies.txt -H "Origin: $API" \
     -H 'content-type: application/json' \
     -d '{"labels":["agent-triage"],"max_uses":1,"ttl_secs":3600}'
   # -> {"token":"dgrj_…", …}   shown once
   ```

2. **The worker enrols once**, and keeps the credential it is given:

   ```python
   import dagron
   credential = dagron.register_runner("https://dagron.example.com", "dgrj_…", name="triage-worker")
   # keep it as DAGRON_RUNNER_TOKEN; it is shown this once
   ```

3. **The worker runs**, with `DAGRON_API_URL` and `DAGRON_RUNNER_TOKEN` set:

   ```python
   import dagron

   def lookup_owners(ticket):
       return ["payments", "search"]          # your call; any JSON

   agent = dagron.Agent("triage", llm=dagron.AnthropicModel())

   @agent.handler
   def on_message(ctx, message):
       owners = ctx.step("owners", lookup_owners, message["ticket"])
       reply = ctx.llm(
           [{"role": "user", "content": f"{message['question']} ({message['ticket']}; owners: {owners})"}],
           system="Answer with one team's name.",
           max_tokens=200,
       )
       ctx.state["answered"] = ctx.state.get("answered", 0) + 1
       return reply.text.strip()

   dagron.worker(agent).run()
   ```

The worker opens a runner session that names its agents (`POST
/runner/v1/sessions` with `agents`; each must be one its runner holds the
label for, or `400`) and long-polls the claim. A session that names agents is
given their conversations with work as **activations**: the conversation, its
unfinished events, and the journal of their turns. An event appended to a
conversation wakes a waiting claim on Postgres; on one node (SQLite) a waiting
claim finds it at its next look (`DAGRON_RUNNER_CLAIM_RECHECK_MS`). A Python worker runs one conversation at
a time; run more workers for more.

An activation is a **claim on a lease with a fence**, as a task's is. The
conversation is held on the session's lease (`DAGRON_SESSION_LEASE_SECS`), the
worker's heartbeat keeps it, and each step it records extends it. If the
worker dies, the lease lapses and the next claim takes the conversation over
and bumps its `version`, the fence: every later write by the old holder is
refused (`409`), and the worker that held it stops (`ActivationLost`). A
worker that cannot reach dagron-api after its retries gives the conversation
back as it was (`release`) rather than end a turn on it.

The activation ends with a **completion**: `read_through` (the events the
handler finished), `seen_through` (the events it looked at), the new state,
an optional timer, and the answers to messages a task waits on, all in one
transaction.

## The handler and its journal

The handler runs once per `message` event, in order. Every journaled call it
makes is recorded under a **step key**, `{turn}.{ordinal}:{name}`: the
message's `seq`, the call's place among the handler's calls in that turn,
and the call's name. The first write of a key wins. When the handler runs
again (its worker died, it slept, it waited), it is handed what was recorded
and each recorded call returns its recorded result without running again.
There is no rule of determinism beyond that: the same calls, in the same
order, under the same names.

A call that the handler reorders or renames on a replay raises
`ReplayMismatch`: the conversation is left alone for 60 seconds, for a fixed
handler, rather than answered wrongly. It, and `ActivationLost`, are
`BaseException`s, so a handler's own `except Exception` cannot swallow them.

A step killed after its effect and before its record **does run again**. A
step that reaches outside should pass `ctx.idempotency_key`
(`{conversation_id}/{step_key}`, the same on every attempt) to the far side,
for it to deduplicate on.

What `ctx` has:

| Call | What it does | Journal kind |
|---|---|---|
| `ctx.step(name, fn, *args, retries=0, tokens=None, **kwargs)` | Runs `fn` once, ever, for this place in this turn, and records its return value (JSON). `fn` is tried `retries + 1` times; if it still raises, the step is recorded failed and `StepFailed` is raised, then and on every replay. | `step` (`metered` with `tokens`) |
| `ctx.llm(messages, ...)` | A model call as a step: [below](#ctxllm-a-model-call). | `metered` |
| `ctx.report_tokens(n)` | From inside a `tokens=` step's function: what it spent. | — |
| `ctx.sleep(seconds)` | A durable sleep: the activation ends, and the conversation is claimed again once the time (fixed at the first call) has passed. | `sleep` |
| `ctx.wait_for_event(kind="message", timeout=None)` | The payload of the next event of `kind` after this turn's, or `None` after `timeout` seconds. Until one comes, the activation ends. A `message` taken this way is not a turn of its own; a message a task waits on is never taken. | `wait` |
| `ctx.workflow(name, parameters=None, step="workflow", timeout=None)` | Starts the stored workflow `name` (by name or id) and returns its output. The activation ends while the run goes and costs nothing; the run's end wakes it. A run that does not succeed, or does not end within `timeout`, raises `StepFailed`. Needs the agent registered. | `workflow` |
| `ctx.task(image, command, env=None, timeout_secs=None, isolation=None, step="task", timeout=None)` | Runs `command` in a container of `image` on the engine's executors, as a one-task run of the agent's own, and returns its output. For a step too heavy, or too untrusted, for the worker. It runs confined ([below](#what-a-conversations-run-is)). | `task` |
| `ctx.state` | The state document, a dict, saved as the activation ends. | — |
| `ctx.event`, `ctx.turn`, `ctx.conversation_id`, `ctx.agent` | The message being handled, its `seq`, and whose conversation it is. | — |

A run started by `ctx.workflow` or `ctx.task` is started once per step key
(the run's idempotency key), so a worker killed between the start and its
record finds the same run. Where the installation is at an in-flight cap
(`429`), the call is asked again five seconds later instead of failing. The
run's end comes back to the conversation as a `run.ended` event, `{run_id,
status, output, workflow, step_key}` (the output cut to fit an event, with
`output_truncated: true` where it was), delivered once.

A handler that raises ends its turn: the error is recorded in the journal
(kind `error`, step name `handler-error`), and the next message is a new
turn, so a bug does not take the conversation round forever.

## `ctx.llm`: a model call

`ctx.llm(messages, *, system=None, tools=None, model=None, max_tokens=None,
provider=None, step="llm", **params)` calls a model once for its place in the
turn and records the reply; a replay returns the recorded reply, so a model
call is never bought twice.

- **The provider** is the agent's `llm=` (or `provider=` on the call):
  `dagron.AnthropicModel()` (Anthropic's `anthropic` client; model
  `claude-opus-5-5` unless said, and server-side refusal fallbacks on unless
  `fallbacks=None`) or `dagron.OpenAIModel(model, base_url=None,
  api_key=None)` (OpenAI's `openai` client, and any server that speaks its
  Chat Completions API, vLLM or Ollama, by `base_url`). The client is
  imported when first used: install the one you use.
- **The key never reaches dagron.** The call is made by the worker, in its
  own environment (`ANTHROPIC_API_KEY`, or the client's own settings).
- `messages`, `system` and `tools` are in the provider's own shape.
  `max_tokens` is the provider's default (16000) unless said.
- **The reply** is one shape for every provider (`dagron.Reply`, a dict whose
  items are attributes too): `text`, `tool_calls` (`[{id, name, input}]`),
  `stop_reason` (the provider's own), `usage` (`{input_tokens,
  output_tokens, total_tokens}`), `message` (the assistant turn whole, in the
  provider's shape: append it to the next request's messages), `model`,
  `provider`, and `refused`.

A tool loop is a loop over `ctx.llm` and `ctx.step`: call the model, run each
tool it asked for as a step, append the results, and call again. Each call
and each tool run is journaled, so a worker killed in the middle resumes the
loop where it was.

**Tokens.** `ctx.llm` asks the conversation's token budget for `max_tokens`
plus an estimate of its input before it calls, and gives back what the
provider's `usage` reports; `ctx.step(..., tokens=N)` does the same for a
step of yours. The open build keeps no budget (`/tokens/reserve` answers
`metered: false`) and every call goes on. An enterprise build adds a
conversation's token budget and admission, refused by name here
([the registry](#the-agent-registry)); where a budget refuses a call, the
model is not called, and the reply says why (`stop_reason:
"budget_exhausted"`, `text` the reason, for the loop to hand the model).
What a task outside a conversation reports it spent is
[AI_WORKLOADS.md](AI_WORKLOADS.md#what-a-model-call-spent)'s
`dagron::tokens=` line.

## A workflow asks an agent: `type: agent`

A task of `type: agent` sends a message to an agent's conversation and waits
for the handler's answer to it, holding **no worker slot** while it waits.
The answer is the task's output.

```yaml
name: ticket-triage
parameters:
  ticket: T-1
tasks:
  - name: ask
    type: agent
    agent:
      name: triage
      key: "ticket-{{ ticket }}"
      message:
        ticket: "{{ ticket }}"
        question: Which team owns this ticket?
  - name: route
    depends_on: [ask]
    env_from:
      - { name: TEAM, task: ask, read: last_line }
    command: ["sh", "-c", "echo \"routing {{ ticket }} to $TEAM\""]
```

`dagron validate` accepts it as written. With the handler above, `ask`
succeeds with the handler's answer, a team's name, and `route` reads it as
`$TEAM` ([HOWTO §11](HOWTO.md#11-one-tasks-word-to-the-next-env_from); a
`when:` downstream can read it too, as `{{ tasks.ask.output }}`).

- `agent.name` is the agent; `agent.message` is any JSON, at most 64 KiB, the
  payload the handler is given. `{{ params.* }}` and `{{ item }}` are resolved
  in `key` and in every string of `message`.
- `agent.key` names the conversation: the same key, the same conversation, so
  a workflow can keep talking to one run after run. It is made where the
  agent has none of that key, by `run:<run_id>/<task>`. Without a key, each
  attempt of the task starts a conversation of its own.
- The engine appends the message (`reply_to` naming the task) and parks the
  task in one transaction, once per attempt. The message is always a turn of
  its own.
- The handler's return value answers it: a string is the output as it is,
  anything else its JSON. A handler that raised fails the task with the
  error. The answer, the task's end and what depends on it are written in
  the completion's transaction.
- Refused at validation: no `agent:` block, a `command`, `repeat:` (a message
  is answered once), being a hook, `gang`, a bad agent name or key, a message
  over its cap, and an `agent:` on a task of another type.
- Failed at dispatch: a closed conversation.
- The task waits until its deadline: its `timeout_secs`, or 15 minutes where
  it names none, under `DAGRON_MAX_TASK_TIMEOUT_SECS`, counted from when the
  message is sent. A message sent while no worker is up waits in the inbox;
  the task waits with it, until its deadline.
- Past its deadline the task fails `walltime-exceeded`, saying so. It is not
  retried by itself, whatever its `max_attempts`: a retry or rerun from the UI
  sends the message again, as a new attempt. The message stays in the
  conversation, and an answer that comes later changes nothing. Give a task
  whose agent thinks for longer a `timeout_secs`.

The older shape, a conversation as a run (`type: workflow` with `repeat:
until`, each turn a child run), is still there, and is a conversation too: the
engine keeps each such loop as one of the agent `loop`'s, its turns `workflow`
steps in the journal (`loop_conversation` on the task names it; [CONFIG.md,
"Loops over sub-workflows"](CONFIG.md#loops-over-sub-workflows)):
[`examples/ai/agent_loop.yaml`](../examples/ai/agent_loop.yaml) and
[CONFIG.md, "Loops over sub-workflows"](CONFIG.md#loops-over-sub-workflows).

## The agent registry

An admin registers an agent, changes it and unregisters it; anyone signed in
reads the registry.

```bash
curl -s -X PUT "$API/api/agents/triage" -H "authorization: Bearer $ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"description":"Routes support tickets","isolation":{"runtime_class":"gvisor","network":"none","drop_all_capabilities":true}}'
# -> 201 {"name":"triage","description":"Routes support tickets","version":1,
#         "created_by":"user:…","isolation":{…},…}
```

Or `client.register_agent("triage", description=..., isolation={...})` in
Python.

- The body is the whole spec: `description` and `isolation`, each optional.
  A `PUT` replaces what was there, so one without `isolation` takes the floor
  off.
- `201` registers it at `version` 1; a change answers `200` and adds one to
  `version`; a spec that changes nothing keeps its version.
- A field the build does not know is refused by name (`400`), never dropped,
  so a spec written for a build that enforces more is not taken quietly by
  one that enforces less. The open build refuses `budget` and
  `max_open_conversations` in this way, saying they are the enterprise
  build's.
- `DELETE /api/agents/{name}` unregisters it. Its conversations start no
  more runs, and are otherwise left as they are.

### What a conversation's run is

Registering an agent lets its conversations start runs (`ctx.workflow`,
`ctx.task`). Such a run is recorded as `kind: conversation`, `principal:
agent:<name>`, `source: conversation:<id>/<step_key>`, its actor the
conversation's maker.

- **A stored workflow's run** (`ctx.workflow`) is the installation's own: a
  `trusted` run of a workflow an admin let in.
- **A spec of the handler's own** (`ctx.task`) is the agent's: recorded
  `trust: agent`, and **confined** as a run that is not trusted is ([HOWTO,
  "Runs that are not trusted"](HOWTO.md#runs-that-are-not-trusted)). It runs
  its own containers and nothing else on its word, under the operator's floor
  for such runs (`DAGRON_UNTRUSTED_ISOLATION_FLOOR`), limits
  (`DAGRON_UNTRUSTED_LIMITS`) and image list (`DAGRON_UNTRUSTED_IMAGES`). An
  engine with no such floor runs none of its tasks, and each fails with the
  reason. Where engines are up and none of them has such a floor, dagron-api
  refuses the run at submit, `422` "Run refused", naming
  `DAGRON_UNTRUSTED_ISOLATION_FLOOR`: the step is recorded failed (`run refused
  (422)`) and `ctx.task` raises `StepFailed`. An environment admits it only where its policy's `allowed_trust`
  names `agent` ([HOWTO, "Who may use an
  environment"](HOWTO.md#who-may-use-an-environment)).

`agent:<name>` is also how an **agent's API token** presents (`POST
/api/tokens` with `agent`, [HOWTO §5](HOWTO.md#5-api-tokens-for-ci-and-scripts)):
a credential for a coding agent that drives dagron through the API or MCP.
That token is not the registry and needs no registration; the registry is
for agents served by a worker.

## An agent's isolation floor

An agent's `isolation`, spelled as a task's `isolation:` (`runtime_class`,
`seccomp`, `read_only_root_fs`, `no_new_privileges`, `drop_all_capabilities`,
`run_as_non_root`, `run_as_user`, `service_account_token`, `network`), is a
**floor** for every task of a run its conversations start, and of the runs
those start (a `type: workflow` child, and its children).

At dispatch, a task's declared envelope is raised to the operator's floor
(`DAGRON_TASK_ISOLATION_FLOOR`), then, for a confined run, to the floor for
such runs (`DAGRON_UNTRUSTED_ISOLATION_FLOOR`), then to the agent's floor, by
the same rule each time: the stronger of each field. A floor that names a
`runtime_class` pins it, and a task that names another is refused.

- **An executor that cannot deliver the floored envelope refuses the task**
  and says why: a floor naming gVisor refuses a task on the local executor.
  A task is never run believing it is sandboxed when it is not.
- **A remote runner's job is raised to it too**, before the runner is given
  the job.
- **It is read as each task is dispatched**, so a change holds for every task
  dispatched after it, of runs already going as well. Taken off (a `PUT`
  without `isolation`, or the agent unregistered), it no longer raises their
  tasks.
- **A stored floor this build cannot read** (written by a newer build during
  an upgrade, or by hand) refuses the task with why, and is never read as no
  floor. Registering the agent again writes it fresh.
- A floor that is no floor (`run_as_user: 0`) is refused at registration.

An installation whose agents have no floor pays one read a tick for this.

## Routes

The gateway's routes are signed in (a session or an API token). The full
request and answer of each is in API.md: the conversation and agent routes
under [Auth & session](API.md#auth--session), and the runner protocol's under
[Remote runners](API.md#remote-runners).

| Route | Who | What |
|---|---|---|
| `POST /api/conversations` | signed in | Make one (`{agent, key?, state?}`), or get the agent's of that key |
| `GET /api/conversations/{id}` | signed in | Read it |
| `POST /api/conversations/{id}/events` | signed in | Append to its inbox (`{payload, kind?, idempotency_key?}`) |
| `GET /api/conversations/{id}/events` | signed in | Its inbox, oldest first (`?after=&limit=`) |
| `GET /api/conversations/{id}/journal` | signed in | Its journal, in order (`?after=&limit=`) |
| `POST /api/conversations/{id}/close` | signed in | Close it |
| `GET /api/agents`, `GET /api/agents/{name}` | signed in | The registry |
| `PUT /api/agents/{name}`, `DELETE /api/agents/{name}` | admin | Register or change, unregister |
| `POST /runner/v1/sessions`, `…/claim`, `…/heartbeat` | runner credential | A session that names `agents`, its claim of their conversations, and their lease |
| `POST /runner/v1/conversations/{id}/journal` | the holder | Record a step under the fence |
| `POST /runner/v1/conversations/{id}/complete` | the holder | End the activation (marks, state, timer, answers) |
| `POST /runner/v1/conversations/{id}/release` | the holder | Let it go, nothing consumed |
| `POST /runner/v1/conversations/{id}/runs` | the holder | Start a run for a step (`ctx.workflow`, `ctx.task`) |
| `POST /runner/v1/conversations/{id}/tokens/reserve`, `…/settle` | the holder | A step's tokens; `metered: false` on the open build |

Every runner-protocol write carries the claim's fence and answers `409` where
the conversation is no longer the caller's.

## Settings

| Setting | Read by | What it does here |
|---|---|---|
| `DATABASE_URL` | dagron-api, engine | Postgres, or one SQLite file the two share: a worker is served on either |
| `DAGRON_SESSION_LEASE_SECS` | dagron-api | How long a session holds its conversations, as its tasks, without a heartbeat (90 s) |
| `DAGRON_RUNNER_CLAIM_RECHECK_MS` | dagron-api | How often a waiting claim looks for work it was not told of; on Postgres an appended event wakes it at once, on one node (SQLite) nothing does, so this is how soon it is found |
| `DAGRON_RUNNER_MIN_VERSION` | dagron-api | The oldest release a session is opened for: the Python worker sends the SDK's version |
| `DAGRON_TASK_ISOLATION_FLOOR` | engine | The operator's floor, under an agent's |
| `DAGRON_UNTRUSTED_ISOLATION_FLOOR` | engine | The floor for confined runs, `ctx.task`'s among them; unset, none of their tasks runs |
| `DAGRON_MAX_TASK_TIMEOUT_SECS` | engine | The ceiling over a `type: agent` task's deadline, as over every task's clock |
| `DAGRON_UNTRUSTED_LIMITS`, `DAGRON_UNTRUSTED_IMAGES` | engine | What a confined run may spend, and the images it may name |
| `MAX_INFLIGHT_RUNS`, `MAX_INFLIGHT_TASKS` | engine, dagron-api | At a cap a conversation's run is `429`, and `ctx.workflow`/`ctx.task` ask again |
| `DAGRON_API_URL`, `DAGRON_RUNNER_TOKEN` | the Python worker | Where it dials, and its runner credential |

Each is described in [CONFIG.md](CONFIG.md); the `type: agent` task's keys are
in its [workflow YAML reference](CONFIG.md#workflow-yaml-per-task-knobs).

## What 0.12.0 does not do

- **A token budget or admission in the open build.** An enterprise build
  adds a conversation's token budget (`budget: { tokens }`) and a cap on an
  agent's open conversations (`max_open_conversations`, past which a
  conversation is made `waiting`); the open build refuses both fields by name
  and admits every conversation.
- **A worker in TypeScript**, or a worker that runs more than one
  conversation at a time.
- **A handler's large outputs**: a journal entry's output, a state document
  and an answer over their caps are refused, not stored elsewhere. Keep
  large things in the artifact store and journal their names.

## See also

- [API.md](API.md): every route above, with its fields and errors.
- [HOWTO.md](HOWTO.md): runs that are not trusted, environment policies, and
  agents' API tokens.
- [AI_WORKLOADS.md](AI_WORKLOADS.md): long, checkpointed tasks, GPU pools, and
  a task's token report.
- [MCP.md](MCP.md): driving dagron from an agent through `dagron-mcp`, the
  other way an agent and dagron meet.
- [CHANGELOG.md](../CHANGELOG.md), 0.12.0: how each piece was proven end to
  end.
