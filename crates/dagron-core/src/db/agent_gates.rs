//! The agents registry's conformance gates, and the runs a conversation
//! starts: one file, compiled into each backend's `agent` module, so both
//! answer to the same tests. SQLite runs each on a file of its own; Postgres
//! on a database of its own (`TEST_DATABASE_URL`, skipped without it).

use serde_json::json;

use super::super::*;
use crate::agent::{run_source, AgentDispatch, AgentSpec, RUN_ENDED};
use crate::conversation::{Appended, Ended, Invalid};
use crate::dag::DagGraph;
use crate::models::RunTrigger;

#[cfg(feature = "sqlite")]
struct Fixture(std::path::PathBuf);

#[cfg(feature = "sqlite")]
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(feature = "sqlite")]
async fn fresh() -> Option<(Fixture, Pool)> {
    let path = std::env::temp_dir().join(format!("module54_agent_{}.db", uuid::Uuid::new_v4()));
    let pool = super::super::init_pool(path.to_str().unwrap()).await.unwrap();
    Some((Fixture(path), pool))
}

#[cfg(feature = "postgres")]
async fn fresh() -> Option<(super::super::migration_lock_tests::OwnDatabase, Pool)> {
    let db = super::super::migration_lock_tests::OwnDatabase::new().await?;
    let pool = super::super::init_pool(&db.url).await.unwrap();
    Some((db, pool))
}

fn spec(description: &str) -> AgentSpec {
    AgentSpec { description: description.to_string(), ..Default::default() }
}

const YAML: &str = "name: etl\ntasks:\n  - name: a\n    command: [echo, hi]\n";

/// A run started by a conversation's step, as the runner route makes one.
async fn step_run(pool: &Pool, conversation_id: &str, step_key: &str) -> anyhow::Result<String> {
    let dag = DagGraph::from_yaml(YAML).unwrap();
    let trigger = RunTrigger {
        kind: crate::models::trigger_kind::CONVERSATION.to_string(),
        principal: crate::agent::principal("triage"),
        source: Some(run_source(conversation_id, step_key)),
        ..Default::default()
    };
    super::super::create_run_triggered_by(pool, &dag, YAML, "agent:triage", &trigger).await
}

/// A1, the store's half: registered, changed (its version counting each
/// change and not a repeat), read, unregistered, registered again.
#[tokio::test]
async fn a1_an_agent_is_registered_changed_and_unregistered() {
    let Some((_db, pool)) = fresh().await else { return };
    let (made, created) = put_agent(&pool, "triage", &spec("first"), Some("user:admin")).await.unwrap();
    assert!(created);
    assert_eq!((made.version, made.description.as_str()), (1, "first"));
    assert_eq!(made.created_by.as_deref(), Some("user:admin"));

    // The same spec again changes nothing, its version included.
    let (same, created) = put_agent(&pool, "triage", &spec("first"), Some("user:other")).await.unwrap();
    assert!(!created);
    assert_eq!(same, made);

    let (changed, created) = put_agent(&pool, "triage", &spec("second"), Some("user:other")).await.unwrap();
    assert!(!created);
    assert_eq!((changed.version, changed.description.as_str()), (2, "second"));
    assert_eq!(changed.created_by.as_deref(), Some("user:admin"));
    assert_eq!(changed.updated_by.as_deref(), Some("user:other"));

    put_agent(&pool, "reports", &spec(""), None).await.unwrap();
    let names: Vec<String> = list_agents(&pool, 100).await.unwrap().into_iter().map(|a| a.name).collect();
    assert_eq!(names, ["reports", "triage"]);
    assert_eq!(get_agent(&pool, "triage").await.unwrap().unwrap().version, 2);

    assert!(delete_agent(&pool, "triage").await.unwrap());
    assert!(!delete_agent(&pool, "triage").await.unwrap());
    assert!(get_agent(&pool, "triage").await.unwrap().is_none());
    // Registered again, it starts again.
    let (again, created) = put_agent(&pool, "triage", &spec("third"), None).await.unwrap();
    assert!(created);
    assert_eq!(again.version, 1);
}

#[tokio::test]
async fn a1_what_cannot_be_registered_is_the_callers_to_fix() {
    let Some((_db, pool)) = fresh().await else { return };
    for name in ["Triage", "a.b", "", &"x".repeat(59)] {
        let err = put_agent(&pool, name, &spec(""), None).await.unwrap_err();
        assert!(err.is::<Invalid>(), "{name:?}: {err}");
    }
    let err = put_agent(&pool, "triage", &spec(&"x".repeat(2000)), None).await.unwrap_err();
    assert!(err.is::<Invalid>(), "{err}");
    assert!(list_agents(&pool, 100).await.unwrap().is_empty());
}

/// A4: one run per step. A second run under one step's source is not made,
/// and the step's run is found by it.
#[tokio::test]
async fn a4_a_step_starts_one_run() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = create_conversation(&pool, "triage", None, None, Some("user:1")).await.unwrap().0;
    assert_eq!(conversation_step_run(&pool, &c.id, "1.0:workflow").await.unwrap(), None);

    let first = step_run(&pool, &c.id, "1.0:workflow").await.unwrap();
    assert!(step_run(&pool, &c.id, "1.0:workflow").await.is_err(), "the step's second run is refused");
    assert_eq!(conversation_step_run(&pool, &c.id, "1.0:workflow").await.unwrap(), Some(first.clone()));

    // Another step, or another conversation's step of the same key, is its own.
    let second = step_run(&pool, &c.id, "1.1:workflow").await.unwrap();
    assert_ne!(first, second);
    let other = create_conversation(&pool, "triage", None, None, None).await.unwrap().0;
    step_run(&pool, &other.id, "1.0:workflow").await.unwrap();

    // Exactly the step's runs exist: the refused one left nothing behind.
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow_runs").fetch_one(&pool).await.unwrap();
    assert_eq!(runs, 3);
}

/// A5, the store's half: a run's end is put in the inbox of the conversation
/// that started it, once; a closed conversation takes none; a run no
/// conversation started reports nowhere.
#[tokio::test]
async fn a5_a_runs_end_reaches_its_conversation_once() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = create_conversation(&pool, "triage", None, None, Some("user:1")).await.unwrap().0;
    let run = step_run(&pool, &c.id, "1.0:workflow").await.unwrap();

    let first = report_run_to_conversation(&pool, &run, "succeeded").await.unwrap();
    let Some(Appended::New { seq }) = first else { panic!("{first:?}") };
    // Delivered again (the outbox is at least once): appended once.
    let again = report_run_to_conversation(&pool, &run, "succeeded").await.unwrap();
    assert_eq!(again, Some(Appended::Duplicate { seq }));

    let mut got = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap();
    let activation = got.pop().expect("the run's end makes the conversation claimable");
    let event = activation.events.iter().find(|e| e.seq == seq).unwrap();
    assert_eq!(event.kind, RUN_ENDED);
    assert_eq!(event.sender.as_deref(), Some("engine"));
    assert_eq!(event.payload["run_id"], json!(run));
    assert_eq!(event.payload["status"], "succeeded");
    assert_eq!(event.payload["workflow"], "etl");
    assert_eq!(event.payload["step_key"], "1.0:workflow");

    // A run that failed says why: its failed task's name and output.
    let failed = step_run(&pool, &c.id, "1.1:workflow").await.unwrap();
    sqlx::query("UPDATE task_runs SET status = 'failed', output = 'exit 1: no such table' WHERE run_id = $1")
        .bind(&failed)
        .execute(&pool)
        .await
        .unwrap();
    let Some(Appended::New { seq }) = report_run_to_conversation(&pool, &failed, "failed").await.unwrap() else {
        panic!("appended")
    };
    let events = list_conversation_events(&pool, &c.id, seq - 1, 1).await.unwrap();
    assert_eq!(events[0].payload["output"], "a: exit 1: no such table");

    // A run that is no conversation's.
    let dag = DagGraph::from_yaml(YAML).unwrap();
    let plain = super::super::create_run(&pool, &dag, YAML).await.unwrap();
    assert_eq!(report_run_to_conversation(&pool, &plain, "succeeded").await.unwrap(), None);

    // A closed conversation takes none.
    let closing = create_conversation(&pool, "triage", None, None, None).await.unwrap().0;
    let late = step_run(&pool, &closing.id, "1.0:task").await.unwrap();
    assert!(close_conversation(&pool, &closing.id).await.unwrap());
    assert_eq!(report_run_to_conversation(&pool, &late, "failed").await.unwrap(), Some(Appended::Closed));
}

const ASKING: &str = "name: asks\ntasks:\n  - { name: ask, type: agent, agent: { name: triage, key: t-1, message: { q: hi } } }\n  - { name: after, command: [\"true\"], depends_on: [ask] }\n";

/// A run whose `type: agent` task is claimed, as the engine claims it: the
/// task, and its claim's fence.
async fn claimed_ask(pool: &Pool) -> (crate::models::TaskRun, i64) {
    let dag = DagGraph::from_yaml(ASKING).unwrap();
    super::super::create_run(pool, &dag, ASKING).await.unwrap();
    advance_ready_tasks(pool).await.unwrap();
    let got = claim_ready(pool, "engine", 10).await.unwrap();
    let ask = got.into_iter().find(|t| t.name == "ask").expect("the agent task is ready first");
    let fence = ask.version + 1;
    (ask, fence)
}

fn call(key: &str) -> crate::dag::AgentCall {
    crate::dag::AgentCall { name: "triage".into(), key: Some(key.into()), message: json!({"q": "hi"}) }
}

async fn task_row(pool: &Pool, id: &str) -> (String, Option<String>, Option<String>) {
    sqlx::query_as("SELECT status, output, agent_conversation FROM task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn answer(seq: i64, output: Option<serde_json::Value>, error: Option<&str>) -> crate::conversation::Completion {
    crate::conversation::Completion {
        read_through: seq,
        seen_through: seq,
        wake_at: None,
        state: None,
        answers: vec![crate::conversation::Answer { seq, output, error: error.map(str::to_string) }],
    }
}

/// A7, the store's half: a workflow's message is appended and its task parked
/// in one step; the turn's answer resolves the task with it and advances what
/// waited on it, once.
#[tokio::test]
async fn a7_a_message_parks_its_task_and_the_answer_resolves_it() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask { id: &ask.id, run_id: &ask.run_id, name: "ask", fence, attempt: ask.attempt, deadline_secs: 900 };
    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-1")).await.unwrap()
    else {
        panic!("parked")
    };
    let (status, _, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), parked_on.as_deref()), ("running", Some(conversation_id.as_str())));

    // The conversation was made for it, and the message waits there.
    let mut got = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap();
    let a = got.pop().expect("the message makes it claimable");
    assert_eq!(a.conversation.id, conversation_id);
    assert_eq!(a.conversation.created_by.as_deref(), Some(format!("run:{}/ask", ask.run_id).as_str()));
    let ev = a.events.iter().find(|e| e.seq == seq).unwrap();
    assert_eq!((ev.kind.as_str(), ev.reply_to.as_deref()), ("message", Some(ask.id.as_str())));
    assert_eq!(ev.payload, json!({"q": "hi"}));

    // Sent again for the same attempt (a dispatch that is made again): the
    // same message, not a second one.
    assert_eq!(
        dispatch_agent_task(&pool, &task, &call("t-1")).await.unwrap(),
        AgentDispatch::Parked { conversation_id: conversation_id.clone(), seq },
    );

    // The turn's answer resolves the task with it, and frees what waited.
    let done = complete_activation(&pool, &conversation_id, "w", a.fence(), &answer(seq, Some(json!("triaged")), None))
        .await
        .unwrap();
    assert_eq!(done, Ended::Done);
    let (status, output, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), output.as_deref(), parked_on), ("succeeded", Some("triaged"), None));
    // Ended outside an engine's own completion: queued, once, for an engine
    // to count as it counts the tasks it ends.
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), vec![(ask.id.clone(), true)]);
    let waiting: i64 = sqlx::query_scalar("SELECT remaining_deps FROM task_runs WHERE run_id = $1 AND name = 'after'")
        .bind(&ask.run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(waiting, 0, "what waited on it may go");
    let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_events WHERE conversation_id = $1")
        .bind(&conversation_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(events, 1, "one message");
}

/// A7: a handler that raised fails the task with why; an answer is written
/// once, and a second changes nothing; a closed conversation takes no
/// message; a dispatch that cannot park sends nothing.
#[tokio::test]
async fn a7_an_error_fails_the_task_and_what_cannot_be_sent_is_not() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;

    // A stale fence: not parked, and no message left behind.
    let stale = crate::agent::AgentTask { id: &ask.id, run_id: &ask.run_id, name: "ask", fence: fence + 5, attempt: 0, deadline_secs: 900 };
    assert_eq!(dispatch_agent_task(&pool, &stale, &call("t-2")).await.unwrap(), AgentDispatch::NotParked);
    let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversation_events").fetch_one(&pool).await.unwrap();
    assert_eq!(events, 0, "rolled back with the park");

    // A closed conversation of that key.
    let (closed, _) = create_conversation(&pool, "triage", Some("t-closed"), None, None).await.unwrap();
    assert!(close_conversation(&pool, &closed.id).await.unwrap());
    let task = crate::agent::AgentTask { id: &ask.id, run_id: &ask.run_id, name: "ask", fence, attempt: ask.attempt, deadline_secs: 900 };
    assert_eq!(
        dispatch_agent_task(&pool, &task, &call("t-closed")).await.unwrap(),
        AgentDispatch::Closed { conversation_id: closed.id.clone() }
    );

    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-2")).await.unwrap()
    else {
        panic!("parked")
    };
    let a = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    complete_activation(&pool, &conversation_id, "w", a.fence(), &answer(seq, None, Some("ValueError: no ticket")))
        .await
        .unwrap();
    let (status, output, _) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), output.as_deref()), ("failed", Some("ValueError: no ticket")));
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), vec![(ask.id.clone(), false)], "a failure is counted too");

    // Answered again (a completion replayed): the first answer stands.
    let again = append_event(&pool, &conversation_id, "message", &json!("more"), None, None).await.unwrap();
    let Appended::New { seq: next } = again else { panic!("{again:?}") };
    let b = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    let mut late = answer(next, Some(json!("late")), None);
    late.answers.push(crate::conversation::Answer { seq, output: Some(json!("changed")), error: None });
    complete_activation(&pool, &conversation_id, "w", b.fence(), &late).await.unwrap();
    let (status, output, _) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), output.as_deref()), ("failed", Some("ValueError: no ticket")));
    assert!(take_finishes(&pool, 10).await.unwrap().is_empty(), "and is counted once");

    // An answer to a turn the completion does not finish is the caller's mistake.
    let c = append_event(&pool, &conversation_id, "message", &json!("x"), None, None).await.unwrap();
    let Appended::New { seq: last } = c else { panic!() };
    let d = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    let mut early = answer(last - 1, None, None);
    early.answers[0].seq = last;
    let err = complete_activation(&pool, &conversation_id, "w", d.fence(), &early).await.unwrap_err();
    assert!(err.is::<Invalid>(), "{err}");
}

/// A7, through a lost claim: a message answered while its task waited on it
/// no more (its claim taken back and given again) resolves the task when the
/// attempt is dispatched again, at once, and is counted once.
#[tokio::test]
async fn a7_an_answer_found_at_dispatch_resolves_the_task_at_once() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask { id: &ask.id, run_id: &ask.run_id, name: "ask", fence, attempt: ask.attempt, deadline_secs: 900 };
    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-3")).await.unwrap()
    else {
        panic!("parked")
    };
    // The claim is taken back and given again, and the answer lands while the
    // task waits on nothing: written on the message, resolving nothing.
    sqlx::query("UPDATE task_runs SET agent_conversation = NULL, claimed_by = 'engine', version = $1 WHERE id = $2")
        .bind(fence + 1)
        .bind(&ask.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_events SET answer = 'early', answered_at = '2026-11-02T00:00:00Z' WHERE conversation_id = $1 AND seq = $2")
        .bind(&conversation_id)
        .bind(seq)
        .execute(&pool)
        .await
        .unwrap();
    assert!(take_finishes(&pool, 10).await.unwrap().is_empty());

    let again = crate::agent::AgentTask { fence: fence + 1, ..task };
    assert_eq!(
        dispatch_agent_task(&pool, &again, &call("t-3")).await.unwrap(),
        AgentDispatch::Parked { conversation_id: conversation_id.clone(), seq },
        "the same message, sent once"
    );
    let (status, output, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), output.as_deref(), parked_on), ("succeeded", Some("early"), None));
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), vec![(ask.id.clone(), true)], "counted once");
}

/// The row's deadline, as the sweep reads it.
async fn deadline_of(pool: &Pool, id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT agent_deadline_at FROM task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// What the deadline sweep writes of a task it failed.
async fn fault_of(pool: &Pool, id: &str) -> (Option<String>, Option<String>) {
    sqlx::query_as("SELECT fault_class, fault_confidence FROM task_runs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Make a parked task overdue, as time would: its deadline `past`, and the
/// message its park sent before that.
async fn overdue(pool: &Pool, id: &str, past: &str) {
    sqlx::query("UPDATE task_runs SET agent_deadline_at = $1 WHERE id = $2")
        .bind(past)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE conversation_events SET created_at = '1999-12-31T00:00:00+00:00' WHERE reply_to = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

/// A deadline older than the task's latest message to the agent is an
/// earlier park's, left by an engine from before deadlines that parked the
/// task again (a rolling upgrade): the sweep leaves that task waiting, and
/// fails it once its own park's message is older than the deadline.
#[tokio::test]
async fn a12_a_deadline_older_than_the_task_s_message_is_left() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask {
        id: &ask.id,
        run_id: &ask.run_id,
        name: "ask",
        fence,
        attempt: ask.attempt,
        deadline_secs: 900,
    };
    let AgentDispatch::Parked { .. } = dispatch_agent_task(&pool, &task, &call("t-d5")).await.unwrap() else {
        panic!("parked")
    };
    // The deadline is past, but the message was sent after it.
    let past = "2000-01-01T00:00:00+00:00";
    sqlx::query("UPDATE task_runs SET agent_deadline_at = $1 WHERE id = $2")
        .bind(past)
        .bind(&ask.id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(fail_overdue_agent_tasks(&pool).await.unwrap().done.is_empty(), "an earlier park's deadline");
    let (status, _, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!(status, "running");
    assert!(parked_on.is_some(), "still waiting on its conversation");

    // Its message older than the deadline: the deadline is its own.
    overdue(&pool, &ask.id, past).await;
    assert_eq!(fail_overdue_agent_tasks(&pool).await.unwrap().done, vec![(ask.id.clone(), past.to_string())]);
}

/// A1 of 0.13, the store's half: a parked task waits until a deadline its
/// park writes, `deadline_secs` from then; its answer clears it.
#[tokio::test]
async fn a12_a_parked_message_has_its_deadline() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask {
        id: &ask.id,
        run_id: &ask.run_id,
        name: "ask",
        fence,
        attempt: ask.attempt,
        deadline_secs: 900,
    };
    let before = chrono::Utc::now();
    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-d1")).await.unwrap()
    else {
        panic!("parked")
    };
    let at = deadline_of(&pool, &ask.id).await.expect("a deadline is written as it parks");
    let at = chrono::DateTime::parse_from_rfc3339(&at).unwrap().with_timezone(&chrono::Utc);
    let from = (at - before).num_seconds();
    assert!((895..=905).contains(&from), "deadline {from} s from the park");

    let a = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    complete_activation(&pool, &conversation_id, "w", a.fence(), &answer(seq, Some(json!("ok")), None))
        .await
        .unwrap();
    let (status, _, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), parked_on), ("succeeded", None));
    assert_eq!(deadline_of(&pool, &ask.id).await, None, "the answer clears it");
}

/// Past its deadline a parked task fails, once, as a wall clock's failure,
/// and what waited on it is released; an answer that comes later changes
/// nothing, and is not counted.
#[tokio::test]
async fn a12_past_its_deadline_the_task_fails_once_and_a_late_answer_changes_nothing() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask {
        id: &ask.id,
        run_id: &ask.run_id,
        name: "ask",
        fence,
        attempt: ask.attempt,
        deadline_secs: 900,
    };
    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-d2")).await.unwrap()
    else {
        panic!("parked")
    };
    let past = "2000-01-01T00:00:00+00:00";
    overdue(&pool, &ask.id, past).await;

    let pass = fail_overdue_agent_tasks(&pool).await.unwrap();
    assert_eq!(pass.done, vec![(ask.id.clone(), past.to_string())]);
    assert!(!pass.full);
    let (status, output, parked_on) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), parked_on), ("failed", None));
    let output = output.unwrap();
    assert!(output.contains("`timeout_secs`") && output.contains("15 minutes"), "{output}");
    assert!(output.contains(&conversation_id), "{output}");
    assert_eq!(deadline_of(&pool, &ask.id).await, None);
    assert_eq!(fault_of(&pool, &ask.id).await, (Some("walltime-exceeded".into()), Some("high".into())));
    assert_eq!(take_finishes(&pool, 10).await.unwrap(), vec![(ask.id.clone(), false)], "counted once");
    let waiting: i64 = sqlx::query_scalar("SELECT remaining_deps FROM task_runs WHERE run_id = $1 AND name = 'after'")
        .bind(&ask.run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(waiting, 0, "what waited on it is released, as for any failure");

    // A second pass finds nothing.
    assert!(fail_overdue_agent_tasks(&pool).await.unwrap().done.is_empty());

    // The answer comes late: written on the message, resolving nothing.
    let a = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    complete_activation(&pool, &conversation_id, "w", a.fence(), &answer(seq, Some(json!("late")), None))
        .await
        .unwrap();
    let (status, after, _) = task_row(&pool, &ask.id).await;
    assert_eq!((status.as_str(), after.as_deref()), ("failed", Some(output.as_str())));
    assert!(take_finishes(&pool, 10).await.unwrap().is_empty(), "and not counted");
}

/// A deadline not yet due, a task asked to stop, and a task answered first
/// are none of the sweep's.
#[tokio::test]
async fn a12_a_deadline_not_due_a_stopped_task_and_an_answered_one_are_left() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask {
        id: &ask.id,
        run_id: &ask.run_id,
        name: "ask",
        fence,
        attempt: ask.attempt,
        deadline_secs: 900,
    };
    let AgentDispatch::Parked { conversation_id, seq } = dispatch_agent_task(&pool, &task, &call("t-d3")).await.unwrap()
    else {
        panic!("parked")
    };
    assert!(fail_overdue_agent_tasks(&pool).await.unwrap().done.is_empty(), "not due");

    let past = "2000-01-01T00:00:00+00:00";
    sqlx::query("UPDATE task_runs SET agent_deadline_at = $1, stop_requested_at = $1 WHERE id = $2")
        .bind(past)
        .bind(&ask.id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(fail_overdue_agent_tasks(&pool).await.unwrap().done.is_empty(), "asked to stop: the stop's");
    assert_eq!(task_row(&pool, &ask.id).await.0, "running");

    // Answered first: the deadline goes with the wait.
    sqlx::query("UPDATE task_runs SET stop_requested_at = NULL WHERE id = $1")
        .bind(&ask.id)
        .execute(&pool)
        .await
        .unwrap();
    let a = claim_activations(&pool, "w", &["triage".to_string()], 1).await.unwrap().pop().unwrap();
    complete_activation(&pool, &conversation_id, "w", a.fence(), &answer(seq, Some(json!("ok")), None))
        .await
        .unwrap();
    assert!(fail_overdue_agent_tasks(&pool).await.unwrap().done.is_empty(), "answered");
    assert_eq!(task_row(&pool, &ask.id).await.0, "succeeded");
}

/// A retry from the UI clears a deadline a failed row still has, as it
/// clears the conversation it was parked on.
#[cfg(feature = "ops")]
#[tokio::test]
async fn a12_a_retry_from_the_ui_clears_the_deadline() {
    let Some((_db, pool)) = fresh().await else { return };
    let (ask, fence) = claimed_ask(&pool).await;
    let task = crate::agent::AgentTask {
        id: &ask.id,
        run_id: &ask.run_id,
        name: "ask",
        fence,
        attempt: ask.attempt,
        deadline_secs: 900,
    };
    dispatch_agent_task(&pool, &task, &call("t-d4")).await.unwrap();
    // Failed by a path that leaves the parked shape behind (a stop's).
    sqlx::query("UPDATE task_runs SET status = 'failed' WHERE id = $1")
        .bind(&ask.id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(deadline_of(&pool, &ask.id).await.is_some());
    assert!(retry_task_from_ui_by(&pool, &ask.id, None).await.unwrap());
    assert_eq!(deadline_of(&pool, &ask.id).await, None);
    assert_eq!(task_row(&pool, &ask.id).await.2, None);
}

/// A11, the store's half: an agent's floor is kept, read back as written, and
/// found for every run its conversations start and the runs those start; a
/// run no conversation started has none.
#[tokio::test]
async fn a11_an_agents_floor_reaches_its_conversations_runs_and_theirs() {
    let Some((_db, pool)) = fresh().await else { return };
    assert!(!any_agent_floor(&pool).await.unwrap(), "no agent has one yet");
    let floor: crate::isolation::IsolationSpec =
        serde_json::from_value(json!({"runtime_class": "gvisor", "drop_all_capabilities": true})).unwrap();
    let floored = AgentSpec { isolation: Some(floor.clone()), ..spec("triage") };
    let (made, _) = put_agent(&pool, "triage", &spec("triage"), None).await.unwrap();
    let (changed, _) = put_agent(&pool, "triage", &floored, None).await.unwrap();
    assert_eq!((made.version, changed.version), (1, 2), "a floor is a change");
    assert_eq!(changed.isolation.as_ref(), Some(&floor), "read back as written");
    assert!(any_agent_floor(&pool).await.unwrap());

    let c = create_conversation(&pool, "triage", None, None, None).await.unwrap().0;
    let run = step_run(&pool, &c.id, "1.0:workflow").await.unwrap();
    assert_eq!(agent_floor_of_run(&pool, &run).await.unwrap(), Some(Ok(floor.clone())));

    // A run the conversation's run started (`type: workflow`) is held to it too.
    let dag = DagGraph::from_yaml(YAML).unwrap();
    let child = super::super::create_run(&pool, &dag, YAML).await.unwrap();
    sqlx::query("UPDATE task_runs SET sub_run_id = $1 WHERE run_id = $2")
        .bind(&child)
        .bind(&run)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(agent_floor_of_run(&pool, &child).await.unwrap(), Some(Ok(floor.clone())));

    // A run no conversation started, and an agent with no floor: none.
    let plain = super::super::create_run(&pool, &dag, YAML).await.unwrap();
    assert_eq!(agent_floor_of_run(&pool, &plain).await.unwrap(), None);
    put_agent(&pool, "triage", &spec("triage"), None).await.unwrap();
    assert_eq!(agent_floor_of_run(&pool, &run).await.unwrap(), None, "taken off, it holds no more");

    // A stored floor this build cannot read (a newer build's field, during an
    // upgrade) is never read as no floor: it is why the task is refused.
    sqlx::query("UPDATE agents SET isolation = 'runtime_class=gvisor\nfuture_field=on' WHERE name = 'triage'")
        .execute(&pool)
        .await
        .unwrap();
    let why = agent_floor_of_run(&pool, &run).await.unwrap().expect("a floor is stored").unwrap_err();
    assert!(why.starts_with("agent triage's isolation floor, as stored, does not parse"), "{why}");
    assert!(why.contains("future_field"), "it names what it cannot read: {why}");
    put_agent(&pool, "triage", &spec("triage"), None).await.unwrap();

    // A floor that is no floor is the caller's mistake.
    let root: crate::isolation::IsolationSpec = serde_json::from_value(json!({"run_as_user": 0})).unwrap();
    let err = put_agent(&pool, "triage", &AgentSpec { isolation: Some(root), ..spec("") }, None).await.unwrap_err();
    assert!(err.is::<Invalid>(), "{err}");
}
