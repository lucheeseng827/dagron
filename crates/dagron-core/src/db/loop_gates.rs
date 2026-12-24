//! A `repeat:` loop over a `type: workflow` task, kept as a conversation
//! (A2): one file, compiled into each backend's `conversation` module, so
//! both answer to the same tests. SQLite on a file of its own; Postgres on a
//! database of its own (`TEST_DATABASE_URL`, skipped without it).

use super::super::{advance_ready_tasks, cancel_run, claim_ready, create_run, reconcile_subworkflows, rerun_all};
use super::*;
use crate::conversation::loop_turn;
use crate::dag::DagGraph;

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
    let path = std::env::temp_dir().join(format!("module54_loop_{}.db", Uuid::new_v4()));
    let pool = super::super::init_pool(path.to_str().unwrap()).await.unwrap();
    Some((Fixture(path), pool))
}

#[cfg(feature = "postgres")]
async fn fresh() -> Option<(super::super::migration_lock_tests::OwnDatabase, Pool)> {
    let db = super::super::migration_lock_tests::OwnDatabase::new().await?;
    let pool = super::super::init_pool(&db.url).await.unwrap();
    Some((db, pool))
}

const CHILD: &str = "name: turn\ntasks:\n  - { name: c, command: [\"true\"] }\n";
const PARENT: &str = "name: conversation\ntasks:\n  - { name: turn, type: workflow, workflow: turn, repeat: { until: \"{{ output }} == done\", max_iterations: 5 } }\n  - name: after\n    command: [\"true\"]\n    depends_on: [turn]\n";

/// Claim the loop's trigger and park it on a new child run, as the engine
/// does: `(task_id, child_run)`.
async fn take_turn(pool: &Pool, run: &str) -> (String, String) {
    advance_ready_tasks(pool).await.unwrap();
    let claimed = claim_ready(pool, "w", 10).await.unwrap();
    let trigger = claimed.iter().find(|t| t.name == "turn").expect("the trigger is claimed");
    let child = create_run(pool, &DagGraph::from_yaml(CHILD).unwrap(), CHILD).await.unwrap();
    let parked = park_loop_turn(
        pool,
        &loop_turn::Turn {
            task_id: &trigger.id,
            run_id: run,
            task_name: &trigger.name,
            workflow: "turn",
            iteration: trigger.attempt + 1,
            logical_attempt: trigger.logical_attempt,
            fence: trigger.version + 1,
            child_run_id: &child,
        },
    )
    .await
    .unwrap();
    assert!(parked, "the trigger parks on its turn");
    (trigger.id.clone(), child)
}

async fn end_child(pool: &Pool, child: &str, status: &str, output: &str) {
    sqlx::query("UPDATE workflow_runs SET status = $1, output = $2 WHERE id = $3")
        .bind(status)
        .bind(output)
        .bind(child)
        .execute(pool)
        .await
        .unwrap();
}

async fn loop_of(pool: &Pool, task_id: &str) -> String {
    sqlx::query_scalar::<_, Option<String>>("SELECT loop_conversation FROM task_runs WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .unwrap()
        .expect("the trigger names its loop's conversation")
}

/// `(agent, key, status, event_seq, seen_seq)` of a conversation.
async fn conversation_row(pool: &Pool, id: &str) -> (String, Option<String>, String, i64, i64) {
    sqlx::query_as("SELECT agent, conversation_key, status, event_seq, seen_seq FROM conversations WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// `(step_key, turn, kind, status, output, error)` of each step, in order.
async fn steps(pool: &Pool, id: &str) -> Vec<(String, i64, String, String, Option<String>, Option<String>)> {
    sqlx::query_as(
        "SELECT step_key, turn, kind, status, output, error FROM conversation_journal
         WHERE conversation_id = $1 ORDER BY seq",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap()
}

fn doc(s: &Option<String>) -> serde_json::Value {
    serde_json::from_str(s.as_deref().unwrap()).unwrap()
}

#[tokio::test]
async fn a_loops_turns_are_one_conversations_journal() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();

    // Turn 1: the conversation is made, the turn's message read at once and
    // its step started with the child run.
    let (task, child1) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    let key = loop_turn::key(&run, "turn");
    assert_eq!(
        conversation_row(&pool, &id).await,
        (loop_turn::AGENT.to_string(), Some(key), OPEN.to_string(), 1, 1)
    );
    let s = steps(&pool, &id).await;
    assert_eq!((s[0].0.as_str(), s[0].1, s[0].2.as_str(), s[0].3.as_str()), ("1.0:workflow", 1, "workflow", "started"));
    assert_eq!(doc(&s[0].4)["run_id"], child1.as_str());
    assert_eq!(doc(&s[0].4)["iteration"], 1);
    // Read as it is sent: nothing in it for a worker serving `loop`.
    assert!(claim_activations(&pool, "worker", &[loop_turn::AGENT.to_string()], 10).await.unwrap().is_empty());

    // The child says "continue": the turn's step ends with its output, the
    // message is answered, and the loop goes on, its conversation open.
    end_child(&pool, &child1, "succeeded", "continue").await;
    assert!(reconcile_subworkflows(&pool).await.unwrap().done.is_empty(), "the loop goes on");
    let s = steps(&pool, &id).await;
    assert_eq!(s[0].3, "succeeded");
    let ended = doc(&s[0].4);
    assert_eq!((ended["status"].as_str(), ended["output"].as_str()), (Some("succeeded"), Some("continue")));
    let answer: Option<String> =
        sqlx::query_scalar("SELECT answer FROM conversation_events WHERE conversation_id = $1 AND seq = 1")
            .bind(&id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(answer.as_deref(), Some("continue"));
    assert_eq!(conversation_row(&pool, &id).await.2, OPEN);

    // Turn 2, in the same conversation: "done" ends the loop and closes it.
    let (task2, child2) = take_turn(&pool, &run).await;
    assert_eq!(task2, task);
    assert_eq!(loop_of(&pool, &task).await, id, "one conversation through the loop");
    end_child(&pool, &child2, "succeeded", "done").await;
    assert_eq!(reconcile_subworkflows(&pool).await.unwrap().done, vec![(task.clone(), true)]);
    let s = steps(&pool, &id).await;
    assert_eq!(s.len(), 2);
    assert_eq!((s[1].0.as_str(), s[1].1, s[1].3.as_str()), ("2.0:workflow", 2, "succeeded"));
    assert_eq!(doc(&s[1].4)["iteration"], 2);
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED);
}

#[tokio::test]
async fn a_turn_whose_run_fails_fails_its_step_and_ends_the_loop() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    let (task, child) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    end_child(&pool, &child, "failed", "boom").await;
    assert_eq!(reconcile_subworkflows(&pool).await.unwrap().done, vec![(task, false)]);
    let s = steps(&pool, &id).await;
    assert_eq!(s[0].3, "failed");
    assert!(s[0].5.as_deref().unwrap_or_default().contains("ended failed"), "{:?}", s[0].5);
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED);
}

#[tokio::test]
async fn cancelling_the_run_ends_the_turn_and_closes_the_loop() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    let (task, _child) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    cancel_run(&pool, &run).await.unwrap();
    let s = steps(&pool, &id).await;
    assert_eq!(s[0].3, "failed");
    assert_eq!(doc(&s[0].4)["status"], "cancelled");
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED);
}

#[tokio::test]
async fn a_trigger_that_cannot_park_writes_no_turn() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    advance_ready_tasks(&pool).await.unwrap();
    let claimed = claim_ready(&pool, "w", 10).await.unwrap();
    let trigger = claimed.iter().find(|t| t.name == "turn").unwrap();
    let child = create_run(&pool, &DagGraph::from_yaml(CHILD).unwrap(), CHILD).await.unwrap();
    // A stale fence: the trigger is not this claim's any more.
    let parked = park_loop_turn(
        &pool,
        &loop_turn::Turn {
            task_id: &trigger.id,
            run_id: &run,
            task_name: &trigger.name,
            workflow: "turn",
            iteration: trigger.attempt + 1,
            logical_attempt: trigger.logical_attempt,
            fence: trigger.version,
            child_run_id: &child,
        },
    )
    .await
    .unwrap();
    assert!(!parked);
    let made: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversations WHERE agent = $1")
        .bind(loop_turn::AGENT)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(made, 0, "nothing written where the trigger did not park");
}

#[tokio::test]
async fn cancelling_a_loop_claimed_between_turns_closes_it() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    let (task, child) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    end_child(&pool, &child, "succeeded", "continue").await;
    assert!(reconcile_subworkflows(&pool).await.unwrap().done.is_empty(), "the loop goes on");
    // Claimed for its next turn, not yet parked on it, as the run is cancelled.
    advance_ready_tasks(&pool).await.unwrap();
    let claimed = claim_ready(&pool, "w", 10).await.unwrap();
    assert!(claimed.iter().any(|t| t.id == task), "claimed for turn 2");
    cancel_run(&pool, &run).await.unwrap();
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED);
    let s = steps(&pool, &id).await;
    assert_eq!((s.len(), s[0].3.as_str()), (1, "succeeded"), "the finished turn stays as it ended");
}

#[tokio::test]
async fn a_reruns_first_turn_is_a_turn_of_its_own() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    let (task, child1) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    end_child(&pool, &child1, "failed", "boom").await;
    assert_eq!(reconcile_subworkflows(&pool).await.unwrap().done, vec![(task.clone(), false)]);
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED);

    // The run ends as its loop failed.
    sqlx::query("UPDATE workflow_runs SET status = 'failed', finished_at = $1 WHERE id = $2")
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(&run)
        .execute(&pool)
        .await
        .unwrap();
    // The rerun begins the loop again at iteration 1: its turn is a new
    // message and a new step, in the loop's conversation opened again.
    assert!(rerun_all(&pool, &run).await.unwrap().is_some(), "the run is rerun");
    let (task2, child2) = take_turn(&pool, &run).await;
    assert_eq!(task2, task);
    assert_eq!(loop_of(&pool, &task).await, id, "the loop's one conversation");
    let row = conversation_row(&pool, &id).await;
    assert_eq!((row.2.as_str(), row.3), (OPEN, 2), "a second message");
    let s = steps(&pool, &id).await;
    assert_eq!(s.len(), 2, "{s:?}");
    assert_eq!((s[1].0.as_str(), s[1].3.as_str()), ("2.0:workflow", "started"));
    assert_eq!(doc(&s[1].4)["run_id"], child2.as_str());
    assert_eq!(doc(&s[1].4)["iteration"], 1);
    end_child(&pool, &child2, "succeeded", "done").await;
    assert_eq!(reconcile_subworkflows(&pool).await.unwrap().done, vec![(task, true)]);
    assert_eq!(steps(&pool, &id).await[1].3, "succeeded");
}

#[tokio::test]
async fn a_loops_conversation_is_the_engines_alone() {
    let Some((_db, pool)) = fresh().await else { return };
    let invalid = |e: anyhow::Error| e.downcast_ref::<crate::conversation::Invalid>().is_some();
    // Not made by a caller, under any key: the engine would adopt it.
    let made = create_conversation(&pool, loop_turn::AGENT, Some("run:x/turn"), None, None).await;
    assert!(made.is_err_and(invalid), "a caller makes no loop conversation");

    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    let (task, _child) = take_turn(&pool, &run).await;
    let id = loop_of(&pool, &task).await;
    let sent = append_event(&pool, &id, "message", &serde_json::json!({}), None, None).await;
    assert!(sent.is_err_and(invalid), "a caller appends nothing to it");
    assert!(close_conversation(&pool, &id).await.is_err_and(invalid), "nor closes it");
    let row = conversation_row(&pool, &id).await;
    assert_eq!((row.2.as_str(), row.3), (OPEN, 1), "as the engine left it");
}

/// The connections waiting on a lock, of the test's own database.
#[cfg(feature = "postgres")]
async fn lock_waiters(pool: &Pool) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[cfg(feature = "postgres")]
async fn until_waiting(pool: &Pool, n: i64) {
    for _ in 0..500 {
        if lock_waiters(pool).await >= n {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{n} waiters never came");
}

/// A turn that parks while a stop of its run is under way: the park holds the
/// task's row first, the stop waits on it, and the stop takes the turn in,
/// its child stopped and its loop closed, rather than passing over a task it
/// read claimed and then found parked. Forced, not timed: the trigger's row is
/// held until both the park and the stop wait on it, the park first.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn a_turn_that_parks_as_its_run_is_stopped_is_stopped_with_it() {
    let Some((_db, pool)) = fresh().await else { return };
    let run = create_run(&pool, &DagGraph::from_yaml(PARENT).unwrap(), PARENT).await.unwrap();
    advance_ready_tasks(&pool).await.unwrap();
    let claimed = claim_ready(&pool, "w", 10).await.unwrap();
    let trigger = claimed.iter().find(|t| t.name == "turn").unwrap().clone();
    let child = create_run(&pool, &DagGraph::from_yaml(CHILD).unwrap(), CHILD).await.unwrap();

    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM task_runs WHERE id = $1 FOR UPDATE")
        .bind(&trigger.id)
        .execute(&mut *holder)
        .await
        .unwrap();
    let park = {
        let (pool, trigger, run, child) = (pool.clone(), trigger.clone(), run.clone(), child.clone());
        tokio::spawn(async move {
            park_loop_turn(
                &pool,
                &loop_turn::Turn {
                    task_id: &trigger.id,
                    run_id: &run,
                    task_name: &trigger.name,
                    workflow: "turn",
                    iteration: trigger.attempt + 1,
                    logical_attempt: trigger.logical_attempt,
                    fence: trigger.version + 1,
                    child_run_id: &child,
                },
            )
            .await
            .unwrap()
        })
    };
    until_waiting(&pool, 1).await;
    let stop = {
        let (pool, run) = (pool.clone(), run.clone());
        tokio::spawn(async move { cancel_run(&pool, &run).await.unwrap() })
    };
    until_waiting(&pool, 2).await;
    holder.commit().await.unwrap();
    assert!(park.await.unwrap(), "the park was first in line");
    stop.await.unwrap();

    let id = loop_of(&pool, &trigger.id).await;
    assert_eq!(conversation_row(&pool, &id).await.2, crate::conversation::CLOSED, "the stop closed the loop");
    let s = steps(&pool, &id).await;
    assert_eq!((s.len(), s[0].3.as_str()), (1, "failed"));
    assert_eq!(doc(&s[0].4)["status"], "cancelled");
    let (task, child_status): (String, String) = sqlx::query_as(
        "SELECT t.status, COALESCE(w.stopping_as, w.status) FROM task_runs t JOIN workflow_runs w ON w.id = t.sub_run_id
         WHERE t.id = $1",
    )
    .bind(&trigger.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((task.as_str(), child_status.as_str()), ("cancelled", "cancelled"), "the trigger and its child stopped");
}

