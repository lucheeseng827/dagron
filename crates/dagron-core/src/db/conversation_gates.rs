//! The conversation contract's conformance gates, C1–C8: one file,
//! compiled into each backend's `conversation` module, so both answer to the
//! same tests. SQLite runs each on a file of its own; Postgres on a database
//! of its own (`TEST_DATABASE_URL`, skipped without it), since a claim takes
//! whatever is claimable.
//!
//! Only what a worker and the API call is used here, so the gates run in a
//! build without `ops`, which is how `scripts/ci-test.sh` runs them.

use serde_json::json;

use super::*;
use crate::conversation::{Invalid, StepStatus};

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
    let path = std::env::temp_dir().join(format!("module54_conversation_{}.db", Uuid::new_v4()));
    let pool = super::super::init_pool(path.to_str().unwrap()).await.unwrap();
    Some((Fixture(path), pool))
}

#[cfg(feature = "postgres")]
async fn fresh() -> Option<(super::super::migration_lock_tests::OwnDatabase, Pool)> {
    let db = super::super::migration_lock_tests::OwnDatabase::new().await?;
    let pool = super::super::init_pool(&db.url).await.unwrap();
    Some((db, pool))
}

/// Put a holder's lease in the past, as if its worker died: `$1` binds by
/// position on both backends.
async fn lapse(pool: &Pool, id: &str) {
    sqlx::query("UPDATE conversations SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

fn agents(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

async fn conversation(pool: &Pool) -> Conversation {
    create_conversation(pool, "triage", None, Some(&json!({"history": []})), Some("user:1")).await.unwrap().0
}

async fn send(pool: &Pool, id: &str, text: &str) -> i64 {
    match append_event(pool, id, "message", &json!({ "text": text }), None, Some("user:1")).await.unwrap() {
        Appended::New { seq } => seq,
        other => panic!("append: {other:?}"),
    }
}

async fn claim_one(pool: &Pool, holder: &str) -> Option<Activation> {
    let mut got = claim_activations(pool, holder, &agents(&["triage"]), 10).await.unwrap();
    assert!(got.len() <= 1, "one conversation in these tests");
    got.pop()
}

fn step(key: &str, turn: i64, status: StepStatus, output: serde_json::Value) -> NewStep {
    NewStep {
        step_key: key.to_string(),
        turn,
        kind: "tool".to_string(),
        status,
        input_hash: None,
        output: Some(output),
        error: None,
    }
}

fn done_through(seq: i64) -> Completion {
    Completion { read_through: seq, seen_through: seq, wake_at: None, state: None, answers: Vec::new() }
}

#[tokio::test]
async fn a_conversation_is_made_once_per_key_and_its_inbox_counts_up() {
    let Some((_db, pool)) = fresh().await else { return };
    let (first, made) = create_conversation(&pool, "triage", Some("ticket-7"), None, None).await.unwrap();
    assert!(made);
    let (again, made) = create_conversation(&pool, "triage", Some("ticket-7"), Some(&json!({"x": 1})), None)
        .await
        .unwrap();
    assert!(!made, "the key names the one already made");
    assert_eq!(again.id, first.id);
    assert_eq!(again.state, json!({}), "a get leaves its state as it was");
    let (other, made) = create_conversation(&pool, "support", Some("ticket-7"), None, None).await.unwrap();
    assert!(made && other.id != first.id, "a key is per agent");

    assert_eq!(send(&pool, &first.id, "one").await, 1);
    assert_eq!(send(&pool, &first.id, "two").await, 2);
    pool.close().await;
}

/// C1: one holder at a time.
#[tokio::test]
async fn c1_one_holder_at_a_time() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    send(&pool, &c.id, "hello").await;

    let triage = agents(&["triage"]);
    let (a, b) = tokio::join!(
        claim_activations(&pool, "worker-a", &triage, 1),
        claim_activations(&pool, "worker-b", &triage, 1),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.len() + b.len(), 1, "exactly one claim wins: {a:?} {b:?}");
    let won = a.into_iter().chain(b).next().unwrap();
    assert_eq!(won.events.len(), 1);
    assert_eq!(won.conversation.version, c.version + 1, "the fence is the version after the claim");
    assert!(claim_one(&pool, "worker-c").await.is_none(), "held, and its lease is live");

    // A worker claims only the agents it serves.
    let other = create_conversation(&pool, "support", None, None, None).await.unwrap().0;
    send(&pool, &other.id, "invoice").await;
    assert!(claim_one(&pool, "worker-c").await.is_none());
    assert!(claim_activations(&pool, "worker-c", &[], 10).await.unwrap().is_empty());
    pool.close().await;
}

/// C2 and C4: a lapsed lease is taken over by the next claim, and the old
/// holder's every write is refused and changes nothing.
#[tokio::test]
async fn c2_c4_a_lapsed_lease_is_taken_over_and_the_old_holder_fenced_out() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let turn = send(&pool, &c.id, "hello").await;
    let old = claim_one(&pool, "worker-a").await.unwrap();

    lapse(&pool, &c.id).await;
    let new = claim_one(&pool, "worker-b").await.expect("a lapsed lease is claimable");
    assert_eq!(new.fence(), old.fence() + 1);
    assert_eq!(new.events.len(), 1, "nothing was consumed");

    let s = step(&format!("{turn}.0:fetch"), turn, StepStatus::Succeeded, json!("late"));
    assert_eq!(record_step(&pool, &c.id, "worker-a", old.fence(), &s).await.unwrap(), Recorded::Stale);
    assert!(!renew_activation(&pool, &c.id, "worker-a", old.fence()).await.unwrap());
    assert!(!release_activation(&pool, &c.id, "worker-a", old.fence()).await.unwrap());
    assert_eq!(
        complete_activation(&pool, &c.id, "worker-a", old.fence(), &done_through(turn)).await.unwrap(),
        Ended::Stale
    );

    // The new holder sees none of it: no journal, nothing read.
    let s = step(&format!("{turn}.0:fetch"), turn, StepStatus::Succeeded, json!("fresh"));
    assert!(matches!(record_step(&pool, &c.id, "worker-b", new.fence(), &s).await.unwrap(), Recorded::Written { .. }));
    assert!(renew_activation(&pool, &c.id, "worker-b", new.fence()).await.unwrap());
    assert!(release_activation(&pool, &c.id, "worker-b", new.fence()).await.unwrap());
    let back = claim_one(&pool, "worker-c").await.unwrap();
    assert_eq!(back.conversation.read_seq, 0);
    assert_eq!(back.journal.len(), 1);
    assert_eq!(back.journal[0].output, Some(json!("fresh")));
    pool.close().await;
}

/// C3: a step recorded once is never recorded twice; the next activation
/// replays the first result.
#[tokio::test]
async fn c3_a_step_is_recorded_once_and_replayed() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let turn = send(&pool, &c.id, "hello").await;
    let a = claim_one(&pool, "worker-a").await.unwrap();
    let f = a.fence();

    let fetch = format!("{turn}.0:fetch");
    let first = step(&fetch, turn, StepStatus::Succeeded, json!({"rows": 3}));
    let Recorded::Written { seq } = record_step(&pool, &c.id, "worker-a", f, &first).await.unwrap() else {
        panic!("first write")
    };
    let again = step(&fetch, turn, StepStatus::Failed, json!(null));
    let again = NewStep { error: Some("a second run".into()), ..again };
    match record_step(&pool, &c.id, "worker-a", f, &again).await.unwrap() {
        Recorded::Existing(e) => {
            assert_eq!((e.seq, e.status, e.output), (seq, StepStatus::Succeeded, Some(json!({"rows": 3}))));
        }
        other => panic!("the first write wins: {other:?}"),
    }

    // A long step's own marker: started, then finished once.
    let call = format!("{turn}.1:llm");
    let started = step(&call, turn, StepStatus::Started, json!(null));
    let started = NewStep { output: None, ..started };
    let Recorded::Written { seq: call_seq } = record_step(&pool, &c.id, "worker-a", f, &started).await.unwrap() else {
        panic!("started")
    };
    let finished = step(&call, turn, StepStatus::Succeeded, json!("an answer"));
    assert_eq!(record_step(&pool, &c.id, "worker-a", f, &finished).await.unwrap(), Recorded::Written { seq: call_seq });
    let refinished = step(&call, turn, StepStatus::Succeeded, json!("another answer"));
    assert!(matches!(record_step(&pool, &c.id, "worker-a", f, &refinished).await.unwrap(), Recorded::Existing(_)));

    // The worker dies before completing: the next activation replays both.
    lapse(&pool, &c.id).await;
    let b = claim_one(&pool, "worker-b").await.unwrap();
    let replay: Vec<_> = b.journal.iter().map(|e| (e.step_key.as_str(), e.status, e.output.clone())).collect();
    assert_eq!(
        replay,
        vec![
            (fetch.as_str(), StepStatus::Succeeded, Some(json!({"rows": 3}))),
            (call.as_str(), StepStatus::Succeeded, Some(json!("an answer"))),
        ]
    );

    // A finished turn's journal is not handed out again.
    assert_eq!(complete_activation(&pool, &c.id, "worker-b", b.fence(), &done_through(turn)).await.unwrap(), Ended::Done);
    let next = send(&pool, &c.id, "and then").await;
    let c3 = claim_one(&pool, "worker-c").await.unwrap();
    assert_eq!(c3.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![next]);
    assert!(c3.journal.is_empty());
    pool.close().await;
}

/// C5: an event appended twice under one idempotency key is one event.
#[tokio::test]
async fn c5_an_idempotency_key_appends_once() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let first = append_event(&pool, &c.id, "message", &json!("hi"), Some("msg-1"), None).await.unwrap();
    let again = append_event(&pool, &c.id, "message", &json!("hi"), Some("msg-1"), None).await.unwrap();
    assert_eq!((first, again), (Appended::New { seq: 1 }, Appended::Duplicate { seq: 1 }));
    assert_eq!(
        append_event(&pool, &c.id, "message", &json!("hi"), Some("msg-2"), None).await.unwrap(),
        Appended::New { seq: 2 },
        "the duplicate gave its number back"
    );
    let a = claim_one(&pool, "worker-a").await.unwrap();
    assert_eq!(a.events.len(), 2);
    pool.close().await;
}

/// C6: a handler parked on `wait_for_event` is not claimed again until a new
/// event arrives; then it gets the event it parked on and the new one.
#[tokio::test]
async fn c6_a_parked_handler_waits_for_a_new_event() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let turn = send(&pool, &c.id, "deploy?").await;
    let a = claim_one(&pool, "worker-a").await.unwrap();
    let park = Completion { read_through: 0, seen_through: turn, wake_at: None, state: Some(json!({"asked": true})), answers: Vec::new() };
    assert_eq!(complete_activation(&pool, &c.id, "worker-a", a.fence(), &park).await.unwrap(), Ended::Done);
    assert!(claim_one(&pool, "worker-b").await.is_none(), "nothing new: it stays parked");

    let answer = send(&pool, &c.id, "yes").await;
    let b = claim_one(&pool, "worker-b").await.expect("a new event wakes it");
    assert_eq!(b.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![turn, answer]);
    assert_eq!(b.conversation.state, json!({"asked": true}));

    // An event that arrives while it runs leaves it claimable at once.
    let late = send(&pool, &c.id, "also this").await;
    assert_eq!(complete_activation(&pool, &c.id, "worker-b", b.fence(), &done_through(answer)).await.unwrap(), Ended::Done);
    let c3 = claim_one(&pool, "worker-c").await.expect("the late event");
    assert_eq!(c3.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![late]);
    pool.close().await;
}

/// C7: a timer makes a conversation claimable with no new event.
#[tokio::test]
async fn c7_a_timer_wakes_it_with_no_new_event() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let turn = send(&pool, &c.id, "remind me").await;

    let a = claim_one(&pool, "worker-a").await.unwrap();
    let later = (chrono::Utc::now() + chrono::TimeDelta::hours(1)).to_rfc3339();
    let sleep = Completion { read_through: 0, seen_through: turn, wake_at: Some(later), state: None, answers: Vec::new() };
    complete_activation(&pool, &c.id, "worker-a", a.fence(), &sleep).await.unwrap();
    assert!(claim_one(&pool, "worker-b").await.is_none(), "its timer has not passed");

    // Its timer, put in the past as a sleep that has run out.
    let b = {
        sqlx::query("UPDATE conversations SET wake_at = '2000-01-01T00:00:00+00:00' WHERE id = $1")
            .bind(&c.id)
            .execute(&pool)
            .await
            .unwrap();
        claim_one(&pool, "worker-b").await.expect("a timer that has passed wakes it")
    };
    assert_eq!(b.events.len(), 1, "the event it slept in is still unfinished");
    assert_eq!(complete_activation(&pool, &c.id, "worker-b", b.fence(), &done_through(turn)).await.unwrap(), Ended::Done);
    assert!(claim_one(&pool, "worker-c").await.is_none(), "finished, and no timer");
    pool.close().await;
}

/// C8: a closed conversation takes no events and is never claimed.
#[tokio::test]
async fn c8_a_closed_conversation_takes_nothing_and_is_never_claimed() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    send(&pool, &c.id, "hello").await;
    assert!(close_conversation(&pool, &c.id).await.unwrap());
    assert!(!close_conversation(&pool, &c.id).await.unwrap(), "once");
    assert_eq!(
        append_event(&pool, &c.id, "message", &json!("late"), None, None).await.unwrap(),
        Appended::Closed
    );
    assert_eq!(
        append_event(&pool, "no-such-conversation", "message", &json!("x"), None, None).await.unwrap(),
        Appended::Missing
    );
    assert!(claim_one(&pool, "worker-a").await.is_none());
    pool.close().await;
}

/// What a caller cannot have is refused as theirs to fix, and changes nothing.
#[tokio::test]
async fn what_a_caller_cannot_have_is_refused_as_invalid() {
    let Some((_db, pool)) = fresh().await else { return };
    let invalid = |e: anyhow::Error| assert!(e.downcast_ref::<Invalid>().is_some(), "{e}");

    invalid(create_conversation(&pool, "bad name", None, None, None).await.unwrap_err());
    let c = conversation(&pool).await;
    let big = json!("x".repeat(crate::conversation::PAYLOAD_MAX_BYTES));
    invalid(append_event(&pool, &c.id, "message", &big, None, None).await.unwrap_err());
    invalid(append_event(&pool, &c.id, "has space", &json!(1), None, None).await.unwrap_err());

    let turn = send(&pool, &c.id, "hello").await;
    let a = claim_one(&pool, "worker-a").await.unwrap();
    let f = a.fence();
    invalid(record_step(&pool, &c.id, "worker-a", f, &step("1:fetch", turn, StepStatus::Succeeded, json!(1))).await.unwrap_err());
    let future = step("9.0:fetch", 9, StepStatus::Succeeded, json!(1));
    invalid(record_step(&pool, &c.id, "worker-a", f, &future).await.unwrap_err());
    let over = Completion { read_through: turn, seen_through: turn + 1, wake_at: None, state: None, answers: Vec::new() };
    invalid(complete_activation(&pool, &c.id, "worker-a", f, &over).await.unwrap_err());

    // None of it took: the activation is still the holder's, and can finish.
    assert_eq!(complete_activation(&pool, &c.id, "worker-a", f, &done_through(turn)).await.unwrap(), Ended::Done);
    let back = Completion { read_through: 0, seen_through: 0, wake_at: None, state: None, answers: Vec::new() };
    send(&pool, &c.id, "again").await;
    let b = claim_one(&pool, "worker-b").await.unwrap();
    invalid(complete_activation(&pool, &c.id, "worker-b", b.fence(), &back).await.unwrap_err());
    pool.close().await;
}


/// A step extends its holder's lease but never cuts it short: a runner
/// session holds a conversation on its own, longer lease.
#[tokio::test]
async fn a_step_never_shortens_its_holders_lease() {
    let Some((_db, pool)) = fresh().await else { return };
    let c = conversation(&pool).await;
    let turn = send(&pool, &c.id, "hello").await;
    let a = claim_one(&pool, "worker-a").await.unwrap();
    let far = "2999-01-01T00:00:00+00:00";
    sqlx::query("UPDATE conversations SET lease_expires_at = $1 WHERE id = $2")
        .bind(far)
        .bind(&c.id)
        .execute(&pool)
        .await
        .unwrap();
    let s = step(&format!("{turn}.0:fetch"), turn, StepStatus::Succeeded, json!(1));
    assert!(matches!(record_step(&pool, &c.id, "worker-a", a.fence(), &s).await.unwrap(), Recorded::Written { .. }));
    let lease: String = sqlx::query_scalar("SELECT lease_expires_at FROM conversations WHERE id = $1")
        .bind(&c.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(lease, far);

    // And a short one is extended.
    sqlx::query("UPDATE conversations SET lease_expires_at = '2000-01-01T00:00:00+00:00' WHERE id = $1")
        .bind(&c.id)
        .execute(&pool)
        .await
        .unwrap();
    let s = step(&format!("{turn}.1:more"), turn, StepStatus::Succeeded, json!(2));
    record_step(&pool, &c.id, "worker-a", a.fence(), &s).await.unwrap();
    let lease: String = sqlx::query_scalar("SELECT lease_expires_at FROM conversations WHERE id = $1")
        .bind(&c.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(lease > chrono::Utc::now().to_rfc3339(), "{lease}");
    pool.close().await;
}
