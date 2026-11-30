//! What a run's attestation is built from and kept in, the store's half
//! (`dagron_crypto::attest`), on either backend: this file is included by
//! both, as `agent_gates.rs` is.

use super::*;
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
    let path = std::env::temp_dir().join(format!("module54_attest_{}.db", uuid::Uuid::new_v4()));
    let pool = crate::db::init_pool(path.to_str().unwrap()).await.unwrap();
    Some((Fixture(path), pool))
}

#[cfg(feature = "postgres")]
async fn fresh() -> Option<(super::migration_lock_tests::OwnDatabase, Pool)> {
    let db = super::migration_lock_tests::OwnDatabase::new().await?;
    let pool = crate::db::init_pool(&db.url).await.unwrap();
    Some((db, pool))
}

const YAML: &str = "name: sealed\ntasks:\n  - name: a\n    command: [\"true\"]\n";

/// T1, the store's half: the envelope a task goes out under is kept with the
/// claim it went out under, fenced on it, kept past the task's end, and read
/// only while that claim is the task's: a later attempt that goes out with
/// none does not inherit the earlier one's.
#[tokio::test]
async fn t1_the_envelope_a_task_goes_out_under_is_its_claim_s() {
    let Some((_db, pool)) = fresh().await else { return };
    create_run(&pool, &DagGraph::from_yaml(YAML).unwrap(), YAML).await.unwrap();
    advance_ready_tasks(&pool).await.unwrap();
    let task = claim_ready(&pool, "engine", 1).await.unwrap().pop().expect("claimed");
    let fence = task.version + 1;
    assert_eq!(dispatched_isolation(&pool, &task.id).await.unwrap(), None, "none recorded yet");

    let floored = "drop_all_capabilities=true\nruntime_class=gvisor";
    assert!(!record_dispatched_isolation(&pool, &task.id, fence + 1, floored).await.unwrap(), "not this claim's");
    assert!(record_dispatched_isolation(&pool, &task.id, fence, floored).await.unwrap());
    assert_eq!(dispatched_isolation(&pool, &task.id).await.unwrap().as_deref(), Some(floored));
    // Ended under the claim it went out under: the envelope is still its, as
    // the run's attestation reads it once the run has ended.
    assert!(mark_task_succeeded(&pool, &task.id, "engine", fence, None).await.unwrap());
    assert_eq!(dispatched_isolation(&pool, &task.id).await.unwrap().as_deref(), Some(floored), "kept past its end");

    // The claim lapses and the task is claimed again: the envelope the first
    // claim went out under is not this one's.
    sqlx::query("UPDATE task_runs SET status = 'ready', claimed_by = NULL WHERE id = $1")
        .bind(&task.id)
        .execute(&pool)
        .await
        .unwrap();
    let again = claim_ready(&pool, "engine", 1).await.unwrap().pop().expect("claimed again");
    assert_eq!(again.id, task.id);
    assert_eq!(dispatched_isolation(&pool, &task.id).await.unwrap(), None, "a later claim inherits nothing");
}

/// T3, the store's half: one key, one chain. Appends made at once go in turn,
/// each onto the record before it, and an end is appended once.
#[tokio::test]
async fn t3_appends_made_at_once_make_one_chain() {
    let Some((_db, pool)) = fresh().await else { return };
    let sign = |end: &'static str| {
        move |prev: Option<&str>| -> anyhow::Result<crate::models::SignedAttestation> {
            Ok(crate::models::SignedAttestation {
                digest: format!("digest-{end}"),
                bytes: format!("{end} after {}", prev.unwrap_or("nothing")),
                signature: "sig".into(),
            })
        }
    };
    let (a, b, c, d) = tokio::join!(
        append_attestation(&pool, "key-1", "end-a", "run-1", sign("a")),
        append_attestation(&pool, "key-1", "end-b", "run-1", sign("b")),
        append_attestation(&pool, "key-1", "end-c", "run-2", sign("c")),
        append_attestation(&pool, "key-2", "end-d", "run-2", sign("d")),
    );
    for got in [&a, &b, &c, &d] {
        assert!(matches!(got.as_ref().unwrap(), crate::models::AttestationAppended::New { .. }), "{got:?}");
    }
    assert_eq!(
        append_attestation(&pool, "key-1", "end-a", "run-1", sign("a")).await.unwrap(),
        crate::models::AttestationAppended::Already,
        "an end is appended once"
    );

    let mut chain = run_attestations(&pool, "run-1").await.unwrap();
    chain.extend(run_attestations(&pool, "run-2").await.unwrap());
    let mut key_1: Vec<_> = chain.iter().filter(|s| s.key_id == "key-1").collect();
    key_1.sort_by_key(|s| s.seq);
    assert_eq!(key_1.iter().map(|s| s.seq).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(key_1[0].prev, None, "the first link");
    for pair in key_1.windows(2) {
        assert_eq!(pair[1].prev.as_deref(), Some(pair[0].digest.as_str()), "each onto the one before");
        assert!(pair[1].bytes.ends_with(&pair[0].digest), "signed knowing it: {}", pair[1].bytes);
    }
    let key_2: Vec<_> = chain.iter().filter(|s| s.key_id == "key-2").collect();
    assert_eq!((key_2.len(), key_2[0].seq, key_2[0].prev.as_deref()), (1, 1, None), "a chain of its own");
}

/// A chain is read back a page at a time, in order, and a record by its place.
#[tokio::test]
async fn a_chain_is_read_back_in_order() {
    let Some((_db, pool)) = fresh().await else { return };
    for i in 1..=5 {
        let end = format!("end-{i}");
        append_attestation(&pool, "key-1", &end, "run", |prev| {
            Ok(crate::models::SignedAttestation {
                digest: format!("d{i}"),
                bytes: format!("{i} after {}", prev.unwrap_or("-")),
                signature: "s".into(),
            })
        })
        .await
        .unwrap();
    }
    let page = attestation_chain(&pool, "key-1", 1, 2).await.unwrap();
    assert_eq!(page.iter().map(|s| s.seq).collect::<Vec<_>>(), [2, 3]);
    assert_eq!(page[0].prev.as_deref(), Some("d1"));
    assert!(attestation_chain(&pool, "key-1", 5, 10).await.unwrap().is_empty());
    assert!(attestation_chain(&pool, "key-2", 0, 10).await.unwrap().is_empty());
    assert_eq!(attestation_at(&pool, "key-1", 4).await.unwrap().map(|s| s.digest).as_deref(), Some("d4"));
    assert_eq!(attestation_at(&pool, "key-1", 9).await.unwrap(), None);
}
