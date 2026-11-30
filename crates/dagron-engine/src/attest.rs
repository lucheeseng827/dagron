//! A run's attestation: a signed record of what it executed
//! (`dagron_crypto::attest`, `dagron.attestation.v1`), built from what the
//! datastore holds as the run ends, and appended to its signing key's chain.
//! One part of the end-of-run work ([`crate::run_end`]), so it is done once
//! per end, whichever engine does it, and survives a crash between a run's end
//! and its record.
//!
//! What each field is taken from:
//! - `spec_digest`: the run's own definition row, the spec text it was created
//!   from, written at its creation and never updated.
//! - each task's `command_digest`, `image` and `env_digest`: its stored spec,
//!   as expanded and dispatched. Env values are digested, never stored.
//! - each task's `isolation_digest`: the envelope its last claim went out under,
//!   after every floor, as the engine (or dagron-api, for a remote runner's
//!   job) recorded it at dispatch. Absent where that claim went out with none.
//! - its `output_digest`, `status` and `attempts`: the task row. Its exit code
//!   and start time are not kept by the row, and are left absent.
//!
//! Off unless `DAGRON_ATTEST_SIGNING_KEY` names a key: no record pretends to
//! more than was signed.

use anyhow::Result;
use dagron_core::db;
use dagron_core::dag::TaskSpec;
use dagron_core::models::{AttestationAppended, RunMaterial, SignedAttestation, TaskMaterial};
use dagron_crypto::attest::{self as att, Attestation, TaskRecord};
use dagron_crypto::bundle::{sha256_hex, SigningKey};

use crate::run_end::Undone;

/// What attests this engine's runs: its signing key, and the executor its
/// tasks run on.
pub(crate) struct Attester {
    key: SigningKey,
    key_id: String,
    executor: String,
}

impl Attester {
    pub(crate) fn new(key: SigningKey, executor: &str) -> Attester {
        let key_id = att::key_id(&key.verifying_key());
        Attester { key, key_id, executor: executor.to_string() }
    }

    /// The attester `DAGRON_ATTEST_SIGNING_KEY` names, or `None` where it is
    /// unset. A key that cannot be read is an error, at start.
    pub(crate) fn from_env(executor: &str) -> Result<Option<Attester>> {
        Ok(att::signing_key_from_env()?.map(|key| Attester::new(key, executor)))
    }

    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    /// The record of `run_id`'s end in `status` (the end's own status, which a
    /// rerun since does not change), before it is chained.
    pub(crate) fn record(&self, run_id: &str, status: &str, material: &RunMaterial) -> Attestation {
        Attestation::new(
            run_id,
            &material.workflow,
            sha256_hex(material.spec.as_bytes()),
            status,
            &material.created_at,
            material.finished_at.clone().unwrap_or_default(),
            env!("CARGO_PKG_VERSION"),
            &self.executor,
            material.tasks.iter().map(task_record).collect(),
        )
        .with_key_id(&self.key_id)
    }

    /// Attest `run_id`'s end `end` (its outbox event) in `status`: built,
    /// chained onto the key's last record, signed and appended, once. The end
    /// was written as the run ended at `ended_at` (its `finished_at` then;
    /// `None` for an end no event carries). What is signed is the run as this end left it, read in one snapshot: a
    /// run rerun since (ended again, or not ended now) keeps the rows of what
    /// it ran again, not of what this end ran, and they are not signed as this
    /// end's. That end can never be attested, and says so ([`Undone::Never`]).
    pub(crate) async fn attest(
        &self,
        pool: &db::Pool,
        end: &str,
        ended_at: Option<&str>,
        run_id: &str,
        status: &str,
    ) -> Result<AttestationAppended, Undone> {
        let material = db::attestation_material(pool, run_id)
            .await
            .map_err(|e| Undone::Failed(format!("reading what run {run_id} executed: {e:#}")))?;
        let Some(material) = material else {
            return Err(Undone::Never(format!("run {run_id} is gone: what ran at this end is no longer kept")));
        };
        if material.status != status || ended_at.is_some_and(|at| material.finished_at.as_deref() != Some(at)) {
            return Err(Undone::Never(format!(
                "run {run_id} was rerun before this end was attested: it is {} (ended {}), not {status} as this end \
                 left it (ended {}), and what ran at this end is no longer kept",
                material.status,
                material.finished_at.as_deref().unwrap_or("not yet"),
                ended_at.unwrap_or("?"),
            )));
        }
        let record = self.record(run_id, status, &material);
        db::append_attestation(pool, &self.key_id, end, run_id, |prev| {
            let record = match prev {
                Some(prev) => record.chained_to(prev),
                None => record,
            };
            let (bytes, signature) = record.sign(&self.key)?;
            Ok(SignedAttestation {
                digest: sha256_hex(&bytes),
                bytes: String::from_utf8(bytes)?,
                signature: att::signature_b64(&signature),
            })
        })
        .await
        .map_err(|e| Undone::Failed(format!("attesting run {run_id}: {e:#}")))
    }
}

/// `dagron attest …`: the attestation's tools, offline, like `dagron
/// validate` (no datastore, no daemon).
///
/// - `keygen`: a new signing key, and the public key to trust it by.
/// - `pubkey`: the public key and key id of `DAGRON_ATTEST_SIGNING_KEY`.
/// - `verify <file|->`: records as dagron-api serves them (`GET
///   /api/attestations?key_id=…` or `/api/runs/{id}/attestation`), each
///   verified against `DAGRON_ATTEST_PUBKEYS`, and each key's records checked
///   as one unbroken chain. Fails on the first thing that does not hold.
/// - `diff <a> <b>`: two records as served, each verified against
///   `DAGRON_ATTEST_PUBKEYS`, compared (`replay_diff`): input drift (not the
///   same work) or output drift (the same work, different results).
pub(crate) fn run_cli(args: &[String]) -> Result<()> {
    match args.first().map(String::as_str) {
        Some("keygen") => {
            let seed = urandom_seed()?;
            let key = SigningKey::from_bytes(&seed);
            println!("{}={}", att::SIGNING_KEY_ENV, hex_of(&seed));
            println!("{}={}", att::PUBKEYS_ENV, hex_of(key.verifying_key().as_bytes()));
            println!("key_id={}", att::key_id(&key.verifying_key()));
            eprintln!("keep {} secret: whoever holds it can sign records as this installation", att::SIGNING_KEY_ENV);
            Ok(())
        }
        Some("pubkey") => {
            let key = att::signing_key_from_env()?
                .ok_or_else(|| anyhow::anyhow!("{} is not set", att::SIGNING_KEY_ENV))?;
            println!("{}={}", att::PUBKEYS_ENV, hex_of(key.verifying_key().as_bytes()));
            println!("key_id={}", att::key_id(&key.verifying_key()));
            Ok(())
        }
        Some("verify") => {
            let path = args.get(1).ok_or_else(|| anyhow::anyhow!("usage: dagron attest verify <file|->"))?;
            let records = read_records(path)?;
            let keys = att::pubkeys_from_env()?;
            let n = verify_records(&records, &keys)?;
            println!("ok: {n} record(s) verify, and each key's form one unbroken chain");
            Ok(())
        }
        Some("diff") => {
            let (Some(a), Some(b)) = (args.get(1), args.get(2)) else {
                anyhow::bail!("usage: dagron attest diff <a> <b>");
            };
            let keys = att::pubkeys_from_env()?;
            let (a, b) = (read_one(a, &keys)?, read_one(b, &keys)?);
            let found = att::replay_diff(&a, &b);
            if found.is_empty() {
                println!("same: the same work, with the same results");
            }
            for d in &found {
                let class = if d.is_input_drift() { "input drift" } else { "output drift" };
                println!("{class}: {d:?}");
            }
            Ok(())
        }
        _ => anyhow::bail!("usage: dagron attest keygen | pubkey | verify <file|-> | diff <a> <b>"),
    }
}

/// One record as served: the bytes signed and their signature, and where it
/// is kept.
#[derive(serde::Deserialize)]
struct ServedRecord {
    key_id: String,
    seq: i64,
    digest: String,
    prev: Option<String>,
    bytes: String,
    signature: String,
}

/// A file's JSON, or stdin's for `-`.
fn read_json(path: &str) -> Result<serde_json::Value> {
    let text = if path == "-" {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)?;
        text
    } else {
        std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("reading {path}: {e}"))?
    };
    serde_json::from_str(&text).map_err(|e| anyhow::anyhow!("{path}: {e}"))
}

/// The records of a dagron-api response (`{"records": […]}`) or of a bare list.
fn read_records(path: &str) -> Result<Vec<ServedRecord>> {
    let value = read_json(path)?;
    let list = value.get("records").cloned().unwrap_or(value);
    Ok(serde_json::from_value(list)?)
}

/// One record to compare, as served (its signed bytes, signature and
/// `key_id`), verified against the trusted key it is kept as: two records
/// compared unverified say nothing of either run, so an unsigned one is
/// refused.
fn read_one(path: &str, keys: &[dagron_crypto::bundle::VerifyingKey]) -> Result<Attestation> {
    let value = read_json(path)?;
    let field = |name: &str| value.get(name).and_then(|v| v.as_str());
    let (Some(bytes), Some(signature), Some(key_id)) = (field("bytes"), field("signature"), field("key_id")) else {
        anyhow::bail!(
            "{path}: not a record as dagron-api serves it (its `bytes`, `signature` and `key_id`); \
             an unsigned record is not compared"
        );
    };
    let signature = att::signature_from_b64(signature).map_err(|e| anyhow::anyhow!("{path}: {e:#}"))?;
    let verified =
        att::verify_as(bytes.as_bytes(), &signature, keys, key_id).map_err(|e| anyhow::anyhow!("{path}: {e:#}"))?;
    Ok(verified.attestation)
}

/// Verify each record against `keys`, and each key's records, in order, as
/// one chain with nothing missing between them. The count verified.
fn verify_records(records: &[ServedRecord], keys: &[dagron_crypto::bundle::VerifyingKey]) -> Result<usize> {
    let mut by_key: std::collections::BTreeMap<&str, Vec<&ServedRecord>> = Default::default();
    for r in records {
        by_key.entry(r.key_id.as_str()).or_default().push(r);
    }
    for (key_id, mut chain) in by_key {
        chain.sort_by_key(|r| r.seq);
        // A chain is verified from its start: one whose first record is not
        // seq 1 has lost what came before it, or was not given it.
        if let Some(first) = chain.first().filter(|r| r.seq != 1) {
            anyhow::bail!(
                "key {key_id}: records 1..{} are not in it; a chain is verified from its start \
                 (GET /api/attestations?key_id={key_id}, after=0)",
                first.seq - 1
            );
        }
        let mut verified = Vec::with_capacity(chain.len());
        for pair in chain.windows(2) {
            if pair[1].seq != pair[0].seq + 1 {
                anyhow::bail!(
                    "key {key_id}: records {}..{} are missing between seq {} and seq {}",
                    pair[0].seq + 1,
                    pair[1].seq - 1,
                    pair[0].seq,
                    pair[1].seq
                );
            }
        }
        for r in &chain {
            let signature = att::signature_from_b64(&r.signature)?;
            let v = att::verify_as(r.bytes.as_bytes(), &signature, keys, key_id)
                .map_err(|e| anyhow::anyhow!("key {key_id} seq {}: {e:#}", r.seq))?;
            if v.digest != r.digest || v.attestation.prev != r.prev {
                anyhow::bail!("key {key_id} seq {}: the signed record is not what it is kept as", r.seq);
            }
            verified.push(v);
        }
        att::verify_chain(&verified).map_err(|e| anyhow::anyhow!("key {key_id}: {e:#}"))?;
    }
    Ok(records.len())
}

fn urandom_seed() -> Result<[u8; 32]> {
    let mut seed = [0u8; 32];
    std::io::Read::read_exact(
        &mut std::fs::File::open("/dev/urandom").map_err(|e| anyhow::anyhow!("opening /dev/urandom: {e}"))?,
        &mut seed,
    )?;
    Ok(seed)
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// What one task executed, from its row.
fn task_record(task: &TaskMaterial) -> TaskRecord {
    let spec: Option<TaskSpec> = task.input.as_deref().and_then(|input| serde_json::from_str(input).ok());
    let command = spec.as_ref().map(|s| s.command.clone()).unwrap_or_default();
    let env = spec
        .as_ref()
        .filter(|s| !s.env.is_empty())
        .map(|s| s.env.iter().map(|e| (e.name.clone(), e.value.clone())).collect::<Vec<_>>());
    TaskRecord {
        name: task.name.clone(),
        status: task.status.clone(),
        attempts: u32::try_from(task.attempt.max(0)).unwrap_or(u32::MAX),
        exit_code: None,
        command_digest: att::command_digest(&command),
        image: spec.as_ref().and_then(|s| s.docker_image.clone()),
        env_digest: env.as_deref().map(att::env_digest),
        isolation_digest: task.dispatched_isolation.as_deref().map(att::isolation_digest),
        output_digest: task.output.as_deref().map(|o| sha256_hex(o.as_bytes())),
        started_at: None,
        finished_at: task.finished_at.clone(),
    }
}

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use dagron_core::dag::DagGraph;

    /// T2 and T3, end to end on a datastore: a run's end is attested once,
    /// with the spec it was made from and the envelope each task went out
    /// under; the records of one key chain, verify against its public key,
    /// and a record taken out of the middle breaks the chain.
    #[tokio::test]
    async fn a_run_s_end_is_attested_once_and_its_records_chain() {
        let path = std::env::temp_dir().join(format!("module54_attest_{}.db", uuid::Uuid::new_v4()));
        let pool = db::init_pool(path.to_str().unwrap()).await.unwrap();
        let yaml = "name: sealed\ntasks:\n  - name: build\n    command: [\"make\", \"all\"]\n    env: [{ name: MODE, value: release }]\n  - name: ship\n    command: [\"true\"]\n    depends_on: [build]\n";
        let attester = Attester::new(SigningKey::from_bytes(&[3u8; 32]), "local");
        let floored = "drop_all_capabilities=true\nruntime_class=gvisor";

        let mut runs = Vec::new();
        for _ in 0..3 {
            let run = db::create_run(&pool, &DagGraph::from_yaml(yaml).unwrap(), yaml).await.unwrap();
            loop {
                db::advance_ready_tasks(&pool).await.unwrap();
                let Some(task) = db::claim_ready(&pool, "engine", 1).await.unwrap().pop() else { break };
                let fence = task.version + 1;
                if task.name == "build" {
                    assert!(db::record_dispatched_isolation(&pool, &task.id, fence, floored).await.unwrap());
                }
                db::mark_task_succeeded(&pool, &task.id, "engine", fence, Some(format!("{} done", task.name)))
                    .await
                    .unwrap();
            }
            // Ended as the reaper ends it: the end an attestation is of.
            db::reap_completed_runs(&pool).await.unwrap();
            runs.push(run);
        }

        let mut appended = Vec::new();
        for (i, run) in runs.iter().enumerate() {
            let end = format!("end-{i}");
            let ended_at = db::attestation_material(&pool, run).await.unwrap().unwrap().finished_at;
            let got = attester.attest(&pool, &end, ended_at.as_deref(), run, "succeeded").await.unwrap();
            let AttestationAppended::New { seq, .. } = got else { panic!("{got:?}") };
            assert_eq!(seq, i as i64 + 1);
            appended.push(end);
        }
        assert_eq!(
            attester.attest(&pool, &appended[0], None, &runs[0], "succeeded").await.unwrap(),
            AttestationAppended::Already,
            "an end is attested once"
        );
        // An end the run is no longer in is never signed with the rows it has
        // now: ended since at another time, or not in that status now.
        for (ended_at, status) in [(Some("2000-01-01T00:00:00+00:00"), "succeeded"), (None, "failed")] {
            let got = attester.attest(&pool, "end-y", ended_at, &runs[0], status).await;
            assert!(matches!(&got, Err(Undone::Never(why)) if why.contains("rerun")), "{got:?}");
        }
        let gone = attester.attest(&pool, "end-x", None, "no-such-run", "succeeded").await;
        assert!(matches!(&gone, Err(Undone::Never(why)) if why.contains("gone")), "{gone:?}");

        let keys = vec![SigningKey::from_bytes(&[3u8; 32]).verifying_key()];
        let mut chain = Vec::new();
        for run in &runs {
            let stored = db::run_attestations(&pool, run).await.unwrap();
            assert_eq!(stored.len(), 1);
            let s = &stored[0];
            assert_eq!(s.key_id, attester.key_id());
            let signature = base64_decode(&s.signature);
            let verified = att::verify(s.bytes.as_bytes(), &signature, &keys).expect("verifies");
            assert_eq!(verified.digest, s.digest);
            let a = &verified.attestation;
            assert_eq!(a.run_id, *run);
            assert_eq!(a.spec_digest, sha256_hex(yaml.as_bytes()), "the spec the run was made from");
            assert_eq!(a.prev, s.prev);
            let build = a.tasks.iter().find(|t| t.name == "build").unwrap();
            assert_eq!(build.command_digest, att::command_digest(&["make".to_string(), "all".to_string()]));
            assert_eq!(build.env_digest, Some(att::env_digest(&[("MODE".into(), "release".into())])));
            assert_eq!(build.isolation_digest, Some(att::isolation_digest(floored)), "the envelope it went out under");
            assert_eq!(build.output_digest, Some(sha256_hex(b"build done")));
            let ship = a.tasks.iter().find(|t| t.name == "ship").unwrap();
            assert_eq!(ship.isolation_digest, None, "went out with none");
            chain.push(verified);
        }
        att::verify_chain(&chain).expect("one chain");
        assert_eq!(chain[0].attestation.prev, None, "the first link");
        let mut excised = chain.clone();
        excised.remove(1);
        assert!(att::verify_chain(&excised).is_err(), "a record taken out breaks it");
        let other = vec![SigningKey::from_bytes(&[4u8; 32]).verifying_key()];
        let s = &db::run_attestations(&pool, &runs[0]).await.unwrap()[0];
        assert!(att::verify(s.bytes.as_bytes(), &base64_decode(&s.signature), &other).is_err(), "another key's is refused");
        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    /// The CLI's verify: a chain verifies whole; one with a record edited, or
    /// with a record missing between two it holds, does not.
    #[test]
    fn verify_takes_a_chain_whole_or_says_what_does_not_hold() {
        let key = SigningKey::from_bytes(&[6u8; 32]);
        let keys = vec![key.verifying_key()];
        let attester = Attester::new(SigningKey::from_bytes(&[6u8; 32]), "local");
        let mut prev: Option<String> = None;
        let mut records = Vec::new();
        for seq in 1..=3 {
            let material = RunMaterial {
                workflow: "wf".into(),
                spec: "spec".into(),
                status: "succeeded".into(),
                created_at: "t0".into(),
                finished_at: Some("t1".into()),
                tasks: vec![],
            };
            let mut record = attester.record(&format!("run-{seq}"), "succeeded", &material);
            if let Some(p) = &prev {
                record = record.chained_to(p.clone());
            }
            let (bytes, signature) = record.sign(&key).unwrap();
            let digest = sha256_hex(&bytes);
            records.push(ServedRecord {
                key_id: attester.key_id().to_string(),
                seq,
                digest: digest.clone(),
                prev: prev.clone(),
                bytes: String::from_utf8(bytes).unwrap(),
                signature: att::signature_b64(&signature),
            });
            prev = Some(digest);
        }
        assert_eq!(verify_records(&records, &keys).unwrap(), 3);
        let gap: Vec<_> = records.iter().filter(|r| r.seq != 2).map(clone_record).collect();
        let why = verify_records(&gap, &keys).unwrap_err().to_string();
        assert!(why.contains("missing between seq 1 and seq 3"), "{why}");
        let headless: Vec<_> = records.iter().filter(|r| r.seq != 1).map(clone_record).collect();
        let why = verify_records(&headless, &keys).unwrap_err().to_string();
        assert!(why.contains("records 1..1 are not in it"), "{why}");
        let mut edited: Vec<_> = records.iter().map(clone_record).collect();
        edited[1].bytes = edited[1].bytes.replace("succeeded", "failed");
        assert!(verify_records(&edited, &keys).is_err());
        let other = vec![SigningKey::from_bytes(&[7u8; 32]).verifying_key()];
        assert!(verify_records(&records, &other).is_err(), "another key's trust set refuses them");

        // A record another trusted key signed, spelled as this chain's key's
        // and put in its place: any trusted key verifying it is not enough.
        let intruder = SigningKey::from_bytes(&[7u8; 32]);
        let both = vec![key.verifying_key(), intruder.verifying_key()];
        let material = RunMaterial {
            workflow: "wf".into(),
            spec: "spec".into(),
            status: "succeeded".into(),
            created_at: "t0".into(),
            finished_at: Some("t1".into()),
            tasks: vec![],
        };
        let (bytes, signature) = attester
            .record("run-2", "succeeded", &material)
            .chained_to(records[0].digest.clone())
            .sign(&intruder)
            .unwrap();
        let mut forged: Vec<_> = records.iter().map(clone_record).collect();
        forged[1].digest = sha256_hex(&bytes);
        forged[1].bytes = String::from_utf8(bytes).unwrap();
        forged[1].signature = att::signature_b64(&signature);
        forged[2].prev = Some(forged[1].digest.clone());
        let why = verify_records(&forged, &both).unwrap_err().to_string();
        assert!(why.contains("seq 2") && why.contains("does not verify"), "{why}");
    }

    /// The CLI's diff compares records it has verified: a served record signed
    /// by a trusted key is read; one edited, signed by another key, or not
    /// signed at all is refused rather than compared.
    #[test]
    fn diff_compares_only_records_that_verify() {
        let key = SigningKey::from_bytes(&[8u8; 32]);
        let keys = vec![key.verifying_key()];
        let attester = Attester::new(SigningKey::from_bytes(&[8u8; 32]), "local");
        let material = RunMaterial {
            workflow: "wf".into(),
            spec: "spec".into(),
            status: "succeeded".into(),
            created_at: "t0".into(),
            finished_at: Some("t1".into()),
            tasks: vec![],
        };
        let (bytes, signature) = attester.record("run-1", "succeeded", &material).sign(&key).unwrap();
        let served = serde_json::json!({
            "key_id": attester.key_id(),
            "bytes": String::from_utf8(bytes.clone()).unwrap(),
            "signature": att::signature_b64(&signature),
        });
        let dir = std::env::temp_dir().join(format!("dagron-attest-diff-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, v: &serde_json::Value| {
            let path = dir.join(name);
            std::fs::write(&path, v.to_string()).unwrap();
            path.to_str().unwrap().to_string()
        };

        let good = write("good.json", &served);
        assert_eq!(read_one(&good, &keys).unwrap().run_id, "run-1");
        let mut edited = served.clone();
        edited["bytes"] = String::from_utf8(bytes).unwrap().replace("succeeded", "failed").into();
        let why = read_one(&write("edited.json", &edited), &keys).unwrap_err().to_string();
        assert!(why.contains("does not verify"), "{why}");
        let other = vec![SigningKey::from_bytes(&[9u8; 32]).verifying_key()];
        assert!(read_one(&good, &other).is_err(), "another key's trust set refuses it");
        let bare = serde_json::from_slice::<serde_json::Value>(served["bytes"].as_str().unwrap().as_bytes()).unwrap();
        let why = read_one(&write("bare.json", &bare), &keys).unwrap_err().to_string();
        assert!(why.contains("unsigned record is not compared"), "{why}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn clone_record(r: &ServedRecord) -> ServedRecord {
        ServedRecord {
            key_id: r.key_id.clone(),
            seq: r.seq,
            digest: r.digest.clone(),
            prev: r.prev.clone(),
            bytes: r.bytes.clone(),
            signature: r.signature.clone(),
        }
    }

    fn base64_decode(s: &str) -> Vec<u8> {
        att::signature_from_b64(s).unwrap()
    }
}
