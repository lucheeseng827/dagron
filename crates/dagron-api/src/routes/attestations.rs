//! A run's attestations, read and checked (`dagron_crypto::attest`): the
//! signed records an engine given a key (`DAGRON_ATTEST_SIGNING_KEY`) appends
//! to the key's chain as each run ends.
//!
//! - `GET /api/runs/{id}/attestation`: the run's records, for anyone signed in.
//! - `GET /api/attestations?key_id=…`: a key's chain, a page at a time, for an
//!   admin. It holds every run's records, which a chain's verifier walks whole
//!   (`dagron attest verify`).
//!
//! Each record is served with the exact bytes that were signed and its
//! signature, so a verifier needs nothing of this server's. And where
//! dagron-api is given the keys to trust (`DAGRON_ATTEST_PUBKEYS`), each record
//! is checked here too:
//! - `verified`: its signature verifies against the trusted key whose chain
//!   keeps it (its `key_id`'s, not any trusted key's), and its body is the
//!   run's and the chain place's it is kept as;
//! - `linked`: its `prev` is the digest of the record before it in its key's
//!   chain. A record edited in place fails the first; a record before it
//!   removed or rewritten fails the second.

use std::sync::OnceLock;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use dagron_core::db;
use dagron_core::models::StoredAttestation;
use dagron_crypto::attest as att;
use dagron_crypto::bundle::VerifyingKey;

use crate::auth::AuthUser;
use crate::state::AppState;

type ApiError = (StatusCode, Json<Value>);

fn err(status: StatusCode, msg: impl Into<String>) -> ApiError {
    (status, Json(json!({ "error": msg.into() })))
}

fn internal(e: anyhow::Error) -> ApiError {
    tracing::error!(error = %e, "attestations: a database call failed");
    err(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
}

/// The keys this server trusts (`DAGRON_ATTEST_PUBKEYS`), read once: `None`
/// where none are given, and nothing is checked; why, where they do not parse.
fn trusted_keys() -> &'static Option<Result<Vec<VerifyingKey>, String>> {
    static KEYS: OnceLock<Option<Result<Vec<VerifyingKey>, String>>> = OnceLock::new();
    KEYS.get_or_init(|| match std::env::var(att::PUBKEYS_ENV) {
        Ok(raw) if !raw.trim().is_empty() => Some(att::pubkeys_from_env().map_err(|e| format!("{e:#}"))),
        _ => None,
    })
}

/// One record, as it is served.
#[derive(Debug, Serialize, PartialEq)]
pub struct Served {
    pub key_id: String,
    pub seq: i64,
    pub run_id: String,
    /// The run end it attests.
    pub end_id: String,
    pub digest: String,
    pub prev: Option<String>,
    pub created_at: String,
    /// The exact bytes signed: what a verifier checks the signature over.
    pub bytes: String,
    /// The signature over `bytes`, standard base64.
    pub signature: String,
    /// `bytes`, parsed; `null` where they do not parse.
    pub record: Value,
    /// Whether its signature verifies against the trusted key whose chain
    /// keeps it, and its body is what it is kept as. `null` where this server
    /// is given no keys.
    pub verified: Option<bool>,
    /// Whether its `prev` is the digest of the record before it in its chain.
    pub linked: bool,
    /// What failed, each said.
    pub problems: Vec<String>,
}

/// Check `record` against the record before it in its chain (`predecessor`,
/// `None` where none is kept) and, where given, the trusted `keys`.
pub(crate) fn check(record: &StoredAttestation, predecessor: Option<&StoredAttestation>, keys: Option<&[VerifyingKey]>) -> Served {
    let mut problems = Vec::new();
    let linked = match (record.seq, record.prev.as_deref(), predecessor) {
        (1, None, _) => true,
        (1, Some(_), _) => {
            problems.push("the first record of its chain names a record before it".to_string());
            false
        }
        (seq, _, None) => {
            problems.push(format!("the record before it (seq {}) is not kept: its chain is broken", seq - 1));
            false
        }
        (_, prev, Some(before)) if prev == Some(before.digest.as_str()) => true,
        (seq, _, Some(_)) => {
            problems.push(format!("its prev is not the digest of the record before it (seq {})", seq - 1));
            false
        }
    };
    let verified = keys.map(|keys| {
        let signature = match att::signature_from_b64(&record.signature) {
            Ok(signature) => signature,
            Err(e) => {
                problems.push(format!("{e:#}"));
                return false;
            }
        };
        match att::verify_as(record.bytes.as_bytes(), &signature, keys, &record.key_id) {
            Err(e) => {
                problems.push(format!("{e:#}"));
                false
            }
            Ok(v) => {
                let mut kept_as = Vec::new();
                if v.digest != record.digest {
                    kept_as.push("digest");
                }
                if v.attestation.prev != record.prev {
                    kept_as.push("prev");
                }
                if v.attestation.run_id != record.run_id {
                    kept_as.push("run_id");
                }
                if !kept_as.is_empty() {
                    problems.push(format!("the signed record is not what it is kept as: {}", kept_as.join(", ")));
                }
                kept_as.is_empty()
            }
        }
    });
    Served {
        key_id: record.key_id.clone(),
        seq: record.seq,
        run_id: record.run_id.clone(),
        end_id: record.end_id.clone(),
        digest: record.digest.clone(),
        prev: record.prev.clone(),
        created_at: record.created_at.clone(),
        bytes: record.bytes.clone(),
        signature: record.signature.clone(),
        record: serde_json::from_str(&record.bytes).unwrap_or(Value::Null),
        verified,
        linked,
        problems,
    }
}

/// What a read says of the keys it checked against.
fn keys_for_check() -> (Option<&'static [VerifyingKey]>, Option<String>) {
    match trusted_keys() {
        None => (None, None),
        Some(Ok(keys)) => (Some(keys.as_slice()), None),
        Some(Err(why)) => (None, Some(format!("{} does not parse, so nothing is verified: {why}", att::PUBKEYS_ENV))),
    }
}

/// `GET /api/runs/{id}/attestation`: the run's records, each checked.
pub async fn run_attestation(
    _auth: AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let records = db::run_attestations(&state.read_pool, &id).await.map_err(internal)?;
    let (keys, keys_problem) = keys_for_check();
    let mut served = Vec::with_capacity(records.len());
    for record in &records {
        let before = if record.seq > 1 {
            db::attestation_at(&state.read_pool, &record.key_id, record.seq - 1)
                .await
                .map_err(internal)?
        } else {
            None
        };
        served.push(check(record, before.as_ref(), keys));
    }
    Ok(Json(json!({
        "run_id": id,
        "keys_trusted": keys.map(|k| k.len()),
        "keys_problem": keys_problem,
        "records": served,
    })))
}

#[derive(Debug, Deserialize)]
pub struct ChainParams {
    pub key_id: String,
    #[serde(default)]
    pub after: i64,
    pub limit: Option<i64>,
}

/// The most records one page of a chain holds.
const CHAIN_PAGE_MAX: i64 = 1000;

/// `GET /api/attestations?key_id=…&after=…&limit=…`: a page of a key's chain,
/// in order, each record checked against the one before it. An admin's: it
/// holds every run's.
pub async fn attestation_chain(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<ChainParams>,
) -> Result<Json<Value>, ApiError> {
    if !crate::auth::is_admin(&claims) {
        return Err(err(StatusCode::FORBIDDEN, "admin group required: a chain holds every run's records"));
    }
    let limit = params.limit.unwrap_or(CHAIN_PAGE_MAX).clamp(1, CHAIN_PAGE_MAX);
    let records = db::attestation_chain(&state.read_pool, &params.key_id, params.after.max(0), limit)
        .await
        .map_err(internal)?;
    let (keys, keys_problem) = keys_for_check();
    let mut served = Vec::with_capacity(records.len());
    let mut before = match records.first() {
        Some(first) if first.seq > 1 => db::attestation_at(&state.read_pool, &first.key_id, first.seq - 1)
            .await
            .map_err(internal)?,
        _ => None,
    };
    for record in &records {
        served.push(check(record, before.as_ref(), keys));
        before = Some(record.clone());
    }
    Ok(Json(json!({
        "key_id": params.key_id,
        "keys_trusted": keys.map(|k| k.len()),
        "keys_problem": keys_problem,
        "records": served,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dagron_crypto::attest::Attestation;
    use dagron_crypto::bundle::{sha256_hex, SigningKey};

    fn signed(key: &SigningKey, seq: i64, run: &str, prev: Option<&str>) -> StoredAttestation {
        let key_id = att::key_id(&key.verifying_key());
        let mut a = Attestation::new(run, "wf", "spec", "succeeded", "t0", "t1", "0.0.0", "local", vec![])
            .with_key_id(&key_id);
        if let Some(prev) = prev {
            a = a.chained_to(prev);
        }
        let (bytes, signature) = a.sign(key).unwrap();
        StoredAttestation {
            key_id,
            seq,
            run_id: run.into(),
            end_id: format!("end-{seq}"),
            digest: sha256_hex(&bytes),
            prev: prev.map(str::to_string),
            bytes: String::from_utf8(bytes).unwrap(),
            signature: att::signature_b64(&signature),
            created_at: "t".into(),
        }
    }

    /// T4: a record served verifies against its chain's key and links to the
    /// one before it; one edited in place, signed by another key (trusted or
    /// not), or whose predecessor is gone is said to be so.
    #[test]
    fn a_record_is_served_verified_and_linked_or_said_not_to_be() {
        let key = SigningKey::from_bytes(&[1u8; 32]);
        let keys = vec![key.verifying_key()];
        let first = signed(&key, 1, "run-1", None);
        let second = signed(&key, 2, "run-2", Some(&first.digest));

        let a = check(&first, None, Some(&keys));
        assert_eq!((a.verified, a.linked, a.problems.len()), (Some(true), true, 0), "{:?}", a.problems);
        assert_eq!(a.record["run_id"], "run-1");
        let b = check(&second, Some(&first), Some(&keys));
        assert_eq!((b.verified, b.linked), (Some(true), true), "{:?}", b.problems);
        assert_eq!(check(&second, Some(&first), None).verified, None, "no keys, nothing verified");

        // Edited in place: the signature no longer covers it.
        let mut edited = first.clone();
        edited.bytes = edited.bytes.replace("succeeded", "failed");
        let e = check(&edited, None, Some(&keys));
        assert_eq!(e.verified, Some(false));
        assert!(e.problems.iter().any(|p| p.contains("does not verify")), "{:?}", e.problems);

        // The record before it removed: the chain is broken there.
        let gone = check(&second, None, Some(&keys));
        assert!(!gone.linked);
        assert!(gone.problems.iter().any(|p| p.contains("not kept")), "{:?}", gone.problems);

        // The record before it rewritten: its digest is not the one signed into prev.
        let mut rewritten = first.clone();
        rewritten.digest = "0".repeat(64);
        assert!(!check(&second, Some(&rewritten), Some(&keys)).linked);

        // Kept as another run's than it was signed for.
        let mut moved = second.clone();
        moved.run_id = "run-9".into();
        let m = check(&moved, Some(&first), Some(&keys));
        assert_eq!(m.verified, Some(false));
        assert!(m.problems.iter().any(|p| p.contains("run_id")), "{:?}", m.problems);

        // Signed by a key this server does not trust.
        let other = SigningKey::from_bytes(&[2u8; 32]);
        let untrusted = check(&signed(&other, 1, "run-1", None), None, Some(&keys));
        assert_eq!(untrusted.verified, Some(false));
        assert!(untrusted.problems.iter().any(|p| p.contains("no trusted key has key_id")), "{:?}", untrusted.problems);

        // Signed by one trusted key, spelled as and kept in another's chain:
        // any trusted key verifying it is not enough.
        let both = vec![key.verifying_key(), other.verifying_key()];
        let mut forged = signed(&other, 2, "run-2", Some(&first.digest));
        let (body, sig) = Attestation::new("run-2", "wf", "spec", "succeeded", "t0", "t1", "0.0.0", "local", vec![])
            .with_key_id(&first.key_id)
            .chained_to(&first.digest)
            .sign(&other)
            .unwrap();
        forged.key_id = first.key_id.clone();
        forged.digest = sha256_hex(&body);
        forged.bytes = String::from_utf8(body).unwrap();
        forged.signature = att::signature_b64(&sig);
        let f = check(&forged, Some(&first), Some(&both));
        assert_eq!((f.verified, f.linked), (Some(false), true), "{:?}", f.problems);
        assert!(f.problems.iter().any(|p| p.contains("does not verify")), "{:?}", f.problems);
    }
}
