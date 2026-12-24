//! A receipt's signature, in a file beside it.
//!
//! It is a [DSSE](https://github.com/secure-systems-lab/dsse) envelope, signed with Ed25519,
//! and what it holds is an [in-toto statement](https://github.com/in-toto/attestation): the
//! receipt's SHA-256, and a few lines of what it says. Tools that read those formats read
//! this one.
//!
//! The receipt stays a file of its own, because it holds SQL and keys. The signature holds
//! neither, so it can go where the receipt should not.

use std::collections::BTreeMap;
use std::fmt;

use base64::alphabet;
use base64::engine::general_purpose::{
    GeneralPurpose, GeneralPurposeConfig, STANDARD, STANDARD_NO_PAD,
};
use base64::engine::DecodePaddingMode;
use base64::Engine;
use ring::signature::{Ed25519KeyPair, KeyPair, UnparsedPublicKey, ED25519};
use row_digest_spec::Dialect;
use row_walk::Side;
use serde::de::{Deserialize, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde::Serialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::check::{check, sha256, Refused};
use crate::document::{Job, Receipt, Table, Verdict};

const PAYLOAD: &str = "application/vnd.in-toto+json";
const STATEMENT: &str = "https://in-toto.io/Statement/v1";

/// What kind of statement this is. A signature holds it for ever, so it is a number that
/// nobody else has, and not an address, which can change hands. It goes with
/// [`crate::FORMAT`]: a draft has the draft's.
pub const PREDICATE: &str = "urn:uuid:e955c695-eae8-425a-ac43-dccd94c43987";

/// The most bytes that an envelope has, and the most signatures. One made here has a kilobyte
/// or two, and one; and whoever sends a file decides how long it is, and how often each key is
/// tried on it.
const LONGEST: usize = 1 << 20;
const MOST_SIGNATURES: usize = 16;

/// The statement's lines about the receipt: enough to say what was compared and what came
/// out, with no SQL and no key.
#[derive(Debug, Serialize)]
struct Summary<'a> {
    receipt: &'a str,
    spec: &'a str,
    digest: &'a str,
    verdict: Verdict,
    /// How each column was compared, by its name on the source.
    columns: BTreeMap<&'a str, &'a str>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    left_out: &'a [String],
    source: Whole<'a>,
    target: Whole<'a>,
    tool: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    job: Option<&'a Job>,
    started: &'a str,
    finished: &'a str,
}

#[derive(Debug, Serialize)]
struct Whole<'a> {
    engine: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    store: Option<&'a str>,
    /// Absent when it is a query. The receipt has it.
    #[serde(skip_serializing_if = "Option::is_none")]
    from: Option<&'a str>,
    /// Whether these are all the rows of a table: no predicate left some out, and no query.
    all_rows: bool,
    rows: &'a str,
    sum: &'a str,
}

fn summary(r: &Receipt) -> Summary<'_> {
    fn side<'a>(table: &'a Table, (rows, sum): (&'a str, &'a str)) -> Whole<'a> {
        let from = names_a_table(table).then_some(table.from.as_str());
        Whole {
            engine: &table.engine,
            version: table.version.as_deref(),
            store: table.store.as_deref(),
            from,
            all_rows: from.is_some() && table.predicate.is_none(),
            rows,
            sum,
        }
    }
    Summary {
        receipt: &r.receipt,
        spec: &r.spec,
        digest: &r.digest,
        verdict: r.verdict,
        columns: r
            .columns
            .iter()
            .map(|c| (c.source.name.as_str(), c.compared.as_str()))
            .collect(),
        left_out: &r.left_out,
        source: side(&r.source, r.whole(Side::Source)),
        target: side(&r.target, r.whole(Side::Target)),
        tool: &r.tool,
        job: Some(&r.job).filter(|job| **job != Job::default()),
        started: &r.started,
        finished: &r.finished,
    }
}

/// Whether what a side reads is a table by its name, and the alias if that is another. Anything
/// else can be SQL, with values in it. Nor is it one whose columns were read from another: a
/// column can have been rounded, or not seen, that nothing here would tell of.
fn names_a_table(table: &Table) -> bool {
    if table.columns_of.is_some() {
        return false;
    }
    let is = |engine: Dialect| table.engine == engine.name();
    let bigquery = is(Dialect::BigQuery);
    let no_name_has: &[char] = if is(Dialect::DuckDb) || is(Dialect::Databricks) {
        // A path or an address can stand in quotes where a name does. It can be of many files, and
        // hold a token.
        &['/', ':', '*', '?', '[', '\\']
    } else if bigquery {
        // In its quotes a star is any text, a backslash escapes, and what is after a `$` is one
        // partition.
        &['*', '\\', '$']
    } else {
        &[]
    };
    if table.from.contains(no_name_has) {
        return false;
    }
    let (mut last, mut rest) = match name(&table.from) {
        Some(first) => first,
        None => return false,
    };
    while let Some(next) = rest.strip_prefix('.') {
        match name(next) {
            Some(more) => (last, rest) = more,
            None => return false,
        }
    }
    let called = |by: &str| by.eq_ignore_ascii_case(&table.alias);
    if rest.is_empty() {
        // A table goes by the last part of its name.
        let own = last.rsplit_once('.').filter(|_| bigquery);
        return called(own.map_or(&last, |(_, own)| own));
    }
    let space = |c: char| c.is_ascii_whitespace();
    let mut alias = rest.trim_start_matches(space);
    if alias.len() == rest.len() {
        return false;
    }
    let first = table.from.split(space).next().unwrap_or_default();
    let first = |word: &str| first.eq_ignore_ascii_case(word);
    match alias.split_once(space) {
        Some((word, after)) if word.eq_ignore_ascii_case("as") => {
            alias = after.trim_start_matches(space);
        }
        // Words that are not a table's name when one follows. `ONLY orders` leaves out the rows of
        // its partitions.
        _ if first("only") || first("lateral") => return false,
        _ if first("stream") && is(Dialect::Databricks) => return false,
        _ => {}
    }
    name(alias).is_some_and(|(by, after)| after.is_empty() && called(&by))
}

/// One name at the start of `sql`, and what is after it: in quotes, or of letters, digits, `_`,
/// `$` and `-`.
fn name(sql: &str) -> Option<(String, &str)> {
    if let Some(quote) = sql.chars().next().filter(|c| matches!(c, '"' | '`')) {
        let mut name = String::new();
        let mut rest = &sql[1..];
        loop {
            let (part, after) = rest.split_once(quote)?;
            name.push_str(part);
            // A quote that is a part of the name is there twice.
            match after.strip_prefix(quote) {
                Some(more) => rest = more,
                None => return (!name.is_empty()).then_some((name, after)),
            }
            name.push(quote);
        }
    }
    let plain = |c: char| c.is_alphanumeric() || matches!(c, '_' | '$' | '-');
    let after = sql.trim_start_matches(plain);
    let name = &sql[..sql.len() - after.len()];
    // Two hyphens begin a comment.
    (!name.is_empty() && !name.contains("--")).then(|| (name.to_string(), after))
}

/// Sign a receipt, and give the envelope's bytes. `name` is what its file is called.
///
/// The receipt is checked first: what [`check`] refuses is not signed.
pub fn sign(receipt: &[u8], name: &str, key: &SigningKey) -> Result<Vec<u8>, Refused> {
    let checked = check(receipt)?;
    let statement = json!({
        "_type": STATEMENT,
        "subject": [{ "name": name, "digest": { "sha256": sha256(receipt) } }],
        "predicateType": PREDICATE,
        "predicate": summary(&checked),
    });
    let payload = serde_json::to_vec(&statement).expect("text serializes");
    let sig = key.0.sign(&signed(PAYLOAD, &payload));
    let envelope = json!({
        "payload": STANDARD.encode(payload),
        "payloadType": PAYLOAD,
        "signatures": [{ "keyid": key.public().id(), "sig": STANDARD.encode(sig) }],
    });
    let mut bytes = serde_json::to_vec(&envelope).expect("text serializes");
    bytes.push(b'\n');
    if bytes.len() > LONGEST {
        let why = format!("its signature is over {LONGEST} bytes, which no check would read");
        return Err(Refused::Signature(why));
    }
    Ok(bytes)
}

/// Check a receipt and its signature. What comes back is the receipt, and which of `keys`
/// signed it.
///
/// Good is: one of these keys signed the envelope, the envelope is about these bytes, they
/// are a receipt that [`check`] takes, and the envelope says of it what it says itself.
pub fn verify<'k>(
    receipt: &[u8],
    envelope: &[u8],
    keys: &'k [PublicKey],
) -> Result<(Receipt, &'k PublicKey), Refused> {
    let refused = |why: &str| Err(Refused::Signature(why.into()));

    // Nothing in the payload is read until it is known who signed it.
    let (payload, key) = open(envelope, keys)?;
    let Ok(statement) = read(&payload) else {
        return refused("what was signed is not an in-toto statement");
    };
    // Another kind can be a later version's of this one.
    for (what, at, takes) in [
        ("statement", "/_type", STATEMENT),
        ("predicate", "/predicateType", PREDICATE),
    ] {
        match statement.pointer(at).and_then(Value::as_str) {
            None => return refused("what was signed is not an in-toto statement"),
            Some(is) if is == takes => {}
            Some(other) => {
                let (has, takes) = (other.into(), takes.into());
                return Err(Refused::Version { what, has, takes });
            }
        }
    }
    let named = sha256(receipt);
    let of = |subject: &Value| {
        let digest = subject.pointer("/digest/sha256");
        digest.and_then(Value::as_str) == Some(&named)
    };
    let subjects = statement.get("subject").and_then(Value::as_array);
    if !subjects.is_some_and(|all| all.iter().any(of)) {
        return refused("the signature is of another file");
    }
    let checked = check(receipt)?;
    if serde_json::to_value(summary(&checked)).ok().as_ref() != statement.get("predicate") {
        return refused("what was signed says something else than the receipt");
    }
    Ok((checked, key))
}

/// The payload of an envelope that one of `keys` signed.
fn open<'k>(envelope: &[u8], keys: &'k [PublicKey]) -> Result<(Vec<u8>, &'k PublicKey), Refused> {
    let refused = |why: &str| Refused::Signature(why.into());
    if envelope.len() > LONGEST {
        let why = format!("not a signature: it has over {LONGEST} bytes");
        return Err(refused(&why));
    }
    let e = read(envelope).map_err(|e| refused(&format!("not a signature: {e}")))?;
    // The format has other fields beside these, and says to pass over what is not known.
    let text = |v: &Value, name: &str| v.get(name).and_then(Value::as_str).map(str::to_string);
    let signatures = e.get("signatures").and_then(Value::as_array);
    let (Some(payload), Some(kind), Some(signatures)) =
        (text(&e, "payload"), text(&e, "payloadType"), signatures)
    else {
        return Err(refused("not a signature: it is no DSSE envelope"));
    };
    if kind != PAYLOAD {
        return Err(refused("what was signed is not an in-toto statement"));
    }
    if signatures.len() > MOST_SIGNATURES {
        let why = format!("it has over {MOST_SIGNATURES} signatures");
        return Err(refused(&why));
    }
    let payload = decoded(&payload).ok_or_else(|| refused("its payload is not base64"))?;
    let message = signed(&kind, &payload);
    let signatures: Vec<Vec<u8>> = signatures
        .iter()
        .filter_map(|s| decoded(&text(s, "sig")?))
        .collect();
    let by = |key: &&PublicKey| {
        let key = UnparsedPublicKey::new(&ED25519, key.0);
        signatures.iter().any(|s| key.verify(&message, s).is_ok())
    };
    match keys.iter().find(by) {
        Some(key) => Ok((payload, key)),
        None => Err(refused("none of the keys given signed it")),
    }
}

/// The bytes that are signed: DSSE's pre-authentication encoding.
fn signed(payload_type: &str, payload: &[u8]) -> Vec<u8> {
    let (t, p) = (payload_type.len(), payload.len());
    let mut out = format!("DSSEv1 {t} {payload_type} {p} ").into_bytes();
    out.extend_from_slice(payload);
    out
}

/// JSON in which no object has a name twice. Readers differ on which of the two they take, so
/// it says one thing to one of them and another to the next.
fn read(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice::<Once>(bytes).map(|once| once.0)
}

struct Once(Value);

impl<'de> Deserialize<'de> for Once {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Once, D::Error> {
        struct Any;
        impl<'de> Visitor<'de> for Any {
            type Value = Value;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON")
            }
            fn visit_unit<E>(self) -> Result<Value, E> {
                Ok(Value::Null)
            }
            fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
                Ok(v.into())
            }
            fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
                Ok(v.into())
            }
            fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
                Ok(v.into())
            }
            fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
                Ok(v.into())
            }
            fn visit_str<E>(self, v: &str) -> Result<Value, E> {
                Ok(v.into())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
                let mut out = Vec::new();
                while let Some(Once(v)) = a.next_element()? {
                    out.push(v);
                }
                Ok(out.into())
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Value, A::Error> {
                let mut out = Map::new();
                while let Some((name, Once(v))) = a.next_entry::<String, Once>()? {
                    if out.contains_key(&name) {
                        return Err(A::Error::custom(format!("`{name}` is there twice")));
                    }
                    out.insert(name, v);
                }
                Ok(out.into())
            }
        }
        from.deserialize_any(Any).map(Once)
    }
}

/// Base64 in either of its alphabets, padded or not: the format allows both.
fn decoded(text: &str) -> Option<Vec<u8>> {
    let padded_or_not =
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent);
    let alphabet = match text.contains(['-', '_']) {
        true => &alphabet::URL_SAFE,
        false => &alphabet::STANDARD,
    };
    GeneralPurpose::new(alphabet, padded_or_not)
        .decode(text)
        .ok()
}

/// An Ed25519 private key.
pub struct SigningKey(Ed25519KeyPair);

impl SigningKey {
    /// From PEM, as `openssl genpkey -algorithm ed25519` writes it.
    pub fn from_pem(pem: &str) -> Result<SigningKey, Refused> {
        let der = unwrapped(pem, "PRIVATE KEY")?;
        Ed25519KeyPair::from_pkcs8_maybe_unchecked(&der)
            .map(SigningKey)
            .map_err(|_| Refused::Signature("the private key is not an Ed25519 key".into()))
    }

    pub fn public(&self) -> PublicKey {
        let bytes = self.0.public_key().as_ref();
        PublicKey(
            bytes
                .try_into()
                .expect("an Ed25519 public key has 32 bytes"),
        )
    }
}

/// An Ed25519 public key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicKey([u8; 32]);

/// What stands before the 32 bytes of the key in its DER: that it is an Ed25519 one.
const ED25519_DER: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

impl PublicKey {
    /// From PEM, as `openssl pkey -pubout` writes it.
    pub fn from_pem(pem: &str) -> Result<PublicKey, Refused> {
        unwrapped(pem, "PUBLIC KEY")?
            .strip_prefix(&ED25519_DER)
            .and_then(|key| key.try_into().ok())
            .map(PublicKey)
            .ok_or_else(|| Refused::Signature("the public key is not an Ed25519 key".into()))
    }

    pub fn to_pem(&self) -> String {
        let der = [&ED25519_DER[..], &self.0].concat();
        format!(
            "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
            STANDARD.encode(der)
        )
    }

    /// What names the key: its fingerprint, as OpenSSH prints it. An envelope carries it as
    /// `keyid`, for a reader to find the key by. It proves nothing. Some readers pass over a
    /// signature whose `keyid` is not in this form.
    pub fn id(&self) -> String {
        let mut key = Vec::new();
        for part in [&b"ssh-ed25519"[..], &self.0] {
            key.extend_from_slice(&(part.len() as u32).to_be_bytes());
            key.extend_from_slice(part);
        }
        format!("SHA256:{}", STANDARD_NO_PAD.encode(Sha256::digest(key)))
    }
}

/// The DER in a PEM that has one of these.
fn unwrapped(pem: &str, label: &str) -> Result<Vec<u8>, Refused> {
    let begins = format!("-----BEGIN {label}-----");
    if pem.matches(&begins).count() > 1 {
        let why = format!("there is more than one PEM {label} in it: give each a file of its own");
        return Err(Refused::Signature(why));
    }
    let inside = || {
        let (_, after) = pem.split_once(&begins)?;
        let (inside, _) = after.split_once(&format!("-----END {label}-----"))?;
        decoded(&inside.split_whitespace().collect::<String>())
    };
    inside().ok_or_else(|| Refused::Signature(format!("there is no PEM {label} in it")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The one in the format's own specification.
    #[test]
    fn what_is_signed_is_what_the_format_says() {
        assert_eq!(
            signed("http://example.com/HelloWorld", b"hello world"),
            b"DSSEv1 29 http://example.com/HelloWorld 11 hello world"
        );
    }

    #[test]
    fn base64_is_read_in_both_alphabets() {
        for text in ["+/8=", "+/8", "-_8=", "-_8"] {
            assert_eq!(decoded(text), Some(vec![0xfb, 0xff]), "{text}");
        }
        assert_eq!(decoded("+_8="), None);
    }
}
