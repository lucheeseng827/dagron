//! JSON the step digests, patches and selects by.

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

/// The sha256 of `bytes`, as lowercase hex.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let d = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in d {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// `v` as text with every object's keys in order, whatever order the map
/// it was read into keeps: what a digest of a value is taken over.
pub fn canonical(v: &Value) -> String {
    let mut out = String::new();
    write_canonical(v, &mut out);
    out
}

fn write_canonical(v: &Value, out: &mut String) {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*k).clone()).to_string());
                out.push(':');
                write_canonical(&m[k.as_str()], out);
            }
            out.push('}');
        }
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(x, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// The digest of a value: [`sha256_hex`] of its [`canonical`] text.
pub fn digest(v: &Value) -> String {
    sha256_hex(canonical(v).as_bytes())
}

/// The JSON merge patch (RFC 7386) that turns `from` into `to`: a key `to`
/// lacks is `null`, an object is patched key by key, anything else (an
/// array, a scalar) is replaced whole. A `null` inside `to` cannot be said in
/// a merge patch and is read as "no such key", which is what Kubernetes
/// keeps of one anyway.
pub fn merge_patch_between(from: &Value, to: &Value) -> Value {
    match (from, to) {
        (Value::Object(f), Value::Object(t)) => {
            let mut p = Map::new();
            for k in f.keys() {
                if !t.contains_key(k) {
                    p.insert(k.clone(), Value::Null);
                }
            }
            for (k, tv) in t {
                match f.get(k) {
                    Some(fv) if fv == tv => {}
                    Some(fv) if fv.is_object() && tv.is_object() => {
                        p.insert(k.clone(), merge_patch_between(fv, tv));
                    }
                    _ => {
                        p.insert(k.clone(), tv.clone());
                    }
                }
            }
            Value::Object(p)
        }
        _ => to.clone(),
    }
}

/// Apply a JSON merge patch (RFC 7386) to `target`.
pub fn apply_merge_patch(target: &mut Value, patch: &Value) {
    let Value::Object(p) = patch else {
        *target = patch.clone();
        return;
    };
    if !target.is_object() {
        *target = Value::Object(Map::new());
    }
    let t = target.as_object_mut().expect("an object, made above");
    for (k, v) in p {
        if v.is_null() {
            t.remove(k);
        } else {
            apply_merge_patch(t.entry(k.clone()).or_insert(Value::Null), v);
        }
    }
}

/// Whether a label selector (`matchLabels` and `matchExpressions`) selects
/// an object with `labels`. An empty selector selects everything; a missing
/// one (`None`, or JSON `null`) nothing, as a PodDisruptionBudget's does.
pub fn selects(selector: Option<&Value>, labels: Option<&Value>) -> bool {
    let Some(sel) = selector.filter(|s| s.is_object()) else {
        return false;
    };
    let label = |k: &str| labels.and_then(|l| l.get(k)).and_then(Value::as_str);
    if let Some(Value::Object(m)) = sel.get("matchLabels") {
        for (k, v) in m {
            // A value that is not text matches no label (a label's value
            // is always text), even where the object has no such label.
            match v.as_str() {
                Some(want) if label(k) == Some(want) => {}
                _ => return false,
            }
        }
    }
    if let Some(Value::Array(exprs)) = sel.get("matchExpressions") {
        for e in exprs {
            let key = e.get("key").and_then(Value::as_str).unwrap_or_default();
            let values: Vec<&str> = e
                .get("values")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let have = label(key);
            let ok = match e.get("operator").and_then(Value::as_str) {
                Some("In") => have.is_some_and(|h| values.contains(&h)),
                Some("NotIn") => have.is_none_or(|h| !values.contains(&h)),
                Some("Exists") => have.is_some(),
                Some("DoesNotExist") => have.is_none(),
                // An operator this step does not know selects nothing:
                // counting a pod out of a budget is the unsafe mistake.
                _ => return false,
            };
            if !ok {
                return false;
            }
        }
    }
    true
}

/// A string at a JSON pointer.
pub fn str_at<'a>(v: &'a Value, pointer: &str) -> Option<&'a str> {
    v.pointer(pointer).and_then(Value::as_str)
}

/// An integer at a JSON pointer.
pub fn int_at(v: &Value, pointer: &str) -> Option<i64> {
    v.pointer(pointer).and_then(Value::as_i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_digest_does_not_depend_on_key_order() {
        let a: Value = serde_json::from_str(r#"{"b":1,"a":{"y":[1,2],"x":"s"}}"#).unwrap();
        let b: Value = serde_json::from_str(r#"{"a":{"x":"s","y":[1,2]},"b":1}"#).unwrap();
        assert_eq!(canonical(&a), r#"{"a":{"x":"s","y":[1,2]},"b":1}"#);
        assert_eq!(digest(&a), digest(&b));
        assert_ne!(digest(&a), digest(&json!({"a": 1})));
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn a_merge_patch_between_two_values_turns_one_into_the_other() {
        let from = json!({"a": 1, "b": {"c": 2, "d": 3}, "e": [1], "gone": true});
        let to = json!({"a": 1, "b": {"c": 5}, "e": [2, 3], "new": "x"});
        let patch = merge_patch_between(&from, &to);
        assert_eq!(
            patch,
            json!({"b": {"c": 5, "d": null}, "e": [2, 3], "new": "x", "gone": null})
        );
        let mut got = from.clone();
        apply_merge_patch(&mut got, &patch);
        assert_eq!(got, to);
        assert_eq!(merge_patch_between(&to, &to), json!({}));
    }

    #[test]
    fn a_selector_selects_as_kubernetes_does() {
        let labels = json!({"app": "web", "tier": "front"});
        let l = Some(&labels);
        assert!(selects(Some(&json!({})), l), "empty selects all");
        assert!(!selects(None, l), "none selects nothing");
        assert!(!selects(Some(&Value::Null), l));
        assert!(selects(Some(&json!({"matchLabels": {"app": "web"}})), l));
        assert!(!selects(Some(&json!({"matchLabels": {"app": "db"}})), l));
        let expr = |op: &str, values: Value| json!({"matchExpressions": [{"key": "tier", "operator": op, "values": values}]});
        assert!(selects(Some(&expr("In", json!(["front", "back"]))), l));
        assert!(!selects(Some(&expr("NotIn", json!(["front"]))), l));
        assert!(selects(Some(&expr("Exists", json!([]))), l));
        assert!(!selects(Some(&expr("DoesNotExist", json!([]))), l));
        assert!(!selects(Some(&expr("Gt", json!(["1"]))), l), "unknown: no");
        assert!(selects(Some(&expr("DoesNotExist", json!([]))), None));
        // A value that is not text selects nothing, with the label or not.
        assert!(!selects(Some(&json!({"matchLabels": {"zone": 1}})), l));
        assert!(!selects(Some(&json!({"matchLabels": {"app": null}})), l));
        assert!(!selects(
            Some(&json!({"matchLabels": {"zone": null}})),
            None
        ));
    }
}
