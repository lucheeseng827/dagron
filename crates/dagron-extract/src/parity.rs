//! `step: sql-parity`: `dagron-step-sql`'s parity check, whether a relation holds the
//! same rows on two stores.
//!
//! ```yaml
//! - name: orders_match
//!   step: sql-parity
//!   env:
//!     - { name: PARITY_SOURCE_PASSWORD, value_from: { secret: OLD_DB_PASSWORD } }
//!     - { name: PARITY_TARGET_PASSWORD, value_from: { secret: WAREHOUSE_TOKEN } }
//!   with:
//!     source: { engine: postgres, dsn: postgres://etl@old-db/shop, table: orders, where: "day = '{{ ds }}'" }
//!     target: { engine: postgres, dsn: postgres://etl@new-db/shop, table: orders, where: "day = '{{ ds }}'" }
//!     key: [id]              # names the rows that differ by it
//!     exclude: [loaded_at]   # not compared
//!     receipt: true          # keep the evidence of it with the run's artifacts
//! ```
//!
//! `with:` takes what the check's `PARITY_` variables say otherwise ([`ENV`]). The
//! passwords, and the key that signs a receipt, are never in it: `with:` is stored with the
//! workflow and shown wherever it is, so they come from secrets, in the task's `env:`.

use serde_json::{Map, Value};

use crate::holds_placeholder;
use crate::sql::inline_credential;

/// The keys `with:` takes.
pub const KEYS: &[&str] = &["source", "target", "key", "exclude", "float_digits", "narrow_rows", "receipt"];

/// The keys each side takes, as the variables after its prefix are named.
pub const SIDE_KEYS: &[&str] =
    &["engine", "dsn", "user", "token_type", "schema", "table", "relation", "where", "timeout_secs"];

/// The variables the check reads its configuration from when it is not a step task:
/// refused beside `with:`, which says all of it. The two passwords and the key that signs a
/// receipt are not among them: they come from secrets, beside `with:`.
pub const ENV: &[&str] = &[
    "PARITY_SOURCE_ENGINE",
    "PARITY_SOURCE_DSN",
    "PARITY_SOURCE_USER",
    "PARITY_SOURCE_TOKEN_TYPE",
    "PARITY_SOURCE_SCHEMA",
    "PARITY_SOURCE_TABLE",
    "PARITY_SOURCE_RELATION",
    "PARITY_SOURCE_WHERE",
    "PARITY_SOURCE_TIMEOUT_SECS",
    "PARITY_TARGET_ENGINE",
    "PARITY_TARGET_DSN",
    "PARITY_TARGET_USER",
    "PARITY_TARGET_TOKEN_TYPE",
    "PARITY_TARGET_SCHEMA",
    "PARITY_TARGET_TABLE",
    "PARITY_TARGET_RELATION",
    "PARITY_TARGET_WHERE",
    "PARITY_TARGET_TIMEOUT_SECS",
    "PARITY_KEY",
    "PARITY_EXCLUDE",
    "PARITY_PARTITIONS",
    "PARITY_FLOAT_DIGITS",
    "PARITY_NARROW_ROWS",
    "PARITY_RECEIPT",
];

/// The stores the check compares, as `engine:` names them.
pub const ENGINES: &[&str] = &["postgres", "postgresql", "redshift", "snowflake", "bigquery", "databricks"];

/// A value of `at` as text. `None` when it is left out, or empty.
fn text(at: &str, v: Option<&Value>) -> Result<Option<String>, String> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(format!("{at} is text, not {other}")),
    }
}

/// A value of `at` as a whole number that is not negative, or as text that a placeholder
/// makes one later.
fn whole(at: &str, v: Option<&Value>) -> Result<Option<String>, String> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) if n.is_u64() => Ok(Some(n.to_string())),
        Some(Value::String(s)) if holds_placeholder(s) || s.trim().parse::<u64>().is_ok() => Ok(Some(s.trim().into())),
        Some(other) => Err(format!("{at} is a whole number, not {other}")),
    }
}

/// A value of `at` as true or false, or as text that a placeholder makes one later.
fn truth(at: &str, v: Option<&Value>) -> Result<Option<String>, String> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(b.to_string())),
        Some(Value::String(s)) if holds_placeholder(s) || matches!(s.trim(), "true" | "false") => Ok(Some(s.trim().into())),
        Some(other) => Err(format!("{at} is true or false, not {other}")),
    }
}

/// One side's variables: `at` is `source` or `target`.
fn side(at: &str, v: Option<&Value>, out: &mut Vec<(String, String)>) -> Result<(), String> {
    let side = match v {
        Some(Value::Object(side)) => side,
        None | Some(Value::Null) => {
            return Err(format!("with.{at} is required: where the relation is ({})", SIDE_KEYS.join(", ")))
        }
        Some(other) => return Err(format!("with.{at} is a mapping ({}), not {other}", SIDE_KEYS.join(", "))),
    };
    if let Some(k) = side.keys().find(|k| !SIDE_KEYS.contains(&k.as_str())) {
        let hint = if k == "password" {
            format!(": the password comes from a secret, as PARITY_{}_PASSWORD in `env:`", at.to_ascii_uppercase())
        } else {
            format!(" (it takes {})", SIDE_KEYS.join(", "))
        };
        return Err(format!("with.{at} has no '{k}'{hint}"));
    }
    for key in SIDE_KEYS {
        let name = format!("with.{at}.{key}");
        let value = match *key {
            "timeout_secs" => whole(&name, side.get(*key))?,
            _ => text(&name, side.get(*key))?,
        };
        let Some(value) = value else {
            if matches!(*key, "engine" | "dsn" | "table") {
                return Err(format!("{name} is required"));
            }
            continue;
        };
        if *key == "engine" && !holds_placeholder(&value) && !ENGINES.contains(&value.trim().to_ascii_lowercase().as_str()) {
            return Err(format!("{name} {value:?} is not a store the check compares ({})", ENGINES.join(", ")));
        }
        if *key == "dsn" && inline_credential(&value) {
            return Err(format!(
                "{name} carries a password, which `with:` would store with the workflow and show wherever it is: \
                 put it in PARITY_{}_PASSWORD, from a secret (`value_from: {{ secret: … }}`)",
                at.to_ascii_uppercase()
            ));
        }
        out.push((format!("PARITY_{}_{}", at.to_ascii_uppercase(), key.to_ascii_uppercase()), value));
    }
    Ok(())
}

/// `key:` and `exclude:` as `PARITY_KEY` and `PARITY_EXCLUDE` list them: one column, or several.
fn columns(at: &str, v: Option<&Value>) -> Result<Option<String>, String> {
    let columns = match v {
        None | Some(Value::Null) => return Ok(None),
        // One column, or what a template passes: a list already joined.
        Some(Value::String(s)) => return Ok(Some(s.clone()).filter(|s| !s.trim().is_empty())),
        Some(Value::Array(columns)) => columns,
        Some(other) => return Err(format!("{at} is a column's name, or a list of them, not {other}")),
    };
    let names: Vec<&str> = columns
        .iter()
        .map(|c| match c {
            Value::String(s) if s.contains(',') => Err(format!("{at}: {s:?} holds a comma, which divides the names")),
            Value::String(s) if !s.trim().is_empty() => Ok(s.trim()),
            other => Err(format!("{at}: {other} is not a column's name")),
        })
        .collect::<Result<_, _>>()?;
    Ok(Some(names.join(",")).filter(|s| !s.is_empty()))
}

/// `with:` as the check's variables, checked. A value holding a `{{ … }}` placeholder is
/// checked once it is filled.
pub fn vars(with: &Map<String, Value>) -> Result<Vec<(String, String)>, String> {
    if let Some(k) = with.keys().find(|k| !KEYS.contains(&k.as_str())) {
        return Err(format!("`with:` has no '{k}' for sql-parity (it takes {})", KEYS.join(", ")));
    }
    let mut out = Vec::new();
    side("source", with.get("source"), &mut out)?;
    side("target", with.get("target"), &mut out)?;
    for (name, value) in [
        ("PARITY_KEY", columns("with.key", with.get("key"))?),
        ("PARITY_EXCLUDE", columns("with.exclude", with.get("exclude"))?),
        ("PARITY_FLOAT_DIGITS", whole("with.float_digits", with.get("float_digits"))?),
        ("PARITY_NARROW_ROWS", whole("with.narrow_rows", with.get("narrow_rows"))?),
        ("PARITY_RECEIPT", truth("with.receipt", with.get("receipt"))?),
    ] {
        out.extend(value.map(|v| (name.to_string(), v)));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn base() -> Value {
        let side = |db: &str| json!({ "engine": "postgres", "dsn": format!("postgres://etl@{db}/shop"), "table": "orders" });
        json!({ "source": side("old"), "target": side("new") })
    }

    fn vars_of(v: &Value) -> Result<Vec<(String, String)>, String> {
        vars(v.as_object().unwrap())
    }

    #[test]
    fn with_says_what_the_variables_would() {
        let mut with = base();
        with["source"]["where"] = json!("day = '{{ ds }}'");
        with["target"]["timeout_secs"] = json!(900);
        with["key"] = json!(["day", "id"]);
        with["exclude"] = json!("loaded_at");
        with["narrow_rows"] = json!("{{ rows }}");
        with["receipt"] = json!(true);
        let got = vars_of(&with).unwrap();
        assert!(got.iter().all(|(k, _)| ENV.contains(&k.as_str())), "every variable `with:` sets is one refused beside it");
        let is = |k: &str, v: &str| assert!(got.contains(&(k.into(), v.into())), "{k}={v}: {got:?}");
        is("PARITY_SOURCE_ENGINE", "postgres");
        is("PARITY_SOURCE_WHERE", "day = '{{ ds }}'");
        is("PARITY_TARGET_DSN", "postgres://etl@new/shop");
        is("PARITY_TARGET_TIMEOUT_SECS", "900");
        is("PARITY_KEY", "day,id");
        is("PARITY_EXCLUDE", "loaded_at");
        is("PARITY_NARROW_ROWS", "{{ rows }}");
        is("PARITY_RECEIPT", "true");
        assert_eq!(got.len(), 12, "nothing it was not given: {got:?}");
        // And every key a side takes has its variable.
        for (side, key) in ["SOURCE", "TARGET"].iter().flat_map(|s| SIDE_KEYS.iter().map(move |k| (s, k))) {
            assert!(ENV.contains(&format!("PARITY_{side}_{}", key.to_ascii_uppercase()).as_str()), "{side} {key}");
        }
        for secret in ["PARITY_SOURCE_PASSWORD", "PARITY_TARGET_PASSWORD", "PARITY_RECEIPT_PRIVATE_KEY"] {
            assert!(!ENV.contains(&secret), "{secret} comes from a secret, beside `with:`");
        }
    }

    #[test]
    fn with_is_refused_where_the_check_would_refuse_it() {
        let refused = |change: fn(&mut Value), says: &str| {
            let mut with = base();
            change(&mut with);
            let e = vars_of(&with).unwrap_err();
            assert!(e.contains(says), "expected {says:?} in: {e}");
            assert!(!e.contains("hunter2"), "{e}");
        };
        assert!(vars_of(&base()).is_ok());
        refused(|w| w["target"] = Value::Null, "with.target is required");
        refused(|w| w["target"] = json!("orders"), "with.target is a mapping");
        refused(|w| w["source"]["table"] = json!(" "), "with.source.table is required");
        refused(|w| w["source"]["engine"] = json!("mysql"), "is not a store the check compares");
        refused(|w| w["source"]["tabel"] = json!("x"), "with.source has no 'tabel'");
        refused(|w| w["target"]["password"] = json!("hunter2"), "as PARITY_TARGET_PASSWORD in `env:`");
        refused(|w| w["target"]["dsn"] = json!("postgres://etl:hunter2@db/shop"), "with.target.dsn carries a password");
        refused(|w| w["source"]["timeout_secs"] = json!(-1), "with.source.timeout_secs is a whole number");
        refused(|w| w["float_digits"] = json!("six"), "with.float_digits is a whole number");
        refused(|w| w["keys"] = json!("id"), "has no 'keys'");
        refused(|w| w["receipt"] = json!("yes"), "with.receipt is true or false");
        refused(|w| w["key"] = json!([1]), "is not a column's name");
        refused(|w| w["key"] = json!(["a,b"]), "holds a comma");
        refused(|w| w["exclude"] = json!({ "columns": "a" }), "with.exclude is a column's name");
        let mut later = base();
        later["source"]["engine"] = json!("{{ engine }}");
        assert!(vars_of(&later).is_ok(), "filled in later");
    }
}
