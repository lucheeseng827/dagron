//! `step: sql-export`: `dagron-step-sql`'s export, a query's rows landed as a
//! file.
//!
//! ```yaml
//! - name: extract_orders
//!   step: sql-export
//!   env:
//!     - { name: SQL_PASSWORD, value_from: { secret: SHOP_DB_PASSWORD } }
//!   with:
//!     engine: postgres
//!     dsn: postgres://etl@shop-db:5432/shop       # the user, never the password
//!     query: SELECT id, amount FROM orders WHERE updated_at >= date '{{ ds }}'
//!     output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.parquet
//! ```
//!
//! `with:` takes what the step's `SQL_` variables say otherwise ([`ENV`]), with
//! the mode implied: an export. Its deadline is the task's `timeout_secs`. The password is never in it: `with:` is stored
//! with the workflow and shown wherever it is, so the password comes from a
//! secret, as `SQL_PASSWORD` in the task's `env:`. `output` is a location as the
//! clean step's are: a path or a URL, or `{ url, format, …options }` with the
//! output options the clean step's writer takes (`delimiter`, `row_group_rows`,
//! `null_as`); dagron-core checks it by the same rules as the clean step's.

use serde_json::Value;

use crate::holds_placeholder;

/// The keys `with:` takes.
/// No deadline among them: an export runs as long as its rows take (the step's
/// `SQL_TIMEOUT_SECS` does not apply to it), and the task's own `timeout_secs`
/// bounds it.
/// No `user` either: the connection takes the user from the DSN, which names
/// it (`postgres://etl@db/shop`).
pub const KEYS: &[&str] = &["engine", "dsn", "query", "output"];

/// The variables the step reads its configuration from when it is not a step
/// task: refused beside `with:`, which says all of it. `SQL_PASSWORD` is not
/// among them: it comes from a secret, beside `with:`.
pub const ENV: &[&str] = &[
    "SQL_ENGINE",
    "SQL_DSN",
    "SQL_USER",
    "SQL_MODE",
    "SQL_STATEMENT",
    "SQL_STATEMENT_FILE",
    "SQL_OUTPUT",
    "SQL_OUTPUT_FORMAT",
    "SQL_OUTPUT_OPTIONS",
    "SQL_TIMEOUT_SECS",
];

/// The engines an export reads from, as `engine:` names them. Other stores
/// unload with their own statement (ClickHouse `INSERT INTO FUNCTION s3(…)`,
/// Snowflake `COPY INTO`, BigQuery `EXPORT DATA`), run by the step's `exec`.
pub const ENGINES: &[&str] = &["postgres", "postgresql"];

/// A `with:` value as text: a string, or a number where text is meant.
fn text(with: &serde_json::Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match with.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.trim().is_empty() => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(format!("with.{key} is text, not {other}")),
    }
}

/// `with:` as the step's variables, checked: every one but the output, which
/// is a location (`dagron-files` reads it; dagron-core checks it as the clean
/// step's). `SQL_MODE` is `export`. An `engine` holding a `{{ … }}`
/// placeholder is checked once it is filled.
pub fn vars(with: &serde_json::Map<String, Value>) -> Result<Vec<(&'static str, String)>, String> {
    if let Some(k) = with.keys().find(|k| !KEYS.contains(&k.as_str())) {
        return Err(format!("`with:` has no '{k}' for sql-export (it takes {})", KEYS.join(", ")));
    }
    let engine = text(with, "engine")?.ok_or_else(|| format!("with.engine is required ({})", ENGINES[0]))?;
    if !holds_placeholder(&engine) && !ENGINES.contains(&engine.trim().to_ascii_lowercase().as_str()) {
        return Err(format!(
            "with.engine {engine:?}: sql-export reads from postgres. Other stores unload with their own \
             statement (INSERT INTO FUNCTION s3, COPY INTO, EXPORT DATA), run by dagron-step-sql's exec mode"
        ));
    }
    let dsn = text(with, "dsn")?.ok_or("with.dsn is required: where the store is, with the user and without the password")?;
    // A URL, as the step's driver reads a DSN: libpq's `host=… user=…` form
    // does not connect, and is refused before it is stored.
    let scheme = dsn.trim_start().split_once("://").map(|(s, _)| s.to_ascii_lowercase());
    if !holds_placeholder(&dsn) && !matches!(scheme.as_deref(), Some("postgres" | "postgresql")) {
        return Err(if inline_credential(&dsn) {
            "with.dsn carries a password, and is not a postgres:// URL: write postgres://user@host:5432/db, \
             and put the password in SQL_PASSWORD, from a secret"
                .into()
        } else {
            "with.dsn is a postgres:// URL (postgres://user@host:5432/db, or postgresql://user@/db?host=/run/postgresql \
             for a socket)"
                .into()
        });
    }
    if inline_credential(&dsn) {
        return Err(
            "with.dsn carries a password, which `with:` would store with the workflow and show wherever it is: \
             put the user in the DSN and the password in SQL_PASSWORD, from a secret (`value_from: { secret: … }`)"
                .into(),
        );
    }
    let query = text(with, "query")?.ok_or("with.query is required: the SELECT whose rows land at with.output")?;
    if with.get("output").is_none_or(Value::is_null) {
        return Err("with.output is required: where the rows land, a path or a URL".into());
    }
    Ok(vec![("SQL_MODE", "export".to_string()), ("SQL_ENGINE", engine), ("SQL_DSN", dsn), ("SQL_STATEMENT", query)])
}

/// `%XX` sequences decoded, and `+` as a space, as a query is read. Bytes that
/// do not decode to UTF-8 are replaced: the result is only compared.
fn percent_decoded(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
        match (b[i], b.get(i + 1).copied().and_then(hex), b.get(i + 2).copied().and_then(hex)) {
            (b'%', Some(h), Some(l)) => {
                out.push(h << 4 | l);
                i += 3;
            }
            (b'+', ..) => {
                out.push(b' ');
                i += 1;
            }
            (c, ..) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Whether a DSN carries a password: `scheme://user:pass@host` (the colon
/// inside the userinfo is the tell) or `?password=…`, which the Postgres driver
/// reads as well, its key decoded as the driver decodes it (`%70assword`); or,
/// in libpq's key/value form (`host=db password=…`), a `password` key.
pub fn inline_credential(dsn: &str) -> bool {
    let Some(after) = dsn.split_once("://").map(|(_, r)| r) else { return keyword_password(dsn) };
    let authority = &after[..after.find(['/', '?', '#']).unwrap_or(after.len())];
    let in_userinfo = authority.rsplit_once('@').is_some_and(|(userinfo, _)| userinfo.contains(':'));
    let query = after.split_once('?').map_or("", |(_, q)| q.split('#').next().unwrap_or(""));
    let in_query = query
        .split('&')
        .any(|kv| kv.split('=').next().is_some_and(|k| percent_decoded(k).eq_ignore_ascii_case("password")));
    in_userinfo || in_query
}

/// A `password` key in libpq's key/value form: the word, at the start or after
/// whitespace, then `=` (spaces may stand around it). A value that holds the
/// word (`user=password_reader`, a path) is not one.
fn keyword_password(dsn: &str) -> bool {
    let lower = dsn.to_ascii_lowercase();
    let mut from = 0;
    while let Some(at) = lower[from..].find("password") {
        let start = from + at;
        let end = start + "password".len();
        let starts_word = start == 0 || lower.as_bytes()[start - 1].is_ascii_whitespace();
        if starts_word && lower[end..].trim_start().starts_with('=') {
            return true;
        }
        from = end;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn vars_of(v: Value) -> Result<Vec<(&'static str, String)>, String> {
        vars(v.as_object().unwrap())
    }

    #[test]
    fn with_says_what_the_variables_would() {
        let got = vars_of(json!({
            "engine": "postgres", "dsn": "postgres://etl@db/shop",
            "query": "SELECT 1", "output": "o.parquet"
        }))
        .unwrap();
        assert_eq!(
            got,
            [
                ("SQL_MODE", "export".to_string()),
                ("SQL_ENGINE", "postgres".to_string()),
                ("SQL_DSN", "postgres://etl@db/shop".to_string()),
                ("SQL_STATEMENT", "SELECT 1".to_string()),
            ]
        );
        assert!(got.iter().all(|(k, _)| ENV.contains(k)), "every variable `with:` sets is one refused beside it");
        assert!(!ENV.contains(&"SQL_PASSWORD"), "the password comes from a secret, beside `with:`");
    }

    #[test]
    fn with_is_refused_where_the_step_would_refuse_it() {
        let base = json!({ "engine": "postgres", "dsn": "postgres://etl@db/shop", "query": "SELECT 1", "output": "o.csv" });
        let with = |k: &str, v: Value| {
            let mut w = base.clone();
            w[k] = v;
            vars_of(w)
        };
        let without = |k: &str| {
            let mut w = base.clone();
            w.as_object_mut().unwrap().remove(k);
            vars_of(w).unwrap_err()
        };
        assert!(vars_of(base.clone()).is_ok());
        assert!(with("qeury", json!("x")).unwrap_err().contains("no 'qeury'"));
        for k in ["engine", "dsn", "query", "output"] {
            assert!(without(k).contains(&format!("with.{k} is required")), "{k}");
        }
        let e = with("engine", json!("clickhouse")).unwrap_err();
        assert!(e.contains("reads from postgres") && e.contains("exec"), "{e}");
        assert!(with("engine", json!("PostgreSQL")).is_ok());
        let e = with("dsn", json!("postgres://etl:hunter2@db/shop")).unwrap_err();
        assert!(e.contains("carries a password") && !e.contains("hunter2"), "{e}");
        assert!(with("dsn", json!("postgres://etl@db/shop?password=x")).is_err());
        // Only a URL connects; a key/value DSN is refused, its password unsaid.
        let e = with("dsn", json!("host=db user=etl password=hunter2 dbname=shop")).unwrap_err();
        assert!(e.contains("carries a password") && e.contains("not a postgres:// URL") && !e.contains("hunter2"), "{e}");
        let e = with("dsn", json!("host=db user=etl dbname=shop")).unwrap_err();
        assert!(e.contains("is a postgres:// URL"), "{e}");
        assert!(with("dsn", json!("mysql://etl@db/shop")).unwrap_err().contains("postgres:// URL"));
        assert!(with("dsn", json!("PostgreSQL://etl@db/shop")).is_ok());
        assert!(with("dsn", json!("{{ shop_dsn }}")).is_ok(), "filled in later");
        assert!(with("dsn", json!("postgres://etl:{{ pw }}@db/shop")).unwrap_err().contains("carries a password"));
        let e = with("user", json!("etl")).unwrap_err();
        assert!(e.contains("no 'user'"), "the DSN names the user: {e}");
        let e = with("timeout_secs", json!(60)).unwrap_err();
        assert!(e.contains("no 'timeout_secs'"), "the task's own timeout_secs bounds an export: {e}");
        assert!(with("query", json!(["SELECT 1"])).unwrap_err().contains("is text"));
        // Filled in later.
        assert!(with("engine", json!("{{ engine }}")).is_ok());
    }

    #[test]
    fn a_password_in_a_dsn_is_found_however_it_is_written() {
        assert!(inline_credential("clickhouse://user:hunter2@host:8123"));
        assert!(!inline_credential("clickhouse://user@host:8123"));
        assert!(!inline_credential("clickhouse://host:8123/db"));
        assert!(!inline_credential("not a url"));
        assert!(inline_credential("postgres://etl@db/shop?password=hunter2"));
        assert!(inline_credential("postgresql:///shop?host=/run/pg&user=etl&PASSWORD=x"));
        for encoded in ["%70assword", "pass%77ord", "%50ASSWORD"] {
            assert!(inline_credential(&format!("postgres://etl@db/shop?{encoded}=hunter2")), "{encoded}");
        }
        assert!(!inline_credential("postgresql://etl@/shop?host=/var/run/postgresql"));
        // libpq's key/value form.
        assert!(inline_credential("host=db user=etl password=hunter2 dbname=shop"));
        assert!(inline_credential("host=db PASSWORD = 'a b' dbname=shop"));
        assert!(inline_credential("password=x"));
        assert!(!inline_credential("host=db user=password_reader dbname=shop"));
        assert!(!inline_credential("/data/password.duckdb"));
    }
}
