//! The parity check: is this partition the same on both stores?
//!
//! A warehouse move is done when every partition is *shown* equal on the old store
//! and the new one. This module is the pure half of showing it. It writes the SQL
//! each side runs and says what the answers mean. The binary's `parity` subcommand
//! runs it (`dagron-step-sql parity`).
//!
//! The rules of the comparison (which types fall in which family, the canonical text
//! of each, the cell and the digest) are the row-digest spec's, and live in the
//! `dagron-digest` crate. What follows describes them as this check uses them.
//!
//! ## What is compared
//!
//! Two numbers per side, computed where the data is, so nothing but them crosses
//! the network:
//!
//! * **the row count**, which catches a dropped row and a duplicated one;
//! * **an order-independent checksum**: the sum, over the rows, of 60 bits of the
//!   MD5 of each row's canonical text. A sum does not care what order the rows come
//!   in, and unlike an XOR it counts a duplicated row twice. Any changed value
//!   changes the row's text and so, short of a 2⁻⁶⁰ collision, the sum.
//!
//! ## Canonical text, the hard part
//!
//! Two stores print the same value differently. Postgres prints `1.50`, BigQuery
//! `1.5`; a timestamp has as many spellings as there are warehouses. So a value is
//! never compared as the store prints it. Each side's columns are read from its
//! `information_schema`, each column is put in a **family**, and each family is
//! rendered in a form every store spells the same way:
//!
//! | Family | Canonical text |
//! |---|---|
//! | exact numeric (integers, decimals) | the value × 10^scale, as an integer: `1.50` at scale 2 is `150` |
//! | float | the same, rounded to `PARITY_FLOAT_DIGITS` places (default 6) |
//! | `numeric` with no declared scale | the same, rounded to those places, or to the other side's scale if that is larger |
//! | boolean | `1` or `0` |
//! | date | days since 1970-01-01 |
//! | timestamp | microseconds since 1970-01-01 00:00:00 UTC |
//! | text | the text itself |
//!
//! Integers are the one textual form every store agrees on, which is why most
//! families end in one. Each cell is written `length:text`, or `N` for NULL, so no
//! value can run into the next, NULL never equals the empty string, and a row's
//! text decodes one way only. The columns are taken in the order of their
//! lower-cased names, not their position, so a target whose columns were created in
//! another order still compares.
//!
//! ## Where it is strict
//!
//! * The two sides must have the **same columns** (by name, ignoring case), each of
//!   a family the other's can be compared with. A missing column is a difference,
//!   not something to skip. The one way past that is to name a column in
//!   `PARITY_EXCLUDE`: it is then compared on neither side, and the verdict says so.
//! * A type outside the families (JSON, arrays, structs, binary, time of day,
//!   intervals) is **refused**, never cast to text and hoped for. A comparison it
//!   cannot make honestly, it does not make.
//!
//! ## Where it is not exact, by design
//!
//! * Floats are compared at `PARITY_FLOAT_DIGITS` places, and stores round a tie
//!   (exactly …5 at the last place) differently. A float copied through Parquet is
//!   bit-for-bit the same, so a copy compares equal; a change below that place is
//!   not seen. On Postgres a float is rounded from its shortest decimal text, every
//!   digit of it, so a `real` or a `double precision` with more than 6 or 15
//!   significant digits is not cut short first. A session whose `extra_float_digits` is
//!   under 1 can print fewer, and its query fails at the first float it does; the driver
//!   asks for 2. A Postgres NaN or infinity is compared by its name.
//! * An exact numeric is compared at the larger of the two scales, at most 18
//!   places. A Postgres `numeric` with no declared scale has none to read, so it
//!   counts as having `PARITY_FLOAT_DIGITS`.
//! * A timestamp with no time zone is compared as if it were UTC on both sides. A
//!   column that is zoned on one side and not on the other compares instants against
//!   wall-clock readings, and differs unless the readings were UTC.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{bail, Context, Result};
use dagron_bisect::{sql::Relation, Answer, Ask};
use serde_json::{Map, Value};

use crate::Engine;

// The comparison's rules (the families, the canonical text of each, the cell and
// the digest) are the row-digest spec's, in `dagron-digest`. This module puts them
// to a relation: which columns, which rows, and the queries that narrow a difference.
pub use dagron_digest::{CompareAs, Family, DEFAULT_FLOAT_DIGITS, DIGEST, MAX_PLACES, SPEC_VERSION};
use dagron_digest::{sql, Dialect};

/// The spec's name for a store the parity check speaks. `None` is one it does not.
fn dialect(engine: Engine) -> Option<Dialect> {
    Some(match engine {
        Engine::Postgres => Dialect::Postgres,
        Engine::Redshift => Dialect::Redshift,
        Engine::Snowflake => Dialect::Snowflake,
        Engine::BigQuery => Dialect::BigQuery,
        Engine::Databricks => Dialect::Databricks,
        _ => return None,
    })
}

/// The dialect of a side's store. [`Side::new`] refuses every store without one.
fn spoken(engine: Engine) -> Dialect {
    dialect(engine).expect("refused in Side::new")
}

/// The stores a parity check speaks: the five dialects Freshet renders for.
fn supported(engine: Engine) -> Result<()> {
    match engine {
        Engine::Postgres | Engine::Redshift | Engine::Snowflake | Engine::BigQuery | Engine::Databricks => Ok(()),
        other => bail!(
            "the parity check runs on postgres, redshift, snowflake, bigquery and databricks, the \
             warehouses Freshet plans for; {other:?} is not one of them. Its canonical forms are \
             written per store, and none is written for this one."
        ),
    }
}

/// One side of a comparison: which relation, which rows of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Side {
    pub engine: Engine,
    /// The relation as this side's SQL writes it (`analytics.events`). Composed
    /// from `schema` and `table` when not given.
    pub relation: String,
    /// The schema, as the move named it: `analytics`, or two parts where the store
    /// nests (`db.schema` on Snowflake, `catalog.schema` on Databricks,
    /// `project.dataset` on BigQuery). `None` is the session's current schema.
    pub schema: Option<String>,
    /// As it is written in this store's SQL: folded when it is plain, and kept as it is
    /// between the store's quotes (`"User"`).
    pub table: String,
    /// The table that the columns are read from, by the schema's name and its own, when
    /// `relation` was given and is not that.
    pub columns_of: Option<String>,
    /// The rows compared, as a SQL predicate in this side's dialect, such as
    /// `dt IN (DATE '2026-06-20')`. `None` compares the whole relation.
    pub predicate: Option<String>,
}

impl Side {
    pub fn new(engine: Engine, schema: Option<String>, table: String, relation: Option<String>, predicate: Option<String>) -> Result<Side> {
        supported(engine)?;
        for name in schema.iter().flat_map(|s| s.split('.')).chain(std::iter::once(table.as_str())) {
            let name = exact(engine, name).unwrap_or(name);
            if name.is_empty() || name.chars().any(|c| matches!(c, '\'' | '"' | '`' | '\\') || c.is_control()) {
                bail!(
                    "'{name}' cannot name a relation here: it is empty or holds a quote, a backslash \
                     or a control character, and it goes into a string literal on every store"
                );
            }
        }
        if engine == Engine::BigQuery && schema.is_none() {
            bail!(
                "a BigQuery side needs its dataset (`dataset` or `project.dataset`): BigQuery's \
                 INFORMATION_SCHEMA is read per dataset, so there is no current one to fall back on"
            );
        }
        let names = schema.iter().flat_map(|s| s.split('.')).chain([table.as_str()]);
        let named = names.map(|name| ident(engine, name)).collect::<Vec<_>>().join(".");
        let (relation, columns_of) = match relation.filter(|r| !r.trim().is_empty()) {
            Some(r) if r.trim() != named => (r, Some(named)),
            _ => (named, None),
        };
        Ok(Side { engine, relation, schema, table, columns_of, predicate: predicate.filter(|p| !p.trim().is_empty()) })
    }
}

/// A plain identifier: what a store folds rather than takes literally.
fn is_plain(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// What stands between the store's quotes, when `name` is written in them.
fn exact(engine: Engine, name: &str) -> Option<&str> {
    let quote = if matches!(engine, Engine::BigQuery | Engine::Databricks) { '`' } else { '"' };
    name.strip_prefix(quote)?.strip_suffix(quote)
}

/// An identifier as this store's SQL writes it: bare when plain, quoted otherwise. A
/// plain name that has to be quoted all the same, as a reserved word does, is given in
/// the store's quotes by whoever knows that it is one, as Freshet does.
fn ident(engine: Engine, name: &str) -> String {
    if is_plain(name) || exact(engine, name).is_some() {
        return name.to_string();
    }
    match engine {
        Engine::BigQuery | Engine::Databricks => format!("`{name}`"),
        _ => format!("\"{name}\""),
    }
}

/// A column exactly as the store keeps it, always quoted. A stored name is the
/// truth here, and quoting it is the one way to refer to it that no store folds:
/// bare, a Postgres column created as `"Mixed"` would be read as `mixed`, and one
/// named `user` would be a syntax error.
fn quoted(engine: Engine, name: &str) -> String {
    sql::quoted(spoken(engine), name)
}

/// The name a store keeps in `information_schema` for an identifier written the way
/// [`ident`] writes it. A plain name is folded, lower-case on Postgres and Redshift,
/// upper-case on Snowflake. Databricks folds every name to lower case, and so does
/// Redshift, a quoted one too, unless a cluster has `enable_case_sensitive_identifier`
/// on. BigQuery keeps table names exactly as written.
fn stored(engine: Engine, name: &str) -> String {
    if let Some(name) = exact(engine, name) {
        return match engine {
            Engine::Databricks | Engine::Redshift => name.to_ascii_lowercase(),
            _ => name.to_string(),
        };
    }
    match engine {
        Engine::Postgres | Engine::Redshift if is_plain(name) => name.to_ascii_lowercase(),
        Engine::Snowflake if is_plain(name) => name.to_ascii_uppercase(),
        Engine::Databricks => name.to_ascii_lowercase(),
        _ => name.to_string(),
    }
}

/// The SQL that lists `side`'s columns, one row per column, every value as text so
/// any transport can read it.
pub fn discovery_sql(side: &Side) -> String {
    let e = side.engine;
    let lit = |s: &str| format!("'{}'", stored(e, s));
    let parts: Vec<&str> = side.schema.as_deref().map(|s| s.split('.').collect()).unwrap_or_default();
    // (where information_schema lives, the schema to match)
    let (catalog, schema) = match parts.as_slice() {
        [] => (None, None),
        [s] => (None, Some(*s)),
        [c, s, ..] => (Some(*c), Some(*s)),
    };
    let current = match e {
        Engine::Snowflake => "CURRENT_SCHEMA()",
        _ => "current_schema()",
    };
    let schema_match = schema.map(lit).unwrap_or_else(|| current.to_string());
    match e {
        Engine::Postgres | Engine::Redshift => {
            let text = if e == Engine::Postgres { "text" } else { "varchar" };
            format!(
                "SELECT CAST(table_schema AS {text}) AS table_schema, CAST(table_name AS {text}) AS table_name, \
                 CAST(column_name AS {text}) AS column_name, CAST(data_type AS {text}) AS data_type, \
                 CAST(numeric_scale AS {text}) AS numeric_scale\nFROM information_schema.columns\n\
                 WHERE table_schema = {schema_match} AND table_name = {}\nORDER BY ordinal_position",
                lit(&side.table)
            )
        }
        Engine::Snowflake => {
            let view = match catalog {
                Some(db) => format!("{}.information_schema.columns", ident(e, db)),
                None => "information_schema.columns".into(),
            };
            format!(
                "SELECT table_schema, table_name, column_name, data_type, \
                 TO_VARCHAR(numeric_scale) AS numeric_scale\nFROM {view}\n\
                 WHERE table_schema = {schema_match} AND table_name = {}\nORDER BY ordinal_position",
                lit(&side.table)
            )
        }
        Engine::BigQuery => {
            let mut view: Vec<String> = parts.iter().map(|p| ident(e, p)).collect();
            view.push("INFORMATION_SCHEMA".into());
            view.push("COLUMNS".into());
            format!(
                "SELECT table_schema, table_name, column_name, data_type, CAST(NULL AS STRING) AS numeric_scale\n\
                 FROM {}\nWHERE table_name = {}\nORDER BY ordinal_position",
                view.join("."),
                lit(&side.table)
            )
        }
        Engine::Databricks => {
            let view = match catalog {
                Some(c) => format!("{}.information_schema.columns", ident(e, c)),
                None => "information_schema.columns".into(),
            };
            format!(
                "SELECT table_schema, table_name, column_name, data_type, \
                 CAST(numeric_scale AS STRING) AS numeric_scale\nFROM {view}\n\
                 WHERE table_schema = {schema_match} AND table_name = {}\nORDER BY ordinal_position",
                lit(&side.table)
            )
        }
        _ => unreachable!("refused in Side::new"),
    }
}

/// One column, as one side has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// As the store keeps it, which is how this side's SQL refers to it.
    pub name: String,
    pub data_type: String,
    pub family: Family,
}

/// Put a store's type name in its family, or refuse it. A store the parity check
/// does not speak has no families.
pub fn classify(engine: Engine, data_type: &str, scale: Option<u32>) -> Option<Family> {
    dagron_digest::classify(dialect(engine)?, data_type, scale)
}

/// The schema that the rows [`discovery_sql`] returned are of.
pub fn schema_of(rows: &[Map<String, Value>]) -> Option<String> {
    let row = rows.first()?.iter();
    row.filter(|(k, _)| k.eq_ignore_ascii_case("table_schema")).find_map(|(_, v)| v.as_str().map(str::to_string))
}

/// Take the columns that are not to be compared out of the rows [`discovery_sql`] returned, and
/// say which they are, as the store spells them. Before their types are looked at: one that
/// cannot be compared does not then refuse the rest of the relation.
pub fn leave_out(rows: &mut Vec<Map<String, Value>>, names: &[String]) -> Vec<String> {
    let mut left_out = Vec::new();
    rows.retain(|row| {
        let name = row.iter().find(|(k, _)| k.eq_ignore_ascii_case("column_name")).and_then(|(_, v)| v.as_str());
        let Some(name) = name.filter(|name| names.iter().any(|n| n.eq_ignore_ascii_case(name))) else {
            return true;
        };
        left_out.push(name.to_string());
        false
    });
    left_out
}

/// Read the rows [`discovery_sql`] returned into columns.
///
/// Refuses what cannot be compared honestly: no columns (no such relation, as far
/// as this side can see), columns of more than one relation (a name that matched
/// twice), two columns whose names differ only in case, and a type outside the
/// families.
pub fn columns(side: &Side, rows: &[Map<String, Value>]) -> Result<Vec<Column>> {
    let text = |row: &Map<String, Value>, key: &str| -> Option<String> {
        // Stores disagree on the case of a result's column names.
        row.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .and_then(|(_, v)| match v {
                Value::String(s) => Some(s.clone()),
                Value::Null => None,
                other => Some(other.to_string()),
            })
    };
    if rows.is_empty() {
        bail!(
            "{:?} shows no columns for {}: the relation does not exist where this side looked, or \
             this side cannot see it",
            side.engine,
            side.relation
        );
    }
    let mut relations: Vec<String> = rows
        .iter()
        .map(|r| format!("{}.{}", text(r, "table_schema").unwrap_or_default(), text(r, "table_name").unwrap_or_default()))
        .collect();
    relations.sort();
    relations.dedup();
    if relations.len() > 1 {
        bail!(
            "{} matched more than one relation ({}). Name the schema, or the table as the store \
             spells it.",
            side.relation,
            relations.join(", ")
        );
    }
    let mut seen: BTreeMap<String, String> = BTreeMap::new();
    let mut unsupported = Vec::new();
    let mut out = Vec::new();
    for row in rows {
        let name = text(row, "column_name").unwrap_or_default();
        let data_type = text(row, "data_type").unwrap_or_default();
        let scale = text(row, "numeric_scale").and_then(|s| s.trim().parse::<u32>().ok());
        if name.is_empty() || name.chars().any(|c| matches!(c, '"' | '`') || c.is_control()) {
            bail!("{} has a column named {name:?}, which cannot be quoted on every store", side.relation);
        }
        if let Some(other) = seen.insert(name.to_ascii_lowercase(), name.clone()) {
            bail!("{} has two columns whose names differ only in case ({other}, {name}), which cannot be paired with the other side's", side.relation);
        }
        match classify(side.engine, &data_type, scale) {
            Some(family) => out.push(Column { name, data_type, family }),
            None => unsupported.push(format!("{name} ({data_type})")),
        }
    }
    if !unsupported.is_empty() {
        bail!(
            "{} has columns whose type the parity check cannot compare honestly: {}. Only exact \
             and float numerics, booleans, dates, timestamps and text are compared; anything else \
             is refused rather than cast to text and hoped for.",
            side.relation,
            unsupported.join(", ")
        );
    }
    Ok(out)
}

/// One column of the comparison: its name on each side, and how it is compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pair {
    pub source: Column,
    pub target: Column,
    pub compare: CompareAs,
}

/// Pair the two sides' columns by name, ignoring case, in the order of their
/// lower-cased names. `Err` lists every difference: a column only one side has, and
/// a column whose families cannot be compared. Either means the relations are not
/// the same shape, so they are not shown equal.
pub fn align(source: &[Column], target: &[Column], float_digits: u32) -> Result<Vec<Pair>, Vec<String>> {
    let by_name = |cols: &[Column]| -> BTreeMap<String, Column> {
        cols.iter().map(|c| (c.name.to_ascii_lowercase(), c.clone())).collect()
    };
    let (s, t) = (by_name(source), by_name(target));
    let mut problems = Vec::new();
    let mut pairs = Vec::new();
    for (key, sc) in &s {
        let Some(tc) = t.get(key) else {
            problems.push(format!("`{}` is on the source only", sc.name));
            continue;
        };
        let Some(compare) = dagron_digest::compare_as(sc.family, tc.family, float_digits) else {
            problems.push(format!("`{}` is {} on the source and {} on the target", sc.name, sc.family, tc.family));
            continue;
        };
        pairs.push(Pair { source: sc.clone(), target: tc.clone(), compare });
    }
    for (key, tc) in &t {
        if !s.contains_key(key) {
            problems.push(format!("`{}` is on the target only", tc.name));
        }
    }
    if problems.is_empty() {
        Ok(pairs)
    } else {
        Err(problems)
    }
}

/// The type a store's text is, for `CAST(… AS …)`.
fn text_type(e: Engine) -> &'static str {
    sql::text_type(spoken(e))
}

/// A decimal wide enough to sum 60-bit integers over any partition.
fn wide_decimal(e: Engine) -> &'static str {
    sql::wide_decimal(spoken(e))
}

/// `v`'s canonical text, by [`CompareAs`], in this store's SQL. NULL stays NULL;
/// [`cell`] encodes it.
fn canonical(e: Engine, v: &str, compare: CompareAs, family: Family) -> String {
    sql::canonical(spoken(e), v, compare, family)
}

/// One cell: `length:text`, or `N` for NULL. Self-delimiting, so a row's text has
/// exactly one reading, and NULL is not the empty string (`0:`).
fn cell(e: Engine, expr: &str) -> String {
    sql::cell(spoken(e), expr)
}

/// 60 bits of the row text's MD5, as an integer: the first 15 hex digits. Fits a
/// signed 64-bit integer everywhere.
fn row_hash(e: Engine, row: &str) -> String {
    sql::row_digest(spoken(e), row)
}

/// Which side of a [`Pair`] a query is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    Source,
    Target,
}

/// The rows the checksum sums, each with its 60-bit hash as `freshet_h` and, when
/// `shown`, its columns as text, as the store prints them.
fn hashed(side: &Side, pairs: &[Pair], which: Which, shown: bool) -> String {
    let e = side.engine;
    let column = |p: &Pair| match which {
        Which::Source => p.source.clone(),
        Which::Target => p.target.clone(),
    };
    let cells: Vec<String> = pairs
        .iter()
        .map(|p| {
            let col = column(p);
            let expr = canonical(e, &format!("freshet_rows.{}", quoted(e, &col.name)), p.compare, col.family);
            cell(e, &expr)
        })
        .collect();
    let row = cells.join("\n      || ");
    let shown: String = if shown {
        pairs
            .iter()
            .map(|p| format!(",\n         CAST(freshet_rows.{q} AS {t}) AS {q}", q = quoted(e, &column(p).name), t = text_type(e)))
            .collect()
    } else {
        String::new()
    };
    let filter = side.predicate.as_ref().map(|p| format!("\n  WHERE {p}")).unwrap_or_default();
    format!(
        "SELECT {h} AS freshet_h{shown}\n  FROM {rel} AS freshet_rows{filter}",
        h = row_hash(e, &format!("\n         {row}\n      ")),
        rel = side.relation,
    )
}

/// The one-row query that fingerprints `side`: `row_count` and `checksum`, both as
/// text, because a sum this wide is a type some transports cannot decode.
pub fn checksum_sql(side: &Side, pairs: &[Pair], which: Which) -> String {
    let e = side.engine;
    let t = text_type(e);
    format!(
        "SELECT CAST(COUNT(*) AS {t}) AS row_count,\n       CAST(COALESCE(SUM(CAST(freshet_h AS {w})), 0) AS {t}) AS checksum\n\
         FROM (\n  {rows}\n) AS freshet_parity",
        w = wide_decimal(e),
        rows = hashed(side, pairs, which, false),
    )
}

/// The one-row query for whether `side` has a row where each of `parts` holds: `p0`, `p1`,
/// … in their order, `1` or `0` as text.
pub fn has_rows_sql(side: &Side, parts: &[&str]) -> String {
    let t = text_type(side.engine);
    let asked: Vec<String> = parts
        .iter()
        .enumerate()
        .map(|(i, part)| format!("CAST(COALESCE(MAX(CASE WHEN ({part}) THEN 1 ELSE 0 END), 0) AS {t}) AS p{i}"))
        .collect();
    let filter = side.predicate.as_ref().map(|p| format!("\nWHERE {p}")).unwrap_or_default();
    format!("SELECT {}\nFROM {}{filter}", asked.join(",\n       "), from(side))
}

/// What the walk's queries call the relation they read.
pub const ALIAS: &str = "freshet_rows";

/// What they read `FROM`, with that alias.
pub fn from(side: &Side) -> String {
    format!("{} AS {ALIAS}", side.relation)
}

/// The query for what a store says its version is, as `version`. BigQuery has none.
pub fn version_sql(engine: Engine) -> Option<&'static str> {
    match engine {
        Engine::Postgres => Some("SELECT current_setting('server_version') AS version"),
        Engine::Redshift | Engine::Databricks => Some("SELECT version() AS version"),
        Engine::Snowflake => Some("SELECT CURRENT_VERSION() AS version"),
        _ => None,
    }
}

/// `side` as the walk over its keys reads it: the same rows and the same digests as
/// [`checksum_sql`], placed by `key`. The key's columns are named ignoring case, as the
/// two sides' columns are paired.
pub fn keyed(side: &Side, pairs: &[Pair], which: Which, key: &[String]) -> Result<Relation> {
    let columns: Vec<dagron_bisect::sql::Column<'_>> = pairs
        .iter()
        .map(|p| {
            let column = match which {
                Which::Source => &p.source,
                Which::Target => &p.target,
            };
            dagron_bisect::sql::Column { name: &column.name, family: column.family, compare: p.compare }
        })
        .collect();
    let key: Vec<&str> = key.iter().map(String::as_str).collect();
    Relation::over(spoken(side.engine), &from(side), ALIAS, side.predicate.as_deref(), &columns, &key)
        .map_err(|e| anyhow::anyhow!("{}: {e}", side.relation))
}

/// What a side answered `ask`, from rows that came back as objects.
pub fn answer(ask: &Ask, rows: &[Map<String, Value>]) -> Result<Answer> {
    let cell = |row: &Map<String, Value>, name: &str| {
        // Stores disagree on the case of a result's column names.
        row.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).and_then(|(_, v)| match v {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            other => Some(other.to_string()),
        })
    };
    let rows = rows.iter().map(|row| ask.columns().iter().map(|name| cell(row, name)).collect());
    Ok(Answer::read(ask, rows)?)
}

/// A key the walk reports, as an object a person can look the row up by: its columns, as
/// the source names them, and each value as the column shows it.
pub fn key_object(key: &str, columns: &[&Pair]) -> Value {
    let values = dagron_bisect::values(key).unwrap_or_default();
    let object = columns.iter().zip(values).map(|(pair, value)| {
        let shown = value.map(|v| Value::String(dagron_bisect::readable(pair.compare, &v)));
        (pair.source.name.clone(), shown.unwrap_or(Value::Null))
    });
    Value::Object(object.collect())
}

/// The buckets a difference is narrowed into, by the row hash's residue. Each holds
/// about 1/4096 of the rows compared, and the list of them fits one read.
pub const BUCKETS: u32 = 4096;

/// Each bucket's `row_count` and `checksum`, one row per bucket that has rows. A
/// bucket whose numbers differ between the sides holds a row that differs.
pub fn buckets_sql(side: &Side, pairs: &[Pair], which: Which) -> String {
    let e = side.engine;
    let t = text_type(e);
    format!(
        "SELECT CAST(MOD(freshet_h, {BUCKETS}) AS {t}) AS bucket,\n       CAST(COUNT(*) AS {t}) AS row_count,\n       \
         CAST(SUM(CAST(freshet_h AS {w})) AS {t}) AS checksum\n\
         FROM (\n  {rows}\n) AS freshet_parity\nGROUP BY MOD(freshet_h, {BUCKETS})",
        w = wide_decimal(e),
        rows = hashed(side, pairs, which, false),
    )
}

/// The row hashes in `buckets`, each with how many rows carry it.
pub fn hashes_sql(side: &Side, pairs: &[Pair], which: Which, buckets: &[u32]) -> String {
    let e = side.engine;
    let t = text_type(e);
    let list: Vec<String> = buckets.iter().map(u32::to_string).collect();
    format!(
        "SELECT CAST(freshet_h AS {t}) AS hash, CAST(COUNT(*) AS {t}) AS copies\n\
         FROM (\n  {rows}\n) AS freshet_parity\nWHERE MOD(freshet_h, {BUCKETS}) IN ({list})\nGROUP BY freshet_h",
        rows = hashed(side, pairs, which, false),
        list = list.join(", "),
    )
}

/// The rows whose hash is one of `hashes`, each column as text. A hash is the
/// decimal [`read_hashes`] gives, digits only, so it is safe as a literal.
pub fn rows_sql(side: &Side, pairs: &[Pair], which: Which, hashes: &[String]) -> String {
    debug_assert!(hashes.iter().all(|h| !h.is_empty() && h.bytes().all(|b| b.is_ascii_digit())));
    format!(
        "SELECT *\nFROM (\n  {rows}\n) AS freshet_parity\nWHERE freshet_h IN ({list})\nLIMIT {limit}",
        rows = hashed(side, pairs, which, true),
        list = hashes.join(", "),
        limit = MAX_SHOWN_ROWS,
    )
}

/// The most rows [`rows_sql`] reads: a hash a whole block of duplicates shares
/// would otherwise bring every copy.
pub const MAX_SHOWN_ROWS: usize = 1000;

/// An integer a query returned as text (or as a number), digits only: `123.0` and
/// `0123` are both `123`.
fn integer(row: &Map<String, Value>, key: &str) -> Result<String> {
    let v = row
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v)
        .ok_or_else(|| anyhow::anyhow!("the query returned no `{key}`"))?;
    let raw = match v {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        other => bail!("`{key}` came back as {other}, not a number"),
    };
    let digits = raw.split('.').next().unwrap_or("").trim_start_matches('+');
    let (sign, body) = digits.strip_prefix('-').map(|b| ("-", b)).unwrap_or(("", digits));
    if body.is_empty() || !body.bytes().all(|b| b.is_ascii_digit()) || raw.split('.').nth(1).is_some_and(|f| f.bytes().any(|b| b != b'0')) {
        bail!("`{key}` came back as '{raw}', not an integer");
    }
    let body = body.trim_start_matches('0');
    Ok(if body.is_empty() { "0".into() } else { format!("{sign}{body}") })
}

/// The hash of a row [`rows_sql`] returned.
pub fn hash_of(row: &Map<String, Value>) -> Result<String> {
    integer(row, "freshet_h")
}

/// [`buckets_sql`]'s answer: bucket → (row count, checksum).
pub fn read_buckets(rows: &[Map<String, Value>]) -> Result<BTreeMap<u32, (String, String)>> {
    rows.iter()
        .map(|row| {
            let bucket: u32 = integer(row, "bucket")?.parse().context("a bucket out of range")?;
            Ok((bucket, (integer(row, "row_count")?, integer(row, "checksum")?)))
        })
        .collect()
}

/// The buckets whose numbers are not the same on both sides, a bucket only one side
/// has included.
pub fn differing_buckets(source: &BTreeMap<u32, (String, String)>, target: &BTreeMap<u32, (String, String)>) -> Vec<u32> {
    let ids: BTreeSet<u32> = source.keys().chain(target.keys()).copied().collect();
    ids.into_iter().filter(|b| source.get(b) != target.get(b)).collect()
}

/// [`hashes_sql`]'s answer: hash → copies.
pub fn read_hashes(rows: &[Map<String, Value>]) -> Result<BTreeMap<String, u64>> {
    rows.iter()
        .map(|row| Ok((integer(row, "hash")?, integer(row, "copies")?.parse().context("a count out of range")?)))
        .collect()
}

/// Rows one side has more copies of than the other: the hash, and how many more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Excess {
    pub hash: String,
    pub copies: u64,
}

/// The multiset difference of two sides' hashes: what the source has that the
/// target does not, then the other way. A changed row is one of each, its old
/// version on the source and its new one on the target.
pub fn excess(source: &BTreeMap<String, u64>, target: &BTreeMap<String, u64>) -> (Vec<Excess>, Vec<Excess>) {
    let over = |a: &BTreeMap<String, u64>, b: &BTreeMap<String, u64>| -> Vec<Excess> {
        a.iter()
            .filter_map(|(hash, &n)| {
                let m = b.get(hash).copied().unwrap_or(0);
                (n > m).then(|| Excess { hash: hash.clone(), copies: n - m })
            })
            .collect()
    };
    (over(source, target), over(target, source))
}

/// One side's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    pub row_count: String,
    pub checksum: String,
}

impl Fingerprint {
    /// Read the one row [`checksum_sql`] returns. The numbers are compared as
    /// integers, not text: a store may print `0` where another prints `0.0`… it
    /// should not, given the casts, but a difference in spelling is not a
    /// difference in data.
    pub fn from_rows(rows: &[Map<String, Value>]) -> Result<Fingerprint> {
        let [row] = rows else { bail!("the checksum query returned {} rows, not one", rows.len()) };
        let get = |key: &str| integer(row, key);
        Ok(Fingerprint { row_count: get("row_count")?, checksum: get("checksum")? })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn side(engine: Engine, schema: Option<&str>, table: &str) -> Side {
        Side::new(engine, schema.map(Into::into), table.into(), None, Some("dt IN (DATE '2026-06-20')".into())).unwrap()
    }

    fn col(name: &str, family: Family) -> Column {
        Column { name: name.into(), data_type: String::new(), family }
    }

    fn row(pairs: &[(&str, &str)]) -> Map<String, Value> {
        pairs.iter().map(|(k, v)| (k.to_string(), json!(v))).collect()
    }

    #[test]
    fn a_relation_is_composed_the_way_freshet_renders_one() {
        assert_eq!(side(Engine::Postgres, Some("analytics"), "events").relation, "analytics.events");
        assert_eq!(side(Engine::Snowflake, Some("ANALYTICS.MARTS"), "events").relation, "ANALYTICS.MARTS.events");
        assert_eq!(side(Engine::Postgres, None, "daily-events").relation, "\"daily-events\"");
        assert_eq!(side(Engine::Databricks, Some("main.marts"), "daily-events").relation, "main.marts.`daily-events`");
        let given = Side::new(Engine::Postgres, None, "events".into(), Some("public.events".into()), None).unwrap();
        assert_eq!(given.relation, "public.events", "a relation the move rendered is used as it is");
    }

    #[test]
    fn a_side_refuses_what_it_cannot_put_in_a_literal_or_look_up() {
        let e = Side::new(Engine::Postgres, None, "ev'ents".into(), None, None).unwrap_err().to_string();
        assert!(e.contains("quote"), "{e}");
        let e = Side::new(Engine::BigQuery, None, "events".into(), None, None).unwrap_err().to_string();
        assert!(e.contains("dataset"), "{e}");
        let e = Side::new(Engine::ClickHouse, None, "events".into(), None, None).unwrap_err().to_string();
        assert!(e.contains("Freshet plans for"), "{e}");
    }

    /// What Freshet gives for a reserved word whose case the store keeps.
    #[test]
    fn a_name_in_the_store_s_quotes_is_that_name() {
        let pg = side(Engine::Postgres, Some("analytics"), "\"User\"");
        assert_eq!(pg.relation, "analytics.\"User\"");
        assert!(discovery_sql(&pg).contains("table_schema = 'analytics' AND table_name = 'User'"), "{}", discovery_sql(&pg));
        let sf = side(Engine::Snowflake, Some("ANALYTICS.marts"), "\"order\"");
        assert_eq!(sf.relation, "ANALYTICS.marts.\"order\"");
        assert!(discovery_sql(&sf).contains("table_name = 'order'"), "{}", discovery_sql(&sf));
        let dbx = discovery_sql(&side(Engine::Databricks, None, "`Order`"));
        assert!(dbx.contains("table_name = 'order'"), "Databricks folds a quoted name too: {dbx}");
        // Another store's quotes are part of no name, nor are quotes within quotes.
        for (engine, name) in [(Engine::BigQuery, "\"t\""), (Engine::Postgres, "`t`"), (Engine::Postgres, "\"a\"b\""), (Engine::Postgres, "\"\""), (Engine::Postgres, "\"")] {
            assert!(Side::new(engine, Some("s".into()), name.into(), None, None).is_err(), "{engine:?} {name}");
        }
    }

    /// A plain name is looked up as the store folds it; anything else as written.
    #[test]
    fn discovery_looks_a_name_up_the_way_the_store_keeps_it() {
        let pg = discovery_sql(&side(Engine::Postgres, None, "Events"));
        assert!(pg.contains("table_schema = current_schema() AND table_name = 'events'"), "{pg}");
        assert!(pg.contains("CAST(numeric_scale AS text)"), "every value as text: {pg}");
        let sf = discovery_sql(&side(Engine::Snowflake, Some("ANALYTICS.marts"), "events"));
        assert!(sf.contains("FROM ANALYTICS.information_schema.columns"), "{sf}");
        assert!(sf.contains("table_schema = 'MARTS' AND table_name = 'EVENTS'"), "{sf}");
        let quoted = discovery_sql(&side(Engine::Snowflake, None, "Mixed Case"));
        assert!(quoted.contains("table_name = 'Mixed Case'"), "a quoted name keeps its case: {quoted}");
        let bq = discovery_sql(&side(Engine::BigQuery, Some("proj.analytics"), "Events"));
        assert!(bq.contains("FROM proj.analytics.INFORMATION_SCHEMA.COLUMNS"), "{bq}");
        assert!(bq.contains("table_name = 'Events'"), "BigQuery table names are case-sensitive: {bq}");
        let dbx = discovery_sql(&side(Engine::Databricks, Some("main.marts"), "Events"));
        assert!(dbx.contains("FROM main.information_schema.columns") && dbx.contains("table_name = 'events'"), "{dbx}");
    }

    #[test]
    fn types_fall_into_families_or_are_refused() {
        use Family::*;
        let cases = [
            (Engine::Postgres, "bigint", None, Some(Exact { scale: Some(0) })),
            (Engine::Postgres, "numeric", Some(2), Some(Exact { scale: Some(2) })),
            (Engine::Postgres, "numeric", None, Some(Exact { scale: None })),
            (Engine::Postgres, "double precision", None, Some(Float)),
            (Engine::Postgres, "timestamp with time zone", None, Some(Timestamp { zoned: true })),
            (Engine::Postgres, "character varying", None, Some(Text)),
            (Engine::Postgres, "jsonb", None, None),
            (Engine::Snowflake, "NUMBER", Some(0), Some(Exact { scale: Some(0) })),
            (Engine::Snowflake, "TIMESTAMP_NTZ", None, Some(Timestamp { zoned: false })),
            (Engine::Snowflake, "VARIANT", None, None),
            (Engine::BigQuery, "NUMERIC(10, 2)", None, Some(Exact { scale: Some(2) })),
            (Engine::BigQuery, "NUMERIC", None, Some(Exact { scale: Some(9) })),
            (Engine::BigQuery, "BIGNUMERIC", None, Some(Exact { scale: Some(38) })),
            (Engine::BigQuery, "TIMESTAMP", None, Some(Timestamp { zoned: true })),
            (Engine::BigQuery, "DATETIME", None, Some(Timestamp { zoned: false })),
            (Engine::BigQuery, "STRING(10)", None, Some(Text)),
            (Engine::BigQuery, "STRUCT<a INT64>", None, None),
            (Engine::Databricks, "DECIMAL", Some(4), Some(Exact { scale: Some(4) })),
            (Engine::Databricks, "TIMESTAMP_NTZ", None, Some(Timestamp { zoned: false })),
            (Engine::Databricks, "ARRAY", None, None),
            (Engine::Redshift, "timestamp without time zone", None, Some(Timestamp { zoned: false })),
        ];
        for (engine, ty, scale, want) in cases {
            assert_eq!(classify(engine, ty, scale), want, "{engine:?} {ty}");
        }
    }

    #[test]
    fn discovered_columns_are_read_and_the_ambiguous_refused() {
        let s = side(Engine::Postgres, Some("src"), "events");
        let rows = vec![
            row(&[("table_schema", "src"), ("table_name", "events"), ("column_name", "dt"), ("data_type", "date"), ("numeric_scale", "")]),
            row(&[("TABLE_SCHEMA", "src"), ("TABLE_NAME", "events"), ("COLUMN_NAME", "amount"), ("DATA_TYPE", "numeric"), ("NUMERIC_SCALE", "2")]),
        ];
        let cols = columns(&s, &rows).unwrap();
        assert_eq!(cols[1].family, Family::Exact { scale: Some(2) }, "result keys are matched ignoring case");

        assert!(columns(&s, &[]).unwrap_err().to_string().contains("no columns"));
        let mut two = rows.clone();
        two.push(row(&[("table_schema", "other"), ("table_name", "events"), ("column_name", "x"), ("data_type", "text")]));
        assert!(columns(&s, &two).unwrap_err().to_string().contains("more than one relation"));
        let mut odd = rows.clone();
        odd.push(row(&[("table_schema", "src"), ("table_name", "events"), ("column_name", "doc"), ("data_type", "jsonb")]));
        let e = columns(&s, &odd).unwrap_err().to_string();
        assert!(e.contains("doc (jsonb)") && e.contains("refused"), "{e}");
    }

    #[test]
    fn columns_pair_by_name_and_every_difference_is_listed() {
        let src = [col("DT", Family::Date), col("amount", Family::Exact { scale: Some(2) }), col("gone", Family::Text)];
        let dst = [col("dt", Family::Date), col("AMOUNT", Family::Exact { scale: Some(4) }), col("new", Family::Text)];
        let problems = align(&src, &dst, 6).unwrap_err();
        assert_eq!(problems, ["`gone` is on the source only", "`new` is on the target only"]);

        let pairs = align(&src[..2], &dst[..2], 6).unwrap();
        assert_eq!(pairs[0].source.name, "amount", "in the order of lower-cased names");
        assert_eq!(pairs[0].target.name, "AMOUNT", "each side keeps its own spelling");
        assert_eq!(pairs[0].compare, CompareAs::Scaled { places: 4, round: false }, "the larger scale");

        let mixed = align(&[col("x", Family::Exact { scale: None })], &[col("x", Family::Float)], 6).unwrap();
        assert_eq!(mixed[0].compare, CompareAs::Scaled { places: 6, round: true });
        let clash = align(&[col("x", Family::Date)], &[col("x", Family::Text)], 6).unwrap_err();
        assert_eq!(clash, ["`x` is date on the source and text on the target"]);
        let wide = align(&[col("x", Family::Exact { scale: Some(38) })], &[col("x", Family::Exact { scale: Some(38) })], 6).unwrap();
        assert_eq!(wide[0].compare, CompareAs::Scaled { places: MAX_PLACES, round: true });
    }

    /// The query the live test runs on Postgres, pinned so a change to it is a
    /// change someone reviewed.
    #[test]
    fn the_postgres_checksum_is_the_form_shown_to_work() {
        let s = side(Engine::Postgres, Some("src"), "events");
        let pairs = align(
            &[col("amount", Family::Exact { scale: Some(2) }), col("dt", Family::Date), col("note", Family::Text)],
            &[col("amount", Family::Exact { scale: Some(2) }), col("dt", Family::Date), col("note", Family::Text)],
            6,
        )
        .unwrap();
        let sql = checksum_sql(&s, &pairs, Which::Source);
        assert!(sql.contains(r#"COALESCE(CAST(LENGTH(CONVERT_TO(CAST(CAST(CAST(freshet_rows."amount" AS DECIMAL(38, 2)) * 100 AS DECIMAL(38, 0)) AS TEXT), 'UTF8'), 'UTF8') AS TEXT) || ':' || "#), "{sql}");
        assert!(sql.contains(r#"CAST(freshet_rows."dt" - DATE '1970-01-01' AS TEXT)"#), "{sql}");
        assert!(sql.contains("CAST('x' || SUBSTR(MD5(CONVERT_TO("), "in UTF-8, whatever the database is in: {sql}");
        assert!(sql.contains("FROM src.events AS freshet_rows\n  WHERE dt IN (DATE '2026-06-20')"), "{sql}");
        assert!(sql.contains("SUM(CAST(freshet_h AS NUMERIC(38,0)))"), "{sql}");
    }

    /// A Postgres float is rounded from its text. Cast to a decimal directly it lost
    /// every digit past the fifteenth, or the sixth for a `real`, before the rounding.
    #[test]
    fn a_postgres_float_is_rounded_from_its_shortest_text() {
        let cols = [col("exact", Family::Exact { scale: None }), col("ratio", Family::Float)];
        let pairs = align(&cols, &cols, 6).unwrap();
        let sql = checksum_sql(&side(Engine::Postgres, Some("src"), "events"), &pairs, Which::Source);
        let f = r#"CAST(freshet_rows."ratio" AS DOUBLE PRECISION)"#;
        assert!(sql.contains(&format!("CASE WHEN {f} IN ('NaN', 'Infinity', '-Infinity') THEN CAST({f} AS TEXT) ELSE ")), "{sql}");
        assert!(
            sql.contains(&format!(
                "WHEN CAST(CAST(CAST({f} AS TEXT) AS NUMERIC) AS DOUBLE PRECISION) = {f} THEN CAST(CAST({f} AS TEXT) AS NUMERIC) ELSE \
                 CAST(left(CAST({f} AS TEXT), 0) || 'a float is printed short: "
            )),
            "a float that is printed short is refused: {sql}"
        );
        // A numeric with no declared scale is rounded as before: it is exact as it is.
        assert!(sql.contains(r#"CAST(CAST(CAST(freshet_rows."exact" AS DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS TEXT)"#), "{sql}");
        // No other store's float form has changed.
        let redshift = checksum_sql(&side(Engine::Redshift, Some("s"), "events"), &pairs, Which::Source);
        assert!(redshift.contains(r#"CAST(CAST(CAST(freshet_rows."ratio" AS DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS VARCHAR)"#), "{redshift}");
    }

    #[test]
    fn every_store_gets_its_own_spelling_of_the_same_canonical_forms() {
        let pairs = align(
            &[col("ok", Family::Boolean), col("ts", Family::Timestamp { zoned: false }), col("dt", Family::Date)],
            &[col("ok", Family::Boolean), col("ts", Family::Timestamp { zoned: false }), col("dt", Family::Date)],
            6,
        )
        .unwrap();
        let expect = [
            (Engine::Redshift, Some("s"), ["STRTOL(SUBSTRING(MD5(", "DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00'", "DATEDIFF(day, DATE '1970-01-01'"]),
            (Engine::Snowflake, Some("s"), ["TO_NUMBER(SUBSTR(MD5(", "DATE_PART(epoch_microsecond", "NUMBER(38,0)"]),
            (Engine::BigQuery, Some("ds"), ["CAST(CONCAT('0x', SUBSTR(TO_HEX(MD5(", "UNIX_MICROS(TIMESTAMP(", "UNIX_DATE("]),
            (Engine::Databricks, Some("s"), ["conv(substr(md5(", "* 3600000000 + CAST(minute(freshet_rows.`ts`) AS BIGINT) * 60000000", "unix_date("]),
        ];
        for (engine, schema, needles) in expect {
            let sql = checksum_sql(&side(engine, schema, "events"), &pairs, Which::Target);
            for n in needles {
                assert!(sql.contains(n), "{engine:?} lacks {n}:\n{sql}");
            }
            let ok = if matches!(engine, Engine::BigQuery | Engine::Databricks) { "`ok`" } else { "\"ok\"" };
            assert!(sql.contains(&format!("CASE WHEN freshet_rows.{ok} THEN '1' WHEN NOT freshet_rows.{ok} THEN '0' END")), "{engine:?}:\n{sql}");
        }
    }

    #[test]
    fn a_fingerprint_is_read_as_integers_whatever_the_spelling() {
        let fp = Fingerprint::from_rows(&[row(&[("ROW_COUNT", "3"), ("CHECKSUM", "0042")])]).unwrap();
        assert_eq!(fp, Fingerprint { row_count: "3".into(), checksum: "42".into() });
        let fp = Fingerprint::from_rows(&[serde_json::Map::from_iter([("row_count".to_string(), json!(0)), ("checksum".to_string(), json!("0.0"))])]).unwrap();
        assert_eq!(fp, Fingerprint { row_count: "0".into(), checksum: "0".into() });
        assert!(Fingerprint::from_rows(&[row(&[("row_count", "1.5"), ("checksum", "1")])]).is_err());
        assert!(Fingerprint::from_rows(&[]).is_err());
    }

    fn pairs_of(names: &[&str]) -> Vec<Pair> {
        names
            .iter()
            .map(|n| Pair { source: col(n, Family::Text), target: col(&n.to_uppercase(), Family::Text), compare: CompareAs::Text })
            .collect()
    }

    /// Every narrowing query hashes rows exactly as the checksum does: the same
    /// subquery, so a bucket's numbers add up to the checksum's.
    #[test]
    fn narrowing_hashes_rows_as_the_checksum_does() {
        let pairs = pairs_of(&["note"]);
        for engine in [Engine::Postgres, Engine::Redshift, Engine::Snowflake, Engine::BigQuery, Engine::Databricks] {
            let side = side(engine, Some("analytics"), "events");
            let checksum = checksum_sql(&side, &pairs, Which::Source);
            let inner = &checksum[checksum.find("  SELECT").unwrap()..checksum.find(") AS freshet_parity").unwrap()];
            for sql in [
                buckets_sql(&side, &pairs, Which::Source),
                hashes_sql(&side, &pairs, Which::Source, &[7]),
            ] {
                assert!(sql.contains(inner), "{engine:?}: {sql}");
            }
            let buckets = buckets_sql(&side, &pairs, Which::Source);
            assert!(buckets.contains("MOD(freshet_h, 4096) AS ") && buckets.ends_with("GROUP BY MOD(freshet_h, 4096)"), "{buckets}");
            assert!(buckets.contains(&format!("AS {}) AS checksum", text_type(engine))), "{buckets}");
        }
    }

    #[test]
    fn narrowing_reads_only_the_buckets_and_rows_that_differ() {
        let pairs = pairs_of(&["note"]);
        let pg = side(Engine::Postgres, None, "events");
        let hashes = hashes_sql(&pg, &pairs, Which::Source, &[3, 4095]);
        assert!(hashes.contains("WHERE MOD(freshet_h, 4096) IN (3, 4095)\nGROUP BY freshet_h"), "{hashes}");
        let rows = rows_sql(&pg, &pairs, Which::Target, &["123".into(), "456".into()]);
        assert!(rows.contains("CAST(freshet_rows.\"NOTE\" AS TEXT) AS \"NOTE\""), "the side's own column, as text: {rows}");
        assert!(rows.contains("WHERE freshet_h IN (123, 456)\nLIMIT 1000"), "{rows}");
        assert!(rows.contains("WHERE dt IN (DATE '2026-06-20')"), "inside the partition: {rows}");
        let bq = rows_sql(&side(Engine::BigQuery, Some("proj.analytics"), "events"), &pairs, Which::Source, &["1".into()]);
        assert!(bq.contains("CAST(freshet_rows.`note` AS STRING) AS `note`"), "{bq}");
    }

    #[test]
    fn a_bucket_differs_when_its_numbers_do_or_one_side_lacks_it() {
        let source = read_buckets(&[
            row(&[("bucket", "1"), ("row_count", "2"), ("checksum", "10")]),
            row(&[("bucket", "2"), ("row_count", "1"), ("checksum", "5")]),
            row(&[("bucket", "3"), ("row_count", "1"), ("checksum", "7")]),
        ])
        .unwrap();
        let target = read_buckets(&[
            row(&[("BUCKET", "1"), ("ROW_COUNT", "2.0"), ("CHECKSUM", "010")]),
            row(&[("bucket", "2"), ("row_count", "1"), ("checksum", "6")]),
            row(&[("bucket", "9"), ("row_count", "1"), ("checksum", "9")]),
        ])
        .unwrap();
        assert_eq!(differing_buckets(&source, &target), [2, 3, 9], "a spelling is not a difference; a missing bucket is");
    }

    #[test]
    fn the_excess_is_what_one_side_has_more_copies_of() {
        let source = read_hashes(&[row(&[("hash", "11"), ("copies", "1")]), row(&[("hash", "22"), ("copies", "1")])]).unwrap();
        let target = read_hashes(&[row(&[("hash", "11"), ("copies", "2")]), row(&[("hash", "33"), ("copies", "1")])]).unwrap();
        let (only_source, only_target) = excess(&source, &target);
        assert_eq!(only_source, [Excess { hash: "22".into(), copies: 1 }]);
        assert_eq!(
            only_target,
            [Excess { hash: "11".into(), copies: 1 }, Excess { hash: "33".into(), copies: 1 }],
            "a duplicate is one more copy, and a new value a row the source lacks"
        );
    }
}
