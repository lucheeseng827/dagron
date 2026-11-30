//! `dagron-step-sql parity`: is one relation's partition the same on two stores?
//!
//! Each side is read from the environment under its own prefix, with the same
//! variables the step reads under `SQL_`: `PARITY_SOURCE_ENGINE`, `…_DSN`,
//! `…_PASSWORD`, `…_USER`, `…_TOKEN_TYPE`, `…_TIMEOUT_SECS`, and `PARITY_TARGET_…`
//! likewise. Then what to compare: `…_TABLE` (required), `…_SCHEMA`, `…_RELATION`
//! (the relation as that side's SQL writes it; composed from the two when unset)
//! and `…_WHERE` (the rows, as a predicate in that side's dialect).
//!
//! Both sides run through the step's own transports, so every rule they keep holds
//! here too: credentials masked by name, the deadline, a bounded read.
//!
//! The exit status is the verdict:
//!
//! | Exit | Meaning |
//! |---|---|
//! | 0 | **shown equal**: same columns, same row count, same checksum. One line on stdout says so |
//! | 2 | **shown different**: counts, checksums or columns differ. stderr says which |
//! | 1 | **not compared**: a side could not be read, or holds a type that cannot be compared honestly |
//!
//! With `$DAGRON_ARTIFACTS` set, `parity.json` records both sides' numbers, the
//! columns and how each was compared, whatever the verdict. It is the record a
//! cut-over is decided on.
//!
//! A partition shown different is then **narrowed** to its rows, when
//! `PARITY_NARROW_ROWS` (default 10) is not 0. Each side is bucketed by its row
//! hashes' residue ([`BUCKETS`] buckets), and the buckets whose numbers differ are
//! the ones holding a row that does. Their hashes are listed and the two lists
//! compared, which names exactly the rows one side has and the other does not, and
//! up to `PARITY_NARROW_ROWS` of them per side are read back and shown. A changed
//! row is one of each: its old version on the source, its new one on the target.
//! It is three more reads of the partition per side, made only once it is already
//! shown different, and it never changes the verdict.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use dagron_step_sql::parity::{
    align, buckets_sql, checksum_sql, columns, differing_buckets, discovery_sql, excess, hash_of, hashes_sql,
    read_buckets, read_hashes, rows_sql, Excess, Fingerprint, Pair, Side, Which, BUCKETS, DEFAULT_FLOAT_DIGITS,
    MAX_PLACES,
};
use dagron_step_sql::{Budget, Mode, Settings};
use serde_json::{json, Map, Value};

use crate::RowSink;

/// Exit status for "shown different", distinct from 1, "could not compare".
const DIFFERENT: i32 = 2;

pub async fn main() -> Result<()> {
    let get = |k: &str| std::env::var(k).ok();
    let float_digits = match get("PARITY_FLOAT_DIGITS").filter(|s| !s.trim().is_empty()) {
        None => DEFAULT_FLOAT_DIGITS,
        Some(raw) => {
            let d: u32 = raw.trim().parse().with_context(|| format!("PARITY_FLOAT_DIGITS must be an integer, got '{raw}'"))?;
            anyhow::ensure!(d <= MAX_PLACES, "PARITY_FLOAT_DIGITS is at most {MAX_PLACES}, got {d}");
            d
        }
    };
    let narrow_rows = match get("PARITY_NARROW_ROWS").filter(|s| !s.trim().is_empty()) {
        None => DEFAULT_NARROW_ROWS,
        Some(raw) => raw
            .trim()
            .parse::<usize>()
            .with_context(|| format!("PARITY_NARROW_ROWS must be a non-negative integer, got '{raw}'"))?,
    };
    let (source_conn, source) = side("PARITY_SOURCE_", &get)?;
    let (target_conn, target) = side("PARITY_TARGET_", &get)?;

    // Discovery, then the checksum, each on both sides at once.
    let (source_discovery, target_discovery) = (discovery_sql(&source), discovery_sql(&target));
    let (source_rows, target_rows) = tokio::try_join!(
        query(&source_conn, &source_discovery),
        query(&target_conn, &target_discovery),
    )
    .context("reading each side's columns")?;
    let source_cols = columns(&source, &source_rows).context("reading the source's columns")?;
    let target_cols = columns(&target, &target_rows).context("reading the target's columns")?;

    let pairs = match align(&source_cols, &target_cols, float_digits) {
        Ok(pairs) => pairs,
        Err(problems) => {
            let report = json!({
                "verdict": "different",
                "reason": "columns",
                "problems": problems,
                "source": describe(&source, None),
                "target": describe(&target, None),
            });
            write_report(&report)?;
            different(&format!(
                "the two relations do not have the same columns, so they are not shown equal:\n  - {}",
                problems.join("\n  - ")
            ));
        }
    };

    let source_sql = checksum_sql(&source, &pairs, Which::Source);
    let target_sql = checksum_sql(&target, &pairs, Which::Target);
    tracing::debug!(source = %source_sql, target = %target_sql, "checksum queries");
    let (s, t) = tokio::try_join!(query(&source_conn, &source_sql), query(&target_conn, &target_sql))
        .context("fingerprinting each side")?;
    let s = Fingerprint::from_rows(&s).context("reading the source's fingerprint")?;
    let t = Fingerprint::from_rows(&t).context("reading the target's fingerprint")?;

    let equal = s == t;
    let mut report = json!({
        "verdict": if equal { "equal" } else { "different" },
        "reason": if equal { Value::Null } else if s.row_count != t.row_count { "row_count".into() } else { "checksum".into() },
        "source": describe(&source, Some(&s)),
        "target": describe(&target, Some(&t)),
        "columns": pairs.iter().map(column_report).collect::<Vec<_>>(),
        "float_digits": float_digits,
    });
    if !equal {
        let why = if s.row_count != t.row_count {
            format!("the source has {} row(s) and the target {}", s.row_count, t.row_count)
        } else {
            format!(
                "both have {} row(s), but their checksums differ (source {}, target {}): at least one \
                 value is not the same",
                s.row_count, s.checksum, t.checksum
            )
        };
        let mut message = format!("{} and {} are not shown equal: {why}.", source.relation, target.relation);
        if narrow_rows > 0 {
            match narrow((&source_conn, &source), (&target_conn, &target), &pairs, narrow_rows).await {
                Ok((narrowed, lines)) => {
                    report["narrowed"] = narrowed;
                    message.push_str(&lines);
                }
                // The verdict stands, and is recorded, before the stop is the error.
                Err(e) if e.downcast_ref::<crate::stop::Stopped>().is_some() => {
                    write_report(&report)?;
                    return Err(e);
                }
                Err(e) => {
                    let e = format!("{e:#}");
                    message.push_str(&format!("\nparity: the difference could not be narrowed to its rows: {e}"));
                    report["narrowed"] = json!({ "error": e });
                }
            }
        }
        write_report(&report)?;
        different(&message);
    }
    write_report(&report)?;
    println!("equal: {} row(s), checksum {}", s.row_count, s.checksum);
    Ok(())
}

/// One side: how to reach it, and what to compare there.
fn side(prefix: &'static str, get: &impl Fn(&str) -> Option<String>) -> Result<(Settings, Side)> {
    let conn = Settings::from_env(prefix, get)?;
    let var = |name: &str| get(&format!("{prefix}{name}")).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let table = var("TABLE").with_context(|| format!("{prefix}TABLE is required: the table to compare"))?;
    let side = Side::new(conn.engine, var("SCHEMA"), table, var("RELATION"), var("WHERE"))
        .with_context(|| format!("reading the {prefix}… side"))?;
    Ok((conn, side))
}

/// Run one query and hand back its rows, through the step's own transports.
///
/// The budget is generous and still a budget: discovery returns a row per column,
/// the checksum one row, and a result past these limits is not a parity query's.
async fn query(conn: &Settings, sql: &str) -> Result<Vec<Map<String, Value>>> {
    query_within(conn, sql, Budget::new(10_000, 8 * 1024 * 1024)).await
}

/// [`query`], with a budget of its own: a narrowing's list of hashes is longer
/// than any other parity read, and each of its rows is a few dozen bytes.
async fn query_within(conn: &Settings, sql: &str, budget: Budget) -> Result<Vec<Map<String, Value>>> {
    let mut sink = RowSink::memory();
    crate::run(conn, sql, Mode::Rows, Some(&mut sink), budget)
        .await
        .with_context(|| format!("querying {:?} ({})", conn.engine, conn.var("DSN")))?;
    sink.into_lines()
        .iter()
        .map(|line| match serde_json::from_str::<Value>(line) {
            Ok(Value::Object(row)) => Ok(row),
            _ => anyhow::bail!("a result row is not a JSON object: {line}"),
        })
        .collect()
}

/// `PARITY_NARROW_ROWS` unset: the rows shown per side of a difference.
const DEFAULT_NARROW_ROWS: usize = 10;

/// The most row hashes a narrowing lists from one side. Past it, the report names
/// the buckets that differ and how many rows they hold.
const MAX_LISTED: u64 = 100_000;

/// Where two sides shown different differ, down to the rows when that fits:
/// the report's `narrowed`, and the lines said under the verdict.
async fn narrow(
    (sc, source): (&Settings, &Side),
    (tc, target): (&Settings, &Side),
    pairs: &[Pair],
    show: usize,
) -> Result<(Value, String)> {
    let (sq, tq) = (buckets_sql(source, pairs, Which::Source), buckets_sql(target, pairs, Which::Target));
    let (sb, tb) = tokio::try_join!(query(sc, &sq), query(tc, &tq))
    .context("bucketing each side's rows")?;
    let (sb, tb) = (read_buckets(&sb)?, read_buckets(&tb)?);
    let differing = differing_buckets(&sb, &tb);
    if differing.is_empty() {
        // The two reads disagree: the sides differed when fingerprinted and match
        // bucket for bucket now, so a side changed between them. There is nothing to
        // list, and `IN ()` is not SQL.
        let why = "every bucket matches now, so a side changed between the two reads; run it again once both sides are still";
        let report = json!({ "buckets": BUCKETS, "buckets_differing": 0, "rows_listed": false, "why": why });
        return Ok((report, format!("\nparity: narrowed to 0 of {BUCKETS} bucket(s): {why}.")));
    }
    let held = |b: &BTreeMap<u32, (String, String)>| -> u64 {
        differing.iter().filter_map(|id| b.get(id)).map(|(n, _)| n.parse::<u64>().unwrap_or(u64::MAX)).fold(0, u64::saturating_add)
    };
    let (in_source, in_target) = (held(&sb), held(&tb));
    let head = format!("\nparity: narrowed to {} of {BUCKETS} bucket(s)", differing.len());
    let mut report = json!({
        "buckets": BUCKETS,
        "buckets_differing": differing.len(),
        "rows_in_differing_buckets": { "source": in_source, "target": in_target },
    });
    if in_source.max(in_target) > MAX_LISTED {
        let why = format!(
            "they hold {in_source} row(s) on the source and {in_target} on the target, more than the {MAX_LISTED} listed at once"
        );
        report["rows_listed"] = false.into();
        report["why"] = why.clone().into();
        return Ok((report, format!("{head}, which {why}.")));
    }

    let big = || Budget::new(MAX_LISTED + 1, 64 * 1024 * 1024);
    let (sq, tq) = (
        hashes_sql(source, pairs, Which::Source, &differing),
        hashes_sql(target, pairs, Which::Target, &differing),
    );
    let (sh, th) = tokio::try_join!(query_within(sc, &sq, big()), query_within(tc, &tq, big()))
    .context("listing the row hashes in the buckets that differ")?;
    let (only_source, only_target) = excess(&read_hashes(&sh)?, &read_hashes(&th)?);
    let (shown_source, shown_target) = tokio::try_join!(
        shown(sc, source, pairs, Which::Source, &only_source, show),
        shown(tc, target, pairs, Which::Target, &only_target, show),
    )
    .context("reading back the rows that differ")?;

    let copies = |e: &[Excess]| e.iter().map(|x| x.copies).sum::<u64>();
    let mut lines = format!(
        "{head}: {} row(s) on the source only, {} on the target only",
        copies(&only_source),
        copies(&only_target)
    );
    for (label, all, rows) in [("source only", &only_source, &shown_source), ("target only", &only_target, &shown_target)] {
        for (n, row) in rows {
            let times = if *n > 1 { format!(" (x{n})") } else { String::new() };
            lines.push_str(&format!("\n  {label}{times}: {}", Value::Object(row.clone())));
        }
        if all.len() > rows.len() {
            lines.push_str(&format!("\n  {label}: and {} more", all.len() - rows.len()));
        }
    }
    let side_report = |all: &[Excess], rows: &[(u64, Map<String, Value>)]| {
        json!({
            "rows": copies(all),
            "distinct": all.len(),
            "shown": rows.iter().map(|(n, row)| json!({ "copies": n, "row": row })).collect::<Vec<_>>(),
        })
    };
    report["rows_listed"] = true.into();
    report["only_in_source"] = side_report(&only_source, &shown_source);
    report["only_in_target"] = side_report(&only_target, &shown_target);
    Ok((report, lines))
}

/// Up to `show` of one side's excess rows, read back: each with how many copies of
/// it the side has over the other, and its columns as the store prints them.
async fn shown(
    conn: &Settings,
    side: &Side,
    pairs: &[Pair],
    which: Which,
    excess: &[Excess],
    show: usize,
) -> Result<Vec<(u64, Map<String, Value>)>> {
    let picked = &excess[..excess.len().min(show)];
    if picked.is_empty() {
        return Ok(Vec::new());
    }
    let hashes: Vec<String> = picked.iter().map(|e| e.hash.clone()).collect();
    let rows = query(conn, &rows_sql(side, pairs, which, &hashes)).await?;
    let mut by_hash: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    for mut row in rows {
        let hash = hash_of(&row)?;
        row.retain(|k, _| !k.eq_ignore_ascii_case("freshet_h"));
        by_hash.entry(hash).or_insert(row);
    }
    Ok(picked.iter().filter_map(|e| by_hash.remove(&e.hash).map(|row| (e.copies, row))).collect())
}

fn describe(side: &Side, fp: Option<&Fingerprint>) -> Value {
    json!({
        "engine": format!("{:?}", side.engine).to_ascii_lowercase(),
        "relation": side.relation,
        "where": side.predicate,
        "row_count": fp.map(|f| f.row_count.clone()),
        "checksum": fp.map(|f| f.checksum.clone()),
    })
}

fn column_report(p: &Pair) -> Value {
    json!({
        "source": p.source.name,
        "source_type": p.source.data_type,
        "target": p.target.name,
        "target_type": p.target.data_type,
        "compared_as": p.compare.to_string(),
    })
}

fn write_report(report: &Value) -> Result<()> {
    let Some(dir) = std::env::var("DAGRON_ARTIFACTS").ok().filter(|d| !d.trim().is_empty()) else {
        return Ok(());
    };
    let path = std::path::Path::new(dir.trim()).join("parity.json");
    let body = serde_json::to_string_pretty(report).expect("a JSON value serializes");
    std::fs::write(&path, body).with_context(|| format!("writing {}", path.display()))
}

/// The verdict "shown different": said on stderr, and exit 2, so a run can tell it
/// from a check that could not be made.
fn different(message: &str) -> ! {
    eprintln!("parity: {message}");
    std::process::exit(DIFFERENT);
}
