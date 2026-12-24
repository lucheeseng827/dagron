//! `dagron-step-sql parity`: is one relation's partition the same on two stores?
//!
//! Each side is read from the environment under its own prefix, with the same
//! variables the step reads under `SQL_`: `PARITY_SOURCE_ENGINE`, `…_DSN`,
//! `…_PASSWORD`, `…_USER`, `…_TOKEN_TYPE`, `…_TIMEOUT_SECS`, and `PARITY_TARGET_…`
//! likewise. Then what to compare: `…_TABLE` (required), `…_SCHEMA`, `…_RELATION`
//! (the relation as that side's SQL writes it; composed from the two when unset)
//! and `…_WHERE` (the rows, as a predicate in that side's dialect).
//!
//! As a `step: sql-parity` task it is configured by its `with:` instead (the same
//! settings, by the rules in `dagron_extract::parity`), with the two passwords still in
//! the environment.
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
//! | 1 | **not compared**: a side could not be read, or holds a type that cannot be compared honestly. Or a receipt was asked for, and could not be kept |
//!
//! `parity.json` records both sides' numbers, the columns and how each was compared,
//! whatever the verdict. It is the record a cut-over is decided on. It is kept in every
//! place the engine gave the task for it:
//!
//! - `DAGRON_ARTIFACTS_API` and `DAGRON_ARTIFACTS_TOKEN` (a task with `artifact_api: true`,
//!   which one in a container or a pod needs): `PUT {api}/{DAGRON_TASK}/parity.json`;
//! - `DAGRON_ARTIFACTS` (the local executor): `parity.json` in that folder and, with no
//!   API, `{DAGRON_TASK}/parity.json`, as the artifact store lays a run out.
//!
//! The verdict stands without it. A report that cannot be kept is a warning, and the exit
//! status waits 5 seconds for the API at most. Until there is a verdict, no older report is
//! left to be read as this attempt's: the files are gone, and the API's says it has none.
//!
//! With `PARITY_RECEIPT=true` the evidence is kept too, in `receipt.json`: every query that the
//! verdict and the keys rest on, and what each side answered ([`crate::receipt`]).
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
//!
//! `PARITY_EXCLUDE` (column names, comma-separated) leaves columns out of the comparison, on
//! both sides. The verdict and the report say which.
//!
//! With `PARITY_KEY` (the columns that name a row, comma-separated) it is narrowed to
//! **keys** instead, and no row is read back: each side sums its rows' digests by range
//! of the key, the ranges that differ are cut again, and the few rows left are listed by
//! key and digest. A key of one whole-number column is read by range from the second
//! question on, which an index or a file's statistics can answer without the rest of the
//! partition. That also tells a changed row from one missing and one added.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use dagron_bisect::{sql::Relation, Answer, Ask, Options, Walk};
use dagron_receipt::Recorder;
use dagron_step_sql::parity::{
    align, answer, buckets_sql, checksum_sql, columns, differing_buckets, discovery_sql, excess, has_rows_sql, hash_of, hashes_sql,
    key_object, keyed, leave_out, read_buckets, read_hashes, rows_sql, schema_of, version_sql, Excess, Fingerprint, Pair,
    Side, Which, BUCKETS, DEFAULT_FLOAT_DIGITS, DIGEST, MAX_PLACES, SPEC_VERSION,
};
use dagron_step_sql::{Budget, Mode, Settings};
use serde_json::{json, Map, Value};

use crate::RowSink;

/// Exit status for "shown different", distinct from 1, "could not compare".
const DIFFERENT: i32 = 2;

/// A `step: sql-parity` task's `with:`, as the variables it says: read by the rules
/// dagron checked it by, with the variables that would say the same refused beside it.
fn from_with() -> Result<Option<Vec<(String, String)>>> {
    use dagron_extract::parity::{vars, ENV, KEYS};
    let Some(raw) = std::env::var("DAGRON_STEP_WITH").ok().filter(|v| !v.trim().is_empty()) else {
        return Ok(None);
    };
    if let Some(k) = ENV.iter().find(|k| std::env::var_os(k).is_some()) {
        anyhow::bail!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone");
    }
    let with: Value = serde_json::from_str(&raw).context("DAGRON_STEP_WITH is not JSON")?;
    let map = with.as_object().with_context(|| format!("DAGRON_STEP_WITH is a mapping ({})", KEYS.join(", ")))?;
    vars(map).map(Some).map_err(anyhow::Error::msg)
}

pub async fn main() -> Result<()> {
    forget_older_reports().await;
    let place = crate::receipt::forget_older().await;
    let with = from_with()?;
    // As `with:` says it; the environment's where `with:` has nothing to say (the passwords).
    let get = |k: &str| match &with {
        Some(vars) if dagron_extract::parity::ENV.contains(&k) => {
            vars.iter().find(|(name, _)| name == k).map(|(_, v)| v.clone())
        }
        _ => std::env::var(k).ok(),
    };
    let receipt = crate::receipt::asked(&get, place)?;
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
    let named = |var: &str| -> Vec<String> {
        let list = get(var).unwrap_or_default();
        list.split(',').map(str::trim).filter(|column| !column.is_empty()).map(str::to_string).collect()
    };
    let (key, exclude) = (named("PARITY_KEY"), named("PARITY_EXCLUDE"));
    if let Some(both) = key.iter().find(|k| exclude.iter().any(|x| x.eq_ignore_ascii_case(k))) {
        anyhow::bail!("PARITY_KEY and PARITY_EXCLUDE both name `{both}`: rows are not named by a column that is not compared");
    }
    let parts = get("PARITY_PARTITIONS").filter(|s| !s.trim().is_empty()).as_deref().map(Parts::read).transpose()?;
    let (source_conn, source) = side("PARITY_SOURCE_", &get)?;
    let (target_conn, target) = side("PARITY_TARGET_", &get)?;

    // Discovery, then the checksum, each on both sides at once.
    let (source_discovery, target_discovery) = (discovery_sql(&source), discovery_sql(&target));
    // One after the other on a side, which has one connection at a time: an account can be
    // allowed no more.
    let read = async |conn, sql: &str| -> Result<_> {
        let rows = query(conn, sql).await?;
        let version = if receipt.is_some() { version(conn).await } else { None };
        let found = crate::receipt::Found { schema: schema_of(&rows), version };
        Ok((rows, found))
    };
    let ((mut source_rows, source_found), (mut target_rows, target_found)) =
        tokio::try_join!(read(&source_conn, &source_discovery), read(&target_conn, &target_discovery))
            .context("reading each side's columns")?;
    let excluded = excluded(&exclude, &mut source_rows, &mut target_rows)?;
    let source_cols = columns(&source, &source_rows).context("reading the source's columns")?;
    let target_cols = columns(&target, &target_rows).context("reading the target's columns")?;

    let pairs = match align(&source_cols, &target_cols, float_digits) {
        Ok(pairs) => pairs,
        Err(problems) => {
            let mut report = json!({
                "task": env("DAGRON_TASK"),
                "verdict": "different",
                "reason": "columns",
                "problems": problems,
                "source": describe(&source, None),
                "target": describe(&target, None),
            });
            if !excluded.is_empty() {
                report["excluded"] = json!(excluded);
            }
            eprintln!(
                "parity: the two relations do not have the same columns, so they are not shown equal:\n  - {}",
                problems.join("\n  - ")
            );
            if receipt.is_some() {
                no_receipt(&mut report, "no row was compared");
            }
            end(DIFFERENT, &report).await
        }
    };

    let limits = Options { list_rows: MAX_LISTED, ..Options::default() };
    let mut receipt = receipt.map(|asked| {
        let sides = [(&source_conn, &source, source_found), (&target_conn, &target, target_found)];
        asked.of(sides, (&key, &pairs, &excluded, float_digits), limits.clone())
    });

    // With a key, the walk's first question has the same two numbers in its answer, and
    // where the keys lie: asked in place of the fingerprint, it costs no read of its own.
    let by_key = match key.is_empty() {
        true => None,
        false => Some((
            keyed(&source, &pairs, Which::Source, &key).context("reading PARITY_KEY")?,
            keyed(&target, &pairs, Which::Target, &key).context("reading PARITY_KEY")?,
        )),
    };
    let (source_sql, target_sql) = match (&by_key, &receipt) {
        (Some((s, t)), _) => (s.render(&Ask::Extent), t.render(&Ask::Extent)),
        // The same two numbers, by the text that whoever checks the receipt will expect.
        (None, Some(receipt)) => receipt.tallies()?,
        (None, None) => {
            (checksum_sql(&source, &pairs, Which::Source), checksum_sql(&target, &pairs, Which::Target))
        }
    };
    tracing::debug!(source = %source_sql, target = %target_sql, "checksum queries");
    let (source_rows, target_rows) =
        tokio::try_join!(query(&source_conn, &source_sql), query(&target_conn, &target_sql))
            .context("fingerprinting each side")?;
    let s = Fingerprint::from_rows(&source_rows).context("reading the source's fingerprint")?;
    let t = Fingerprint::from_rows(&target_rows).context("reading the target's fingerprint")?;
    // Where the keys lie can be no answer, as where one is NaN. The verdict needs none.
    let first = by_key.as_ref().map(|_| answers(&Ask::Extent, &source_rows, &target_rows));
    let mut unkept = None;
    if let Some(mut asked) = receipt.take() {
        match &first {
            Some(Err(e)) => unkept = Some(anyhow::anyhow!("{e:#}")),
            Some(Ok((s, t))) => asked.recorder.step(&Ask::Extent, (&source_sql, s), (&target_sql, t)),
            None => asked.tally((&source_sql, &target_sql), (&s, &t))?,
        }
        receipt = unkept.is_none().then_some(asked);
    }

    // The key is in every digest, so equal rows also begin and end at the same keys.
    let summed = s == t;
    let equal = summed && !matches!(&first, Some(Ok((s, t))) if s != t);
    let mut report = json!({
        "task": env("DAGRON_TASK"),
        "verdict": if equal { "equal" } else { "different" },
        "reason": match (equal, summed) {
            (true, _) => Value::Null,
            (_, true) => "key".into(),
            _ if s.row_count != t.row_count => "row_count".into(),
            _ => "checksum".into(),
        },
        "source": describe(&source, Some(&s)),
        "target": describe(&target, Some(&t)),
        "columns": pairs.iter().map(column_report).collect::<Vec<_>>(),
        "float_digits": float_digits,
        "spec": SPEC_VERSION,
        "digest": DIGEST,
    });
    // What the verdict rests on, beside the rows.
    let mut resting = String::new();
    if !excluded.is_empty() {
        report["excluded"] = json!(excluded);
        resting = format!(", not comparing {}", excluded.join(", "));
    }
    // A query is read at the types of the table that its columns were looked up in. What
    // those cannot hold whole was rounded before it was compared.
    let mut types_of: Vec<&str> = [&source, &target].iter().filter_map(|side| side.columns_of.as_deref()).collect();
    types_of.dedup();
    if !types_of.is_empty() {
        resting.push_str(&format!(", at the column types of {}", types_of.join(" and ")));
    }
    if !equal {
        let why = if s.row_count != t.row_count {
            format!("the source has {} row(s) and the target {}", s.row_count, t.row_count)
        } else if summed {
            format!(
                "both have {} row(s) with checksum {}, but their keys do not begin and end at the same ones, so the \
                 rows are not the same and only their checksums are",
                s.row_count, s.checksum
            )
        } else {
            format!(
                "both have {} row(s), but their checksums differ (source {}, target {}): at least one \
                 value is not the same",
                s.row_count, s.checksum, t.checksum
            )
        };
        let mut message = format!("{} and {} are not shown equal: {why}{resting}.", source.relation, target.relation);
        if narrow_rows > 0 {
            let narrowed = match by_key.as_ref().zip(first) {
                Some((_, Err(e))) => Err(e),
                Some(((s, t), Ok(first))) => {
                    let (sides, record) = (((&source_conn, s), (&target_conn, t)), receipt.as_mut().map(|r| &mut r.recorder));
                    narrow_by_key(sides, Walk::new(limits), first, record, (&key, &pairs), narrow_rows).await
                }
                None => narrow((&source_conn, &source), (&target_conn, &target), &pairs, narrow_rows).await,
            };
            match narrowed {
                Ok((narrowed, lines)) => {
                    report["narrowed"] = narrowed;
                    message.push_str(&lines);
                }
                // The verdict stands, and is recorded, before the stop is the error.
                Err(e) if e.downcast_ref::<crate::stop::Stopped>().is_some() => {
                    if receipt.is_some() {
                        no_receipt(&mut report, "the check was stopped");
                    }
                    keep(&report).await;
                    return Err(e);
                }
                Err(e) => {
                    let e = format!("{e:#}");
                    message.push_str(&format!("\nparity: the difference could not be narrowed to its rows: {e}"));
                    report["narrowed"] = json!({ "error": e });
                }
            }
        }
        eprintln!("parity: {message}");
    }
    let kept = match (receipt, unkept) {
        (Some(receipt), _) => Some(receipt.keep().await),
        (None, unkept) => unkept.map(Err),
    };
    if let Some(kept) = kept {
        match kept {
            Ok(kept) => {
                let of = |field: &str| kept[field].as_str().unwrap_or_default();
                let by = if kept["signed_by"].is_null() { String::new() } else { format!(", signed by {}", of("signed_by")) };
                eprintln!("parity: {} is kept: sha256 {}{by}", of("name"), of("sha256"));
                report["receipt"] = kept;
            }
            Err(e) => {
                no_receipt(&mut report, &format!("{e:#}"));
                if let (true, Some(signal)) = (equal, crate::stop::stopping()) {
                    keep(&report).await;
                    return Err(crate::stop::stopped(signal, "the two are equal, and its receipt was not kept"));
                }
                if equal {
                    eprintln!(
                        "parity: {} and {} are equal, {} row(s) with checksum {}, and the task fails all the same: it \
                         was to keep a receipt of that.",
                        source.relation, target.relation, s.row_count, s.checksum
                    );
                    end(1, &report).await
                }
            }
        }
    }
    if !equal {
        end(DIFFERENT, &report).await
    }
    if let Some(parts) = &parts {
        match parts.without_rows(&target_conn, &target).await {
            Ok((empty, said)) => {
                report["empty_partitions"] = empty;
                resting.push_str(&said);
            }
            // As for a difference that is narrowed: the verdict stands, and is recorded.
            Err(e) if e.downcast_ref::<crate::stop::Stopped>().is_some() => {
                keep(&report).await;
                return Err(e);
            }
            Err(e) => {
                let e = format!("{e:#}");
                warn(format!("whether each partition has a row could not be read: {e}"));
                report["empty_partitions"] = json!({ "error": e });
            }
        }
    }
    println!("equal: {} row(s), checksum {}{resting}", s.row_count, s.checksum);
    if let ("0", Some(rows)) = (s.row_count.as_str(), source.predicate.as_ref().or(target.predicate.as_ref())) {
        warn(format!("neither side has a row where {rows}, which is no evidence of any other row"));
    }
    end(0, &report).await
}

/// `PARITY_PARTITIONS`: the parts of what is compared, for an equal verdict to name those
/// that have no row on either side.
enum Parts {
    /// Each one's name, and the predicate its rows are found by.
    Each(BTreeMap<String, String>),
    /// Too many to look at one by one: how many there are.
    Many(u64),
}

impl Parts {
    /// The most asked for in one query, and the most named in the verdict's line.
    const ASKED: usize = 100;
    const NAMED: usize = 10;

    fn read(value: &str) -> Result<Self> {
        let read = match serde_json::from_str(value) {
            Ok(Value::Number(n)) => n.as_u64().map(Parts::Many),
            Ok(Value::Object(parts)) => (parts.into_iter())
                .map(|(name, predicate)| Some((name, predicate.as_str()?.to_string())))
                .collect::<Option<_>>()
                .map(Parts::Each),
            _ => None,
        };
        read.context(
            "PARITY_PARTITIONS must be a JSON object, with a predicate for the name of each partition, or the \
             number of partitions there are",
        )
    }

    /// Those with no row in `side`: for the report, and for the verdict's line. The two
    /// sides are equal, so one of them is asked for both.
    async fn without_rows(&self, conn: &Settings, side: &Side) -> Result<(Value, String)> {
        let parts = match self {
            Parts::Each(parts) => Vec::from_iter(parts),
            Parts::Many(n) => {
                let why = format!("not looked at one by one: there are {n}");
                return Ok((json!({ "why": why }), format!(", not looking for a row in each of the {n} partitions")));
            }
        };
        let mut empty = Vec::new();
        for some in parts.chunks(Self::ASKED) {
            let predicates: Vec<&str> = some.iter().map(|(_, predicate)| predicate.as_str()).collect();
            let rows = query(conn, &has_rows_sql(side, &predicates)).await?;
            let row = rows.first().context("the store gave no row")?;
            for (i, (name, _)) in some.iter().enumerate() {
                // Ignoring case: Snowflake gives a bare alias back in capitals.
                let has = row.iter().find(|(k, _)| k.eq_ignore_ascii_case(&format!("p{i}")));
                match has.and_then(|(_, v)| v.as_str()) {
                    Some("1") => {}
                    Some("0") => empty.push(name.as_str()),
                    other => anyhow::bail!("the store gave {other:?} for whether {name} has a row"),
                }
            }
        }
        let said = match empty.len() {
            0 => String::new(),
            n => {
                let named = empty[..n.min(Self::NAMED)].join(", ");
                let more = if n > Self::NAMED { format!(" and {} more", n - Self::NAMED) } else { String::new() };
                format!(", with no row for {named}{more} ({n} of {} partitions)", parts.len())
            }
        };
        Ok((json!(empty), said))
    }
}

/// Take the columns of `PARITY_EXCLUDE` out of what each side says it has, and give their names. One
/// that neither side has is a mistake in the name, and what it was meant for would be compared.
fn excluded(
    names: &[String],
    source: &mut Vec<Map<String, Value>>,
    target: &mut Vec<Map<String, Value>>,
) -> Result<Vec<String>> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    // A relation that a side does not see has no columns to leave out: `columns` says that.
    let seen = !source.is_empty() && !target.is_empty();
    let (of_source, of_target) = (leave_out(source, names), leave_out(target, names));
    let mut excluded = Vec::new();
    for name in names {
        // Postgres can have two of one name, ignoring case. Both are left out, and both are said.
        let has = |of: &[String]| -> Vec<String> {
            of.iter().filter(|column| column.eq_ignore_ascii_case(name)).cloned().collect()
        };
        let mut found = has(&of_source);
        if found.is_empty() {
            found = has(&of_target);
        }
        anyhow::ensure!(!seen || !found.is_empty(), "PARITY_EXCLUDE names `{name}`, which neither side has");
        found.retain(|column| !excluded.contains(column));
        excluded.append(&mut found);
    }
    anyhow::ensure!(!seen || !(source.is_empty() || target.is_empty()), "PARITY_EXCLUDE leaves no column to compare");
    Ok(excluded)
}

/// What a store says its version is, for a receipt. Nothing is compared by it, so a store
/// that does not say is passed over.
async fn version(conn: &Settings) -> Option<String> {
    let rows = query(conn, version_sql(conn.engine)?).await;
    rows.ok()?.first()?.values().next()?.as_str().map(str::to_string)
}

/// Say that the receipt that was asked for is not there, in the log and in the report.
fn no_receipt(report: &mut Value, why: &str) {
    warn(format!("there is no receipt: {why}"));
    report["receipt"] = json!({ "error": why });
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

/// One side's answer to a query.
type Rows = [Map<String, Value>];

/// What the two sides answered a walk's question.
fn answers(ask: &Ask, source: &Rows, target: &Rows) -> Result<(Answer, Answer)> {
    Ok((
        answer(ask, source).context("reading the source's answer")?,
        answer(ask, target).context("reading the target's answer")?,
    ))
}

/// Where two sides shown different differ, down to the keys: what [`narrow`] gives, from
/// ranges of the key, and with no row read back. `first` is what the two answered
/// [`Ask::Extent`], and each question after it goes in `record`, for a receipt.
async fn narrow_by_key(
    ((sc, source), (tc, target)): ((&Settings, &Relation), (&Settings, &Relation)),
    mut walk: Walk,
    first: (Answer, Answer),
    mut record: Option<&mut Recorder>,
    (key, pairs): (&[String], &[Pair]),
    show: usize,
) -> Result<(Value, String)> {
    walk.answer(first.0, first.1)?;
    while let Some(ask) = walk.ask() {
        let (sq, tq) = (source.render(&ask), target.render(&ask));
        tracing::debug!(source = %sq, target = %tq, "narrowing queries");
        let budget = || Budget::new(MAX_LISTED + 1, 64 * 1024 * 1024);
        let (s, t) = tokio::try_join!(query_within(sc, &sq, budget()), query_within(tc, &tq, budget()))
            .context("summing each side's rows by range of the key")?;
        let (s, t) = answers(&ask, &s, &t)?;
        let step = record.is_some().then(|| (s.clone(), t.clone()));
        walk.answer(s, t)?;
        // Once the walk has taken it: a receipt holds nothing that would not check.
        if let (Some(record), Some((s, t))) = (&mut record, step) {
            record.step(&ask, (&sq, &s), (&tq, &t));
        }
    }

    let found = walk.report();
    let columns: Vec<&Pair> =
        key.iter().filter_map(|k| pairs.iter().find(|p| p.source.name.eq_ignore_ascii_case(k))).collect();
    let mut lines = format!(
        "\nparity: narrowed to {} key(s): {} on the source only, {} on the target only, {} changed",
        found.found(),
        found.missing.len(),
        found.extra.len(),
        found.differ.len()
    );
    if !found.repeated.is_empty() {
        lines.push_str(&format!(", {} that name more than one row", found.repeated.len()));
    }
    let mut report = json!({
        "by": "key",
        "key": columns.iter().map(|p| &p.source.name).collect::<Vec<_>>(),
        "queries": found.cost.asks,
        "complete": found.complete(),
    });
    for (field, label, keys) in [
        ("only_in_source", "source only", &found.missing),
        ("only_in_target", "target only", &found.extra),
        ("changed", "changed", &found.differ),
        ("repeated", "repeated", &found.repeated),
    ] {
        let shown: Vec<Value> = keys.iter().take(show).map(|k| key_object(k, &columns)).collect();
        for key in &shown {
            lines.push_str(&format!("\n  {label}: {key}"));
        }
        if keys.len() > shown.len() {
            lines.push_str(&format!("\n  {label}: and {} more", keys.len() - shown.len()));
        }
        report[field] = json!({ "keys": keys.len(), "shown": shown });
    }
    if found.left.segments > 0 {
        let l = found.left;
        lines.push_str(&format!(
            "\nparity: the sides differ in {} more range(s) of the key, not listed: {} row(s) on the source and {} on the target",
            l.segments, l.source_rows, l.target_rows
        ));
        report["not_listed"] =
            json!({ "ranges": l.segments, "source_rows": l.source_rows, "target_rows": l.target_rows });
    }
    if found.moved || found.vanished > 0 {
        let why = "a range was not on one read what it was on the read before, so a side changed between them and these may not be all the keys; run it again once both sides are still";
        lines.push_str(&format!("\nparity: {why}"));
        report["why"] = why.into();
    }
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

/// The report's file name.
const REPORT: &str = "parity.json";

/// What the engine told the task, as it told it.
pub(crate) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

pub(crate) fn warn(what: String) {
    eprintln!("parity: warning: {what}");
}

/// The run's artifact API, the attempt's credential for it, and the task's name there.
pub(crate) fn api() -> Option<[String; 3]> {
    Some([env("DAGRON_ARTIFACTS_API")?, env("DAGRON_ARTIFACTS_TOKEN")?, env("DAGRON_TASK")?])
}

/// A task's own folder in the run's, named as the artifact store names it.
pub(crate) fn folder_of(task: &str) -> String {
    let kept = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    match task {
        "." | ".." => "_".to_string(),
        task => task.replace(|c| !kept(c), "_"),
    }
}

/// The run's artifact folder, and the report's paths in it: the folder's, which every
/// parity task of a run shares, and the task's own. With the API, that second file is the
/// store's: it lists it, and may have sealed it.
fn in_folder() -> Option<(PathBuf, Vec<PathBuf>)> {
    let dir = PathBuf::from(env("DAGRON_ARTIFACTS")?);
    let mut paths = vec![dir.join(REPORT)];
    if let (None, Some(task)) = (api(), env("DAGRON_TASK")) {
        paths.push(dir.join(folder_of(&task)).join(REPORT));
    }
    Some((dir, paths))
}

/// Whether the report at `path` says that it is another task's.
fn another_tasks(path: &Path) -> bool {
    let report = std::fs::read(path).ok().and_then(|r| serde_json::from_slice::<Value>(&r).ok());
    report.is_some_and(|r| r["task"].is_string() && r["task"].as_str() != env("DAGRON_TASK").as_deref())
}

/// Take away what an earlier attempt said, or it would be read as this one's if this one
/// ends with no verdict, however it ends. The API has no delete, so there the report says
/// that there is none.
async fn forget_older_reports() {
    for path in in_folder().into_iter().flat_map(|(_, paths)| paths).filter(|p| !another_tasks(p)) {
        match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                warn(format!("{} may be an earlier attempt's, and cannot be removed: {e}", path.display()));
            }
            _ => {}
        }
    }
    let Some(api) = api() else { return };
    let none = json!({
        "task": env("DAGRON_TASK"),
        "verdict": null,
        "reason": "the comparison is running, or it ended with no verdict: the task's log says why",
    });
    if let Err(e) = put(&api, REPORT, written(&none)).await {
        warn(format!("an earlier attempt's {REPORT} may still be at the artifact API: {e:#}"));
    }
}

/// Keep the report wherever the engine gave the task a place for it. The verdict stands
/// without it, so what goes wrong here is said and is never the task's failure.
async fn keep(report: &Value) {
    let api = api();
    match in_folder() {
        Some((dir, paths)) if dir.is_dir() => {
            let body = written(report);
            for path in paths {
                let folder = path.parent().expect("a file in a folder");
                if let Err(e) = std::fs::create_dir_all(folder).and_then(|()| std::fs::write(&path, &body)) {
                    warn(format!("{} is not written: {e}", path.display()));
                }
            }
        }
        // The engine makes the folder before it starts a task, so one that is not here is
        // on the engine's side of a container. One made here would go with the container.
        Some((dir, _)) if api.is_none() => warn(format!(
            "{REPORT} is not kept: DAGRON_ARTIFACTS is {}, and there is no such folder here. A task in a \
             container keeps it with `artifact_api: true`, on an engine that has a DAGRON_ARTIFACT_API_URL",
            dir.display()
        )),
        _ => {}
    }
    if let Some(api) = api {
        if let Err(e) = put(&api, REPORT, written(report)).await {
            warn(format!("{REPORT} did not reach the artifact API: {e:#}"));
        }
    }
}

fn written(report: &Value) -> Vec<u8> {
    serde_json::to_vec_pretty(report).expect("a JSON value serializes")
}

/// Send one of the task's files to the run's artifact API. Bounded by its size and, once the
/// task is stopped, by 2 s: the statement's cancel has taken some of its grace, and the report
/// that comes last is to have some too.
pub(crate) async fn put(api: &[String; 3], name: &str, body: Vec<u8>) -> Result<()> {
    let stopped = async {
        crate::stop::requested().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    tokio::select! {
        sent = send(api, name, body) => sent,
        () = stopped => anyhow::bail!("{name} was not sent in the time that a task which is stopped has"),
    }
}

async fn send([api, token, task]: &[String; 3], name: &str, body: Vec<u8>) -> Result<()> {
    let mut url = reqwest::Url::parse(api).with_context(|| format!("DAGRON_ARTIFACTS_API ({api})"))?;
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("DAGRON_ARTIFACTS_API ({api}) is not a URL with a path"))?
        .pop_if_empty()
        .extend([task.as_str(), name]);
    let bound = 5 + (body.len() >> 20) as u64;
    // The credential goes where the engine said, and to nowhere that place sends it on to.
    let mut client = reqwest::Client::builder()
        .timeout(Duration::from_secs(bound))
        .redirect(reqwest::redirect::Policy::none());
    // Nor, for this machine, to a proxy of the environment's, which would read it.
    let host = url.host_str().unwrap_or_default().trim_matches(['[', ']']);
    let here = host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if url.scheme() == "http" && here {
        client = client.no_proxy();
    }
    let client = client.build()?;
    let sent = client.put(url.clone()).bearer_auth(token).header("content-type", "application/json");
    let sent = sent.body(body).send().await;
    let mut answer = sent.with_context(|| format!("PUT {url}"))?;
    let status = answer.status();
    if status.is_success() {
        return Ok(());
    }
    // The API says why in the body.
    let mut why = Vec::new();
    while let Ok(Some(more)) = answer.chunk().await {
        why.extend_from_slice(&more);
        if why.len() >= 500 {
            why.truncate(500);
            break;
        }
    }
    anyhow::bail!("PUT {url}: {status} {}", String::from_utf8_lossy(&why).trim())
}

/// Keep the report of a verdict that has been said, and end the task with its status. Not
/// by returning: the runtime would wait for a name lookup that [`put`] had given up on.
async fn end(status: i32, report: &Value) -> ! {
    keep(report).await;
    std::process::exit(status)
}
