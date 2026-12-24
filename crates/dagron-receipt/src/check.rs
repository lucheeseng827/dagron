//! Checking a receipt with nothing but itself.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use row_digest_spec::sql as spec_sql;
use row_digest_spec::{
    classify, compare_as, folded, native, CompareAs, Dialect, Family, DIGEST, MAX_PLACES,
    SPEC_VERSION,
};
use row_walk::sql::{self, Position, Relation};
use row_walk::{Answer, Ask, Error, Options, Segments, Side, Span, Tally, Walk};
use sha2::{Digest, Sha256};

use crate::document::{compared, rows, shown, Asked, Column, Found, Receipt, Step, Table, Verdict};
use crate::FORMAT;

/// Why a receipt is not good.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refused {
    /// Not a receipt: not JSON, or a field that is missing, unknown or in another form.
    Document(String),
    /// Made under another version of something, which this one cannot check. It may be good.
    Version {
        what: &'static str,
        has: String,
        takes: String,
    },
    /// What it says was compared cannot have been.
    Comparison(String),
    /// A step, counted from 1, that is not the one that the steps before it lead to.
    Step { step: usize, why: String },
    /// A verdict, or keys, that the answers do not give.
    Conclusion(String),
    /// A signature that is not one, or not of this receipt.
    Signature(String),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Some of the words are the file's.
        f.write_str(&shown(&match self {
            Refused::Document(why) => format!("not a receipt: {why}"),
            Refused::Version { what, has, takes } => format!(
                "its {what} is {has}, and this checks {takes}: use the version it was made with"
            ),
            Refused::Comparison(why) => format!("this could not have been compared: {why}"),
            Refused::Step { step, why } => format!("step {step}: {why}"),
            Refused::Conclusion(why) | Refused::Signature(why) => why.clone(),
        }))
    }
}

impl std::error::Error for Refused {}

/// The SHA-256 of a receipt's bytes, as hex: what names it.
pub fn sha256(bytes: &[u8]) -> String {
    let hex = |b: u8| format!("{b:02x}");
    Sha256::digest(bytes).into_iter().map(hex).collect()
}

/// Read a receipt and hold it to what its own columns, key and answers give.
///
/// A good one is internally true: these are the queries that the spec writes for these
/// columns, they were asked in the order the walk asks them, and these answers give this
/// verdict and these keys. That a store gave these answers is what it cannot say.
pub fn check(bytes: &[u8]) -> Result<Receipt, Refused> {
    // The versions first, by themselves: another version may have other fields.
    #[derive(serde::Deserialize)]
    struct Versions {
        receipt: String,
        spec: String,
        digest: String,
    }
    let document = |e: serde_json::Error| Refused::Document(e.to_string());
    let versions: Versions = serde_json::from_slice(bytes).map_err(document)?;
    // No digest changes within a first number of the spec, so any version with ours is taken.
    let major = |v: &str| version(v).map(|(major, _)| major);
    for (what, has, takes, same) in [
        ("format", versions.receipt, FORMAT, None),
        ("spec", versions.spec, SPEC_VERSION, Some(major)),
        ("digest", versions.digest, DIGEST, None),
    ] {
        let good = has == takes || same.is_some_and(|by| by(&has) == by(takes));
        if !good {
            let takes = takes.into();
            return Err(Refused::Version { what, has, takes });
        }
    }
    let receipt: Receipt = serde_json::from_slice(bytes).map_err(document)?;
    // One form for each thing to say. The parser takes an array for an object, and a null for a
    // field that is not there: another reader of the same file would then not find a `where`.
    let given: serde_json::Value = serde_json::from_slice(bytes).map_err(document)?;
    if serde_json::to_value(&receipt).ok() != Some(given) {
        let why = "an array stands for an object, or null for a field that is not there";
        return Err(Refused::Document(why.into()));
    }
    let (verdict, found) = replay(&receipt)?;
    if receipt.verdict != verdict {
        return Err(Refused::Conclusion(format!(
            "it says {}, and its answers say {verdict}",
            receipt.verdict
        )));
    }
    if receipt.found != found {
        return Err(Refused::Conclusion(
            "what it says was found is not what its answers give".into(),
        ));
    }
    Ok(receipt)
}

/// A version of the spec, as its two numbers.
fn version(text: &str) -> Option<(u32, u32)> {
    let plain = |n: &str| n.parse::<u32>().ok().filter(|v| v.to_string() == n);
    let (major, minor) = text.split_once('.')?;
    Some((plain(major)?, plain(minor)?))
}

/// The family of a column, which its type has to bear out.
///
/// A type that says its scale is held to that too. One whose name has none (`numeric` on
/// Postgres, a BigQuery `NUMERIC` as its API gives it) leaves the scale to the host, which has
/// read it beside the type.
fn family(receipt: &Receipt, table: &Table, column: &Column) -> Result<Family, Refused> {
    let refused = |why: String| Err(Refused::Comparison(why));
    let (name, of) = (&column.name, &column.data_type);
    let Some(family) = column.family() else {
        return refused(format!("`{name}` is of no family the spec has"));
    };
    let dialect = table.dialect().map_err(Refused::Comparison)?;
    let beside = column.scale.filter(|_| !of.contains('('));
    match classify(dialect, of, beside) {
        Some(says) if says == family => Ok(family),
        Some(says) => refused(format!(
            "`{name}` is a {of}, which is {says}, and it is taken for {family}"
        )),
        // A later 1.x may know more types.
        None if version(&receipt.spec) > version(SPEC_VERSION) => Err(Refused::Version {
            what: "spec",
            has: receipt.spec.clone(),
            takes: SPEC_VERSION.into(),
        }),
        None => refused(format!(
            "`{name}` is a {of}, which the spec does not compare"
        )),
    }
}

/// How each pair of columns is compared, or why it cannot be.
fn pairs(receipt: &Receipt) -> Result<Vec<(Family, Family, CompareAs)>, Refused> {
    let refused = |why| Err(Refused::Comparison(why));
    if receipt.columns.is_empty() {
        return refused("no column was compared".into());
    }
    if receipt.float_digits > MAX_PLACES {
        return refused(format!("float_digits is more than {MAX_PLACES}"));
    }
    // One that both sides have by that very name. A side can have `Note` beside the `note` that
    // was compared.
    let names = receipt
        .columns
        .iter()
        .map(|c| (&c.source.name, &c.target.name));
    let names: BTreeSet<&String> = names.filter(|(s, t)| s == t).map(|(s, _)| s).collect();
    if let Some(both) = receipt.left_out.iter().find(|c| names.contains(c)) {
        return refused(format!("`{both}` is compared, and is left out"));
    }
    let mut out = Vec::new();
    for pair in &receipt.columns {
        let (s, t) = (&pair.source, &pair.target);
        if folded(&s.name) != folded(&t.name) {
            return refused(format!("`{}` is paired with `{}`", s.name, t.name));
        }
        let a = family(receipt, &receipt.source, s)?;
        let b = family(receipt, &receipt.target, t)?;
        let Some(how) = compare_as(a, b, receipt.float_digits) else {
            return refused(format!(
                "`{}` is {a} on one side and {b} on the other",
                s.name
            ));
        };
        if pair.compared != compared(how) {
            return refused(format!(
                "`{}` is compared as {:?}, and the spec has {:?}",
                s.name,
                pair.compared,
                compared(how)
            ));
        }
        out.push((a, b, how));
    }
    Ok(out)
}

/// Do `with` for the source and for the target: its table and its columns.
fn both<T>(
    receipt: &Receipt,
    with: impl Fn(&Receipt, Side, &[sql::Column<'_>]) -> Result<T, String>,
) -> Result<(T, T), Refused> {
    let pairs = pairs(receipt)?;
    let side = |side: Side| {
        let columns: Vec<sql::Column<'_>> = std::iter::zip(&receipt.columns, &pairs)
            .map(|(c, (a, b, compare))| {
                let (column, family) = match side {
                    Side::Source => (&c.source, *a),
                    Side::Target => (&c.target, *b),
                };
                sql::Column {
                    name: &column.name,
                    family,
                    compare: *compare,
                }
            })
            .collect();
        with(receipt, side, &columns).map_err(|e| Refused::Comparison(format!("the {side}: {e}")))
    };
    Ok((side(Side::Source)?, side(Side::Target)?))
}

/// Hold the first step's SQL to a length that every column's cell fits in, as it has to have each.
/// A cell can have the column's name in it dozens of times, so a file that is too short for them is
/// not worth writing them out for.
fn long_enough(receipt: &Receipt, first: &Step) -> Result<(), Refused> {
    let fits = |r: &Receipt, side: Side, columns: &[sql::Column<'_>]| {
        let dialect = r.table(side).dialect()?;
        let mut room = first.of(side).sql.len();
        for c in columns {
            let long = |name| {
                let text = spec_sql::canonical(dialect, name, c.compare, c.family);
                spec_sql::cell(dialect, &text).len()
            };
            // Worked out from how much longer it is for each letter of the name.
            let (one, two) = (long("a"), long("aa"));
            let more = (two - one).saturating_mul(c.name.len().saturating_sub(1));
            match room.checked_sub(one.saturating_add(more)) {
                Some(left) => room = left,
                None => return Ok(false),
            }
        }
        Ok(true)
    };
    let (source, target) = both(receipt, fits)?;
    match (source, target) {
        (true, true) => Ok(()),
        (source, _) => {
            let side = if source { Side::Target } else { Side::Source };
            let why = format!("the {side}'s SQL is too short to have these columns");
            Err(Refused::Step { step: 1, why })
        }
    }
}

/// The two sides of a walk.
pub(crate) fn relations(receipt: &Receipt) -> Result<(Relation, Relation), Refused> {
    let key: Vec<&str> = receipt.key.iter().map(String::as_str).collect();
    both(receipt, |r, side, columns| {
        let t = r.table(side);
        let only = t.predicate.as_deref();
        Relation::over(t.dialect()?, &t.from, &t.alias, only, columns, &key)
    })
}

/// The two queries of a comparison with no key.
pub(crate) fn tallies(receipt: &Receipt) -> Result<(String, String), Refused> {
    both(receipt, |r, side, columns| {
        let t = r.table(side);
        sql::tally(
            t.dialect()?,
            &t.from,
            &t.alias,
            t.predicate.as_deref(),
            columns,
        )
    })
}

/// Go through the steps as a walk would, and give what they lead to.
pub(crate) fn replay(receipt: &Receipt) -> Result<(Verdict, Option<Found>), Refused> {
    let verdict = |equal: bool| match equal {
        true => Verdict::Equal,
        false => Verdict::Different,
    };
    let Some(first) = receipt.steps.first() else {
        return Err(Refused::Conclusion("nothing was asked".into()));
    };
    long_enough(receipt, first)?;
    if receipt.key.is_empty() {
        let (source, target) = tallies(receipt)?;
        asked(1, first, &Asked::Tally, (&source, &target))?;
        if receipt.steps.len() > 1 {
            let why = "with no key there is one question".into();
            return Err(Refused::Step { step: 2, why });
        }
        let (s, t) = (tally(first, Side::Source)?, tally(first, Side::Target)?);
        return Ok((verdict(s == t), None));
    }

    let (source, target) = relations(receipt)?;
    let written: BTreeMap<String, [Written; 2]> = std::iter::zip(&receipt.columns, pairs(receipt)?)
        .map(|(c, (a, b, how))| {
            let source = Written::by(&receipt.source, &c.source, a, how);
            let target = Written::by(&receipt.target, &c.target, b, how);
            (folded(&c.source.name), [source, target])
        })
        .collect();
    let key = [0, 1].map(|side| -> Vec<Written> {
        let of = receipt.key.iter().map(|k| written[&folded(k)][side]);
        of.collect()
    });
    let limits = &receipt.limits;
    let mut walk = Walk::new(Options {
        fanout: limits.fanout,
        list_rows: limits.list_rows,
        follow: limits.follow,
    });
    let mut equal = Verdict::Different;
    // Rows that have no key, or keys too far apart: the first answers stand, and lead nowhere.
    let mut no_way_on = false;
    // The segments that were counted last, on the source and on the target.
    let mut counted: Option<(Segments, [BTreeMap<i128, Tally>; 2])> = None;
    // Where the first answer said that the keys of each side begin and end.
    let mut ends: Option<[Option<Span>; 2]> = None;
    let mut moved = false;
    for (at, step) in receipt.steps.iter().enumerate() {
        let refused = |why: String| Refused::Step { step: at + 1, why };
        let Some(ask) = walk.ask() else {
            return Err(refused("the walk was done before it".into()));
        };
        let spans: &[Span] = match &ask {
            Ask::Segments(s) => &s.spans,
            Ask::Rows(spans) => spans,
            _ => &[],
        };
        // The text has the position once for each range. A file that is too short to hold that
        // is not worth writing it out for: it could be far longer than the file.
        for (side, relation) in [(Side::Source, &source), (Side::Target, &target)] {
            let (Position::Integer(position) | Position::Digest(position)) = &relation.position;
            if spans.len().saturating_mul(position.len()) > step.of(side).sql.len() {
                let why = format!("the {side}'s SQL is too short to ask this question");
                return Err(refused(why));
            }
        }
        let sql = (source.render(&ask), target.render(&ask));
        asked(at + 1, step, &(&ask).into(), (&sql.0, &sql.1))?;
        let read = |side: Side| {
            let given = &step.of(side).rows;
            let answer = Answer::read(&ask, given.iter().cloned())
                .map_err(|e| refused(format!("the {side}'s answer: {e}")))?;
            // One text for each answer, so that nothing beside it is passed over.
            match rows(&answer) == *given {
                true => Ok(answer),
                false => Err(refused(format!(
                    "the {side}'s answer has more in it than an answer, or a number not in its \
                     plain form"
                ))),
            }
        };
        let (s, t) = (read(Side::Source)?, read(Side::Target)?);
        for (side, relation, answer) in [(0, &source, &s), (1, &target, &t)] {
            let named = [Side::Source, Side::Target][side];
            if let Some(why) = impossible(relation, answer) {
                return Err(refused(format!("the {named}'s answer has {why}")));
            }
            if let Answer::Rows(rows) = answer {
                let mut listed = Vec::with_capacity(rows.len());
                for row in rows {
                    let place = position(relation, &key[side], &row.key);
                    let Some(place) = place.filter(|p| holds(spans, *p)) else {
                        return Err(refused(format!(
                            "the {named} lists {}, which is no key in the ranges asked for",
                            row.key
                        )));
                    };
                    listed.push((place, row.digest));
                }
                if let Some((asked, tallies)) = &counted {
                    moved |= !adds_up(asked, &tallies[side], spans, &listed);
                }
                let places = || listed.iter().map(|(place, _)| *place);
                let answered = (places().min(), places().max());
                moved |= !reaches(&ends, side, spans, answered, |p| p);
            }
            if let (Ask::Segments(asked), Answer::Segments(counts)) = (&ask, answer) {
                let of = |p: i128| p - (p - asked.origin) % asked.width;
                let (first, last) = (counts.keys().next(), counts.keys().next_back());
                moved |= !reaches(&ends, side, spans, (first.copied(), last.copied()), of);
            }
        }
        match (&ask, &s, &t) {
            (_, Answer::Extent(s), Answer::Extent(t)) => {
                equal = verdict(s == t);
                ends = Some([s.span, t.span]);
            }
            (Ask::Segments(asked), Answer::Segments(s), Answer::Segments(t)) => {
                counted = Some((asked.clone(), [s.clone(), t.clone()]));
            }
            _ => {}
        }
        match walk.answer(s, t) {
            Ok(()) => {}
            Err(Error::NullKeys { .. } | Error::TooFarApart) => no_way_on = true,
            Err(e) => return Err(refused(e.to_string())),
        }
    }
    if no_way_on {
        return Ok((equal, None));
    }
    let finished = walk.ask().is_none();
    let mut found = Found::of(walk.report(), finished);
    found.moved |= moved;
    Ok((equal, Some(found)))
}

/// Whether one of these spans, which are in order and apart, holds the position.
fn holds(spans: &[Span], position: i128) -> bool {
    let at = spans.partition_point(|s| s.last < position);
    spans.get(at).is_some_and(|s| s.first <= position)
}

/// Whether what a side answered for these spans begins and ends where its keys were said to, if that
/// is in them. A range that lies beyond is not asked about again, unless an answer had rows in it and
/// was held to this then. `of` gives where in this answer a position is counted.
fn reaches(
    ends: &Option<[Option<Span>; 2]>,
    side: usize,
    spans: &[Span],
    (first, last): (Option<i128>, Option<i128>),
    of: impl Fn(i128) -> i128,
) -> bool {
    let Some(ends) = ends else { return true };
    let Some(end) = &ends[side] else {
        return first.is_none();
    };
    let (from, to) = (of(end.first), of(end.last));
    (first == Some(from) || !holds(spans, end.first))
        && (last == Some(to) || !holds(spans, end.last))
}

/// The most that a digest can be: it has 60 bits.
const MOST: u64 = (1 << 60) - 1;

/// What is in an answer that no table gives.
fn impossible(relation: &Relation, answer: &Answer) -> Option<&'static str> {
    let summed = |t: &Tally| t.sum <= u128::from(t.rows) * u128::from(MOST);
    let no_sum = "a checksum that so many rows cannot have";
    match answer {
        Answer::Extent(e) => {
            let digests = matches!(relation.position, Position::Digest(_));
            // More keys than rows is what the walk refuses.
            let out_of_order = e.span.is_some_and(|s| match e.placed {
                1 => s.first != s.last,
                _ => s.first > s.last,
            });
            if !summed(&e.tally) {
                Some(no_sum)
            } else if e.span.is_some() != (e.placed > 0) {
                Some("keys with no first and last one, or those of no keys")
            } else if out_of_order {
                Some("a last key that is not where one can be")
            } else if digests && e.placed < e.tally.rows {
                Some("rows whose key has no digest")
            } else if digests && e.span.is_some_and(|s| s.first < 0 || s.last > MOST.into()) {
                Some("a digest of more than 60 bits")
            } else {
                None
            }
        }
        Answer::Segments(segments) => {
            let held = |t: &Tally| t.rows > 0 && summed(t);
            (!segments.values().all(held)).then_some(no_sum)
        }
        Answer::Rows(rows) => {
            let held = |r: &row_walk::Row| r.digest <= MOST;
            (!rows.iter().all(held)).then_some("a digest of more than 60 bits")
        }
    }
}

/// Where a row lies by its key, when that is what the query writes for one: the canonical text
/// of a value for each of the key's columns.
fn position(relation: &Relation, columns: &[Written], key: &str) -> Option<i128> {
    let values = row_walk::values(key)?;
    let cell = |v: &Option<String>| match v {
        Some(text) => native::row_text(&[native::Value::Text(text)]),
        None => native::row_text(&[native::Value::Null]),
    };
    let written = |(column, v): (&Written, &Option<String>)| match v {
        Some(text) => column.has(text),
        None => true,
    };
    if values.len() != columns.len()
        || !std::iter::zip(columns, &values).all(written)
        || values.iter().map(cell).collect::<String>() != key
    {
        return None;
    }
    match relation.position {
        Position::Integer(_) => {
            let number = values.first()?.as_deref()?;
            let plain = |p: &i128| p.to_string() == number;
            number.parse::<i128>().ok().filter(plain)
        }
        Position::Digest(_) => Some(native::digest(key).into()),
    }
}

/// What the spec writes for the values of one side's column.
#[derive(Clone, Copy)]
struct Written {
    how: CompareAs,
    digits: usize,
    nan: bool,
    infinite: bool,
}

impl Written {
    fn by(table: &Table, column: &Column, family: Family, how: CompareAs) -> Written {
        let infinite = family == Family::Float;
        let name = column.data_type.trim_start().to_ascii_lowercase();
        let numeric = name.starts_with("numeric") || name.starts_with("decimal");
        // The one exact type that has a NaN.
        let postgres = table.engine == Dialect::Postgres.name() && numeric;
        // BigQuery's SQL refuses no number for its digits, and its widest type has 39.
        let bigquery = table.engine == Dialect::BigQuery.name();
        Written {
            how,
            digits: if bigquery { 39 } else { 38 },
            nan: infinite || postgres,
            infinite,
        }
    }

    /// Whether this is the text of one of them.
    fn has(&self, text: &str) -> bool {
        let digits = text.strip_prefix('-').unwrap_or(text);
        let whole = match digits.strip_prefix('0') {
            Some(_) => text == "0",
            None => !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        };
        match self.how {
            CompareAs::Text => true,
            CompareAs::Boolean => matches!(text, "0" | "1"),
            CompareAs::Scaled { .. } => match text {
                "NaN" => self.nan,
                "Infinity" | "-Infinity" => self.infinite,
                _ => whole && digits.len() <= self.digits,
            },
            // No store has a day past 32 bits.
            CompareAs::Date => whole && text.parse::<i32>().is_ok(),
            CompareAs::Timestamp => whole && text.parse::<i64>().is_ok(),
            _ => whole,
        }
    }
}

/// Whether the rows listed are, segment by segment, those that were counted one question before.
/// The walk itself holds them to the total alone, since it does not know where a key lies.
fn adds_up(
    asked: &Segments,
    counted: &BTreeMap<i128, Tally>,
    spans: &[Span],
    listed: &[(i128, u64)],
) -> bool {
    let mut now: BTreeMap<i128, Tally> = BTreeMap::new();
    for (place, digest) in listed {
        let first = place - (place - asked.origin) % asked.width;
        let tally = now.entry(first).or_default();
        tally.rows += 1;
        tally.sum += u128::from(*digest);
    }
    let then = counted.iter().filter(|(first, _)| holds(spans, **first));
    then.eq(&now)
}

/// Hold a step to the question and the queries it should have.
fn asked(at: usize, step: &Step, ask: &Asked, sql: (&str, &str)) -> Result<(), Refused> {
    let refused = |why: String| Err(Refused::Step { step: at, why });
    if step.ask != *ask {
        return refused("this is not the question that comes next".into());
    }
    for (side, sql) in [(Side::Source, sql.0), (Side::Target, sql.1)] {
        if step.of(side).sql != sql {
            return refused(format!(
                "the {side}'s SQL is not what these columns and this question give"
            ));
        }
    }
    Ok(())
}

/// One side's answer when there is no key.
fn tally(step: &Step, side: Side) -> Result<Tally, Refused> {
    let given = &step.of(side).rows;
    let read = || {
        let [row] = given.as_slice() else { return None };
        let [Some(rows), Some(sum)] = row.as_slice() else {
            return None;
        };
        let tally = Tally {
            rows: rows.parse().ok()?,
            sum: sum.parse().ok()?,
        };
        let plain = tally.rows.to_string() == *rows && tally.sum.to_string() == *sum;
        let summed = tally.sum <= u128::from(tally.rows) * u128::from(MOST);
        (plain && summed).then_some(tally)
    };
    read().ok_or_else(|| Refused::Step {
        step: 1,
        why: format!("the {side}'s answer is not one row count and a checksum of so many rows"),
    })
}
