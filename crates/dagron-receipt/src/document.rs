//! The receipt as it is written: JSON, with every count, sum, digest and position as a string
//! of decimal digits. A sum is wider than 64 bits, and many readers hold a JSON number as a
//! double, which has 53.

use std::fmt;

use row_digest_spec::{CompareAs, Dialect, Family};
use row_walk::{Answer, Ask, Report, Side, Span};
use serde::{Deserialize, Serialize};

/// One comparison, as it was made. A field this version does not know is refused: it would
/// say something that nothing here has checked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Receipt {
    /// [`crate::FORMAT`].
    pub receipt: String,
    /// The version of the row-digest spec, and how it makes a digest.
    pub spec: String,
    pub digest: String,
    /// The program that compared, and its version.
    pub tool: String,
    #[serde(default, skip_serializing_if = "Job::is_empty")]
    pub job: Job,
    /// By the host's clock, in RFC 3339.
    pub started: String,
    pub finished: String,
    pub source: Table,
    pub target: Table,
    /// Every column compared, of both sides. The key's are among them.
    pub columns: Vec<Columns>,
    /// Columns that a side has and that were not compared, by name. The host says so.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<String>,
    /// The decimal places a float is compared at.
    pub float_digits: u32,
    /// The columns that name a row. With none, the receipt has the two tallies and no walk.
    pub key: Vec<String>,
    pub limits: Limits,
    /// Every question, in the order asked, with the SQL and the answer of each side.
    pub steps: Vec<Step>,
    pub verdict: Verdict,
    /// What the walk found. Absent when there was none to make: no key, rows whose key is
    /// NULL, or keys too far apart to count between.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub found: Option<Found>,
}

/// What the host calls the work this was part of. Nothing checks it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Job {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<String>,
}

impl Job {
    fn is_empty(&self) -> bool {
        *self == Job::default()
    }
}

/// One side.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Table {
    /// The dialect its SQL is in: `postgres`, `redshift`, `snowflake`, `bigquery`,
    /// `databricks` or `duckdb`.
    pub engine: String,
    /// What the store says its version is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Which database, in the host's words. Never a password.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<String>,
    /// What its SQL reads `FROM`, with the alias: `sales.orders AS t`. A query in parentheses
    /// will do too, and then a signature leaves it out.
    pub from: String,
    /// Letters, digits and underscores.
    pub alias: String,
    /// The table that the columns' names and types were read from, when that is not what is read.
    /// Whether the two agree is the host's word, and a signature leaves out `from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns_of: Option<String>,
    /// The rows compared, as a predicate in its SQL. Absent when all of them were.
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>,
}

impl Table {
    pub fn new(engine: &str, from: &str, alias: &str) -> Table {
        Table {
            engine: engine.into(),
            version: None,
            store: None,
            from: from.into(),
            alias: alias.into(),
            columns_of: None,
            predicate: None,
        }
    }
}

/// A column as one side has it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Column {
    /// As the store keeps it.
    pub name: String,
    /// The type, in the store's own words. The family is held to it.
    #[serde(rename = "type")]
    pub data_type: String,
    /// The spec's family of that type: `exact`, `float`, `boolean`, `date`, `timestamp` or
    /// `text`.
    pub family: String,
    /// Of an `exact` one. Absent when the store declares none. Where the type does not say it,
    /// as Postgres's `numeric` does not, it is the host's word.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<u32>,
    /// Of a `timestamp`: whether it is an instant, and not what a clock on a wall reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zoned: Option<bool>,
}

impl Column {
    pub fn new(name: &str, data_type: &str, family: Family) -> Column {
        let (family, scale, zoned) = match family {
            Family::Exact { scale } => ("exact", scale, None),
            Family::Float => ("float", None, None),
            Family::Boolean => ("boolean", None, None),
            Family::Date => ("date", None, None),
            Family::Timestamp { zoned } => ("timestamp", None, Some(zoned)),
            Family::Text => ("text", None, None),
            // A family this format has no word for: such a receipt is refused as it is finished.
            _ => ("", None, None),
        };
        Column {
            name: name.into(),
            data_type: data_type.into(),
            family: family.into(),
            scale,
            zoned,
        }
    }

    /// The family these fields say, if they say one.
    pub(crate) fn family(&self) -> Option<Family> {
        Some(match (self.family.as_str(), self.scale, self.zoned) {
            ("exact", scale, None) => Family::Exact { scale },
            ("float", None, None) => Family::Float,
            ("boolean", None, None) => Family::Boolean,
            ("date", None, None) => Family::Date,
            ("timestamp", None, Some(zoned)) => Family::Timestamp { zoned },
            ("text", None, None) => Family::Text,
            _ => return None,
        })
    }
}

/// A column of the comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Columns {
    pub source: Column,
    pub target: Column,
    /// How the spec compares the two: `exact at 2 places`. A reader of "equal" has to know that
    /// a column was rounded.
    pub compared: String,
}

/// [`CompareAs`] in a receipt's words.
pub(crate) fn compared(how: CompareAs) -> String {
    match how {
        CompareAs::Scaled { places, round } => {
            let exactly = if round { "rounded to" } else { "exact at" };
            format!("{exactly} {places} places")
        }
        CompareAs::Boolean => "boolean".into(),
        CompareAs::Date => "days".into(),
        CompareAs::Timestamp => "microseconds".into(),
        CompareAs::Text => "text".into(),
        // As with a family there is no word for, which a column compared so would be of.
        _ => String::new(),
    }
}

/// How far the walk was let go: [`row_walk::Options`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Limits {
    pub fanout: u32,
    pub list_rows: u64,
    pub follow: usize,
}

/// One question, put to both sides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Step {
    pub ask: Asked,
    pub source: Answered,
    pub target: Answered,
}

/// What was asked. A range is its first and its last position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Asked {
    /// The rows and their checksum. Of a table with no key, and then the only question.
    Tally,
    /// The same, and between which positions the rows lie. A walk's first question.
    Extent,
    /// The tally of each segment that has rows.
    Segments(Segments),
    /// The key and the digest of every row in these ranges.
    Rows(Vec<[String; 2]>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Segments {
    pub origin: String,
    pub width: String,
    pub spans: Vec<[String; 2]>,
}

impl From<&Ask> for Asked {
    fn from(ask: &Ask) -> Asked {
        let ranges = |spans: &[Span]| {
            let ends = |s: &Span| [s.first.to_string(), s.last.to_string()];
            spans.iter().map(ends).collect()
        };
        match ask {
            Ask::Extent => Asked::Extent,
            Ask::Segments(s) => Asked::Segments(Segments {
                origin: s.origin.to_string(),
                width: s.width.to_string(),
                spans: ranges(&s.spans),
            }),
            Ask::Rows(spans) => Asked::Rows(ranges(spans)),
        }
    }
}

/// The query one side ran, and the rows it gave back: the query's columns, in its order.
/// `null` is NULL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Answered {
    pub sql: String,
    pub rows: Vec<Vec<Option<String>>>,
}

/// An answer as rows, the way [`Answer::read`] takes them: one text for each, whatever a
/// store printed.
pub(crate) fn rows(answer: &Answer) -> Vec<Vec<Option<String>>> {
    let text = |n: &dyn fmt::Display| Some(n.to_string());
    match answer {
        Answer::Extent(e) => vec![vec![
            text(&e.tally.rows),
            text(&e.placed),
            e.span.map(|s| s.first.to_string()),
            e.span.map(|s| s.last.to_string()),
            text(&e.tally.sum),
        ]],
        Answer::Segments(segments) => segments
            .iter()
            .map(|(first, t)| vec![text(first), text(&t.rows), text(&t.sum)])
            .collect(),
        Answer::Rows(rows) => rows
            .iter()
            .map(|r| vec![Some(r.key.clone()), text(&r.digest)])
            .collect(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    /// The same number of rows, the same checksum and, by a key, the same first and last one.
    Equal,
    Different,
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Verdict::Equal => "equal",
            Verdict::Different => "different",
        })
    }
}

/// What the walk found: [`Report`], without what the steps say already. A key is its
/// canonical text, `length:text` for each of its columns and `N` for NULL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Found {
    /// On the source and not on the target.
    pub missing: Vec<String>,
    /// On the target and not on the source.
    pub extra: Vec<String>,
    /// On both, with rows that differ.
    pub differ: Vec<String>,
    /// More than one row has the key, and the two sides' are not the same.
    pub repeated: Vec<String>,
    /// Ranges that differ and were not followed, and the rows each side has in them.
    pub left: Left,
    /// Ranges that differed on one read and not on the next: a side was changing.
    pub vanished: String,
    /// Whether an answer did not add up to the one it went into: a side was changing, or an
    /// answer is not what the store gave.
    pub moved: bool,
    /// Whether the walk had asked all it had to ask. One that was stopped has not.
    pub finished: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Left {
    pub ranges: String,
    pub source_rows: String,
    pub target_rows: String,
}

impl Found {
    pub(crate) fn of(report: Report, finished: bool) -> Found {
        Found {
            missing: report.missing,
            extra: report.extra,
            differ: report.differ,
            repeated: report.repeated,
            left: Left {
                ranges: report.left.segments.to_string(),
                source_rows: report.left.source_rows.to_string(),
                target_rows: report.left.target_rows.to_string(),
            },
            vanished: report.vanished.to_string(),
            moved: report.moved,
            finished,
        }
    }
}

const ENGINES: [(&str, Dialect); 6] = [
    ("postgres", Dialect::Postgres),
    ("redshift", Dialect::Redshift),
    ("snowflake", Dialect::Snowflake),
    ("bigquery", Dialect::BigQuery),
    ("databricks", Dialect::Databricks),
    ("duckdb", Dialect::DuckDb),
];

impl Table {
    /// The dialect `engine` names.
    pub(crate) fn dialect(&self) -> Result<Dialect, String> {
        let named = ENGINES.iter().find(|(name, _)| *name == self.engine);
        named
            .map(|(_, dialect)| *dialect)
            .ok_or_else(|| format!("the spec has no SQL for {:?}", self.engine))
    }
}

impl Receipt {
    pub(crate) fn table(&self, side: Side) -> &Table {
        match side {
            Side::Source => &self.source,
            Side::Target => &self.target,
        }
    }

    /// The row count and the checksum of a whole side, as the first step has them. Empty in
    /// a receipt that has none, which a check refuses.
    pub fn whole(&self, side: Side) -> (&str, &str) {
        // A tally's two columns and an extent's five both start with the count and end with
        // the checksum.
        let row = self.steps.first().and_then(|s| s.of(side).rows.first());
        match row.map(Vec::as_slice) {
            Some([Some(rows), .., Some(sum)]) => (rows, sum),
            _ => ("", ""),
        }
    }
}

/// Whether nothing of a character is seen, or it changes how what is beside it is: Unicode's
/// `Default_Ignorable_Code_Point` and `Bidi_Control`, and its two line separators.
fn hidden(c: char) -> bool {
    matches!(c, '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}'..='\u{1160}'
        | '\u{17b4}'..='\u{17b5}' | '\u{180b}'..='\u{180f}' | '\u{200b}'..='\u{200f}'
        | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{3164}'
        | '\u{fe00}'..='\u{fe0f}' | '\u{feff}' | '\u{ffa0}' | '\u{fff0}'..='\u{fff8}'
        | '\u{1bca0}'..='\u{1bca3}' | '\u{1d173}'..='\u{1d17a}' | '\u{e0000}'..='\u{e0fff}')
}

/// Words from a file, for a terminal: nothing in them moves the cursor, turns the text that
/// follows around, or is there and not seen.
pub(crate) fn shown(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c.is_control() || hidden(c) {
            true => out.extend(c.escape_default()),
            false => out.push(c),
        }
    }
    out
}

/// A receipt in a few lines, for a person: what was compared, what came out, and what makes
/// that say less than it seems to.
impl fmt::Display for Receipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rows = |side| shown(self.whole(side).0);
        let (s, t) = (rows(Side::Source), rows(Side::Target));
        writeln!(
            f,
            "{}: {s} rows on the source, {t} on the target",
            self.verdict
        )?;
        for (side, table) in [("source", &self.source), ("target", &self.target)] {
            let mut line = format!("{} {}", table.engine, table.from);
            if let Some(only) = &table.predicate {
                line.push_str(&format!(" WHERE {only}"));
            }
            for more in [&table.store, &table.version].into_iter().flatten() {
                line.push_str(&format!(", {more}"));
            }
            if let Some(other) = &table.columns_of {
                line.push_str(&format!(", with the columns of {other}"));
            }
            writeln!(f, "  {side}   {}", shown(&line))?;
        }
        let rounded = self
            .columns
            .iter()
            .filter(|c| c.compared.starts_with("rounded"));
        let names: Vec<&str> = rounded.map(|c| c.source.name.as_str()).collect();
        write!(f, "  columns  {}", self.columns.len())?;
        match names.is_empty() {
            true => writeln!(f, ", none rounded")?,
            false => writeln!(f, ", rounded: {}", shown(&names.join(", ")))?,
        }
        if !self.left_out.is_empty() {
            writeln!(
                f,
                "           and not compared: {}",
                shown(&self.left_out.join(", "))
            )?;
        }
        if let Some(found) = &self.found {
            writeln!(
                f,
                "  keys     {} missing, {} extra, {} differ, {} repeated",
                found.missing.len(),
                found.extra.len(),
                found.differ.len(),
                found.repeated.len(),
            )?;
            for (so, why) in [
                (!found.finished, "the walk was stopped before its end"),
                (
                    found.left.ranges != "0",
                    "more ranges differ than were followed",
                ),
                (
                    found.moved || found.vanished != "0",
                    "a side was changing while it was read",
                ),
            ] {
                if so {
                    writeln!(f, "           and maybe more: {why}")?;
                }
            }
        } else if !self.key.is_empty() {
            // A walk's first answer: the row count, and how many of the rows have a key.
            let nulls = |side| {
                let row = self.steps.first().and_then(|s| s.of(side).rows.first());
                row.is_some_and(|row| row.first() != row.get(1))
            };
            let why = match nulls(Side::Source) || nulls(Side::Target) {
                true => "some rows have a NULL one",
                false => "they are too far apart to count between",
            };
            writeln!(f, "  keys     none looked for: {why}")?;
        }
        let made = format!("{} to {}, by {}", self.started, self.finished, self.tool);
        writeln!(f, "  made     {}", shown(&made))
    }
}

impl Step {
    pub(crate) fn of(&self, side: Side) -> &Answered {
        match side {
            Side::Source => &self.source,
            Side::Target => &self.target,
        }
    }
}
