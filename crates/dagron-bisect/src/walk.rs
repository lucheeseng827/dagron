//! The walk: what to ask next, given what both sides answered.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// How far a walk goes. Every bound is on what one question may bring back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    /// The most segments the whole is cut into, and one that differs after it. The
    /// segments are a power of two wide, so it can be as few as half as many.
    pub fanout: u32,
    /// The most rows (keys and digests) listed from one side.
    pub list_rows: u64,
    /// The most segments followed at once. It bounds both the ranges in a `WHERE` and,
    /// times `fanout`, the segments one question returns.
    pub follow: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            fanout: 1000,
            list_rows: 100_000,
            follow: 100,
        }
    }
}

/// A range of positions, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Span {
    pub first: i128,
    pub last: i128,
}

/// How many rows, and the sum of their digests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Tally {
    pub rows: u64,
    pub sum: u128,
}

/// A whole side: its tally, and where its rows lie.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Extent {
    pub tally: Tally,
    /// The rows that have a position. A row whose key is NULL has none.
    pub placed: u64,
    /// The least and the greatest position, when any row has one.
    pub span: Option<Span>,
}

/// One row, as a listing gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    /// The key's canonical text ([`crate::values`] reads it).
    pub key: String,
    pub digest: u64,
}

/// The segments a question is about: those of `width` positions, counted from
/// `origin`, that lie in `spans`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segments {
    pub origin: i128,
    pub width: i128,
    pub spans: Vec<Span>,
}

/// A question to put to both sides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ask {
    Extent,
    /// The tally of each segment that has rows.
    Segments(Segments),
    /// Every row in these spans: its key and its digest.
    Rows(Vec<Span>),
}

impl Ask {
    /// The columns of the query [`crate::sql::Relation::render`] writes for this, in the
    /// order [`Answer::read`] takes them: for a client that gives a row by name. A store
    /// may return them in another case.
    pub fn columns(&self) -> &'static [&'static str] {
        match self {
            Ask::Extent => &[
                "row_count",
                "placed",
                "first_position",
                "last_position",
                "checksum",
            ],
            Ask::Segments(_) => &["segment", "row_count", "checksum"],
            Ask::Rows(_) => &["row_key", "digest"],
        }
    }
}

/// One side's answer to an [`Ask`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Extent(Extent),
    /// By the segment's first position. A segment with no rows is absent.
    Segments(BTreeMap<i128, Tally>),
    Rows(Vec<Row>),
}

/// Which table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Source,
    Target,
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Side::Source => "source",
            Side::Target => "target",
        })
    }
}

/// Why a walk cannot go on.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// Rows whose key is NULL, which no range of keys holds.
    NullKeys { side: Side, rows: u64 },
    /// The least and the greatest position are 10^38 or more apart, too far for a store to
    /// count from the one to the other in 38 digits.
    TooFarApart,
    /// An answer that is not one to the question asked.
    Answer(String),
    /// A bound of [`Options`] that no walk can keep.
    Options(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NullKeys { side, rows } => write!(
                f,
                "{rows} row(s) on the {side} have a NULL key, which names no row"
            ),
            Error::TooFarApart => f.write_str(
                "the least and the greatest key are 10^38 or more apart, more than a store counts to",
            ),
            Error::Answer(why) => write!(f, "not an answer to the question asked: {why}"),
            Error::Options(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Error {}

/// What a walk that stopped short did not follow: segments that differ, and the rows
/// each side has in them. At most this many more rows differ, and at least one a
/// segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Left {
    pub segments: u64,
    pub source_rows: u64,
    pub target_rows: u64,
}

/// What a walk read, for a report to say. Per side where a side is named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Cost {
    /// Questions, each put to both sides.
    pub asks: u32,
    /// Segment tallies returned.
    pub segments: (u64, u64),
    /// Keys and digests listed.
    pub listed: (u64, u64),
}

/// What a walk found. Keys are canonical texts, in the order of their text.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Report {
    pub source: Tally,
    pub target: Tally,
    /// Keys the source has and the target does not.
    pub missing: Vec<String>,
    /// Keys the target has and the source does not.
    pub extra: Vec<String>,
    /// Keys both have, whose rows differ.
    pub differ: Vec<String>,
    /// Keys that name more than one row on a side and whose rows are not the same set
    /// on both. The key given does not name a row, so which of them changed is not
    /// something the walk can say.
    pub repeated: Vec<String>,
    /// What was not followed, when the tables differ in too many places.
    pub left: Left,
    /// Segments that differed on one read and not on the next: a side was changing.
    /// The last read lists rows, not segments, so there it is counted only when none
    /// of what was listed differs.
    pub vanished: u64,
    /// Whether the walk was taken to its end. A report of one that stopped before it, or that an
    /// answer ended with an error, shows nothing: it is neither [`Report::equal`] nor
    /// [`Report::complete`].
    pub done: bool,
    /// An answer did not add up to the one it went into: a range had other rows, or another
    /// sum of digests, than one question before. A side was changing, or an answer is not
    /// what the store gave.
    pub moved: bool,
    pub cost: Cost,
}

impl Report {
    /// Shown equal: the same count and the same sum over the whole tables, and keys that begin
    /// and end at the same places. Two sides that agree on the first two only are walked like
    /// any that differ, and then a key is found, or something is left or vanished.
    pub fn equal(&self) -> bool {
        self.done
            && self.source == self.target
            && self.found() == 0
            && self.left == Left::default()
            && self.vanished == 0
    }

    /// Whether the walk left nothing out: everything it read as different was followed to
    /// its keys, none of it stopped differing, and no range changed from one question to
    /// the next. Over tables that hold still, the keys named are then all the keys that
    /// differ. It is no proof that they held still: what read equal, or lies outside the
    /// first extent, is not read again, so a row written there during the walk is not named.
    /// Walk two snapshots where that matters.
    pub fn complete(&self) -> bool {
        self.done && self.left == Left::default() && self.vanished == 0 && !self.moved
    }

    /// The keys named, of every kind.
    pub fn found(&self) -> usize {
        self.missing.len() + self.extra.len() + self.differ.len() + self.repeated.len()
    }
}

/// A comparison of two tables under way. See the crate documentation.
#[derive(Debug, Clone)]
pub struct Walk {
    options: Options,
    ask: Option<Ask>,
    /// The segments that differed last, by first position: what the next answer is
    /// read against. Empty until the first segments are in.
    parents: Vec<Span>,
    /// What each of them held then, on the source and on the target.
    held: Vec<(Tally, Tally)>,
    /// The least and the greatest position on either side. No question goes past them:
    /// a segment's own end can be a number the key's type does not hold.
    whole: Option<Span>,
    report: Report,
}

impl Walk {
    pub fn new(options: Options) -> Walk {
        Walk {
            options,
            ask: Some(Ask::Extent),
            parents: Vec::new(),
            held: Vec::new(),
            whole: None,
            report: Report::default(),
        }
    }

    /// The question to put to both sides next. `None` once the walk is done, or an answer ended it
    /// with an error.
    pub fn ask(&self) -> Option<Ask> {
        self.ask.clone()
    }

    /// Take both sides' answers to [`Walk::ask`].
    pub fn answer(&mut self, source: Answer, target: Answer) -> Result<(), Error> {
        let Some(ask) = self.ask.take() else {
            return Err(Error::Answer("the walk is done".into()));
        };
        self.report.cost.asks += 1;
        self.ask = match (ask, source, target) {
            (Ask::Extent, Answer::Extent(s), Answer::Extent(t)) => self.extents(s, t)?,
            (Ask::Segments(asked), Answer::Segments(s), Answer::Segments(t)) => {
                self.segments(&asked, &s, &t)?
            }
            (Ask::Rows(_), Answer::Rows(s), Answer::Rows(t)) => {
                self.rows(s, t);
                None
            }
            (ask, ..) => {
                return Err(Error::Answer(format!(
                    "asked for {}, and a side answered something else",
                    match ask {
                        Ask::Extent => "the extent",
                        Ask::Segments(_) => "segments",
                        Ask::Rows(_) => "rows",
                    }
                )))
            }
        };
        self.report.done = self.ask.is_none();
        Ok(())
    }

    /// What was found. Whether that is all there is to find, [`Report::done`] says.
    pub fn report(self) -> Report {
        self.report
    }

    fn extents(&mut self, s: Extent, t: Extent) -> Result<Option<Ask>, Error> {
        if self.options.fanout < 2 {
            return Err(Error::Options("a segment is cut into at least 2"));
        }
        if self.options.follow == 0 || self.options.list_rows == 0 {
            return Err(Error::Options(
                "a walk follows at least 1 segment and lists at least 1 row",
            ));
        }
        let sides = [(Side::Source, s), (Side::Target, t)];
        for (side, e) in sides {
            if e.placed > e.tally.rows {
                return Err(Error::Answer(format!("the {side} has more keys than rows")));
            }
        }
        for (side, e) in sides {
            if e.placed != e.tally.rows {
                return Err(Error::NullKeys {
                    side,
                    rows: e.tally.rows - e.placed,
                });
            }
        }
        (self.report.source, self.report.target) = (s.tally, t.tally);
        // The key is a part of the digest, so tables that are equal have equal ends too.
        if s == t {
            return Ok(None);
        }
        let ends = [s.span, t.span];
        let whole = ends
            .iter()
            .flatten()
            .copied()
            .reduce(|a, b| Span {
                first: a.first.min(b.first),
                last: a.last.max(b.last),
            })
            // Something differs, so a side has rows, and every row has a position.
            .ok_or_else(|| Error::Answer("a side has rows and no least position".into()))?;
        self.whole = Some(whole);
        self.parents = vec![whole];
        self.held = vec![(s.tally, t.tally)];
        if s.tally.rows.max(t.tally.rows) <= self.options.list_rows {
            return Ok(Some(Ask::Rows(vec![whole])));
        }
        // To place a row in a segment, a store takes the first position from the row's.
        if whole.last.abs_diff(whole.first) >= 10u128.pow(38) {
            return Err(Error::TooFarApart);
        }
        // The narrowest segments that cut the whole into no more than `fanout`: this
        // question reads every row, so it is made to say as much as it can. A power of
        // two, so that every cut after it divides evenly and all the segments of a
        // question are one width.
        let fanout = i128::from(self.options.fanout);
        let length = whole.last.saturating_sub(whole.first).saturating_add(1);
        let mut width = 1i128;
        while width.saturating_mul(fanout) < length {
            width *= 2;
        }
        Ok(Some(Ask::Segments(Segments {
            origin: whole.first,
            width,
            spans: vec![whole],
        })))
    }

    /// How many segments one is cut into: the largest power of two in `fanout`.
    fn cut(&self) -> i128 {
        1 << self.options.fanout.ilog2()
    }

    fn segments(
        &mut self,
        asked: &Segments,
        s: &BTreeMap<i128, Tally>,
        t: &BTreeMap<i128, Tally>,
    ) -> Result<Option<Ask>, Error> {
        self.report.cost.segments.0 += s.len() as u64;
        self.report.cost.segments.1 += t.len() as u64;
        let (width, origin) = (asked.width, asked.origin);
        // The segments that differ, with what each side has in them.
        let mut differing: Vec<(Span, Tally, Tally)> = Vec::new();
        for first in s.keys().chain(t.keys()).copied().collect::<BTreeSet<_>>() {
            // They are in order and apart, so it is the first that does not end before it.
            let at = self.parents.partition_point(|p| p.last < first);
            let in_a_parent = self
                .parents
                .get(at)
                .is_some_and(|p| first.saturating_add(width) > p.first);
            let starts_one =
                first >= origin && first.checked_sub(origin).is_some_and(|at| at % width == 0);
            if !starts_one || !in_a_parent {
                return Err(Error::Answer(format!(
                    "no segment asked for starts at position {first}"
                )));
            }
            let (a, b) = (
                s.get(&first).copied().unwrap_or_default(),
                t.get(&first).copied().unwrap_or_default(),
            );
            if a != b {
                let last = first.saturating_add(width - 1);
                let span = Span {
                    first,
                    last: self.whole.map_or(last, |w| last.min(w.last)),
                };
                differing.push((span, a, b));
            }
        }
        let within = |side: &BTreeMap<i128, Tally>, p: &Span| match p.first <= p.last {
            true => total(side.range(p.first..=p.last).map(|(_, tally)| *tally)),
            false => Tally::default(),
        };
        let now = self.parents.iter().map(|p| (within(s, p), within(t, p)));
        self.report.moved |= !now.eq(self.held.iter().copied());
        // The segments that differed before and hold no difference now. Those that differ are in
        // order and apart too.
        let still = |parent: &&Span| {
            let at = differing.partition_point(|(d, ..)| d.last < parent.first);
            differing
                .get(at)
                .is_some_and(|(d, ..)| d.first <= parent.last)
        };
        let settled = self.parents.len() - self.parents.iter().filter(still).count();
        self.report.vanished += settled as u64;
        if differing.is_empty() {
            return Ok(None);
        }

        let held = |d: &[(Span, Tally, Tally)]| -> u64 {
            let source = total(d.iter().map(|(_, a, _)| *a));
            let target = total(d.iter().map(|(_, _, b)| *b));
            source.rows.max(target.rows)
        };
        let limit = self.options.list_rows;
        let few = differing.len() <= self.options.follow;
        // How many of them to go on with, and whether to list their rows or cut again.
        let (take, list) = if few && held(&differing) <= limit {
            (differing.len(), true)
        } else if few && width > 1 {
            (differing.len(), false)
        } else {
            // Too many places, or too many rows at one position. List the rows of the
            // first segments, as many as fit; if not even one fits, cut the first ones.
            let (mut source, mut target) = (0u64, 0u64);
            let fits = differing
                .iter()
                .take(self.options.follow)
                .take_while(|(_, a, b)| {
                    source = source.saturating_add(a.rows);
                    target = target.saturating_add(b.rows);
                    source.max(target) <= limit
                })
                .count();
            match fits {
                0 if width > 1 => (differing.len().min(self.options.follow), false),
                n => (n, true),
            }
        };
        for (_, a, b) in &differing[take..] {
            let left = &mut self.report.left;
            left.segments += 1;
            left.source_rows = left.source_rows.saturating_add(a.rows);
            left.target_rows = left.target_rows.saturating_add(b.rows);
        }
        self.parents = differing[..take].iter().map(|(span, ..)| *span).collect();
        self.held = differing[..take].iter().map(|(_, a, b)| (*a, *b)).collect();
        if self.parents.is_empty() {
            return Ok(None);
        }
        let spans = joined(&self.parents);
        Ok(Some(if list {
            Ask::Rows(spans)
        } else {
            Ask::Segments(Segments {
                origin,
                // `width` is over 1 here: a segment of one position is listed.
                width: (width / self.cut()).max(1),
                spans,
            })
        }))
    }

    fn rows(&mut self, source: Vec<Row>, target: Vec<Row>) {
        self.report.cost.listed.0 += source.len() as u64;
        self.report.cost.listed.1 += target.len() as u64;
        // A row in the list does not say which of the ranges it is in, so here it is all of
        // them at once.
        let listed = |rows: &[Row]| {
            total(rows.iter().map(|r| Tally {
                rows: 1,
                sum: r.digest.into(),
            }))
        };
        let had = (
            total(self.held.iter().map(|(a, _)| *a)),
            total(self.held.iter().map(|(_, b)| *b)),
        );
        self.report.moved |= had != (listed(&source), listed(&target));
        let by_key = |rows: Vec<Row>| {
            let mut m: BTreeMap<String, Vec<u64>> = BTreeMap::new();
            for r in rows {
                m.entry(r.key).or_default().push(r.digest);
            }
            m.values_mut().for_each(|d| d.sort_unstable());
            m
        };
        let (source, mut target) = (by_key(source), by_key(target));
        for (key, s) in source {
            let t = target.remove(&key).unwrap_or_default();
            if s == t {
                continue;
            }
            let into = match (s.len(), t.len()) {
                (1, 0) => &mut self.report.missing,
                (1, 1) => &mut self.report.differ,
                _ => &mut self.report.repeated,
            };
            into.push(key);
        }
        for (key, t) in target {
            let into = match t.len() {
                1 => &mut self.report.extra,
                _ => &mut self.report.repeated,
            };
            into.push(key);
        }
        // `repeated` was filled in two passes.
        self.report.repeated.sort_unstable();
        if self.report.found() == 0 {
            self.report.vanished += self.parents.len() as u64;
        }
    }
}

/// Several tallies as one. An answer can hold any number, so it stops at the largest.
fn total(tallies: impl Iterator<Item = Tally>) -> Tally {
    tallies.fold(Tally::default(), |t, x| Tally {
        rows: t.rows.saturating_add(x.rows),
        sum: t.sum.saturating_add(x.sum),
    })
}

/// Spans in order, with those that touch made one.
fn joined(spans: &[Span]) -> Vec<Span> {
    let mut out: Vec<Span> = Vec::new();
    for s in spans {
        match out.last_mut() {
            Some(last) if last.last.saturating_add(1) == s.first => last.last = s.last,
            _ => out.push(*s),
        }
    }
    out
}

impl Answer {
    /// Read the rows [`crate::sql::Relation::render`]'s query for `ask` returned. Every
    /// value is text, in the order of the query's columns; `None` is NULL.
    pub fn read(
        ask: &Ask,
        rows: impl IntoIterator<Item = Vec<Option<String>>>,
    ) -> Result<Answer, Error> {
        let mut rows = rows.into_iter();
        Ok(match ask {
            Ask::Extent => {
                let row = rows
                    .next()
                    .ok_or_else(|| Error::Answer("the extent query returned no row".into()))?;
                let end = |at| row.get(at).is_some_and(Option::is_some);
                Answer::Extent(Extent {
                    tally: Tally {
                        rows: field(&row, 0, "the row count")?,
                        sum: field(&row, 4, "the checksum")?,
                    },
                    placed: field(&row, 1, "the count of keys")?,
                    span: if end(2) && end(3) {
                        Some(Span {
                            first: field(&row, 2, "the least position")?,
                            last: field(&row, 3, "the greatest position")?,
                        })
                    } else {
                        None
                    },
                })
            }
            Ask::Segments(_) => {
                let mut out = BTreeMap::new();
                for row in rows {
                    let first = field(&row, 0, "a segment")?;
                    let tally = Tally {
                        rows: field(&row, 1, "a segment's row count")?,
                        sum: field(&row, 2, "a segment's checksum")?,
                    };
                    if out.insert(first, tally).is_some() {
                        return Err(Error::Answer(format!(
                            "the segment at {first} came back twice"
                        )));
                    }
                }
                Answer::Segments(out)
            }
            Ask::Rows(_) => {
                Answer::Rows(
                    rows.map(|row| {
                        Ok(Row {
                            key: row.first().cloned().flatten().ok_or_else(|| {
                                Error::Answer("a row came back with no key".into())
                            })?,
                            digest: field(&row, 1, "a row's digest")?,
                        })
                    })
                    .collect::<Result<_, Error>>()?,
                )
            }
        })
    }
}

/// An integer a store wrote as text. One written with an empty fraction (`12.0`) is
/// the integer it is.
fn field<T: TryFrom<i128>>(row: &[Option<String>], at: usize, what: &str) -> Result<T, Error> {
    let text = row
        .get(at)
        .and_then(Option::as_deref)
        .ok_or_else(|| Error::Answer(format!("{what} came back NULL")))?
        .trim();
    let whole = match text.split_once('.') {
        Some((whole, fraction)) if fraction.bytes().all(|b| b == b'0') => whole,
        _ => text,
    };
    whole
        .parse::<i128>()
        .ok()
        .and_then(|n| T::try_from(n).ok())
        .ok_or_else(|| Error::Answer(format!("{what} came back as {text:?}, not an integer")))
}
