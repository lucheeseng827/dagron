//! Which rows differ between two tables, found by reading digests and never rows.
//!
//! Two tables hold the same rows when their row counts, the sums of their row digests
//! (the row-digest spec) and the ends of their keys agree. When they do not, this crate
//! finds the keys that make the difference: it cuts the range of the keys into segments, has each
//! store sum each segment, keeps the segments whose sums differ, and cuts those
//! again. Once few enough rows are left, it lists their keys and digests and compares
//! them one by one.
//!
//! **No I/O.** A [`Walk`] asks, and the caller answers. The caller runs the SQL that
//! [`sql::Relation`] writes for the question, on whatever connection it has, blocking
//! or not:
//!
//! ```
//! use row_digest_spec as spec;
//! # use std::collections::BTreeMap;
//! # fn run(_store: &str, _sql: &str) -> Vec<Vec<Option<String>>> {
//! #     vec![vec![Some("0".into()), Some("0".into()), None, None, Some("0".into())]]
//! # }
//! # let relation = |from: &'static str| dagron_bisect::sql::Relation {
//! #     dialect: spec::Dialect::Postgres,
//! #     from: from.into(),
//! #     predicate: None,
//! #     position: dagron_bisect::sql::Position::Integer("t.\"id\"".into()),
//! #     key: "'1:1'".into(),
//! #     digest: "1".into(),
//! # };
//! # let (left, right) = (relation("a AS t"), relation("b AS t"));
//! use dagron_bisect::{Answer, Options, Walk};
//!
//! let mut walk = Walk::new(Options::default());
//! while let Some(ask) = walk.ask() {
//!     let source = Answer::read(&ask, run("source", &left.render(&ask)))?;
//!     let target = Answer::read(&ask, run("target", &right.render(&ask)))?;
//!     walk.answer(source, target)?;
//! }
//! let report = walk.report();
//! # assert!(report.equal());
//! # Ok::<(), dagron_bisect::Error>(())
//! ```
//!
//! ## Position
//!
//! A segment is a range of **positions**, and a position is an integer a row has: an
//! integer key itself, or, for any other key, the digest of the key
//! ([`sql::Position`]). The first keeps a segment a range of the key, which a store
//! can answer from an index or skip files by. The second reads the whole table at
//! each step, and works for a key of any columns.
//!
//! No range holds a NULL, so an integer key with one is refused ([`Error::NullKeys`]).
//! A key placed by its digest may have them: a NULL has a canonical text like any value,
//! and rows whose keys are the same NULLs share a key.
//!
//! ## What it reports, and when it stops short
//!
//! Every finding is a key: [`Report::missing`] from the target, [`Report::extra`] on
//! it, [`Report::differ`], and [`Report::repeated`] where a key that should name one
//! row names several, which cannot be compared one to one.
//!
//! A walk is bounded ([`Options`]). Two tables that differ everywhere are not listed
//! key by key: the walk follows the first segments that differ and says how much it
//! left ([`Report::left`]). [`Report::complete`] is whether it left nothing out.
//!
//! The two sides are read more than once, so a table that changes during the walk can
//! differ on one read and not on the next. Such segments are counted in
//! [`Report::vanished`] and are never called equal. Each answer is also held to the one
//! before it: a range has the rows and the sum it had a question ago, or else
//! [`Report::moved`] says that a side was changing. A row written where the two sides had
//! already read equal is not seen at all, and `complete` cannot say so: give the walk two
//! snapshots, or two tables nothing writes to.

mod readable;
pub mod sql;
mod walk;

pub use readable::readable;
pub use walk::{
    Answer, Ask, Cost, Error, Extent, Left, Options, Report, Row, Segments, Side, Span, Tally, Walk,
};

/// The values of a canonical row text, `None` for NULL: what a key in a [`Report`]
/// says. `None` when `text` is not one. [`readable`] turns each into what a person writes.
///
/// ```
/// assert_eq!(
///     dagron_bisect::values("2:42N3:a:b"),
///     Some(vec![Some("42".into()), None, Some("a:b".into())])
/// );
/// ```
pub fn values(text: &str) -> Option<Vec<Option<String>>> {
    let mut out = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('N') {
            out.push(None);
            rest = after;
            continue;
        }
        let (len, after) = rest.split_once(':')?;
        if len.is_empty() || !len.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let len: usize = len.parse().ok()?;
        // The length is in characters.
        let end = match after.char_indices().nth(len) {
            Some((at, _)) => at,
            None if after.chars().count() == len => after.len(),
            None => return None,
        };
        out.push(Some(after[..end].to_string()));
        rest = &after[end..];
    }
    Some(out)
}
