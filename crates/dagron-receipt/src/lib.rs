//! The evidence of one comparison of two tables, in a file.
//!
//! A verdict says that two tables are equal, or which rows differ. A **receipt** is what it
//! rests on: the two tables, the columns and how each was compared, every query that ran on
//! each side, what each side answered, and the verdict. `RECEIPT.md` has the format.
//!
//! **It is checked with no database.** The questions a comparison asks, the SQL of each and
//! the verdict all follow from the columns, the key and the answers. So [`check`] works them
//! out again from the answers in the file, and refuses a receipt that says anything else: a
//! query that leaves a column out, a range that was never asked, a verdict or a key that the
//! answers do not give.
//!
//! What no check can say is that a store really gave those answers. For that there is a
//! signature ([`mod@sign`], a feature that is on by default): whoever holds the key says so.
//!
//! A host records as it goes, and has no other part in what the receipt says:
//!
//! ```
//! use dagron_receipt::{check, Column, Comparison, Recorder, Table, Verdict};
//! use dagron_receipt::{classify, Answer, Dialect, Error};
//! # fn run(_store: &str, _sql: &str) -> Vec<Vec<Option<String>>> {
//! #     vec![["3", "3", "1", "3", "1234"].map(|v| Some(v.to_string())).to_vec()]
//! # }
//!
//! // A column's name and type as the store has them, and what the spec takes that type for.
//! let family = classify(Dialect::Postgres, "integer", None).ok_or("not one that is compared")?;
//! let id = Column::new("id", "integer", family);
//! let mut comparison = Comparison::new(
//!     "example 1.0",
//!     "2026-12-22T19:00:00Z",
//!     Table::new("postgres", "sales.orders AS t", "t"),
//!     Table::new("duckdb", "orders AS t", "t"),
//!     vec![(id.clone(), id)],
//! );
//! comparison.key = vec!["id".into()];
//!
//! let (source, target) = comparison.relations()?;
//! let mut walk = comparison.walk();
//! let mut recorder = Recorder::new(comparison);
//! while let Some(ask) = walk.ask() {
//!     let (sq, tq) = (source.render(&ask), target.render(&ask));
//!     let s = Answer::read(&ask, run("source", &sq))?;
//!     let t = Answer::read(&ask, run("target", &tq))?;
//!     recorder.step(&ask, (&sq, &s), (&tq, &t));
//!     match walk.answer(s, t) {
//!         Ok(()) => {}
//!         // There is no going on by this key. What the two answered already has the verdict, so
//!         // the receipt is finished all the same.
//!         Err(Error::NullKeys { .. } | Error::TooFarApart) => break,
//!         Err(e) => return Err(e.into()),
//!     }
//! }
//! let receipt: Vec<u8> = recorder.finish("2026-12-22T19:00:02Z")?;
//!
//! assert_eq!(check(&receipt)?.verdict, Verdict::Equal);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod check;
#[cfg(feature = "sign")]
mod command;
mod document;
mod record;
#[cfg(feature = "sign")]
pub mod sign;

pub use check::{check, sha256, Refused};
#[cfg(feature = "sign")]
pub use command::command;
pub use document::{
    Answered, Asked, Column, Columns, Found, Job, Left, Limits, Receipt, Segments, Step, Table,
    Verdict,
};
pub use record::{Comparison, Recorder};
// What a host needs of the two crates below this one.
pub use row_digest_spec::{classify, Dialect, Family};
pub use row_walk::{Answer, Ask, Error, Options, Side, Tally, Walk};

/// The version of the format. **It fixes more than the fields: also the questions a walk asks
/// and the text of the SQL**, since a check works both out again. A change in either is a new
/// version.
///
/// A draft: a check takes receipts of its own version and of no other.
pub const FORMAT: &str = "0.1-draft";
