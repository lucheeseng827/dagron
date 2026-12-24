//! Writing a receipt: what is compared, then each question as it is answered.

use row_digest_spec::{compare_as, DEFAULT_FLOAT_DIGITS, DIGEST, SPEC_VERSION};
use row_walk::sql::Relation;
use row_walk::{Answer, Ask, Options, Tally, Walk};

use crate::check::{relations, replay, tallies, Refused};
use crate::document::{
    compared, rows, Answered, Asked, Column, Columns, Job, Limits, Receipt, Step, Table, Verdict,
};
use crate::FORMAT;

/// What is compared, as the host set it out before the first question.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Comparison {
    /// The program that compares, and its version.
    pub tool: String,
    pub job: Job,
    /// When it started, in RFC 3339. Nothing here has a clock.
    pub started: String,
    pub source: Table,
    pub target: Table,
    /// The columns in pairs, as the source and as the target have them.
    pub columns: Vec<(Column, Column)>,
    /// The columns that a side has and that are not among them. A receipt says "equal" of the
    /// columns that were compared, and only the host knows that there are others.
    pub left_out: Vec<String>,
    pub float_digits: u32,
    /// The columns that name a row, or none.
    pub key: Vec<String>,
    pub options: Options,
}

impl Comparison {
    /// Two tables, by these columns, with no key and the spec's own places for a float. What
    /// else there is to say is in the fields.
    pub fn new(
        tool: &str,
        started: &str,
        source: Table,
        target: Table,
        columns: Vec<(Column, Column)>,
    ) -> Comparison {
        Comparison {
            tool: tool.into(),
            job: Job::default(),
            started: started.into(),
            source,
            target,
            columns,
            left_out: Vec::new(),
            float_digits: DEFAULT_FLOAT_DIGITS,
            key: Vec::new(),
            options: Options::default(),
        }
    }

    /// The walk by this key: the one whose questions the receipt is held to.
    pub fn walk(&self) -> Walk {
        Walk::new(self.options.clone())
    }

    fn receipt(&self) -> Receipt {
        let columns = |(source, target): &(Column, Column)| {
            let how = source
                .family()
                .zip(target.family())
                .and_then(|(s, t)| compare_as(s, t, self.float_digits));
            Columns {
                source: source.clone(),
                target: target.clone(),
                // A pair that has none is refused by name when the receipt is finished.
                compared: how.map(compared).unwrap_or_default(),
            }
        };
        Receipt {
            receipt: FORMAT.into(),
            spec: SPEC_VERSION.into(),
            digest: DIGEST.into(),
            tool: self.tool.clone(),
            job: self.job.clone(),
            started: self.started.clone(),
            finished: String::new(),
            source: self.source.clone(),
            target: self.target.clone(),
            columns: self.columns.iter().map(columns).collect(),
            left_out: self.left_out.clone(),
            float_digits: self.float_digits,
            key: self.key.clone(),
            limits: Limits {
                fanout: self.options.fanout,
                list_rows: self.options.list_rows,
                follow: self.options.follow,
            },
            steps: Vec::new(),
            // Both are worked out from the answers when it is finished.
            verdict: Verdict::Different,
            found: None,
        }
    }

    /// The two sides, source first, whose SQL a walk by this key runs.
    pub fn relations(&self) -> Result<(Relation, Relation), Refused> {
        relations(&self.receipt())
    }

    /// The two queries, source first, of a comparison with no key. Each gives one row: the
    /// row count and the checksum, as text.
    pub fn tallies(&self) -> Result<(String, String), Refused> {
        tallies(&self.receipt())
    }
}

/// A receipt being written.
#[derive(Debug, Clone)]
pub struct Recorder {
    receipt: Receipt,
}

impl Recorder {
    pub fn new(comparison: Comparison) -> Recorder {
        Recorder {
            receipt: comparison.receipt(),
        }
    }

    /// A question of the walk, with the SQL each side ran and what it answered.
    pub fn step(&mut self, ask: &Ask, source: (&str, &Answer), target: (&str, &Answer)) {
        let side = |(sql, answer): (&str, &Answer)| Answered {
            sql: sql.into(),
            rows: rows(answer),
        };
        self.receipt.steps.push(Step {
            ask: ask.into(),
            source: side(source),
            target: side(target),
        });
    }

    /// The one question of a comparison with no key.
    pub fn tally(&mut self, source: (&str, Tally), target: (&str, Tally)) {
        let side = |(sql, t): (&str, Tally)| Answered {
            sql: sql.into(),
            rows: vec![vec![Some(t.rows.to_string()), Some(t.sum.to_string())]],
        };
        self.receipt.steps.push(Step {
            ask: Asked::Tally,
            source: side(source),
            target: side(target),
        });
    }

    /// The receipt's bytes. The verdict and what was found are worked out here from the
    /// answers, by what [`crate::check`] does, so a receipt that would not check is never
    /// written: it is the error.
    ///
    /// A walk that was stopped half way is recorded as far as it went. So is one that has no
    /// way on, by a key that some rows do not have ([`row_walk::Error::NullKeys`]) or whose
    /// ends are too far apart ([`row_walk::Error::TooFarApart`]): the first answers have the
    /// verdict, and the receipt has it.
    pub fn finish(mut self, finished: &str) -> Result<Vec<u8>, Refused> {
        self.receipt.finished = finished.into();
        (self.receipt.verdict, self.receipt.found) = replay(&self.receipt)?;
        let mut bytes = serde_json::to_vec(&self.receipt).expect("text and numbers serialize");
        bytes.push(b'\n');
        Ok(bytes)
    }
}
