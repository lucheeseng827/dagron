//! A recipe compiled against a header, then run over the rows.
//!
//! Compiling resolves every column name and wildcard to the slot (source
//! column) it reads, so `rename`, `select` and `drop` cost nothing per row: they
//! only change which name points at which slot and which slots are written. A
//! slot no step reads and the output does not keep is never copied out of the
//! reader.
//!
//! Each row reuses one `String` per slot, so steady state allocates only for a
//! dedupe key that is new (and for a substring or pattern replace that fires).
//!
//! A column a step makes (`derive`, `split`) gets a slot past the input's,
//! filled from the others each row.
//!
//! A dropped row can go to a rejects file ([`run_with_rejects`]): the row as it
//! was read, then the step that dropped it and why.

use crate::formats::{Column, RowSink, RowSource};
use crate::spec::{glob, has_wildcard, CastType, Cond, Func, Line, OnInvalid, Part, Recipe, Regex, SpecError, Step};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io;

/// A piece of a `derive` template, its column resolved to a slot.
#[derive(Debug)]
enum Piece {
    Text(String),
    Slot(usize),
}

/// The ops that can drop a row carry each column's name as it is at that step,
/// for the reason a rejected row is given and the message a failed cast is.
#[derive(Debug)]
enum Op {
    Transform(Vec<(usize, Func)>),
    /// (slots, [(key, key has a wildcard, replacement; None = empty)])
    ReplaceValues(Vec<usize>, Vec<(String, bool, Option<String>)>),
    ReplaceFind(Vec<usize>, String, String),
    ReplaceRegex(Vec<usize>, Regex, String),
    Derive(Vec<(usize, Vec<Piece>)>),
    /// (source slot, separator, target slots)
    Split(usize, String, Vec<usize>),
    Filter(Vec<(usize, Cond, String)>),
    Cast(Vec<(usize, CastType, String)>),
    /// (slots, the key's column names)
    Dedupe(Vec<usize>, String),
}

/// The two columns a rejects file adds after the input's.
pub const REJECT_COLUMNS: [&str; 2] = ["_rejected_at_step", "_rejected_because"];

#[derive(Debug)]
pub struct Plan {
    /// One entry per slot: the input's columns, then the columns steps make.
    needed: Vec<bool>,
    /// Each op with the 1-based recipe step it came from.
    ops: Vec<(usize, Op)>,
    output: Vec<usize>,
    pub output_names: Vec<String>,
    /// Each output column's type: its last cast's, where no step after the
    /// cast changes it (a typed format writes it as that type).
    pub output_types: Vec<Option<CastType>>,
    pub on_invalid: OnInvalid,
}

impl Plan {
    pub fn output_columns(&self) -> Vec<Column> {
        self.output_names.iter().zip(&self.output_types).map(|(n, t)| Column { name: n.clone(), ty: *t }).collect()
    }
}

/// (current name, slot) for each column visible at a point of the recipe.
type Visible = Vec<(String, usize)>;

/// Indices into `visible` that `name` denotes: one exact match, or every match
/// of a wildcard. Matching nothing is the misspelt-name error either way.
fn resolve(visible: &Visible, name: &str, line: &Line) -> Result<Vec<usize>, SpecError> {
    let hits: Vec<usize> = if has_wildcard(name) {
        (0..visible.len()).filter(|&i| glob(name, &visible[i].0)).collect()
    } else {
        visible.iter().position(|(n, _)| n == name).into_iter().collect()
    };
    if hits.is_empty() {
        let have: Vec<&str> = visible.iter().map(|(n, _)| n.as_str()).collect();
        let what = if has_wildcard(name) { "matches no column" } else { "is not a column" };
        return Err(SpecError { line: line.no, msg: format!("{name:?} {what} (columns here: {})", have.join(", ")) });
    }
    Ok(hits)
}

fn slots(visible: &Visible, name: &str, line: &Line) -> Result<Vec<usize>, SpecError> {
    Ok(resolve(visible, name, line)?.into_iter().map(|i| visible[i].1).collect())
}

pub fn compile(header: &[String], recipe: &Recipe) -> Result<Plan, SpecError> {
    let mut seen = HashSet::new();
    for h in header {
        if !seen.insert(h.as_str()) {
            return Err(SpecError { line: 0, msg: format!("the input header repeats column {h:?}") });
        }
    }
    let mut visible: Visible = header.iter().cloned().zip(0..).collect();
    let mut ops = Vec::new();
    let mut slot_count = header.len();
    // A column a step makes must be new at that step.
    let fresh = |visible: &Visible, name: &str, line: &Line| -> Result<(), SpecError> {
        if visible.iter().any(|(n, _)| n == name) {
            return Err(SpecError {
                line: line.no,
                msg: format!("{name:?} already exists: drop or rename it first, or choose another name"),
            });
        }
        Ok(())
    };
    // One column, named exactly: what a template or a split reads.
    let one = |visible: &Visible, name: &str, line: &Line| -> Result<usize, SpecError> {
        if has_wildcard(name) {
            return Err(SpecError { line: line.no, msg: format!("{name:?} is a wildcard; name one column") });
        }
        Ok(visible[resolve(visible, name, line)?[0]].1)
    };

    for line in &recipe.steps {
        let err = |msg: String| SpecError { line: line.no, msg };
        match &line.step {
            Step::Rename(pairs) => {
                for (old, new) in pairs {
                    if has_wildcard(old) {
                        return Err(err(format!("rename: {old:?} is a wildcard; rename names one column")));
                    }
                    let i = resolve(&visible, old, line)?[0];
                    if old != new && visible.iter().any(|(n, _)| n == new) {
                        return Err(err(format!("rename {old:?} to {new:?}: {new:?} already exists")));
                    }
                    visible[i].0 = new.clone();
                }
            }
            Step::Select(names) => {
                let mut next: Visible = Vec::new();
                for n in names {
                    for i in resolve(&visible, n, line)? {
                        if !next.iter().any(|(m, _)| *m == visible[i].0) {
                            next.push(visible[i].clone());
                        }
                    }
                }
                visible = next;
            }
            Step::Drop(names) => {
                for n in names {
                    let gone: Vec<String> = resolve(&visible, n, line)?.into_iter().map(|i| visible[i].0.clone()).collect();
                    visible.retain(|(m, _)| !gone.contains(m));
                }
            }
            Step::Transform(entries) => {
                let mut v = Vec::new();
                for (col, funcs) in entries {
                    for s in slots(&visible, col, line)? {
                        v.extend(funcs.iter().map(|f| (s, *f)));
                    }
                }
                ops.push((line.no, Op::Transform(v)));
            }
            Step::ReplaceValues { column, values } => ops.push((
                line.no,
                Op::ReplaceValues(
                    slots(&visible, column, line)?,
                    values.iter().map(|(k, to)| (k.clone(), has_wildcard(k), to.clone())).collect(),
                ),
            )),
            Step::ReplaceFind { column, find, with } => {
                ops.push((line.no, Op::ReplaceFind(slots(&visible, column, line)?, find.clone(), with.clone())))
            }
            Step::ReplaceRegex { column, pattern, with } => {
                let re = crate::spec::pattern(pattern).map_err(err)?;
                ops.push((line.no, Op::ReplaceRegex(slots(&visible, column, line)?, re, with.clone())))
            }
            Step::Derive(entries) => {
                let mut v = Vec::new();
                for (name, parts) in entries {
                    fresh(&visible, name, line)?;
                    let mut pieces = Vec::new();
                    for p in parts {
                        pieces.push(match p {
                            Part::Text(t) => Piece::Text(t.clone()),
                            Part::Column(c) => Piece::Slot(one(&visible, c, line)?),
                        });
                    }
                    v.push((slot_count, pieces));
                    visible.push((name.clone(), slot_count));
                    slot_count += 1;
                }
                ops.push((line.no, Op::Derive(v)));
            }
            Step::Split { column, by, into } => {
                let src = one(&visible, column, line)?;
                let mut targets = Vec::new();
                for name in into {
                    fresh(&visible, name, line)?;
                    targets.push(slot_count);
                    visible.push((name.clone(), slot_count));
                    slot_count += 1;
                }
                ops.push((line.no, Op::Split(src, by.clone(), targets)));
            }
            Step::Filter(conds) => {
                let mut v = Vec::new();
                for (col, c) in conds {
                    for i in resolve(&visible, col, line)? {
                        v.push((visible[i].1, c.clone(), visible[i].0.clone()));
                    }
                }
                ops.push((line.no, Op::Filter(v)));
            }
            Step::Cast(casts) => {
                let mut v = Vec::new();
                for (col, t) in casts {
                    for i in resolve(&visible, col, line)? {
                        v.push((visible[i].1, *t, visible[i].0.clone()));
                    }
                }
                ops.push((line.no, Op::Cast(v)));
            }
            Step::Dedupe(names) => {
                let (mut v, mut shown) = (Vec::new(), Vec::new());
                for n in names {
                    for i in resolve(&visible, n, line)? {
                        v.push(visible[i].1);
                        shown.push(visible[i].0.clone());
                    }
                }
                ops.push((line.no, Op::Dedupe(v, shown.join(", "))));
            }
        }
    }
    if visible.is_empty() {
        return Err(SpecError { line: 0, msg: "the recipe leaves no columns to write".into() });
    }

    // A slot's type: set by a cast, cleared by a later step that changes it.
    let mut typed: HashMap<usize, CastType> = HashMap::new();
    for (_, op) in &ops {
        match op {
            Op::Cast(v) => {
                for (s, t, _) in v {
                    typed.insert(*s, *t);
                }
            }
            Op::Transform(v) => v.iter().for_each(|(s, _)| {
                typed.remove(s);
            }),
            Op::ReplaceValues(s, _) | Op::ReplaceFind(s, _, _) | Op::ReplaceRegex(s, _, _) => s.iter().for_each(|s| {
                typed.remove(s);
            }),
            _ => {}
        }
    }

    let mut needed = vec![false; slot_count];
    for (_, op) in &ops {
        let touched: Vec<usize> = match op {
            Op::Transform(v) => v.iter().map(|(s, _)| *s).collect(),
            Op::ReplaceValues(s, _) | Op::ReplaceFind(s, _, _) | Op::ReplaceRegex(s, _, _) | Op::Dedupe(s, _) => {
                s.clone()
            }
            Op::Derive(v) => v
                .iter()
                .flat_map(|(_, pieces)| pieces.iter())
                .filter_map(|p| match p {
                    Piece::Slot(s) => Some(*s),
                    Piece::Text(_) => None,
                })
                .collect(),
            Op::Split(src, _, _) => vec![*src],
            Op::Filter(v) => v.iter().map(|(s, _, _)| *s).collect(),
            Op::Cast(v) => v.iter().map(|(s, _, _)| *s).collect(),
        };
        for s in touched {
            needed[s] = true;
        }
    }
    for (_, s) in &visible {
        needed[*s] = true;
    }
    Ok(Plan {
        needed,
        ops,
        output: visible.iter().map(|(_, s)| *s).collect(),
        output_types: visible.iter().map(|(_, s)| typed.get(s).copied()).collect(),
        output_names: visible.into_iter().map(|(n, _)| n).collect(),
        on_invalid: recipe.on_invalid,
    })
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Stats {
    pub rows_in: u64,
    pub rows_out: u64,
    pub dropped_filter: u64,
    pub dropped_cast: u64,
    pub dropped_dedupe: u64,
    /// One entry per row-level step, in recipe order: what `preview` prints.
    /// Column steps (`rename`, `select`, `drop`) have none; they cost nothing
    /// per row.
    pub per_step: Vec<StepCount>,
}

/// The rows that reached one recipe step, and how many it dropped.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct StepCount {
    pub step: usize,
    pub reached: u64,
    pub dropped: u64,
}

impl Stats {
    pub fn to_json(&self, elapsed_ms: u128) -> String {
        format!(
            "{{\"engine\":\"dagron-step-csv\",\"rows_in\":{},\"rows_out\":{},\"dropped\":{{\"filter\":{},\"cast\":{},\"dedupe\":{}}},\"elapsed_ms\":{}}}",
            self.rows_in, self.rows_out, self.dropped_filter, self.dropped_cast, self.dropped_dedupe, elapsed_ms
        )
    }
}

#[derive(Debug)]
pub enum RunError {
    /// A value that does not cast, under `on_invalid: fail`.
    Invalid { row: u64, column: String, value: String, ty: CastType },
    /// A stop signal arrived ([`crate::stop`]); the output must not be published.
    Stopped(i32),
    /// The input could not be read.
    Read(String),
    /// The output (or the rejects file) could not be written.
    Write(String),
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::Invalid { row, column, value, ty } => write!(f, "row {row}: {column} = {value:?} is not {ty}"),
            RunError::Stopped(sig) => write!(f, "stopped by {}", crate::stop::name(*sig)),
            RunError::Read(e) | RunError::Write(e) => write!(f, "{e}"),
        }
    }
}

/// [`run_with_rejects`] over a CSV reader into a CSV writer: what tests and
/// `preview` use.
pub fn run<R: io::Read, W: io::Write>(
    plan: &Plan,
    header: &[String],
    reader: &mut csv::Reader<R>,
    writer: &mut csv::Writer<W>,
) -> Result<Stats, RunError> {
    struct Rd<'a, R: io::Read>(&'a mut csv::Reader<R>, Vec<String>);
    impl<R: io::Read> RowSource for Rd<'_, R> {
        fn header(&self) -> &[String] {
            &self.1
        }
        fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String> {
            self.0.read_record(rec).map_err(|e| e.to_string())
        }
    }
    struct Wr<'a, W: io::Write>(&'a mut csv::Writer<W>);
    impl<W: io::Write> RowSink for Wr<'_, W> {
        fn begin(&mut self, columns: &[Column]) -> Result<(), String> {
            self.0.write_record(columns.iter().map(|c| c.name.as_str())).map_err(|e| e.to_string())
        }
        fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String> {
            self.0.write_record(cells).map_err(|e| e.to_string())
        }
        fn flush(&mut self) -> Result<(), String> {
            self.0.flush().map_err(|e| e.to_string())
        }
    }
    run_with_rejects(plan, &mut Rd(reader, header.to_vec()), &mut Wr(writer), None)
}

/// Run a plan over `source` into `out`; every dropped row also goes to
/// `rejects`, as it was read, then [`REJECT_COLUMNS`]: the step that dropped
/// it, and why.
pub fn run_with_rejects(
    plan: &Plan,
    source: &mut dyn RowSource,
    out: &mut dyn RowSink,
    mut rejects: Option<&mut dyn RowSink>,
) -> Result<Stats, RunError> {
    let header: Vec<String> = source.header().to_vec();
    let w = RunError::Write;
    out.begin(&plan.output_columns()).map_err(w)?;
    if let Some(r) = rejects.as_deref_mut() {
        let cols: Vec<Column> = header
            .iter()
            .map(String::as_str)
            .chain(REJECT_COLUMNS)
            .map(|n| Column { name: n.to_string(), ty: None })
            .collect();
        r.begin(&cols).map_err(w)?;
    }
    let mut stats = Stats::default();
    let mut rec = csv::StringRecord::new();
    let mut row: Vec<String> = vec![String::new(); plan.needed.len()];
    let loaded: Vec<usize> = (0..header.len()).filter(|i| plan.needed[*i]).collect();
    let mut seen: Vec<HashSet<Box<str>>> = plan.ops.iter().map(|_| HashSet::new()).collect();
    let mut key = String::new();
    let mut tmp = String::new();
    // The rejected row as it was read, and where it fell out.
    let mut reject = |rec: &csv::StringRecord, step: usize, why: String| -> Result<(), RunError> {
        if let Some(r) = rejects.as_deref_mut() {
            let step = step.to_string();
            r.row(&mut rec.iter().chain([step.as_str(), why.as_str()])).map_err(RunError::Write)?;
        }
        Ok(())
    };
    stats.per_step = plan.ops.iter().map(|(step, _)| StepCount { step: *step, ..StepCount::default() }).collect();

    'rows: while source.read(&mut rec).map_err(RunError::Read)? {
        // One relaxed load per row: a stop is seen at the next row, and the
        // loop never writes past it.
        if let Some(sig) = crate::stop::requested() {
            return Err(RunError::Stopped(sig));
        }
        stats.rows_in += 1;
        for &i in &loaded {
            let cell = &mut row[i];
            cell.clear();
            cell.push_str(&rec[i]);
        }
        for (k, (step, op)) in plan.ops.iter().enumerate() {
            stats.per_step[k].reached += 1;
            match op {
                Op::Transform(v) => {
                    for &(s, f) in v {
                        apply(&mut row[s], f);
                    }
                }
                Op::ReplaceValues(slots, values) => {
                    for &s in slots {
                        let cell = &mut row[s];
                        let hit = values.iter().find(|(key, wild, _)| if *wild { glob(key, cell) } else { key == cell });
                        if let Some((_, _, to)) = hit {
                            cell.clear();
                            if let Some(to) = to {
                                cell.push_str(to);
                            }
                        }
                    }
                }
                Op::ReplaceFind(slots, find, with) => {
                    for &s in slots {
                        if row[s].contains(find.as_str()) {
                            row[s] = row[s].replace(find.as_str(), with);
                        }
                    }
                }
                Op::ReplaceRegex(slots, re, with) => {
                    for &s in slots {
                        if let std::borrow::Cow::Owned(v) = re.replace_all(&row[s], with.as_str()) {
                            row[s] = v;
                        }
                    }
                }
                Op::Derive(entries) => {
                    for (slot, pieces) in entries {
                        tmp.clear();
                        for p in pieces {
                            match p {
                                Piece::Text(t) => tmp.push_str(t),
                                Piece::Slot(s) => tmp.push_str(&row[*s]),
                            }
                        }
                        std::mem::swap(&mut row[*slot], &mut tmp);
                    }
                }
                Op::Split(src, by, targets) => {
                    let value = std::mem::take(&mut row[*src]);
                    let mut parts = value.splitn(targets.len(), by.as_str());
                    for &t in targets {
                        let cell = &mut row[t];
                        cell.clear();
                        if let Some(p) = parts.next() {
                            cell.push_str(p);
                        }
                    }
                    row[*src] = value;
                }
                Op::Filter(conds) => {
                    if let Some((_, c, name)) = conds.iter().find(|(s, c, _)| !holds(&row[*s], c)) {
                        stats.dropped_filter += 1;
                        stats.per_step[k].dropped += 1;
                        reject(&rec, *step, format!("filter: {name} fails {c}"))?;
                        continue 'rows;
                    }
                }
                Op::Cast(casts) => {
                    for (s, ty, name) in casts {
                        let (s, ty) = (*s, *ty);
                        if !row[s].is_empty() && !cast_in_place(&mut row[s], ty) {
                            if plan.on_invalid == OnInvalid::Fail {
                                return Err(RunError::Invalid {
                                    row: stats.rows_in,
                                    column: name.clone(),
                                    value: row[s].clone(),
                                    ty,
                                });
                            }
                            stats.dropped_cast += 1;
                            stats.per_step[k].dropped += 1;
                            reject(&rec, *step, format!("cast: {name} is not {ty}"))?;
                            continue 'rows;
                        }
                    }
                }
                Op::Dedupe(slots, names) => {
                    let set = &mut seen[k];
                    let probe: &str = if let [s] = slots.as_slice() {
                        &row[*s]
                    } else {
                        // Each part with its length, so no cell's content can
                        // make two different keys read the same.
                        key.clear();
                        for &s in slots {
                            let _ = write!(key, "{}:", row[s].len());
                            key.push_str(&row[s]);
                        }
                        &key
                    };
                    if set.contains(probe) {
                        stats.dropped_dedupe += 1;
                        stats.per_step[k].dropped += 1;
                        reject(&rec, *step, format!("dedupe: {names} repeats an earlier row"))?;
                        continue 'rows;
                    }
                    set.insert(probe.into());
                }
            }
        }
        out.row(&mut plan.output.iter().map(|&s| row[s].as_str())).map_err(RunError::Write)?;
        stats.rows_out += 1;
    }
    // A stop that arrived with the last row still wins: the caller must not
    // rename a file the run was told to abandon.
    if let Some(sig) = crate::stop::requested() {
        return Err(RunError::Stopped(sig));
    }
    out.flush().map_err(RunError::Write)?;
    if let Some(r) = rejects {
        r.flush().map_err(RunError::Write)?;
    }
    Ok(stats)
}

fn apply(s: &mut String, f: Func) {
    match f {
        Func::Trim => {
            let t = s.trim();
            if t.len() != s.len() {
                let start = t.as_ptr() as usize - s.as_ptr() as usize;
                let end = start + t.len();
                s.truncate(end);
                s.drain(..start);
            }
        }
        Func::Lower if s.is_ascii() => s.make_ascii_lowercase(),
        Func::Lower => *s = s.to_lowercase(),
        Func::Upper if s.is_ascii() => s.make_ascii_uppercase(),
        Func::Upper => *s = s.to_uppercase(),
    }
}

/// Validate (and for int/decimal normalise) one non-empty value. False = invalid.
fn cast_in_place(s: &mut String, ty: CastType) -> bool {
    match ty {
        CastType::Int => {
            let b = s.as_bytes();
            let body = if b[0] == b'+' || b[0] == b'-' { &b[1..] } else { b };
            if body.is_empty() || !body.iter().all(u8::is_ascii_digit) {
                return false;
            }
            match s.parse::<i64>() {
                Ok(v) => {
                    s.clear();
                    let _ = write!(s, "{v}");
                    true
                }
                Err(_) => false,
            }
        }
        CastType::Float => crate::spec::is_number(s),
        CastType::Decimal(n) => match round_decimal(s, n) {
            Some(v) => {
                *s = v;
                true
            }
            None => false,
        },
        CastType::Date => is_date(s),
        CastType::Timestamp => is_timestamp(s),
    }
}

pub use crate::spec::{is_date, is_timestamp};

/// The most digits a `decimal(N)` value may have in all: what a Parquet
/// DECIMAL(18, N) holds, so a value fits whatever format it is written in.
pub const DECIMAL_DIGITS: usize = 18;

/// A decimal written with exactly `n` decimals, rounded half away from zero on
/// its digits (never through a float, which would make `1.005` `1.00`). `None`
/// for text that is not a decimal, or a result past [`DECIMAL_DIGITS`].
pub fn round_decimal(s: &str, n: u8) -> Option<String> {
    if !crate::spec::is_decimal(s) {
        return None;
    }
    let n = n as usize;
    let (negative, body) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    // The digits kept, as one number scaled by 10^n, and the first one dropped.
    let mut digits: Vec<u8> = int.bytes().chain(frac.bytes().chain(std::iter::repeat(b'0')).take(n)).map(|b| b - b'0').collect();
    if frac.as_bytes().get(n).is_some_and(|d| *d >= b'5') {
        let mut i = digits.len();
        loop {
            if i == 0 {
                digits.insert(0, 1);
                break;
            }
            i -= 1;
            if digits[i] == 9 {
                digits[i] = 0;
            } else {
                digits[i] += 1;
                break;
            }
        }
    }
    // At least one digit before the point, and no leading zeros beyond it.
    let lead = digits.iter().take(digits.len().saturating_sub(n + 1)).take_while(|d| **d == 0).count();
    digits.drain(..lead);
    if digits.len() < n + 1 {
        let pad = n + 1 - digits.len();
        digits.splice(0..0, std::iter::repeat_n(0, pad));
    }
    let significant = digits.iter().skip_while(|d| **d == 0).count();
    if significant > DECIMAL_DIGITS {
        return None;
    }
    let zero = digits.iter().all(|d| *d == 0);
    let mut out = String::with_capacity(digits.len() + 2);
    if negative && !zero {
        out.push('-');
    }
    let point = digits.len() - n;
    for (i, d) in digits.iter().enumerate() {
        if i == point {
            out.push('.');
        }
        out.push((b'0' + d) as char);
    }
    Some(out)
}

fn holds(cell: &str, cond: &Cond) -> bool {
    match cond {
        Cond::IsNull => cell.is_empty(),
        Cond::NotNull => !cell.is_empty(),
        Cond::Num(op, v) => {
            crate::spec::is_number(cell) && cell.parse::<f64>().map(|c| op.holds(&c, v)).unwrap_or(false)
        }
        Cond::Str(op, v) => op.holds(cell, v.as_str()),
        Cond::Glob { negate, pattern } => glob(pattern, cell) != *negate,
        Cond::In(vals) => vals.iter().any(|v| v == cell),
        Cond::NotIn(vals) => !vals.iter().any(|v| v == cell),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::parse;

    fn clean(recipe: &str, input: &str) -> (String, Stats) {
        let mut rd = csv::ReaderBuilder::new().from_reader(input.as_bytes());
        let header: Vec<String> = rd.headers().unwrap().iter().map(String::from).collect();
        let plan = compile(&header, &parse(recipe).unwrap()).unwrap();
        let mut wr = csv::WriterBuilder::new().terminator(csv::Terminator::Any(b'\n')).from_writer(vec![]);
        let stats = run(&plan, &header, &mut rd, &mut wr).unwrap();
        (String::from_utf8(wr.into_inner().unwrap()).unwrap(), stats)
    }

    fn compile_err(recipe: &str, header: &str) -> String {
        let header: Vec<String> = header.split(',').map(String::from).collect();
        compile(&header, &parse(recipe).unwrap()).unwrap_err().to_string()
    }

    #[test]
    fn derive_builds_columns_from_text_and_other_columns() {
        let (out, _) = clean(
            r#"
- transform: { "*": trim }
- derive:    { full_name: "{first} {last}", source: crm, tag: "{source}:{id}" }
- select:    [id, full_name, tag]
"#,
            "id,first,last\n1, Ann ,Lee\n2,Bo,\n",
        );
        // A later column may use an earlier one; an empty cell is empty text.
        assert_eq!(out, "id,full_name,tag\n1,Ann Lee,crm:1\n2,Bo ,crm:2\n");
        assert!(compile_err("- derive: { first: x }", "id,first").contains("\"first\" already exists"));
        assert!(compile_err("- derive: { x: \"{nope}\" }", "id,first").contains("\"nope\" is not a column"));
    }

    #[test]
    fn split_fills_its_columns_and_the_last_keeps_the_rest() {
        let (out, _) = clean(
            r#"
- split:  { column: name, by: " ", into: [first, rest] }
- filter: { first: not_null }
- drop:   [name]
"#,
            "id,name\n1,Ann Marie Lee\n2,Bo\n3,\n",
        );
        assert_eq!(out, "id,first,rest\n1,Ann,Marie Lee\n2,Bo,\n");
        assert!(compile_err("- split: { column: name, by: x, into: [id, b] }", "id,name").contains("\"id\" already exists"));
        assert!(compile_err("- split: { column: \"n*\", by: x, into: [a, b] }", "id,name").contains("wildcard"));
    }

    #[test]
    fn a_pattern_replaces_every_match_with_its_groups() {
        let (out, _) = clean(
            r#"
- replace: { column: phone, pattern: '[^0-9+]', with: "" }
- replace: { column: day, pattern: '^(\d{2})/(\d{2})/(\d{4})$', with: "${3}-${2}-${1}" }
- cast:    { day: date }
"#,
            "phone,day\n+44 (7769) 874-809,18/11/2026\n12 34,2026-11-18\n",
        );
        assert_eq!(out, "phone,day\n+447769874809,2026-11-18\n1234,2026-11-18\n");
    }

    #[test]
    fn timestamps_cast_and_keep_their_text() {
        let (out, st) = clean(
            "- cast: { ts: timestamp }",
            "ts,n\n2026-11-18T09:30:00Z,1\n2026-11-18 09:30,2\n2026-11-18T25:00,3\n,4\n",
        );
        // An empty cell passes, as for every cast.
        assert_eq!(out, "ts,n\n2026-11-18T09:30:00Z,1\n2026-11-18 09:30,2\n,4\n");
        assert_eq!(st.dropped_cast, 1);
    }

    #[test]
    fn decimals_round_on_their_digits_half_away_from_zero() {
        let r = |s: &str, n: u8| round_decimal(s, n);
        assert_eq!(r("1.005", 2).as_deref(), Some("1.01"), "a float would make this 1.00");
        assert_eq!(r("2.675", 2).as_deref(), Some("2.68"));
        assert_eq!(r("-2.675", 2).as_deref(), Some("-2.68"));
        assert_eq!(r("1.004", 2).as_deref(), Some("1.00"));
        assert_eq!(r("9.995", 2).as_deref(), Some("10.00"));
        assert_eq!(r("99.5", 0).as_deref(), Some("100"));
        assert_eq!(r(".5", 2).as_deref(), Some("0.50"));
        assert_eq!(r("+007.1", 1).as_deref(), Some("7.1"));
        assert_eq!(r("12", 3).as_deref(), Some("12.000"));
        assert_eq!(r("-0.001", 2).as_deref(), Some("0.00"), "no negative zero");
        assert_eq!(r("1234567890123456.78", 2).as_deref(), Some("1234567890123456.78"), "18 digits");
        assert_eq!(r("12345678901234567.89", 2), None, "19 digits do not fit DECIMAL(18, 2)");
        assert_eq!(r("999999999999999999.5", 0), None, "the carry makes 19");
        assert_eq!(r("1e5", 2), None);
        assert_eq!(r("", 2), None);
    }

    #[test]
    fn a_composite_dedupe_key_cannot_be_forged_by_its_cells() {
        // "a\u{1f}" + "b" and "a" + "\u{1f}b" joined by a separator read the same.
        let input = "x,y\n\"a\u{1f}\",b\na,\"\u{1f}b\"\n";
        let (out, st) = clean("- dedupe: [x, y]", input);
        assert_eq!(st.dropped_dedupe, 0, "{out}");
    }

    #[test]
    fn rejected_rows_go_out_as_read_with_the_step_and_why() {
        let input = "id,Email,amount\n 1 ,A@X.IO,5\n2,,3\n3,c@x.io,N/A\n1,a@x.io,7\n4,d@x.io,-2\n";
        let recipe = r#"
- rename:    { Email: email }
- transform: { "*": trim, email: lower }
- filter:    { email: not_null }
- cast:      { id: int, amount: decimal(2) }
- filter:    { amount: ">= 0" }
- dedupe:    [id]
"#;
        let mut src = crate::formats::CsvSource::new(input.as_bytes(), "in", b',', true, None).unwrap();
        let plan = compile(src.header(), &parse(recipe).unwrap()).unwrap();
        let mut wr = crate::formats::CsvSink::new(vec![], b',');
        let mut rj = crate::formats::CsvSink::new(vec![], b',');
        let st = run_with_rejects(&plan, &mut src, &mut wr, Some(&mut rj)).unwrap();
        assert_eq!(String::from_utf8(wr.into_inner().unwrap()).unwrap(), "id,email,amount\n1,a@x.io,5.00\n");
        // Each row as it was read (the input's names, its padding), then where
        // and why: the name a step knows the column by, the rule as written.
        assert_eq!(
            String::from_utf8(rj.into_inner().unwrap()).unwrap(),
            "id,Email,amount,_rejected_at_step,_rejected_because\n\
             2,,3,3,filter: email fails not_null\n\
             3,c@x.io,N/A,4,cast: amount is not decimal(2)\n\
             1,a@x.io,7,6,dedupe: id repeats an earlier row\n\
             4,d@x.io,-2,5,filter: amount fails >= 0\n"
        );
        assert_eq!(st.rows_in, 5);
        assert_eq!(st.dropped_filter + st.dropped_cast + st.dropped_dedupe, 4);
    }

    #[test]
    fn cleans_a_small_orders_file() {
        let input = "id,Email,amount,d,notes\n 007 , A@X.COM ,1.5,2024-02-29,\"x\ny\"\n7,b@x,2,2024-01-01,\n,c@x,3,2024-01-01,\n8,d@x,-1,2024-01-01,\n9,e@x,N/A,2024-01-01,\n10,f@x,4,2023-02-29,\n";
        let (out, st) = clean(
            r#"
- rename:    { Email: email }
- select:    [id, email, amount, d]
- transform: { "*": trim, email: lower }
- filter:    { id: not_null, email: not_null }
- cast:      { id: int, amount: decimal(2), d: date }
- filter:    { amount: ">= 0" }
- dedupe:    [id]
"#,
            input,
        );
        assert_eq!(out, "id,email,amount,d\n7,a@x.com,1.50,2024-02-29\n");
        // empty id fails the first filter; N/A and 2023-02-29 fail their casts;
        // -1 fails the second filter; the second 7 is a duplicate.
        assert_eq!(
            (st.rows_in, st.rows_out, st.dropped_filter, st.dropped_cast, st.dropped_dedupe),
            (6, 1, 2, 2, 1)
        );
        // Steps 1-2 (rename, select) cost nothing per row and have no entry.
        let per: Vec<(usize, u64, u64)> = st.per_step.iter().map(|c| (c.step, c.reached, c.dropped)).collect();
        assert_eq!(per, vec![(3, 6, 0), (4, 6, 1), (5, 5, 2), (6, 3, 1), (7, 2, 1)]);
    }

    #[test]
    fn unknown_columns_and_wildcards_that_match_nothing_are_refused_with_the_step() {
        let header: Vec<String> = ["a", "b"].iter().map(|s| s.to_string()).collect();
        let e = compile(&header, &parse("- select: [a]\n- transform: { b: trim }").unwrap()).unwrap_err();
        assert_eq!(e.line, 2);
        assert!(e.msg.contains("\"b\" is not a column") && e.msg.contains("columns here: a"), "{}", e.msg);
        let e = compile(&header, &parse("- dedupe: [\"x_*\"]").unwrap()).unwrap_err();
        assert!(e.msg.contains("matches no column"), "{}", e.msg);
        assert!(compile(&header, &parse("- rename: { a: b }").unwrap()).unwrap_err().msg.contains("already exists"));
        let p = compile(&header, &parse("- rename: { a: z }\n- select: [z]").unwrap()).unwrap();
        assert_eq!(p.needed, vec![true, false], "b is never loaded");
        assert_eq!(p.output_names, vec!["z"]);
    }

    #[test]
    fn wildcard_columns_select_and_drop() {
        let (out, _) = clean("- select: [id, \"addr_*\"]\n- drop: [\"*_2\"]", "addr_1,id,x,addr_2\na,1,x,b\n");
        assert_eq!(out, "id,addr_1\n1,a\n");
    }

    #[test]
    fn replace_and_filter_forms() {
        let (out, st) = clean(
            r#"
- transform: { "*": trim }
- replace:   { column: s, values: { "": active, "cancel*": deleted } }
- replace:   { column: amt, find: ",", with: "" }
- replace:   { column: amt, values: { "N/A": null } }
- filter:    { s: { in: [active, trial] }, n: "!= x", e: "*@example.com" }
- filter:    { amt: not_null }
"#,
            "s,n,amt,e\n ,\"a, b\",\"1,234\",j@example.com\ntrial,x,1,k@example.com\ncancelled,y,2,l@example.com\nactive,z,N/A,m@example.com\nactive,z,3,m@test\n",
        );
        assert_eq!(out, "s,n,amt,e\nactive,\"a, b\",1234,j@example.com\n");
        assert_eq!(st.dropped_filter, 4);
    }

    #[test]
    fn dates_and_numbers() {
        assert!(is_date("2024-02-29") && !is_date("2023-02-29") && !is_date("2024-13-01"));
        assert!(!is_date("2024/01/05") && !is_date("20240105") && !is_date("2021-00-10"));
        let mut s = "-0007".to_string();
        assert!(cast_in_place(&mut s, CastType::Int) && s == "-7");
        let mut s = "99999999999999999999".to_string();
        assert!(!cast_in_place(&mut s, CastType::Int));
        let mut s = "2.345".to_string();
        assert!(cast_in_place(&mut s, CastType::Decimal(1)) && s == "2.3");
        assert!(holds("1e3", &Cond::Num(crate::spec::CmpOp::Gt, 999.0)));
        assert!(!holds("abc", &Cond::Num(crate::spec::CmpOp::Ne, 0.0)));
    }
}
