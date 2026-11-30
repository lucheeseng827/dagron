//! dagron-recipe: the declarative cleaning language, parsed and checked.
//!
//! The language `dagron-step-csv` runs, as a library of its own so that the
//! engine, dagron-api and dagron-gitops refuse a malformed recipe with the
//! step's exact rules when a workflow is saved, synced or run, rather than an
//! approximation of them. Parsing only: no rows, no I/O. Compiling a recipe
//! against a header and running it is the step's (`dagron_step_csv::engine`).
//!
//! The recipe: YAML, an ordered list of steps, each a one-key mapping.
//!
//! ```yaml
//! version: 1                        # the recipe language; optional, 1 is the only one so far
//! on_invalid: drop                  # drop (default) | fail: what a value that does not cast does
//! steps:
//!   - rename:    { Email: email }
//!   - select:    [id, email, "addr_*"]           # names or wildcards, in this order
//!   - drop:      [notes, "tmp_*"]
//!   - transform: { "*": trim, email: lower, country: [trim, upper] }
//!   - replace:   { column: amount, values: { "N/A": null, "n/a*": null } }   # whole value; null = empty
//!   - replace:   { column: amount, find: ",", with: "" }                       # every occurrence
//!   - filter:    { id: not_null, email: "*@*", amount: ">= 0", status: "!= deleted" }
//!   - filter:    { country: { in: [US, GB] }, notes: null }
//!   - replace:   { column: phone, pattern: "[^0-9+]", with: "" }             # a regex, every match
//!   - cast:      { id: int, amount: decimal(2), signup_date: date }          # also: float, timestamp
//!   - derive:    { full_name: "{first} {last}", source: crm }                 # new columns
//!   - split:     { column: full_name, by: " ", into: [first, last] }         # new columns
//!   - dedupe:    [id]                                                        # keep the first
//! ```
//!
//! Wildcards: `*` is any run of characters, `?` exactly one. In a column
//! position they match the column names visible at that step (a pattern that
//! matches none is an error, like a misspelt name); in a value position they
//! match the cell. A recipe may also be just the list of steps.
//!
//! Filter conditions (every key of one `filter` must hold; a wildcard key must
//! hold for every column it matches):
//!
//! | condition                 | keeps the row when the cell…                          |
//! |---------------------------|-------------------------------------------------------|
//! | `null` / `not_null`       | is empty / is not empty                               |
//! | `"*@example.com"`         | matches the wildcard (a plain string: equals it)      |
//! | `">= 0"` (`== != < <= > >=`) | compares; numerically when the operand is a number, and then a cell that is not a number fails |
//! | `"!= deleted"`, `"!= *@test"` | string comparison; `==`/`!=` with a wildcard match it |
//! | `{ in: [..] }`, `{ not_in: [..] }` | is / is not one of the strings                 |
//! | a YAML number, e.g. `0`   | is numerically equal                                  |

pub use regex::Regex;
use serde_yaml::Value;
use std::fmt;

/// The recipe language as a JSON Schema (draft 2020-12), for an editor's
/// completion and for the console's step reference: `dagron-step-csv schema`
/// prints it and dagron-api serves it. [`parse`] is the authority; the schema
/// is held to it by `tests/schema.rs`, which runs both over a corpus.
pub const SCHEMA: &str = include_str!("../schema/recipe.v1.json");

/// The names the step and dagron must agree on, held in one place: dagron
/// refuses what is not here when a workflow is saved, and the step refuses
/// the same as it starts, so the two cannot drift apart. What each option's
/// value may be, and which format takes it, is the step's to check.
pub mod contract {
    /// The variables the step reads when it is not given `with:`. A step task
    /// is configured by its `with:` alone, so a task setting one is refused.
    pub const ENV: &[&str] = &[
        "CSV_INPUT",
        "CSV_INPUT_FORMAT",
        "CSV_INPUT_OPTIONS",
        "CSV_OUTPUT",
        "CSV_OUTPUT_FORMAT",
        "CSV_OUTPUT_OPTIONS",
        "CSV_RECIPE",
        "CSV_RECIPE_FILE",
        "CSV_REJECTS",
    ];
    /// What `format:` may say, in any case.
    pub const FORMATS: &[&str] = &["csv", "tsv", "ndjson", "jsonl", "json-lines", "jsonlines", "parquet"];
    /// The keys of an input given as a mapping: its location, its format, and
    /// the options some format takes.
    pub const INPUT_OPTIONS: &[&str] = &["url", "format", "delimiter", "header", "columns", "encoding", "unknown", "sample"];
    /// The keys of an output (or rejects) given as a mapping.
    pub const OUTPUT_OPTIONS: &[&str] = &["url", "format", "delimiter", "row_group_rows", "null_as"];
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CastType {
    /// `[+-]?[0-9]+` within i64; written back canonically (`007` -> `7`).
    Int,
    /// A plain or exponent number; validated, the text is kept as it is.
    Float,
    /// `[+-]?(digits[.digits]|.digits)`, written back with exactly N decimals.
    Decimal(u8),
    /// `YYYY-MM-DD` and a real calendar day; the text is kept as it is.
    Date,
    /// An ISO 8601 / RFC 3339 date and time (see [`is_timestamp`]); the text is
    /// kept as it is.
    Timestamp,
}

impl fmt::Display for CastType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CastType::Int => f.write_str("int"),
            CastType::Float => f.write_str("float"),
            CastType::Decimal(n) => write!(f, "decimal({n})"),
            CastType::Date => f.write_str("date"),
            CastType::Timestamp => f.write_str("timestamp"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    pub fn holds<T: PartialOrd + ?Sized>(self, a: &T, b: &T) -> bool {
        match self {
            CmpOp::Eq => a == b,
            CmpOp::Ne => a != b,
            CmpOp::Lt => a < b,
            CmpOp::Le => a <= b,
            CmpOp::Gt => a > b,
            CmpOp::Ge => a >= b,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Func {
    Trim,
    Lower,
    Upper,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Cond {
    IsNull,
    NotNull,
    /// The cell must itself be a number; one that is not fails.
    Num(CmpOp, f64),
    Str(CmpOp, String),
    /// `==`/`!=` (or a bare value) with a wildcard in it.
    Glob { negate: bool, pattern: String },
    In(Vec<String>),
    NotIn(Vec<String>),
}

impl fmt::Display for Cond {
    /// The condition as a recipe writes it, for the reason a row was rejected.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let op = |o: &CmpOp| match o {
            CmpOp::Eq => "==",
            CmpOp::Ne => "!=",
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
        };
        match self {
            Cond::IsNull => f.write_str("null"),
            Cond::NotNull => f.write_str("not_null"),
            Cond::Num(o, v) => write!(f, "{} {v}", op(o)),
            Cond::Str(CmpOp::Eq, v) => f.write_str(v),
            Cond::Str(o, v) => write!(f, "{} {v}", op(o)),
            Cond::Glob { negate: false, pattern } => f.write_str(pattern),
            Cond::Glob { negate: true, pattern } => write!(f, "!= {pattern}"),
            Cond::In(v) => write!(f, "in [{}]", v.join(", ")),
            Cond::NotIn(v) => write!(f, "not_in [{}]", v.join(", ")),
        }
    }
}

/// One piece of a `derive` template: literal text, or a `{column}` reference.
#[derive(Debug, Clone, PartialEq)]
pub enum Part {
    Text(String),
    Column(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Rename(Vec<(String, String)>),
    Select(Vec<String>),
    Drop(Vec<String>),
    Transform(Vec<(String, Vec<Func>)>),
    /// Whole-value replacement: the first key that equals (or, with a wildcard,
    /// matches) the cell wins. `None` is null: the cell becomes empty.
    ReplaceValues { column: String, values: Vec<(String, Option<String>)> },
    /// Substring replacement, every occurrence.
    ReplaceFind { column: String, find: String, with: String },
    /// Regex replacement, every match; `with` may name the pattern's groups
    /// (`$1`, `${name}`). The pattern is checked here and compiled by
    /// [`pattern`] wherever it runs.
    ReplaceRegex { column: String, pattern: String, with: String },
    /// New columns, each from a template of text and `{column}` references, in
    /// order: a later one may use an earlier one.
    Derive(Vec<(String, Vec<Part>)>),
    /// One column split on a literal separator into new columns; the last takes
    /// the rest of the value, and a value with fewer parts leaves the rest empty.
    Split { column: String, by: String, into: Vec<String> },
    Filter(Vec<(String, Cond)>),
    Cast(Vec<(String, CastType)>),
    Dedupe(Vec<String>),
}

impl Step {
    /// One line saying what the step does, for `preview`.
    pub fn describe(&self) -> String {
        let cols = |v: Vec<&str>| v.join(", ");
        match self {
            Step::Rename(p) => format!("rename {}", cols(p.iter().map(|(a, _)| a.as_str()).collect())),
            Step::Select(n) => format!("select {} column{}", n.len(), if n.len() == 1 { "" } else { "s" }),
            Step::Drop(n) => format!("drop {}", cols(n.iter().map(String::as_str).collect())),
            Step::Transform(e) => format!("transform {}", cols(e.iter().map(|(c, _)| c.as_str()).collect())),
            Step::ReplaceValues { column, .. }
            | Step::ReplaceFind { column, .. }
            | Step::ReplaceRegex { column, .. } => format!("replace {column}"),
            Step::Derive(d) => format!("derive {}", cols(d.iter().map(|(c, _)| c.as_str()).collect())),
            Step::Split { column, .. } => format!("split {column}"),
            Step::Filter(c) => format!("filter {}", cols(c.iter().map(|(c, _)| c.as_str()).collect())),
            Step::Cast(c) => format!("cast {}", cols(c.iter().map(|(c, _)| c.as_str()).collect())),
            Step::Dedupe(n) => format!("dedupe {}", cols(n.iter().map(String::as_str).collect())),
        }
    }
}

/// A step and its 1-based position in `steps`, so later errors can name it.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    pub no: usize,
    pub step: Step,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OnInvalid {
    Drop,
    Fail,
}

/// The recipe language this step reads. A recipe may say which it was
/// written for (`version:`); one written for another is refused before
/// anything runs, rather than read by rules it was not written to.
pub const RECIPE_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq)]
pub struct Recipe {
    pub version: u64,
    pub on_invalid: OnInvalid,
    pub steps: Vec<Line>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpecError {
    /// The 1-based step, or 0 for the recipe as a whole.
    pub line: usize,
    pub msg: String,
}

impl fmt::Display for SpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.line == 0 {
            write!(f, "{}", self.msg)
        } else {
            write!(f, "step {}: {}", self.line, self.msg)
        }
    }
}

const STEPS: &str = "rename select drop transform replace filter cast derive split dedupe";

/// Whether `name` is a step of the language (`dedupe`, not `dedup`).
pub fn is_step(name: &str) -> bool {
    STEPS.split(' ').any(|s| s == name)
}

pub fn parse(text: &str) -> Result<Recipe, SpecError> {
    let doc: Value =
        serde_yaml::from_str(text).map_err(|e| SpecError { line: 0, msg: format!("is not YAML: {e}") })?;
    parse_value(doc)
}

/// [`parse`], for a recipe that is already a YAML value: one written as
/// structure in a workflow (`with: { recipe: … }`) rather than as text.
pub fn parse_value(doc: Value) -> Result<Recipe, SpecError> {
    let top = |msg: String| SpecError { line: 0, msg };
    let (version, on_invalid, steps) = match doc {
        Value::Sequence(steps) => (RECIPE_VERSION, OnInvalid::Drop, steps),
        Value::Mapping(mut m) => {
            for k in m.keys() {
                let k = k.as_str().unwrap_or("");
                if k != "steps" && k != "on_invalid" && k != "version" {
                    return Err(top(format!("unknown key {k:?} (version, on_invalid, steps)")));
                }
            }
            let version = match m.remove("version") {
                None => RECIPE_VERSION,
                Some(v) => match v.as_u64() {
                    Some(n) if n == RECIPE_VERSION => n,
                    _ => {
                        return Err(top(format!(
                            "version {} is not one this step reads (it reads version {RECIPE_VERSION}); \
                             use a dagron-step-csv that does, or write the recipe for version {RECIPE_VERSION}",
                            show(&v)
                        )))
                    }
                },
            };
            let on_invalid = match m.remove("on_invalid") {
                None => OnInvalid::Drop,
                Some(v) => match v.as_str() {
                    Some("drop") => OnInvalid::Drop,
                    Some("fail") => OnInvalid::Fail,
                    _ => return Err(top(format!("on_invalid is drop or fail, not {}", show(&v)))),
                },
            };
            match m.remove("steps") {
                Some(Value::Sequence(s)) => (version, on_invalid, s),
                _ => return Err(top("`steps` must be a list".into())),
            }
        }
        _ => return Err(top("the recipe is a list of steps, or a mapping with `steps:`".into())),
    };
    if steps.is_empty() {
        return Err(top("the recipe has no steps".into()));
    }
    let mut out = Vec::new();
    let mut patterns = 0;
    for (i, s) in steps.into_iter().enumerate() {
        let no = i + 1;
        // Each compiles a regex (up to 1 MiB), on every save and check as well
        // as every run: a bound on what one recipe can ask of that.
        let is_pattern = s.get("replace").and_then(Value::as_mapping).is_some_and(|r| r.contains_key("pattern"));
        if is_pattern {
            patterns += 1;
            if patterns > MAX_PATTERNS {
                return Err(SpecError {
                    line: no,
                    msg: format!("replace: a recipe holds at most {MAX_PATTERNS} `pattern` replacements (each compiles a regex)"),
                });
            }
        }
        let step = parse_step(s).map_err(|msg| SpecError { line: no, msg })?;
        out.push(Line { no, step });
    }
    Ok(Recipe { version, on_invalid, steps: out })
}

fn parse_step(v: Value) -> Result<Step, String> {
    let Value::Mapping(m) = v else {
        return Err(format!("a step is a one-key mapping ({STEPS}), not {}", show(&v)));
    };
    if m.len() != 1 {
        return Err(format!("a step has exactly one key ({STEPS})"));
    }
    let (k, arg) = m.into_iter().next().expect("one key");
    let op = k.as_str().unwrap_or("").to_string();
    let ctx = |e: String| format!("{op}: {e}");
    match op.as_str() {
        "rename" => {
            let mut out = Vec::new();
            for (old, new) in mapping(arg).map_err(ctx)? {
                let new = scalar(&new).ok_or_else(|| ctx(format!("the new name for {old:?} is not a string")))?;
                out.push((old, new));
            }
            Ok(Step::Rename(out))
        }
        "select" => Ok(Step::Select(names(arg).map_err(ctx)?)),
        "drop" => Ok(Step::Drop(names(arg).map_err(ctx)?)),
        "dedupe" => Ok(Step::Dedupe(names(arg).map_err(ctx)?)),
        "transform" => {
            let mut out = Vec::new();
            for (col, fns) in mapping(arg).map_err(ctx)? {
                let list = match fns {
                    Value::Sequence(s) => s,
                    other => vec![other],
                };
                let mut funcs = Vec::new();
                for f in &list {
                    funcs.push(match f.as_str() {
                        Some("trim") => Func::Trim,
                        Some("lower") => Func::Lower,
                        Some("upper") => Func::Upper,
                        _ => return Err(ctx(format!("{}: unknown function {} (trim lower upper)", col, show(f)))),
                    });
                }
                if funcs.is_empty() {
                    return Err(ctx(format!("{col}: names no function")));
                }
                out.push((col, funcs));
            }
            Ok(Step::Transform(out))
        }
        "replace" => {
            let mut m = match arg {
                Value::Mapping(m) => m,
                other => return Err(ctx(format!("expects {{ column, values }} or {{ column, find, with }}, not {}", show(&other)))),
            };
            let column = m
                .remove("column")
                .as_ref()
                .and_then(scalar)
                .ok_or_else(|| ctx("needs `column`".into()))?;
            if let Some(pat) = m.remove("pattern") {
                let pat = scalar(&pat).filter(|p| !p.is_empty()).ok_or_else(|| ctx("`pattern` is a non-empty regex".into()))?;
                let with = match m.remove("with") {
                    Some(Value::Null) => String::new(),
                    Some(v) => scalar(&v).ok_or_else(|| ctx("`with` is a string or null".into()))?,
                    None => return Err(ctx("`pattern` needs a `with` (\"\" removes the matches)".into())),
                };
                if !m.is_empty() {
                    return Err(ctx("`pattern` is a form of its own (column, pattern, with)".into()));
                }
                checked_pattern(&pat, &with).map_err(ctx)?;
                return Ok(Step::ReplaceRegex { column, pattern: pat, with });
            }
            if let Some(values) = m.remove("values") {
                if !m.is_empty() {
                    return Err(ctx("`values` and `find`/`with` are two forms; use one".into()));
                }
                let mut pairs = Vec::new();
                for (from, to) in mapping(values).map_err(ctx)? {
                    let to = match to {
                        Value::Null => None,
                        v => Some(scalar(&v).ok_or_else(|| ctx(format!("{from:?}: replace with a string or null")))?),
                    };
                    pairs.push((from, to));
                }
                Ok(Step::ReplaceValues { column, values: pairs })
            } else {
                let find = m.remove("find").as_ref().and_then(scalar).filter(|f| !f.is_empty());
                let with = m.remove("with").as_ref().map(|v| if v.is_null() { Some(String::new()) } else { scalar(v) });
                if !m.is_empty() {
                    return Err(ctx("unknown key (column, values | find, with | pattern, with)".into()));
                }
                match (find, with) {
                    (Some(find), Some(Some(with))) => Ok(Step::ReplaceFind { column, find, with }),
                    _ => Err(ctx("needs `values`, a non-empty `find` and a `with`, or a `pattern` and a `with`".into())),
                }
            }
        }
        "filter" => {
            let mut conds = Vec::new();
            for (col, c) in mapping(arg).map_err(ctx)? {
                conds.push((col.clone(), cond(&c).map_err(|e| ctx(format!("{col}: {e}")))?));
            }
            Ok(Step::Filter(conds))
        }
        "cast" => {
            let mut out = Vec::new();
            for (col, ty) in mapping(arg).map_err(ctx)? {
                let ty = scalar(&ty).unwrap_or_default();
                out.push((col.clone(), cast_type(&ty).map_err(|e| ctx(format!("{col}: {e}")))?));
            }
            Ok(Step::Cast(out))
        }
        "derive" => {
            let mut out = Vec::new();
            for (col, t) in mapping(arg).map_err(ctx)? {
                let text = scalar(&t).ok_or_else(|| ctx(format!("{col}: a template is text, such as \"{{first}} {{last}}\"")))?;
                out.push((col.clone(), template(&text).map_err(|e| ctx(format!("{col}: {e}")))?));
            }
            Ok(Step::Derive(out))
        }
        "split" => {
            let mut m = match arg {
                Value::Mapping(m) => m,
                other => return Err(ctx(format!("expects {{ column, by, into }}, not {}", show(&other)))),
            };
            let column = m.remove("column").as_ref().and_then(scalar).ok_or_else(|| ctx("needs `column`".into()))?;
            let by = m
                .remove("by")
                .as_ref()
                .and_then(scalar)
                .filter(|b| !b.is_empty())
                .ok_or_else(|| ctx("needs `by`, the separator: non-empty text".into()))?;
            let into = names(m.remove("into").ok_or_else(|| ctx("needs `into`, the new columns".into()))?)
                .map_err(|e| ctx(format!("into: {e}")))?;
            if into.len() < 2 {
                return Err(ctx("`into` names at least two columns".into()));
            }
            if let Some(k) = m.keys().next() {
                return Err(ctx(format!("unknown key {} (column, by, into)", show(k))));
            }
            Ok(Step::Split { column, by, into })
        }
        "" => Err(format!("a step's key is a name ({STEPS})")),
        other => Err(format!("unknown step {other:?} ({STEPS})")),
    }
}

/// A YAML scalar as the text it denotes. Floats are refused rather than
/// re-printed: `1.0` would come back as `1`, which is not what was written.
fn scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) if !n.is_f64() => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn show(v: &Value) -> String {
    serde_yaml::to_string(v).map(|s| s.trim().to_string()).unwrap_or_else(|_| "?".into())
}

fn mapping(v: Value) -> Result<Vec<(String, Value)>, String> {
    let Value::Mapping(m) = v else { return Err(format!("expects a mapping, not {}", show(&v))) };
    if m.is_empty() {
        return Err("the mapping is empty".into());
    }
    m.into_iter()
        .map(|(k, v)| scalar(&k).map(|k| (k, v)).ok_or_else(|| format!("key {} is not a name", show(&k))))
        .collect()
}

fn names(v: Value) -> Result<Vec<String>, String> {
    let list = match v {
        Value::Sequence(s) => s,
        other => vec![other],
    };
    let out: Vec<String> =
        list.iter().map(|n| scalar(n).ok_or_else(|| format!("{} is not a column name", show(n)))).collect::<Result<_, _>>()?;
    if out.is_empty() {
        return Err("names no columns".into());
    }
    Ok(out)
}

/// The most `replace: { pattern }` steps one recipe may hold.
pub const MAX_PATTERNS: usize = 64;

/// A `replace` pattern, compiled as everything that runs one compiles it: the
/// `regex` crate's syntax, its compiled program held to 1 MiB.
pub fn pattern(p: &str) -> Result<regex::Regex, String> {
    regex::RegexBuilder::new(p)
        .size_limit(1 << 20)
        .dfa_size_limit(1 << 20)
        .build()
        .map_err(|e| format!("`pattern` {p:?} is not a regex this step runs: {e}"))
}

/// [`pattern`] then [`check_groups`], remembered. A recipe is checked wherever
/// a workflow is saved, synced or expanded, once for each step task a fan-out
/// makes, and compiling the same regex each time is the cost of that. Only the
/// verdict is kept, never the compiled regex, and only for patterns of up to
/// 1 KiB, so what is remembered stays small; others are compiled each time.
fn checked_pattern(p: &str, with: &str) -> Result<(), String> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    type Seen = Mutex<HashMap<(String, String), Result<(), String>>>;
    static SEEN: OnceLock<Seen> = OnceLock::new();
    const MOST: usize = 1024;
    if p.len() + with.len() > 1024 {
        return pattern(p).and_then(|re| check_groups(&re, with));
    }
    let seen = SEEN.get_or_init(Default::default);
    let key = (p.to_string(), with.to_string());
    if let Some(verdict) = seen.lock().ok().and_then(|m| m.get(&key).cloned()) {
        return verdict;
    }
    let verdict = pattern(p).and_then(|re| check_groups(&re, with));
    if let Ok(mut m) = seen.lock() {
        if m.len() >= MOST {
            m.clear();
        }
        m.insert(key, verdict.clone());
    }
    verdict
}

/// Every group `with` names is one the pattern has: `$1a` names a group
/// `1a`, which would quietly be empty (`${1}a` is group 1, then `a`).
fn check_groups(re: &regex::Regex, with: &str) -> Result<(), String> {
    let names: Vec<&str> = re.capture_names().flatten().collect();
    let b = with.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'$' {
            i += 1;
            continue;
        }
        if b.get(i + 1) == Some(&b'$') {
            i += 2;
            continue;
        }
        let (name, next) = if b.get(i + 1) == Some(&b'{') {
            match with[i + 2..].find('}') {
                Some(end) => (&with[i + 2..i + 2 + end], i + 3 + end),
                None => return Err(format!("`with` has an unclosed ${{ at {}", i)),
            }
        } else {
            let end = with[i + 1..]
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .map_or(with.len(), |e| i + 1 + e);
            (&with[i + 1..end], end)
        };
        if name.is_empty() {
            return Err("`with` has a `$` naming no group (write $$ for a dollar sign)".into());
        }
        let known = match name.parse::<usize>() {
            Ok(n) => n < re.captures_len(),
            Err(_) => names.contains(&name),
        };
        if !known {
            return Err(format!(
                "`with` names group {name:?}, which the pattern does not have (write ${{1}}a for group 1 then \"a\")"
            ));
        }
        i = next;
    }
    Ok(())
}

/// A `derive` template: text with `{column}` references. Braces only open and
/// close a reference; a reference names one column, no wildcard.
fn template(t: &str) -> Result<Vec<Part>, String> {
    let mut out = Vec::new();
    let mut text = String::new();
    let mut rest = t;
    while let Some(i) = rest.find(['{', '}']) {
        if rest.as_bytes()[i] == b'}' {
            return Err(format!("{t:?} closes a brace it did not open"));
        }
        text.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        if after.starts_with('{') {
            return Err(format!("{t:?} holds a `{{{{ … }}}}` parameter dagron did not fill"));
        }
        let end = after.find('}').ok_or_else(|| format!("{t:?} opens a brace it does not close"))?;
        let name = &after[..end];
        if name.is_empty() || name.contains('{') {
            return Err(format!("{t:?}: `{{…}}` names a column"));
        }
        if has_wildcard(name) {
            return Err(format!("{t:?}: {{{name}}} is a wildcard; a reference names one column"));
        }
        if !text.is_empty() {
            out.push(Part::Text(std::mem::take(&mut text)));
        }
        out.push(Part::Column(name.to_string()));
        rest = &after[end + 1..];
    }
    text.push_str(rest);
    if !text.is_empty() {
        out.push(Part::Text(text));
    }
    Ok(out)
}

fn cast_type(ty: &str) -> Result<CastType, String> {
    match ty {
        "int" => Ok(CastType::Int),
        "float" => Ok(CastType::Float),
        "date" => Ok(CastType::Date),
        "timestamp" => Ok(CastType::Timestamp),
        _ => ty
            .strip_prefix("decimal(")
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|s| s.parse::<u8>().ok())
            .filter(|n| *n <= 18)
            .map(CastType::Decimal)
            .ok_or_else(|| format!("unknown type {ty:?} (int float date timestamp decimal(0..18))")),
    }
}

pub fn has_wildcard(s: &str) -> bool {
    s.contains(['*', '?'])
}

fn cond(v: &Value) -> Result<Cond, String> {
    match v {
        Value::Null => Ok(Cond::IsNull),
        Value::Number(n) => Ok(Cond::Num(CmpOp::Eq, n.as_f64().ok_or("not a number")?)),
        Value::Mapping(m) if m.len() == 1 => {
            let (k, list) = m.iter().next().expect("one key");
            let vals = match list {
                Value::Sequence(s) => s.iter().map(scalar).collect::<Option<Vec<_>>>(),
                other => scalar(other).map(|s| vec![s]),
            }
            .filter(|v| !v.is_empty())
            .ok_or("in / not_in take a list of strings")?;
            match k.as_str() {
                Some("in") => Ok(Cond::In(vals)),
                Some("not_in") => Ok(Cond::NotIn(vals)),
                _ => Err(format!("unknown condition {} (in, not_in)", show(k))),
            }
        }
        Value::String(s) => {
            let s = s.trim();
            if s == "not_null" {
                return Ok(Cond::NotNull);
            }
            let ops = [(">=", CmpOp::Ge), ("<=", CmpOp::Le), ("==", CmpOp::Eq), ("!=", CmpOp::Ne), (">", CmpOp::Gt), ("<", CmpOp::Lt)];
            let Some((op, rest)) = ops.iter().find_map(|(t, op)| s.strip_prefix(t).map(|r| (*op, r.trim()))) else {
                // A bare value: equality, or a wildcard match.
                return Ok(if has_wildcard(s) {
                    Cond::Glob { negate: false, pattern: s.to_string() }
                } else {
                    Cond::Str(CmpOp::Eq, s.to_string())
                });
            };
            if rest.is_empty() {
                return Err(format!("{s:?} compares to nothing"));
            }
            if rest == "null" && matches!(op, CmpOp::Eq | CmpOp::Ne) {
                return Ok(if op == CmpOp::Eq { Cond::IsNull } else { Cond::NotNull });
            }
            if is_number(rest) {
                return Ok(Cond::Num(op, rest.parse().map_err(|_| format!("{rest:?} is not a number"))?));
            }
            if has_wildcard(rest) && matches!(op, CmpOp::Eq | CmpOp::Ne) {
                return Ok(Cond::Glob { negate: op == CmpOp::Ne, pattern: rest.to_string() });
            }
            Ok(Cond::Str(op, rest.to_string()))
        }
        other => Err(format!("unknown condition {}", show(other))),
    }
}

/// `*` any run of characters (none included), `?` exactly one. Iterative with
/// one backtrack point, so it is linear-ish and never recursive.
pub fn glob(pattern: &str, text: &str) -> bool {
    // It runs per cell: ASCII, the common case, matches on the bytes with no
    // allocation; anything else on chars, so `?` is one character.
    if pattern.is_ascii() && text.is_ascii() {
        return glob_in(pattern.as_bytes(), text.as_bytes(), b'*', b'?');
    }
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    glob_in(&p, &t, '*', '?')
}

fn glob_in<T: PartialEq + Copy>(p: &[T], t: &[T], any: T, one: T) -> bool {
    let (mut pi, mut ti) = (0, 0);
    let (mut star, mut mark) = (None, 0);
    while ti < t.len() {
        // The wildcard first: one meeting a `*` in the text is still the
        // wildcard, not that character (`a*b` matches `a*xb`).
        if pi < p.len() && p[pi] == any {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if pi < p.len() && (p[pi] == one || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == any)
}

fn digits(b: &[u8]) -> usize {
    b.iter().take_while(|c| c.is_ascii_digit()).count()
}

/// `[+-]?(D+(.D*)?|.D+)` and nothing else: the grammar both engines share for
/// `decimal(N)`. Deliberately narrower than either language's own float parser
/// (no `inf`, `nan`, `1_000`, spaces).
pub fn is_decimal(s: &str) -> bool {
    mantissa_len(s.as_bytes()) == Some(s.len())
}

/// `YYYY-MM-DD` and a real calendar day: the `date` cast.
pub fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let num = |r: std::ops::Range<usize>| -> Option<u32> {
        b[r.clone()].iter().all(u8::is_ascii_digit).then(|| s[r].parse().ok()).flatten()
    };
    let (Some(y), Some(m), Some(d)) = (num(0..4), num(5..7), num(8..10)) else { return false };
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let dim = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    y >= 1 && (1..=dim).contains(&d)
}

/// An ISO 8601 / RFC 3339 date and time: the `timestamp` cast. A [`is_date`]
/// date, then `T`, `t` or one space, then `HH:MM`, optionally `:SS` and a
/// fraction of 1 to 9 digits, then optionally `Z`, `z` or an offset `±HH:MM`
/// or `±HHMM`. Hours 00–23, minutes 00–59, seconds 00–60 (a leap second).
pub fn is_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 16 || !is_date(&s[..10]) || !matches!(b[10], b'T' | b't' | b' ') {
        return false;
    }
    let two = |i: usize, max: u32| -> bool {
        b.len() >= i + 2
            && b[i].is_ascii_digit()
            && b[i + 1].is_ascii_digit()
            && u32::from(b[i] - b'0') * 10 + u32::from(b[i + 1] - b'0') <= max
    };
    if !two(11, 23) || b[13] != b':' || !two(14, 59) {
        return false;
    }
    let mut i = 16;
    if b.get(i) == Some(&b':') {
        if !two(i + 1, 60) {
            return false;
        }
        i += 3;
        if b.get(i) == Some(&b'.') {
            let d = digits(&b[i + 1..]);
            if !(1..=9).contains(&d) {
                return false;
            }
            i += 1 + d;
        }
    }
    match &b[i..] {
        [] | [b'Z'] | [b'z'] => true,
        [b'+' | b'-', ..] => {
            let off = &s[i + 1..];
            // `+08:00`, `+0800`, or the hours alone, `+08` (as Postgres
            // writes a `timestamptz`).
            let (h, m) = match off.len() {
                5 if off.as_bytes()[2] == b':' => (0, Some(3)),
                4 => (0, Some(2)),
                2 => (0, None),
                _ => return false,
            };
            let o = off.as_bytes();
            let two = |j: usize, max: u32| {
                o[j].is_ascii_digit() && o[j + 1].is_ascii_digit() && u32::from(o[j] - b'0') * 10 + u32::from(o[j + 1] - b'0') <= max
            };
            two(h, 23) && m.is_none_or(|m| two(m, 59))
        }
        _ => false,
    }
}

/// A decimal optionally followed by `[eE][+-]?D+`: the `float` grammar, and what
/// makes an operand (and a cell under a numeric condition) a number.
pub fn is_number(s: &str) -> bool {
    let b = s.as_bytes();
    let Some(m) = mantissa_len(b) else { return false };
    if m == b.len() {
        return true;
    }
    let mut i = m;
    if b[i] != b'e' && b[i] != b'E' {
        return false;
    }
    i += 1;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let d = digits(&b[i..]);
    d > 0 && i + d == b.len()
}

fn mantissa_len(b: &[u8]) -> Option<usize> {
    let mut i = 0;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        i += 1;
    }
    let int = digits(&b[i..]);
    i += int;
    let mut frac = 0;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        frac = digits(&b[i..]);
        i += frac;
    }
    (int > 0 || frac > 0).then_some(i)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORDERS: &str = r#"
on_invalid: drop
steps:
  - rename:    { Email: email }
  - select:    [id, email, "full_*", amount]
  - transform: { "*": trim, email: lower }
  - replace:   { column: amount, values: { "N/A": null, "n/a*": ~ } }
  - replace:   { column: amount, find: ",", with: "" }
  - filter:    { id: not_null, email: "*@*", amount: ">= 0", notes: null }
  - filter:    { status: { in: [active, trial] }, tag: "!= *test*" }
  - cast:      { id: int, amount: decimal(2) }
  - dedupe:    [id]
"#;

    #[test]
    fn parses_the_orders_recipe() {
        let r = parse(ORDERS).unwrap();
        assert_eq!(r.version, RECIPE_VERSION, "unstated means the current version");
        assert_eq!(r.on_invalid, OnInvalid::Drop);
        assert_eq!(parse("version: 1\nsteps: [{ dedupe: [a] }]").unwrap().version, 1);
        assert_eq!(r.steps.len(), 9);
        assert_eq!(r.steps[1].step, Step::Select(vec!["id".into(), "email".into(), "full_*".into(), "amount".into()]));
        assert_eq!(
            r.steps[2].step,
            Step::Transform(vec![("*".into(), vec![Func::Trim]), ("email".into(), vec![Func::Lower])])
        );
        assert_eq!(
            r.steps[3].step,
            Step::ReplaceValues { column: "amount".into(), values: vec![("N/A".into(), None), ("n/a*".into(), None)] }
        );
        assert_eq!(r.steps[4].step, Step::ReplaceFind { column: "amount".into(), find: ",".into(), with: "".into() });
        assert_eq!(
            r.steps[5].step,
            Step::Filter(vec![
                ("id".into(), Cond::NotNull),
                ("email".into(), Cond::Glob { negate: false, pattern: "*@*".into() }),
                ("amount".into(), Cond::Num(CmpOp::Ge, 0.0)),
                ("notes".into(), Cond::IsNull),
            ])
        );
        assert_eq!(
            r.steps[6].step,
            Step::Filter(vec![
                ("status".into(), Cond::In(vec!["active".into(), "trial".into()])),
                ("tag".into(), Cond::Glob { negate: true, pattern: "*test*".into() }),
            ])
        );
        assert_eq!(r.steps[7].step, Step::Cast(vec![("id".into(), CastType::Int), ("amount".into(), CastType::Decimal(2))]));
    }

    #[test]
    fn a_bare_list_is_a_recipe() {
        let r = parse("- dedupe: id\n- filter: { n: 0, s: \"!= null\" }").unwrap();
        assert_eq!(r.steps[0].step, Step::Dedupe(vec!["id".into()]));
        assert_eq!(r.steps[1].step, Step::Filter(vec![("n".into(), Cond::Num(CmpOp::Eq, 0.0)), ("s".into(), Cond::NotNull)]));
    }

    #[test]
    fn errors_name_the_step() {
        let e = parse("- transform: { a: trim }\n- dedup: [id]").unwrap_err();
        assert_eq!(e.line, 2);
        assert!(e.msg.contains("unknown step \"dedup\""), "{}", e.msg);
        assert_eq!(parse("- cast: { id: integer }").unwrap_err().line, 1);
        assert!(parse("- filter: { a: { between: [1, 2] } }").is_err());
        assert!(parse("- transform: { a: titlecase }").is_err());
        assert!(parse("- replace: { column: a, find: '', with: x }").is_err());
        assert!(parse("- { select: [a], drop: [b] }").is_err());
        assert!(parse("steps: []").is_err());
        assert!(parse("on_invalid: maybe\nsteps: [{ dedupe: [a] }]").is_err());
        let e = parse("version: 2\nsteps: [{ dedupe: [a] }]").unwrap_err();
        assert!(e.msg.contains("version 2 is not one this step reads"), "{}", e.msg);
        assert!(parse("version: \"1\"\nsteps: [{ dedupe: [a] }]").is_err(), "a version is a number");
        assert!(parse("- rename: { a: 1.5 }").is_err(), "a float would not round-trip");
    }

    #[test]
    fn globs() {
        assert!(glob("*", "") && glob("*@*", "a@b") && glob("a?c", "abc") && glob("n/a*", "n/a."));
        assert!(!glob("*@*", "ab") && !glob("a?c", "ac") && !glob("x*", "ax"));
        assert!(glob("*a*b*", "xxaxxbxx") && glob("é?", "éz"));
        // A `*` in the text is matched by the wildcard like any other character.
        assert!(glob("a*b", "a*xb") && glob("a*b", "a*b") && glob("*", "*") && !glob("a*b", "a*x"));
        assert!(glob("é*b", "é*xb"), "the char path too");
    }

    #[test]
    fn number_grammars() {
        for ok in ["0", "-1", "+2.5", ".5", "5.", "12.34"] {
            assert!(is_decimal(ok) && is_number(ok), "{ok}");
        }
        for bad in ["", "-", ".", "1,234.50", "N/A", "inf", "nan", "1_000", " 1", "1e5"] {
            assert!(!is_decimal(bad), "{bad}");
        }
        assert!(is_number("1e5") && is_number("2.5E-3"));
        assert!(!is_number("1e") && !is_number("e5") && !is_number("inf"));
    }

    #[test]
    fn timestamps_are_iso_8601_and_real() {
        for ok in [
            "2026-11-18T09:30",
            "2026-11-18T09:30:15",
            "2026-11-18 09:30:15",
            "2026-11-18t09:30:15z",
            "2026-11-18T09:30:15.123456789Z",
            "2026-11-18T23:59:60+08:00",
            "2024-02-29T00:00:00-0530",
            "2026-11-17 09:30:00+00",
            "2026-11-17 15:59:59.123456-05",
        ] {
            assert!(is_timestamp(ok), "{ok}");
        }
        for bad in [
            "2026-11-18",
            "2026-11-18T24:00",
            "2026-11-18T09:60",
            "2026-11-18T09:30:61",
            "2026-11-18T09:30:15.",
            "2026-11-18T09:30:15.1234567890",
            "2025-02-29T00:00:00Z",
            "2026-11-18T09:30:15+8",
            "2026-11-18T09:30:15+24",
            "2026-11-18T09:30:15+080",
            "2026-11-18T09:30:15 +08:00",
            "2026-11-18T09:30:15+24:00",
            "2026-11-18  09:30",
            "18/11/2026 09:30",
        ] {
            assert!(!is_timestamp(bad), "{bad}");
        }
        assert_eq!(parse("- cast: { ts: timestamp }").unwrap().steps[0].step, Step::Cast(vec![("ts".into(), CastType::Timestamp)]));
    }

    #[test]
    fn a_pattern_is_checked_with_its_groups() {
        let r = parse(r#"- replace: { column: phone, pattern: "[^0-9+]", with: "" }"#).unwrap();
        assert_eq!(
            r.steps[0].step,
            Step::ReplaceRegex { column: "phone".into(), pattern: "[^0-9+]".into(), with: "".into() }
        );
        assert!(parse(r#"- replace: { column: d, pattern: '(\d+)/(\d+)', with: "$2-${1}x" }"#).is_ok());
        assert!(parse(r#"- replace: { column: d, pattern: '(?P<y>\d{4})', with: "${y}$$" }"#).is_ok());
        let err = |r: &str| parse(r).unwrap_err().to_string();
        assert!(err(r#"- replace: { column: d, pattern: '(\d+)', with: "$1a" }"#).contains(r#"group "1a""#));
        assert!(err(r#"- replace: { column: d, pattern: '(\d+)', with: "$2" }"#).contains(r#"group "2""#));
        assert!(err(r#"- replace: { column: d, pattern: "(", with: "" }"#).contains("not a regex"));
        assert!(err(r#"- replace: { column: d, pattern: "x" }"#).contains("needs a `with`"));
        assert!(err(r#"- replace: { column: d, pattern: "x", with: "", find: "y" }"#).contains("form of its own"));
        // Big enough to blow the compile limit, not the input: refused when read.
        assert!(err(r#"- replace: { column: d, pattern: '\w{1000}\w{1000}\w{1000}', with: "" }"#).contains("not a regex"));
        // Remembered, the verdict is the same: refused again, and accepted again.
        for _ in 0..2 {
            assert!(err(r#"- replace: { column: d, pattern: '(\d+)', with: "$2" }"#).contains(r#"group "2""#));
            assert!(parse(r#"- replace: { column: d, pattern: '(\d+)', with: "$1" }"#).is_ok());
        }
        // And how many one recipe may compile.
        let many = |n: usize| (0..n).map(|i| format!("- replace: {{ column: d, pattern: 'x{i}', with: '' }}\n")).collect::<String>();
        assert_eq!(parse(&many(MAX_PATTERNS)).unwrap().steps.len(), MAX_PATTERNS);
        let e = parse(&format!("{}- replace: {{ column: d, find: x, with: y }}\n", many(MAX_PATTERNS))).unwrap();
        assert_eq!(e.steps.len(), MAX_PATTERNS + 1, "a `find` replacement is not a pattern");
        let e = parse(&many(MAX_PATTERNS + 1)).unwrap_err();
        assert_eq!(e.line, MAX_PATTERNS + 1);
        assert!(e.to_string().contains("at most 64 `pattern` replacements"), "{e}");
    }

    #[test]
    fn a_template_is_text_and_column_references() {
        let r = parse(r#"- derive: { full_name: "{first} {last}", source: crm, key: "{id}" }"#).unwrap();
        assert_eq!(
            r.steps[0].step,
            Step::Derive(vec![
                ("full_name".into(), vec![Part::Column("first".into()), Part::Text(" ".into()), Part::Column("last".into())]),
                ("source".into(), vec![Part::Text("crm".into())]),
                ("key".into(), vec![Part::Column("id".into())]),
            ])
        );
        let err = |t: &str| parse(&format!("- derive: {{ x: \"{t}\" }}")).unwrap_err().to_string();
        assert!(err("{a").contains("does not close"));
        assert!(err("a}").contains("did not open"));
        assert!(err("{}").contains("names a column"));
        assert!(err("{addr_*}").contains("wildcard"));
        assert!(err("{{ ds }}").contains("did not fill"));
        assert!(parse("- derive: { x: 1.5 }").is_err());
    }

    #[test]
    fn a_split_names_its_column_separator_and_parts() {
        let r = parse(r#"- split: { column: full_name, by: " ", into: [first, last] }"#).unwrap();
        assert_eq!(
            r.steps[0].step,
            Step::Split { column: "full_name".into(), by: " ".into(), into: vec!["first".into(), "last".into()] }
        );
        let err = |r: &str| parse(r).unwrap_err().to_string();
        assert!(err("- split: { column: a, by: \"\", into: [b, c] }").contains("needs `by`"));
        assert!(err("- split: { column: a, by: x, into: [b] }").contains("at least two"));
        assert!(err("- split: { column: a, by: x, into: [b, c], keep: true }").contains("unknown key"));
        assert!(err("- split: { by: x, into: [b, c] }").contains("needs `column`"));
    }

    #[test]
    fn a_condition_reads_back_as_written() {
        let r = parse(r#"- filter: { a: ">= 0", b: "*@*", c: "!= deleted", d: { in: [x, y] }, e: not_null, f: "!= *t*" }"#).unwrap();
        let Step::Filter(c) = &r.steps[0].step else { panic!() };
        let shown: Vec<String> = c.iter().map(|(_, c)| c.to_string()).collect();
        assert_eq!(shown, [">= 0", "*@*", "!= deleted", "in [x, y]", "not_null", "!= *t*"]);
        assert_eq!(CastType::Decimal(2).to_string(), "decimal(2)");
    }
}
