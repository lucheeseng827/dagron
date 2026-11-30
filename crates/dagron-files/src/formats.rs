//! Formats at the edges: what the engine reads rows from and writes them to.
//!
//! The engine works on rows of text cells compiled against a header; a format
//! is a [`RowSource`] that yields such rows and a [`RowSink`] that takes them.
//! So a recipe is format-free: the same recipe cleans orders whether they
//! arrive as CSV, JSON lines or Parquet, and writing Parquet instead of CSV
//! changes no step.
//!
//! | format | read | write | chosen by |
//! |---|---|---|---|
//! | CSV (any delimiter, with or without a header, any encoding) | ✓ | ✓ | `.csv`, `.tsv`, or `format: csv` / `tsv` |
//! | JSON lines | ✓ | ✓ | `.ndjson`, `.jsonl`, or `format: ndjson` |
//! | Parquet (`parquet` feature) | ✓ | ✓ | `.parquet`, or `format: parquet` |
//!
//! `.gz` and `.zst` after the format's suffix compress it, both ways
//! (`compression` feature).
//!
//! **Types at the edges** (the plan's D7). Reading, a typed value becomes the
//! text the casts accept: integers as written, decimals at their scale, dates
//! `YYYY-MM-DD`, timestamps RFC 3339 in UTC, booleans `true`/`false`, nested
//! values as JSON text, and a null an empty cell. Writing, a column's type is
//! its last cast, if no step changes the column after it ([`Column::ty`]):
//! `int` → INT64, `decimal(N)` → DECIMAL(18, N), `float` → DOUBLE, `date` →
//! DATE, `timestamp` → TIMESTAMP(µs, UTC), anything else text; an empty cell is
//! null. JSON lines write numbers as numbers the same way. An output's
//! `null_as` writes a null as that text in a CSV and, for rows that tell a null
//! from an empty string ([`RowSink::row_nullable`], an export's), keeps the two
//! apart in every format.

use crate::io::{Io, Sink};
use crate::spec::CastType;
use serde_yaml::Value as Yaml;
use std::collections::{HashMap, VecDeque};
use std::io::{self, BufRead, BufReader, Read, Write};

// ── what a location is ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Csv,
    Ndjson,
    Parquet,
}

impl Format {
    pub fn name(self) -> &'static str {
        match self {
            Format::Csv => "csv",
            Format::Ndjson => "ndjson",
            Format::Parquet => "parquet",
        }
    }

    /// A `format:` value: the format, and the delimiter it implies.
    fn from_name(n: &str) -> Result<Named, String> {
        Ok(match n.trim().to_ascii_lowercase().as_str() {
            "csv" => (Format::Csv, None),
            "tsv" => (Format::Csv, Some(b'\t')),
            "ndjson" | "jsonl" | "json-lines" | "jsonlines" => (Format::Ndjson, None),
            "parquet" => (Format::Parquet, None),
            other => return Err(format!("format {other:?} is not one this step reads (csv, tsv, ndjson, parquet)")),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Zstd,
}

/// A format, and the delimiter its name implies (`.tsv`, `format: tsv`).
type Named = (Format, Option<u8>);

/// What a location's name says: its compression, then its format (with the
/// delimiter `.tsv` implies), or `None` for a suffix that names no format. A
/// `.json` is a question only an explicit format answers.
fn sniff(loc: &str) -> (Result<Option<Named>, String>, Compression) {
    let name = loc.rsplit('/').next().unwrap_or(loc).to_ascii_lowercase();
    let (stem, compression) = if let Some(s) = name.strip_suffix(".gz") {
        (s, Compression::Gzip)
    } else if let Some(s) = name.strip_suffix(".zst").or_else(|| name.strip_suffix(".zstd")) {
        (s, Compression::Zstd)
    } else {
        (name.as_str(), Compression::None)
    };
    let format = match stem.rsplit_once('.').map(|(_, ext)| ext) {
        Some("csv") => Some((Format::Csv, None)),
        Some("tsv" | "tab") => Some((Format::Csv, Some(b'\t'))),
        Some("ndjson" | "jsonl") => Some((Format::Ndjson, None)),
        Some("parquet" | "pq") => Some((Format::Parquet, None)),
        Some("json") => {
            return (
                Err(format!(
                    "{loc}: a .json file is read as JSON lines only when it is one: say `format: ndjson` \
                     (a JSON document, one array or object, is not read yet)"
                )),
                compression,
            )
        }
        _ => None,
    };
    (Ok(format), compression)
}

/// The format a location is read or written in: the one given, else its
/// suffix's, else CSV.
fn resolve(loc: &str, given: Option<&str>, what: &str) -> Result<(Format, Option<u8>, Compression), String> {
    let (sniffed, compression) = sniff(loc);
    let (format, implied) = match given {
        Some(f) => Format::from_name(f).map_err(|e| format!("{what}: {e}"))?,
        None => sniffed?.unwrap_or((Format::Csv, None)),
    };
    Ok((format, implied, compression))
}

/// The options of one location as a YAML mapping: `CSV_INPUT_OPTIONS`, or the
/// rest of a `with.input` mapping. A key outside `known` (the contract's list,
/// which dagron checks on save) is refused whatever the format, so the step
/// never takes an option dagron would refuse.
fn options(v: Option<&Yaml>, known: &[&str], what: &str) -> Result<serde_yaml::Mapping, String> {
    let m = match v {
        None | Some(Yaml::Null) => return Ok(serde_yaml::Mapping::new()),
        Some(Yaml::Mapping(m)) => m.clone(),
        Some(other) => return Err(format!("{what} are a mapping, not {}", serde_yaml::to_string(other).unwrap_or_default().trim())),
    };
    let options = || known.iter().filter(|k| !matches!(**k, "url" | "format")).copied().collect::<Vec<_>>().join(", ");
    match m.keys().find(|k| !k.as_str().is_some_and(|k| known.contains(&k) && !matches!(k, "url" | "format"))) {
        Some(k) => Err(format!("{what}: {} is not an option (the options are {})", serde_yaml::to_string(k).unwrap_or_default().trim(), options())),
        None => Ok(m),
    }
}

fn opt_str(m: &mut serde_yaml::Mapping, key: &str, what: &str) -> Result<Option<String>, String> {
    match m.remove(key) {
        None | Some(Yaml::Null) => Ok(None),
        Some(Yaml::String(s)) => Ok(Some(s)),
        Some(Yaml::Number(n)) => Ok(Some(n.to_string())),
        Some(Yaml::Bool(b)) => Ok(Some(b.to_string())),
        Some(_) => Err(format!("{what}: `{key}` is text")),
    }
}

fn delimiter(s: &str, what: &str) -> Result<u8, String> {
    match s {
        "tab" | "\\t" => Ok(b'\t'),
        _ if s.len() == 1 && s.is_ascii() && s != "\"" && s != "\n" && s != "\r" => Ok(s.as_bytes()[0]),
        _ => Err(format!("{what}: `delimiter` is one ASCII character (or \"tab\"), not {s:?}")),
    }
}

fn done(m: serde_yaml::Mapping, keys: &str, what: &str) -> Result<(), String> {
    match m.keys().next() {
        None => Ok(()),
        Some(k) => Err(format!("{what}: {} is not an option here ({keys})", serde_yaml::to_string(k).unwrap_or_default().trim())),
    }
}

/// A location, its format and its options, from what the task was given: a
/// location string (a path or a URL) or a `with:` mapping
/// `{ url, format?, …options }`.
fn split(v: &serde_json::Value, what: &str) -> Result<(String, Option<String>, Option<Yaml>), String> {
    match v {
        serde_json::Value::String(s) if !s.trim().is_empty() => Ok((s.clone(), None, None)),
        serde_json::Value::Object(o) => {
            let mut m = serde_yaml::to_value(o).map_err(|e| format!("{what}: {e}"))?;
            let map = m.as_mapping_mut().expect("an object");
            let url = match map.remove("url") {
                Some(Yaml::String(s)) if !s.trim().is_empty() => s,
                _ => return Err(format!("{what}: `url` is required: a path or a URL")),
            };
            let format = opt_str(map, "format", what)?;
            Ok((url, format, Some(m)))
        }
        _ => Err(format!("{what} is required: a path or a URL, or {{ url, format, … }}")),
    }
}

#[derive(Debug, Clone)]
pub struct InputSpec {
    pub loc: String,
    pub format: Format,
    pub compression: Compression,
    pub delimiter: u8,
    /// CSV: whether the first row names the columns.
    pub header: bool,
    /// The columns, when the file does not name them (CSV without a header) or
    /// to pin them (JSON lines).
    pub columns: Option<Vec<String>>,
    pub encoding: Option<&'static encoding_rs::Encoding>,
    /// JSON lines: a key no column has is skipped rather than a failure.
    pub ignore_unknown: bool,
    /// JSON lines: how many records the columns are taken from.
    pub sample: usize,
}

impl InputSpec {
    /// `what` names the input in messages (`CSV_INPUT`, `with.input`).
    pub fn new(loc: &str, format: Option<&str>, opts: Option<&Yaml>, what: &str) -> Result<Self, String> {
        let (format, implied, compression) = resolve(loc, format, what)?;
        let mut m = options(opts, crate::spec::contract::INPUT_OPTIONS, &format!("{what} options"))?;
        let mut spec = InputSpec {
            loc: loc.to_string(),
            format,
            compression,
            delimiter: implied.unwrap_or(b','),
            header: true,
            columns: None,
            encoding: None,
            ignore_unknown: false,
            sample: 1000,
        };
        if format == Format::Parquet && compression != Compression::None {
            return Err(format!("{what}: {loc}: Parquet compresses itself; a .gz or .zst around it is not read"));
        }
        if let Some(cols) = m.remove("columns") {
            let list = cols.as_sequence().ok_or_else(|| format!("{what}: `columns` is a list of names"))?;
            let names: Vec<String> = list
                .iter()
                .map(|n| match n {
                    Yaml::String(s) => Ok(s.clone()),
                    Yaml::Number(n) if !n.is_f64() => Ok(n.to_string()),
                    _ => Err(format!("{what}: `columns` holds names")),
                })
                .collect::<Result<_, _>>()?;
            if names.is_empty() {
                return Err(format!("{what}: `columns` names no column"));
            }
            spec.columns = Some(names);
        }
        match format {
            Format::Csv => {
                if let Some(d) = opt_str(&mut m, "delimiter", what)? {
                    spec.delimiter = delimiter(&d, what)?;
                }
                match m.remove("header") {
                    None => {}
                    Some(Yaml::Bool(b)) => spec.header = b,
                    Some(_) => return Err(format!("{what}: `header` is true or false")),
                }
                if spec.header && spec.columns.is_some() {
                    return Err(format!("{what}: `columns` names a CSV's columns when it has no header (`header: false`)"));
                }
                if let Some(e) = opt_str(&mut m, "encoding", what)? {
                    let enc = encoding_rs::Encoding::for_label(e.trim().as_bytes())
                        .ok_or_else(|| format!("{what}: encoding {e:?} is not one this step knows (utf-8, windows-1252, latin1, utf-16le, …)"))?;
                    spec.encoding = (enc != encoding_rs::UTF_8).then_some(enc);
                }
                done(m, "delimiter, header, columns, encoding", what)?;
            }
            Format::Ndjson => {
                if let Some(u) = opt_str(&mut m, "unknown", what)? {
                    spec.ignore_unknown = match u.as_str() {
                        "fail" => false,
                        "ignore" => true,
                        other => return Err(format!("{what}: `unknown` is fail or ignore, not {other:?}")),
                    };
                }
                match m.remove("sample") {
                    None => {}
                    Some(Yaml::Number(n)) if n.as_u64().is_some_and(|n| n > 0) => spec.sample = n.as_u64().unwrap() as usize,
                    Some(_) => return Err(format!("{what}: `sample` is a number of records, at least 1")),
                }
                done(m, "columns, unknown, sample", what)?;
            }
            Format::Parquet => done(m, "none: Parquet says its own columns", what)?,
        }
        Ok(spec)
    }

    /// `with.input`: a location, or `{ url, format?, …options }`.
    pub fn from_with(v: &serde_json::Value, what: &str) -> Result<Self, String> {
        let (url, format, opts) = split(v, what)?;
        Self::new(&url, format.as_deref(), opts.as_ref(), what)
    }
}

#[derive(Debug, Clone)]
pub struct OutputSpec {
    pub loc: String,
    pub format: Format,
    pub compression: Compression,
    pub delimiter: u8,
    /// Parquet: rows per row group, which is what writing holds in memory.
    pub row_group_rows: usize,
    /// `null_as`: the text a null is written as in a CSV (`NULL`, `\N`). Unset, a
    /// null is an empty cell, as an empty string is: the two are one. Set, they
    /// are two where the rows can tell them apart ([`RowSink::row_nullable`]):
    /// in a CSV a null is this text and an empty string an empty field; in JSON
    /// lines and Parquet a null is the format's own and an empty string `""`.
    pub null: Option<String>,
}

impl OutputSpec {
    pub fn new(loc: &str, format: Option<&str>, opts: Option<&Yaml>, what: &str) -> Result<Self, String> {
        let (format, implied, compression) = resolve(loc, format, what)?;
        let mut m = options(opts, crate::spec::contract::OUTPUT_OPTIONS, &format!("{what} options"))?;
        let mut spec = OutputSpec {
            loc: loc.to_string(),
            format,
            compression,
            delimiter: implied.unwrap_or(b','),
            row_group_rows: 100_000,
            null: None,
        };
        // Every format's: how a null is written, and whether it is told from an
        // empty string.
        match m.remove("null_as") {
            None => {}
            // YAML reads an unquoted `NULL` (or `null`, `~`) as its own null:
            // taken as the text everyone who writes it means.
            Some(Yaml::Null) => spec.null = Some("NULL".to_string()),
            Some(Yaml::String(s)) if s.is_empty() => {
                return Err(format!(
                    "{what}: `null_as` is the text a null is written as (NULL, \\N); an empty cell is the default, and needs no saying"
                ))
            }
            Some(Yaml::String(s)) => spec.null = Some(s),
            Some(_) => return Err(format!("{what}: `null_as` is text (NULL, \\N): a number or true is quoted ('-1')")),
        }
        if format == Format::Parquet && compression != Compression::None {
            return Err(format!("{what}: {loc}: Parquet compresses itself (snappy); drop the .gz or .zst"));
        }
        match format {
            Format::Csv => {
                if let Some(d) = opt_str(&mut m, "delimiter", what)? {
                    spec.delimiter = delimiter(&d, what)?;
                }
                // Written unquoted, so it must read back as one field and not
                // be quoted by the writer for what it holds.
                if let Some(n) = &spec.null {
                    if n.bytes().any(|b| b == spec.delimiter || matches!(b, b'"' | b'\n' | b'\r')) {
                        return Err(format!("{what}: `null_as` ({n:?}) cannot hold the delimiter, a quote or a line break"));
                    }
                }
                done(m, "delimiter, null_as", what)?;
            }
            Format::Ndjson => done(m, "null_as", what)?,
            Format::Parquet => {
                match m.remove("row_group_rows") {
                    None => {}
                    Some(Yaml::Number(n)) if n.as_u64().is_some_and(|n| n > 0) => {
                        spec.row_group_rows = n.as_u64().unwrap() as usize
                    }
                    Some(_) => return Err(format!("{what}: `row_group_rows` is a number of rows, at least 1")),
                }
                done(m, "row_group_rows, null_as", what)?;
            }
        }
        Ok(spec)
    }

    pub fn from_with(v: &serde_json::Value, what: &str) -> Result<Self, String> {
        let (url, format, opts) = split(v, what)?;
        Self::new(&url, format.as_deref(), opts.as_ref(), what)
    }
}

// ── reading ──────────────────────────────────────────────────────────────────

/// Where the engine's rows come from.
pub trait RowSource {
    fn header(&self) -> &[String];
    /// The next row into `rec`; `false` at the end.
    fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String>;
}

/// A CSV over any reader: what the task reads, and what tests hand the engine.
pub struct CsvSource<R: Read> {
    rd: csv::Reader<R>,
    header: Vec<String>,
    /// A first row read to count a header-less file's columns.
    first: Option<csv::StringRecord>,
    loc: String,
}

impl<R: Read> CsvSource<R> {
    pub fn new(src: R, loc: &str, delimiter: u8, header: bool, columns: Option<Vec<String>>) -> Result<Self, String> {
        let mut rd = csv::ReaderBuilder::new()
            .buffer_capacity(1 << 20)
            .delimiter(delimiter)
            .has_headers(header)
            .from_reader(src);
        let (header, first) = if header {
            let mut h: Vec<String> = rd
                .headers()
                .map_err(|e| format!("{loc}: reading the header: {e}"))?
                .iter()
                .map(String::from)
                .collect();
            // A byte-order mark is not part of the first column's name.
            if let Some(f) = h.first_mut() {
                if let Some(s) = f.strip_prefix('\u{feff}') {
                    *f = s.to_string();
                }
            }
            (h, None)
        } else {
            let mut first = csv::StringRecord::new();
            let got = rd.read_record(&mut first).map_err(|e| format!("{loc}: {e}"))?;
            let width = if got { first.len() } else { 0 };
            let names = match columns {
                Some(c) => c,
                None => (1..=width).map(|i| format!("column_{i}")).collect(),
            };
            if got && first.len() != names.len() {
                return Err(format!("{loc}: the first row has {} fields and `columns` names {}", first.len(), names.len()));
            }
            (names, got.then_some(first))
        };
        Ok(CsvSource { rd, header, first, loc: loc.to_string() })
    }
}

impl<R: Read> RowSource for CsvSource<R> {
    fn header(&self) -> &[String] {
        &self.header
    }
    fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String> {
        if let Some(first) = self.first.take() {
            *rec = first;
            return Ok(true);
        }
        self.rd.read_record(rec).map_err(|e| format!("{}: {e}", self.loc))
    }
}

/// Bytes in another encoding, decoded to UTF-8 as they stream.
struct Decode<R> {
    inner: R,
    dec: encoding_rs::Decoder,
    input: Vec<u8>,
    start: usize,
    end: usize,
    eof: bool,
    /// The decoder has been told the input ended; it must not be used again.
    flushed: bool,
    out: Vec<u8>,
    out_start: usize,
    out_end: usize,
}

impl<R: Read> Decode<R> {
    fn new(inner: R, enc: &'static encoding_rs::Encoding) -> Self {
        Decode {
            inner,
            dec: enc.new_decoder(),
            input: vec![0; 1 << 16],
            start: 0,
            end: 0,
            eof: false,
            flushed: false,
            out: vec![0; 3 << 16],
            out_start: 0,
            out_end: 0,
        }
    }
}

impl<R: Read> Read for Decode<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.out_start < self.out_end {
                let n = buf.len().min(self.out_end - self.out_start);
                buf[..n].copy_from_slice(&self.out[self.out_start..self.out_start + n]);
                self.out_start += n;
                return Ok(n);
            }
            if self.start == self.end && !self.eof {
                self.start = 0;
                self.end = self.inner.read(&mut self.input)?;
                self.eof = self.end == 0;
            }
            if self.start == self.end && self.eof {
                // Flush what the decoder holds back (a truncated sequence
                // becomes U+FFFD), once: encoding_rs panics on a second time.
                if self.flushed {
                    return Ok(0);
                }
                self.flushed = true;
                let (_, _, written, _) = self.dec.decode_to_utf8(&[], &mut self.out, true);
                self.out_start = 0;
                self.out_end = written;
                continue;
            }
            let (_, read, written, _) =
                self.dec.decode_to_utf8(&self.input[self.start..self.end], &mut self.out, false);
            self.start += read;
            self.out_start = 0;
            self.out_end = written;
        }
    }
}

fn decompress(r: Box<dyn Read + Send>, c: Compression, loc: &str) -> Result<Box<dyn Read + Send>, String> {
    match c {
        Compression::None => Ok(r),
        #[cfg(feature = "compression")]
        Compression::Gzip => Ok(Box::new(flate2::read::MultiGzDecoder::new(BufReader::with_capacity(1 << 16, r)))),
        #[cfg(feature = "compression")]
        Compression::Zstd => zstd::stream::read::Decoder::new(r)
            .map(|d| Box::new(d) as Box<dyn Read + Send>)
            .map_err(|e| format!("{loc}: {e}")),
        #[cfg(not(feature = "compression"))]
        _ => Err(format!("{loc}: this build reads no compressed input (build with the `compression` feature, as the image is)")),
    }
}

/// Open an input as rows: one location, or every file a pattern matches, read
/// one after the other as a single input.
pub fn open(io: &mut Io, spec: &InputSpec) -> Result<Box<dyn RowSource>, String> {
    let mut files = io.expand(&spec.loc)?;
    if files.len() == 1 && files[0] == spec.loc {
        return open_one(io, spec);
    }
    let first = files.remove(0);
    let current = open_one(io, &InputSpec { loc: first.clone(), ..spec.clone() })?;
    Ok(Box::new(Many {
        header: current.header().to_vec(),
        current,
        current_loc: first,
        rest: files.into(),
        spec: spec.clone(),
        // A clone: it shares the runtime, which stays the caller's too.
        io: io.clone(),
    }))
}

/// Many files as one input: each opened as the one before it ends, and held
/// to the first one's columns.
struct Many {
    header: Vec<String>,
    current: Box<dyn RowSource>,
    current_loc: String,
    rest: VecDeque<String>,
    spec: InputSpec,
    io: Io,
}

impl RowSource for Many {
    fn header(&self) -> &[String] {
        &self.header
    }
    fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String> {
        loop {
            if self.current.read(rec)? {
                return Ok(true);
            }
            let Some(next) = self.rest.pop_front() else { return Ok(false) };
            let src = open_one(&mut self.io, &InputSpec { loc: next.clone(), ..self.spec.clone() })?;
            if src.header() != self.header.as_slice() {
                return Err(format!(
                    "{next}: its columns ({}) are not {}'s ({}): every file of {} has the same",
                    src.header().join(", "),
                    self.current_loc,
                    self.header.join(", "),
                    self.spec.loc
                ));
            }
            self.current = src;
            self.current_loc = next;
        }
    }
}

fn open_one(io: &mut Io, spec: &InputSpec) -> Result<Box<dyn RowSource>, String> {
    match spec.format {
        Format::Csv => {
            let r = decompress(io.open(&spec.loc)?, spec.compression, &spec.loc)?;
            let r: Box<dyn Read + Send> = match spec.encoding {
                Some(enc) => Box::new(Decode::new(r, enc)),
                None => r,
            };
            Ok(Box::new(CsvSource::new(r, &spec.loc, spec.delimiter, spec.header, spec.columns.clone())?))
        }
        Format::Ndjson => {
            let r = decompress(io.open(&spec.loc)?, spec.compression, &spec.loc)?;
            Ok(Box::new(NdjsonSource::new(r, spec)?))
        }
        #[cfg(feature = "parquet")]
        Format::Parquet => Ok(Box::new(parquet_io::ParquetSource::open(io, &spec.loc)?)),
        #[cfg(not(feature = "parquet"))]
        Format::Parquet => Err(format!("{}: this build reads no Parquet (build with the `parquet` feature, as the image is)", spec.loc)),
    }
}

/// A JSON object with its keys in the order the file has them, each value
/// already the text of its cell: a number exactly as written (`490.30` keeps
/// its zero), a string unquoted, `null` empty, an array as its JSON text, and
/// an object a nested [`Json`] to flatten.
struct Json(Vec<(String, Cell)>);

enum Cell {
    Text(String),
    Object(Json),
}

impl<'de> serde::Deserialize<'de> for Json {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Json;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Json, A::Error> {
                use serde::de::Error;
                let mut v = Vec::new();
                while let Some((k, raw)) = map.next_entry::<String, &'de serde_json::value::RawValue>()? {
                    let text = raw.get();
                    let cell = match text.as_bytes().first() {
                        Some(b'{') => Cell::Object(serde_json::from_str(text).map_err(A::Error::custom)?),
                        Some(b'"') => Cell::Text(serde_json::from_str(text).map_err(A::Error::custom)?),
                        Some(b'n') => Cell::Text(String::new()),
                        _ => Cell::Text(text.to_string()),
                    };
                    v.push((k, cell));
                }
                Ok(Json(v))
            }
        }
        d.deserialize_map(V)
    }
}

/// A record's cells by flattened key: `{"a": {"b": 1}}` is `a.b`.
fn flatten(prefix: &str, Json(fields): Json, out: &mut Vec<(String, String)>) {
    for (k, v) in fields {
        let key = if prefix.is_empty() { k } else { format!("{prefix}.{k}") };
        match v {
            Cell::Object(inner) if !inner.0.is_empty() => flatten(&key, inner, out),
            Cell::Object(_) => out.push((key, "{}".into())),
            Cell::Text(t) => out.push((key, t)),
        }
    }
}

/// One JSON-lines record: its line, and its cells by flattened key.
type Record = (usize, Vec<(String, String)>);

pub struct NdjsonSource {
    lines: BufReader<Box<dyn Read + Send>>,
    header: Vec<String>,
    index: HashMap<String, usize>,
    buffered: VecDeque<Record>,
    line: String,
    line_no: usize,
    ignore_unknown: bool,
    sample: usize,
    loc: String,
    cells: Vec<String>,
}

impl NdjsonSource {
    fn new(r: Box<dyn Read + Send>, spec: &InputSpec) -> Result<Self, String> {
        let mut s = NdjsonSource {
            lines: BufReader::with_capacity(1 << 20, r),
            header: Vec::new(),
            index: HashMap::new(),
            buffered: VecDeque::new(),
            line: String::new(),
            line_no: 0,
            ignore_unknown: spec.ignore_unknown,
            sample: spec.sample,
            loc: spec.loc.clone(),
            cells: Vec::new(),
        };
        match &spec.columns {
            Some(cols) => s.header = cols.clone(),
            None => {
                // The columns are the keys of the first records, in the order
                // they first appear.
                while s.buffered.len() < s.sample {
                    let Some(rec) = s.next_record()? else { break };
                    for (k, _) in &rec.1 {
                        if !s.header.contains(k) {
                            s.header.push(k.clone());
                        }
                    }
                    s.buffered.push_back(rec);
                }
                if s.header.is_empty() {
                    return Err(format!("{}: no record to take the columns from; name them with `columns:`", s.loc));
                }
            }
        }
        s.index = s.header.iter().cloned().enumerate().map(|(i, k)| (k, i)).collect();
        s.cells = vec![String::new(); s.header.len()];
        Ok(s)
    }

    fn next_record(&mut self) -> Result<Option<Record>, String> {
        loop {
            self.line.clear();
            let n = self.lines.read_line(&mut self.line).map_err(|e| format!("{}: {e}", self.loc))?;
            if n == 0 {
                return Ok(None);
            }
            self.line_no += 1;
            let t = self.line.trim();
            if t.is_empty() {
                continue;
            }
            if !t.starts_with('{') {
                return Err(format!("{}: line {} is not a JSON object", self.loc, self.line_no));
            }
            let parsed: Json =
                serde_json::from_str(t).map_err(|e| format!("{}: line {}: not JSON: {e}", self.loc, self.line_no))?;
            let mut out = Vec::with_capacity(parsed.0.len());
            flatten("", parsed, &mut out);
            return Ok(Some((self.line_no, out)));
        }
    }
}

impl RowSource for NdjsonSource {
    fn header(&self) -> &[String] {
        &self.header
    }
    fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String> {
        let next = match self.buffered.pop_front() {
            Some(r) => Some(r),
            None => self.next_record()?,
        };
        let Some((line, pairs)) = next else { return Ok(false) };
        for c in &mut self.cells {
            c.clear();
        }
        for (k, v) in pairs {
            match self.index.get(&k) {
                Some(&i) => self.cells[i] = v,
                None if self.ignore_unknown => {}
                None => {
                    return Err(format!(
                        "{}: line {line} has a key {k:?} that no column has (the columns are the keys of the first {} records): \
                         name them with `columns:`, or skip such keys with `unknown: ignore`",
                        self.loc, self.sample
                    ))
                }
            }
        }
        rec.clear();
        for c in &self.cells {
            rec.push_field(c);
        }
        Ok(true)
    }
}

// ── writing ──────────────────────────────────────────────────────────────────

/// An output column: its name, and its type where a cast gave it one.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: Option<CastType>,
}

/// Where the engine's rows go.
pub trait RowSink {
    fn begin(&mut self, columns: &[Column]) -> Result<(), String>;
    /// A row whose empty cells are nulls, as everywhere in dagron.
    fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String>;
    /// A row from a source that tells a null (`None`) from an empty string
    /// (`Some("")`), as an export does. A sink that keeps no such difference
    /// writes a null as an empty cell, as [`row`](Self::row) takes it.
    fn row_nullable(&mut self, cells: &mut dyn Iterator<Item = Option<&str>>) -> Result<(), String> {
        self.row(&mut cells.map(|c| c.unwrap_or("")))
    }
    fn flush(&mut self) -> Result<(), String>;
}

/// A sink that ends in an output to commit.
pub trait Output: RowSink {
    /// Everything written, the format closed: the output, to commit or abort.
    fn finish(self: Box<Self>) -> Result<Box<dyn Sink>, String>;
}

pub struct CsvSink<W: Write> {
    wr: csv::Writer<W>,
}

impl<W: Write> CsvSink<W> {
    pub fn new(w: W, delimiter: u8) -> Self {
        CsvSink {
            wr: csv::WriterBuilder::new().delimiter(delimiter).terminator(csv::Terminator::Any(b'\n')).from_writer(w),
        }
    }
    pub fn into_inner(self) -> Result<W, String> {
        self.wr.into_inner().map_err(|e| e.error().to_string())
    }
}

impl<W: Write> RowSink for CsvSink<W> {
    fn begin(&mut self, columns: &[Column]) -> Result<(), String> {
        self.wr.write_record(columns.iter().map(|c| c.name.as_str())).map_err(|e| e.to_string())
    }
    fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String> {
        self.wr.write_record(cells).map_err(|e| e.to_string())
    }
    fn flush(&mut self) -> Result<(), String> {
        self.wr.flush().map_err(|e| e.to_string())
    }
}

impl Output for CsvSink<Box<dyn Sink>> {
    fn finish(self: Box<Self>) -> Result<Box<dyn Sink>, String> {
        self.into_inner()
    }
}

/// A CSV whose nulls are written as a text (`null_as: NULL`). A null is that
/// text, unquoted; an empty string an empty field (`""` where it is a row's
/// only field, which would otherwise be a blank line, which readers skip); a
/// value that is the text itself is quoted, so a reader that keeps quotes
/// (Postgres's `COPY … FROM … CSV NULL 'NULL'`) tells it from a null.
pub struct NullCsvSink<W: Write> {
    out: io::BufWriter<W>,
    delimiter: u8,
    null: String,
    line: Vec<u8>,
}

impl<W: Write> NullCsvSink<W> {
    pub fn new(w: W, delimiter: u8, null: &str) -> Self {
        NullCsvSink {
            out: io::BufWriter::with_capacity(1 << 20, w),
            delimiter,
            null: null.to_string(),
            line: Vec::new(),
        }
    }

    fn record(&mut self, cells: &mut dyn Iterator<Item = Option<&str>>) -> Result<(), String> {
        self.line.clear();
        let mut count = 0usize;
        for cell in cells {
            if count > 0 {
                self.line.push(self.delimiter);
            }
            count += 1;
            match cell {
                None => self.line.extend_from_slice(self.null.as_bytes()),
                Some(s) => {
                    let quote =
                        s == self.null || s.bytes().any(|b| b == self.delimiter || matches!(b, b'"' | b'\n' | b'\r'));
                    if quote {
                        self.line.push(b'"');
                        for b in s.bytes() {
                            if b == b'"' {
                                self.line.push(b'"');
                            }
                            self.line.push(b);
                        }
                        self.line.push(b'"');
                    } else {
                        self.line.extend_from_slice(s.as_bytes());
                    }
                }
            }
        }
        // A row of one empty string is a blank line, which a CSV reader skips:
        // quoted, it is a row.
        if count == 1 && self.line.is_empty() {
            self.line.extend_from_slice(b"\"\"");
        }
        self.line.push(b'\n');
        self.out.write_all(&self.line).map_err(|e| e.to_string())
    }
}

impl<W: Write> RowSink for NullCsvSink<W> {
    fn begin(&mut self, columns: &[Column]) -> Result<(), String> {
        self.record(&mut columns.iter().map(|c| Some(c.name.as_str())))
    }
    fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String> {
        self.record(&mut cells.map(|c| (!c.is_empty()).then_some(c)))
    }
    fn row_nullable(&mut self, cells: &mut dyn Iterator<Item = Option<&str>>) -> Result<(), String> {
        self.record(cells)
    }
    fn flush(&mut self) -> Result<(), String> {
        self.out.flush().map_err(|e| e.to_string())
    }
}

impl Output for NullCsvSink<Box<dyn Sink>> {
    fn finish(self: Box<Self>) -> Result<Box<dyn Sink>, String> {
        self.out.into_inner().map_err(|e| e.error().to_string())
    }
}

pub struct NdjsonSink<W: Write> {
    out: io::BufWriter<W>,
    keys: Vec<String>,
    types: Vec<Option<CastType>>,
    line: String,
}

impl<W: Write> NdjsonSink<W> {
    pub fn new(w: W) -> Self {
        NdjsonSink { out: io::BufWriter::with_capacity(1 << 20, w), keys: Vec::new(), types: Vec::new(), line: String::new() }
    }
}

/// A cell as a JSON value: a number where its cast says it is one and the
/// text is a JSON number, `null` where it is empty, a string otherwise.
/// JSON's number: `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
fn is_json_number(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = usize::from(b.first() == Some(&b'-'));
    let digits = |i: &mut usize| {
        let start = *i;
        while b.get(*i).is_some_and(u8::is_ascii_digit) {
            *i += 1;
        }
        *i - start
    };
    match b.get(i) {
        Some(b'0') => i += 1,
        Some(b'1'..=b'9') => {
            digits(&mut i);
        }
        _ => return false,
    }
    if b.get(i) == Some(&b'.') {
        i += 1;
        if digits(&mut i) == 0 {
            return false;
        }
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        if digits(&mut i) == 0 {
            return false;
        }
    }
    i == b.len()
}

fn push_json(line: &mut String, cell: &str, ty: Option<CastType>) {
    if cell.is_empty() {
        line.push_str("null");
        return;
    }
    match ty {
        // Canonical after their casts (`7`, `1234.50`), so already JSON numbers.
        Some(CastType::Int | CastType::Decimal(_)) => line.push_str(cell),
        // As written (`1e5`, a value past an f64's precision) where that is a
        // JSON number; what the float cast takes and JSON does not (`.5`, `+5`,
        // `05`, `5.`) is written by value.
        Some(CastType::Float) if is_json_number(cell) => line.push_str(cell),
        Some(CastType::Float) => match cell.parse::<f64>().ok().and_then(serde_json::Number::from_f64) {
            Some(n) => line.push_str(&n.to_string()),
            None => line.push_str(&serde_json::to_string(cell).expect("a string")),
        },
        _ => line.push_str(&serde_json::to_string(cell).expect("a string")),
    }
}

impl<W: Write> RowSink for NdjsonSink<W> {
    fn begin(&mut self, columns: &[Column]) -> Result<(), String> {
        self.keys = columns.iter().map(|c| serde_json::to_string(&c.name).expect("a string")).collect();
        self.types = columns.iter().map(|c| c.ty).collect();
        Ok(())
    }
    fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String> {
        self.row_nullable(&mut cells.map(|c| (!c.is_empty()).then_some(c)))
    }
    fn row_nullable(&mut self, cells: &mut dyn Iterator<Item = Option<&str>>) -> Result<(), String> {
        self.line.clear();
        self.line.push('{');
        for (i, cell) in cells.enumerate() {
            if i > 0 {
                self.line.push(',');
            }
            self.line.push_str(&self.keys[i]);
            self.line.push(':');
            match cell {
                None => self.line.push_str("null"),
                // An empty string, told from a null: `""` where the column is
                // text; a typed column has no empty value but its null.
                Some("") if self.types[i].is_none() => self.line.push_str("\"\""),
                Some(cell) => push_json(&mut self.line, cell, self.types[i]),
            }
        }
        self.line.push_str("}\n");
        self.out.write_all(self.line.as_bytes()).map_err(|e| e.to_string())
    }
    fn flush(&mut self) -> Result<(), String> {
        self.out.flush().map_err(|e| e.to_string())
    }
}

impl Output for NdjsonSink<Box<dyn Sink>> {
    fn finish(self: Box<Self>) -> Result<Box<dyn Sink>, String> {
        self.out.into_inner().map_err(|e| e.error().to_string())
    }
}

/// A compressed output: compressed as it is written, closed before the output
/// it wraps is committed.
#[cfg(feature = "compression")]
enum Compressed {
    Gzip(Option<flate2::write::GzEncoder<Box<dyn Sink>>>),
    Zstd(Option<zstd::stream::write::Encoder<'static, Box<dyn Sink>>>),
}

#[cfg(feature = "compression")]
impl Compressed {
    fn close(&mut self) -> io::Result<Box<dyn Sink>> {
        match self {
            Compressed::Gzip(e) => e.take().expect("open").finish(),
            Compressed::Zstd(e) => e.take().expect("open").finish(),
        }
    }
}

#[cfg(feature = "compression")]
impl Write for Compressed {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Compressed::Gzip(Some(e)) => e.write(buf),
            Compressed::Zstd(Some(e)) => e.write(buf),
            _ => Err(io::Error::other("written after close")),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Compressed::Gzip(Some(e)) => e.flush(),
            Compressed::Zstd(Some(e)) => e.flush(),
            _ => Ok(()),
        }
    }
}

#[cfg(feature = "compression")]
impl Sink for Compressed {
    fn commit(mut self: Box<Self>) -> Result<(), String> {
        self.close().map_err(|e| e.to_string())?.commit()
    }
    fn abort(mut self: Box<Self>) {
        // Whatever the encoder made of it, the output it wraps is not kept.
        if let Ok(inner) = self.close() {
            inner.abort();
        }
    }
}

fn compress(sink: Box<dyn Sink>, c: Compression, loc: &str) -> Result<Box<dyn Sink>, String> {
    match c {
        Compression::None => Ok(sink),
        #[cfg(feature = "compression")]
        Compression::Gzip => Ok(Box::new(Compressed::Gzip(Some(flate2::write::GzEncoder::new(sink, flate2::Compression::default()))))),
        #[cfg(feature = "compression")]
        Compression::Zstd => zstd::stream::write::Encoder::new(sink, 3)
            .map(|e| Box::new(Compressed::Zstd(Some(e))) as Box<dyn Sink>)
            .map_err(|e| format!("{loc}: {e}")),
        #[cfg(not(feature = "compression"))]
        _ => {
            sink.abort();
            Err(format!("{loc}: this build writes no compressed output (build with the `compression` feature, as the image is)"))
        }
    }
}

/// What a Parquet file says wrote it (its `created_by`): the binary, as it
/// names itself once at start ([`set_created_by`]), else this crate.
static CREATED_BY: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Name the program writing files, for the files that record it (Parquet's
/// `created_by`): `dagron-step-csv 0.12.3`. Set once, at start; later calls are
/// ignored. Process-wide, for a binary to call: a library that writes files
/// through this crate gets the name its binary set, or this crate's own.
pub fn set_created_by(name: String) {
    let _ = CREATED_BY.set(name);
}

#[cfg_attr(not(feature = "parquet"), allow(dead_code))]
fn created_by() -> String {
    CREATED_BY.get().cloned().unwrap_or_else(|| format!("dagron-files {}", env!("CARGO_PKG_VERSION")))
}

/// A JSON-lines output written as bytes, a record a line, compressed as its
/// location says: for a step that lands records as it receives them and keeps
/// each one's text as it came (the HTTP extract). Committed or aborted like
/// any output.
pub fn create_json_lines(io: &mut Io, spec: &OutputSpec) -> Result<Box<dyn Sink>, String> {
    if spec.format != Format::Ndjson {
        return Err(format!(
            "{}: records land as JSON lines (.ndjson, .jsonl, or `format: ndjson`), not {}",
            spec.loc,
            spec.format.name()
        ));
    }
    compress(io.create(&spec.loc)?, spec.compression, &spec.loc)
}

/// Create an output for rows.
pub fn create(io: &mut Io, spec: &OutputSpec) -> Result<Box<dyn Output>, String> {
    let sink = compress(io.create(&spec.loc)?, spec.compression, &spec.loc)?;
    match spec.format {
        Format::Csv => match &spec.null {
            Some(null) => Ok(Box::new(NullCsvSink::new(sink, spec.delimiter, null))),
            None => Ok(Box::new(CsvSink::new(sink, spec.delimiter))),
        },
        Format::Ndjson => Ok(Box::new(NdjsonSink::new(sink))),
        #[cfg(feature = "parquet")]
        Format::Parquet => Ok(Box::new(parquet_io::ParquetSink::new(sink, spec.row_group_rows, &spec.loc))),
        #[cfg(not(feature = "parquet"))]
        Format::Parquet => {
            sink.abort();
            Err(format!("{}: this build writes no Parquet (build with the `parquet` feature, as the image is)", spec.loc))
        }
    }
}

// ── dates and times, both ways ───────────────────────────────────────────────

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m as i64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of a day count since 1970-01-01.
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Days since the epoch of a `YYYY-MM-DD` the date cast passed.
pub fn date_days(s: &str) -> Option<i64> {
    let y = s.get(0..4)?.parse().ok()?;
    let m = s.get(5..7)?.parse().ok()?;
    let d = s.get(8..10)?.parse().ok()?;
    Some(days_from_civil(y, m, d))
}

/// Microseconds since the epoch, in UTC, of a timestamp the cast passed. One
/// with no offset is taken as UTC.
pub fn timestamp_micros(s: &str) -> Option<i64> {
    let days = date_days(s.get(0..10)?)?;
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> { s.get(r)?.parse().ok() };
    let (h, mi) = (num(11..13)?, num(14..16)?);
    let mut i = 16;
    let mut sec = 0i64;
    let mut micros = 0i64;
    if b.get(i) == Some(&b':') {
        sec = num(i + 1..i + 3)?;
        i += 3;
        if b.get(i) == Some(&b'.') {
            let digits: String = s[i + 1..].chars().take_while(char::is_ascii_digit).collect();
            i += 1 + digits.len();
            let mut padded = digits.chars().take(6).collect::<String>();
            while padded.len() < 6 {
                padded.push('0');
            }
            micros = padded.parse().ok()?;
        }
    }
    let offset_min = match b.get(i) {
        None | Some(b'Z' | b'z') => 0,
        Some(&sign @ (b'+' | b'-')) => {
            let rest = &s[i + 1..];
            let (oh, om) = match rest.len() {
                5 => (rest.get(0..2)?, rest.get(3..5)?),
                // The hours alone (`+08`), as Postgres writes a `timestamptz`.
                2 => (rest.get(0..2)?, "0"),
                _ => (rest.get(0..2)?, rest.get(2..4)?),
            };
            let m = oh.parse::<i64>().ok()? * 60 + om.parse::<i64>().ok()?;
            if sign == b'+' {
                m
            } else {
                -m
            }
        }
        _ => return None,
    };
    let secs = days * 86_400 + h * 3600 + mi * 60 + sec - offset_min * 60;
    Some(secs * 1_000_000 + micros)
}

/// RFC 3339 in UTC, the fraction only where there is one.
pub fn format_micros(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let frac = us.rem_euclid(1_000_000);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let t = secs.rem_euclid(86_400);
    let base = format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", t / 3600, t % 3600 / 60, t % 60);
    if frac == 0 {
        format!("{base}Z")
    } else {
        let f = format!("{frac:06}");
        format!("{base}.{}Z", f.trim_end_matches('0'))
    }
}

// ── Parquet ──────────────────────────────────────────────────────────────────

#[cfg(feature = "parquet")]
mod parquet_io {
    use super::{date_days, format_micros, timestamp_micros, Column, Output, RowSink, RowSource};
    use crate::io::{Io, Sink};
    use crate::spec::CastType;
    use parquet::basic::{LogicalType, Repetition, TimeUnit, Type as Physical};
    use parquet::data_type::{ByteArray, ByteArrayType, DoubleType, Int32Type, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::serialized_reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::record::reader::RowIter;
    use parquet::record::Field;
    use parquet::schema::types::Type;
    use std::sync::Arc;

    pub struct ParquetSource {
        rows: RowIter<'static>,
        header: Vec<String>,
        loc: String,
        _copy: Option<crate::io::TempCopy>,
    }

    impl ParquetSource {
        pub fn open(io: &mut Io, loc: &str) -> Result<Self, String> {
            // Parquet is read from its footer, so it needs a file to seek in: an
            // object is copied to a temporary file first, and removed after.
            let (file, copy) = io.local_file(loc)?;
            let reader = SerializedFileReader::new(file).map_err(|e| format!("{loc}: {e}"))?;
            let header = reader
                .metadata()
                .file_metadata()
                .schema()
                .get_fields()
                .iter()
                .map(|f| f.name().to_string())
                .collect();
            Ok(ParquetSource { rows: reader.into_iter(), header, loc: loc.to_string(), _copy: copy })
        }
    }

    impl RowSource for ParquetSource {
        fn header(&self) -> &[String] {
            &self.header
        }
        fn read(&mut self, rec: &mut csv::StringRecord) -> Result<bool, String> {
            match self.rows.next() {
                None => Ok(false),
                Some(Err(e)) => Err(format!("{}: {e}", self.loc)),
                Some(Ok(row)) => {
                    rec.clear();
                    for (_, field) in row.get_column_iter() {
                        rec.push_field(&field_text(field));
                    }
                    Ok(true)
                }
            }
        }
    }

    /// A Parquet value as the text the casts read.
    fn field_text(f: &Field) -> String {
        match f {
            Field::Null => String::new(),
            Field::Bool(b) => b.to_string(),
            Field::Byte(v) => v.to_string(),
            Field::Short(v) => v.to_string(),
            Field::Int(v) => v.to_string(),
            Field::Long(v) => v.to_string(),
            Field::UByte(v) => v.to_string(),
            Field::UShort(v) => v.to_string(),
            Field::UInt(v) => v.to_string(),
            Field::ULong(v) => v.to_string(),
            Field::Float(v) => v.to_string(),
            Field::Double(v) => v.to_string(),
            Field::Str(s) => s.clone(),
            Field::Decimal(d) => {
                let bytes = d.data();
                let mut v: i128 = if bytes.first().is_some_and(|b| b & 0x80 != 0) { -1 } else { 0 };
                for b in bytes {
                    v = (v << 8) | i128::from(*b);
                }
                let scale = d.scale().max(0) as u32;
                if scale == 0 {
                    return v.to_string();
                }
                let p = 10i128.pow(scale);
                let sign = if v < 0 { "-" } else { "" };
                let a = v.unsigned_abs();
                format!("{sign}{}.{:0w$}", a / p as u128, a % p as u128, w = scale as usize)
            }
            Field::Date(days) => {
                let (y, m, d) = super::civil_from_days(i64::from(*days));
                format!("{y:04}-{m:02}-{d:02}")
            }
            Field::TimestampMillis(ms) => format_micros(ms * 1000),
            Field::TimestampMicros(us) => format_micros(*us),
            Field::Bytes(b) => b.data().iter().map(|x| format!("{x:02x}")).collect(),
            // Nested values (groups, lists, maps), and half floats: their own
            // rendering, which for nested values is JSON-like text.
            other => other.to_string(),
        }
    }

    enum Buf {
        I64(Vec<i64>),
        I32(Vec<i32>),
        F64(Vec<f64>),
        Bytes(Vec<ByteArray>),
    }

    pub struct ParquetSink {
        sink: Option<Box<dyn Sink>>,
        writer: Option<SerializedFileWriter<Box<dyn Sink>>>,
        columns: Vec<Column>,
        bufs: Vec<Buf>,
        defs: Vec<Vec<i16>>,
        rows: usize,
        row_group_rows: usize,
        loc: String,
    }

    impl ParquetSink {
        pub fn new(sink: Box<dyn Sink>, row_group_rows: usize, loc: &str) -> Self {
            ParquetSink {
                sink: Some(sink),
                writer: None,
                columns: Vec::new(),
                bufs: Vec::new(),
                defs: Vec::new(),
                rows: 0,
                row_group_rows,
                loc: loc.to_string(),
            }
        }

        fn write_group(&mut self) -> Result<(), String> {
            if self.rows == 0 {
                return Ok(());
            }
            let err = |e: parquet::errors::ParquetError| e.to_string();
            let writer = self.writer.as_mut().expect("begun");
            let mut group = writer.next_row_group().map_err(err)?;
            for (buf, defs) in self.bufs.iter_mut().zip(&mut self.defs) {
                let mut col = group.next_column().map_err(err)?.expect("a column per buffer");
                match buf {
                    Buf::I64(v) => col.typed::<Int64Type>().write_batch(v, Some(defs), None).map_err(err)?,
                    Buf::I32(v) => col.typed::<Int32Type>().write_batch(v, Some(defs), None).map_err(err)?,
                    Buf::F64(v) => col.typed::<DoubleType>().write_batch(v, Some(defs), None).map_err(err)?,
                    Buf::Bytes(v) => col.typed::<ByteArrayType>().write_batch(v, Some(defs), None).map_err(err)?,
                };
                col.close().map_err(err)?;
                match buf {
                    Buf::I64(v) => v.clear(),
                    Buf::I32(v) => v.clear(),
                    Buf::F64(v) => v.clear(),
                    Buf::Bytes(v) => v.clear(),
                }
                defs.clear();
            }
            group.close().map_err(err)?;
            self.rows = 0;
            Ok(())
        }
    }

    /// The Parquet type of a column: its cast's, or text.
    fn field(c: &Column) -> Result<Type, String> {
        let (physical, logical, decimal) = match c.ty {
            Some(CastType::Int) => (Physical::INT64, Some(LogicalType::Integer { bit_width: 64, is_signed: true }), None),
            Some(CastType::Decimal(n)) => (
                Physical::INT64,
                Some(LogicalType::Decimal { scale: i32::from(n), precision: 18 }),
                Some(i32::from(n)),
            ),
            Some(CastType::Float) => (Physical::DOUBLE, None, None),
            Some(CastType::Date) => (Physical::INT32, Some(LogicalType::Date), None),
            Some(CastType::Timestamp) => (
                Physical::INT64,
                Some(LogicalType::Timestamp { is_adjusted_to_u_t_c: true, unit: TimeUnit::MICROS(Default::default()) }),
                None,
            ),
            None => (Physical::BYTE_ARRAY, Some(LogicalType::String), None),
        };
        let mut b = Type::primitive_type_builder(&c.name, physical).with_repetition(Repetition::OPTIONAL).with_logical_type(logical);
        if let Some(scale) = decimal {
            b = b.with_precision(18).with_scale(scale);
        }
        b.build().map_err(|e| format!("column {:?}: {e}", c.name))
    }

    impl RowSink for ParquetSink {
        fn begin(&mut self, columns: &[Column]) -> Result<(), String> {
            let fields = columns.iter().map(|c| field(c).map(Arc::new)).collect::<Result<Vec<_>, _>>()?;
            let schema = Type::group_type_builder("schema").with_fields(fields).build().map_err(|e| e.to_string())?;
            let props = WriterProperties::builder()
                .set_compression(parquet::basic::Compression::SNAPPY)
                .set_created_by(super::created_by())
                .build();
            let sink = self.sink.take().expect("begun once");
            self.writer = Some(
                SerializedFileWriter::new(sink, Arc::new(schema), Arc::new(props)).map_err(|e| format!("{}: {e}", self.loc))?,
            );
            self.columns = columns.to_vec();
            self.bufs = columns
                .iter()
                .map(|c| match c.ty {
                    Some(CastType::Int | CastType::Decimal(_) | CastType::Timestamp) => Buf::I64(Vec::new()),
                    Some(CastType::Date) => Buf::I32(Vec::new()),
                    Some(CastType::Float) => Buf::F64(Vec::new()),
                    None => Buf::Bytes(Vec::new()),
                })
                .collect();
            self.defs = vec![Vec::new(); columns.len()];
            Ok(())
        }

        fn row(&mut self, cells: &mut dyn Iterator<Item = &str>) -> Result<(), String> {
            self.row_nullable(&mut cells.map(|c| (!c.is_empty()).then_some(c)))
        }

        fn row_nullable(&mut self, cells: &mut dyn Iterator<Item = Option<&str>>) -> Result<(), String> {
            for (i, cell) in cells.enumerate() {
                // A null; and an empty string where the column is typed, which
                // has no empty value but its null. A text column keeps it.
                let cell = match cell {
                    Some(c) if !c.is_empty() || matches!(self.bufs[i], Buf::Bytes(_)) => c,
                    _ => {
                        self.defs[i].push(0);
                        continue;
                    }
                };
                let col = &self.columns[i];
                let bad = || {
                    format!(
                        "column {:?}: {cell:?} is not {} as its cast left it (a step after the cast changed it?)",
                        col.name,
                        col.ty.map(|t| t.to_string()).unwrap_or_default()
                    )
                };
                match (&mut self.bufs[i], col.ty) {
                    (Buf::I64(v), Some(CastType::Int)) => v.push(cell.parse().map_err(|_| bad())?),
                    (Buf::I64(v), Some(CastType::Decimal(n))) => {
                        // Exactly n decimals after its cast: the digits are the unscaled value.
                        let digits: String = cell.chars().filter(|c| *c != '.').collect();
                        let unscaled: i64 = digits.parse().map_err(|_| bad())?;
                        if n > 0 && !cell.contains('.') {
                            return Err(bad());
                        }
                        v.push(unscaled);
                    }
                    (Buf::I64(v), Some(CastType::Timestamp)) => v.push(timestamp_micros(cell).ok_or_else(bad)?),
                    (Buf::I32(v), _) => v.push(i32::try_from(date_days(cell).ok_or_else(bad)?).map_err(|_| bad())?),
                    (Buf::F64(v), _) => v.push(cell.parse().map_err(|_| bad())?),
                    (Buf::Bytes(v), _) => v.push(ByteArray::from(cell.as_bytes().to_vec())),
                    _ => return Err(bad()),
                }
                self.defs[i].push(1);
            }
            self.rows += 1;
            if self.rows >= self.row_group_rows {
                self.write_group()?;
            }
            Ok(())
        }

        fn flush(&mut self) -> Result<(), String> {
            self.write_group()
        }
    }

    impl Output for ParquetSink {
        fn finish(mut self: Box<Self>) -> Result<Box<dyn Sink>, String> {
            self.write_group()?;
            match self.writer.take() {
                Some(w) => w.into_inner().map_err(|e| format!("{}: {e}", self.loc)),
                // Nothing was begun: the output is the sink as it was.
                None => Ok(self.sink.take().expect("not begun")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::contract;

    #[test]
    fn null_as_is_an_output_option_of_every_format_and_never_empty() {
        let spec = |loc: &str, opts: &str| OutputSpec::new(loc, None, Some(&serde_yaml::from_str(opts).unwrap()), "out");
        // Unquoted, YAML reads NULL as its own null: taken as the text NULL.
        assert_eq!(spec("o.csv", "{ null_as: NULL }").unwrap().null.as_deref(), Some("NULL"));
        assert_eq!(spec("o.csv", "{ null_as: 'NULL' }").unwrap().null.as_deref(), Some("NULL"));
        assert_eq!(spec("o.ndjson", "{ null_as: '\\N' }").unwrap().null.as_deref(), Some("\\N"));
        assert!(spec("o.parquet", "{ null_as: NULL }").unwrap().null.is_some());
        assert!(spec("o.csv", "{}").unwrap().null.is_none(), "unset: a null is an empty cell");
        assert!(spec("o.csv", "{ null_as: '' }").unwrap_err().contains("needs no saying"));
        assert!(spec("o.csv", "{ null_as: 5 }").unwrap_err().contains("is quoted"));
        assert!(spec("o.csv", "{ null_as: 'a,b' }").unwrap_err().contains("cannot hold the delimiter"));
        assert!(spec("o.tsv", "{ null_as: 'a,b' }").is_ok(), "a comma is no delimiter of a TSV's");
        assert!(spec("o.csv", "{ null_as: 'x\"' }").unwrap_err().contains("a quote"));
    }

    #[test]
    fn a_csv_with_a_null_text_tells_a_null_from_an_empty_string() {
        let cols = |names: &[&str]| names.iter().map(|n| Column { name: n.to_string(), ty: None }).collect::<Vec<_>>();
        let mut sink = NullCsvSink::new(Vec::new(), b',', "NULL");
        sink.begin(&cols(&["a", "b", "c"])).unwrap();
        sink.row_nullable(&mut [None, Some(""), Some("x")].into_iter()).unwrap();
        // The text itself quoted, so it reads as no null; quoting as needed.
        sink.row_nullable(&mut [Some("NULL"), Some("x,y"), Some("say \"hi\"")].into_iter()).unwrap();
        // An empty cell from `row` is a null, as everywhere in dagron.
        sink.row(&mut ["", "1", ""].into_iter()).unwrap();
        let text = String::from_utf8(sink.out.into_inner().unwrap()).unwrap();
        assert_eq!(text, "a,b,c\nNULL,,x\n\"NULL\",\"x,y\",\"say \"\"hi\"\"\"\nNULL,1,NULL\n");

        // One column: an empty string is `""`, not a blank line a reader skips.
        let mut one = NullCsvSink::new(Vec::new(), b',', "\\N");
        one.begin(&cols(&["v"])).unwrap();
        for cell in [Some(""), None, Some("a")] {
            one.row_nullable(&mut [cell].into_iter()).unwrap();
        }
        assert_eq!(String::from_utf8(one.out.into_inner().unwrap()).unwrap(), "v\n\"\"\n\\N\na\n");
    }

    #[test]
    fn json_lines_tell_a_null_from_an_empty_string_where_the_rows_do() {
        let mut sink = NdjsonSink::new(Vec::new());
        sink.begin(&[Column { name: "name".into(), ty: None }, Column { name: "n".into(), ty: Some(CastType::Int) }]).unwrap();
        sink.row_nullable(&mut [None, None].into_iter()).unwrap();
        sink.row_nullable(&mut [Some(""), Some("")].into_iter()).unwrap();
        sink.row_nullable(&mut [Some("a"), Some("7")].into_iter()).unwrap();
        // `row`'s empty cell is a null.
        sink.row(&mut ["", "8"].into_iter()).unwrap();
        let text = String::from_utf8(sink.out.into_inner().unwrap()).unwrap();
        assert_eq!(
            text,
            "{\"name\":null,\"n\":null}\n{\"name\":\"\",\"n\":null}\n{\"name\":\"a\",\"n\":7}\n{\"name\":null,\"n\":8}\n"
        );
    }

    #[cfg(feature = "parquet")]
    #[test]
    fn parquet_tells_a_null_from_an_empty_string_where_the_rows_do() {
        use parquet::file::reader::FileReader;
        use parquet::record::Field;
        let dir = std::env::temp_dir().join(format!("dagron-files-null-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("v.parquet");
        let spec = OutputSpec::new(path.to_str().unwrap(), None, None, "out").unwrap();
        let mut io = Io::default();
        let mut out = create(&mut io, &spec).unwrap();
        out.begin(&[Column { name: "name".into(), ty: None }, Column { name: "n".into(), ty: Some(CastType::Int) }]).unwrap();
        out.row_nullable(&mut [None, None].into_iter()).unwrap();
        out.row_nullable(&mut [Some(""), Some("")].into_iter()).unwrap();
        out.row_nullable(&mut [Some("a"), Some("7")].into_iter()).unwrap();
        out.row(&mut ["", "8"].into_iter()).unwrap();
        out.finish().unwrap().commit().unwrap();

        let reader = parquet::file::serialized_reader::SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let rows: Vec<Vec<Field>> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| r.unwrap().get_column_iter().map(|(_, f)| f.clone()).collect())
            .collect();
        assert_eq!(
            rows,
            vec![
                vec![Field::Null, Field::Null],
                vec![Field::Str(String::new()), Field::Null],
                vec![Field::Str("a".into()), Field::Long(7)],
                vec![Field::Null, Field::Long(8)],
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// dagron refuses, on save, every format and option name outside the
    /// contract's lists; the step refuses the same as it starts. Here: every
    /// name on the lists is one the step reads, so dagron never refuses what
    /// the step would take, nor takes what it would refuse.
    #[test]
    fn the_step_reads_exactly_the_contracts_names() {
        for f in contract::FORMATS {
            assert!(Format::from_name(f).is_ok(), "the contract lists format {f:?}");
            assert!(Format::from_name(&f.to_ascii_uppercase()).is_ok(), "in any case: {f:?}");
        }
        assert!(Format::from_name("xlsx").is_err());
        // A value each option takes, and the location a format takes it at.
        let value = |k: &str| match k {
            "delimiter" => "';'",
            "header" => "false",
            "columns" => "[a]",
            "encoding" => "latin1",
            "unknown" => "ignore",
            "sample" => "5",
            "row_group_rows" => "10",
            "null_as" => "'\\N'",
            other => panic!("the contract lists option {other:?}: give it a value here and a format that reads it"),
        };
        let yaml = |k: &str| serde_yaml::from_str::<Yaml>(&format!("{{ {k}: {} }}", value(k))).unwrap();
        let ins = ["a.csv", "a.jsonl", "a.parquet"];
        for k in contract::INPUT_OPTIONS.iter().filter(|k| !matches!(**k, "url" | "format")) {
            let o = yaml(k);
            assert!(ins.iter().any(|loc| InputSpec::new(loc, None, Some(&o), "in").is_ok()), "no input format reads `{k}`");
        }
        for k in contract::OUTPUT_OPTIONS.iter().filter(|k| !matches!(**k, "url" | "format")) {
            let o = yaml(k);
            assert!(ins.iter().any(|loc| OutputSpec::new(loc, None, Some(&o), "out").is_ok()), "no output format writes `{k}`");
        }
        // And nothing else, whatever the format: `url` and `format` are the
        // location's, not options.
        let o = |y: &str| serde_yaml::from_str::<Yaml>(y).unwrap();
        for loc in ins {
            for bad in ["{ quote: \"'\" }", "{ url: x.csv }", "{ format: csv }"] {
                let e = InputSpec::new(loc, None, Some(&o(bad)), "in").unwrap_err();
                assert!(e.contains("is not an option"), "{loc} {bad}: {e}");
                let e = OutputSpec::new(loc, None, Some(&o(bad)), "out").unwrap_err();
                assert!(e.contains("is not an option"), "{loc} {bad}: {e}");
            }
        }
    }

    #[test]
    fn a_float_is_written_to_json_lines_as_it_was_where_json_allows() {
        let json = |cell: &str| {
            let mut line = String::new();
            push_json(&mut line, cell, Some(CastType::Float));
            line
        };
        for kept in ["1e5", "1E-7", "-0.5", "0", "12345678901234567890.123456789", "3.14"] {
            assert_eq!(json(kept), kept, "a JSON number is kept as written");
            assert!(serde_json::from_str::<serde_json::Value>(kept).unwrap().is_number());
        }
        for (cast, written) in [(".5", "0.5"), ("+5", "5.0"), ("05", "5.0"), ("5.", "5.0"), ("-.5e1", "-5.0")] {
            assert_eq!(json(cast), written, "{cast} is not JSON: written by value");
        }
        for not in ["", "-", "1.", ".1", "+1", "01", "1e", "1e+", "--1", "1.2.3", "1x"] {
            assert!(!is_json_number(not), "{not:?}");
        }
    }

    #[test]
    fn a_suffix_says_the_format_and_the_compression() {
        let f = |loc: &str| InputSpec::new(loc, None, None, "in").map(|s| (s.format, s.compression, s.delimiter));
        assert_eq!(f("a.csv").unwrap(), (Format::Csv, Compression::None, b','));
        assert_eq!(f("s3://b/k/a.TSV.gz").unwrap(), (Format::Csv, Compression::Gzip, b'\t'));
        assert_eq!(f("a.jsonl.zst").unwrap(), (Format::Ndjson, Compression::Zstd, b','));
        assert_eq!(f("a.parquet").unwrap(), (Format::Parquet, Compression::None, b','));
        assert_eq!(f("export.txt").unwrap(), (Format::Csv, Compression::None, b','), "anything else is CSV, as before");
        assert!(f("a.json").unwrap_err().contains("format: ndjson"));
        assert!(f("a.parquet.gz").unwrap_err().contains("compresses itself"));
        let s = InputSpec::new("a.json", Some("ndjson"), None, "in").unwrap();
        assert_eq!(s.format, Format::Ndjson);
    }

    #[test]
    fn options_are_checked_against_the_format() {
        let o = |y: &str| serde_yaml::from_str::<Yaml>(y).unwrap();
        let s = InputSpec::new("a.csv", None, Some(&o("{ delimiter: ';', header: false, columns: [a, b], encoding: latin1 }")), "in").unwrap();
        assert_eq!((s.delimiter, s.header, s.columns.as_deref()), (b';', false, Some(&["a".to_string(), "b".to_string()][..])));
        assert_eq!(s.encoding, Some(encoding_rs::WINDOWS_1252));
        assert!(InputSpec::new("a.csv", None, Some(&o("{ delimter: ';' }")), "in").unwrap_err().contains("delimter"));
        assert!(InputSpec::new("a.parquet", None, Some(&o("{ delimiter: ';' }")), "in").unwrap_err().contains("Parquet says"));
        assert!(InputSpec::new("a.ndjson", None, Some(&o("{ unknown: maybe }")), "in").unwrap_err().contains("fail or ignore"));
        assert!(InputSpec::new("a.csv", None, Some(&o("{ columns: [a] }")), "in").unwrap_err().contains("header: false"));
        let w = serde_json::json!({ "url": "s3://b/x.dat", "format": "tsv" });
        let s = InputSpec::from_with(&w, "with.input").unwrap();
        assert_eq!((s.loc.as_str(), s.delimiter), ("s3://b/x.dat", b'\t'));
        assert!(OutputSpec::new("o.parquet", None, Some(&o("{ row_group_rows: 0 }")), "out").is_err());
    }

    fn rows(src: &mut dyn RowSource) -> Vec<Vec<String>> {
        let mut rec = csv::StringRecord::new();
        let mut out = Vec::new();
        while src.read(&mut rec).unwrap() {
            out.push(rec.iter().map(String::from).collect());
        }
        out
    }

    #[test]
    fn json_lines_take_their_columns_from_the_first_records_in_order() {
        let text = "{\"id\": 1, \"who\": {\"name\": \"Ann\", \"tags\": [\"a\"]}, \"ok\": true}\n\n{\"zed\": null, \"id\": 2.50, \"who\": {\"name\": \"Bo\"}}\n";
        let spec = InputSpec::new("x.ndjson", None, None, "in").unwrap();
        let mut src = NdjsonSource::new(Box::new(io::Cursor::new(text.as_bytes().to_vec())), &spec).unwrap();
        assert_eq!(src.header(), ["id", "who.name", "who.tags", "ok", "zed"]);
        // Numbers as written: 2.50 keeps its zero.
        assert_eq!(rows(&mut src), [vec!["1", "Ann", "[\"a\"]", "true", ""], vec!["2.50", "Bo", "", "", ""]]);

        // A key past the sample fails, or is skipped when asked.
        let mut spec = InputSpec::new("x.ndjson", None, None, "in").unwrap();
        spec.sample = 1;
        let mut src = NdjsonSource::new(Box::new(io::Cursor::new(text.as_bytes().to_vec())), &spec).unwrap();
        let mut rec = csv::StringRecord::new();
        assert!(src.read(&mut rec).unwrap());
        assert!(src.read(&mut rec).unwrap_err().contains("line 3 has a key \"zed\""));
        spec.ignore_unknown = true;
        let mut src = NdjsonSource::new(Box::new(io::Cursor::new(text.as_bytes().to_vec())), &spec).unwrap();
        assert_eq!(rows(&mut src).len(), 2);
        let bad = NdjsonSource::new(Box::new(io::Cursor::new(b"[1]\n".to_vec())), &spec);
        assert!(bad.err().unwrap().contains("not a JSON object"));
    }

    #[test]
    fn json_lines_out_are_typed_by_the_casts() {
        let mut sink = NdjsonSink::new(Vec::new());
        sink.begin(&[
            Column { name: "id".into(), ty: Some(CastType::Int) },
            Column { name: "amount".into(), ty: Some(CastType::Decimal(2)) },
            Column { name: "x".into(), ty: Some(CastType::Float) },
            Column { name: "day".into(), ty: Some(CastType::Date) },
            Column { name: "note \"q\"".into(), ty: None },
        ])
        .unwrap();
        sink.row(&mut ["7", "1234.50", ".5", "2026-11-18", "a\"b"].into_iter()).unwrap();
        sink.row(&mut ["", "", "", "", ""].into_iter()).unwrap();
        sink.flush().unwrap();
        let out = String::from_utf8(sink.out.into_inner().unwrap()).unwrap();
        assert_eq!(
            out,
            "{\"id\":7,\"amount\":1234.50,\"x\":0.5,\"day\":\"2026-11-18\",\"note \\\"q\\\"\":\"a\\\"b\"}\n\
             {\"id\":null,\"amount\":null,\"x\":null,\"day\":null,\"note \\\"q\\\"\":null}\n"
        );
        for line in out.lines() {
            serde_json::from_str::<serde_json::Value>(line).expect("every line is JSON");
        }
    }

    #[test]
    fn a_header_less_csv_names_its_columns_and_a_bom_is_not_a_name() {
        let mut src = CsvSource::new(&b"1,a\n2,b\n"[..], "x", b',', false, None).unwrap();
        assert_eq!(src.header(), ["column_1", "column_2"]);
        assert_eq!(rows(&mut src), [vec!["1", "a"], vec!["2", "b"]]);
        let mut src = CsvSource::new(&b"1;a\n"[..], "x", b';', false, Some(vec!["id".into(), "v".into()])).unwrap();
        assert_eq!(src.header(), ["id", "v"]);
        assert_eq!(rows(&mut src), [vec!["1", "a"]]);
        let src = CsvSource::new("\u{feff}id,v\n1,a\n".as_bytes(), "x", b',', true, None).unwrap();
        assert_eq!(src.header(), ["id", "v"]);
    }

    #[test]
    fn windows_1252_decodes_as_it_streams() {
        let bytes: Vec<u8> = b"name\nJos\xe9\nM\xfcller\n".to_vec();
        let mut d = Decode::new(&bytes[..], encoding_rs::WINDOWS_1252);
        let mut s = String::new();
        d.read_to_string(&mut s).unwrap();
        assert_eq!(s, "name\nJosé\nMüller\n");
    }

    #[test]
    fn a_truncated_sequence_ends_in_a_replacement_and_the_reader_stays_at_its_end() {
        // UTF-16LE "n\na" and half a code unit: an odd byte at the end.
        let bytes: Vec<u8> = b"n\x00\n\x00a\x00\n\x00x".to_vec();
        let mut d = Decode::new(&bytes[..], encoding_rs::UTF_16LE);
        let mut s = String::new();
        d.read_to_string(&mut s).unwrap();
        assert_eq!(s, "n\na\n\u{fffd}");
        // Asked again past its end, as a buffered reader does: still the end.
        let mut buf = [0u8; 8];
        assert_eq!(d.read(&mut buf).unwrap(), 0);
        assert_eq!(d.read(&mut buf).unwrap(), 0);
        // And an input that ends cleanly, asked past its end too.
        let mut d = Decode::new(&b"a\x00"[..], encoding_rs::UTF_16LE);
        let mut s = String::new();
        d.read_to_string(&mut s).unwrap();
        assert_eq!((s.as_str(), d.read(&mut buf).unwrap()), ("a", 0));
    }

    #[test]
    fn dates_and_timestamps_round_trip_through_their_numbers() {
        for (y, m, d) in [(1970, 1, 1), (2024, 2, 29), (1969, 12, 31), (2000, 3, 1), (1, 1, 1)] {
            assert_eq!(civil_from_days(days_from_civil(y, m, d)), (y, m, d));
        }
        assert_eq!(date_days("1970-01-02"), Some(1));
        assert_eq!(timestamp_micros("1970-01-01T00:00:01Z"), Some(1_000_000));
        assert_eq!(timestamp_micros("2026-11-18T09:30:00+08:00"), timestamp_micros("2026-11-18T01:30:00Z"));
        assert_eq!(timestamp_micros("2026-11-18 09:30"), timestamp_micros("2026-11-18T09:30:00Z"));
        assert_eq!(timestamp_micros("1970-01-01T00:00:00.25-0030"), Some(30 * 60 * 1_000_000 + 250_000));
        // The hours alone, as Postgres writes a `timestamptz`.
        assert_eq!(timestamp_micros("2026-11-18 09:30:00+08"), timestamp_micros("2026-11-18T01:30:00Z"));
        assert_eq!(timestamp_micros("2026-11-17 09:30:00.5-05"), timestamp_micros("2026-11-17T14:30:00.5Z"));
        assert_eq!(format_micros(timestamp_micros("2026-11-18T09:30:15.125Z").unwrap()), "2026-11-18T09:30:15.125Z");
        assert_eq!(format_micros(-1), "1969-12-31T23:59:59.999999Z");
    }
}
