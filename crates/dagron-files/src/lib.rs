//! dagron-files: data files read and written as rows, wherever they are.
//!
//! CSV (any delimiter, with or without a header, in any encoding), JSON lines
//! and Parquet, plain or `.gz`/`.zst`, from a local path or an object store
//! (`s3://`, `gs://`, `az://`, `file://`), one file or every file a pattern
//! matches. Every step that reads or lands data files shares it: the clean
//! step (`dagron-step-csv`) and the extract steps, so a file one writes is a
//! file the other reads, by the same rules.
//!
//! - [`formats`]: rows in ([`formats::RowSource`]) and out
//!   ([`formats::RowSink`]), with a location's format and options.
//! - [`io`]: bytes in and out, local or object storage. An output appears only
//!   when it is committed: a local file is renamed into place, an object's
//!   multipart upload completed; anything else leaves nothing behind.
//!
//! Text inside, types at the edges: a cell is text, and a column's type
//! ([`CastType`], the recipe language's casts) says how a typed format writes
//! it (`decimal(2)` as Parquet's DECIMAL, a number in JSON lines).
//!
//! Lean by default (local CSV and JSON lines); `object-store`, `parquet` and
//! `compression` are features.
pub mod formats;
pub mod io;

pub use dagron_recipe::CastType;

/// The recipe language's helpers these modules use: its casts' rules for a
/// typed cell, and its wildcard match for a pattern input.
pub(crate) use dagron_recipe as spec;
