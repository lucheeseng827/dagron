//! dagron-extract: the extract steps' configuration, parsed and checked, with
//! no I/O.
//!
//! Four steps land a source's data as files for the clean step to read:
//!
//! - `step: sql-export` ([`sql`]), `dagron-step-sql`'s export: a query's rows
//!   from Postgres into CSV, JSON lines or Parquet.
//! - `step: http-extract` ([`http`]), `dagron-step-http`: a JSON API paged
//!   through, its records landed as JSON lines.
//! - `step: file-fetch` ([`fetch`]), `dagron-step-fetch`: a file drop (SFTP,
//!   FTPS, HTTPS) copied byte for byte.
//! - `step: connector` ([`connector`]), `dagron-step-connector`: a SaaS source
//!   read by an existing connector image (Airbyte's protocol), each stream
//!   landed as JSON lines.
//!
//! One lands nothing: `step: sql-parity` ([`parity`]), `dagron-step-sql`'s check
//! that a relation holds the same rows on two stores.
//!
//! dagron-core checks a step task's `with:` by these rules wherever a workflow
//! comes in (saved, synced, run), and each step reads its `with:` by the same
//! ones as it starts. Like `dagron-recipe` for the clean step, this crate holds
//! no client, driver or file code, so dagron carries none of it.

pub mod connector;
pub mod fetch;
pub mod http;
pub mod parity;
pub mod sql;

/// What a `{{ … }}` placeholder becomes while a value is checked: text that is
/// a valid name, header and parameter, so a field that is text is checked
/// around it.
pub(crate) const MARK: &str = "__dagron_placeholder__";

/// Whether a JSON or YAML text holds a `{{ … }}` placeholder, filled in when
/// the workflow is expanded.
pub(crate) fn holds_placeholder(s: &str) -> bool {
    s.find("{{").is_some_and(|open| s[open..].contains("}}"))
}

/// `text` with each `{{ … }}` replaced by [`MARK`] and the placeholder's own
/// name (`{{ offset_param }}` is `__dagron_placeholder__offset_param`), as
/// letters, digits and `_`: two placeholders stay two values, which may differ
/// once filled, and one placeholder written twice stays one value.
pub(crate) fn mark_placeholders(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find("{{") {
        let Some(close) = rest[open..].find("}}") else { break };
        out.push_str(&rest[..open]);
        out.push_str(MARK);
        let name = &rest[open + 2..open + close];
        out.extend(name.trim().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }));
        rest = &rest[open + close + 2..];
    }
    out.push_str(rest);
    out
}
