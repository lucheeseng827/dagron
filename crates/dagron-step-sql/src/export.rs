//! `SQL_MODE=export`: a query's rows, streamed into a file or an object.
//!
//! The extract half of `extract → clean → load`: the rows land where the clean
//! step reads them (`SQL_OUTPUT`, a path or an `s3://`/`gs://`/`az://` URL), as
//! CSV, JSON lines or Parquet, plain or `.gz`/`.zst`, written by `dagron-files`,
//! the same code the clean step reads them with. Never stdout, and never whole
//! in memory: the result streams from the store to the output a chunk at a
//! time, and the output appears only once the last row is in (a local file is
//! renamed into place, an object's multipart upload completed). A failed or
//! stopped export leaves nothing behind.
//!
//! **Postgres, through `COPY (…) TO STDOUT`.** The server writes every value as
//! text, in its own canonical form (`490.30`, `2026-11-18`, `2026-11-18
//! 09:30:00+00`), so no type needs a driver's support; and COPY is the fastest
//! way out of Postgres. One distinction does not survive, as it does not
//! anywhere in dagron's cells: an empty string and NULL are both an empty cell
//! (null in JSON lines and Parquet).
//!
//! **No deadline of its own.** `SQL_TIMEOUT_SECS` is not applied: an export
//! runs as long as its rows take, and the task's `timeout_secs` bounds it (a
//! task past it is stopped, and a stop cancels the COPY). The session's time
//! zone is UTC, so a re-run of the same query writes the same bytes (with an
//! `ORDER BY`, the same rows in the same order).
//!
//! **Types at the edges.** The query is described first, and each column's
//! Postgres type types the output where a format records types (Parquet):
//! integers as INT64, floats as DOUBLE, `date` as DATE, `timestamp(tz)` as
//! TIMESTAMP. `numeric` stays text, exactly as Postgres wrote it (its scale is
//! the clean step's `decimal(N)` to give); `boolean` is `true`/`false`.
//!
//! Other stores unload through their own statements, run as `exec`: ClickHouse
//! `INSERT INTO FUNCTION s3(…)`, Snowflake `COPY INTO @stage`, BigQuery
//! `EXPORT DATA`, Redshift `UNLOAD`. Each is faster at scale than any client.

use anyhow::{bail, Context, Result};
use dagron_files::formats::{self, Column, OutputSpec};
use dagron_files::CastType;
use dagron_step_sql::{Engine, Settings};

use crate::stop;

/// What the export reads and where it lands, resolved before anything runs: a
/// location the step cannot write is refused before the store is asked.
pub(crate) struct Target {
    pub(crate) spec: OutputSpec,
}

impl Target {
    /// `SQL_OUTPUT` (a path or a URL), `SQL_OUTPUT_FORMAT` (else the suffix:
    /// `.csv`, `.ndjson`, `.parquet`, then `.gz`/`.zst`), `SQL_OUTPUT_OPTIONS`
    /// (a YAML mapping: `delimiter`, `row_group_rows`).
    pub(crate) fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Target> {
        let var = |k: &str| get(k).filter(|v| !v.trim().is_empty());
        let loc = var("SQL_OUTPUT").context(
            "SQL_MODE=export needs SQL_OUTPUT: where the rows land, a path or a URL \
             (s3://lake/raw/orders/ds=2026-11-18/orders.parquet)",
        )?;
        let opts = match var("SQL_OUTPUT_OPTIONS") {
            None => None,
            Some(text) => Some(
                serde_yaml::from_str::<serde_yaml::Value>(&text)
                    .with_context(|| format!("SQL_OUTPUT_OPTIONS is not YAML: {text}"))?,
            ),
        };
        let spec = OutputSpec::new(loc.trim(), var("SQL_OUTPUT_FORMAT").as_deref(), opts.as_ref(), "SQL_OUTPUT")
            .map_err(anyhow::Error::msg)?;
        Ok(Target { spec })
    }

    /// A `step: sql-export` task's `with.output`: a path or a URL, or
    /// `{ url, format, …options }`, as the clean step's locations are.
    pub(crate) fn from_with(output: &serde_json::Value) -> Result<Target> {
        let spec = OutputSpec::from_with(output, "with.output").map_err(anyhow::Error::msg)?;
        Ok(Target { spec })
    }
}

/// The type a Postgres column's values carry into a typed output, by the name
/// the server gives its type. `None` is text, written as Postgres wrote it.
fn postgres_type(name: &str) -> Option<CastType> {
    match name.to_ascii_uppercase().as_str() {
        "INT2" | "INT4" | "INT8" | "SMALLINT" | "INTEGER" | "BIGINT" | "OID" => Some(CastType::Int),
        "FLOAT4" | "FLOAT8" | "REAL" | "DOUBLE PRECISION" => Some(CastType::Float),
        "DATE" => Some(CastType::Date),
        "TIMESTAMP" | "TIMESTAMPTZ" => Some(CastType::Timestamp),
        _ => None,
    }
}

fn is_bool(name: &str) -> bool {
    matches!(name.to_ascii_uppercase().as_str(), "BOOL" | "BOOLEAN")
}

/// The query as COPY takes it: one statement, without the semicolon that may
/// end it.
/// The statement without what may follow its last token: whitespace, comments
/// and `;`s. `SELECT 1; -- the day` is `SELECT 1`, which `describe` and the
/// COPY both take; left in, the `;` would be a syntax error inside `COPY (…)`
/// that `describe` had let through. Strings, quoted identifiers, dollar quotes
/// and comments are skipped as Postgres reads them, so a `;` or a `--` inside
/// one is kept. Anything left unterminated is kept whole, for Postgres to say.
fn statement_body(statement: &str) -> &str {
    let b = statement.as_bytes();
    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
    let mut i = 0;
    // The end of the last byte that is neither whitespace, a comment nor `;`.
    let mut end = 0;
    while i < b.len() {
        let c = b[i];
        let next = b.get(i + 1).copied();
        if c == b'-' && next == Some(b'-') {
            i = statement[i..].find('\n').map_or(b.len(), |n| i + n);
            continue;
        }
        if c == b'/' && next == Some(b'*') {
            // Block comments nest in Postgres.
            let (mut depth, mut j) = (1, i + 2);
            while j < b.len() && depth > 0 {
                match (b[j], b.get(j + 1).copied()) {
                    (b'/', Some(b'*')) => (depth, j) = (depth + 1, j + 2),
                    (b'*', Some(b'/')) => (depth, j) = (depth - 1, j + 2),
                    _ => j += 1,
                }
            }
            if depth > 0 {
                return statement.trim();
            }
            i = j;
            continue;
        }
        let quoted_to = match c {
            b'\'' | b'"' => {
                // `''` (or `""`) is the quote itself; in an E'…' string a
                // backslash escapes the byte after it.
                let escapes = c == b'\'' && i > 0 && matches!(b[i - 1], b'e' | b'E') && (i < 2 || !ident(b[i - 2]));
                let mut j = i + 1;
                loop {
                    match b.get(j) {
                        None => return statement.trim(),
                        Some(b'\\') if escapes => j += 2,
                        Some(&q) if q == c && b.get(j + 1) == Some(&c) => j += 2,
                        Some(&q) if q == c => break Some(j + 1),
                        Some(_) => j += 1,
                    }
                }
            }
            b'$' if i == 0 || !ident(b[i - 1]) => {
                // `$tag$…$tag$`, the tag empty or an identifier; `$1` is no tag.
                let tag_end = statement[i + 1..].find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_')).map(|n| i + 1 + n);
                match tag_end {
                    Some(t) if b[t] == b'$' && !b.get(i + 1).is_some_and(u8::is_ascii_digit) => {
                        let tag = &statement[i..=t];
                        match statement[t + 1..].find(tag) {
                            Some(n) => Some(t + 1 + n + tag.len()),
                            None => return statement.trim(),
                        }
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        match quoted_to {
            Some(j) => {
                end = j;
                i = j;
            }
            None => {
                if c != b';' && !c.is_ascii_whitespace() {
                    end = i + 1;
                }
                i += 1;
            }
        }
    }
    statement[..end].trim()
}

fn copy_query(statement: &str) -> Result<String> {
    let q = statement_body(statement);
    if q.is_empty() {
        bail!("SQL_STATEMENT is empty");
    }
    // The query on lines of its own, so a `-- comment` that ends it ends
    // there, and not in the middle of COPY's own syntax.
    Ok(format!("COPY (\n{q}\n) TO STDOUT WITH (FORMAT csv, HEADER)"))
}

/// One piece of COPY's output, or the word that it ended: a stream that closes
/// without it was cut off, and its rows are not committed.
enum Piece {
    Bytes(Vec<u8>),
    End,
}

/// COPY's output, read as one stream on the writer's thread.
struct Pieces {
    rx: tokio::sync::mpsc::Receiver<Piece>,
    buf: Vec<u8>,
    at: usize,
    ended: bool,
}

impl std::io::Read for Pieces {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if self.at < self.buf.len() {
                let n = out.len().min(self.buf.len() - self.at);
                out[..n].copy_from_slice(&self.buf[self.at..self.at + n]);
                self.at += n;
                return Ok(n);
            }
            if self.ended {
                return Ok(0);
            }
            match self.rx.blocking_recv() {
                Some(Piece::Bytes(b)) => (self.buf, self.at) = (b, 0),
                Some(Piece::End) => self.ended = true,
                None => return Err(std::io::Error::other("the export stopped before its last row")),
            }
        }
    }
}

/// COPY's CSV with its NULLs marked. Postgres writes a NULL as an unquoted
/// empty field and an empty string as `""`; a CSV reader makes both one empty
/// cell, and skips the blank line a one-column NULL is, losing the row. Each
/// unquoted empty field after the header is passed on as a NUL byte instead,
/// which no text Postgres writes can hold (`text` refuses it): the cell
/// [`NULL`] is a NULL, and an empty cell an empty string.
struct NullFields<R> {
    inner: R,
    in_quotes: bool,
    /// The field being read has a byte, a quote included (`""` is no NULL).
    filled: bool,
    /// Past the header: its fields are column names, never NULL.
    body: bool,
    out: Vec<u8>,
    at: usize,
}

/// The cell [`NullFields`] makes of a NULL.
const NULL: &str = "\0";

impl<R: std::io::Read> NullFields<R> {
    fn new(inner: R) -> Self {
        NullFields { inner, in_quotes: false, filled: false, body: false, out: Vec::new(), at: 0 }
    }
}

impl<R: std::io::Read> std::io::Read for NullFields<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.at == self.out.len() {
            let mut chunk = [0u8; 64 << 10];
            let n = self.inner.read(&mut chunk)?;
            if n == 0 {
                return Ok(0);
            }
            self.out.clear();
            self.at = 0;
            let chunk = &chunk[..n];
            // The bytes between marks are copied as runs, not one by one.
            let mut run = 0;
            for (i, &b) in chunk.iter().enumerate() {
                if self.in_quotes {
                    // A doubled quote inside a value closes and reopens it:
                    // the state is right either way.
                    self.in_quotes = b != b'"';
                    continue;
                }
                match b {
                    b'"' => {
                        self.in_quotes = true;
                        self.filled = true;
                    }
                    b',' | b'\n' => {
                        if self.body && !self.filled {
                            self.out.extend_from_slice(&chunk[run..i]);
                            self.out.push(0);
                            run = i;
                        }
                        self.filled = false;
                        self.body |= b == b'\n';
                    }
                    _ => self.filled = true,
                }
            }
            self.out.extend_from_slice(&chunk[run..]);
        }
        let n = buf.len().min(self.out.len() - self.at);
        buf[..n].copy_from_slice(&self.out[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// The output finished but not yet published, and its rows: `run` publishes
/// it once it knows no stop came.
type Written = (Box<dyn dagron_files::io::Sink>, u64);

/// Write COPY's CSV, as it arrives, to the output: on its own thread, since
/// writing to an object store blocks on a runtime of its own.
fn write(
    pieces: Pieces,
    spec: &OutputSpec,
    columns: Vec<Column>,
    bools: Vec<bool>,
    opened: tokio::sync::oneshot::Sender<()>,
) -> Result<Written, String> {
    // The output first, and only then the COPY (`opened`): an output the step
    // cannot open fails it before the query runs, not after its first row.
    let mut io = dagron_files::io::Io::default();
    let mut out = formats::create(&mut io, spec)?;
    let _ = opened.send(());
    // NULLs marked where it matters: where the output says how to write one
    // (`null_as`), so each is told from an empty string, and in one column,
    // whose NULL is a blank line a CSV reader skips. Elsewhere a NULL and an
    // empty string are one empty cell, as COPY's CSV read plainly has them,
    // and the stream is not rewritten.
    let keep_null = spec.null.is_some();
    let input: Box<dyn std::io::Read + Send> =
        if keep_null || columns.len() == 1 { Box::new(NullFields::new(pieces)) } else { Box::new(pieces) };
    let mut src = formats::CsvSource::new(input, &spec.loc, b',', true, None)?;
    use formats::RowSource;
    let got: Vec<&str> = src.header().iter().map(String::as_str).collect();
    let want: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    if got != want {
        return Err(format!("COPY's columns ({}) are not the described ones ({})", got.join(", "), want.join(", ")));
    }
    out.begin(&columns)?;
    let mut rec = csv::StringRecord::new();
    let mut rows = 0u64;
    let typed = spec.format == formats::Format::Parquet;
    while src.read(&mut rec)? {
        // Postgres's `infinity` and `-infinity` have no date or timestamp in
        // Parquet: said plainly, with what to do, rather than as a cast error.
        if typed {
            for (cell, c) in rec.iter().zip(&columns) {
                let dated = matches!(c.ty, Some(CastType::Date | CastType::Timestamp));
                if dated && matches!(cell, "infinity" | "-infinity") {
                    return Err(format!(
                        "column {:?} holds {cell}, which a Parquet DATE or TIMESTAMP cannot: map it in the query \
                         (NULLIF({0}, '{cell}')), or export to CSV or JSON lines, which keep it as text",
                        c.name
                    ));
                }
            }
        }
        let mut cells = rec.iter().zip(&bools).map(|(cell, &b)| match (b, cell) {
            (_, NULL) => None,
            (true, "t") => Some("true"),
            (true, "f") => Some("false"),
            (_, other) => Some(other),
        });
        if keep_null {
            out.row_nullable(&mut cells)?;
        } else {
            // Unsaid, a NULL and an empty string are one empty cell, as
            // everywhere in dagron.
            out.row(&mut cells.map(|c| c.unwrap_or("")))?;
        }
        rows += 1;
    }
    Ok((out.finish()?, rows))
}

/// Publish a finished output unless a stop has come: the one decision, taken on
/// the thread that then commits, with nothing between the two. A stop recorded
/// before it aborts the output (`Err` is the signal); one recorded after it
/// finds the output being published, and it is: a commit cannot be half undone,
/// and what it publishes is whole. `stopping` is [`stop::stopping`], a
/// parameter so the decision can be tested without a signal.
fn publish(
    sink: Box<dyn dagron_files::io::Sink>,
    stopping: impl FnOnce() -> Option<stop::Signal>,
) -> Result<Result<(), String>, stop::Signal> {
    if let Some(signal) = stopping() {
        sink.abort();
        return Err(signal);
    }
    Ok(sink.commit())
}

/// Run the export: describe the query, stream its COPY into the output, and
/// commit the output once the last row is in.
pub(crate) async fn run(settings: &Settings, statement: &str, target: Target) -> Result<()> {
    // A statement cancelled by a stop fails with the store's own words for
    // it; the stop is what ended it, and says so (exit 143), as `run` does
    // for the other modes.
    match export(settings, statement, target).await {
        Err(e) if e.downcast_ref::<stop::Stopped>().is_none() => match stop::stopping() {
            Some(signal) => Err(stop::stopped(signal, stopped_because(&e))),
            None => Err(e),
        },
        done => done,
    }
}

/// What a stop that ended the export in an error left: nothing, unless the
/// error was the commit's, which an object store may have completed anyway.
fn stopped_because(e: &anyhow::Error) -> String {
    if e.downcast_ref::<CommitFailed>().is_some() {
        format!("{e:#}")
    } else {
        format!("a cancel was sent; nothing was committed: {e:#}")
    }
}

/// Publishing the output failed. A local file was then not renamed into
/// place; an object store's upload may have completed with only its answer
/// lost, so its outcome is not known.
#[derive(Debug)]
struct CommitFailed(String);

impl std::fmt::Display for CommitFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "publishing the output failed ({}); an object store may have completed the upload all the same: check the destination",
            self.0
        )
    }
}

impl std::error::Error for CommitFailed {}

async fn export(settings: &Settings, statement: &str, target: Target) -> Result<()> {
    use futures_util::TryStreamExt;
    use sqlx::{Column as _, ConnectOptions, Connection, Executor, TypeInfo};

    let engine = settings.engine;
    match engine {
        Engine::Postgres => {}
        Engine::Redshift => bail!(
            "SQL_MODE=export streams through Postgres's COPY TO STDOUT, which Redshift does not \
             have. Unload with Redshift's own statement as SQL_MODE=exec: UNLOAD ('SELECT …') TO \
             's3://…' IAM_ROLE '…' FORMAT PARQUET"
        ),
        other => bail!(
            "SQL_MODE=export reads Postgres (through COPY) for now; {other:?} unloads faster \
             through its own statement, run as SQL_MODE=exec: ClickHouse INSERT INTO FUNCTION \
             s3(…), Snowflake COPY INTO @stage, BigQuery EXPORT DATA, Databricks INSERT \
             OVERWRITE DIRECTORY, or the store's COPY/UNLOAD"
        ),
    }
    let copy = copy_query(statement)?;
    let with_password = |dsn: &str| crate::connectable(dsn, settings.password.as_deref(), &settings.var("PASSWORD"));
    let (tagged, tag) = crate::tag_connection(&settings.dsn, engine);
    let options = with_password(&tagged)?
        .parse::<sqlx::postgres::PgConnectOptions>()
        .context("reading SQL_DSN")?
        .log_slow_statements(log::LevelFilter::Info, std::time::Duration::from_secs(1));
    let mut conn = sqlx::PgConnection::connect_with(&options).await.context("connecting to Postgres")?;
    // The same text for the same values whoever runs it: UTC, ISO dates.
    // And read-only: `COPY (DELETE … RETURNING *)` would otherwise delete the
    // rows it lands, before the output is published, and lose them if it is
    // not. An export reads; a statement that writes is refused by Postgres.
    sqlx::raw_sql("SET TIME ZONE 'UTC'; SET DateStyle = 'ISO, YMD'; SET default_transaction_read_only = on")
        .execute(&mut conn)
        .await
        .context("setting the session's time zone")?;

    // A stop cancels the statement from a second connection, by this one's
    // name: from here on, so a `describe` waiting on a lock is cancelled too.
    let mut _on_stop = None;
    let cancels = match crate::postgres_cancel(tag) {
        Some(cancel) => {
            let untagged = with_password(&settings.dsn)?;
            match stop::on_stop(move || crate::send_wire_cancel(untagged, cancel)).await {
                Ok(guard) => {
                    _on_stop = Some(guard);
                    true
                }
                Err(signal) => return Err(stop::stopped(signal, "nothing had been read from the store")),
            }
        }
        None => false,
    };

    // The columns and their types, before a row is read.
    // The same text the COPY runs: what may follow the last token taken off.
    let described = conn.describe(statement_body(statement)).await.context("describing the statement")?;
    let columns: Vec<Column> = described
        .columns()
        .iter()
        .map(|c| Column { name: c.name().to_string(), ty: postgres_type(c.type_info().name()) })
        .collect();
    if columns.is_empty() {
        bail!("the statement returns no columns: SQL_MODE=export needs a query (SELECT …)");
    }
    let bools: Vec<bool> = described.columns().iter().map(|c| is_bool(c.type_info().name())).collect();

    let (tx, rx) = tokio::sync::mpsc::channel::<Piece>(16);
    let (opened_tx, opened) = tokio::sync::oneshot::channel();
    let spec = target.spec.clone();
    let writer = tokio::task::spawn_blocking(move || {
        write(Pieces { rx, buf: Vec::new(), at: 0, ended: false }, &spec, columns, bools, opened_tx)
    });
    // The sender lives in the read: if a stop drops the read part-way, the
    // writer sees the stream close without its end, and commits nothing.
    let read = async move {
        // Not until the writer has its output open: one it cannot open fails
        // the step before the query runs (the writer's own error says why).
        if opened.await.is_err() {
            return Ok(());
        }
        let mut stream = conn.copy_out_raw(&copy).await.context("starting the COPY")?;
        loop {
            // Raced against the writer stopping (its own error says why): a
            // writer that failed is not waited on for the server's next chunk,
            // which a slow query can be long in sending.
            let piece = tokio::select! {
                piece = stream.try_next() => piece.context("reading the COPY")?,
                () = tx.closed() => return Ok(()),
            };
            let Some(piece) = piece else { break };
            if tx.send(Piece::Bytes(piece.to_vec())).await.is_err() {
                return Ok(());
            }
        }
        let _ = tx.send(Piece::End).await;
        Ok::<(), anyhow::Error>(())
    };
    let read = tokio::select! {
        done = read => done,
        signal = stop::requested() => Err(stop::stopped(signal, if cancels {
            "a cancel was sent for its COPY; nothing was committed".to_string()
        } else {
            "its COPY could not be cancelled and may still be running; nothing was committed".to_string()
        })),
    };
    // Whatever the read ended with, the writer is told: without the end marker
    // it aborts, and nothing is left at the output.
    let written = writer.await.context("the writer thread")?;
    if let Err(e) = read {
        // The writer can have everything yet: a stop that came just after the
        // end marker was sent. Its sink is aborted on a blocking thread, as
        // below; dropped here, an object's would abort on this async one,
        // which its runtime does not allow.
        if let Ok((sink, _)) = written {
            let _ = tokio::task::spawn_blocking(move || sink.abort()).await;
        }
        return Err(e);
    }
    let (sink, rows) = written.map_err(anyhow::Error::msg)?;
    // Published only now, and only if no stop came while the last rows were
    // written: decided on the blocking thread that commits (an object's upload
    // is completed, or aborted, on a runtime of its own), just before it does.
    match tokio::task::spawn_blocking(move || publish(sink, stop::stopping)).await.context("the writer thread")? {
        Err(signal) => return Err(stop::stopped(signal, "every row was read, and nothing was committed")),
        Ok(committed) => committed.map_err(|e| anyhow::Error::new(CommitFailed(e)))?,
    }
    // A stop after the decision: the output stands, whole, and the step says
    // what it did rather than claim it was stopped.
    if let Some(signal) = stop::stopping() {
        tracing::warn!(signal = signal.name, output = %target.spec.loc, "stopped as the output was published: it stands");
    }
    tracing::info!(rows, output = %target.spec.loc, format = target.spec.format.name(), "exported");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn a_stop_says_nothing_was_committed_unless_the_commit_failed() {
        let copy = anyhow::anyhow!("reading the COPY: canceling statement due to user request");
        assert!(stopped_because(&copy).starts_with("a cancel was sent; nothing was committed"));
        let commit = anyhow::Error::new(CommitFailed("s3://lake/x.parquet: connection reset".into()));
        let said = stopped_because(&commit);
        assert!(!said.contains("nothing was committed") && said.contains("check the destination"), "{said}");
    }

    #[test]
    fn a_stop_before_publication_leaves_nothing_and_none_publishes() {
        let dir = std::env::temp_dir().join(format!("dagron-step-sql-publish-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let target = dir.join("out.csv");
        let mut io = dagron_files::io::Io::default();
        let term = stop::Signal { name: "SIGTERM", number: 15 };

        let mut sink = io.create(target.to_str().unwrap()).unwrap();
        sink.write_all(b"a\n1\n").unwrap();
        assert_eq!(publish(sink, || Some(term)), Err(term));
        assert!(!target.exists(), "a stop decided first: nothing published");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "and nothing left beside it");

        let mut sink = io.create(target.to_str().unwrap()).unwrap();
        sink.write_all(b"a\n1\n").unwrap();
        assert_eq!(publish(sink, || None), Ok(Ok(())));
        assert_eq!(std::fs::read(&target).unwrap(), b"a\n1\n", "no stop at the decision: published");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_query_is_copied_without_its_semicolon() {
        assert_eq!(copy_query("SELECT 1;\n").unwrap(), "COPY (\nSELECT 1\n) TO STDOUT WITH (FORMAT csv, HEADER)");
        assert_eq!(copy_query(" SELECT a FROM t ;; ").unwrap(), "COPY (\nSELECT a FROM t\n) TO STDOUT WITH (FORMAT csv, HEADER)");
        assert_eq!(copy_query("SELECT 1 -- the day's\n").unwrap(), "COPY (\nSELECT 1\n) TO STDOUT WITH (FORMAT csv, HEADER)");
        assert!(copy_query(" ; ").is_err());
        assert!(copy_query(" -- only a comment\n;").is_err());
    }

    #[test]
    fn every_null_is_marked_and_an_empty_string_or_a_quoted_value_is_not() {
        use std::io::Read;
        let read = |copy: &[u8], chunk: usize| {
            // Fed a few bytes at a time, as COPY's pieces come: the state
            // carries across them.
            struct Trickle<'a>(&'a [u8], usize);
            impl Read for Trickle<'_> {
                fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                    let n = self.0.len().min(self.1).min(buf.len());
                    buf[..n].copy_from_slice(&self.0[..n]);
                    self.0 = &self.0[n..];
                    Ok(n)
                }
            }
            let mut out = String::new();
            NullFields::new(Trickle(copy, chunk)).read_to_string(&mut out).unwrap();
            out
        };
        for chunk in [1, 2, 3, 1 << 20] {
            // One column: a NULL is a blank line, kept; `""` is an empty string.
            assert_eq!(read(b"v\na\n\n\"\"\nd\n\n", chunk), "v\na\n\0\n\"\"\nd\n\0\n", "chunk {chunk}");
            // Several: a NULL first, last, between; `""` and a quoted comma kept.
            assert_eq!(read(b"a,b,c\n,\"\",x\n1,,\"y,z\"\n\"\",2,\n", chunk), "a,b,c\n\0,\"\",x\n1,\0,\"y,z\"\n\"\",2,\0\n", "chunk {chunk}");
            // Inside quotes, blank lines and doubled quotes are the value's.
            assert_eq!(read(b"v\n\"a\n\nb\"\n\"x\"\"\n,\"\n", chunk), "v\n\"a\n\nb\"\n\"x\"\"\n,\"\n", "chunk {chunk}");
        }
        // The header's fields are names, never NULL.
        assert_eq!(read(b"a,b\n", 4), "a,b\n");
    }

    #[test]
    fn a_statement_ends_at_its_last_token() {
        for (statement, body) in [
            ("SELECT 1; -- the end", "SELECT 1"),
            ("SELECT 1;\n;\n-- a\n/* b ; */\n", "SELECT 1"),
            ("SELECT 1 /* a /* nested */ ; */", "SELECT 1"),
            ("SELECT ';--x' AS s;", "SELECT ';--x' AS s"),
            ("SELECT 'it''s;' AS s; -- c", "SELECT 'it''s;' AS s"),
            ("SELECT E'a\\';' AS s;", "SELECT E'a\\';' AS s"),
            ("SELECT \"a;b\" FROM t;", "SELECT \"a;b\" FROM t"),
            ("SELECT $$a;b$$ AS s; -- c", "SELECT $$a;b$$ AS s"),
            ("SELECT $fn$ -- not a comment ; $fn$ AS s;", "SELECT $fn$ -- not a comment ; $fn$ AS s"),
            ("SELECT a$1 FROM t WHERE x = $1;", "SELECT a$1 FROM t WHERE x = $1"),
            ("SELECT 'café'; -- é", "SELECT 'café'"),
            ("SELECT 1; SELECT 2;", "SELECT 1; SELECT 2"),
        ] {
            assert_eq!(statement_body(statement), body, "{statement:?}");
        }
        // Unterminated: kept whole, for Postgres to report.
        assert_eq!(statement_body("SELECT 'open; "), "SELECT 'open;");
        assert_eq!(statement_body("SELECT 1 /* open"), "SELECT 1 /* open");
    }

    #[test]
    fn postgres_types_become_the_output_s() {
        assert_eq!(postgres_type("INT8"), Some(CastType::Int));
        assert_eq!(postgres_type("float8"), Some(CastType::Float));
        assert_eq!(postgres_type("DATE"), Some(CastType::Date));
        assert_eq!(postgres_type("TIMESTAMPTZ"), Some(CastType::Timestamp));
        assert_eq!(postgres_type("NUMERIC"), None, "text, as Postgres wrote it");
        assert_eq!(postgres_type("TEXT"), None);
        assert!(is_bool("BOOL") && !is_bool("TEXT"));
    }

    #[test]
    fn the_output_is_resolved_before_anything_runs() {
        let env = |pairs: &'static [(&'static str, &'static str)]| move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string());
        let t = Target::from_env(env(&[("SQL_OUTPUT", "s3://lake/raw/orders/ds=2026-11-18/orders.parquet")])).unwrap();
        assert_eq!(t.spec.format, formats::Format::Parquet);
        let t = Target::from_env(env(&[("SQL_OUTPUT", "out.data"), ("SQL_OUTPUT_FORMAT", "ndjson")])).unwrap();
        assert_eq!(t.spec.format, formats::Format::Ndjson);
        let e = Target::from_env(env(&[])).err().unwrap().to_string();
        assert!(e.contains("SQL_OUTPUT"), "{e}");
        let e = Target::from_env(env(&[("SQL_OUTPUT", "o.csv"), ("SQL_OUTPUT_OPTIONS", "{ quote: x }")])).err().unwrap().to_string();
        assert!(e.contains("not an option"), "{e}");
    }
}
