//! dagron-step-sql — run one SQL statement as a workflow task.
//!
//! Invoked as a task `command`. Reads the statement from `SQL_STATEMENT` (or
//! `SQL_STATEMENT_FILE`), runs it against `SQL_ENGINE`, and honours the output
//! contract in [`dagron_step_sql`]: nothing to stdout in `exec`, one bounded
//! value in `scalar`, NDJSON into `$DAGRON_ARTIFACTS` in `rows`, a file at
//! `SQL_OUTPUT` in `export`.
//!
//! As a `step: sql-export` task it is configured by its `with:` instead
//! (`DAGRON_STEP_WITH`, JSON, which dagron fills): an export, its `engine`,
//! `dsn` (which names the user), `query` and `output` read by
//! [`dagron_extract::sql`], the
//! rules dagron checks the `with:` by when the workflow is saved. The variables that would say the same are refused beside
//! it; the password is still `SQL_PASSWORD`, from a secret.
//!
//! `dagron-step-sql parity` is the other command a task runs: it compares one
//! relation's rows on two stores (see `parity_driver`). `dagron-step-sql receipt` is
//! for a person: it checks the receipt that such a comparison kept.
//!
//! Stopped by SIGTERM, which is how dagron cancels a run, either of a task's commands
//! cancels the statement it is waiting on and exits `128 + signal` (see `stop`).

mod api_driver;
mod duckdb_driver;
#[cfg(feature = "export")]
mod export;
mod parity_driver;
mod receipt;
mod stop;

use anyhow::{bail, Context, Result};
use dagron_step_sql::{
    artifacts_dir, scalar_for_stdout, Budget, Mode, Settings, Transport, DEFAULT_MAX_BYTES,
    DEFAULT_MAX_ROWS,
};
// Only the wire transports re-encode rows; the HTTP path copies the store's own
// JSONEachRow lines through, so this is unused in a default build.
#[cfg(any(feature = "mysql", feature = "postgres"))]
use dagron_step_sql::ndjson_line;

#[tokio::main]
async fn main() {
    // `--version` first: for it nothing is read and nothing is started.
    if dagron_logging::version_requested("dagron-step-sql") {
        return;
    }
    dagron_logging::init_step("dagron-step-sql");
    stop::install();
    // What an exported Parquet file says wrote it.
    #[cfg(feature = "export")]
    dagron_files::formats::set_created_by(dagron_logging::version_line("dagron-step-sql"));

    let mut args = std::env::args_os().skip(1);
    let result = match args.next().as_deref().and_then(|arg| arg.to_str()) {
        // `dagron-step-sql parity`: the same transports, two stores, one verdict.
        Some("parity") => parity_driver::main().await,
        // `dagron-step-sql receipt`: the evidence of one, checked with no store.
        Some("receipt") => {
            let files: Vec<_> = args.collect();
            // The word that there is none is no receipt that is not good.
            let checked = match receipt::none_there(&files) {
                Some(why) => Err((1, why)),
                None => dagron_receipt::command(&files),
            };
            match checked {
                Ok(good) => {
                    print!("{good}");
                    Ok(())
                }
                Err((status, why)) => {
                    eprintln!("{why}");
                    std::process::exit(status.into());
                }
            }
        }
        _ => step().await,
    };
    if let Err(e) = result {
        // As `main() -> Result` would print it, with the stop's own exit status.
        eprintln!("Error: {e:?}");
        std::process::exit(e.downcast_ref::<stop::Stopped>().map_or(1, |s| s.signal.exit_code()));
    }
}

/// A `step: sql-export` task's `with:`: the variables it says, and where the
/// rows land.
struct StepWith {
    vars: Vec<(&'static str, String)>,
    // Read by the export, which a build without the `export` feature refuses
    // (an export is all a `with:` asks for).
    #[cfg_attr(not(feature = "export"), allow(dead_code))]
    output: serde_json::Value,
}

impl StepWith {
    /// `DAGRON_STEP_WITH`, when the task is a step task: read by the rules
    /// dagron checked it by, with the variables that would say the same
    /// refused beside it.
    fn from_env() -> Result<Option<StepWith>> {
        let Some(raw) = std::env::var("DAGRON_STEP_WITH").ok().filter(|v| !v.trim().is_empty()) else {
            return Ok(None);
        };
        if let Some(k) = dagron_extract::sql::ENV.iter().find(|k| std::env::var_os(k).is_some()) {
            bail!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone");
        }
        let with: serde_json::Value =
            serde_json::from_str(&raw).context("DAGRON_STEP_WITH is not JSON")?;
        let Some(map) = with.as_object() else {
            bail!("DAGRON_STEP_WITH is a mapping ({})", dagron_extract::sql::KEYS.join(", "));
        };
        let vars = dagron_extract::sql::vars(map).map_err(anyhow::Error::msg)?;
        let output = map.get("output").cloned().unwrap_or(serde_json::Value::Null);
        Ok(Some(StepWith { vars, output }))
    }

    /// A variable as `with:` says it, or as the environment does where `with:`
    /// has nothing to say (`SQL_PASSWORD`).
    fn var(&self, k: &str) -> Option<String> {
        if dagron_extract::sql::ENV.contains(&k) {
            return self.vars.iter().find(|(name, _)| *name == k).map(|(_, v)| v.clone());
        }
        std::env::var(k).ok()
    }
}

/// One statement, run as a task.
async fn step() -> Result<()> {
    let with = StepWith::from_env()?;
    let get = |k: &str| match &with {
        Some(w) => w.var(k),
        None => std::env::var(k).ok(),
    };
    let settings = Settings::from_env("SQL_", get)?;
    let mode = Mode::parse(get("SQL_MODE").as_deref())?;

    let statement = match get("SQL_STATEMENT_FILE").filter(|s| !s.trim().is_empty()) {
        Some(f) => std::fs::read_to_string(&f).with_context(|| format!("reading {f}"))?,
        None => get("SQL_STATEMENT")
            .filter(|s| !s.trim().is_empty())
            .context("SQL_STATEMENT (or SQL_STATEMENT_FILE) is required")?,
    };

    // Resolve the artifact path BEFORE running anything. A statement that runs
    // and then discovers it has nowhere to put its rows has already done its
    // work — and in `rows` mode that work is usually the expensive half.
    let out_path = if mode.needs_artifacts() {
        let dir = artifacts_dir(|k| std::env::var(k).ok())?;
        let name = std::env::var("SQL_OUTPUT_NAME").unwrap_or_else(|_| "result.ndjson".into());
        Some(std::path::Path::new(&dir).join(name))
    } else {
        None
    };

    // `export` lands a query's rows in a file or an object: its own path, with
    // its output resolved before anything runs, as the artifact path is below.
    if mode == Mode::Export {
        #[cfg(feature = "export")]
        {
            let target = match &with {
                Some(w) => export::Target::from_with(&w.output)?,
                None => export::Target::from_env(get)?,
            };
            return export::run(&settings, &statement, target).await;
        }
        #[cfg(not(feature = "export"))]
        bail!(
            "SQL_MODE=export: this build writes no files (build with the `export` feature, as \
             the image is)"
        );
    }

    let budget = Budget::new(
        env_u64("SQL_MAX_ROWS", DEFAULT_MAX_ROWS)?,
        env_u64("SQL_MAX_BYTES", DEFAULT_MAX_BYTES)?,
    );

    // Created before anything runs, like the path above: a statement that fails
    // drops the sink, and a dropped sink removes its temp file.
    let mut sink = out_path.map(RowSink::create).transpose()?;
    run(&settings, &statement, mode, sink.as_mut(), budget).await?;
    if let Some(mut sink) = sink {
        sink.commit()?;
        tracing::info!(rows = sink.rows, path = %sink.describe(), "wrote NDJSON");
    }
    Ok(())
}

/// Run one statement against the store `settings` names.
///
/// Every transport honours the same contract: nothing kept in `exec` and
/// `script`, one bounded value printed in `scalar`, and in `rows` each admitted
/// row handed to `sink`, which the caller commits once the whole result is in.
/// `sink` is `Some` exactly when `mode` is `rows`.
pub(crate) async fn run(
    settings: &Settings,
    statement: &str,
    mode: Mode,
    sink: Option<&mut RowSink>,
    budget: Budget,
) -> Result<()> {
    debug_assert_eq!(sink.is_some(), mode == Mode::Rows, "a sink exactly when rows are kept");
    if mode == Mode::Export {
        bail!("SQL_MODE=export runs on its own path, not as a statement's result");
    }
    let engine = settings.engine;
    // A stop that came before anything ran: start nothing, rather than a statement
    // only to cancel it.
    if let Some(signal) = stop::stopping() {
        return Err(stop::stopped(signal, "nothing had been sent to the store"));
    }
    let done = match engine.transport() {
        Transport::Http if mode == Mode::Script => bail!(
            "SQL_MODE=script needs a wire transport: {engine:?} is reached over HTTP, which runs \
             one statement per request. Run each statement as its own task instead — sending \
             the script anyway would run its first statement and drop the rest."
        ),
        Transport::Http => run_http(settings, statement, mode, sink, budget).await,
        Transport::MySql | Transport::Postgres => run_wire(settings, statement, mode, sink, budget).await,
        Transport::Api(api) => api_driver::run(api, settings, statement, mode, sink, budget).await,
        Transport::DuckDb => duckdb_driver::run(settings, statement, mode).await,
    };
    // The stop sends its cancels before it wakes the transports, so a cancelled
    // statement can fail first, with the store's own word for it ("canceling
    // statement due to user request"). A failure while stopping is the stop's.
    match done {
        Err(e) if e.downcast_ref::<stop::Stopped>().is_none() => match stop::stopping() {
            Some(signal) => Err(stop::stopped(
                signal,
                format!("a cancel was sent for its statement, which then ended: {e:#}"),
            )),
            None => Err(e),
        },
        done => done,
    }
}

fn env_u64(key: &str, default: u64) -> Result<u64> {
    match std::env::var(key).ok().filter(|s| !s.trim().is_empty()) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse()
            .with_context(|| format!("{key} must be a non-negative integer, got '{raw}'")),
    }
}

/// SQL over HTTP — ClickHouse `:8123` and anything else that takes a
/// statement in a request body.
///
/// The statement goes in the body rather than the query string: a URL-encoded
/// statement shows up in every access log between here and the store, and a
/// long one runs into URL length limits at the worst possible time.
///
/// The response body is **streamed**, never buffered. Which mode is running
/// decides how much of it is read at all: `exec` reads none of it, `scalar`
/// stops after the first line, and `rows` holds one line at a time.
async fn run_http(
    settings: &Settings,
    statement: &str,
    mode: Mode,
    sink: Option<&mut RowSink>,
    budget: Budget,
) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(settings.timeout_secs))
        .build()
        .context("building the HTTP client")?;

    // The query is named, so a stop can kill it by name: ClickHouse runs it to the
    // end otherwise, whether or not anyone is still reading. A name is unique, so
    // the kill can only ever reach this step's own query. The DSN's own
    // `query_id`, if it sets one, is kept and used.
    let given = reqwest::Url::parse(&settings.dsn)
        .ok()
        .and_then(|u| u.query_pairs().find(|(k, _)| k == "query_id").map(|(_, v)| v.into_owned()));
    let query_id = given.clone().unwrap_or_else(stop::unique_name);
    let kill = kill_query(&client, settings, &query_id);
    let _on_stop = match stop::on_stop(move || kill.send_logged()).await {
        Ok(guard) => guard,
        Err(signal) => return Err(stop::stopped(signal, format!("KILL QUERY was sent for query {query_id}"))),
    };
    let named = if given.is_some() { None } else { Some(query_id.as_str()) };
    tokio::select! {
        done = http_statement(&client, settings, statement, mode, sink, budget, named) => done,
        signal = stop::requested() => Err(stop::stopped(signal, format!("KILL QUERY was sent for query {query_id}"))),
    }
}

/// `KILL QUERY` for one query id, as the stop sends it: with the step's own
/// credentials, to the DSN the query went to, less any `query_id` it sets.
fn kill_query(client: &reqwest::Client, settings: &Settings, query_id: &str) -> KillQuery {
    // A ClickHouse string literal: backslash and quote escaped. The step's own
    // names need neither; a `query_id` from the DSN might.
    let literal = query_id.replace('\\', "\\\\").replace('\'', "\\'");
    let mut req = client
        .post(without_query_id(&settings.dsn))
        .timeout(stop::CANCEL_BOUND)
        .body(format!("KILL QUERY WHERE query_id = '{literal}'"));
    if let Some(user) = &settings.user {
        req = req.header("X-ClickHouse-User", user);
    }
    if let Some(pw) = &settings.password {
        req = req.header("X-ClickHouse-Key", pw);
    }
    KillQuery { req, query_id: query_id.to_string() }
}

/// `dsn` without its `query_id` parameter, the others kept. A kill sent with the DSN's
/// `query_id` would carry the id of the query it is killing, and ClickHouse refuses a
/// new query under the id of one still running, so the query would run on.
fn without_query_id(dsn: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(dsn) else { return dsn.to_string() };
    if !url.query_pairs().any(|(k, _)| k == "query_id") {
        return dsn.to_string();
    }
    let kept: Vec<(String, String)> =
        url.query_pairs().filter(|(k, _)| k != "query_id").map(|(k, v)| (k.into_owned(), v.into_owned())).collect();
    url.set_query(None);
    if !kept.is_empty() {
        url.query_pairs_mut().extend_pairs(kept);
    }
    url.to_string()
}

struct KillQuery {
    req: reqwest::RequestBuilder,
    query_id: String,
}

impl KillQuery {
    async fn send_logged(self) {
        match self.req.send().await {
            Ok(resp) if resp.status().is_success() => tracing::warn!(query_id = %self.query_id, "killed the query"),
            Ok(resp) => tracing::warn!(
                query_id = %self.query_id,
                status = resp.status().as_u16(),
                "KILL QUERY was refused, so the query may still be running"
            ),
            Err(e) => tracing::warn!(
                query_id = %self.query_id,
                error = %e,
                "KILL QUERY did not get through, so the query may still be running"
            ),
        }
    }
}

/// The statement itself, over HTTP. `query_id` names it on the URL, unless the
/// DSN already does.
async fn http_statement(
    client: &reqwest::Client,
    settings: &Settings,
    statement: &str,
    mode: Mode,
    sink: Option<&mut RowSink>,
    mut budget: Budget,
    query_id: Option<&str>,
) -> Result<()> {
    // ClickHouse answers JSONEachRow natively, which is NDJSON — so `rows` mode
    // is a copy rather than a re-encode, and the budget is applied line by line
    // as each line arrives off `bytes_stream()`. Nothing here holds the whole
    // body, so the budget bounds the read and not only the write.
    let want_rows = !matches!(mode, Mode::Exec);
    let body = if want_rows {
        format!("{} FORMAT JSONEachRow", statement.trim().trim_end_matches(';'))
    } else {
        statement.to_string()
    };

    let mut req = client.post(&settings.dsn).body(body);
    if let Some(id) = query_id {
        req = req.query(&[("query_id", id)]);
    }
    if let Some(user) = &settings.user {
        req = req.header("X-ClickHouse-User", user);
    }
    if let Some(pw) = &settings.password {
        req = req.header("X-ClickHouse-Key", pw);
    }
    let resp = req.send().await.context("sending the statement")?;
    let status = resp.status();
    if !status.is_success() {
        // A failing store answers with a message rather than a result set — but
        // nothing forces that, and the whole point of streaming the success path
        // is not to take the store's word for how much it is about to send. So
        // the snippet is read off the stream and cut off as it arrives.
        bail!("the store returned {status}: {}", error_snippet(resp).await);
    }

    match mode {
        Mode::Script => unreachable!("refused before any request is sent: see `main`"),
        Mode::Export => unreachable!("export runs on its own path (export.rs)"),
        Mode::Exec => {
            // Not read at all. `exec` keeps nothing, and a successful INSERT or
            // DDL body is not part of this step's contract — so dropping the
            // response here is the difference between a bounded read and one
            // that depends on what the store felt like returning.
            drop(resp);
            tracing::info!("statement executed");
            Ok(())
        }
        Mode::Scalar => {
            let first = scalar_row(resp.bytes_stream(), &mut budget).await?;
            let v: serde_json::Value = serde_json::from_str(&first)
                .context("the store did not answer with JSONEachRow")?;
            let obj = v.as_object().context("expected one JSON object per row")?;
            if obj.len() != 1 {
                bail!(
                    "SQL_MODE=scalar needs exactly one column, got {}. A gate compares one \
                     value; use SQL_MODE=rows for anything wider.",
                    obj.len()
                );
            }
            let raw = obj.values().next().map(render).unwrap_or_default();
            println!("{}", scalar_for_stdout(&raw)?);
            Ok(())
        }
        Mode::Rows => {
            let sink = sink.expect("rows mode passes a sink");
            // Each line is admitted and written as it arrives, so memory holds
            // one row rather than the result set — and the write still lands in
            // a temp file that is renamed into place only if every row was
            // admitted, so an over-budget result leaves nothing at the path.
            for_each_line(resp.bytes_stream(), &mut budget, |line| {
                sink.write_row(line)?;
                Ok(Flow::Continue)
            })
            .await
        }
    }
}

/// The most of a failed response's body this step will read before giving up on
/// it. The status is the news; the body is context, and context is worth a
/// bounded read, not an unbounded one.
const MAX_ERROR_SNIPPET_BYTES: usize = 2048;

/// A bounded snippet of a failed response's body.
///
/// `resp.text()` here would buffer whatever the store sent on its way to
/// reporting a failure, which is the same unbounded read the success path no
/// longer does.
async fn error_snippet(resp: reqwest::Response) -> String {
    use futures_util::stream::StreamExt;

    let mut buf: Vec<u8> = Vec::new();
    let mut stream = resp.bytes_stream();
    while buf.len() < MAX_ERROR_SNIPPET_BYTES {
        match stream.next().await {
            Some(Ok(chunk)) => {
                // Truncate the chunk rather than the accumulated buffer: chunk
                // sizes are the transport's business, and appending a whole one
                // before cutting it back would make the bound depend on them.
                let room = MAX_ERROR_SNIPPET_BYTES - buf.len();
                let bytes = chunk.as_ref();
                buf.extend_from_slice(&bytes[..room.min(bytes.len())]);
            }
            // A body that will not read does not change what the status says,
            // and failing here would replace the store's error with ours.
            Some(Err(_)) | None => break,
        }
    }
    // A cut mid-character is why this is lossy rather than a `from_utf8`.
    String::from_utf8_lossy(&buf).into_owned()
}

/// Refusal shared by both transports when `scalar` is handed more than one row.
///
/// Printing the first of several rows is worse than failing: the value looks
/// like an answer, a downstream `when:` gates on it, and which row won depends
/// on an ordering the statement never declared.
const SCALAR_MULTIROW: &str = "SQL_MODE=scalar needs exactly one row, and the statement returned \
     more than one. A gate that reads the first of several rows decides on whichever row the \
     store happened to send first — add a LIMIT 1 or an aggregate, or use SQL_MODE=rows.";


/// Read the one row `scalar` is allowed, and prove it was the only one.
///
/// Reads at most **two** lines: the answer, and one more to establish there was
/// no second row. Stopping at the first is what bounds memory, and it was also
/// what let a two-row result print row one as if it were the answer. One extra
/// line settles the cardinality, and `Flow::Stop` drops the stream there — so
/// the read stays bounded at two rows rather than the result set.
async fn scalar_row<S, B, E>(stream: S, budget: &mut Budget) -> Result<String>
where
    S: futures_util::stream::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
    E: std::error::Error + Send + Sync + 'static,
{
    let mut first: Option<String> = None;
    let mut extra = false;
    for_each_line(stream, budget, |line| {
        if first.is_none() {
            first = Some(line.to_string());
            Ok(Flow::Continue)
        } else {
            extra = true;
            Ok(Flow::Stop)
        }
    })
    .await?;
    if extra {
        bail!("{SCALAR_MULTIROW}");
    }
    first.context("the statement returned no rows")
}

/// Whether the line consumer wants the rest of the stream.
enum Flow {
    Continue,
    /// Stop reading and drop the stream. `scalar` wants the first line and
    /// nothing after it.
    Stop,
}

/// Pull NDJSON lines off a byte stream, admitting each against the budget as it
/// completes.
///
/// This is the read-side half of the output contract. `on_line` is called with
/// one complete line at a time and never sees a line the budget refused, and the
/// first refusal returns — dropping the stream — so an over-budget result stops
/// arriving rather than being read in full and rejected afterwards. Resident
/// memory is one line plus one chunk.
async fn for_each_line<S, B, E, F>(stream: S, budget: &mut Budget, mut on_line: F) -> Result<()>
where
    S: futures_util::stream::Stream<Item = std::result::Result<B, E>>,
    B: AsRef<[u8]>,
    E: std::error::Error + Send + Sync + 'static,
    F: FnMut(&str) -> Result<Flow>,
{
    use futures_util::stream::StreamExt;

    let mut stream = std::pin::pin!(stream);
    let mut pending: Vec<u8> = Vec::new();
    // Bytes of `pending` already handed to `on_line`, and bytes already searched
    // for a newline. Tracking the second is what keeps a line split across N
    // chunks from being rescanned from the start N times.
    let mut start = 0usize;
    let mut scanned = 0usize;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("reading the result stream")?;
        pending.extend_from_slice(chunk.as_ref());

        while let Some(offset) = pending[scanned..].iter().position(|&b| b == b'\n') {
            let end = scanned + offset;
            let stop = {
                let line = std::str::from_utf8(&pending[start..end])
                    .context("the store's result is not valid UTF-8")?;
                emit(line, budget, &mut on_line)?
            };
            start = end + 1;
            scanned = start;
            if stop {
                return Ok(());
            }
        }
        // One compaction per chunk rather than one per line: dropping the
        // consumed prefix shifts at most what is left of this chunk.
        pending.drain(..start);
        start = 0;
        scanned = pending.len();
        // What is left is a row still arriving. Without this, a store answering
        // with one enormous line would buffer all of it — no line completes, so
        // `admit` never runs.
        budget.check_pending(pending.len())?;
    }

    // A body whose last line carries no trailing newline still carries a row.
    // `str::lines()` yielded it, and dropping it here would silently lose one.
    if !pending.is_empty() {
        let line = std::str::from_utf8(&pending).context("the store's result is not valid UTF-8")?;
        emit(line, budget, &mut on_line)?;
    }
    Ok(())
}

/// Admit one complete line and hand it on. Blank lines are skipped rather than
/// charged: a trailing newline at the end of a result set is not a row.
fn emit(
    line: &str,
    budget: &mut Budget,
    on_line: &mut impl FnMut(&str) -> Result<Flow>,
) -> Result<bool> {
    if line.trim().is_empty() {
        return Ok(false);
    }
    // `+ 1` for the newline the line will carry wherever it lands.
    budget.admit(line.len() + 1)?;
    Ok(matches!(on_line(line)?, Flow::Stop))
}

/// An artifact written a row at a time, and moved into place only once the whole
/// result has been admitted.
///
/// Rows go to a sibling temp file first. That holds two things true at once that
/// otherwise pull against each other: memory carries one row rather than the
/// result set, *and* an over-budget statement still leaves **nothing** at the
/// artifact path — a refusal drops the temp file rather than leaving a partial
/// artifact to be cleaned up, which is exactly what the budget exists to avoid.
pub(crate) struct RowSink {
    target: SinkTarget,
    /// Rows written so far.
    pub(crate) rows: u64,
}

enum SinkTarget {
    File {
        path: std::path::PathBuf,
        tmp: std::path::PathBuf,
        file: std::io::BufWriter<std::fs::File>,
        committed: bool,
    },
    /// The parity check's: a few rows it reads back itself, never written
    /// anywhere. The budget still admits every row before it lands here.
    Memory(Vec<String>),
}

impl RowSink {
    pub(crate) fn create(path: std::path::PathBuf) -> Result<Self> {
        // A dotfile sibling: the same directory, so the rename is within one
        // filesystem and therefore atomic, and hidden so a collector walking the
        // artifact directory does not pick up a result still being written.
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "result.ndjson".into());
        let tmp = path.with_file_name(format!(".{name}.partial"));
        let file =
            std::fs::File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
        Ok(RowSink {
            target: SinkTarget::File { path, tmp, file: std::io::BufWriter::new(file), committed: false },
            rows: 0,
        })
    }

    pub(crate) fn memory() -> Self {
        RowSink { target: SinkTarget::Memory(Vec::new()), rows: 0 }
    }

    /// Write one NDJSON line, adding the newline if the caller's line does not
    /// carry one — the HTTP path copies lines without their terminator, the wire
    /// path re-encodes them with it.
    pub(crate) fn write_row(&mut self, line: &str) -> Result<()> {
        use std::io::Write;
        self.rows += 1;
        match &mut self.target {
            SinkTarget::File { tmp, file, .. } => {
                let write = |f: &mut std::io::BufWriter<std::fs::File>| -> std::io::Result<()> {
                    f.write_all(line.as_bytes())?;
                    if !line.ends_with('\n') {
                        f.write_all(b"\n")?;
                    }
                    Ok(())
                };
                write(file).with_context(|| format!("writing {}", tmp.display()))
            }
            SinkTarget::Memory(lines) => {
                lines.push(line.trim_end_matches('\n').to_string());
                Ok(())
            }
        }
    }

    pub(crate) fn commit(&mut self) -> Result<()> {
        use std::io::Write;
        let SinkTarget::File { path, tmp, file, committed } = &mut self.target else {
            return Ok(());
        };
        file.flush().with_context(|| format!("flushing {}", tmp.display()))?;
        std::fs::rename(&*tmp, &*path)
            .with_context(|| format!("renaming {} into place", tmp.display()))?;
        *committed = true;
        Ok(())
    }

    /// Where the rows went, for a log line.
    pub(crate) fn describe(&self) -> String {
        match &self.target {
            SinkTarget::File { path, .. } => path.display().to_string(),
            SinkTarget::Memory(_) => "memory".into(),
        }
    }

    /// The rows a memory sink holds, each one NDJSON line.
    pub(crate) fn into_lines(self) -> Vec<String> {
        match &self.target {
            SinkTarget::Memory(lines) => lines.clone(),
            SinkTarget::File { .. } => Vec::new(),
        }
    }
}

impl Drop for RowSink {
    fn drop(&mut self) {
        if let SinkTarget::File { tmp, committed: false, .. } = &self.target {
            // Every error path lands here, a budget refusal included. Leaving the
            // partial file behind would put an over-budget result in the artifact
            // directory under another name.
            let _ = std::fs::remove_file(tmp);
        }
    }
}

/// A JSON value as the text a gate compares or an NDJSON field holds.
fn render(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// SQL over a wire protocol — the MySQL and Postgres families, via sqlx.
///
/// Rows are **streamed**: `fetch` yields them as the driver decodes them, so the
/// budget sees each row as it arrives. `fetch_all` had the entire result set in
/// memory before the first `admit` ran, which made the budget a bound on the
/// write only.
#[cfg(any(feature = "mysql", feature = "postgres"))]
async fn run_wire(
    settings: &Settings,
    statement: &str,
    mode: Mode,
    sink: Option<&mut RowSink>,
    budget: Budget,
) -> Result<()> {
    use sqlx::ConnectOptions;

    let engine = settings.engine;
    // The password is applied to the DSN here rather than being carried in it,
    // which is the whole point of the PASSWORD variable: the value is masked by
    // name everywhere it might be printed, and the DSN never holds it.
    let with_password = |dsn: &str| connectable(dsn, settings.password.as_deref(), &settings.var("PASSWORD"));
    let (tagged, tag) = tag_connection(&settings.dsn, engine);
    let dsn = with_password(&tagged)?;

    // One connection, one statement, no pool: a step process runs exactly one
    // query and then exits. The connection outlives the row stream borrowing it,
    // which is why it is bound here rather than inside a block.
    sqlx::any::install_default_drivers();
    // sqlx warns of a statement that took a second or more, and a warning is
    // what a step logs by default (`init_step`). The Docker and Kubernetes
    // executors keep a task's stderr in its output, so a slow `scalar` would
    // put that line beside its value, where a `when:` reads both: a slow
    // statement is said at `info` here, with the step's other progress.
    let options = dsn
        .parse::<sqlx::any::AnyConnectOptions>()
        .with_context(|| format!("connecting to {engine:?}"))?
        .log_slow_statements(log::LevelFilter::Info, std::time::Duration::from_secs(1));
    let mut conn = <sqlx::AnyConnection as sqlx::Connection>::connect_with(&options)
        .await
        .with_context(|| format!("connecting to {engine:?}"))?;

    // A stop cancels the statement from a second connection, where that can be
    // done without any risk of reaching another client's: see `wire_cancel`.
    let mut cancels = false;
    let mut _on_stop = None;
    if let Some(cancel) = wire_cancel(&mut conn, engine, tag).await {
        let untagged = with_password(&settings.dsn)?;
        match stop::on_stop(move || send_wire_cancel(untagged, cancel)).await {
            Ok(guard) => (cancels, _on_stop) = (true, Some(guard)),
            Err(signal) => return Err(stop::stopped(signal, "a cancel was sent for its statement")),
        }
    }
    tokio::select! {
        done = wire_statement(conn, statement, mode, sink, budget) => done,
        signal = stop::requested() => Err(stop::stopped(signal, if cancels {
            "a cancel was sent for its statement".to_string()
        } else {
            format!("its statement could not be cancelled, and may still be running on {engine:?}: {}", why_no_cancel(engine))
        })),
    }
}

/// Name a Postgres connection for this step alone, `application_name` =
/// `dagron-step-sql/<pid>-<nanos>-<n>`, unless the DSN names it already.
///
/// The name is how a stop finds this step's statement from a second connection.
/// A backend pid would not do: behind a transaction-pooling proxy (PgBouncer, a
/// hosted pooler) consecutive statements can run on different backends, and the
/// pid read before the statement can belong to another client's query by the
/// time it is cancelled. The proxy sets each client's `application_name` on the
/// backend serving it, so the name follows the statement wherever it runs.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn tag_connection(dsn: &str, engine: dagron_step_sql::Engine) -> (String, Option<String>) {
    if engine != dagron_step_sql::Engine::Postgres {
        return (dsn.to_string(), None);
    }
    // A socket's `user@/db` is no URL to the parser: its user goes in the
    // query first, or the connection would go untagged and uncancellable.
    let dsn = &socket_user_in_query(dsn).unwrap_or_else(|| dsn.to_string());
    let Ok(mut url) = reqwest::Url::parse(dsn) else { return (dsn.to_string(), None) };
    if url.query_pairs().any(|(k, _)| k == "application_name") {
        return (dsn.to_string(), None);
    }
    let name = stop::unique_name();
    url.query_pairs_mut().append_pair("application_name", &name);
    (url.to_string(), Some(name))
}

/// The statement that cancels a Postgres connection's query from another
/// connection, by the `application_name` [`tag_connection`] gave it.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn postgres_cancel(tag: Option<String>) -> Option<String> {
    // The name is the step's own (letters, digits, `/` and `-`), so it is
    // safe as a literal.
    tag.map(|name| {
        format!(
            "SELECT pg_cancel_backend(pid) FROM pg_stat_activity \
             WHERE application_name = '{name}' AND pid <> pg_backend_pid()"
        )
    })
}

/// The statement a stop sends, on a second connection, to cancel this one's.
///
/// * **Postgres**: every backend carrying this step's name (`tag_connection`).
/// * **Redshift**: the backend's pid, read now. Its `pg_stat_activity` has no
///   `application_name` to find it by, and a pooler in front of Redshift is rare.
/// * **MySQL, StarRocks, Doris**: none. A connection id is a pid's twin, with the
///   same hazard behind a multiplexing proxy (ProxySQL), and no proxy-proof name
///   to use instead.
#[cfg(any(feature = "mysql", feature = "postgres"))]
async fn wire_cancel(
    conn: &mut sqlx::AnyConnection,
    engine: dagron_step_sql::Engine,
    tag: Option<String>,
) -> Option<String> {
    use dagron_step_sql::Engine;
    match engine {
        Engine::Postgres => postgres_cancel(tag),
        Engine::Redshift => match sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(conn).await {
            Ok(pid) => Some(format!("SELECT pg_cancel_backend({pid})")),
            Err(e) => {
                tracing::warn!(error = %e, "could not read the backend's pid, so a stop cannot cancel the statement");
                None
            }
        },
        _ => None,
    }
}

/// Why a stopped statement on `engine` was left running.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn why_no_cancel(engine: dagron_step_sql::Engine) -> &'static str {
    match engine.transport() {
        Transport::Postgres => {
            "the DSN sets its own application_name, which this step cannot tell from another \
             client's, so it does not cancel by it"
        }
        _ => {
            "a MySQL-protocol connection id can name another client's session behind a proxy, so \
             this step does not cancel by it"
        }
    }
}

/// Send `cancel` on a connection of its own.
///
/// On a thread and a runtime of its own. The stop sends its cancels from a
/// spawned task, so they must be `Send`, and a future holding a sqlx executor
/// cannot be shown to be (the compiler's "`Executor` is not general enough").
/// `block_on` asks no such thing of it.
#[cfg(any(feature = "mysql", feature = "postgres"))]
async fn send_wire_cancel(dsn: String, cancel: String) {
    let sent = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
        rt.block_on(async {
            let mut conn = <sqlx::AnyConnection as sqlx::Connection>::connect(&dsn).await?;
            sqlx::raw_sql(&cancel).execute(&mut conn).await?;
            <sqlx::AnyConnection as sqlx::Connection>::close(conn).await
        })
        .map_err(|e: sqlx::Error| e.to_string())
    })
    .await;
    match sent {
        Ok(Ok(())) => tracing::warn!("cancelled the statement"),
        Ok(Err(e)) => tracing::warn!(error = %e, "the cancel did not get through, so the statement may still be running"),
        Err(e) => tracing::warn!(error = %e, "the cancel did not run, so the statement may still be running"),
    }
}

/// The statement itself, on its connection.
#[cfg(any(feature = "mysql", feature = "postgres"))]
async fn wire_statement(
    mut conn: sqlx::AnyConnection,
    statement: &str,
    mode: Mode,
    sink: Option<&mut RowSink>,
    mut budget: Budget,
) -> Result<()> {
    use futures_util::stream::TryStreamExt;
    use sqlx::Row;

    if mode == Mode::Exec {
        let done =
            sqlx::query(statement).execute(&mut conn).await.context("executing the statement")?;
        tracing::info!(rows_affected = done.rows_affected(), "statement executed");
        return Ok(());
    }
    if mode == Mode::Script {
        // `raw_sql`, not `query`: no arguments and no preparation, so the driver
        // uses the simple-query protocol, which carries several statements. The
        // first failure stops the script and — inside the script's own
        // BEGIN/COMMIT, or Postgres's implicit transaction — rolls it back.
        let done = sqlx::raw_sql(statement).execute(&mut conn).await.context("executing the script")?;
        tracing::info!(rows_affected = done.rows_affected(), "script executed");
        return Ok(());
    }

    // `fetch`, not `fetch_all`: rows arrive one at a time, so an over-budget
    // result is refused with the rest of it still on the wire.
    let mut rows = sqlx::query(statement).fetch(&mut conn);

    match mode {
        Mode::Exec | Mode::Script => unreachable!("handled above"),
        Mode::Export => unreachable!("export runs on its own path (export.rs)"),
        Mode::Scalar => {
            // Two rows at most, then the stream is dropped — the driver never
            // decodes the rest of a result the gate was never going to look at,
            // and one extra row is what proves there was exactly one.
            let row = rows
                .try_next()
                .await
                .context("running the statement")?
                .context("the statement returned no rows")?;
            if row.columns().len() != 1 {
                bail!("SQL_MODE=scalar needs exactly one column, got {}", row.columns().len());
            }
            let obj = to_obj(&row);
            // Charged to the budget like any other row. The HTTP path admits its
            // scalar line through `for_each_line`; without this the two
            // transports would disagree about whether a scalar costs anything.
            budget.admit(ndjson_line(&obj).len())?;
            let raw = obj.values().next().map(render).unwrap_or_default();
            // Checked BEFORE printing: a value already on stdout is already in
            // the task's `output` column and already gating something.
            if rows.try_next().await.context("running the statement")?.is_some() {
                bail!("{SCALAR_MULTIROW}");
            }
            println!("{}", scalar_for_stdout(&raw)?);
            Ok(())
        }
        Mode::Rows => {
            let sink = sink.expect("rows mode passes a sink");
            // Same shape as the HTTP path: admit, then write. The caller renames
            // into place only once the whole result has been admitted.
            while let Some(row) = rows.try_next().await.context("running the statement")? {
                let line = ndjson_line(&to_obj(&row));
                budget.admit(line.len())?;
                sink.write_row(&line)?;
            }
            Ok(())
        }
    }
}

/// One result row as a JSON object.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn to_obj(row: &sqlx::any::AnyRow) -> serde_json::Map<String, serde_json::Value> {
    use sqlx::{Column, Row};

    let mut o = serde_json::Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        // Text first, then the numeric widths: a store's type names vary,
        // and a value that will not decode is better recorded as null than
        // used to fail a whole result set.
        let v = row
            .try_get::<Option<String>, _>(i)
            .map(|s| s.map(serde_json::Value::String))
            .or_else(|_| row.try_get::<Option<i64>, _>(i).map(|n| n.map(Into::into)))
            .or_else(|_| {
                row.try_get::<Option<f64>, _>(i).map(|n| {
                    n.and_then(serde_json::Number::from_f64).map(serde_json::Value::Number)
                })
            })
            .or_else(|_| row.try_get::<Option<bool>, _>(i).map(|b| b.map(Into::into)))
            .unwrap_or(None)
            .unwrap_or(serde_json::Value::Null);
        o.insert(col.name().to_string(), v);
    }
    o
}

/// A Postgres DSN for a Unix socket names no host (`postgresql://etl@/shop?host=
/// /var/run/postgresql`, as libpq writes it), and a URL parser takes no user or
/// password without one. sqlx reads both from the query as well, so there they
/// go: `postgresql:///shop?host=…&user=etl`. `None` for any other DSN.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn socket_user_in_query(dsn: &str) -> Option<String> {
    let (scheme, rest) = dsn.split_once("://")?;
    if !matches!(scheme, "postgres" | "postgresql") {
        return None;
    }
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (user, host) = rest[..end].rsplit_once('@')?;
    if !host.is_empty() || user.is_empty() {
        return None;
    }
    Some(with_query_pair(&format!("{scheme}://{}", &rest[end..]), "user", user))
}

/// Whether a Postgres DSN names no host (a Unix socket, `postgresql:///shop`).
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn names_no_host(dsn: &str) -> bool {
    match dsn.split_once("://") {
        Some(("postgres" | "postgresql", rest)) => {
            let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
            rest[..end].rsplit_once('@').map_or(&rest[..end], |(_, h)| h).split(':').next() == Some("")
        }
        _ => false,
    }
}

/// `dsn` with `key=value` added to its query, the value encoded for a query
/// (every byte but the unreserved ones, so `&`, `=`, `+` and `#` stay in it). A
/// `%XX` already in the value is kept, as a userinfo's percent-encoding is.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn with_query_pair(dsn: &str, key: &str, value: &str) -> String {
    let mut enc = String::new();
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let escape = b == b'%' && bytes.len() > i + 2 && bytes[i + 1].is_ascii_hexdigit() && bytes[i + 2].is_ascii_hexdigit();
        if escape {
            enc.push_str(&value[i..i + 3]);
            i += 3;
            continue;
        }
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            enc.push(b as char);
        } else {
            enc.push_str(&format!("%{b:02X}"));
        }
        i += 1;
    }
    let (base, fragment) = dsn.split_once('#').map_or((dsn, None), |(b, f)| (b, Some(f)));
    let sep = match base.split_once('?') {
        Some((_, q)) if !q.is_empty() && !q.ends_with('&') => "&",
        Some(_) => "",
        None => "?",
    };
    let mut out = format!("{base}{sep}{key}={enc}");
    if let Some(f) = fragment {
        out.push('#');
        out.push_str(f);
    }
    out
}

/// The DSN to connect with: a Postgres socket's user moved into the query (the
/// URL parser takes no user without a host), with or without a password, then
/// the password spliced in where there is one. Every connection the step makes,
/// a stop's cancel included, is made with what this returns.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn connectable(dsn: &str, password: Option<&str>, password_var: &str) -> Result<String> {
    match password {
        Some(pw) => splice_password(dsn, pw, password_var),
        None => Ok(socket_user_in_query(dsn).unwrap_or_else(|| dsn.to_string())),
    }
}

/// Put the password into the DSN just before connecting: into its userinfo, or,
/// for a Postgres socket (which names no host, so has no userinfo a URL parser
/// takes), into its query beside the user.
#[cfg(any(feature = "mysql", feature = "postgres"))]
fn splice_password(dsn: &str, pw: &str, password_var: &str) -> Result<String> {
    let socket = socket_user_in_query(dsn);
    let dsn = socket.as_deref().unwrap_or(dsn);
    if names_no_host(dsn) {
        // `postgresql://:5432/db`: a port is for a host, so this is a host
        // left out, not a socket.
        let authority = dsn.split_once("://").map_or("", |(_, r)| &r[..r.find(['/', '?', '#']).unwrap_or(r.len())]);
        if authority.rsplit_once('@').map_or(authority, |(_, h)| h).starts_with(':') {
            bail!("the DSN names a port but no host: write scheme://user@host:port/db");
        }
        let query = dsn.split_once('?').map_or("", |(_, q)| q.split('#').next().unwrap_or(""));
        if !query.split('&').any(|kv| kv.split('=').next() == Some("user")) {
            bail!(
                "the DSN names no user, so there is nowhere to apply {password_var}. For a Unix \
                 socket write postgresql://user@/db?host=/var/run/postgresql (or user=… in the \
                 query) and keep the password in {password_var}."
            );
        }
        // Encoded as a userinfo's would be, `%` included: a raw `%73` would
        // otherwise decode, and the wrong password be sent.
        let raw: String = pw.chars().map(|c| if c == '%' { "%25".to_string() } else { c.to_string() }).collect();
        return Ok(with_query_pair(dsn, "password", &raw));
    }
    let (scheme, rest) = dsn
        .split_once("://")
        .context("SQL_DSN must look like scheme://[user@]host[:port]/db")?;
    let (userinfo, host) = match rest.split_once('@') {
        Some((u, h)) => (u.to_string(), h.to_string()),
        None => bail!(
            "the DSN names no user, so there is nowhere to apply {password_var}. Write \
             scheme://user@host/db and keep the password in {password_var}."
        ),
    };
    // Percent-encode the delimiters that would otherwise re-parse the DSN.
    //
    // `%` is first and that ordering is the whole point: it is not a delimiter,
    // it is the *escape*. Leaving it alone splices a password like `pa%73s` in
    // verbatim, the DSN parser decodes `%73` back to `s`, and sqlx authenticates
    // as `pass` — an auth failure with nothing in the message to explain it.
    // Encoding it first means every later substitution emits a `%` that is
    // already known to be ours.
    let enc: String = pw
        .chars()
        .map(|c| match c {
            '%' => "%25".into(),
            '@' => "%40".into(),
            ':' => "%3A".into(),
            '/' => "%2F".into(),
            '?' => "%3F".into(),
            '#' => "%23".into(),
            other => other.to_string(),
        })
        .collect();
    Ok(format!("{scheme}://{userinfo}:{enc}@{host}"))
}

#[cfg(not(any(feature = "mysql", feature = "postgres")))]
async fn run_wire(
    settings: &Settings,
    _statement: &str,
    _mode: Mode,
    _sink: Option<&mut RowSink>,
    _budget: Budget,
) -> Result<()> {
    let engine = settings.engine;
    bail!(
        "SQL_ENGINE={engine:?} speaks a wire protocol this binary was not built with. Rebuild \
         with `--features mysql` (StarRocks, Doris, MySQL) or `--features postgres` (Postgres, \
         Redshift, Materialize, CockroachDB), or use the image built with them. The default \
         build carries only the HTTP transport, because a wire driver is a large dependency for \
         a task image that may never speak one — ClickHouse needs none."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Postgres Unix socket, as libpq writes it: no host, so the user (and
    /// the password, spliced) go in the query, which the driver reads.
    #[cfg(feature = "postgres")]
    #[test]
    fn a_socket_dsn_takes_its_user_and_password_in_the_query() {
        let sock = "postgresql://etl@/shop?host=/var/run/postgresql";
        assert_eq!(socket_user_in_query(sock).unwrap(), "postgresql:///shop?host=/var/run/postgresql&user=etl");
        assert_eq!(socket_user_in_query("postgresql://etl@/shop").unwrap(), "postgresql:///shop?user=etl");
        assert_eq!(socket_user_in_query("postgres://etl@db:5432/shop"), None, "a host: as it was");
        assert_eq!(socket_user_in_query("mysql://etl@/shop"), None, "Postgres only");

        // Every byte a query would read otherwise is encoded; `%` first.
        let pw = "p&s=w+o#r%73d";
        let dsn = splice_password(sock, pw, "SQL_PASSWORD").unwrap();
        assert_eq!(dsn, "postgresql:///shop?host=/var/run/postgresql&user=etl&password=p%26s%3Dw%2Bo%23r%2573d");
        let url = reqwest::Url::parse(&dsn).unwrap();
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().collect();
        assert_eq!((pairs["user"].as_ref(), pairs["password"].as_ref()), ("etl", pw), "read back as written");
        let options: sqlx::postgres::PgConnectOptions = dsn.parse().unwrap();
        assert_eq!(options.get_username(), "etl");
        assert_eq!(options.get_socket().map(|p| p.to_str().unwrap()), Some("/var/run/postgresql"));

        // The user already in the query; and none at all.
        let q = splice_password("postgresql:///shop?host=/run/pg&user=etl", "x", "SQL_PASSWORD").unwrap();
        assert_eq!(q, "postgresql:///shop?host=/run/pg&user=etl&password=x");
        let e = splice_password("postgresql:///shop?host=/run/pg", "x", "SQL_PASSWORD").unwrap_err().to_string();
        assert!(e.contains("names no user") && e.contains("Unix socket"), "{e}");
        for portly in ["postgresql://:5432/shop", "postgresql://etl@:5432/shop"] {
            let e = splice_password(portly, "x", "SQL_PASSWORD").unwrap_err().to_string();
            assert!(e.contains("a port but no host"), "{portly}: {e}");
        }
        // A DSN with a host is spliced into its userinfo, as before.
        assert_eq!(splice_password("postgres://etl@db:5432/shop", "a:b", "SQL_PASSWORD").unwrap(), "postgres://etl:a%3Ab@db:5432/shop");

        // Without a password too (peer or trust authentication), for the
        // statement's connection and a stop's cancel alike.
        let bare = connectable(sock, None, "SQL_PASSWORD").unwrap();
        assert_eq!(bare, "postgresql:///shop?host=/var/run/postgresql&user=etl");
        let options: sqlx::postgres::PgConnectOptions = bare.parse().unwrap();
        assert_eq!(options.get_username(), "etl");
        assert_eq!(connectable("postgres://etl@db/shop", None, "SQL_PASSWORD").unwrap(), "postgres://etl@db/shop");

        // And tagged, so a stop can find its statement.
        let (tagged, tag) = tag_connection(sock, dagron_step_sql::Engine::Postgres);
        let tag = tag.expect("a socket connection is tagged");
        assert!(tagged.contains("user=etl") && tagged.contains(&format!("application_name={}", tag.replace('/', "%2F"))), "{tagged}");
        let with_pw = splice_password(&tagged, "x", "SQL_PASSWORD").unwrap();
        assert!(with_pw.parse::<sqlx::postgres::PgConnectOptions>().is_ok(), "{with_pw}");
    }

    #[test]
    fn a_kill_drops_the_dsn_s_query_id_and_keeps_the_rest() {
        assert_eq!(
            without_query_id("https://ch:8443/?database=dw&query_id=nightly&max_threads=4"),
            "https://ch:8443/?database=dw&max_threads=4"
        );
        assert_eq!(without_query_id("http://ch:8123/?query_id=x"), "http://ch:8123/");
        assert_eq!(without_query_id("http://ch:8123/?database=dw"), "http://ch:8123/?database=dw", "untouched");
        assert_eq!(without_query_id("not a url"), "not a url");
    }

    /// A byte stream that hands out the chunks given, in order — standing in for
    /// `bytes_stream()`, whose chunk boundaries have nothing to do with where the
    /// rows are.
    fn chunks(
        parts: &[&str],
    ) -> impl futures_util::stream::Stream<Item = std::result::Result<Vec<u8>, std::io::Error>>
    {
        let owned: Vec<std::result::Result<Vec<u8>, std::io::Error>> =
            parts.iter().map(|p| Ok(p.as_bytes().to_vec())).collect();
        futures_util::stream::iter(owned)
    }

    /// Every line the reader admitted, for the tests that only care about that.
    async fn collect(parts: &[&str], budget: &mut Budget) -> Result<Vec<String>> {
        let mut got = Vec::new();
        for_each_line(chunks(parts), budget, |line| {
            got.push(line.to_string());
            Ok(Flow::Continue)
        })
        .await?;
        Ok(got)
    }

    /// The property the whole read-side rewrite rests on: a row is a row wherever
    /// the transport happened to cut the chunk. A naive "parse each chunk" split
    /// `{"n":1}` into two rows here and lost both.
    #[tokio::test]
    async fn a_row_split_across_chunks_is_one_row() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let got = collect(&[r#"{"n":1}"#, "\n{\"n\":", "2}\n"], &mut b).await.unwrap();
        assert_eq!(got, vec![r#"{"n":1}"#.to_string(), r#"{"n":2}"#.to_string()]);
        assert_eq!(b.rows_written(), 2);
    }

    /// `str::lines()` yielded a final unterminated line, and the streaming reader
    /// has to as well — a store that omits the trailing newline must not lose its
    /// last row.
    #[tokio::test]
    async fn a_final_line_without_a_newline_is_still_a_row() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let got = collect(&["{\"n\":1}\n{\"n\":2}"], &mut b).await.unwrap();
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(b.rows_written(), 2);
    }

    /// Blank lines are not rows, so they are not charged to the budget either —
    /// the previous code filtered them before `admit` and that has to survive.
    #[tokio::test]
    async fn blank_lines_are_skipped_rather_than_charged() {
        let mut b = Budget::new(2, DEFAULT_MAX_BYTES);
        let got = collect(&["\n\n{\"n\":1}\n\n\n{\"n\":2}\n\n"], &mut b).await.unwrap();
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(b.rows_written(), 2, "the blank lines did not spend the 2-row budget");
    }

    /// The reason for streaming at all: the refusal fires on the row that breaks
    /// the budget, not after the result set has been read.
    #[tokio::test]
    async fn the_budget_stops_the_read_at_the_row_that_breaks_it() {
        let mut b = Budget::new(2, DEFAULT_MAX_BYTES);
        let stream = chunks(&["{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n"]);
        let mut got = Vec::new();
        let e = for_each_line(stream, &mut b, |line| {
            got.push(line.to_string());
            Ok(Flow::Continue)
        })
        .await
        .unwrap_err()
        .to_string();
        assert!(e.contains("SQL_MAX_ROWS (2)"), "{e}");
        assert_eq!(got.len(), 2, "the refused row never reached the writer: {got:?}");
    }

    /// The gap `admit` alone leaves. A store answering with one enormous row
    /// completes no line, so without `check_pending` this buffers the whole thing
    /// and the budget never runs — which is the OOM the streaming rewrite exists
    /// to remove.
    #[tokio::test]
    async fn one_enormous_row_is_refused_while_it_is_still_arriving() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, 64);
        let huge = "x".repeat(50);
        let stream = chunks(&[&huge, &huge, &huge]);
        let e = for_each_line(stream, &mut b, |_| Ok(Flow::Continue))
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("SQL_MAX_BYTES (64)"), "{e}");
        assert!(e.contains("still arriving"), "names the mid-row refusal: {e}");
        assert_eq!(b.rows_written(), 0, "nothing completed, so nothing was admitted");
    }

    /// `scalar` reads one line and stops. The rest of the body is bytes nobody
    /// will look at, and pulling it would undo the bound on a `SELECT *` that
    /// someone ran in the wrong mode.
    #[tokio::test]
    async fn stop_ends_the_read_after_the_line_that_asked_for_it() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let stream = chunks(&["{\"n\":1}\n", "{\"n\":2}\n{\"n\":3}\n"]);
        let mut got = Vec::new();
        for_each_line(stream, &mut b, |line| {
            got.push(line.to_string());
            Ok(Flow::Stop)
        })
        .await
        .unwrap();
        assert_eq!(got, vec![r#"{"n":1}"#.to_string()]);
        assert_eq!(b.rows_written(), 1, "the rest of the stream was never admitted");
    }

    /// The gate contract: one row means one row. Reading the first of several
    /// prints a value that looks like an answer and gates a downstream `when:`
    /// on whichever row the store happened to send first.
    #[tokio::test]
    async fn scalar_refuses_a_result_with_more_than_one_row() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let err = scalar_row(chunks(&["{\"n\":1}\n{\"n\":2}\n"]), &mut b).await.unwrap_err();
        assert!(err.to_string().contains("exactly one row"), "{err}");
    }

    #[tokio::test]
    async fn scalar_accepts_exactly_one_row() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let got = scalar_row(chunks(&["{\"n\":1}\n"]), &mut b).await.unwrap();
        assert_eq!(got, r#"{"n":1}"#);
    }

    /// A trailing newline is not a second row — `emit` skips blanks, so the
    /// cardinality check must not be tripped by formatting.
    #[tokio::test]
    async fn a_trailing_blank_line_is_not_a_second_row() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let got = scalar_row(chunks(&["{\"n\":1}\n\n\n"]), &mut b).await.unwrap();
        assert_eq!(got, r#"{"n":1}"#);
    }

    #[tokio::test]
    async fn scalar_says_so_when_there_were_no_rows_at_all() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let err = scalar_row(chunks(&["\n"]), &mut b).await.unwrap_err();
        assert!(err.to_string().contains("no rows"), "{err}");
    }

    /// The bound survives the cardinality check: a huge result is still read
    /// two rows deep, not in full.
    #[tokio::test]
    async fn the_cardinality_check_still_reads_only_two_rows() {
        let mut b = Budget::new(DEFAULT_MAX_ROWS, DEFAULT_MAX_BYTES);
        let body = "{\"n\":1}\n".repeat(10_000);
        let _ = scalar_row(chunks(&[&body]), &mut b).await.unwrap_err();
        assert_eq!(b.rows_written(), 2, "two admitted, not ten thousand");
    }

    /// The write-side guarantee has to survive the write becoming incremental:
    /// rows land in a temp file, and a refusal leaves the artifact path empty
    /// rather than holding a truncated result.
    #[test]
    fn an_abandoned_sink_leaves_nothing_at_the_artifact_path() {
        let dir = std::env::temp_dir().join(format!("dagron-step-sql-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("result.ndjson");

        {
            let mut sink = RowSink::create(path.clone()).unwrap();
            sink.write_row("{\"n\":1}").unwrap();
            // Dropped without `commit` — the budget refusal path.
        }
        assert!(!path.exists(), "no artifact");
        assert!(!dir.join(".result.ndjson.partial").exists(), "and no partial left behind");

        {
            let mut sink = RowSink::create(path.clone()).unwrap();
            sink.write_row("{\"n\":1}").unwrap();
            sink.write_row("{\"n\":2}\n").unwrap();
            sink.commit().unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"n\":1}\n{\"n\":2}\n",
            "the newline is added when the caller's line does not carry one, and not doubled \
             when it does"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
