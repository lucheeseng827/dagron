//! dagron-step-connector — run an existing connector, as a task, and land each
//! stream it reads as JSON lines.
//!
//! A `step: connector` task runs in the connector's own image (an Airbyte
//! source, as published); dagron installs this binary into it, at
//! `/dagron/bin`, as it installs the CI step runner. It reads its spec from
//! `DAGRON_STEP_WITH` (or `CONNECTOR_SPEC`, `CONNECTOR_SPEC_FILE`), as
//! [`dagron_extract::connector`] describes, and speaks Airbyte's protocol to
//! the image's own entrypoint (`AIRBYTE_ENTRYPOINT`, or `command`):
//!
//! 1. **`spec`**: the connector's config schema. A field it marks a secret
//!    (`airbyte_secret`) written out in `config` rather than as
//!    `{ from_env: VAR }` is refused before anything else is asked.
//! 2. **`check`**: the config, as the connector takes it. A `FAILED` status
//!    fails the run with the connector's reason (a credential it refuses says
//!    so here, not as a failed `discover`).
//! 3. **`discover`**: its streams. Each asked for must be one of them; it is
//!    read `full_refresh` where the stream offers it (`incremental` from no
//!    state otherwise, which reads it all). With a `state` file, a stream that
//!    offers `incremental` (and a cursor) is read so, from the state the file
//!    holds: only the rows since the last run.
//! 4. **`read`**: each `RECORD`'s data goes to its stream's output,
//!    `<output><stream>.ndjson`, one JSON object a line, as the connector wrote
//!    it (not re-serialized: a number past what a float holds, and the order
//!    of its keys, are kept). `LOG` lines and the
//!    connector's own stderr are passed on, with every credential the config
//!    was filled from masked; a `TRACE` error fails the run.
//!
//! A line the connector prints on stdout that is no message (a stray print)
//! may hold a record's data: it is counted, and said to be, not passed on,
//! unless the spec's `log_stray` asks for it (masked, cut at [`MAX_ECHO`]).
//!
//! The config is written, credentials filled in, to a file only this process
//! may read, in a directory of its own removed when it ends. The connector
//! runs with the task's environment but for dagron's own variables
//! (`DAGRON_*`, this step's among them), the credentials (which it reads from
//! the config) and the lake's (`AWS_*`, `AZURE_*`, `GOOGLE_*`, which the
//! outputs use, not it). Not the environment cleared: an image's own
//! variables (`PATH`, `PYTHONPATH`, `JAVA_HOME`, its connector's) are what it
//! runs by, and cannot be told from the task's.
//!
//! With a `state` file, the last `STATE` the connector gives for each stream
//! (or its global state) is written to it, over what it held, once every
//! stream has landed: a run that fails leaves it as it was, so the next reads
//! the same rows again.
//!
//! The streams are published once the read has ended well, each whole, one
//! after another, and none of them if it has not; a stream with no records
//! lands an empty file. A commit that fails partway leaves those before it
//! published, which the failure names; on an object store, whether the one
//! that failed took is not known (a store can complete one whose answer is
//! lost), and the failure says to check it. A retry that succeeds publishes
//! them all. One line of JSON on stdout: `{"records":…,"bytes":…,"output":"…/","streams":{"charges":12}}`.
//!
//! A line of the connector's stdout (a message: a record, a catalog) holds at
//! most [`MAX_MESSAGE`]; past it the run fails, no more of the line read. A
//! line of its stderr past [`MAX_LOG_LINE`] is dropped, and said to be.
//!
//! Exit codes: 2 for a spec or a configuration that cannot run (a variable
//! unset, a secret written out, a stream the connector has not), 1 for the
//! connector or the output failing, `128 + signal` when stopped.

mod stop;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use dagron_extract::connector::{airbyte_secrets, names_a_credential, written_secrets, Spec, ENV, FROM_ENV};
use dagron_files::io::{Io, Sink};
use serde_json::value::RawValue;
use serde_json::Value;

const NAME: &str = "dagron-step-connector";

/// Where an Airbyte image says how its connector is run.
const ENTRYPOINT_VAR: &str = "AIRBYTE_ENTRYPOINT";

/// The most one line of the connector's stdout may hold (64 MiB): one message,
/// a record or a catalog. Past it the run fails, before more of it is read.
const MAX_MESSAGE: usize = 64 << 20;

/// The most one line of the connector's stderr may hold (1 MiB): past it the
/// line is dropped, said to be, and the rest passed on.
const MAX_LOG_LINE: usize = 1 << 20;

/// The most of a stdout line that is no message (a stray print, a record cut
/// short) passed on as a log line: a record's data has no place in a log.
const MAX_ECHO: usize = 4 << 10;

/// How long the connector's stderr is waited for once it has been reaped: a
/// process it started that left its group (`setsid`) can hold it open.
const STDERR_GRACE: Duration = Duration::from_secs(5);

/// The most a state file may be: a connector's state is cursors, not data.
const MAX_STATE: usize = 16 << 20;

/// The key a state file this step wrote is marked with: `{"dagron_connector_state":
/// 1, "outputs": ["…/", …], "state": …}`, the connector's state with the
/// output of each run that saved it, oldest first. A file without it is a
/// connector's state as it is (one to start from, exported from elsewhere).
const STATE_MARK: &str = "dagron_connector_state";

fn fail(code: u8, msg: impl std::fmt::Display) -> ExitCode {
    eprintln!("{NAME}: {msg}");
    ExitCode::from(code)
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.trim().is_empty())
}

enum Failure {
    Stopped(i32),
    /// A spec or a configuration that cannot run: exit 2.
    Spec(String),
    /// The connector or the output, nothing committed: exit 1.
    Failed(String),
    /// An output refused its commit after others had landed: the message
    /// says which. Exit 1.
    Partly(String),
}

impl From<String> for Failure {
    fn from(e: String) -> Self {
        Failure::Failed(e)
    }
}

fn main() -> ExitCode {
    if dagron_logging::version_requested(NAME) {
        return ExitCode::SUCCESS;
    }
    stop::install();
    let spec = match load() {
        Ok(s) => s,
        Err(e) => return fail(2, e),
    };
    match run(&spec) {
        Ok(summary) => {
            println!("{summary}");
            ExitCode::SUCCESS
        }
        Err(Failure::Stopped(sig)) => {
            eprintln!("{NAME}: stopped by {}: nothing was committed", stop::name(sig));
            ExitCode::from(u8::try_from(128 + sig).unwrap_or(1))
        }
        Err(Failure::Spec(e)) => fail(2, e),
        Err(Failure::Failed(e)) => fail(1, format!("{e}; nothing was committed")),
        Err(Failure::Partly(e)) => fail(1, e),
    }
}

fn load() -> Result<Spec, String> {
    if let Some(raw) = env("DAGRON_STEP_WITH") {
        if let Some(k) = ENV.iter().find(|k| std::env::var_os(k).is_some()) {
            return Err(format!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone"));
        }
        let with: Value = serde_json::from_str(&raw).map_err(|e| format!("DAGRON_STEP_WITH is not JSON: {e}"))?;
        let yaml = serde_yaml::to_value(&with).map_err(|e| format!("DAGRON_STEP_WITH: {e}"))?;
        return Spec::from_yaml(&yaml).map_err(|e| format!("with: {e}"));
    }
    let text = match (env("CONNECTOR_SPEC"), env("CONNECTOR_SPEC_FILE")) {
        (Some(t), None) => t,
        (None, Some(p)) => std::fs::read_to_string(&p).map_err(|e| format!("{p}: {e}"))?,
        (Some(_), Some(_)) => return Err("set CONNECTOR_SPEC or CONNECTOR_SPEC_FILE, not both".into()),
        (None, None) => {
            return Err("no spec: set CONNECTOR_SPEC (YAML) or CONNECTOR_SPEC_FILE, or run it as `step: connector`".into())
        }
    };
    Spec::parse(&text).map_err(|e| format!("CONNECTOR_SPEC: {e}"))
}

/// The connector's argv: `command`, or the image's `AIRBYTE_ENTRYPOINT`, split
/// at whitespace (no shell: an image need not have one).
fn connector_argv(spec: &Spec) -> Result<Vec<String>, String> {
    if let Some(argv) = &spec.command {
        return Ok(argv.clone());
    }
    let entry = env(ENTRYPOINT_VAR).ok_or_else(|| {
        format!(
            "{ENTRYPOINT_VAR} is not set: this is not an Airbyte connector's image (each sets it), or give the \
             connector's command in `command:`"
        )
    })?;
    Ok(entry.split_whitespace().map(str::to_string).collect())
}

/// The config with each `{ from_env: VAR }` filled from its variable, and the
/// credentials it was filled with (to mask wherever they appear in a log), and
/// the variables they came from.
fn filled(config: &Value) -> Result<(Value, Masks, Vec<String>), String> {
    filled_from(config, &|var| std::env::var(var).ok())
}

/// [`filled`], each variable read with `lookup`.
fn filled_from(config: &Value, lookup: &dyn Fn(&str) -> Option<String>) -> Result<(Value, Masks, Vec<String>), String> {
    type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;
    fn fill(v: &Value, at: &str, lookup: Lookup, secrets: &mut Masks, vars: &mut Vec<String>) -> Result<Value, String> {
        Ok(match v {
            Value::Object(o) if o.len() == 1 && o.contains_key(FROM_ENV) => {
                let var = o[FROM_ENV].as_str().unwrap_or_default();
                let value = lookup(var).filter(|x| !x.is_empty()).ok_or_else(|| {
                    format!("{at}: {var} is not set; give it to the task with `value_from: {{ secret: … }}`")
                })?;
                said_as(&value, secrets);
                vars.push(var.to_string());
                Value::String(value)
            }
            Value::Object(o) => Value::Object(
                o.iter()
                    .map(|(k, x)| fill(x, &format!("{at}.{k}"), lookup, secrets, vars).map(|x| (k.clone(), x)))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Array(a) => Value::Array(
                a.iter().enumerate().map(|(i, x)| fill(x, &format!("{at}[{i}]"), lookup, secrets, vars)).collect::<Result<_, _>>()?,
            ),
            other => other.clone(),
        })
    }
    let (mut secrets, mut vars) = (Masks::default(), Vec::new());
    let config = fill(config, "config", lookup, &mut secrets, &mut vars)?;
    Ok((config, secrets.sorted(), vars))
}

/// The forms the credentials may be said in ([`said_as`] lists them), each
/// masked wherever a log says it.
#[derive(Debug, Default, Clone, PartialEq)]
struct Masks {
    /// Masked wherever they are said: a credential of 4 characters or more,
    /// a line of one of several of 8 or more. Longest first, so one that
    /// holds another is masked whole.
    anywhere: Vec<String>,
    /// Too short to mask inside other text without masking every word they
    /// are part of (a credential under 4 characters; a line of one under 8,
    /// a PEM key's last): masked where each stands as a whole token, no
    /// letter or digit running on from its own at either edge (`key=abc`,
    /// `"abc"`, a line that is `Ab==`), and not inside a longer word.
    tokens: Vec<String>,
}

impl Masks {
    /// Add a form, unless it is one already or holds nothing to hide: a
    /// token of one character (it would mask every `a` and lone digit), or
    /// of no letter or digit (every brace, every `==`).
    fn add(&mut self, form: String, token: bool) {
        let hides = !form.is_empty()
            && (!token || (form.chars().count() > 1 && form.bytes().any(|b| b.is_ascii_alphanumeric())));
        let to = if token { &mut self.tokens } else { &mut self.anywhere };
        if hides && !to.contains(&form) {
            to.push(form);
        }
    }

    /// Longest first, each once; a form masked anywhere is no token too.
    fn sorted(mut self) -> Masks {
        let longest_first = |a: &String, b: &String| b.len().cmp(&a.len()).then_with(|| a.cmp(b));
        self.anywhere.sort_by(longest_first);
        self.anywhere.dedup();
        let anywhere = &self.anywhere;
        self.tokens.retain(|t| !anywhere.contains(t));
        self.tokens.sort_by(longest_first);
        self.tokens.dedup();
        self
    }

    /// The longest form's length, in bytes.
    fn longest(&self) -> usize {
        self.anywhere.iter().chain(&self.tokens).map(String::len).max().unwrap_or(0)
    }
}

/// Add to `out` each form a credential may be said in, to be masked: as it is;
/// each line of one of several (a key's PEM, a service account's JSON), as a
/// log line holds only part of it; JSON-escaped and percent-encoded, as a raw
/// line may quote it; and, of one that is a JSON document, each value in it
/// under a key that names a credential (a service account's `private_key`),
/// in the same forms. A credential under 4 characters, and a line of one under
/// 8, is masked as a whole token only ([`Masks::tokens`]).
fn said_as(value: &str, out: &mut Masks) {
    if value.is_empty() {
        return;
    }
    let short = value.chars().count() < 4;
    out.add(value.to_string(), short);
    for line in value.lines().map(str::trim).filter(|l| !l.is_empty()) {
        out.add(line.to_string(), line.chars().count() < 8);
    }
    if let Ok(quoted) = serde_json::to_string(value) {
        out.add(quoted[1..quoted.len() - 1].to_string(), short);
    }
    out.add(percent_encoded(value), short);
    fn within(v: &Value, out: &mut Masks) {
        match v {
            Value::Object(o) => {
                for (k, x) in o {
                    match x {
                        Value::String(s) if names_a_credential(k) => said_as(s, out),
                        x => within(x, out),
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|x| within(x, out)),
            _ => {}
        }
    }
    if let Ok(doc) = serde_json::from_str::<Value>(value) {
        within(&doc, out);
    }
}

/// `s` as a URL carries it: each byte but the unreserved (`A-Z a-z 0-9 - . _
/// ~`) as `%XX`.
fn percent_encoded(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(s.len() * 3);
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// `line` with every credential in it masked, nothing else of it changed. A
/// credential is matched byte for byte, but for its own percent-escapes, whose
/// hex digits match in either case (`%2f` and `%2F` are the same octet): so
/// `pa%2fss` masks `pa/ss`'s encoded form however a log spells it, and what
/// stands before a match (a `%`) never changes how it is read. A token
/// ([`Masks::tokens`]) is masked only where it stands alone.
fn masked(line: &str, secrets: &Masks) -> String {
    masked_upto(line, secrets, usize::MAX).0
}

/// `line` masked as [`masked`] masks it, but only its first `limit` bytes
/// passed on (cut on a character's edge), with how many more bytes it had.
/// Only so much of the line past the cut is looked at as the longest
/// credential is long, so a credential the cut falls inside is still found,
/// and the work is bounded by what is passed on.
fn masked_upto(line: &str, secrets: &Masks, limit: usize) -> (String, usize) {
    let mut cut = line.len().min(limit);
    while !line.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut end = line.len().min(cut.saturating_add(secrets.longest()));
    while !line.is_char_boundary(end) {
        end += 1;
    }
    let mut hidden = vec![false; end];
    for s in &secrets.anywhere {
        mark(line.as_bytes(), end, s.as_bytes(), false, &mut hidden);
    }
    for s in &secrets.tokens {
        mark(line.as_bytes(), end, s.as_bytes(), true, &mut hidden);
    }
    let shown = &line[..cut];
    let more = line.len() - cut;
    if !hidden[..cut].contains(&true) {
        return (shown.to_string(), more);
    }
    // Each run of hidden bytes as `***`. A run starts and ends where a match
    // does, on a character's edge (a match starts where its first byte, a
    // character's first, does, and its escapes' hex digits are ASCII), or at
    // the cut, which is one.
    let mut out = String::with_capacity(cut);
    let mut i = 0;
    while i < cut {
        let start = i;
        let hide = hidden[i];
        while i < cut && hidden[i] == hide {
            i += 1;
        }
        if hide {
            out.push_str("***");
        } else {
            out.push_str(&shown[start..i]);
        }
    }
    (out, more)
}

/// A stdout line that is no message, as it is passed on: masked, and cut at
/// [`MAX_ECHO`] (on a character's edge), saying how much more there was.
fn echoed(line: &str, secrets: &Masks) -> String {
    passed_on(line, secrets, MAX_ECHO)
}

/// `text` masked and cut at `limit`, saying how much more there was.
fn passed_on(text: &str, secrets: &Masks, limit: usize) -> String {
    let (mut out, more) = masked_upto(text, secrets, limit);
    if more > 0 {
        out.push_str(&format!(" … ({more} bytes more, not passed on)"));
    }
    out
}

/// Mark in `hidden` each place `needle` is in `hay`, ending by `upto` (matches
/// may overlap), its own percent-escapes' hex digits matched in either case.
/// Each byte is marked once, however many matches cover it. A `token` is
/// marked only where it stands alone: at an edge of its own that is a letter
/// or digit, `hay` has none beside it.
fn mark(hay: &[u8], upto: usize, needle: &[u8], token: bool, hidden: &mut [bool]) {
    let matches_at = |at: usize| {
        let mut j = 0;
        while j < needle.len() {
            let escape = needle[j] == b'%'
                && j + 2 < needle.len()
                && needle[j + 1].is_ascii_hexdigit()
                && needle[j + 2].is_ascii_hexdigit();
            if escape {
                if hay[at + j] != b'%' || !hay[at + j + 1..at + j + 3].eq_ignore_ascii_case(&needle[j + 1..j + 3]) {
                    return false;
                }
                j += 3;
            } else {
                if hay[at + j] != needle[j] {
                    return false;
                }
                j += 1;
            }
        }
        true
    };
    if needle.is_empty() || needle.len() > upto {
        return;
    }
    let word = |b: u8| b.is_ascii_alphanumeric();
    let alone = |from: usize, to: usize| {
        (!word(needle[0]) || from == 0 || !word(hay[from - 1]))
            && (!word(needle[needle.len() - 1]) || to == hay.len() || !word(hay[to]))
    };
    let mut covered = 0;
    for (at, &first) in hay[..=upto - needle.len()].iter().enumerate() {
        let to = at + needle.len();
        if first == needle[0] && matches_at(at) && (!token || alone(at, to)) {
            hidden[at.max(covered)..to].fill(true);
            covered = to;
        }
    }
}

/// A directory only this process may read, removed when dropped: where the
/// filled config and the catalog are written.
struct Private(PathBuf);

impl Private {
    fn new() -> Result<Private, String> {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!("{NAME}-{}-{nanos}", std::process::id()));
        let mut b = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
        b.create(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        Ok(Private(dir))
    }

    fn write(&self, name: &str, content: &[u8]) -> Result<PathBuf, String> {
        let path = self.0.join(name);
        let mut o = std::fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
        let mut f = o.open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        f.write_all(content).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(path)
    }
}

impl Drop for Private {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// How the connector is run: its argv, and what of the task's environment it
/// is not given.
struct Connector {
    argv: Vec<String>,
    withheld: Vec<String>,
    secrets: Masks,
    /// Whether its stray prints are passed on ([`Strays`]).
    log_stray: bool,
}

impl Connector {
    /// The connector with `args` after its argv: stdout piped, stderr passed
    /// on line by line (masked), and stopped (SIGTERM, then SIGKILL) when a
    /// stop is asked for.
    ///
    /// It runs in a process group of its own, which a stop ends whole: so a
    /// connector whose entrypoint is a wrapper (a shell script, a JVM
    /// launcher) leaves no child of the wrapper behind holding its pipes.
    fn start(&self, args: &[&str]) -> Result<Running, Failure> {
        let mut cmd = Command::new(&self.argv[0]);
        cmd.args(&self.argv[1..]).args(args);
        for k in &self.withheld {
            cmd.env_remove(k);
        }
        cmd.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
        let mut child = cmd.spawn().map_err(|e| {
            Failure::Spec(format!("starting the connector ({}): {e}", self.argv.join(" ")))
        })?;
        let stderr = child.stderr.take().expect("piped");
        let secrets = self.secrets.clone();
        let (done, passed_all) = std::sync::mpsc::channel::<()>();
        let passed = std::thread::spawn(move || {
            let _done = done;
            let (mut r, mut buf) = (BufReader::new(stderr), Vec::new());
            loop {
                match read_line(&mut r, &mut buf, MAX_LOG_LINE) {
                    Ok(Line::End) | Err(_) => break,
                    Ok(Line::Whole) => eprintln!("{}", masked(&String::from_utf8_lossy(&buf), &secrets)),
                    Ok(Line::Long) => {
                        let more = skip_line(&mut r).unwrap_or(0);
                        eprintln!("{NAME}: a line of the connector's stderr of {} bytes, past {MAX_LOG_LINE}, was dropped", buf.len() as u64 + more);
                    }
                }
            }
        });
        let reaped = Arc::new(Mutex::new(false));
        let watcher = {
            let (reaped, pid) = (reaped.clone(), child.id());
            std::thread::spawn(move || stop_watch(pid, &reaped))
        };
        Ok(Running { child, passed: Some((passed, passed_all)), reaped, watcher: Some(watcher) })
    }
}

/// Whether the connector is reaped (or about to be), and its pid, and so its
/// process group's id, free to be reused: set under this lock, which a signal
/// to the group is sent under, so none is sent to a reused id.
fn reaped(r: &Mutex<bool>) -> MutexGuard<'_, bool> {
    r.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Send `sig` to the connector's process group (its id is the connector's
/// pid), unless the connector is reaped. The caller holds `reaped`'s lock, or
/// is the thread that reaps.
#[cfg(unix)]
fn signal_group(pid: u32, sig: libc::c_int) {
    if let Ok(pid) = libc::pid_t::try_from(pid) {
        // SAFETY: kill(2) is given no pointer. The group is the connector's,
        // led by the child `pid`, which is not yet reaped (the callers see to
        // it), so its id names no other group.
        unsafe { libc::kill(-pid, sig) };
    }
}

/// Stop the connector `pid` when a stop is asked for: SIGTERM to its process
/// group, then, if the connector is still there 10 s later, SIGKILL.
fn stop_watch(pid: u32, gone: &Mutex<bool>) {
    let is_gone = || *reaped(gone);
    while !is_gone() {
        if stop::requested().is_some() {
            #[cfg(unix)]
            for (sig, wait) in [(libc::SIGTERM, 100), (libc::SIGKILL, 0)] {
                {
                    let gone = reaped(gone);
                    if *gone {
                        return;
                    }
                    signal_group(pid, sig);
                }
                for _ in 0..wait {
                    if is_gone() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
            #[cfg(not(unix))]
            let _ = pid;
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Block until the child `pid` has exited, leaving it unreaped: a zombie, whose
/// pid and process group id are not reused until it is.
#[cfg(unix)]
fn exited_unreaped(pid: u32) {
    loop {
        // SAFETY: `info` is a zeroed `siginfo_t`, which waitid(2) fills in;
        // WNOWAIT leaves the child to be reaped by `Child::wait`.
        let r = unsafe {
            let mut info: libc::siginfo_t = std::mem::zeroed();
            libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, libc::WEXITED | libc::WNOWAIT)
        };
        if r == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
}

struct Running {
    child: std::process::Child,
    /// The thread passing stderr on, and what tells it has ended (its
    /// sender dropped).
    passed: Option<(std::thread::JoinHandle<()>, std::sync::mpsc::Receiver<()>)>,
    reaped: Arc<Mutex<bool>>,
    watcher: Option<std::thread::JoinHandle<()>>,
}

impl Running {
    fn stdout(&mut self) -> Messages {
        let stdout = Stdout { inner: self.child.stdout.take().expect("piped"), pid: self.child.id(), exited: None, cut: false };
        // 64 KiB a read: the poll before each is one call per chunk, not per line.
        Messages { r: BufReader::with_capacity(64 << 10, stdout), buf: Vec::new() }
    }

    /// Reap the connector once it has exited, and end what is left of its
    /// process group first (a wrapper's children, which would hold its
    /// stderr open): `reaped` is set, under its lock, before its pid is
    /// freed.
    fn reap(&mut self) -> std::io::Result<std::process::ExitStatus> {
        #[cfg(unix)]
        {
            exited_unreaped(self.child.id());
            let mut reaped = reaped(&self.reaped);
            signal_group(self.child.id(), libc::SIGKILL);
            *reaped = true;
        }
        #[cfg(not(unix))]
        {
            *reaped(&self.reaped) = true;
        }
        self.child.wait()
    }

    /// Wait for the connector: its exit status, or the stop it was ended by.
    fn finish(mut self) -> Result<std::process::ExitStatus, Failure> {
        let status = self.reap().map_err(|e| format!("waiting for the connector: {e}"));
        // Its stderr, passed on to its end; but not waited on forever: a
        // process the connector started that left its group can hold it.
        if let Some((h, ended)) = self.passed.take() {
            match ended.recv_timeout(STDERR_GRACE) {
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    eprintln!("{NAME}: a process the connector started still holds its stderr; not waiting for it")
                }
                _ => {
                    let _ = h.join();
                }
            }
        }
        if let Some(h) = self.watcher.take() {
            let _ = h.join();
        }
        if let Some(sig) = stop::requested() {
            return Err(Failure::Stopped(sig));
        }
        Ok(status?)
    }
}

impl Drop for Running {
    /// Ended early (a cap, a stray stream, a failed output): the connector's
    /// process group is killed, and the connector reaped.
    fn drop(&mut self) {
        if !*reaped(&self.reaped) {
            #[cfg(unix)]
            signal_group(self.child.id(), libc::SIGKILL);
            #[cfg(not(unix))]
            let _ = self.child.kill();
            let _ = self.reap();
        }
    }
}

/// A line of the connector's stdout read as a message, a record's data kept as
/// the connector wrote it.
#[derive(serde::Deserialize)]
struct Envelope<'a> {
    #[serde(rename = "type", borrow)]
    kind: std::borrow::Cow<'a, str>,
    /// Read as a [`Record`] only for a `RECORD`: another message's `record`,
    /// whatever its shape, does not keep it from being read as what it is.
    #[serde(borrow, default)]
    record: Option<&'a RawValue>,
}

/// A `RECORD` message's record: its stream, and its data as written.
#[derive(serde::Deserialize)]
struct Record<'a> {
    #[serde(default)]
    stream: String,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

/// What [`read_line`] read.
#[derive(Debug, PartialEq)]
enum Line {
    /// The input ended.
    End,
    /// A line, whole.
    Whole,
    /// A line longer than the limit: no more of it is read than the limit.
    Long,
}

/// Read a line into `buf` (its `\n`, and a `\r` before it, dropped), holding at
/// most `limit` bytes of it.
fn read_line(r: &mut impl BufRead, buf: &mut Vec<u8>, limit: usize) -> std::io::Result<Line> {
    buf.clear();
    loop {
        let chunk = match r.fill_buf() {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if chunk.is_empty() {
            return Ok(if buf.is_empty() { Line::End } else { Line::Whole });
        }
        let (take, newline) = match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => (i, true),
            None => (chunk.len(), false),
        };
        if buf.len() + take > limit {
            return Ok(Line::Long);
        }
        buf.extend_from_slice(&chunk[..take]);
        r.consume(take + usize::from(newline));
        if newline {
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return Ok(Line::Whole);
        }
    }
}

/// Read and drop the rest of a line: how many bytes of it there were.
fn skip_line(r: &mut impl BufRead) -> std::io::Result<u64> {
    let mut n = 0u64;
    loop {
        let chunk = match r.fill_buf() {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if chunk.is_empty() {
            return Ok(n);
        }
        match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => {
                r.consume(i + 1);
                return Ok(n + i as u64);
            }
            None => {
                let len = chunk.len();
                r.consume(len);
                n += len as u64;
            }
        }
    }
}

/// The connector's stdout, read to its end, or, once the connector itself has
/// exited, for [`STDERR_GRACE`] at most, however busy the pipe still is: a
/// process it started that left its group (`setsid`) can hold it open, or
/// keep writing to it, and what is said after the connector has exited is no
/// part of its answer. What it wrote before is drained within the grace.
struct Stdout {
    inner: std::process::ChildStdout,
    pid: u32,
    exited: Option<std::time::Instant>,
    /// Ended by the grace rather than by its end.
    cut: bool,
}

impl std::io::Read for Stdout {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        #[cfg(unix)]
        loop {
            use std::os::unix::io::AsRawFd;
            // The connector gone: the pipe is read for the grace at most,
            // however much a process it left behind still writes.
            if self.exited.is_none() && has_exited(self.pid) {
                self.exited = Some(std::time::Instant::now());
            }
            if self.exited.is_some_and(|at| at.elapsed() >= STDERR_GRACE) {
                self.cut = true;
                return Ok(0);
            }
            let mut fd = libc::pollfd { fd: self.inner.as_raw_fd(), events: libc::POLLIN, revents: 0 };
            // SAFETY: one pollfd, owned here, for a descriptor this owns.
            let ready = unsafe { libc::poll(&mut fd, 1, 100) };
            if ready > 0 {
                return self.inner.read(buf);
            }
            if ready < 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
        }
        #[cfg(not(unix))]
        self.inner.read(buf)
    }
}

/// Whether the child `pid` has exited, leaving it unreaped.
#[cfg(unix)]
fn has_exited(pid: u32) -> bool {
    // SAFETY: `info` is a zeroed `siginfo_t`, which waitid(2) fills in; WNOWAIT
    // leaves the child to be reaped, WNOHANG answers at once (si_pid 0: not
    // yet).
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, libc::WEXITED | libc::WNOHANG | libc::WNOWAIT) == 0
            && info.si_pid() != 0
    }
}

/// The connector's stdout, a line at a time, each at most [`MAX_MESSAGE`].
struct Messages {
    r: BufReader<Stdout>,
    buf: Vec<u8>,
}

impl Messages {
    /// Whether its end was the grace's, not its own, said once if so.
    fn say_if_cut(&self) {
        if self.r.get_ref().cut {
            eprintln!("{NAME}: a process the connector started still holds its stdout; not waiting for it");
        }
    }

    /// The next line; `None` at the end. A line past [`MAX_MESSAGE`], one
    /// that is not UTF-8, or a read that failed is an error.
    /// The line is borrowed from the reader's buffer, read into again for the
    /// next.
    fn next_line(&mut self) -> Option<Result<&str, String>> {
        match read_line(&mut self.r, &mut self.buf, MAX_MESSAGE) {
            Ok(Line::End) => None,
            Ok(Line::Whole) => Some(std::str::from_utf8(&self.buf).map_err(|e| format!("a line that is not UTF-8: {e}"))),
            Ok(Line::Long) => Some(Err(format!("a line past {MAX_MESSAGE} bytes, the most a message may be"))),
            Err(e) => Some(Err(e.to_string())),
        }
    }
}

/// One Airbyte message, read from a line of the connector's stdout: a line
/// that is not one (a connector's stray print) is a log line.
fn message(line: &str) -> Option<Value> {
    let v: Value = serde_json::from_str(line.trim()).ok()?;
    v.get("type").and_then(Value::as_str).is_some().then_some(v)
}

/// What a `TRACE` error message says, where it is one.
fn trace_error(m: &Value) -> Option<String> {
    let t = m.get("trace")?;
    (t.get("type").and_then(Value::as_str) == Some("ERROR")).then(|| {
        let e = &t["error"];
        let said = e.get("message").and_then(Value::as_str).unwrap_or("an error");
        match e.get("internal_message").and_then(Value::as_str) {
            Some(more) if !more.is_empty() && more != said => format!("{said} ({more})"),
            _ => said.to_string(),
        }
    })
}

/// Pass a `LOG` message on, as the connector's own stderr is.
fn pass_log(m: &Value, secrets: &Masks) {
    let log = &m["log"];
    let said = log.get("message").and_then(Value::as_str).unwrap_or_default();
    eprintln!("[{}] {}", log_level(log), passed_on(said, secrets, MAX_LOG_LINE));
}

/// A `LOG` message's level, one of the protocol's, said as such: whatever
/// else the connector put there is not passed on.
fn log_level(log: &Value) -> &'static str {
    match log.get("level").and_then(Value::as_str).map(|l| l.trim().to_ascii_uppercase()).as_deref() {
        Some("FATAL") => "FATAL",
        Some("ERROR") => "ERROR",
        Some("WARN" | "WARNING") => "WARN",
        Some("INFO") => "INFO",
        Some("DEBUG") => "DEBUG",
        Some("TRACE") => "TRACE",
        _ => "LOG",
    }
}

/// The connector's stray prints on stdout: lines that are no message. One
/// may hold a record's data, so each is counted and the count said, not
/// passed on, unless the spec's `log_stray` asks for them (masked, cut at
/// [`MAX_ECHO`]).
#[derive(Default)]
struct Strays {
    lines: u64,
    bytes: u64,
}

impl Strays {
    fn take(&mut self, line: &str, connector: &Connector) {
        if connector.log_stray {
            eprintln!("{}", echoed(line, &connector.secrets));
        } else {
            self.lines += 1;
            self.bytes += line.len() as u64;
        }
    }

    /// Say how many were not passed on, if any.
    fn say(&self, what: &str) {
        if self.lines > 0 {
            eprintln!(
                "{NAME}: the connector's {what} printed {} on stdout that {} no message ({} bytes): not passed on, as \
                 one may hold a record's data (log_stray: true passes them on, credentials masked)",
                if self.lines == 1 { "a line".to_string() } else { format!("{} lines", self.lines) },
                if self.lines == 1 { "is" } else { "are" },
                self.bytes
            );
        }
    }
}

/// Run the connector with `args` and return the first message of `kind`
/// (`SPEC`, `CONNECTION_STATUS`, `CATALOG`) it gives, its logs passed on. A
/// message cut short fails it, as it fails `read`, and is not passed on.
fn ask(connector: &Connector, args: &[&str], kind: &str) -> Result<Value, Failure> {
    let what = args[0];
    let mut running = connector.start(args)?;
    let mut found = None;
    let mut error = None;
    let mut cut = false;
    let mut strays = Strays::default();
    let mut out = running.stdout();
    while let Some(line) = out.next_line() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                strays.say(what);
                return Err(Failure::Failed(format!("the connector's {what}: {e}")));
            }
        };
        match message(line) {
            Some(m) if m["type"] == kind && found.is_none() => found = Some(m),
            Some(m) if m["type"] == "LOG" => pass_log(&m, &connector.secrets),
            Some(m) if m["type"] == "TRACE" => error = error.or_else(|| trace_error(&m)),
            Some(_) => {}
            None if cut_short(line) => cut = true,
            None if !line.trim().is_empty() => strays.take(line, connector),
            None => {}
        }
    }
    out.say_if_cut();
    strays.say(what);
    let status = running.finish()?;
    if let Some(e) = error {
        return Err(Failure::Failed(format!("the connector's {what}: {}", masked(&e, &connector.secrets))));
    }
    if !status.success() {
        return Err(Failure::Failed(format!("the connector's {what} exited with {status}")));
    }
    if cut {
        return Err(Failure::Failed(format!("the connector's {what} sent a line that starts as a JSON object but is not JSON (a message cut short?)")));
    }
    found.ok_or_else(|| Failure::Failed(format!("the connector's {what} gave no {kind} message")))
}

/// Whether a record the connector sent under a stream's name is that stream's,
/// given the namespace the catalog has the stream in and the one the record
/// names. The protocol names a stream by both. A record naming a namespace is
/// the stream's only if the stream is in it: `other.orders` is not `orders`
/// with none, nor `shop.orders`. A record naming none is the stream's: its
/// name is the only one of its kind in the catalog (`configured` refuses one
/// in several namespaces), and Airbyte's Python CDK writes its records without
/// the namespace its catalog gives a stream.
fn belongs(stream: Option<&str>, record: Option<&str>) -> bool {
    match record {
        Some(named) => stream == Some(named),
        None => true,
    }
}

/// Whether a line starts as a JSON object with a key, `{"` (spaces allowed),
/// as every message does whatever order its keys come in.
fn starts_as_an_object(text: &str) -> bool {
    text.strip_prefix('{').is_some_and(|rest| rest.trim_start().starts_with('"'))
}

/// Whether a line is a message cut short: it starts as one does but is not
/// JSON. JSON that is no message, and text (a Python dict as Python prints
/// one, `{'a': 1}`, among it), are stray prints.
fn cut_short(line: &str) -> bool {
    let text = line.trim();
    starts_as_an_object(text) && serde_json::from_str::<serde::de::IgnoredAny>(text).is_err()
}

/// The configured catalog for `read`: each stream asked for, as `discover`
/// describes it, `full_refresh` where it offers it, else `incremental` from no
/// state (which reads it all). `incremental` (a state kept between runs): each
/// that offers it, with a cursor (the source's own, or its default), is read
/// so, appended to; the others as without.
fn configured(catalog: &Value, streams: &[String], incremental: bool) -> Result<Value, Failure> {
    let offered: Vec<&Value> = catalog.get("streams").and_then(Value::as_array).map(|a| a.iter().collect()).unwrap_or_default();
    let name = |s: &Value| s.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
    let mut out = Vec::with_capacity(streams.len());
    for want in streams {
        // By name: a name the connector has in more than one namespace (a
        // database's schemas) is refused, not read from whichever came first.
        let named: Vec<&&Value> = offered.iter().filter(|s| name(s) == *want).collect();
        let stream = match named.as_slice() {
            [one] => **one,
            [] => {
                let mut have: Vec<String> = offered.iter().map(|s| name(s)).collect();
                have.sort();
                return Err(Failure::Spec(format!("streams: the connector has no stream {want:?} (it has: {})", have.join(", "))));
            }
            several => {
                let mut namespaces: Vec<&str> =
                    several.iter().map(|s| s.get("namespace").and_then(Value::as_str).unwrap_or("(none)")).collect();
                namespaces.sort();
                return Err(Failure::Spec(format!(
                    "streams: the connector has {want:?} in more than one namespace ({}); choosing one by namespace is not built yet",
                    namespaces.join(", ")
                )));
            }
        };
        let modes: Vec<&str> =
            stream.get("supported_sync_modes").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
        let mut c = serde_json::json!({ "stream": stream, "destination_sync_mode": "overwrite" });
        let cursor = stream.get("default_cursor_field").filter(|c| c.as_array().is_some_and(|a| !a.is_empty()));
        let source_cursor = stream.get("source_defined_cursor").and_then(Value::as_bool) == Some(true);
        if incremental && modes.contains(&"incremental") && (cursor.is_some() || source_cursor) {
            c["sync_mode"] = "incremental".into();
            c["destination_sync_mode"] = "append".into();
            c["cursor_field"] = cursor.cloned().unwrap_or_else(|| serde_json::json!([]));
        } else if modes.is_empty() || modes.contains(&"full_refresh") {
            c["sync_mode"] = "full_refresh".into();
        } else {
            c["sync_mode"] = "incremental".into();
            c["cursor_field"] = stream.get("default_cursor_field").cloned().unwrap_or_else(|| serde_json::json!([]));
        }
        out.push(c);
    }
    Ok(serde_json::json!({ "streams": out }))
}

/// One stream's output, open while the connector reads.
struct Out {
    sink: Box<dyn Sink>,
    records: u64,
    /// The namespace the connector has the stream in, if any.
    namespace: Option<String>,
}

fn run(spec: &Spec) -> Result<String, Failure> {
    let argv = connector_argv(spec).map_err(Failure::Spec)?;
    let (config, secrets, vars) = filled(&spec.config).map_err(Failure::Spec)?;
    // The connector reads its credentials from the config; dagron's own
    // variables (this step's among them), and the lake's credentials (the
    // outputs', not the connector's), are not passed on to it.
    let mut withheld: Vec<String> = ENV.iter().map(|s| s.to_string()).collect();
    withheld.extend(vars);
    withheld.extend(std::env::vars_os().filter_map(|(k, _)| k.into_string().ok()).filter(|k| {
        ["DAGRON_", "AWS_", "AZURE_", "GOOGLE_"].iter().any(|p| k.starts_with(p))
    }));
    let connector = Connector { argv, withheld, secrets, log_stray: spec.log_stray };

    // The output first: one the step cannot write is refused before the
    // connector is asked anything.
    let mut io = Io::default();
    let output = spec.output.trim().to_string();
    io.create(&format!("{output}.dagron-connector-probe")).map(|probe| probe.abort()).map_err(|e| Failure::Spec(format!("output: {e}")))?;

    // The state, if one is kept: where it is must be writable (probed as the
    // output is), and what it holds is the connector's from the last run.
    let mut landed_before: Vec<String> = Vec::new();
    let previous = match &spec.state {
        None => None,
        Some(loc) => {
            io.create(&format!("{loc}.dagron-connector-probe")).map(|probe| probe.abort()).map_err(|e| Failure::Spec(format!("state: {e}")))?;
            match io.read_if_exists(loc, MAX_STATE).map_err(|e| format!("state: {e}"))? {
                None => {
                    eprintln!("{NAME}: no state at {loc} yet: the streams are read from the start");
                    None
                }
                Some(raw) => match serde_json::from_slice::<Value>(&raw) {
                    Ok(v) if v.is_array() || v.is_object() => {
                        let (held, saved_by) = unwrapped(v).map_err(|e| Failure::Spec(format!("state: {loc}: {e}")))?;
                        // A run into an output a run that saved this state
                        // landed would read on from the state, and replace
                        // what that run landed with fewer rows: those would
                        // then be nowhere. However the output is spelt.
                        if let Some(was) = saved_by.iter().find(|o| same_output(o, &output)) {
                            return Err(Failure::Spec(format!(
                                "state: {loc} was saved by the run that landed {was}: a run into it again would read on \
                                 from the state and replace those rows with fewer. To read that window again, put back \
                                 the state from before it (or remove {loc} to read from the start)"
                            )));
                        }
                        landed_before = saved_by;
                        held
                    }
                    _ => {
                        return Err(Failure::Spec(format!(
                            "state: {loc} is not a connector's state (a JSON list or object); remove it to read from the start"
                        )))
                    }
                },
            }
        }
    };

    let dir = Private::new().map_err(Failure::Failed)?;

    // 1. spec: which fields are secrets, by the connector's own word.
    let said = ask(&connector, &["spec"], "SPEC")?;
    let schema = &said["spec"]["connectionSpecification"];
    let written = written_secrets(&spec.config, &airbyte_secrets(schema));
    if !written.is_empty() {
        return Err(Failure::Spec(format!(
            "{} {} a secret in the connector's own spec (airbyte_secret): give it as {{ from_env: VAR }}, the variable \
             the task is given from a secret, not the value itself",
            written.join(", "),
            if written.len() == 1 { "is" } else { "are" }
        )));
    }
    let config_file = dir.write("config.json", config.to_string().as_bytes()).map_err(Failure::Failed)?;
    let config_arg = config_file.display().to_string();

    // 2. check: the config, as the connector takes it. A credential it refuses
    // (or a host it cannot reach) is said here, in its own words.
    let said = ask(&connector, &["check", "--config", &config_arg], "CONNECTION_STATUS")?;
    let status = &said["connectionStatus"];
    if status["status"] != "SUCCEEDED" {
        let why = status.get("message").and_then(Value::as_str).filter(|m| !m.trim().is_empty()).unwrap_or("no reason given");
        return Err(Failure::Failed(format!(
            "the connector's check: {} ({})",
            passed_on(why, &connector.secrets, MAX_LOG_LINE),
            status["status"].as_str().map_or("no status".to_string(), |s| masked(s, &connector.secrets))
        )));
    }

    // 3. discover: the streams asked for, as the connector has them.
    let catalog = ask(&connector, &["discover", "--config", &config_arg], "CATALOG")?;
    let configured = configured(&catalog["catalog"], &spec.streams, spec.state.is_some())?;
    let catalog_file = dir.write("catalog.json", configured.to_string().as_bytes()).map_err(Failure::Failed)?;
    let catalog_arg = catalog_file.display().to_string();
    let mut read_args = vec!["read".to_string(), "--config".into(), config_arg.clone(), "--catalog".into(), catalog_arg];
    if let Some(prev) = &previous {
        let state_file = dir.write("state.json", prev.to_string().as_bytes()).map_err(Failure::Failed)?;
        read_args.extend(["--state".into(), state_file.display().to_string()]);
    }

    // 4. read, each stream into its own output.
    let mut outs: BTreeMap<String, Out> = BTreeMap::new();
    for (i, s) in spec.streams.iter().enumerate() {
        let sink = io.create(&dagron_files::io::under(&output, &format!("{s}.ndjson"))).map_err(|e| format!("output: {e}"))?;
        let namespace = configured["streams"][i]["stream"].get("namespace").and_then(Value::as_str).map(str::to_string);
        outs.insert(s.clone(), Out { sink, records: 0, namespace });
    }
    let mut running = connector.start(&read_args.iter().map(String::as_str).collect::<Vec<_>>())?;
    let mut states = States::default();
    let mut bytes = 0u64;
    let mut error = None;
    let mut own: Option<Failure> = None;
    let mut strays = Strays::default();
    let mut out_lines = running.stdout();
    while let Some(line) = out_lines.next_line() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                own = Some(Failure::Failed(format!("the connector's read: {e}")));
                break;
            }
        };
        // Read once, a record's data borrowed as written; any other message
        // (rare: a log, a trace) is read again whole.
        let Ok(envelope) = serde_json::from_str::<Envelope>(line.trim()) else {
            let text = line.trim();
            // A message cut short, a record perhaps, whatever order its keys
            // came in: the read fails rather than land the rest without it.
            if cut_short(text) {
                own = Some(Failure::Failed("the connector sent a line that starts as a JSON object but is not JSON (a message cut short?)".into()));
                break;
            }
            if !text.is_empty() {
                strays.take(line, &connector);
            }
            continue;
        };
        match envelope.kind.as_ref() {
            "RECORD" => {
                let record = match envelope.record.map(|r| serde_json::from_str::<Record>(r.get())) {
                    Some(Ok(record)) => record,
                    Some(Err(e)) => {
                        let e = masked(&e.to_string(), &connector.secrets);
                        own = Some(Failure::Failed(format!("the connector sent a RECORD whose record is not one: {e}")));
                        break;
                    }
                    None => Record { stream: String::new(), namespace: None, data: None },
                };
                // What the connector named is masked wherever a failure says
                // it: a stream's name is the connector's to choose.
                let said = |what: &str| masked(what, &connector.secrets);
                let stream = record.stream.as_str();
                let asked = outs.get_mut(stream).filter(|o| belongs(o.namespace.as_deref(), record.namespace.as_deref()));
                let Some(out) = asked else {
                    let full = match &record.namespace {
                        Some(ns) => format!("{ns}.{stream}"),
                        None => stream.to_string(),
                    };
                    own = Some(Failure::Failed(format!("the connector sent a record of {:?}, a stream not asked for", said(&full))));
                    break;
                };
                // A record's data is an object, a row: anything else (none at
                // all) would land as a line the clean step cannot read.
                let Some(raw) = record.data.filter(|d| d.get().trim_start().starts_with('{')) else {
                    own = Some(Failure::Failed(format!("the connector sent a record of {:?} whose data is not an object", said(stream))));
                    break;
                };
                // As the connector wrote it, on one line (as its message was),
                // written from the line itself.
                let data = raw.get().trim().as_bytes();
                bytes += data.len() as u64 + 1;
                if bytes > spec.max_bytes {
                    own = Some(Failure::Failed(format!("the streams are past max_bytes ({})", spec.max_bytes)));
                    break;
                }
                if let Err(e) = out.sink.write_all(data).and_then(|()| out.sink.write_all(b"\n")) {
                    own = Some(Failure::Failed(format!("output {stream}: {e}")));
                    break;
                }
                out.records += 1;
            }
            "LOG" | "TRACE" | "STATE" => {
                if let Some(m) = message(line) {
                    match envelope.kind.as_ref() {
                        "LOG" => pass_log(&m, &connector.secrets),
                        "STATE" => states.take(&m["state"]),
                        _ => error = error.or_else(|| trace_error(&m)),
                    }
                }
            }
            _ => {}
        }
    }
    strays.say("read");
    // Ended early (a cap, a stray stream, an output that failed): the
    // connector is stopped with the rest dropped.
    if let Some(f) = own {
        drop(running);
        return Err(f);
    }
    out_lines.say_if_cut();
    let status = running.finish()?;
    if let Some(e) = error {
        return Err(Failure::Failed(format!("the connector's read: {}", masked(&e, &connector.secrets))));
    }
    if !status.success() {
        return Err(Failure::Failed(format!("the connector's read exited with {status}")));
    }

    // Every stream flushed, then committed: the last moment a stop drops them
    // all is before the first commit.
    for (name, out) in outs.iter_mut() {
        out.sink.flush().map_err(|e| format!("output {name}: {e}"))?;
    }
    if let Some(sig) = stop::requested() {
        return Err(Failure::Stopped(sig));
    }
    // The state to save, made before any stream is committed: one too big for
    // the next run to read fails this one, nothing committed, the state left.
    // A run whose connector gives no state keeps the state the file held, its
    // output recorded all the same: a later run into it would read on from a
    // state past what it landed.
    let gave_state = states.given();
    let to_save = match &spec.state {
        None => None,
        // Written whatever the connector gave, so every output is recorded:
        // with no state yet, `"state": null`.
        Some(_) => {
            let next = states.next(previous.as_ref()).or_else(|| previous.clone());
            let mut outputs = landed_before.clone();
            outputs.push(output.clone());
            Some(format!("{}\n", serde_json::json!({ STATE_MARK: 1, "outputs": outputs, "state": next })))
        }
    };
    if let Some(file) = &to_save {
        if file.len() > MAX_STATE {
            return Err(Failure::Failed(format!(
                "the state the connector gave is {} bytes, past {MAX_STATE}, the most a state file may be",
                file.len()
            )));
        }
    }
    // One after another: a commit that fails partway leaves those before it
    // published, which the failure names (a retry that succeeds publishes them
    // all).
    // A plain path's sink renames into place, and a rename that failed did
    // not take. A URL's (`file://` too) goes through an object store, which
    // can fail after the object is in place (a lost answer; locally, a
    // metadata read after the rename).
    let known = !dagron_files::io::is_url(&output);
    let mut counts = serde_json::Map::new();
    let mut records = 0;
    let mut landed: Vec<String> = Vec::new();
    for (name, out) in outs {
        if let Err(e) = out.sink.commit() {
            return Err(commit_failed(&name, &e, &landed, known));
        }
        landed.push(format!("{name}.ndjson"));
        records += out.records;
        counts.insert(name, out.records.into());
    }
    let mut summary = serde_json::json!({ "records": records, "bytes": bytes, "output": output, "streams": counts });

    // The state last, once every stream has landed: a run that fails before
    // leaves it as it was, and the next reads the same rows again.
    if let Some(loc) = &spec.state {
        if !gave_state {
            eprintln!("{NAME}: the connector gave no state: {loc} keeps the state it held");
            summary["state"] = "unchanged".into();
        }
        match to_save {
            None => {}
            Some(file) => {
                let saved = io.create(loc).and_then(|mut sink| {
                    sink.write_all(file.as_bytes()).map_err(|e| e.to_string())?;
                    sink.commit()
                });
                if let Err(e) = saved {
                    return Err(Failure::Partly(format!(
                        "state {loc}: {e}: the streams landed ({}), but the state may not have been saved (check it): \
                         if it was not, the next run reads these rows again",
                        landed.join(", ")
                    )));
                }
                if gave_state {
                    summary["state"] = "saved".into();
                }
            }
        }
    }
    Ok(summary.to_string())
}

/// Whether two outputs are one place: two local directories that both exist
/// (a landed run's does, and this run's once its output is probed) are
/// compared resolved, through any symlink, the directory itself included;
/// otherwise as [`dagron_files::io::same_place`] has it (a URL as it reads).
fn same_output(a: &str, b: &str) -> bool {
    use dagron_files::io::is_url;
    if !is_url(a) && !is_url(b) {
        if let (Ok(a), Ok(b)) = (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
            return a == b;
        }
    }
    dagron_files::io::same_place(a, b)
}

/// A state file's connector state, and the outputs of the runs that saved it
/// where this step wrote it ([`STATE_MARK`]); a file without the mark is a
/// connector's state as it is. A marked one holds no state yet where its
/// state is `null` (its runs' connector gave none); one whose state is no
/// list or object, or whose outputs are not text, is refused.
fn unwrapped(file: Value) -> Result<(Option<Value>, Vec<String>), String> {
    match file {
        Value::Object(mut o) if o.contains_key(STATE_MARK) => {
            let outputs = match o.get("outputs") {
                Some(Value::Array(a)) => a.iter().map(|v| v.as_str().map(str::to_string)).collect::<Option<Vec<_>>>(),
                _ => None,
            }
            .ok_or("its `outputs` is not a list of the outputs that saved it")?;
            match o.remove("state") {
                Some(state @ (Value::Array(_) | Value::Object(_))) => Ok((Some(state), outputs)),
                Some(Value::Null) => Ok((None, outputs)),
                _ => Err("its `state` is not a connector's state (a JSON list or object)".into()),
            }
        }
        other => Ok((Some(other), Vec::new())),
    }
}

/// The `STATE` messages of a read, the last of each kind: per stream (by its
/// name and namespace), global, or legacy (one blob for the connector).
#[derive(Default, Debug)]
struct States {
    streams: Vec<((String, Option<String>), Value)>,
    global: Option<Value>,
    legacy: Option<Value>,
}

impl States {
    /// Whether the read gave any state.
    fn given(&self) -> bool {
        !self.streams.is_empty() || self.global.is_some() || self.legacy.is_some()
    }

    /// A `STATE` message's `state`, kept as the connector gave it, but for its
    /// counts (`sourceStats`), which are this run's, not state.
    fn take(&mut self, state: &Value) {
        let mut state = state.clone();
        if let Some(o) = state.as_object_mut() {
            o.remove("sourceStats");
            o.remove("destinationStats");
        }
        let kind = state.get("type").and_then(Value::as_str).unwrap_or_default().to_string();
        if let Some(key) = stream_key(&state) {
            match self.streams.iter_mut().find(|(k, _)| *k == key) {
                Some((_, v)) => *v = state,
                None => self.streams.push((key, state)),
            }
        } else if kind == "GLOBAL" || state.get("global").is_some() {
            self.global = Some(state);
        } else if let Some(data) = state.get("data") {
            self.legacy = Some(data.clone());
        }
    }

    /// The state to keep: the global one alone (a source gives one kind, the
    /// protocol says: a global state holds its streams' own); or each stream's, over the
    /// streams' the file held (a stream not read this run keeps its own); or
    /// the legacy blob. `None` where the read gave none.
    fn next(self, previous: Option<&Value>) -> Option<Value> {
        if let Some(global) = self.global {
            return Some(Value::Array(vec![global]));
        }
        if !self.streams.is_empty() {
            let mut out: Vec<Value> = previous
                .and_then(Value::as_array)
                .map(|held| {
                    held.iter()
                        .filter(|m| stream_key(m).is_some_and(|k| !self.streams.iter().any(|(new, _)| *new == k)))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            out.extend(self.streams.into_iter().map(|(_, m)| m));
            return Some(Value::Array(out));
        }
        self.legacy
    }
}

/// A per-stream state's stream: its name and namespace.
fn stream_key(state: &Value) -> Option<(String, Option<String>)> {
    let d = state.get("stream")?.get("stream_descriptor")?;
    let name = d.get("name")?.as_str()?.to_string();
    Some((name, d.get("namespace").and_then(Value::as_str).map(str::to_string)))
}

/// What a commit that failed says: the streams published before it, and of
/// its own whether it did not take (`known`, a file's rename) or whether it
/// did is not known (an object store, whose answer may be what was lost).
fn commit_failed(name: &str, err: &str, landed: &[String], known: bool) -> Failure {
    let e = format!("output {name}: {err}");
    let this = match known {
        true => format!("{name}.ndjson and the rest were not committed"),
        false => format!(
            "whether {name}.ndjson landed is not known (a store can complete a commit whose answer is lost: check \
             it), and the rest were not committed"
        ),
    };
    match (landed.is_empty(), known) {
        (true, true) => Failure::Failed(e),
        (true, false) => Failure::Partly(format!("{e}: none landed before it; {this}")),
        (false, _) => Failure::Partly(format!("{e}: landed before it, and left: {}; {this}", landed.join(", "))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_credential_is_masked_wherever_a_log_says_it() {
        let secrets = anywhere(&["sk_live_abcdef", "abc"]);
        assert_eq!(masked("auth sk_live_abcdef failed; again sk_live_abcdef", &secrets), "auth *** failed; again ***");
    }

    /// The secrets `values` are masked as, longest first, as `filled` has them.
    fn forms(values: &[&str]) -> Masks {
        let mut out = Masks::default();
        for v in values {
            said_as(v, &mut out);
        }
        out.sorted()
    }

    /// Masks of `forms`, each masked anywhere.
    fn anywhere(forms: &[&str]) -> Masks {
        Masks { anywhere: forms.iter().map(|f| f.to_string()).collect(), tokens: Vec::new() }
    }

    #[test]
    fn a_credential_is_masked_in_each_form_a_log_may_say_it() {
        // A key of several lines, logged a line at a time.
        let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\nBKcwggSjAgEAAoIBAQC7\n-----END PRIVATE KEY-----";
        let s = forms(&[pem]);
        assert_eq!(masked("key line: MIIEvQIBADANBgkqhkiG9w0BAQEFAASC", &s), "key line: ***");
        assert_eq!(masked(&format!("whole: {pem}"), &s), "whole: ***");
        // JSON-escaped, as a raw line quotes it, and percent-encoded, as a URL does.
        let s = forms(&["pa\"ss\\w/rd 1"]);
        assert_eq!(masked(r#"{"password": "pa\"ss\\w/rd 1"}"#, &s), r#"{"password": "***"}"#);
        assert_eq!(masked("GET https://u:pa%22ss%5Cw%2Frd%201@host/", &s), "GET https://u:***@host/");
        // Its escapes in small letters (or mixed) are the same octets.
        assert_eq!(masked("GET https://u:pa%22ss%5cw%2frd%201@host/", &s), "GET https://u:***@host/");
        // And the rest of a line is left as it was, escapes and all.
        assert_eq!(masked("100%ab, %zz and 50% left as they are", &s), "100%ab, %zz and 50% left as they are");
        // A credential that a `%` stands before, whose first two characters
        // read as an escape's hex digits, is masked all the same.
        let s = forms(&["abcd1234"]);
        assert_eq!(masked("token=%abcd1234; and abcd1234", &s), "token=%***; and ***");
        // (`%ABcd1234` is not it: its letters are others.)
        assert_eq!(masked("%ABcd1234", &s), "%ABcd1234");
        // Both at once: a `%` before an encoded form spelt in small letters.
        let s = forms(&["ab/xyz-123"]);
        assert_eq!(masked("u=%ab%2fxyz-123 v=%AB%2Fxyz-123 w=ab%2Fxyz-123", &s), "u=%*** v=%AB%2Fxyz-123 w=***");
        // A credential holding what reads as an escape is masked however the
        // log spells it.
        let s = forms(&["tok%2fen-1234"]);
        assert_eq!(masked("with tok%2fen-1234 and tok%2Fen-1234", &s), "with *** and ***");
        // A service account's JSON: the key inside it too, in its own forms,
        // and not its other values.
        let account = serde_json::json!({ "type": "service_account", "client_email": "etl@proj.iam.example", "private_key": pem }).to_string();
        let s = forms(&[&account]);
        assert_eq!(masked("signing with BKcwggSjAgEAAoIBAQC7", &s), "signing with ***");
        assert_eq!(masked(&format!("loaded {}", serde_json::json!(pem)), &s), "loaded \"***\"");
        assert_eq!(masked("as etl@proj.iam.example, a service_account", &s), "as etl@proj.iam.example, a service_account");
        // Too short to mask without masking every word it is part of: a
        // token, masked where it stands alone.
        assert_eq!(forms(&["abc"]), Masks { anywhere: vec![], tokens: vec!["abc".into()] });
        let s = forms(&["abcd\nef"]);
        assert_eq!(s.anywhere, ["abcd%0Aef", "abcd\\nef", "abcd\nef"]);
        assert_eq!(s.tokens, ["abcd", "ef"]);
    }

    #[test]
    fn a_short_credential_is_masked_where_it_stands_alone() {
        let s = forms(&["abc"]);
        assert_eq!(masked("password=abc; user abc, (abc)", &s), "password=***; user ***, (***)");
        assert_eq!(masked(r#"{"pin": "abc"}"#, &s), r#"{"pin": "***"}"#);
        assert_eq!(masked("abc", &s), "***");
        // Not inside a longer word.
        assert_eq!(masked("abcdef xabc labcl ab", &s), "abcdef xabc labcl ab");
        // A key's short last line, as a log line holds it alone.
        let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\nAb==\n-----END PRIVATE KEY-----";
        let s = forms(&[pem]);
        assert_eq!(masked("Ab==", &s), "***");
        assert_eq!(masked("  Ab==  ", &s), "  ***  ");
        assert_eq!(masked("xAb== Abacus", &s), "xAb== Abacus");
        // An edge that is no letter or digit needs none beside it.
        let s = forms(&["+x/"]);
        assert_eq!(masked("a+x/b", &s), "a***b");
        // Nothing to hide in one character, or in none that is a letter or
        // digit: masked, they would mask every `a`, every brace.
        assert_eq!(forms(&["a"]), Masks::default());
        assert!(forms(&["abcdefghij\n}\n=="]).tokens.is_empty());
        // A form masked anywhere is no token too.
        assert!(forms(&["abcdef"]).tokens.is_empty());
        // At the cut: a token ending where the passed-on part does is masked
        // only if what follows it, past the cut, is no letter or digit.
        let s = forms(&["abc"]);
        assert_eq!(masked_upto("key abc; more", &s, 7).0, "key ***");
        assert_eq!(masked_upto("key abcdef", &s, 7).0, "key abc");
        // The boundary is ASCII: `_` and a non-ASCII letter beside it are
        // edges (masking more, not less).
        assert_eq!(masked("x_abc_y éabc", &s), "x_***_y é***");
    }

    #[test]
    fn a_line_is_masked_only_as_far_as_it_is_passed_on() {
        let secrets = anywhere(&["sk_live_abcdef"]);
        // A credential the cut falls inside is masked, not passed on in part.
        let line = format!("{}sk_live_abcdef and more", "x".repeat(10));
        assert_eq!(masked_upto(&line, &secrets, 14), ("xxxxxxxxxx***".to_string(), line.len() - 14));
        assert_eq!(masked_upto(&line, &secrets, 9), ("xxxxxxxxx".to_string(), line.len() - 9));
        assert_eq!(passed_on("short sk_live_abcdef", &secrets, 100), "short ***");
        assert!(passed_on(&"y".repeat(50), &secrets, 10).ends_with("(40 bytes more, not passed on)"));
        // Dense, overlapping matches are marked once each byte: a near-limit
        // line of them costs its own length, not a list of every match.
        let dense = anywhere(&["aaaa"]);
        assert_eq!(masked(&"a".repeat(1 << 16), &dense), "***");
        assert_eq!(masked("aaaab", &dense), "***b");
    }

    #[test]
    fn a_log_level_is_one_of_the_protocol_s_or_none() {
        let level = |v: Value| log_level(&serde_json::json!({ "level": v }));
        assert_eq!(level("warn".into()), "WARN");
        assert_eq!(level(" Warning ".into()), "WARN");
        assert_eq!(level("ERROR".into()), "ERROR");
        assert_eq!(level("sk_live_abcdef".into()), "LOG", "anything else is not passed on");
        assert_eq!(level(Value::Null), "LOG");
    }

    #[test]
    fn a_stream_in_several_namespaces_is_refused_by_name() {
        let catalog = serde_json::json!({ "streams": [
            { "name": "orders", "namespace": "sales", "supported_sync_modes": ["full_refresh"] },
            { "name": "orders", "namespace": "support", "supported_sync_modes": ["full_refresh"] },
            { "name": "refunds", "namespace": "sales", "supported_sync_modes": ["full_refresh"] }
        ] });
        match configured(&catalog, &["orders".into()], false) {
            Err(Failure::Spec(e)) => assert!(e.contains("\"orders\" in more than one namespace (sales, support)"), "{e}"),
            _ => panic!("an ambiguous name is the spec's fault"),
        }
        // One namespace: by name, as before.
        let c = configured(&catalog, &["refunds".into()], false).unwrap_or_else(|_| panic!());
        assert_eq!(c["streams"][0]["stream"]["namespace"], "sales");
    }

    #[test]
    fn a_line_starting_as_a_json_object_is_told_from_text() {
        assert!(starts_as_an_object(r#"{"type":"RECORD","record":{"stream":"orders","data":{"id":2,"na"#));
        assert!(starts_as_an_object(r#"{"record":{"stream":"orders","data":{"id":2"#));
        assert!(starts_as_an_object(r#"{ "type": "LOG""#));
        // A Python dict as Python prints it, a set, text: not messages.
        assert!(!starts_as_an_object("{'a': 1}"));
        assert!(!starts_as_an_object("{1, 2}"));
        assert!(!starts_as_an_object("{}"));
        assert!(!starts_as_an_object("this line is no message"));
        // Cut short: starts as one, and is not JSON.
        assert!(cut_short(r#" {"record":{"stream":"orders","data":{"id":2 "#));
        assert!(!cut_short(r#"{"valid": "JSON, no message"}"#));
        assert!(!cut_short("{'a': 1}"));
    }

    #[test]
    fn the_state_kept_is_the_last_of_each_stream_over_the_last_run_s() {
        let st = |name: &str, cursor: u64| serde_json::json!({
            "type": "STREAM", "stream": { "stream_descriptor": { "name": name }, "stream_state": { "cursor": cursor } },
            "sourceStats": { "recordCount": 2.0 }
        });
        let mut s = States::default();
        s.take(&st("orders", 2));
        s.take(&st("orders", 4));
        s.take(&st("events", 9));
        // A stream the last run kept and this one did not read keeps its own.
        let previous = serde_json::json!([
            { "type": "STREAM", "stream": { "stream_descriptor": { "name": "orders" }, "stream_state": { "cursor": 1 } } },
            { "type": "STREAM", "stream": { "stream_descriptor": { "name": "refunds" }, "stream_state": { "cursor": 7 } } }
        ]);
        let next = s.next(Some(&previous)).unwrap();
        let cursors: Vec<(String, u64)> = next
            .as_array()
            .unwrap()
            .iter()
            .map(|m| (stream_key(m).unwrap().0, m["stream"]["stream_state"]["cursor"].as_u64().unwrap()))
            .collect();
        assert_eq!(cursors, [("refunds".into(), 7), ("orders".into(), 4), ("events".into(), 9)]);
        assert!(next[1].get("sourceStats").is_none(), "a run's counts are no state");
        // Global: that alone. Legacy: its blob. None given: none to keep.
        let mut s = States::default();
        s.take(&serde_json::json!({ "type": "GLOBAL", "global": { "shared_state": { "lsn": 5 } } }));
        assert_eq!(s.next(Some(&previous)).unwrap()[0]["global"]["shared_state"]["lsn"], 5);
        let mut s = States::default();
        s.take(&serde_json::json!({ "data": { "orders": { "cursor": 3 } } }));
        assert_eq!(s.next(None), Some(serde_json::json!({ "orders": { "cursor": 3 } })));
        assert_eq!(States::default().next(Some(&previous)), None);
        // A file this step wrote holds the state with the output it landed;
        // one without the mark is a connector's state as it is.
        let file = serde_json::json!({ STATE_MARK: 1, "outputs": ["o/ds=1/", "o/ds=2/"], "state": [1] });
        assert_eq!(unwrapped(file), Ok((Some(serde_json::json!([1])), vec!["o/ds=1/".to_string(), "o/ds=2/".to_string()])));
        assert_eq!(unwrapped(serde_json::json!([2])), Ok((Some(serde_json::json!([2])), vec![])));
        // Outputs recorded before any state was given.
        let none_yet = serde_json::json!({ STATE_MARK: 1, "outputs": ["o/ds=1/"], "state": null });
        assert_eq!(unwrapped(none_yet), Ok((None, vec!["o/ds=1/".to_string()])));
        // Marked, but not what this step writes: refused, not passed on.
        assert!(unwrapped(serde_json::json!({ STATE_MARK: 1, "outputs": [], "state": 7 })).unwrap_err().contains("`state`"));
        assert!(unwrapped(serde_json::json!({ STATE_MARK: 1, "outputs": "o/", "state": [] })).unwrap_err().contains("`outputs`"));
    }

    #[test]
    fn with_a_state_a_stream_with_a_cursor_is_read_incrementally() {
        let catalog = serde_json::json!({ "streams": [
            { "name": "charges", "supported_sync_modes": ["full_refresh", "incremental"], "default_cursor_field": ["created"] },
            { "name": "customers", "supported_sync_modes": ["full_refresh"] },
            { "name": "events", "supported_sync_modes": ["full_refresh", "incremental"], "source_defined_cursor": true },
            { "name": "logs", "supported_sync_modes": ["full_refresh", "incremental"] }
        ] });
        let names: Vec<String> = ["charges", "customers", "events", "logs"].map(String::from).to_vec();
        let c = configured(&catalog, &names, true).unwrap_or_else(|_| panic!());
        let modes: Vec<(&str, &str)> = c["streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| (s["sync_mode"].as_str().unwrap(), s["destination_sync_mode"].as_str().unwrap()))
            .collect();
        // A cursor (default or the source's own) and incremental offered: read
        // so; none to go by (`logs`), or full refresh only: as without.
        assert_eq!(modes, [("incremental", "append"), ("full_refresh", "overwrite"), ("incremental", "append"), ("full_refresh", "overwrite")]);
        assert_eq!(c["streams"][0]["cursor_field"], serde_json::json!(["created"]));
        let c = configured(&catalog, &names, false).unwrap_or_else(|_| panic!());
        assert!(c["streams"].as_array().unwrap().iter().all(|s| s["sync_mode"] == "full_refresh"));
    }

    #[test]
    fn a_record_is_its_streams_only_in_its_namespace() {
        // Neither has one: a connector with no namespaces.
        assert!(belongs(None, None));
        // The same one.
        assert!(belongs(Some("shop"), Some("shop")));
        // Another one, or one where the stream has none: not this stream.
        assert!(!belongs(Some("shop"), Some("other")));
        assert!(!belongs(None, Some("other")));
        // The record names none (as the Python CDK writes it): the name is
        // unique in the catalog, so it can only be this stream.
        assert!(belongs(Some("shop"), None));
    }

    #[test]
    fn a_failed_commit_says_what_landed_and_what_is_not_known() {
        let said = |f: Failure| match f {
            Failure::Failed(e) => format!("failed: {e}"),
            Failure::Partly(e) => format!("partly: {e}"),
            _ => panic!("a commit fails as Failed or Partly"),
        };
        // A file's rename that failed did not take.
        assert_eq!(said(commit_failed("a", "denied", &[], true)), "failed: output a: denied");
        let e = said(commit_failed("b", "denied", &["a.ndjson".into()], true));
        assert_eq!(e, "partly: output b: denied: landed before it, and left: a.ndjson; b.ndjson and the rest were not committed");
        // An object store's may have, its answer lost: never "nothing".
        let e = said(commit_failed("a", "connection reset", &[], false));
        assert!(e.starts_with("partly: ") && e.contains("none landed before it; whether a.ndjson landed is not known"), "{e}");
        let e = said(commit_failed("b", "timed out", &["a.ndjson".into()], false));
        assert!(e.contains("left: a.ndjson; whether b.ndjson landed is not known") && e.contains("check it"), "{e}");
    }

    #[test]
    fn a_line_is_read_whole_or_not_past_its_limit() {
        let mut r = std::io::BufReader::with_capacity(4, &b"one\r\ntwo\n\nlong line here\nlast"[..]);
        let mut buf = Vec::new();
        let mut next = |r: &mut std::io::BufReader<&[u8]>| {
            let l = read_line(r, &mut buf, 8).unwrap();
            (l, String::from_utf8(buf.clone()).unwrap())
        };
        assert_eq!(next(&mut r), (Line::Whole, "one".into()));
        assert_eq!(next(&mut r), (Line::Whole, "two".into()));
        assert_eq!(next(&mut r), (Line::Whole, String::new()));
        // Past the limit: no more of it read than the limit, the rest dropped.
        let (l, held) = next(&mut r);
        assert!(l == Line::Long && held.len() <= 8, "{held}");
        assert_eq!(skip_line(&mut r).unwrap() + held.len() as u64, "long line here".len() as u64);
        assert_eq!(next(&mut r), (Line::Whole, "last".into()));
        assert_eq!(next(&mut r).0, Line::End);
    }

    #[test]
    fn the_config_is_filled_from_the_variables_it_names() {
        // The variables by a lookup of the test's own, not the process's
        // environment, which other tests' threads share.
        let lookup = |var: &str| (var == "KEY").then(|| "sk_test_1234".to_string());
        let config = serde_json::json!({
            "account_id": "acct_1",
            "client_secret": { "from_env": "KEY" },
            "nested": [{ "token": { "from_env": "KEY" } }]
        });
        let (filled_, secrets, vars) = filled_from(&config, &lookup).unwrap();
        assert_eq!(filled_["client_secret"], "sk_test_1234");
        assert_eq!(filled_["nested"][0]["token"], "sk_test_1234");
        assert_eq!((secrets, vars.len()), (anywhere(&["sk_test_1234"]), 2));
        let e = filled_from(&serde_json::json!({ "k": { "from_env": "UNSET" } }), &lookup).unwrap_err();
        assert!(e.contains("config.k: UNSET is not set"), "{e}");
    }

    #[test]
    fn a_line_that_is_no_message_is_passed_on_cut_short() {
        let secrets = anywhere(&["sk_live_abcdef"]);
        assert_eq!(echoed("a print with sk_live_abcdef", &secrets), "a print with ***");
        let long = format!("{{\"type\":\"RECORD\",\"record\":{{\"data\":{{\"name\":\"{}é", "x".repeat(MAX_ECHO));
        let e = echoed(&long, &secrets);
        assert!(e.len() < MAX_ECHO + 64 && e.ends_with("bytes more, not passed on)"), "{}", &e[e.len() - 60..]);
    }

    #[test]
    fn the_catalog_asks_for_the_streams_named_as_the_connector_offers_them() {
        let catalog = serde_json::json!({ "streams": [
            { "name": "charges", "supported_sync_modes": ["full_refresh", "incremental"] },
            { "name": "events", "supported_sync_modes": ["incremental"], "default_cursor_field": ["created"] },
            { "name": "customers", "supported_sync_modes": ["full_refresh"] }
        ] });
        let c = configured(&catalog, &["events".into(), "charges".into()], false).unwrap_or_else(|_| panic!());
        assert_eq!(c["streams"][0]["stream"]["name"], "events");
        assert_eq!((c["streams"][0]["sync_mode"].as_str(), &c["streams"][0]["cursor_field"]), (Some("incremental"), &serde_json::json!(["created"])));
        assert_eq!(c["streams"][1]["sync_mode"], "full_refresh");
        assert_eq!(c["streams"][1]["destination_sync_mode"], "overwrite");
        match configured(&catalog, &["refunds".into()], false) {
            Err(Failure::Spec(e)) => assert!(e.contains("no stream \"refunds\"") && e.contains("charges, customers, events"), "{e}"),
            _ => panic!("a stream the connector has not is the spec's fault"),
        }
    }

    #[test]
    fn a_trace_error_says_what_the_connector_said() {
        let m = message(r#"{"type":"TRACE","trace":{"type":"ERROR","error":{"message":"Invalid API key","internal_message":"401 from api.stripe.com"}}}"#).unwrap();
        assert_eq!(trace_error(&m).unwrap(), "Invalid API key (401 from api.stripe.com)");
        assert!(message("not json at all").is_none() && message("{\"no\":\"type\"}").is_none());
        let m = message(r#"{"type":"TRACE","trace":{"type":"ESTIMATE"}}"#).unwrap();
        assert!(trace_error(&m).is_none());
    }
}
