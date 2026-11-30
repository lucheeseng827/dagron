//! dagron-step-fetch — copy a file drop into the landing location, as a task.
//!
//! Reads its spec from a `step: file-fetch` task's `with:` (`DAGRON_STEP_WITH`,
//! JSON, which dagron fills), or else from `FETCH_SPEC` (or the file
//! `FETCH_SPEC_FILE`), YAML as [`dagron_extract::fetch`] describes. Copies a
//! file, or every file a wildcard matches, byte for byte, from its source to
//! `output` (a path, or an `s3://`, `gs://`, `az://` or `file://` URL; ending
//! in `/`, where files land under their own names). A file appears only once
//! its last byte is in. Every file is fetched before any lands, so a source
//! that fails lands none; they then land one at a time, and an output that
//! fails, or a stop, partway through leaves those landed before it, which the
//! failure names. Prints one line of JSON to stdout at the end, for a `when:`
//! to gate on: `{"bytes":1024,"output":"…"}`, and for files under a prefix
//! `{"bytes":…,"count":2,"output":"…/","files":["a.csv","b.csv"]}`.
//!
//! **HTTPS** is a GET (reqwest, rustls), redirects followed on the source's
//! own origin only, its body streamed into the output.
//!
//! **SFTP** is OpenSSH's own client, `sftp`, in batch mode, which the image
//! carries: the reference implementation, so whatever server a partner runs,
//! it speaks it. It is run with no configuration but the step's (`-F
//! /dev/null`), a `known_hosts` holding only the pinned `host_key` and
//! `StrictHostKeyChecking=yes`, so a server presenting any other key is
//! refused before the credential is sent. A private key is written to a file
//! only the step can read, in a directory of the step's own removed when it
//! ends; a password is answered through `SSH_ASKPASS` by this binary, from the
//! variable it is already in, never on a command line or in a file. The files
//! are fetched there (a wildcard expanded by `sftp`, as `get` does), watched
//! against `max_bytes` and `max_files` as they arrive, and then copied out.
//!
//! **FTPS** is FTP over TLS, explicit (`AUTH TLS`, then `PROT P` on every data
//! connection; rustls, the session resumed on the data connections, as servers
//! that require it check), passive, binary. A data connection goes to the
//! server the control connection reached, whatever address `PASV` names. A
//! wildcard is matched against the directory's files (`MLSD`), or its names
//! where the server has no `MLSD` (`NLST`). The server's
//! certificate is checked against the system's roots, or `ca_cert` alone. The
//! client blocks, so it runs on a thread of its own, and a stop ends the step
//! at once whatever it is waiting for ([`interruptible`]).
//!
//! Exit codes: 2 for a spec or a configuration that cannot run, 1 for the
//! source or the output failing, `128 + signal` when stopped. A failed or
//! stopped run leaves nothing at the output, but for the files landed before
//! a failure partway through landing several.

mod stop;

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use dagron_extract::fetch::{matches, Auth, HostKey, Source, Spec, ENV};
use dagron_files::io::{Io, Sink};

const NAME: &str = "dagron-step-fetch";

fn fail(code: u8, msg: impl std::fmt::Display) -> ExitCode {
    eprintln!("{NAME}: {msg}");
    ExitCode::from(code)
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.trim().is_empty())
}

/// Set on the `sftp` child for a password: the variable holding it. OpenSSH
/// asks [`askpass`] (this binary again, through `SSH_ASKPASS`) for it.
const ASKPASS_VAR: &str = "DAGRON_STEP_FETCH_ASKPASS_VAR";

fn main() -> ExitCode {
    // Run as OpenSSH's SSH_ASKPASS, with the prompt as the one argument.
    if let Some(var) = env(ASKPASS_VAR) {
        if std::env::args_os().len() == 2 {
            return askpass(&var);
        }
    }
    if dagron_logging::version_requested(NAME) {
        return ExitCode::SUCCESS;
    }
    stop::install();
    let spec = match load() {
        Ok(s) => s,
        Err(e) => return fail(2, e),
    };
    // The credential, before anything is asked of the source: set, and (for a
    // header) one a header can carry. Never printed.
    let credential = match &spec.auth {
        Auth::None => None,
        Auth::Bearer { var } | Auth::Header { var, .. } | Auth::Password { var } | Auth::PrivateKey { var } => {
            match std::env::var(var).ok().filter(|v| !v.is_empty()) {
                Some(v) => Some(v),
                None => {
                    return fail(2, format!("auth: {var} is not set; give it to the task with `value_from: {{ secret: … }}`"))
                }
            }
        }
    };
    let carried = match (&spec.auth, &credential) {
        (Auth::Bearer { var }, Some(c)) => Some((var, format!("Bearer {c}"))),
        (Auth::Header { var, .. }, Some(c)) => Some((var, c.clone())),
        _ => None,
    };
    if let Some((var, value)) = carried {
        if reqwest::header::HeaderValue::from_str(&value).is_err() {
            return fail(2, format!("auth: {var} holds a value no header can carry (a line break?)"));
        }
    }

    // A `ca_cert` the step cannot read is the spec's fault, said before the
    // source is asked: exit 2, as any spec that cannot run.
    if spec.ca_cert.is_some() {
        if let Err(e) = tls_config(spec.ca_cert.as_deref()) {
            return fail(2, e);
        }
    }

    // A password goes into a login (FTP's `PASS`, sftp's prompt): a line break
    // or another control character in it is refused, never sent.
    if let (Auth::Password { var }, Some(pw)) = (&spec.auth, &credential) {
        if pw.chars().any(char::is_control) {
            return fail(2, format!("auth: {var} holds a line break or another control character, which no login carries"));
        }
    }

    // The contract requires FTPS's password; never an empty one in its place.
    if matches!(spec.source, Source::Ftps { .. }) && credential.is_none() {
        return fail(2, "an ftps:// source needs `auth: { password: VAR }`");
    }

    // The output first: one the step cannot write is refused before the source
    // is asked. Where files land under their own names, that is a probe the
    // step drops. Every way out of here but the commit drops an output
    // uncommitted, which aborts it (a local temporary removed, a multipart
    // upload aborted).
    let mut io = Io::default();
    let output = spec.output.trim().to_string();
    let first = if spec.lands_under() {
        io.create(&format!("{output}{PROBE}")).map(|probe| {
            probe.abort();
            None
        })
    } else {
        io.create(&output).map(Some)
    };
    let first = match first {
        Ok(s) => s,
        Err(e) => return fail(2, format!("output: {e}")),
    };
    let landed = match &spec.source {
        Source::Https { url } => {
            let mut sink = first.expect("an https source names its output");
            https(&spec, url, credential.as_deref(), &mut *sink)
                .and_then(|bytes| commit(sink, bytes, dagron_files::io::is_url(spec.output.trim())))
                .map(|bytes| vec![(String::new(), bytes)])
        }
        Source::Sftp { user, host, port, path } => Private::new().map_err(Failure::Failed).and_then(|dir| {
            let files = sftp(&spec, user, host, *port, path, credential.as_deref(), &dir)?;
            land(&mut io, &spec, first, &files)
        }),
        Source::Ftps { .. } => Private::new().map_err(Failure::Failed).and_then(|dir| {
            let (job, stage) = (spec.clone(), dir.0.clone());
            let password = credential.clone().ok_or("an ftps:// source needs `auth: { password: VAR }`")?;
            let files = interruptible(move || ftps(&job, &password, &stage))?;
            land(&mut io, &spec, first, &files)
        }),
    };
    match landed {
        Ok(files) => {
            let bytes: u64 = files.iter().map(|(_, b)| b).sum();
            let out = serde_json::to_string(&output).expect("a string");
            if spec.lands_under() {
                let names: Vec<&str> = files.iter().map(|(n, _)| n.as_str()).collect();
                let names = serde_json::to_string(&names).expect("strings");
                println!("{{\"bytes\":{bytes},\"count\":{},\"output\":{out},\"files\":{names}}}", files.len());
            } else {
                println!("{{\"bytes\":{bytes},\"output\":{out}}}");
            }
            ExitCode::SUCCESS
        }
        Err(Failure::Stopped(sig)) => {
            eprintln!("{NAME}: stopped by {}: nothing was committed", stop::name(sig));
            ExitCode::from(u8::try_from(128 + sig).unwrap_or(1))
        }
        Err(Failure::Failed(e)) => fail(1, format!("{e}; nothing was committed")),
        Err(Failure::Partly(e, code)) => fail(code, e),
        Err(Failure::Unknown(e)) => fail(1, e),
    }
}

/// Answer OpenSSH's password prompt with the variable the password is in,
/// which the task was given from a secret and `sftp` passed down.
fn askpass(var: &str) -> ExitCode {
    match std::env::var(var) {
        Ok(pw) => {
            println!("{pw}");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::from(1),
    }
}

/// The spec: a step task's `with:`, or the `FETCH_SPEC` variables.
fn load() -> Result<Spec, String> {
    if let Some(raw) = env("DAGRON_STEP_WITH") {
        // Refused by dagron too, when the workflow is saved.
        if let Some(k) = ENV.iter().find(|k| std::env::var_os(k).is_some()) {
            return Err(format!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone"));
        }
        let with: serde_json::Value =
            serde_json::from_str(&raw).map_err(|e| format!("DAGRON_STEP_WITH is not JSON: {e}"))?;
        let yaml = serde_yaml::to_value(&with).map_err(|e| format!("DAGRON_STEP_WITH: {e}"))?;
        return Spec::from_yaml(&yaml).map_err(|e| format!("with: {e}"));
    }
    let text = match (env("FETCH_SPEC"), env("FETCH_SPEC_FILE")) {
        (Some(t), None) => t,
        (None, Some(p)) => std::fs::read_to_string(&p).map_err(|e| format!("{p}: {e}"))?,
        (Some(_), Some(_)) => return Err("set FETCH_SPEC or FETCH_SPEC_FILE, not both".into()),
        (None, None) => return Err("no spec: set FETCH_SPEC (YAML) or FETCH_SPEC_FILE, or run it as `step: file-fetch`".into()),
    };
    Spec::parse(&text).map_err(|e| format!("FETCH_SPEC: {e}"))
}

enum Failure {
    Stopped(i32),
    /// Nothing was committed.
    Failed(String),
    /// Landing stopped or failed after some files had landed: the message
    /// says which, and the exit code why (1, or `128 + signal`).
    Partly(String, u8),
    /// An object store's commit failed, before any other file landed: the
    /// store may have completed it all the same, its answer lost. Exit 1.
    Unknown(String),
}

impl From<String> for Failure {
    fn from(e: String) -> Self {
        Failure::Failed(e)
    }
}

impl From<&str> for Failure {
    fn from(e: &str) -> Self {
        Failure::Failed(e.to_string())
    }
}

/// A URL as a message shows it: without its query, where a token may be.
fn shown(url: &str) -> String {
    url.split(['?', '#']).next().unwrap_or(url).to_string()
}

/// A reqwest error as a message says it: without the URL reqwest keeps in it
/// (query and all, a signed URL's token), with its causes after it, and with
/// the query of any URL a cause names cut too ([`scrubbed`]): no nested error
/// of reqwest's dependencies is trusted to leave one out.
fn said(e: reqwest::Error) -> String {
    let e = e.without_url();
    scrubbed(&format!("{e}{}", causes(&e)))
}

/// `text` with the query and fragment of each URL in it cut, as [`shown`]
/// cuts one's. A URL runs from its scheme to the next space; the punctuation
/// that closes it in prose (`):`, a quote, `>,`) is kept, which no token is
/// made of.
fn scrubbed(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find("://") {
        let (before, from) = rest.split_at(i);
        out.push_str(before);
        let end = from.find(char::is_whitespace).unwrap_or(from.len());
        let (url, after) = from.split_at(end);
        match url.find(['?', '#']) {
            Some(q) => {
                out.push_str(&url[..q]);
                let tail = &url[q..];
                let closing = tail.trim_end_matches([')', ']', '"', '\'', '>', ':', ',', ';', '.']);
                out.push_str(&tail[closing.len().max(1)..]);
            }
            None => out.push_str(url),
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

/// An error's causes, each after a colon: what reqwest's own message leaves out.
fn causes(e: &dyn std::error::Error) -> String {
    let mut out = String::new();
    let mut next = e.source();
    while let Some(c) = next {
        out.push_str(": ");
        out.push_str(&c.to_string());
        next = c.source();
    }
    out
}

/// Resolves once a stop is asked for.
async fn stopped() {
    while stop::requested().is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// GET the source and stream its body into `out`: the bytes copied.
fn https(spec: &Spec, url: &str, credential: Option<&str>, out: &mut dyn Write) -> Result<u64, Failure> {
    let first = reqwest::Url::parse(url).map_err(|e| format!("source: {e}"))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("starting the HTTP runtime: {e}"))?;
    // Redirects are followed on the source's origin only: elsewhere they would
    // carry the credential (reqwest drops `Authorization` across hosts, but
    // not an API key in a header of its own).
    let origin = first.origin();
    let redirects = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 10 {
            attempt.error("more than 10 redirects")
        } else if attempt.url().origin() == origin {
            attempt.follow()
        } else {
            let to = attempt.url().origin().ascii_serialization();
            attempt.error(format!("redirected to {to}, off the source's own origin"))
        }
    });
    let loopback = dagron_extract::fetch::loopback(url);
    let mut client = reqwest::Client::builder();
    // Plain http to this machine is reached directly, never through a proxy
    // from the environment, which would see the credential in the clear.
    if first.scheme() == "http" && loopback {
        client = client.no_proxy();
    }
    // `ca_cert` pins the server's certificate, or its CA's: trusted instead
    // of the system's roots, not beside them, as FTPS trusts it ([`Pinned`]).
    if spec.ca_cert.is_some() {
        client = client.use_preconfigured_tls(tls_config(spec.ca_cert.as_deref())?);
    }
    let client = client
        .redirect(redirects)
        .connect_timeout(Duration::from_secs(spec.timeout_secs))
        .read_timeout(Duration::from_secs(spec.timeout_secs))
        .user_agent(dagron_logging::version_line(NAME))
        .build()
        .map_err(|e| format!("building the HTTP client: {e}"))?;
    let mut req = client.get(first.clone());
    match (&spec.auth, credential) {
        (Auth::Bearer { .. }, Some(c)) => req = req.bearer_auth(c),
        (Auth::Header { name, .. }, Some(c)) => req = req.header(name.as_str(), c),
        _ => {}
    }
    let at = shown(url);
    let sent = rt.block_on(async {
        tokio::select! {
            r = req.send() => Some(r),
            () = stopped() => None,
        }
    });
    let mut resp = match sent {
        None => return Err(Failure::Stopped(stop::requested().unwrap_or(15))),
        Some(Ok(r)) => r,
        // `at` is the URL as messages show it; the error says none ([`said`]).
        Some(Err(e)) => {
            let e = said(e);
            return Err(Failure::Failed(format!("GET {at}: {e}{}", cert_hint(spec.ca_cert.is_some(), &e))));
        }
    };
    let status = resp.status();
    // 206 answers a range this GET never asked for: only a whole 200 (or
    // another 2xx with the whole body) is the file.
    if !status.is_success() || status == reqwest::StatusCode::PARTIAL_CONTENT {
        // Only the status: a body may echo the request, credential and all.
        return Err(Failure::Failed(format!("GET {at} answered {status}")));
    }
    if let Some(len) = resp.content_length().filter(|n| *n > spec.max_bytes) {
        return Err(Failure::Failed(format!("{at} is {len} bytes, past max_bytes ({})", spec.max_bytes)));
    }
    let mut bytes = 0u64;
    loop {
        let chunk = rt.block_on(async {
            tokio::select! {
                c = resp.chunk() => Some(c),
                () = stopped() => None,
            }
        });
        let chunk = match chunk {
            None => return Err(Failure::Stopped(stop::requested().unwrap_or(15))),
            Some(Ok(Some(c))) => c,
            Some(Ok(None)) => break,
            Some(Err(e)) => return Err(Failure::Failed(format!("reading {at}: {}", said(e)))),
        };
        bytes += chunk.len() as u64;
        if bytes > spec.max_bytes {
            return Err(Failure::Failed(format!("{at} is past max_bytes ({})", spec.max_bytes)));
        }
        out.write_all(&chunk).map_err(|e| format!("output: {e}"))?;
    }
    Ok(bytes)
}

/// A directory only this process may read, removed when dropped: where an
/// SFTP fetch keeps its credential, its `known_hosts` and the file.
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

    /// Write a file in it that only this process may read.
    fn write(&self, name: &str, content: &[u8], mode: u32) -> Result<PathBuf, String> {
        let path = self.0.join(name);
        let mut o = std::fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut o, mode);
        #[cfg(not(unix))]
        let _ = mode;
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

/// The `known_hosts` line that pins `key` for `host:port`, as OpenSSH writes
/// one: `[host]:port` for a port other than 22.
fn known_hosts_line(host: &str, port: u16, key: &HostKey) -> String {
    let name = if port == 22 { host.to_string() } else { format!("[{host}]:{port}") };
    format!("{name} {} {}\n", key.kind, key.base64)
}

/// The `sftp` client: OpenSSH's (the image carries it), looked up in
/// [`SFTP_PATH`]. Neither is a variable: a task's `env:` must not choose the
/// program its credential is handed to.
const SFTP: &str = "sftp";

/// Where `sftp`, and the `ssh` it runs, are looked up: the system's
/// directories, whatever PATH the task was given.
const SFTP_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// A remote path as an `sftp` batch argument: unquoted, as `sftp` reads a
/// wildcard inside quotes as the character itself, and so every ASCII
/// character but a letter, a digit, `/ . _ -` and the wildcard's own (`*`,
/// `?`, which `get` expands) escaped with a backslash, which makes it the
/// name's (a space, a quote, a `#`).
fn sftp_arg(path: &str) -> String {
    let mut out = String::with_capacity(path.len() * 2);
    for c in path.chars() {
        if c.is_ascii() && !c.is_ascii_alphanumeric() && !matches!(c, '/' | '.' | '_' | '-' | '*' | '?') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Fetch `path` (a file, or every file its wildcard matches, which `sftp`'s
/// `get` expands) with OpenSSH's `sftp` into `dir`.
fn sftp(
    spec: &Spec,
    user: &str,
    host: &str,
    port: u16,
    path: &str,
    credential: Option<&str>,
    dir: &Private,
) -> Result<Staged, Failure> {
    let key = spec.host_key.as_ref().ok_or("an sftp:// source needs `host_key`")?;
    let at = format!("sftp://{user}@{host}:{port}{path}");
    let known = dir.write("known_hosts", known_hosts_line(host, port, key).as_bytes(), 0o600)?;
    let stage = dir.0.join("files");
    std::fs::create_dir(&stage).map_err(|e| format!("{}: {e}", stage.display()))?;
    // Into the directory, each file under its own name.
    let batch = dir.write("batch", format!("get {} \"{}/\"\n", sftp_arg(path), stage.display()).as_bytes(), 0o600)?;
    let mut cmd = std::process::Command::new(SFTP);
    // An environment of its own: none of the task's other secrets, and a PATH
    // the task's `env:` does not choose (`sftp` is looked up in this one, and
    // finds `ssh` in it). HOME, where ssh expects its user's directory.
    cmd.env_clear().env("PATH", SFTP_PATH);
    if let Some(home) = std::env::var_os("HOME") {
        cmd.env("HOME", home);
    }
    // This configuration and no other: not ~/.ssh/config, not the system's.
    // Not `-q`, which would also hide why a connection failed ("Host key
    // verification failed."): LogLevel=ERROR keeps it to that.
    cmd.args(["-F", "/dev/null"]);
    let opt = |cmd: &mut std::process::Command, o: String| {
        cmd.arg("-o").arg(o);
    };
    // Before `-b`, which asks for BatchMode=yes: OpenSSH keeps the first value
    // it is given, and a password needs its prompt answered (by SSH_ASKPASS).
    match (&spec.auth, credential) {
        (Auth::PrivateKey { .. }, Some(k)) => {
            // OpenSSH refuses a key without its closing line break.
            let k = if k.ends_with('\n') { k.to_string() } else { format!("{k}\n") };
            let id = dir.write("id", k.as_bytes(), 0o600)?;
            opt(&mut cmd, "BatchMode=yes".into());
            opt(&mut cmd, format!("IdentityFile={}", id.display()));
            opt(&mut cmd, "IdentitiesOnly=yes".into());
            opt(&mut cmd, "PreferredAuthentications=publickey".into());
            opt(&mut cmd, "PasswordAuthentication=no".into());
        }
        (Auth::Password { var }, Some(pw)) => {
            // The prompt is answered by this binary, from the variable the
            // password is already in: never a command line, never a file.
            let me = std::env::current_exe().map_err(|e| format!("finding this binary for SSH_ASKPASS: {e}"))?;
            opt(&mut cmd, "BatchMode=no".into());
            opt(&mut cmd, "PubkeyAuthentication=no".into());
            opt(&mut cmd, "PreferredAuthentications=password,keyboard-interactive".into());
            opt(&mut cmd, "NumberOfPasswordPrompts=1".into());
            cmd.env("SSH_ASKPASS", me)
                .env("SSH_ASKPASS_REQUIRE", "force")
                .env("DISPLAY", ":0")
                .env(ASKPASS_VAR, var)
                .env(var, pw);
        }
        _ => return Err(Failure::Failed("an sftp:// source needs `auth`: private_key or password".into())),
    }
    opt(&mut cmd, "StrictHostKeyChecking=yes".into());
    opt(&mut cmd, format!("UserKnownHostsFile={}", known.display()));
    opt(&mut cmd, "GlobalKnownHostsFile=/dev/null".into());
    opt(&mut cmd, "UpdateHostKeys=no".into());
    opt(&mut cmd, "CheckHostIP=no".into());
    opt(&mut cmd, format!("ConnectTimeout={}", spec.timeout_secs));
    opt(&mut cmd, "ServerAliveInterval=15".into());
    opt(&mut cmd, "ServerAliveCountMax=4".into());
    opt(&mut cmd, "LogLevel=ERROR".into());
    cmd.arg("-P").arg(port.to_string()).arg("-b").arg(&batch);
    // The user and the host as one argument: the spec holds both to letters,
    // digits and a few marks, neither starting with `-`, so no option hides
    // in them.
    let target = if host.contains(':') { format!("{user}@[{host}]") } else { format!("{user}@{host}") };
    cmd.arg(target);
    cmd.stdin(std::process::Stdio::null()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn().map_err(|e| {
        Failure::Failed(format!("starting {SFTP}: {e} (the image carries OpenSSH's sftp; a local build needs it on PATH)"))
    })?;
    let stderr = child.stderr.take();
    let said = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(mut e) = stderr {
            let _ = e.read_to_string(&mut s);
        }
        s
    });
    let status = loop {
        if let Some(sig) = stop::requested() {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Failure::Stopped(sig));
        }
        let (count, size) = staged_size(&stage);
        let too_many = spec.source.wildcard().is_some() && count > spec.max_files;
        if size > spec.max_bytes || too_many {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Failure::Failed(if too_many {
                format!("{at}: more files match than max_files ({})", spec.max_files)
            } else {
                format!("{at}: past max_bytes ({})", spec.max_bytes)
            }));
        }
        match child.try_wait().map_err(|e| format!("waiting for sftp: {e}"))? {
            Some(status) => break status,
            None => std::thread::sleep(Duration::from_millis(100)),
        }
    };
    let said = said.join().unwrap_or_default();
    if !status.success() {
        let said: Vec<&str> = said.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
        let tail = said.iter().rev().take(4).rev().copied().collect::<Vec<_>>().join(" | ");
        // OpenSSH looks its own user up, and stops where the uid has no entry
        // (an executor that runs the image as another uid).
        let hint = if tail.contains("No user exists for uid") {
            " (OpenSSH needs the uid in /etc/passwd: run the image as its user, uid 65532, or give the uid an entry)"
        } else {
            ""
        };
        return Err(Failure::Failed(format!(
            "{at}: {}{hint}",
            if tail.is_empty() { format!("sftp exited with {status}") } else { tail }
        )));
    }
    staged(&stage, spec, &at)
}

/// Copy a fetched file into `out`, between stops: the bytes copied.
fn copy_file(local: &Path, max_bytes: u64, out: &mut dyn Write) -> Result<u64, Failure> {
    let mut f = std::fs::File::open(local).map_err(|e| format!("the fetched file: {e}"))?;
    let mut buf = vec![0u8; 1 << 20];
    let mut bytes = 0u64;
    loop {
        if let Some(sig) = stop::requested() {
            return Err(Failure::Stopped(sig));
        }
        let n = f.read(&mut buf).map_err(|e| format!("the fetched file: {e}"))?;
        if n == 0 {
            return Ok(bytes);
        }
        bytes += n as u64;
        if bytes > max_bytes {
            return Err(Failure::Failed(format!("the file is past max_bytes ({max_bytes})")));
        }
        out.write_all(&buf[..n]).map_err(|e| format!("output: {e}"))?;
    }
}

/// What to do about a server certificate the TLS check refused.
fn cert_hint(pinned: bool, said: &str) -> &'static str {
    if !said.contains("certificate") {
        return "";
    }
    let dates = ["expired", "Expired", "not valid yet", "NotValidYet"].iter().any(|w| said.contains(w));
    match (dates, pinned) {
        (true, true) => {
            " (the certificate is out of its dates: ask the partner for the server's new one, check its fingerprint, and pin that)"
        }
        (true, false) => " (the server's certificate is out of its dates: the partner renews it)",
        (false, true) => " (the server's certificate is not the one `ca_cert` pins, nor one it signed)",
        (false, false) => {
            " (a self-signed certificate, or a partner's own CA's: pin it with `ca_cert`, its fingerprint checked with the partner)"
        }
    }
}

/// What a probe of an output prefix is called: created and dropped, never committed.
const PROBE: &str = ".dagron-fetch-probe";

/// The files fetched into the step's own directory, by name, in name order.
type Staged = Vec<(String, PathBuf)>;

/// Flush an output, then commit it: the last moment a stop drops it is
/// before the commit. From it on, the file is being published, whole, and the
/// step says it landed.
fn commit(mut sink: Box<dyn Sink>, bytes: u64, url: bool) -> Result<u64, Failure> {
    sink.flush().map_err(|e| Failure::Failed(format!("output: {e}")))?;
    if let Some(sig) = stop::requested() {
        return Err(Failure::Stopped(sig));
    }
    // A file's rename that failed did not take. An object store's completion
    // that failed may have, its answer lost: whether it landed is not known.
    sink.commit().map_err(|e| match url {
        true => Failure::Unknown(format!("output: {e}: {UNKNOWN}")),
        false => Failure::Failed(format!("output: {e}")),
    })?;
    Ok(bytes)
}

/// What a failed object-store commit leaves known: nothing, either way.
const UNKNOWN: &str =
    "whether it landed is not known (a store can complete a commit whose answer is lost): check it";

/// Land the fetched files: into `first` where the output names the one file,
/// else each under the output prefix by its own name, one at a time in name
/// order, each whole ([`commit`]). Every file is fetched before any lands, so
/// a source that fails lands none; an output that fails, or a stop, partway
/// through leaves those landed before it, which the failure names (a retry
/// lands them again). One output open at a time: a thousand files are a
/// thousand outputs in turn, not at once.
fn land(io: &mut Io, spec: &Spec, first: Option<Box<dyn Sink>>, files: &Staged) -> Result<Vec<(String, u64)>, Failure> {
    let output = spec.output.trim();
    let mut first = first;
    let mut budget = spec.max_bytes;
    let mut landed: Vec<(String, u64)> = Vec::with_capacity(files.len());
    for (name, local) in files {
        let mut one = || -> Result<u64, Failure> {
            if let Some(sig) = stop::requested() {
                return Err(Failure::Stopped(sig));
            }
            let mut sink = match first.take() {
                Some(s) => s,
                None => io.create(&dagron_files::io::under(output, name)).map_err(|e| format!("output: {e}"))?,
            };
            let bytes = copy_file(local, budget, &mut *sink)?;
            commit(sink, bytes, dagron_files::io::is_url(output))
        };
        match one() {
            Ok(bytes) => {
                budget -= bytes;
                landed.push((name.clone(), bytes));
            }
            Err(e) if landed.is_empty() => return Err(e),
            Err(e) => {
                let before = landed.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", ");
                let not = format!("{name} and the rest were not committed");
                let (why, code, this) = match e {
                    Failure::Stopped(sig) => (format!("stopped by {}", stop::name(sig)), u8::try_from(128 + sig).unwrap_or(1), not),
                    // Its own outcome not known: said as such, not as one not committed.
                    Failure::Unknown(e) => (e, 1, "the rest were not committed".to_string()),
                    Failure::Failed(e) | Failure::Partly(e, _) => (e, 1, not),
                };
                return Err(Failure::Partly(format!("{why} at {name}: landed before it, and left: {before}; {this}"), code));
            }
        }
    }
    Ok(landed)
}

/// The files in the step's own directory, and what they hold together.
fn staged_size(dir: &Path) -> (u64, u64) {
    std::fs::read_dir(dir).map_or((0, 0), |entries| {
        entries.filter_map(Result::ok).filter_map(|e| e.metadata().ok()).fold((0, 0), |(n, b), m| (n + 1, b + m.len()))
    })
}

/// The files fetched into `dir`, by name, in name order: those the wildcard
/// matches, or the one file, by its name. A wildcard that matched none, or
/// more than `max_files`, fails the run.
fn staged(dir: &Path, spec: &Spec, at: &str) -> Result<Staged, Failure> {
    let mut files = Vec::new();
    for e in std::fs::read_dir(dir).map_err(|e| format!("the fetched files: {e}"))? {
        let e = e.map_err(|e| format!("the fetched files: {e}"))?;
        let name = e.file_name().into_string().map_err(|n| format!("{at}: a file's name is not UTF-8 ({n:?})"))?;
        if e.file_type().is_ok_and(|t| t.is_file()) {
            files.push((name, e.path()));
        }
    }
    // `sftp` expands the wildcard itself; the two must agree on every name,
    // or a file the pattern does not name would land (or count against the
    // caps). They do for `*` and `?`, the only wildcards a source may hold.
    if let Some((_, pattern)) = spec.source.wildcard() {
        if let Some((stray, _)) = files.iter().find(|(n, _)| !matches(pattern, n)) {
            return Err(Failure::Failed(format!(
                "{at}: fetched {stray:?}, which {pattern:?} does not match as the clean step reads it: refused, \
                 rather than land a file the pattern does not name"
            )));
        }
    }
    files.sort();
    let wanted = spec.source.wildcard().map_or(1, |_| spec.max_files);
    if files.is_empty() {
        return Err(Failure::Failed(format!("{at}: matches no file")));
    }
    if files.len() as u64 > wanted {
        return Err(Failure::Failed(format!("{at}: {} files match, past max_files ({wanted})", files.len())));
    }
    Ok(files)
}

/// The TLS a connection is made with (FTPS's, and HTTPS's where `ca_cert`
/// pins one). Ring, as reqwest's rustls is here: named, so no other provider
/// in a build is chosen for it.
///
/// Without `ca_cert`, the server's certificate chains to the system's roots.
/// With it, the server is trusted as an sftp server is by its `host_key`: by
/// presenting the very certificate pinned ([`Pinned`]), or one that chains to
/// it as a CA.
fn tls_config(ca_cert: Option<&str>) -> Result<rustls::ClientConfig, String> {
    use std::sync::Arc;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS: {e}"))?;
    let Some(pem) = ca_cert else {
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = roots.add(cert);
        }
        if roots.is_empty() {
            return Err("no system CA certificates to check the server against (the image carries them; \
                        `ca_cert` pins the server's own)"
                .into());
        }
        return Ok(builder.with_root_certificates(roots).with_no_client_auth());
    };
    Ok(builder.dangerous().with_custom_certificate_verifier(Arc::new(Pinned::new(pem, provider)?)).with_no_client_auth())
}

/// A certificate's dates, `notBefore` and `notAfter`, in Unix seconds.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Dates {
    not_before: u64,
    not_after: u64,
}

/// One DER element at the start of `b`: its tag, its content, and what follows it.
fn der(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, b) = b.split_first()?;
    let (&first, mut b) = b.split_first()?;
    let len = if first < 0x80 {
        usize::from(first)
    } else {
        let n = usize::from(first & 0x7f);
        if n == 0 || n > 4 || b.len() < n {
            return None;
        }
        let len = b[..n].iter().fold(0usize, |l, x| (l << 8) | usize::from(*x));
        b = &b[n..];
        len
    };
    (b.len() >= len).then(|| (tag, &b[..len], &b[len..]))
}

/// A certificate's dates, read from its DER as RFC 5280 lays it out:
/// Certificate → TBSCertificate → (version), serialNumber, signature, issuer,
/// validity.
fn dates(cert: &[u8]) -> Option<Dates> {
    let (0x30, cert, _) = der(cert)? else { return None };
    let (0x30, tbs, _) = der(cert)? else { return None };
    let mut rest = tbs;
    if let Some((0xA0, _, after)) = der(rest) {
        rest = after;
    }
    for _ in 0..3 {
        rest = der(rest)?.2;
    }
    let (0x30, validity, _) = der(rest)? else { return None };
    let (t1, not_before, validity) = der(validity)?;
    let (t2, not_after, _) = der(validity)?;
    Some(Dates { not_before: asn1_time(t1, not_before)?, not_after: asn1_time(t2, not_after)? })
}

/// UTCTime (`YYMMDDHHMMSSZ`) or GeneralizedTime (`YYYYMMDDHHMMSSZ`), as RFC
/// 5280 has a certificate write them, in Unix seconds (0 before 1970).
fn asn1_time(tag: u8, b: &[u8]) -> Option<u64> {
    let s = std::str::from_utf8(b).ok()?.strip_suffix('Z')?;
    if !s.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let (year, rest) = match (tag, s.len()) {
        (0x17, 12) => {
            let yy: i64 = s[..2].parse().ok()?;
            (if yy >= 50 { 1900 + yy } else { 2000 + yy }, &s[2..])
        }
        (0x18, 14) => (s[..4].parse().ok()?, &s[4..]),
        _ => return None,
    };
    let n = |i: usize| rest[i..i + 2].parse::<i64>().ok();
    let (month, day, hour, minute, second) = (n(0)?, n(2)?, n(4)?, n(6)?, n(8)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    u64::try_from(days * 86_400 + hour * 3_600 + minute * 60 + second).ok().or(Some(0))
}

/// A server trusted by `ca_cert`. Presenting the very certificate pinned, in
/// its dates, is enough, whatever else it says of itself (a self-signed
/// certificate made the usual way calls itself a CA, which a chain refuses at
/// its end; its name is not asked for), as a pinned `host_key` is for sftp:
/// whose it is was settled when it was pinned. Its dates still hold: past its
/// `notAfter` it is refused, and the partner's new one is pinned. The server
/// must still prove it holds its key, by the handshake's signature, which is
/// checked as always. Any other certificate must chain to `ca_cert`.
#[derive(Debug)]
struct Pinned {
    pinned: Vec<(rustls::pki_types::CertificateDer<'static>, Dates)>,
    chained: std::sync::Arc<rustls::client::WebPkiServerVerifier>,
    provider: std::sync::Arc<rustls::crypto::CryptoProvider>,
}

impl Pinned {
    fn new(pem: &str, provider: std::sync::Arc<rustls::crypto::CryptoProvider>) -> Result<Pinned, String> {
        use rustls::pki_types::{pem::PemObject, CertificateDer};
        let certs = CertificateDer::pem_slice_iter(pem.as_bytes()).collect::<Result<Vec<_>, _>>().map_err(|e| format!("ca_cert: {e}"))?;
        let mut roots = rustls::RootCertStore::empty();
        let mut pinned = Vec::with_capacity(certs.len());
        for cert in certs {
            let d = dates(cert.as_ref()).ok_or("ca_cert: a certificate whose dates cannot be read")?;
            roots.add(cert.clone()).map_err(|e| format!("ca_cert: {e}"))?;
            pinned.push((cert, d));
        }
        let chained = rustls::client::WebPkiServerVerifier::builder_with_provider(std::sync::Arc::new(roots), provider.clone())
            .build()
            .map_err(|e| format!("ca_cert: {e}"))?;
        Ok(Pinned { pinned, chained, provider })
    }
}

impl rustls::client::danger::ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        if let Some((_, d)) = self.pinned.iter().find(|(c, _)| c.as_ref() == end_entity.as_ref()) {
            let at = |secs: u64| rustls::pki_types::UnixTime::since_unix_epoch(Duration::from_secs(secs));
            if now.as_secs() > d.not_after {
                return Err(rustls::Error::InvalidCertificate(rustls::CertificateError::ExpiredContext {
                    time: now,
                    not_after: at(d.not_after),
                }));
            }
            if now.as_secs() < d.not_before {
                return Err(rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidYetContext {
                    time: now,
                    not_before: at(d.not_before),
                }));
            }
            return Ok(rustls::client::danger::ServerCertVerified::assertion());
        }
        self.chained.verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

/// Run `work` on a thread of its own and return what it returns, or, as soon
/// as a stop is asked for, `Stopped`: the blocking FTPS client (a name looked
/// up, a connection made, TLS, a login, a listing, a read) is not waited for,
/// and the step ends with it unfinished, landing nothing. The thread is left,
/// not joined: a stop is the step's last act, and the process's end ends it
/// (its staging directory is removed under it; what it writes there fails).
fn interruptible<T: Send + 'static>(work: impl FnOnce() -> Result<T, Failure> + Send + 'static) -> Result<T, Failure> {
    use std::sync::mpsc::RecvTimeoutError;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(work());
    });
    loop {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(done) => return done,
            Err(RecvTimeoutError::Timeout) => {
                if let Some(sig) = stop::requested() {
                    return Err(Failure::Stopped(sig));
                }
            }
            Err(RecvTimeoutError::Disconnected) => return Err(Failure::Failed("the FTPS fetch ended without an answer".into())),
        }
    }
}

/// The names of the files in a directory on an FTPS server: by `MLSD`, which
/// says which entries are files (a directory a pattern matches is left out),
/// or, on a server without it (vsftpd), by `NLST`, which does not (a directory
/// a pattern matches then fails the run, `RETR` refusing it, as `sftp`'s `get`
/// refuses one).
fn files_in<S: suppaftp::TlsStream>(ftp: &mut suppaftp::ImplFtpStream<S>, dir: &str) -> Result<Vec<String>, suppaftp::FtpError> {
    use suppaftp::{FtpError, Status};
    match ftp.mlsd(Some(dir)) {
        // A listing that says what each entry is: its files. One whose lines
        // carry no `type` says nothing of the kind, and its names are taken.
        Ok(lines) if lines.iter().any(|l| mlsd_typed(l)) => {
            Ok(lines.iter().filter_map(|l| mlsd_file(l)).map(str::to_string).collect())
        }
        Ok(_) => names_in(ftp, dir),
        // `MLSD` not one the server has: refused before any listing is sent.
        Err(FtpError::UnexpectedResponse(r))
            if matches!(r.status, Status::BadCommand | Status::BadArguments | Status::NotImplemented | Status::NotImplementedParameter) =>
        {
            names_in(ftp, dir)
        }
        // Anything else (a directory not there, a dropped connection) is the
        // listing's failure, said as it is.
        Err(e) => Err(e),
    }
}

/// The names in a directory, by `NLST`: a server may answer with each name's
/// path, of which the last part.
fn names_in<S: suppaftp::TlsStream>(ftp: &mut suppaftp::ImplFtpStream<S>, dir: &str) -> Result<Vec<String>, suppaftp::FtpError> {
    Ok(ftp.nlst(Some(dir))?.into_iter().filter_map(|n| n.trim_end_matches(['\r', '\n']).rsplit('/').next().map(str::to_string)).collect())
}

/// Whether an `MLSD` line carries a `type` fact.
fn mlsd_typed(line: &str) -> bool {
    line.split_once(' ').is_some_and(|(facts, _)| facts.split(';').any(|f| f.split_once('=').is_some_and(|(k, _)| k.eq_ignore_ascii_case("type"))))
}

/// The name in an `MLSD` line (RFC 3659: facts, a space, the name), where its
/// `type` fact says a file.
fn mlsd_file(line: &str) -> Option<&str> {
    let (facts, name) = line.trim_end_matches(['\r', '\n']).split_once(' ')?;
    let file = facts.split(';').any(|f| f.split_once('=').is_some_and(|(k, v)| k.eq_ignore_ascii_case("type") && v.eq_ignore_ascii_case("file")));
    (file && !name.is_empty()).then_some(name)
}

/// Fetch the file, or every file the wildcard matches, over FTPS into `dir`.
fn ftps(spec: &Spec, password: &str, dir: &Path) -> Result<Staged, Failure> {
    use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
    use suppaftp::{FtpError, Mode, RustlsConnector, RustlsFtpStream};
    let Source::Ftps { user, host, port, path } = &spec.source else {
        return Err(Failure::Failed("not an ftps:// source".into()));
    };
    let (user, host, port, path) = (user.as_str(), host.as_str(), *port, path.as_str());
    let at = format!("ftps://{user}@{host}:{port}{path}");
    let timeout = Duration::from_secs(spec.timeout_secs);
    let tls = tls_config(spec.ca_cert.as_deref()).map_err(Failure::Failed)?;
    let addrs: Vec<SocketAddr> = (host, port).to_socket_addrs().map_err(|e| format!("{at}: {e}"))?.collect();
    let mut last = format!("{at}: {host} has no address");
    let mut control = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(s) => {
                control = Some(s);
                break;
            }
            Err(e) => last = format!("{at}: connecting to {addr}: {e}"),
        }
    }
    let control = control.ok_or(Failure::Failed(last))?;
    let peer = control.peer_addr().map_err(|e| format!("{at}: {e}"))?;
    control.set_read_timeout(Some(timeout)).and_then(|()| control.set_write_timeout(Some(timeout))).map_err(|e| format!("{at}: {e}"))?;
    let pinned = spec.ca_cert.is_some();
    let said = |e: FtpError| {
        let e = e.to_string();
        Failure::Failed(format!("{at}: {e}{}", cert_hint(pinned, &e)))
    };
    let mut ftp = RustlsFtpStream::connect_with_stream(control).map_err(said)?;
    // Every data connection to the server this one reached, at the port it
    // names: never to another address a `PASV` reply might name.
    ftp = ftp.passive_stream_builder(move |offered: SocketAddr| {
        let to = SocketAddr::new(peer.ip(), offered.port());
        let s = TcpStream::connect_timeout(&to, timeout).map_err(FtpError::ConnectionError)?;
        s.set_read_timeout(Some(timeout)).and_then(|()| s.set_write_timeout(Some(timeout))).map_err(FtpError::ConnectionError)?;
        Ok(s)
    });
    ftp.set_mode(if peer.is_ipv6() { Mode::ExtendedPassive } else { Mode::Passive });
    let mut ftp = ftp.into_secure(RustlsConnector::from(std::sync::Arc::new(tls)), host).map_err(said)?;
    ftp.login(user, password).map_err(said)?;
    ftp.transfer_type(suppaftp::types::FileType::Binary).map_err(said)?;
    let names: Vec<(String, String)> = match spec.source.wildcard() {
        Some((dir_path, pattern)) => {
            let mut names: Vec<String> =
                files_in(&mut ftp, dir_path).map_err(said)?.into_iter().filter(|n| matches(pattern, n)).collect();
            names.sort();
            names.dedup();
            if names.is_empty() {
                return Err(Failure::Failed(format!("{at}: matches no file")));
            }
            if names.len() as u64 > spec.max_files {
                return Err(Failure::Failed(format!("{at}: {} files match, past max_files ({})", names.len(), spec.max_files)));
            }
            let base = dir_path.trim_end_matches('/');
            names.into_iter().map(|n| (format!("{base}/{n}"), n)).collect()
        }
        None => vec![(path.to_string(), path.rsplit('/').next().unwrap_or(path).to_string())],
    };
    let stage = dir.join("files");
    std::fs::create_dir(&stage).map_err(|e| format!("{}: {e}", stage.display()))?;
    let mut budget = spec.max_bytes;
    let mut files = Vec::with_capacity(names.len());
    for (remote, name) in names {
        // A name from the server is a file's name: nothing that leaves the
        // directory, and no line break or other control character (it goes
        // into a `RETR`, a local name and the JSON the step prints).
        if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) || name.chars().any(char::is_control) {
            return Err(Failure::Failed(format!("{at}: the server named a file {name:?}")));
        }
        let local = stage.join(&name);
        let mut file = std::fs::File::create(&local).map_err(|e| format!("{}: {e}", local.display()))?;
        // The step's own failure is kept beside the transfer's: `retr`'s own
        // finish reports the server's answer to a cut-short transfer, which
        // is not why it was cut.
        let mut own: Option<Failure> = None;
        let got = ftp.retr(&remote, |r| {
            let mut buf = vec![0u8; 1 << 16];
            let mut bytes = 0u64;
            loop {
                if let Some(sig) = stop::requested() {
                    own = Some(Failure::Stopped(sig));
                    return Ok(bytes);
                }
                let n = r.read(&mut buf).map_err(FtpError::ConnectionError)?;
                if n == 0 {
                    return Ok(bytes);
                }
                bytes += n as u64;
                if bytes > budget {
                    own = Some(Failure::Failed(format!("{at}: past max_bytes ({})", spec.max_bytes)));
                    return Ok(bytes);
                }
                if let Err(e) = file.write_all(&buf[..n]) {
                    own = Some(Failure::Failed(format!("{}: {e}", local.display())));
                    return Ok(bytes);
                }
            }
        });
        if let Some(f) = own {
            return Err(f);
        }
        let bytes = got.map_err(|e| Failure::Failed(format!("ftps://{user}@{host}:{port}{remote}: {e}")))?;
        budget -= bytes;
        files.push((name, local));
    }
    let _ = ftp.quit();
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example's pinned certificate (`partner_batch.yaml`): valid from
    /// 2026-11-19T18:16:40Z to 2036-11-16T18:16:40Z.
    const PARTNER_CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBsTCCAVegAwIBAgIUM5gOWenoKZJXyh7nL66sjmeI7dwwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTZnRwLnBhcnRuZXIuZXhhbXBsZTAeFw0yNjExMTkxODE2NDBa
Fw0zNjExMTYxODE2NDBaMB4xHDAaBgNVBAMME2Z0cC5wYXJ0bmVyLmV4YW1wbGUw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARrBaZSs/KQ3HMNG6ps12269eJ3dBRX
TCJWUv/85/xgJOCeUZM2kvQF7h233neCRoWImNBuaD7WiN13m8Ow2n6io3MwcTAd
BgNVHQ4EFgQUH3UxRA6mx6Wxyfou0dDoYUvnehgwHwYDVR0jBBgwFoAUH3UxRA6m
x6Wxyfou0dDoYUvnehgwDwYDVR0TAQH/BAUwAwEB/zAeBgNVHREEFzAVghNmdHAu
cGFydG5lci5leGFtcGxlMAoGCCqGSM49BAMCA0gAMEUCIFLOMsZNTp0sj7/nV3l6
TqHLmmI/d8/htr+4VuIKrsSBAiEA1A26ZTP1q/yMIYJIb4Ep6UU1VEWwO9hAvm3r
6IGq0PQ=
-----END CERTIFICATE-----
";
    const NOT_BEFORE: u64 = 1_795_112_200; // 2026-11-19T18:16:40Z
    const NOT_AFTER: u64 = 2_110_472_200; // 2036-11-16T18:16:40Z

    #[test]
    fn a_certificate_s_dates_are_read_from_its_der() {
        use rustls::pki_types::{pem::PemObject, CertificateDer};
        let der = CertificateDer::from_pem_slice(PARTNER_CERT.as_bytes()).unwrap();
        assert_eq!(dates(der.as_ref()), Some(Dates { not_before: NOT_BEFORE, not_after: NOT_AFTER }));
        // Both of RFC 5280's forms, and the year UTCTime's two digits mean.
        assert_eq!(asn1_time(0x17, b"700101000000Z"), Some(0));
        assert_eq!(asn1_time(0x17, b"491231235959Z"), Some(2_524_607_999));
        assert_eq!(asn1_time(0x18, b"20500101000000Z"), Some(2_524_608_000));
        assert_eq!(asn1_time(0x18, b"19500101000000Z"), Some(0), "before 1970: 0, long past");
        for bad in [&b"2601011200Z"[..], b"261301000000Z", b"26010100000Z0", b"\xff\xff0101000000Z", b""] {
            assert_eq!(asn1_time(0x17, bad), None, "{bad:?}");
        }
        assert_eq!(dates(b"\x30\x03\x02\x01"), None, "cut short");
        assert_eq!(dates(&der.as_ref()[..40]), None);
    }

    #[test]
    fn a_pinned_certificate_is_trusted_in_its_dates_only() {
        use rustls::client::danger::ServerCertVerifier;
        use rustls::pki_types::{pem::PemObject, CertificateDer, ServerName, UnixTime};
        let pinned = Pinned::new(PARTNER_CERT, std::sync::Arc::new(rustls::crypto::ring::default_provider())).unwrap();
        let cert = CertificateDer::from_pem_slice(PARTNER_CERT.as_bytes()).unwrap();
        // Its name is not asked for: it is the certificate pinned.
        let name = ServerName::try_from("127.0.0.1").unwrap();
        let at = |secs: u64| pinned.verify_server_cert(&cert, &[], &name, &[], UnixTime::since_unix_epoch(Duration::from_secs(secs)));
        assert!(at(NOT_BEFORE).is_ok() && at(NOT_AFTER).is_ok() && at(NOT_BEFORE + 86_400 * 365).is_ok());
        let e = at(NOT_AFTER + 1).unwrap_err().to_string();
        assert!(e.contains("expired"), "{e}");
        assert!(cert_hint(true, &e).contains("out of its dates"), "{e}");
        let e = at(NOT_BEFORE - 1).unwrap_err().to_string();
        assert!(e.contains("not valid yet"), "{e}");
        // A certificate whose dates cannot be read is refused when the step starts.
        let garbled = PARTNER_CERT.replace("MIIBsTCCAVeg", "MIIBsTCCAVef");
        assert!(Pinned::new(&garbled, std::sync::Arc::new(rustls::crypto::ring::default_provider())).is_err());
    }

    #[test]
    fn der_reading_never_panics_whatever_it_is_given() {
        use rustls::pki_types::{pem::PemObject, CertificateDer};
        let cert = CertificateDer::from_pem_slice(PARTNER_CERT.as_bytes()).unwrap().as_ref().to_vec();
        // Every cut of the certificate, and every byte of it flipped.
        for n in 0..cert.len() {
            let _ = dates(&cert[..n]);
            let mut flipped = cert.clone();
            flipped[n] ^= 0xFF;
            let _ = dates(&flipped);
        }
        // And bytes of no shape at all, lengths and tags included.
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        for len in 0..20_000usize {
            let bytes: Vec<u8> = (0..len % 97)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            let _ = dates(&bytes);
            let _ = der(&bytes);
            let _ = asn1_time(0x17, &bytes);
            let _ = asn1_time(0x18, &bytes);
        }
    }

    #[test]
    fn a_name_lands_under_a_url_as_it_was_sent() {
        use dagron_files::io::under;
        assert_eq!(under("s3://lake/raw/", "orders_1.csv"), "s3://lake/raw/orders_1.csv");
        assert_eq!(under("s3://lake/raw/", "it's #1?50%.csv"), "s3://lake/raw/it%27s%20%231%3F50%25.csv");
        assert_eq!(under("s3://lake/raw/", "ünï.csv"), "s3://lake/raw/%C3%BCn%C3%AF.csv");
        assert_eq!(under("/data/raw/", "it's #1?50%.csv"), "/data/raw/it's #1?50%.csv", "a path: as it is");
    }

    #[test]
    fn an_mlsd_line_says_whether_it_is_a_file() {
        assert_eq!(mlsd_file("type=file;size=12;modify=20261119120000; orders_1.csv"), Some("orders_1.csv"));
        assert_eq!(mlsd_file("Type=File;Size=1; with space.csv\r\n"), Some("with space.csv"));
        assert_eq!(mlsd_file("type=dir;modify=20261119120000; orders_9.csv"), None);
        assert_eq!(mlsd_file("type=cdir; ."), None);
        assert_eq!(mlsd_file("garbage"), None);
        assert!(mlsd_typed("type=file;size=1; a.csv") && mlsd_typed("Size=1;TYPE=dir; d"));
        assert!(!mlsd_typed("size=1;modify=20261119120000; a.csv") && !mlsd_typed("garbage"));
    }

    #[test]
    fn a_remote_path_reaches_sftp_as_written_with_its_wildcard_alone_expanded() {
        assert_eq!(sftp_arg("/outbox/orders_*.csv"), "/outbox/orders_*.csv");
        assert_eq!(sftp_arg("/out box/it's #1.csv"), "/out\\ box/it\\'s\\ \\#1.csv");
        assert_eq!(sftp_arg("/drop/ünï ?.csv"), "/drop/ünï\\ ?.csv");
    }

    #[test]
    fn a_url_in_an_error_is_said_without_its_query() {
        let signed = "https://lake.example/drop.csv?X-Amz-Signature=s3cr3t&X-Amz-Credential=AKID";
        assert_eq!(
            scrubbed(&format!("error sending request for url ({signed}): operation timed out")),
            "error sending request for url (https://lake.example/drop.csv): operation timed out"
        );
        assert_eq!(scrubbed(&format!("\"{signed}\" and <http://h/x#t0ken> refused")), "\"https://lake.example/drop.csv\" and <http://h/x> refused");
        assert_eq!(scrubbed(&format!("{signed} then http://h/y?a=1")), "https://lake.example/drop.csv then http://h/y");
        // No URL, or one with no query: as it was.
        for t in ["operation timed out", "redirected to http://127.0.0.2:9, off the source's own origin", "is it? no"] {
            assert_eq!(scrubbed(t), t);
        }
    }

    #[test]
    fn a_pinned_key_is_written_as_openssh_reads_it() {
        let key = HostKey { kind: "ssh-ed25519".into(), base64: "AAAAC3Nz".into() };
        assert_eq!(known_hosts_line("sftp.partner.example", 22, &key), "sftp.partner.example ssh-ed25519 AAAAC3Nz\n");
        assert_eq!(known_hosts_line("127.0.0.1", 2222, &key), "[127.0.0.1]:2222 ssh-ed25519 AAAAC3Nz\n");
        assert_eq!(known_hosts_line("::1", 2222, &key), "[::1]:2222 ssh-ed25519 AAAAC3Nz\n");
    }

    #[test]
    fn a_url_is_shown_without_its_query() {
        assert_eq!(shown("https://h/f.csv?token=abc#x"), "https://h/f.csv");
        assert_eq!(shown("https://h/f.csv"), "https://h/f.csv");
    }
}
