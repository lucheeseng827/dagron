//! dagron-step-http — extract records from an HTTP API into a file, as a task.
//!
//! Reads its spec from a `step: http-extract` task's `with:` (`DAGRON_STEP_WITH`,
//! JSON, which dagron fills), or else from `HTTP_EXTRACT` (or the file
//! `HTTP_EXTRACT_FILE`), YAML as [`dagron_step_http`] describes, where
//! `HTTP_OUTPUT`, when set, is where the records land in place of the spec's
//! `output`. A step task is configured by its `with:` alone: those three are
//! refused beside it, and its `output` is required. Pages through the API,
//! retrying a 429 or a 5xx with backoff (and a `Retry-After`), and lands each
//! record as a JSON line at the output, which appears only once the last page
//! is in. Prints one line of JSON to stdout at the end, for a `when:` to gate
//! on: `{"pages":3,"records":250,"output":"…"}`.
//!
//! Exit codes: 2 for a spec or a configuration that cannot run, 1 for the API
//! or the output failing, `128 + signal` when stopped. A failed or stopped run
//! leaves nothing at the output.

mod stop;

use std::io::Write as _;
use std::process::ExitCode;
use std::time::Duration;

use dagron_files::formats::{self, OutputSpec};
use dagron_step_http::{
    fails_alike, is_loopback, link_next, minify, plain_http, records, scalar, short, Auth, Paginate, Spec, ENV,
};
use serde_json::value::RawValue;

const NAME: &str = "dagron-step-http";

fn fail(code: u8, msg: impl std::fmt::Display) -> ExitCode {
    eprintln!("{NAME}: {msg}");
    ExitCode::from(code)
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.trim().is_empty())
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
    let Some(loc) = env("HTTP_OUTPUT").or_else(|| spec.output.clone()) else {
        return fail(2, "no output: set `output:` in the spec, or HTTP_OUTPUT (a path or a URL, .ndjson or .jsonl)");
    };
    let out = match OutputSpec::new(loc.trim(), None, None, "output") {
        Ok(o) if o.format == formats::Format::Ndjson => o,
        Ok(o) => {
            return fail(2, format!("{}: records land as JSON lines (.ndjson, .jsonl), not {}", o.loc, o.format.name()));
        }
        Err(e) => return fail(2, e),
    };
    let first = match reqwest::Url::parse(&spec.url) {
        Ok(u) => u,
        Err(e) => return fail(2, format!("url: {e}")),
    };
    // A credential over plain http is readable on the way: refused, but to
    // this machine (loopback), or where the spec says it knows.
    match plain_http(&spec, &first) {
        Ok(Some(warning)) => eprintln!("{NAME}: warning: {warning}"),
        Ok(None) => {}
        Err(e) => return fail(2, e),
    }
    // The credential, before anything is asked of the API: set, and one a
    // header can carry (never printed).
    let credential = match &spec.auth {
        Auth::None => None,
        Auth::Bearer { var } | Auth::Header { var, .. } => match env(var) {
            Some(v) if reqwest::header::HeaderValue::from_str(&format!("Bearer {v}")).is_ok() => Some(v),
            Some(_) => return fail(2, format!("auth: {var} holds a value no header can carry (a line break?)")),
            None => {
                return fail(2, format!("auth: {var} is not set; give it to the task with `value_from: {{ secret: … }}`"))
            }
        },
    };
    match run(&spec, &first, credential.as_deref(), &out) {
        Ok((pages, n)) => {
            println!(
                "{{\"pages\":{pages},\"records\":{n},\"output\":{}}}",
                serde_json::to_string(&out.loc).expect("a string")
            );
            ExitCode::SUCCESS
        }
        Err(Failure::Stopped(sig)) => {
            eprintln!("{NAME}: stopped by {}: nothing was committed", stop::name(sig));
            ExitCode::from(u8::try_from(128 + sig).unwrap_or(1))
        }
        Err(Failure::Failed(e)) => fail(1, format!("{}; nothing was committed", redacted(&e, credential.as_deref()))),
    }
}

/// The spec: a step task's `with:`, or the `HTTP_EXTRACT` variables.
fn load() -> Result<Spec, String> {
    if let Some(raw) = env("DAGRON_STEP_WITH") {
        // Refused by dagron too, when the workflow is saved.
        if let Some(k) = ENV.iter().find(|k| std::env::var_os(k).is_some()) {
            return Err(format!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone"));
        }
        let with: serde_json::Value =
            serde_json::from_str(&raw).map_err(|e| format!("DAGRON_STEP_WITH is not JSON: {e}"))?;
        let yaml = serde_yaml::to_value(&with).map_err(|e| format!("DAGRON_STEP_WITH: {e}"))?;
        let spec = Spec::from_yaml(&yaml).map_err(|e| format!("with: {e}"))?;
        if spec.output.as_deref().is_none_or(|o| o.trim().is_empty()) {
            return Err("with.output is required: where the records land, a path or a URL (.ndjson or .jsonl)".into());
        }
        return Ok(spec);
    }
    let text = match (env("HTTP_EXTRACT"), env("HTTP_EXTRACT_FILE")) {
        (Some(t), None) => t,
        (None, Some(p)) => std::fs::read_to_string(&p).map_err(|e| format!("{p}: {e}"))?,
        (Some(_), Some(_)) => return Err("set HTTP_EXTRACT or HTTP_EXTRACT_FILE, not both".into()),
        (None, None) => {
            return Err("no spec: set HTTP_EXTRACT (YAML) or HTTP_EXTRACT_FILE, or run it as `step: http-extract`".into())
        }
    };
    Spec::parse(&text).map_err(|e| format!("HTTP_EXTRACT: {e}"))
}

enum Failure {
    Stopped(i32),
    Failed(String),
}

/// The start of an API's body, for a message: masked whole before it is cut,
/// so a credential the cut would split is still masked. One too short to mask
/// (under 4 characters) is not quoted at all.
fn excerpt(body: &[u8], credential: Option<&str>) -> String {
    match credential {
        Some(c) if !c.is_empty() && c.len() < 4 => "(the body is not shown: the credential is too short to mask in it)".to_string(),
        Some(c) if !c.is_empty() => short(&String::from_utf8_lossy(&masked(body, c.as_bytes()))),
        _ => short(&String::from_utf8_lossy(body)),
    }
}

/// `body` with every byte of the credential in it masked: each whole
/// occurrence, overlapping or not, and the start of one left at its end (an
/// error's body is read only up to a cap, which can fall inside it). The bytes
/// to hide are found in the body as it is, before any is replaced, so one
/// occurrence cannot hide another's start; and before any decoding, so a cap
/// that splits a character of the credential cannot either. Only the first
/// 64 KiB are looked at, more than an excerpt shows, and that cut is treated
/// as the cap is.
fn masked(body: &[u8], credential: &[u8]) -> Vec<u8> {
    let body = &body[..body.len().min(64 << 10)];
    let n = credential.len();
    let mut hide = vec![false; body.len()];
    for i in 0..body.len() {
        if body[i..].starts_with(credential) {
            hide[i..i + n].fill(true);
        }
    }
    if let Some(k) = (1..n).rev().find(|&k| body.ends_with(&credential[..k])) {
        let len = body.len();
        hide[len - k..].fill(true);
    }
    let mut out = Vec::with_capacity(body.len());
    let mut i = 0;
    while i < body.len() {
        if hide[i] {
            while i < body.len() && hide[i] {
                i += 1;
            }
            out.extend_from_slice(b"***");
        } else {
            out.push(body[i]);
            i += 1;
        }
    }
    out
}

/// A message with the credential masked: an API's body is quoted in errors, and
/// one that reflects the request's headers back would quote the credential. As
/// dagron's own redactor, not under 4 characters, which would mask words.
fn redacted(msg: &str, credential: Option<&str>) -> String {
    match credential {
        Some(c) if c.len() >= 4 => msg.replace(c, "***"),
        _ => msg.to_string(),
    }
}

impl From<String> for Failure {
    fn from(e: String) -> Self {
        Failure::Failed(e)
    }
}

/// One response: its body and the headers pagination reads.
struct Page {
    body: String,
    link: Option<String>,
    /// Where the page came from, after any redirect: what a relative next page
    /// is resolved against.
    url: reqwest::Url,
}

/// A URL as a message shows it: without its query, which can carry a key, or
/// a user and a password.
fn shown(url: &reqwest::Url) -> String {
    let mut u = url.clone();
    let had_query = u.query().is_some();
    u.set_query(None);
    let _ = u.set_username("");
    let _ = u.set_password(None);
    if had_query {
        format!("{u}?…")
    } else {
        u.to_string()
    }
}

/// A next page's URL, held to the first page's origin: a body or a `Link`
/// header that points elsewhere would be sent the credential, and could point
/// the step at an address inside the cluster.
fn same_origin(first: &reqwest::Url, next: reqwest::Url, page: u64) -> Result<reqwest::Url, Failure> {
    if next.origin() == first.origin() {
        Ok(next)
    } else {
        Err(Failure::Failed(format!(
            "page {page}: the next page is at {}, which is not {}: a next page is only followed on the API's own origin",
            next.origin().ascii_serialization(),
            first.origin().ascii_serialization()
        )))
    }
}

/// Fetch every page and land its records: `(pages, records)`.
fn run(spec: &Spec, first: &reqwest::Url, credential: Option<&str>, out: &OutputSpec) -> Result<(u64, u64), Failure> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("starting the HTTP runtime: {e}"))?;
    // Redirects are followed on the first URL's origin only: elsewhere they
    // would carry the credential (reqwest drops `Authorization` across hosts,
    // but not an API key in a header of its own).
    let origin = first.origin();
    let redirects = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 10 {
            attempt.error("more than 10 redirects")
        } else if attempt.url().origin() == origin {
            attempt.follow()
        } else {
            let to = attempt.url().origin().ascii_serialization();
            attempt.error(format!("redirected to {to}, off the API's own origin"))
        }
    });
    let mut client = reqwest::Client::builder();
    // Plain http to this machine is reached directly, never through a proxy
    // from the environment (HTTP_PROXY): the credential would go to the proxy
    // in the clear. Over https it goes through the proxy as to any host, as
    // dagron's other clients do: TLS runs to the API through it, and NO_PROXY
    // still says where a proxy is not wanted.
    if first.scheme() == "http" && is_loopback(first) {
        client = client.no_proxy();
    }
    let client = client
        .redirect(redirects)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(spec.timeout_secs))
        .user_agent(dagron_logging::version_line(NAME))
        .build()
        .map_err(|e| format!("building the HTTP client: {e}"))?;

    let mut io = dagron_files::io::Io::default();
    // Created before the first request, so an output the step cannot write is
    // refused before the API is asked. Every way out of here but the commit
    // drops it uncommitted, which aborts it: a local file's temporary is
    // removed, an object's multipart upload aborted (dagron-files' sinks
    // abort on drop, and its tests hold them to it). `run` is not async, so
    // that abort runs where it may block.
    let mut sink = formats::create_json_lines(&mut io, out)?;

    let mut url = first.clone();
    {
        let mut q = url.query_pairs_mut();
        for (k, v) in &spec.params {
            q.append_pair(k, v);
        }
    }
    if url.query() == Some("") {
        url.set_query(None);
    }
    let (mut page_no, mut offset) = match &spec.paginate {
        Paginate::Page { start, .. } => (*start, 0),
        _ => (0, 0),
    };
    let (mut pages, mut total) = (0u64, 0u64);
    let mut seen = std::collections::HashSet::new();
    loop {
        if let Some(sig) = stop::requested() {
            return Err(Failure::Stopped(sig));
        }
        let mut this = url.clone();
        match &spec.paginate {
            Paginate::Page { param, .. } => set_param(&mut this, param, &page_no.to_string()),
            Paginate::Offset { param, page_size } => {
                set_param(&mut this, param, &offset.to_string());
                if let Some((sp, size)) = page_size {
                    set_param(&mut this, sp, &size.to_string());
                }
            }
            _ => {}
        }
        if !seen.insert(this.to_string()) {
            return Err(Failure::Failed(format!("page {} asks for {} again: the API's pagination loops", pages + 1, shown(&this))));
        }
        pages += 1;
        // Number and offset paging end on an empty page, one past the last
        // with records: that one is let through, so `max_pages` pages of
        // records can be read. A page of records past them still fails.
        let ending = u64::from(matches!(spec.paginate, Paginate::Page { .. } | Paginate::Offset { .. }));
        if pages > spec.max_pages + ending {
            return Err(Failure::Failed(format!(
                "more than max_pages ({}) pages: raise max_pages if the API really has that many, or narrow the request",
                spec.max_pages
            )));
        }
        let page = fetch(&rt, &client, spec, credential, &this, pages)?;
        // A success with no body (a 204, as some APIs end with) has no
        // records and says of no next page: the end, not a body that is not
        // JSON.
        if page.body.trim().is_empty() {
            break;
        }
        let body: Box<RawValue> = serde_json::from_str(&page.body)
            .map_err(|e| format!("page {pages} ({}) is not JSON: {e}: {}", shown(&this), excerpt(page.body.as_bytes(), credential)))?;
        // A `records:` the first page does not have is a mistake in the spec,
        // not an empty API: refused, rather than committing nothing as all of
        // it. A later page without it (some APIs drop the key when they run
        // out) is the end.
        let recs = match records(&body, &spec.records).map_err(|e| format!("page {pages}: {e}"))? {
            Some(r) => r,
            None if pages == 1 => {
                return Err(Failure::Failed(format!(
                    "page 1 has nothing at {} (check `records:`): {}",
                    spec.records,
                    excerpt(page.body.as_bytes(), credential)
                )))
            }
            None => Vec::new(),
        };
        for r in &recs {
            let line = minify(r.get());
            sink.write_all(line.as_bytes()).and_then(|_| sink.write_all(b"\n")).map_err(|e| format!("{}: {e}", out.loc))?;
        }
        total += recs.len() as u64;
        let n = recs.len() as u64;
        let next = match &spec.paginate {
            Paginate::None => None,
            Paginate::Page { .. } => (n > 0).then(|| {
                page_no += 1;
                url.clone()
            }),
            // Past what came, until a page brings nothing: a short page is
            // not the end, since an API that caps its pages below the size
            // asked for would otherwise end the extract after its first.
            Paginate::Offset { .. } => (n > 0).then(|| {
                offset += n;
                url.clone()
            }),
            Paginate::Cursor { from, param } => match scalar(&body, from).map_err(|e| format!("page {pages}: {e}"))? {
                Some(cursor) => {
                    let mut u = url.clone();
                    set_param(&mut u, param, &cursor);
                    Some(u)
                }
                None => None,
            },
            Paginate::NextUrl(path) => match scalar(&body, path).map_err(|e| format!("page {pages}: {e}"))? {
                Some(next) => {
                    let next = page.url.join(&next).map_err(|e| format!("page {pages}: the next url is not one: {e}"))?;
                    Some(same_origin(first, next, pages)?)
                }
                None => None,
            },
            Paginate::Link => match page.link.as_deref().and_then(link_next) {
                Some(next) => {
                    let next = page.url.join(&next).map_err(|e| format!("page {pages}: the Link header's next is not a URL: {e}"))?;
                    Some(same_origin(first, next, pages)?)
                }
                None => None,
            },
        };
        match next {
            Some(u) => {
                if matches!(spec.paginate, Paginate::Cursor { .. } | Paginate::NextUrl(_) | Paginate::Link) {
                    url = u;
                }
            }
            None => break,
        }
    }
    sink.flush().map_err(|e| format!("{}: {e}", out.loc))?;
    // A stop that came while the last page was read: the output is dropped,
    // not published.
    if let Some(sig) = stop::requested() {
        return Err(Failure::Stopped(sig));
    }
    sink.commit()?;
    Ok((pages, total))
}

/// Set a query parameter, replacing any of that name.
fn set_param(url: &mut reqwest::Url, name: &str, value: &str) {
    // Only this one pair: the rest of the query stays as it was written, its
    // encoding and its order, for an API that reads it exactly (a signed URL).
    let mut pairs: Vec<String> = url
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|kv| !kv.is_empty() && form_urlencoded::parse(kv.as_bytes()).next().is_none_or(|(k, _)| k != name))
        .map(String::from)
        .collect();
    pairs.push(form_urlencoded::Serializer::new(String::new()).append_pair(name, value).finish());
    url.set_query(Some(&pairs.join("&")));
}

/// One page, retried on a 429, a 5xx or a failed connection, with backoff
/// (doubling from `backoff_ms`, at most 60 s, or as `Retry-After` says).
fn fetch(
    rt: &tokio::runtime::Runtime,
    client: &reqwest::Client,
    spec: &Spec,
    credential: Option<&str>,
    url: &reqwest::Url,
    page: u64,
) -> Result<Page, Failure> {
    let mut attempt = 0u32;
    loop {
        if let Some(sig) = stop::requested() {
            return Err(Failure::Stopped(sig));
        }
        let mut req = client.get(url.clone());
        for (k, v) in &spec.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        req = match (&spec.auth, credential) {
            (Auth::Bearer { .. }, Some(token)) => req.bearer_auth(token),
            // Sensitive, as `bearer_auth` makes its own: kept out of any
            // debug print of the request.
            (Auth::Header { name, .. }, Some(value)) => {
                let mut v = reqwest::header::HeaderValue::from_str(value).expect("checked before the first request");
                v.set_sensitive(true);
                req.header(name.as_str(), v)
            }
            _ => req,
        };
        // The request races the stop: a SIGTERM while a page is on its way
        // ends the wait at once, rather than when the page (or its timeout)
        // comes.
        let got = rt.block_on(async {
            tokio::select! {
                got = request(req, spec.max_page_bytes) => Some(got),
                () = stopped() => None,
            }
        });
        let Some(got) = got else {
            return Err(Failure::Stopped(stop::requested().unwrap_or(15)));
        };
        let wait = match got {
            Ok(Err(cap)) => {
                return Err(Failure::Failed(format!(
                    "page {page} ({}) is larger than max_page_bytes ({cap}): ask for smaller pages, or raise it",
                    shown(url)
                )))
            }
            // Each record lands as it was sent: a body that is not UTF-8 (as
            // JSON is, RFC 8259) fails the page rather than land altered.
            Ok(Ok((status, _, link, body, at))) if status.is_success() => {
                return match String::from_utf8(body) {
                    Ok(body) => Ok(Page { body, link, url: at }),
                    Err(e) => Err(Failure::Failed(format!(
                        "page {page} ({}) is not UTF-8, as JSON is (byte {} is not): {}",
                        shown(url),
                        e.utf8_error().valid_up_to(),
                        excerpt(e.as_bytes(), credential)
                    ))),
                };
            }
            Ok(Ok((status, retry_after, _, body, _))) if status.as_u16() == 429 || status.is_server_error() => {
                let why = format!("page {page}: {status} from {}: {}", shown(url), excerpt(&body, credential));
                if attempt >= spec.retries {
                    return Err(Failure::Failed(format!("{why} (after {attempt} retries)")));
                }
                // Waited as asked, up to a limit: past it the run fails now,
                // rather than retry early, be refused again and spend its
                // retries.
                if let Some(s) = retry_after.filter(|&s| s > MAX_RETRY_AFTER_SECS) {
                    return Err(Failure::Failed(format!(
                        "{why}: the API asks to wait {s} s, longer than the step waits ({MAX_RETRY_AFTER_SECS} s): run it later"
                    )));
                }
                eprintln!("{NAME}: {}; retrying", redacted(&why, credential));
                retry_after.map(Duration::from_secs)
            }
            Ok(Ok((status, _, _, body, _))) => {
                return Err(Failure::Failed(format!(
                    "page {page}: {status} from {}: {}",
                    shown(url),
                    excerpt(&body, credential)
                )));
            }
            // A redirect off the API's origin, or too many: not the network's
            // fault, so not retried.
            Err(e) if e.is_redirect() => {
                let why = causes(&e);
                return Err(Failure::Failed(format!("page {page}: {}: {}{why}", shown(url), e.without_url())));
            }
            // A certificate the step does not trust, or a request it could not
            // build: the same on every try, so failed now, not after the backoff.
            Err(e) if e.is_builder() || fails_alike(&causes(&e)) => {
                let why = causes(&e);
                return Err(Failure::Failed(format!("page {page}: {}: {}{why} (not retried: it would fail alike)", shown(url), e.without_url())));
            }
            Err(e) => {
                // Without the error's own copy of the URL, whose query can carry a key.
                // With its cause (refused, DNS, TLS), which reqwest's own
                // message leaves out.
                let cause = causes(&e);
                let why = format!("page {page}: {}: {}{cause}", shown(url), e.without_url());
                if attempt >= spec.retries {
                    return Err(Failure::Failed(format!("{why} (after {attempt} retries)")));
                }
                eprintln!("{NAME}: {}; retrying", redacted(&why, credential));
                None
            }
        };
        let backoff = Duration::from_millis(spec.backoff_ms.saturating_mul(1 << attempt.min(16))).min(Duration::from_secs(60));
        // The API's `Retry-After`, never shorter than the backoff: a `0`
        // would otherwise retry at once, every time.
        let until = std::time::Instant::now() + wait.map_or(backoff, |w| w.max(backoff));
        while std::time::Instant::now() < until {
            if let Some(sig) = stop::requested() {
                return Err(Failure::Stopped(sig));
            }
            std::thread::sleep(Duration::from_millis(50).min(until - std::time::Instant::now()));
        }
        attempt += 1;
    }
}

/// The outcome of one request: the page (status, `Retry-After`, `Link`,
/// body, the URL it came from after any redirect), or `Err(cap)` when the
/// body passed `max_page_bytes`.
type Got = Result<(reqwest::StatusCode, Option<u64>, Option<String>, Vec<u8>, reqwest::Url), usize>;

/// Send one request and read its body, up to `cap` bytes.
async fn request(req: reqwest::RequestBuilder, cap: usize) -> Result<Got, reqwest::Error> {
    let resp = req.send().await?;
    let status = resp.status();
    let at = resp.url().clone();
    // `Retry-After` in seconds or as an HTTP-date (RFC 9110), as seconds from now.
    let retry_after = resp.headers().get("retry-after").and_then(|v| v.to_str().ok()).and_then(|s| {
        let s = s.trim();
        s.parse::<u64>().ok().or_else(|| {
            let at = httpdate::parse_http_date(s).ok()?;
            Some(at.duration_since(std::time::SystemTime::now()).map_or(0, |d| d.as_secs() + u64::from(d.subsec_nanos() > 0)))
        })
    });
    // Every `Link` field, as one: RFC 8288 lets an API send `rel="next"` in a
    // field of its own, after `rel="first"` in another, and reading only the
    // first would end the paging early and land part of the data as all of it.
    let links: Vec<&str> = resp.headers().get_all("link").iter().filter_map(|v| v.to_str().ok()).collect();
    let link = (!links.is_empty()).then(|| links.join(", "));
    // A page is read up to the cap, and no further: a page past it fails the
    // run rather than the step's memory. A body that is not a page (a 429, a
    // 5xx, a 4xx) is only a message: read up to a little of it, never failed
    // for its size, so a 503 with a large error page is still retried.
    let page = status.is_success();
    let keep = if page { cap } else { cap.min(ERROR_BODY_BYTES) };
    let mut resp = resp;
    let mut body = Vec::new();
    loop {
        let chunk = match resp.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            // An error's body is only its message: cut short, the response
            // is still the 429 or the 404 its status says, with its
            // Retry-After. A page cut short is a failed request.
            Err(_) if !page => break,
            Err(e) => return Err(e),
        };
        if body.len() + chunk.len() > keep {
            if page {
                return Ok(Err(cap));
            }
            body.extend_from_slice(&chunk[..keep - body.len()]);
            break;
        }
        body.extend_from_slice(&chunk);
    }
    Ok::<_, reqwest::Error>(Ok((status, retry_after, link, body, at)))
}

/// The longest `Retry-After` the step waits; one longer fails the run.
const MAX_RETRY_AFTER_SECS: u64 = 300;

/// How much of an error response's body is read, for its message.
const ERROR_BODY_BYTES: usize = 64 << 10;

/// An error's causes, each after a colon (`: client error (Connect): tcp
/// connect error: Connection refused`): what reqwest's own message leaves out.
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

#[cfg(test)]
mod tests {
    use super::masked;

    #[test]
    fn every_byte_of_a_credential_is_masked_however_it_lies() {
        let m = |body: &str, c: &str| String::from_utf8(masked(body.as_bytes(), c.as_bytes())).unwrap();
        assert_eq!(m("you sent k3y-v4lue, k3y-v4lue", "k3y-v4lue"), "you sent ***, ***");
        // A start of it at the end, where a cap fell.
        assert_eq!(m("busy: k3y-v4", "k3y-v4lue"), "busy: ***");
        // A credential whose start repeats at its end: the whole one and the
        // start that overlaps it are both hidden.
        assert_eq!(m("xxabcdsecretabcdsecret", "abcdsecretabcd"), "xx***");
        // Overlapping whole occurrences.
        assert_eq!(m("aaaaa", "aaa"), "***");
        assert_eq!(m("nothing here", "k3y-v4lue"), "nothing here");
        // A character of it split by the cap (`é` is two bytes).
        let split = [b"cut: secret".as_slice(), &[0xc3]].concat();
        assert_eq!(masked(&split, "secret\u{e9}XYZ".as_bytes()), b"cut: ***");
    }
}
