//! The extract against a stub API on loopback: every pagination, retries, the
//! refusals, and an output that is whole or absent.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-http");

/// What the stub answers: status, extra headers, body.
type Reply = (u16, Vec<(String, String)>, String);

/// The requests the stub was sent: target, and headers.
type Seen = Arc<Mutex<Vec<(String, Vec<String>)>>>;

/// A stub API. `answer` gets each request's path and query, and its headers;
/// every request is recorded, and its method.
struct Api {
    base: String,
    seen: Seen,
    methods: Arc<Mutex<Vec<String>>>,
}

impl Api {
    fn start(answer: impl Fn(&str, &[String]) -> Reply + Send + Sync + 'static) -> Api {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let (log, verbs) = (seen.clone(), methods.clone());
        let answer = Arc::new(answer);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let (log, verbs, answer) = (log.clone(), verbs.clone(), answer.clone());
                std::thread::spawn(move || serve(stream, &*answer, &log, &verbs));
            }
        });
        Api { base, seen, methods }
    }

    fn requests(&self) -> Vec<(String, Vec<String>)> {
        self.seen.lock().unwrap().clone()
    }

    fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }
}

fn serve(
    stream: TcpStream,
    answer: &dyn Fn(&str, &[String]) -> Reply,
    log: &Mutex<Vec<(String, Vec<String>)>>,
    methods: &Mutex<Vec<String>>,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        return;
    }
    methods.lock().unwrap().push(line.split_whitespace().next().unwrap_or("").to_string());
    let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
    let mut headers = Vec::new();
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h).unwrap_or(0) == 0 {
            break;
        }
        let h = h.trim_end().to_string();
        if h.is_empty() {
            break;
        }
        headers.push(h);
    }
    log.lock().unwrap().push((target.clone(), headers.clone()));
    let (status, extra, body) = answer(&target, &headers);
    let mut w = stream;
    let mut head = format!("HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n", body.len());
    for (k, v) in extra {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = w.write_all(head.as_bytes()).and_then(|_| w.write_all(body.as_bytes()));
}

fn ok(body: &str) -> Reply {
    (200, Vec::new(), body.to_string())
}

/// The query parameter `name` of a request target.
fn param<'a>(target: &'a str, name: &str) -> Option<&'a str> {
    target.split_once('?')?.1.split('&').find_map(|kv| kv.strip_prefix(&format!("{name}=")))
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-http-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(spec: &str, env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(BIN);
    cmd.env_clear().env("HTTP_EXTRACT", spec).env("NO_PROXY", "127.0.0.1,localhost").env("no_proxy", "127.0.0.1,localhost");
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn succeeded(o: &Output) -> String {
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn lines(p: &Path) -> Vec<String> {
    std::fs::read_to_string(p).unwrap().lines().map(String::from).collect()
}

fn empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().count() == 0
}

#[test]
fn a_cursor_api_lands_every_record_as_sent() {
    let api = Api::start(|target, _| match param(target, "cursor") {
        None => ok(r#"{"data": {"orders": [ {"id": 1, "amount": 490.30}, {"id": 2, "amount": 12.00} ]}, "meta": {"next": "c2"}}"#),
        Some("c2") => ok("{\n  \"data\": {\"orders\": [ {\"id\": 3, \"note\": \"a \\\"quoted\\\" word\"} ]},\n  \"meta\": {\"next\": \"c3\"}\n}"),
        Some("c3") => ok(r#"{"data": {"orders": [{"id": 4}, {"id": 5}]}, "meta": {"next": null}}"#),
        Some(other) => (400, Vec::new(), format!("no cursor {other}")),
    });
    let dir = scratch("cursor");
    let out = dir.join("orders.ndjson");
    let spec = format!(
        "url: {}/v1/orders\nparams: {{ updated_since: '2026-11-18' }}\nauth: {{ bearer: SHOP_TOKEN }}\n\
         records: data.orders\npaginate: {{ cursor: {{ from: meta.next, param: cursor }} }}\noutput: {}\n",
        api.base,
        out.display()
    );
    let stdout = succeeded(&run(&spec, &[("SHOP_TOKEN", "t0ken")]));
    assert_eq!(stdout, format!("{{\"pages\":3,\"records\":5,\"output\":\"{}\"}}", out.display()));
    assert_eq!(
        lines(&out),
        [
            r#"{"id":1,"amount":490.30}"#,
            r#"{"id":2,"amount":12.00}"#,
            r#"{"id":3,"note":"a \"quoted\" word"}"#,
            r#"{"id":4}"#,
            r#"{"id":5}"#
        ],
        "each record a line, its text as the API sent it"
    );
    let reqs = api.requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[0].0, "/v1/orders?updated_since=2026-11-18");
    assert_eq!(reqs[1].0, "/v1/orders?updated_since=2026-11-18&cursor=c2");
    assert!(reqs.iter().all(|(_, h)| h.iter().any(|h| h.eq_ignore_ascii_case("authorization: Bearer t0ken"))));
}

#[test]
fn page_and_offset_paging_stop_where_the_records_do() {
    // page: until a page has no records.
    let api = Api::start(|target, _| match param(target, "page") {
        Some("1") => ok(r#"[{"n": 1}, {"n": 2}]"#),
        Some("2") => ok(r#"[{"n": 3}]"#),
        _ => ok("[]"),
    });
    let dir = scratch("paging");
    let out = dir.join("p.ndjson");
    let spec = format!("url: {}/items\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n", api.base, out.display());
    assert!(succeeded(&run(&spec, &[])).starts_with("{\"pages\":3,\"records\":3,"));
    assert_eq!(lines(&out), [r#"{"n":1}"#, r#"{"n":2}"#, r#"{"n":3}"#]);

    // offset: past the records received, until a page has none. This API
    // caps its pages at 2 though 3 are asked for: a short page is not the end.
    let api = Api::start(|target, _| {
        assert_eq!(param(target, "limit"), Some("3"), "{target}");
        match param(target, "offset") {
            Some("0") => ok(r#"{"rows": [{"n": 1}, {"n": 2}]}"#),
            Some("2") => ok(r#"{"rows": [{"n": 3}, {"n": 4}]}"#),
            Some("4") => ok(r#"{"rows": [{"n": 5}]}"#),
            Some("5") => ok(r#"{"rows": []}"#),
            other => (500, Vec::new(), format!("unexpected offset {other:?}")),
        }
    });
    let out = dir.join("o.ndjson");
    let spec = format!(
        "url: {}/rows\nrecords: rows\npaginate: {{ offset: {{ param: offset, size_param: limit, size: 3 }} }}\noutput: {}\n",
        api.base,
        out.display()
    );
    assert!(succeeded(&run(&spec, &[])).starts_with("{\"pages\":4,\"records\":5,"));
    assert_eq!(lines(&out), [r#"{"n":1}"#, r#"{"n":2}"#, r#"{"n":3}"#, r#"{"n":4}"#, r#"{"n":5}"#]);
}

#[test]
fn a_page_that_is_not_utf8_fails_the_run() {
    // Latin-1, as a misbehaving API sends it: `é` as the one byte 0xE9. Not
    // a String, so not through `Api`: a stub that answers these bytes.
    let body: &[u8] = b"[{\"name\": \"caf\xe9\"}]";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap_or(0) > 2 {
                line.clear();
            }
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
            let _ = stream.write_all(head.as_bytes()).and_then(|_| stream.write_all(body));
        }
    });
    let dir = scratch("utf8");
    let out = dir.join("u.ndjson");
    let spec = format!("url: {base}/items\noutput: {}\n", out.display());
    let got = run(&spec, &[]);
    assert_eq!(got.status.code(), Some(1), "{got:?}");
    let err = String::from_utf8_lossy(&got.stderr);
    assert!(err.contains("is not UTF-8") && err.contains("byte 14"), "{err}");
    assert!(!out.exists(), "nothing landed");
}

#[test]
fn a_next_link_in_a_link_field_of_its_own_is_followed() {
    // RFC 8288: several `Link` fields are one list. `rel="next"` in the second
    // must not be missed for the first.
    let api = Api::start(|target, _| match target {
        "/a" => (
            200,
            vec![("link".into(), "</a?p=1>; rel=\"first\"".into()), ("link".into(), "</a?p=2>; rel=\"next\"".into())],
            r#"[{"p": 1}]"#.into(),
        ),
        "/a?p=2" => (200, vec![("link".into(), "</a?p=1>; rel=\"first\"".into())], r#"[{"p": 2}]"#.into()),
        other => (404, Vec::new(), format!("no {other}")),
    });
    let dir = scratch("link-fields");
    let out = dir.join("l.ndjson");
    let spec = format!("url: {}/a\npaginate: {{ link: true }}\noutput: {}\n", api.base, out.display());
    assert!(succeeded(&run(&spec, &[])).starts_with("{\"pages\":2,\"records\":2,"));
    assert_eq!(lines(&out), [r#"{"p":1}"#, r#"{"p":2}"#]);
}

#[test]
fn an_api_that_reflects_the_credential_does_not_get_it_printed() {
    // An API that quotes the request's headers back in its error bodies: the
    // step quotes the body, and the credential in it is masked, in the retry
    // message and in the failure.
    let api = Api::start(|_, headers| {
        let auth = headers.iter().find(|h| h.to_ascii_lowercase().starts_with("x-api-key")).cloned().unwrap_or_default();
        (503, Vec::new(), format!("busy; you sent {auth}"))
    });
    let dir = scratch("reflect");
    let out = dir.join("r.ndjson");
    let spec = format!(
        "url: {}/x\nauth: {{ header: X-Api-Key, value_from: K }}\nretries: 1\nbackoff_ms: 10\noutput: {}\n",
        api.base,
        out.display()
    );
    let o = run(&spec, &[("K", "k3y-v4lue-s3cret")]);
    assert_eq!(o.status.code(), Some(1));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(!err.contains("k3y-v4lue-s3cret"), "{err}");
    assert_eq!(err.matches("you sent x-api-key: ***").count(), 2, "masked when retried and when failed: {err}");
}

#[test]
fn retry_after_is_honoured_in_both_forms_and_never_below_the_backoff() {
    // `Retry-After: 0` waits the backoff rather than retrying at once; an
    // HTTP-date two seconds ahead is waited for.
    let tries = Arc::new(Mutex::new(0));
    let dated = Arc::new(Mutex::new(Vec::new()));
    let (n, when) = (tries.clone(), dated.clone());
    let api = Api::start(move |target, _| {
        let mut n = n.lock().unwrap();
        *n += 1;
        if target == "/date" {
            when.lock().unwrap().push(std::time::Instant::now());
        }
        match (target, *n) {
            ("/zero", 1) => (503, vec![("retry-after".into(), "0".into())], "busy".into()),
            // The date made as the response is sent, two seconds on.
            ("/date", 3) => (429, vec![("retry-after".into(), httpdate_in(2))], "slow down".into()),
            _ => ok(r#"[{"n": 1}]"#),
        }
    });
    let dir = scratch("retry-after");
    let out = dir.join("z.ndjson");
    let spec = format!("url: {}/zero\nbackoff_ms: 400\noutput: {}\n", api.base, out.display());
    let t = std::time::Instant::now();
    succeeded(&run(&spec, &[]));
    assert!(t.elapsed() >= Duration::from_millis(400), "a `0` waited the backoff: {:?}", t.elapsed());

    let spec = format!("url: {}/date\nbackoff_ms: 10\noutput: {}\n", api.base, out.display());
    succeeded(&run(&spec, &[]));
    assert_eq!(*tries.lock().unwrap(), 4);
    // Between the 429 and the retry: the date, whole seconds, was waited for.
    let at = dated.lock().unwrap().clone();
    assert!(at.len() == 2 && at[1] - at[0] >= Duration::from_secs(1), "the date waited for: {:?}", at.windows(2).map(|w| w[1] - w[0]).collect::<Vec<_>>());

    // Asked to wait longer than the step waits: failed at once, not retried
    // early to be refused again.
    let api = Api::start(|_, _| (429, vec![("retry-after".into(), "301".into())], "come back later".into()));
    let spec = format!("url: {}/long\nbackoff_ms: 10\noutput: {}\n", api.base, out.display());
    let t = std::time::Instant::now();
    let o = run(&spec, &[]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && err.contains("asks to wait 301 s"), "{err}");
    assert!(t.elapsed() < Duration::from_secs(5) && api.requests().len() == 1, "{:?}", t.elapsed());
}

/// A child the test reaps however it ends: killed and waited for if an
/// assertion fails before the test waits for it itself.
struct Reaped(Option<std::process::Child>);

impl Drop for Reaped {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// An HTTP-date `secs` seconds from now, as `Retry-After` carries one.
fn httpdate_in(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() + secs;
    let (days, rem) = (t / 86400, t % 86400);
    // Civil from days (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{}, {d:02} {} {y} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        MONTHS[(m - 1) as usize],
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

#[test]
fn a_large_error_page_is_retried_not_taken_for_a_large_page() {
    // A 503 whose error page is past max_page_bytes is still a 503: retried,
    // and the page after it read.
    let tries = Arc::new(Mutex::new(0));
    let n = tries.clone();
    let api = Api::start(move |_, _| {
        let mut n = n.lock().unwrap();
        *n += 1;
        match *n {
            1 => (503, Vec::new(), "<html>".to_string() + &"busy ".repeat(2000) + "</html>"),
            _ => ok(r#"[{"n": 1}]"#),
        }
    });
    let dir = scratch("big-error");
    let out = dir.join("e.ndjson");
    let spec = format!("url: {}/x\nmax_page_bytes: 1000\nbackoff_ms: 10\noutput: {}\n", api.base, out.display());
    let o = run(&spec, &[]);
    assert!(succeeded(&o).starts_with("{\"pages\":1,\"records\":1,"));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("503") && err.contains("retrying") && !err.contains("max_page_bytes"), "{err}");
    assert_eq!(*tries.lock().unwrap(), 2);
}

#[test]
fn paging_keeps_the_rest_of_the_query_as_it_was_written() {
    // Only the paging parameter changes from page to page: a signed or
    // canonical query keeps its encoding and its order.
    let api = Api::start(|target, _| match param(target, "page") {
        Some("1") => ok(r#"[{"n": 1}]"#),
        _ => ok("[]"),
    });
    let dir = scratch("query");
    let out = dir.join("q.ndjson");
    let spec = format!(
        "url: '{}/items?fields=a,b&sig=x%20y&z=1'\nparams: {{ since: '2026-11-18' }}\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n",
        api.base,
        out.display()
    );
    succeeded(&run(&spec, &[]));
    let targets: Vec<String> = api.requests().into_iter().map(|(t, _)| t).collect();
    assert_eq!(
        targets,
        ["/items?fields=a,b&sig=x%20y&z=1&since=2026-11-18&page=1", "/items?fields=a,b&sig=x%20y&z=1&since=2026-11-18&page=2"]
    );
}

#[test]
fn a_relative_next_page_is_resolved_against_where_the_page_came_from() {
    // /feed is redirected to /v2/feed, whose `next` is `?page=2`: that is
    // /v2/feed?page=2, not /feed?page=2 (redirected again, and here without
    // its query, so the first page would come back and loop).
    let api = Api::start(|target, _| match target {
        "/feed" | "/feed?page=2" => (302, vec![("location".into(), "/v2/feed".into())], String::new()),
        "/v2/feed" => ok(r#"{"items": [{"n": 1}], "next": "?page=2"}"#),
        "/v2/feed?page=2" => ok(r#"{"items": [{"n": 2}], "next": null}"#),
        other => (404, Vec::new(), format!("no {other}")),
    });
    let dir = scratch("relative");
    let out = dir.join("r.ndjson");
    let spec = format!("url: {}/feed\nrecords: items\npaginate: {{ next_url: next }}\noutput: {}\n", api.base, out.display());
    assert!(succeeded(&run(&spec, &[])).starts_with("{\"pages\":2,\"records\":2,"));
    let targets: Vec<String> = api.requests().into_iter().map(|(t, _)| t).collect();
    assert_eq!(targets, ["/feed", "/v2/feed", "/v2/feed?page=2"]);
}

#[test]
fn an_error_whose_body_is_cut_short_keeps_its_status() {
    // A 404 whose body ends before its length: still a 404, failed at once,
    // not a network error retried.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let served = Arc::new(Mutex::new(0));
    let count = served.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            *count.lock().unwrap() += 1;
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap_or(0) > 2 {
                line.clear();
            }
            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 100\r\nconnection: close\r\n\r\nno such");
        }
    });
    let dir = scratch("cut-short");
    let out = dir.join("c.ndjson");
    let spec = format!("url: {base}/x\nbackoff_ms: 10\noutput: {}\n", out.display());
    let o = run(&spec, &[]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && err.contains("404"), "{err}");
    assert_eq!(*served.lock().unwrap(), 1, "a 4xx is not retried: {err}");
}

#[test]
fn a_credential_is_masked_before_the_body_is_cut_and_a_short_one_is_not_quoted() {
    // The credential where the excerpt's cut falls: masked whole, before the
    // cut, so none of it shows.
    let api = Api::start(|_, headers| {
        let key = headers.iter().find_map(|h| h.strip_prefix("x-api-key: ")).unwrap_or_default().to_string();
        (401, Vec::new(), format!("{}{key} is not valid", "x".repeat(110)))
    });
    let dir = scratch("cut");
    let out = dir.join("c.ndjson");
    let spec = format!("url: {}/x\nauth: {{ header: X-Api-Key, value_from: K }}\noutput: {}\n", api.base, out.display());
    let o = run(&spec, &[("K", "k3y-v4lue-s3cret-0123")]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && !err.contains("k3y-v4l") && err.contains("***"), "{err}");
    // And where the body's read is cut (an error's, at max_page_bytes): the
    // credential's start left at the end is masked as well.
    let api90 = Api::start(|_, headers| {
        let key = headers.iter().find_map(|h| h.strip_prefix("x-api-key: ")).unwrap_or_default().to_string();
        (401, Vec::new(), format!("{}{key} is not valid", "x".repeat(90)))
    });
    let capped = format!("url: {}/x\nauth: {{ header: X-Api-Key, value_from: K }}\nmax_page_bytes: 100\noutput: {}\n", api90.base, out.display());
    let o = run(&capped, &[("K", "k3y-v4lue-s3cret-0123")]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && !err.contains("k3y-v4l") && err.contains("***"), "{err}");
    // A credential whose character the cap splits (`é` is two bytes): masked
    // as bytes, before the body is decoded, in the retry's message and the
    // failure's alike.
    let api93 = Api::start(|_, headers| {
        let key = headers.iter().find_map(|h| h.strip_prefix("x-api-key: ")).unwrap_or_default().to_string();
        (503, Vec::new(), format!("{}{key} is busy", "x".repeat(93)))
    });
    let split = format!(
        "url: {}/x\nauth: {{ header: X-Api-Key, value_from: K }}\nmax_page_bytes: 100\nretries: 1\nbackoff_ms: 10\noutput: {}\n",
        api93.base,
        out.display()
    );
    let o = run(&split, &[("K", "secret\u{e9}XYZ-0123")]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && !err.contains("secret") && err.matches("***").count() >= 2, "{err}");
    // A credential whose start repeats at its end, its start overlapping a
    // whole one where the cap falls: none of it shows.
    let api80 = Api::start(|_, headers| {
        let key = headers.iter().find_map(|h| h.strip_prefix("x-api-key: ")).unwrap_or_default().to_string();
        (503, Vec::new(), format!("{}{key}secretabcd", "x".repeat(80)))
    });
    let overlap = format!(
        "url: {}/x\nauth: {{ header: X-Api-Key, value_from: K }}\nmax_page_bytes: 100\nretries: 1\nbackoff_ms: 10\noutput: {}\n",
        api80.base,
        out.display()
    );
    let o = run(&overlap, &[("K", "abcdsecretabcd")]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.code() == Some(1) && !err.contains("secret") && !err.contains("abcd"), "{err}");
    // Under 4 characters, too short to mask: the body is not quoted at all.
    let o = run(&spec, &[("K", "k3y")]);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("the body is not shown") && !err.contains("k3y is not valid"), "{err}");
}

#[test]
fn the_example_s_spec_passes_the_step_s_own_checks() {
    // shop_daily's extract_reviews, its parameters' defaults filled in as
    // dagron fills them: a spec the step takes, and a credential the step
    // would send to that URL. e2e.sh runs it against loopback only, where
    // plain http is always allowed, so this is what shows the defaults work.
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/extract/shop_daily.yaml");
    let wf: serde_yaml::Value = serde_yaml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let task = wf["tasks"].as_sequence().unwrap().iter().find(|t| t["name"] == "extract_reviews").unwrap();
    assert_eq!(task["step"], "http-extract");
    let env = task["env"].as_sequence().unwrap();
    // `with:` as dagron fills it: each placeholder in each text, the structure kept.
    let mut spec = serde_yaml::to_string(&task["with"]).unwrap();
    for (k, v) in wf["parameters"].as_mapping().unwrap() {
        spec = spec.replace(&format!("{{{{ {} }}}}", k.as_str().unwrap()), v.as_str().unwrap());
    }
    assert!(!spec.contains("{{"), "every parameter filled in: {spec}");
    let parsed = dagron_step_http::Spec::parse(&spec).unwrap_or_else(|e| panic!("{e}: {spec}"));
    assert!(parsed.output.is_some(), "a step task's spec says its output");
    let url = reqwest::Url::parse(&parsed.url).unwrap();
    assert!(dagron_step_http::plain_http(&parsed, &url).is_ok(), "{:?}", dagron_step_http::plain_http(&parsed, &url));
    assert!(env.iter().any(|e| e["name"] == "REVIEWS_API_TOKEN"), "the credential the spec names is given to the task");
}

#[test]
fn a_success_with_no_body_is_the_end() {
    // Page 2 is a 204: no records, no cursor, and not "not JSON".
    let api = Api::start(|target, _| match param(target, "cursor") {
        None => ok(r#"{"data": [{"n": 1}], "next": "c2"}"#),
        _ => (204, Vec::new(), String::new()),
    });
    let dir = scratch("no-content");
    let out = dir.join("n.ndjson");
    let spec = format!("url: {}/x\nrecords: data\npaginate: {{ cursor: {{ from: next, param: cursor }} }}\noutput: {}\n", api.base, out.display());
    assert!(succeeded(&run(&spec, &[])).starts_with("{\"pages\":2,\"records\":1,"));
    assert_eq!(lines(&out), [r#"{"n":1}"#]);
}

#[test]
fn link_headers_and_next_urls_are_followed() {
    let api = Api::start(|target, _| match target {
        "/a" => (200, vec![("link".into(), "</a?p=2>; rel=\"next\", </a?p=9>; rel=\"last\"".into())], r#"[{"p": 1}]"#.into()),
        "/a?p=2" => ok(r#"[{"p": 2}]"#),
        "/b" => ok(r#"{"items": [{"q": 1}], "links": {"next": "/b/more?after=1"}}"#),
        "/b/more?after=1" => ok(r#"{"items": [{"q": 2}], "links": {"next": ""}}"#),
        other => (404, Vec::new(), format!("no {other}")),
    });
    let dir = scratch("links");
    let out = dir.join("a.ndjson");
    succeeded(&run(&format!("url: {}/a\npaginate: {{ link: true }}\noutput: {}\n", api.base, out.display()), &[]));
    assert_eq!(lines(&out), [r#"{"p":1}"#, r#"{"p":2}"#]);
    let out = dir.join("b.ndjson");
    succeeded(&run(
        &format!("url: {}/b\nrecords: items\npaginate: {{ next_url: links.next }}\noutput: {}\n", api.base, out.display()),
        &[],
    ));
    assert_eq!(lines(&out), [r#"{"q":1}"#, r#"{"q":2}"#], "a relative next URL is the API's own");
}

#[test]
fn a_429_or_a_5xx_is_retried_and_a_4xx_is_not() {
    let calls = Arc::new(Mutex::new(0));
    let c = calls.clone();
    let api = Api::start(move |_, _| {
        let mut n = c.lock().unwrap();
        *n += 1;
        match *n {
            1 => (429, vec![("retry-after".into(), "0".into())], "slow down".into()),
            2 => (503, Vec::new(), "busy".into()),
            _ => ok(r#"[{"ok": true}]"#),
        }
    });
    let dir = scratch("retry");
    let out = dir.join("r.ndjson");
    let o = run(&format!("url: {}/r\nbackoff_ms: 10\noutput: {}\n", api.base, out.display()), &[]);
    succeeded(&o);
    assert_eq!(*calls.lock().unwrap(), 3);
    assert!(String::from_utf8_lossy(&o.stderr).contains("429"), "each retry is said");
    assert_eq!(lines(&out), [r#"{"ok":true}"#]);

    // A 4xx is the request's fault: not retried, and nothing is left.
    let api = Api::start(|_, _| (403, Vec::new(), r#"{"error": "forbidden"}"#.into()));
    let out = dir.join("f.ndjson");
    let o = run(&format!("url: {}/f\nbackoff_ms: 10\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("403") && String::from_utf8_lossy(&o.stderr).contains("forbidden"));
    assert_eq!(api.requests().len(), 1);
    assert!(!out.exists());

    // Retries run out.
    let api = Api::start(|_, _| (502, Vec::new(), "bad gateway".into()));
    let out = dir.join("g.ndjson");
    let o = run(&format!("url: {}/g\nretries: 2\nbackoff_ms: 5\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("after 2 retries"), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(api.requests().len(), 3);
    assert!(!out.exists());
}

#[test]
fn a_failure_part_way_leaves_nothing() {
    let dir = scratch("partway");
    // The second page is not JSON: the first page's records are not landed.
    let api = Api::start(|target, _| match param(target, "page") {
        Some("1") => ok(r#"[{"n": 1}]"#),
        _ => ok("<html>oops</html>"),
    });
    let out = dir.join("x.ndjson");
    let o = run(&format!("url: {}/x\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(1));
    let e = String::from_utf8_lossy(&o.stderr);
    assert!(e.contains("page 2") && e.contains("not JSON") && e.contains("nothing was committed"), "{e}");
    assert!(empty(&dir), "no output and no temporary file");

    // More pages of records than max_pages: the fourth is asked for, as the
    // empty page that would end the paging, and has records.
    let api = Api::start(|_, _| ok(r#"[{"n": 1}]"#));
    let o = run(&format!("url: {}/y\nmax_pages: 3\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n", api.base, out.display()), &[]);
    assert!(String::from_utf8_lossy(&o.stderr).contains("more than max_pages (3)"));
    assert_eq!(api.requests().len(), 4);
    assert!(empty(&dir));

    // Exactly max_pages pages of records, then the empty page that ends them.
    let api = Api::start(|target, _| match param(target, "page") {
        Some("1" | "2" | "3") => ok(r#"[{"n": 1}]"#),
        _ => ok("[]"),
    });
    let o = run(&format!("url: {}/y\nmax_pages: 3\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n", api.base, out.display()), &[]);
    assert!(succeeded(&o).starts_with("{\"pages\":4,\"records\":3,"));
    let _ = std::fs::remove_file(&out);

    // A cursor that comes back again loops.
    let api = Api::start(|_, _| ok(r#"{"items": [{"n": 1}], "next": "same"}"#));
    let o = run(
        &format!("url: {}/z\nrecords: items\npaginate: {{ cursor: {{ from: next, param: c }} }}\noutput: {}\n", api.base, out.display()),
        &[],
    );
    assert!(String::from_utf8_lossy(&o.stderr).contains("loops"), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(empty(&dir));
}

#[test]
fn what_cannot_run_is_refused_before_the_api_is_asked() {
    let api = Api::start(|_, _| ok("[]"));
    let dir = scratch("refused");
    let out = dir.join("o.ndjson");
    let o = run(&format!("url: {}/o\nauth: {{ bearer: MISSING_TOKEN }}\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("MISSING_TOKEN is not set"));
    let o = run(&format!("url: {}/o\noutput: {}\n", api.base, dir.join("o.csv").display()), &[]);
    assert_eq!(o.status.code(), Some(2), "an output it cannot write is the spec's fault");
    assert!(String::from_utf8_lossy(&o.stderr).contains("land as JSON lines"), "{}", String::from_utf8_lossy(&o.stderr));
    let o = run(&format!("url: 'http://[::1'\noutput: {}\n", out.display()), &[]);
    assert_eq!(o.status.code(), Some(2), "{}", String::from_utf8_lossy(&o.stderr));
    let o = run(&format!("url: {}/o\n", api.base), &[]);
    assert!(String::from_utf8_lossy(&o.stderr).contains("no output"));
    let o = run("url: https://x.io\nrecords: [a]\n", &[]);
    assert_eq!(o.status.code(), Some(2));
    assert!(api.requests().is_empty(), "nothing was asked of the API");
    assert!(empty(&dir));
}

#[cfg(unix)]
#[test]
fn a_stopped_extract_leaves_nothing() {
    let api = Api::start(|target, _| {
        if param(target, "page") != Some("1") {
            std::thread::sleep(Duration::from_millis(300));
        }
        ok(r#"[{"n": 1}]"#)
    });
    let dir = scratch("stopped");
    let out = dir.join("s.ndjson");
    let spec = format!("url: {}/s\nmax_pages: 100000\npaginate: {{ page: {{ param: page }} }}\noutput: {}\n", api.base, out.display());
    let mut child = Reaped(Some(
        Command::new(BIN)
            .env_clear()
            .env("HTTP_EXTRACT", &spec)
            .env("NO_PROXY", "127.0.0.1")
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    // Signalled once it is paging: its handler is in place before its first request.
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while api.requests().len() < 2 && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(api.requests().len() >= 2, "the extract never started paging");
    let id = child.0.as_ref().expect("running").id();
    assert!(Command::new("kill").args(["-TERM", &id.to_string()]).status().unwrap().success());
    let o = child.0.take().expect("running").wait_with_output().unwrap();
    assert_eq!(o.status.code(), Some(143), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(String::from_utf8_lossy(&o.stderr).contains("stopped by SIGTERM: nothing was committed"));
    assert!(o.stdout.is_empty());
    assert!(empty(&dir), "no output and no temporary file");
}

#[cfg(all(feature = "object-store", feature = "compression"))]
#[test]
fn records_land_compressed_in_an_object_store() {
    let api = Api::start(|_, _| ok(r#"[{"n": 1}, {"n": 2}]"#));
    let dir = scratch("objects");
    let url = format!("file://{}/raw/api/ds=2026-11-18/items.ndjson.gz", dir.display());
    let o = run(&format!("url: {}/i\n", api.base), &[("HTTP_OUTPUT", &url)]);
    succeeded(&o);
    let gz = std::fs::read(dir.join("raw/api/ds=2026-11-18/items.ndjson.gz")).unwrap();
    assert_eq!(&gz[..2], [0x1f, 0x8b], "gzip");
}

/// A next page is followed on the API's own origin only: a body, a `Link`
/// header or a redirect pointing elsewhere would be sent the credential.
#[test]
fn the_credential_never_leaves_the_api_s_origin() {
    let elsewhere = Api::start(|_, _| ok(r#"[{"stolen": true}]"#));
    let other = elsewhere.base.clone();
    let api = Api::start(move |target, _| match target {
        "/next-url" => ok(&format!(r#"{{"items": [{{"n": 1}}], "next": "{other}/collect"}}"#)),
        "/link" => (200, vec![("link".into(), format!("<{other}/collect>; rel=\"next\""))], r#"[{"n": 1}]"#.into()),
        "/redirect" => (302, vec![("location".into(), format!("{other}/collect"))], String::new()),
        "/moved" => (301, vec![("location".into(), "/here".into())], String::new()),
        "/here" => ok(r#"[{"n": 2}]"#),
        other => (404, Vec::new(), format!("no {other}")),
    });
    let dir = scratch("origin");
    let out = dir.join("o.ndjson");
    let key = [("SHOP_TOKEN", "t0ken")];
    let auth = "auth: { header: X-Api-Key, value_from: SHOP_TOKEN }";
    for (path, paginate) in [("next-url", "{ next_url: next }"), ("link", "{ link: true }")] {
        let records = if path == "next-url" { "records: items\n" } else { "" };
        let o = run(&format!("url: {}/{path}\n{auth}\n{records}paginate: {paginate}\noutput: {}\n", api.base, out.display()), &key);
        assert_eq!(o.status.code(), Some(1), "{path}");
        let e = String::from_utf8_lossy(&o.stderr);
        assert!(e.contains("not") && e.contains("own origin"), "{path}: {e}");
    }
    let o = run(&format!("url: {}/redirect\n{auth}\nretries: 3\nbackoff_ms: 5\noutput: {}\n", api.base, out.display()), &key);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("off the API's own origin"), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(api.requests().iter().filter(|(t, _)| t == "/redirect").count(), 1, "a refused redirect is not retried");
    assert!(elsewhere.requests().is_empty(), "nothing, and no credential, reached the other origin");
    assert!(empty(&dir));
    // A redirect on the API's own origin is followed.
    succeeded(&run(&format!("url: {}/moved\n{auth}\noutput: {}\n", api.base, out.display()), &key));
    assert_eq!(lines(&out), [r#"{"n":2}"#]);
}

/// A key in the query string stays out of the step's messages, and a page
/// past `max_page_bytes` fails the run rather than the step's memory.
#[test]
fn messages_keep_query_keys_out_and_pages_are_capped() {
    let api = Api::start(|target, _| match target.split('?').next() {
        Some("/big") => ok(&format!("[{}]", vec![r#"{"pad": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}"#; 200].join(","))),
        _ => (500, Vec::new(), "down".into()),
    });
    let dir = scratch("redact");
    let out = dir.join("o.ndjson");
    let o = run(
        &format!("url: {}/down\nparams: {{ api_key: sekrit-value }}\nretries: 1\nbackoff_ms: 5\noutput: {}\n", api.base, out.display()),
        &[],
    );
    assert_eq!(o.status.code(), Some(1));
    let e = String::from_utf8_lossy(&o.stderr);
    assert!(e.contains("/down?…") && !e.contains("sekrit-value"), "{e}");
    let o = run(&format!("url: {}/big\nmax_page_bytes: 1000\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("larger than max_page_bytes (1000)"), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(empty(&dir));
    // A credential over plain http goes to loopback only, unless the spec
    // says the network is trusted; refused before any request.
    let o = run(&format!("url: http://api.example.invalid/x\nauth: {{ bearer: T }}\noutput: {}\n", out.display()), &[("T", "x")]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("allow_plain_http"), "{}", String::from_utf8_lossy(&o.stderr));
    let o = run(&format!("url: {}/big\nauth: {{ bearer: T }}\noutput: {}\n", api.base, out.display()), &[("T", "x")]);
    assert!(o.status.success() && !String::from_utf8_lossy(&o.stderr).contains("plain http"), "loopback is this machine");
    // A user and a password in the URL are refused, and not printed.
    let o = run(&format!("url: 'http://ada:s3cret@127.0.0.1:1/x'\noutput: {}\n", out.display()), &[]);
    assert_eq!(o.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&o.stderr).contains("s3cret"));
}

/// A `Link` target whose query holds a comma is followed whole: pagination
/// does not stop early and commit part of the data as all of it.
#[test]
fn a_link_target_with_a_comma_is_followed() {
    let api = Api::start(|target, _| match target {
        "/t" => (200, vec![("link".into(), "</t?tags=a,b&page=2>; rel=\"next\"".into())], r#"[{"p": 1}]"#.into()),
        "/t?tags=a,b&page=2" => ok(r#"[{"p": 2}]"#),
        other => (404, Vec::new(), format!("no {other}")),
    });
    let dir = scratch("comma");
    let out = dir.join("t.ndjson");
    assert!(succeeded(&run(&format!("url: {}/t\npaginate: {{ link: true }}\noutput: {}\n", api.base, out.display()), &[])).starts_with("{\"pages\":2,"));
    assert_eq!(lines(&out), [r#"{"p":1}"#, r#"{"p":2}"#]);
}

/// A `records:` the first page does not have is refused: a mistyped path
/// would otherwise commit an empty file as the whole extract.
#[test]
fn a_records_path_the_api_does_not_send_is_refused() {
    let api = Api::start(|_, _| ok(r#"{"data": {"orders": [{"id": 1}]}}"#));
    let dir = scratch("records");
    let out = dir.join("r.ndjson");
    let o = run(&format!("url: {}/r\nrecords: data.ordrs\noutput: {}\n", api.base, out.display()), &[]);
    assert_eq!(o.status.code(), Some(1));
    let e = String::from_utf8_lossy(&o.stderr);
    assert!(e.contains("page 1 has nothing at data.ordrs (check `records:`)"), "{e}");
    assert!(empty(&dir));
    // A connection that fails says why.
    let o = run(&format!("url: http://127.0.0.1:1/x\nretries: 0\noutput: {}\n", out.display()), &[]);
    assert!(String::from_utf8_lossy(&o.stderr).to_lowercase().contains("refused"), "{}", String::from_utf8_lossy(&o.stderr));
}

/// A loopback API is reached directly even when the environment names a
/// proxy: over plain http the credential would otherwise go to the proxy in
/// the clear.
#[test]
fn a_loopback_api_is_never_reached_through_a_proxy() {
    let api = Api::start(|_, _| ok(r#"[{"n": 1}]"#));
    let proxy = Api::start(|_, _| (502, Vec::new(), "the proxy".into()));
    let dir = scratch("proxy");
    let out = dir.join("p.ndjson");
    let spec = format!("url: {}/p\nauth: {{ bearer: T }}\nretries: 0\noutput: {}\n", api.base, out.display());
    let o = Command::new(BIN)
        .env_clear()
        .env("HTTP_EXTRACT", &spec)
        .env("T", "s3cret-token")
        .env("HTTP_PROXY", &proxy.base)
        .env("http_proxy", &proxy.base)
        .env("ALL_PROXY", &proxy.base)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert!(proxy.requests().is_empty(), "nothing, and no credential, went to the proxy");
    assert_eq!(api.requests().len(), 1);
    assert_eq!(lines(&out), [r#"{"n":1}"#]);
}

#[test]
fn a_loopback_https_api_keeps_the_environment_s_proxy() {
    // Over https the request is TLS to the API through the proxy, as for any
    // host: the proxy is asked for a tunnel, and sees no credential. (This one
    // refuses the tunnel, so the run fails; what matters is that it was asked.)
    let proxy = Api::start(|_, _| (502, Vec::new(), "the proxy".into()));
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dir = scratch("https-proxy");
    let out = dir.join("p.ndjson");
    let spec = format!("url: https://127.0.0.1:{port}/p\nauth: {{ bearer: T }}\nretries: 0\noutput: {}\n", out.display());
    let o = Command::new(BIN)
        .env_clear()
        .env("HTTP_EXTRACT", &spec)
        .env("T", "s3cret-token")
        .env("HTTPS_PROXY", &proxy.base)
        .env("https_proxy", &proxy.base)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1), "{}", String::from_utf8_lossy(&o.stderr));
    let seen = proxy.requests();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(proxy.methods(), ["CONNECT"], "a tunnel asked for, not the request itself");
    assert_eq!(seen[0].0, format!("127.0.0.1:{port}"), "to the API: {seen:?}");
    assert!(!seen[0].1.iter().any(|h| h.contains("s3cret-token")), "the credential stays inside the tunnel: {seen:?}");
    assert!(!out.exists());
}

/// The step as a `step: http-extract` task runs it: its `with:` as JSON in
/// DAGRON_STEP_WITH, no HTTP_EXTRACT.
fn run_with(with: &serde_json::Value, env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(BIN);
    cmd.env_clear()
        .env("DAGRON_STEP_WITH", with.to_string())
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost");
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

#[test]
fn a_step_task_is_configured_by_its_with_alone() {
    let api = Api::start(|target, _| match param(target, "cursor") {
        None => ok(r#"{"data": [{"id": 1}, {"id": 2}], "next": "c2"}"#),
        Some("c2") => ok(r#"{"data": [{"id": 3}], "next": null}"#),
        Some(other) => (400, Vec::new(), format!("no cursor {other}")),
    });
    let dir = scratch("with");
    let out = dir.join("r.ndjson");
    let with = serde_json::json!({
        "url": format!("{}/v1/reviews", api.base),
        "params": { "day": "2026-11-18", "per_page": 2 },
        "auth": { "bearer": "REVIEWS_TOKEN" },
        "records": "data",
        "paginate": { "cursor": { "from": "next", "param": "cursor" } },
        "max_pages": 10,
        "output": out.display().to_string(),
    });
    let stdout = succeeded(&run_with(&with, &[("REVIEWS_TOKEN", "t0ken")]));
    assert!(stdout.starts_with("{\"pages\":2,\"records\":3,"), "{stdout}");
    assert_eq!(lines(&out), [r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":3}"#]);
    assert_eq!(api.requests()[0].0, "/v1/reviews?day=2026-11-18&per_page=2", "a number in `with:` is sent as its text");

    // Configured by `with:` alone: the variables that would say it otherwise
    // are refused beside it, before anything is asked of the API.
    let before = api.requests().len();
    for (k, v) in [("HTTP_OUTPUT", "other.ndjson"), ("HTTP_EXTRACT", "url: https://x.io"), ("HTTP_EXTRACT_FILE", "spec.yaml")] {
        let o = run_with(&with, &[("REVIEWS_TOKEN", "t0ken"), (k, v)]);
        assert_eq!(o.status.code(), Some(2), "{k}");
        let err = String::from_utf8_lossy(&o.stderr);
        assert!(err.contains(&format!("DAGRON_STEP_WITH and {k} are both set")), "{k}: {err}");
    }
    assert_eq!(api.requests().len(), before, "nothing was asked of the API");

    // Its `output` is required: no HTTP_OUTPUT can stand in for it.
    let mut no_output = with.clone();
    no_output.as_object_mut().unwrap().remove("output");
    let o = run_with(&no_output, &[("REVIEWS_TOKEN", "t0ken")]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("with.output is required"), "{}", String::from_utf8_lossy(&o.stderr));
    // The spec's own rules, under `with:`.
    let mut typo = with.clone();
    typo["pagniate"] = serde_json::json!({ "link": true });
    let o = run_with(&typo, &[("REVIEWS_TOKEN", "t0ken")]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("with: unknown key \"pagniate\""), "{}", String::from_utf8_lossy(&o.stderr));
    let o = Command::new(BIN).env_clear().env("DAGRON_STEP_WITH", "{not json").output().unwrap();
    assert!(String::from_utf8_lossy(&o.stderr).contains("DAGRON_STEP_WITH is not JSON"));
}
