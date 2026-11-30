//! dagron-step-http: extract records from an HTTP API into a file, declaratively.
//!
//! The commonest hand-written extract, as configuration: where the API is,
//! how to authenticate, where the records are in each response, and how to
//! page through them. No scripting: the spec is YAML, and `{{ ds }}` and a
//! workflow's parameters are filled in by dagron before the step reads it.
//!
//! ```yaml
//! url: https://api.example.com/v1/orders
//! params: { updated_since: "{{ ds }}", per_page: 100 }   # added to the URL's own
//! headers: { Accept: application/json }
//! auth: { bearer: SHOP_API_TOKEN }       # the variable holding the token (a dagron secret)
//! records: data.orders                   # where the records are; omitted: the body is the list
//! paginate:                              # omitted: one request
//!   cursor: { from: meta.next_cursor, param: cursor }
//! max_pages: 1000
//! output: s3://lake/raw/shop/orders/ds={{ ds }}/orders.ndjson
//! ```
//!
//! **Pagination**, one of: `page: { param, start }` (until a page has no
//! records), `offset: { param, size_param, size }` (past the records received,
//! until a page has none: never a short page, which an API that caps its page
//! size sends all the way through), `cursor: { from, param }` (until the body
//! has no cursor at `from`),
//! `next_url: PATH` (until the body has no URL there), `link: true` (the
//! `Link` header's `rel="next"`, until there is none).
//!
//! **Records land as JSON lines**, each one's text exactly as the API sent it,
//! minus the whitespace between its tokens: key order, number text (`490.30`)
//! and string escapes kept. The clean step (`dagron-step-csv`) reads them, and
//! writes Parquet if that is what the lake wants.
//!
//! The binary (`src/main.rs`) fetches, retries and writes; this library is the
//! pure parts, tested without a server. The spec itself is `dagron-extract`'s
//! ([`Spec`], re-exported here), which dagron checks a `step: http-extract`
//! task's `with:` by.

use serde_json::value::RawValue;
use std::collections::BTreeMap;

// The spec, parsed and checked with no I/O: dagron checks a `step:
// http-extract` task's `with:` by the same code before the task exists.
pub use dagron_extract::http::{
    check, Auth, Paginate, Path, Spec, DEFAULT_BACKOFF_MS, DEFAULT_MAX_PAGES, DEFAULT_MAX_PAGE_BYTES,
    DEFAULT_RETRIES, DEFAULT_TIMEOUT_SECS, ENV, KEYS,
};

/// Whether a URL's host is this machine: `localhost`, or a loopback address.
pub fn is_loopback(url: &reqwest::Url) -> bool {
    let host = url.host_str().unwrap_or("").trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The rule for a credential over plain `http://`, readable on the way:
/// refused but to loopback, or where `allow_plain_http` says the network is
/// trusted, and then `Ok(Some(warning))`.
pub fn plain_http(spec: &Spec, first: &reqwest::Url) -> Result<Option<String>, String> {
    if first.scheme() != "http" || spec.auth == Auth::None || is_loopback(first) {
        return Ok(None);
    }
    let origin = first.origin().ascii_serialization();
    if spec.allow_plain_http {
        Ok(Some(format!("{origin} is plain http, so the credential goes over the network unencrypted")))
    } else {
        Err(format!(
            "{origin} is plain http, which would send the credential unencrypted: use https, or set \
             `allow_plain_http: true` if the network is trusted"
        ))
    }
}

/// The value at `path` in a JSON text, as its own text. `None` where the path
/// leads nowhere, or to `null`.
pub fn at<'a>(body: &'a RawValue, path: &Path) -> Result<Option<&'a RawValue>, String> {
    Ok(lookup(body, path)?.filter(|v| v.get().trim() != "null"))
}

/// The value at `path`, `null` included; `None` only where the path leads
/// nowhere (a key the body does not have).
fn lookup<'a>(body: &'a RawValue, path: &Path) -> Result<Option<&'a RawValue>, String> {
    let mut here = body;
    for (i, key) in path.0.iter().enumerate() {
        let text = here.get();
        let next = match text.trim_start().as_bytes().first() {
            Some(b'{') => {
                let map: BTreeMap<String, &RawValue> =
                    serde_json::from_str(text).map_err(|e| format!("at {}: {e}", Path(path.0[..i].to_vec())))?;
                map.get(key).copied()
            }
            Some(b'[') => {
                let list: Vec<&RawValue> =
                    serde_json::from_str(text).map_err(|e| format!("at {}: {e}", Path(path.0[..i].to_vec())))?;
                key.parse::<usize>().ok().and_then(|n| list.get(n).copied())
            }
            _ => None,
        };
        match next {
            Some(v) => here = v,
            None => return Ok(None),
        }
    }
    Ok(Some(here))
}

/// The records in a response body: the list at `path`, each an object. `None`
/// where the body has nothing at `path` at all (a `records:` that names a key
/// the API does not send); an explicit `null` is no records.
pub fn records<'a>(body: &'a RawValue, path: &Path) -> Result<Option<Vec<&'a RawValue>>, String> {
    let Some(list) = lookup(body, path)? else { return Ok(None) };
    if list.get().trim() == "null" {
        return Ok(Some(Vec::new()));
    }
    if !list.get().trim_start().starts_with('[') {
        return Err(format!("{path} is not a list of records (set `records:` to where the list is)"));
    }
    let items: Vec<&RawValue> = serde_json::from_str(list.get()).map_err(|e| format!("{path}: {e}"))?;
    for (i, r) in items.iter().enumerate() {
        if !r.get().trim_start().starts_with('{') {
            return Err(format!("{path}: record {} is not an object: {}", i + 1, short(r.get())));
        }
    }
    Ok(Some(items))
}

/// A scalar at `path` as text (a cursor, a URL): a string unquoted, a number
/// as written. `None` for none, `null`, `""` or `false`.
pub fn scalar(body: &RawValue, path: &Path) -> Result<Option<String>, String> {
    let Some(v) = at(body, path)? else { return Ok(None) };
    let t = v.get().trim();
    let s = if t.starts_with('"') {
        serde_json::from_str::<String>(t).map_err(|e| format!("{path}: {e}"))?
    } else if t == "false" {
        // `"next": false`, as many APIs end with: no more pages, as `null` is,
        // not a cursor `false` to send back.
        return Ok(None);
    } else if t.starts_with('{') || t.starts_with('[') || t == "true" {
        return Err(format!("{path} is not a cursor or a URL: {}", short(t)));
    } else {
        t.to_string()
    };
    Ok((!s.is_empty()).then_some(s))
}

/// A JSON text without the whitespace between its tokens: one line, its keys
/// in their order and its numbers and strings exactly as written.
pub fn minify(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    let (mut in_string, mut escaped) = (false, false);
    for c in json.chars() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
        } else if c == '"' {
            in_string = true;
            out.push(c);
        } else if !matches!(c, ' ' | '\n' | '\r' | '\t') {
            out.push(c);
        }
    }
    out
}

/// The `rel="next"` URL of a `Link` header (RFC 8288), if it has one. Read
/// value by value: a target runs from `<` to `>` whatever it holds (a comma
/// or a semicolon in its query is the URL's), and a quoted parameter's value
/// runs to its closing quote.
pub fn link_next(header: &str) -> Option<String> {
    let mut rest = header;
    loop {
        rest = rest.trim_start_matches(|c: char| c == ',' || c.is_whitespace());
        let after = rest.strip_prefix('<')?;
        let end = after.find('>')?;
        let target = &after[..end];
        rest = &after[end + 1..];
        // The parameters, up to the comma that ends this value. Only the first
        // `rel` counts (RFC 8288: later ones are ignored), and a link with an
        // `anchor` is about another resource than this page: skipped, not
        // followed as this page's next.
        let (mut rel, mut anchored) = (None::<String>, false);
        loop {
            rest = rest.trim_start();
            let Some(p) = rest.strip_prefix(';') else { break };
            let p = p.trim_start();
            let name_end = p.find(['=', ';', ',']).unwrap_or(p.len());
            let name = p[..name_end].trim();
            rest = &p[name_end..];
            let mut value = String::new();
            if let Some(v) = rest.strip_prefix('=') {
                let v = v.trim_start();
                if let Some(q) = v.strip_prefix('"') {
                    let mut chars = q.char_indices();
                    let mut close = q.len();
                    while let Some((i, c)) = chars.next() {
                        match c {
                            '\\' => {
                                if let Some((_, e)) = chars.next() {
                                    value.push(e);
                                }
                            }
                            '"' => {
                                close = i + 1;
                                break;
                            }
                            c => value.push(c),
                        }
                    }
                    rest = &q[close.min(q.len())..];
                } else {
                    let end = v.find([';', ',']).unwrap_or(v.len());
                    value = v[..end].trim().to_string();
                    rest = &v[end..];
                }
            }
            if name.eq_ignore_ascii_case("rel") && rel.is_none() {
                rel = Some(value);
            } else if name.eq_ignore_ascii_case("anchor") {
                anchored = true;
            }
        }
        let next = rel.as_deref().is_some_and(|r| r.split_whitespace().any(|t| t.eq_ignore_ascii_case("next")));
        if next && !anchored {
            return Some(target.to_string());
        }
        if !rest.trim_start().starts_with(',') {
            return None;
        }
    }
}

/// Whether a failed request, by its causes (`: client error (Connect): …`),
/// will fail alike on every try: a certificate the step does not trust (its
/// issuer unknown, its name another host's, expired). Retried, it would only
/// fail later, after the whole backoff. A refused connection, a timeout or a
/// name that does not resolve yet can heal, and are retried.
pub fn fails_alike(causes: &str) -> bool {
    causes.contains("invalid peer certificate") || causes.contains("certificate verify failed")
}

/// The start of a text, for a message.
pub fn short(s: &str) -> String {
    let s = s.trim();
    match s.char_indices().nth(120) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(s: &str) -> Box<RawValue> {
        RawValue::from_string(s.to_string()).unwrap()
    }

    #[test]
    fn an_untrusted_certificate_is_not_retried_and_a_refused_connection_is() {
        // As rustls and reqwest say them, through `causes`.
        assert!(fails_alike(": client error (Connect): invalid peer certificate: UnknownIssuer"));
        assert!(fails_alike(": client error (Connect): invalid peer certificate: NotValidForName"));
        assert!(fails_alike(": error:0A000086:SSL routines::certificate verify failed"));
        assert!(!fails_alike(": client error (Connect): tcp connect error: Connection refused (os error 111)"));
        assert!(!fails_alike(": client error (Connect): dns error: failed to lookup address information"));
        assert!(!fails_alike(": operation timed out"));
    }

    #[test]
    fn records_are_found_and_kept_as_written() {
        let body = raw(r#"{ "data": { "orders": [ {"id": 2, "amount": 490.30, "b": "x\"y"}, {"z": 1, "a": {"n": null}} ] }, "meta": {"next": "c2"} }"#);
        let recs = records(&body, &Path::parse("data.orders")).unwrap().unwrap();
        assert!(records(&body, &Path::parse("data.ordrs")).unwrap().is_none(), "a key the body does not have");
        let lines: Vec<String> = recs.iter().map(|r| minify(r.get())).collect();
        assert_eq!(lines, [r#"{"id":2,"amount":490.30,"b":"x\"y"}"#, r#"{"z":1,"a":{"n":null}}"#], "order, numbers and escapes kept");
        assert_eq!(scalar(&body, &Path::parse("meta.next")).unwrap().as_deref(), Some("c2"));
        assert_eq!(scalar(&body, &Path::parse("meta.missing")).unwrap(), None);
        assert!(records(&body, &Path::parse("meta")).unwrap_err().contains("not a list"));
        let list = raw(r#"[{"a": 1}, 2]"#);
        assert!(records(&list, &Path::default()).unwrap_err().contains("record 2 is not an object"));
        assert_eq!(records(&raw(r#"{"data": null}"#), &Path::parse("data")).unwrap().unwrap().len(), 0, "null is no records");
        assert_eq!(scalar(&raw(r#"{"p": [{"n": 7}]}"#), &Path::parse("p.0.n")).unwrap().as_deref(), Some("7"));
        assert_eq!(scalar(&raw(r#"{"n": ""}"#), &Path::parse("n")).unwrap(), None, "an empty cursor is the end");
        assert_eq!(scalar(&raw(r#"{"n": false}"#), &Path::parse("n")).unwrap(), None, "so is `false`");
        assert!(scalar(&raw(r#"{"n": true}"#), &Path::parse("n")).unwrap_err().contains("not a cursor"));
    }

    #[test]
    fn minify_keeps_strings_whole() {
        assert_eq!(minify("{\n  \"a b\" : \"c\\\\\" ,\n  \"d\": [ 1 , 2.50 ]\n}"), "{\"a b\":\"c\\\\\",\"d\":[1,2.50]}");
        assert_eq!(minify("\"tab\\tand space \""), "\"tab\\tand space \"");
    }

    #[test]
    fn the_link_header_s_next_is_found() {
        let h = r#"<https://api.x.io/o?page=3>; rel="next", <https://api.x.io/o?page=9>; rel="last""#;
        assert_eq!(link_next(h).as_deref(), Some("https://api.x.io/o?page=3"));
        assert_eq!(link_next(r#"<https://a/1>; rel="prev first""#), None);
        assert_eq!(link_next(r#"<https://a/2>; type="x"; rel="prev next""#).as_deref(), Some("https://a/2"));
        assert_eq!(link_next(""), None);
        // A comma or a semicolon in a target's query is the URL's, not a separator.
        assert_eq!(
            link_next(r#"</items?tags=a,b&page=2>; rel="next", </items?tags=a;b&page=9>; rel="last""#).as_deref(),
            Some("/items?tags=a,b&page=2")
        );
        assert_eq!(link_next(r#"</a?x=1,2>; rel="last", </a?x=3;4>; title="a, b; c"; rel=next"#).as_deref(), Some("/a?x=3;4"));
        assert_eq!(link_next("garbage"), None);
        // The first `rel` only; an anchored link is another resource's.
        assert_eq!(link_next(r#"</a?p=1>; rel="prev"; rel="next", </a?p=3>; rel="next""#).as_deref(), Some("/a?p=3"));
        assert_eq!(link_next(r#"</other?p=2>; rel="next"; anchor="/other", </a?p=2>; rel="next""#).as_deref(), Some("/a?p=2"));
        assert_eq!(link_next(r##"</other?p=2>; anchor="#x"; rel="next""##), None);
    }
}
