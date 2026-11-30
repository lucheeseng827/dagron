//! `step: http-extract`: the spec of `dagron-step-http`, an HTTP API's
//! records landed as JSON lines.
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
//! The same spec is a `step: http-extract` task's `with:`, where `output` is
//! required ([`check`]), or the step's `HTTP_EXTRACT` as YAML text.

use serde_yaml::Value as Yaml;

use crate::{holds_placeholder, mark_placeholders, MARK};

/// How the step pages through the API.
#[derive(Debug, Clone, PartialEq)]
pub enum Paginate {
    /// One request.
    None,
    /// `param=start, start+1, …` until a page has no records.
    Page { param: String, start: u64 },
    /// `param=0`, then past every record received so far, until a page has
    /// none. `page_size`, when said, is a parameter sent with each request
    /// and the records it asks for (`limit=100`). A short page is not taken
    /// for the last: an API that caps its pages below what was asked for
    /// sends short pages all the way through.
    Offset { param: String, page_size: Option<(String, u64)> },
    /// The next page's cursor is in the body at `from`, sent back as `param`;
    /// until there is none.
    Cursor { from: Path, param: String },
    /// The next page's URL is in the body at this path; until there is none.
    NextUrl(Path),
    /// The next page's URL is the `Link` header's `rel="next"`.
    Link,
}

/// How a request authenticates, from a variable the task is given (a dagron
/// secret, through `value_from`), never from the spec itself.
#[derive(Debug, Clone, PartialEq)]
pub enum Auth {
    None,
    /// `Authorization: Bearer $VAR`.
    Bearer { var: String },
    /// `NAME: $VAR`, for an API key in a header of its own.
    Header { name: String, var: String },
}

/// A path into a JSON body: keys, and indexes into lists (`data.items`,
/// `pages.0.next`). Empty is the body itself.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Path(pub Vec<String>);

impl Path {
    pub fn parse(s: &str) -> Path {
        Path(s.split('.').map(str::trim).filter(|p| !p.is_empty()).map(String::from).collect())
    }
}

impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.is_empty() {
            f.write_str("the body")
        } else {
            f.write_str(&self.0.join("."))
        }
    }
}

/// The extract, as its spec says it.
#[derive(Debug, Clone, PartialEq)]
pub struct Spec {
    pub url: String,
    pub params: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub auth: Auth,
    pub records: Path,
    pub paginate: Paginate,
    pub max_pages: u64,
    pub output: Option<String>,
    pub timeout_secs: u64,
    pub retries: u32,
    pub backoff_ms: u64,
    /// The most bytes one page's body may have.
    pub max_page_bytes: usize,
    /// Whether a credential may go to a non-loopback API over plain http.
    pub allow_plain_http: bool,
}

pub const DEFAULT_MAX_PAGES: u64 = 1000;
pub const DEFAULT_MAX_PAGE_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_RETRIES: u32 = 5;
pub const DEFAULT_BACKOFF_MS: u64 = 1000;

/// The keys a spec takes: `step: http-extract`'s `with:`.
pub const KEYS: &[&str] = &[
    "url",
    "params",
    "headers",
    "auth",
    "records",
    "paginate",
    "max_pages",
    "max_page_bytes",
    "output",
    "timeout_secs",
    "retries",
    "backoff_ms",
    "allow_plain_http",
];

/// The variables the step reads its spec and output from when it is not a step
/// task: refused beside `with:`, which says both. The credential is not among
/// them: it is the variable `auth` names, from a secret.
pub const ENV: &[&str] = &["HTTP_EXTRACT", "HTTP_EXTRACT_FILE", "HTTP_OUTPUT"];

pub(crate) fn text(v: &Yaml, what: &str) -> Result<String, String> {
    match v {
        Yaml::String(s) => Ok(s.clone()),
        // YAML reads `1.10` as the number 1.1, and its text is gone: quoted,
        // it is sent as written.
        Yaml::Number(n) if n.is_f64() => Err(format!(
            "{what} is {n}, a number YAML reads as a float and does not keep the text of (1.10 is 1.1): quote it ('1.10')"
        )),
        Yaml::Number(n) => Ok(n.to_string()),
        Yaml::Bool(b) => Ok(b.to_string()),
        _ => Err(format!("{what} is text")),
    }
}

/// A whole number, as YAML writes one or as text: a workflow parameter is
/// filled in as text (`max_pages: "{{ pages }}"` reaches the step as "500").
pub(crate) fn number(v: &Yaml, what: &str) -> Result<u64, String> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
        .ok_or_else(|| format!("{what} is a whole number"))
}

/// `true` or `false`, as YAML writes one or as text, as [`number`] reads a
/// number: `allow_plain_http: "{{ flag }}"` reaches the step as "true".
pub(crate) fn flag(v: &Yaml, what: &str) -> Result<bool, String> {
    v.as_bool()
        .or_else(|| match v.as_str().map(str::trim) {
            Some("true") => Some(true),
            Some("false") => Some(false),
            _ => None,
        })
        .ok_or_else(|| format!("{what} is true or false"))
}

fn pairs(v: &Yaml, what: &str) -> Result<Vec<(String, String)>, String> {
    let m = v.as_mapping().ok_or_else(|| format!("{what} is a mapping"))?;
    m.iter().map(|(k, v)| Ok((text(k, what)?, text(v, &format!("{what}.{}", text(k, what)?))?))).collect()
}

/// A variable's name, as `auth` takes one: the token itself does not go in a
/// spec, which is logged and stored with the workflow. A name is upper snake
/// case (`SHOP_API_TOKEN`); anything else, and a long run of letters and
/// digits with no word in it, is refused as what looks like a credential.
/// Best effort: the name is never printed back unless it passes.
pub(crate) fn var_name(v: &Yaml, what: &str) -> Result<String, String> {
    let refused = || {
        format!(
            "{what} names the variable that holds the credential, in upper snake case (SHOP_API_TOKEN, given \
             to the task with `value_from: {{ secret: … }}`), not the credential itself"
        )
    };
    let s = text(v, what).map_err(|_| refused())?;
    let shaped = !s.is_empty()
        && s.len() <= 64
        && s.as_bytes()[0].is_ascii_uppercase()
        && s.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    let digits = s.bytes().filter(u8::is_ascii_digit).count();
    let like_a_key = !s.contains('_') && s.len() >= 16 && digits >= 1;
    if !shaped || like_a_key {
        return Err(refused());
    }
    Ok(s)
}

impl Spec {
    /// Read a spec from its YAML.
    pub fn parse(text_: &str) -> Result<Spec, String> {
        let doc: Yaml = serde_yaml::from_str(text_).map_err(|e| format!("the spec is not YAML: {e}"))?;
        Spec::from_yaml(&doc)
    }

    /// Read a spec from a YAML value: a step task's `with:`, or the text read.
    pub fn from_yaml(doc: &Yaml) -> Result<Spec, String> {
        let m = doc.as_mapping().ok_or("the spec is a mapping (url, records, paginate, …)")?;
        for k in m.keys() {
            let k = k.as_str().unwrap_or("");
            if !KEYS.contains(&k) {
                return Err(format!("unknown key {k:?} ({})", KEYS.join(", ")));
            }
        }
        let get = |k: &str| m.get(k).filter(|v| !v.is_null());
        let url = text(get("url").ok_or("`url` is required")?, "url")?;
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            return Err("url is http:// or https://".into());
        }
        // A credential in the URL itself (`https://user:pass@…`) would be in
        // the spec, and in every message that shows the URL.
        let authority = url.split_once("://").map(|(_, r)| r.split(['/', '?', '#']).next().unwrap_or("")).unwrap_or("");
        if authority.contains('@') {
            return Err("url carries a user or a password: the credential goes in `auth`, from a variable".into());
        }
        let auth = match get("auth") {
            None => Auth::None,
            Some(Yaml::Mapping(a)) if a.len() == 1 => {
                let (k, v) = a.iter().next().expect("one");
                match k.as_str() {
                    Some("bearer") => Auth::Bearer { var: var_name(v, "auth.bearer")? },
                    _ => return Err(format!("auth is {AUTH_FORMS}")),
                }
            }
            Some(Yaml::Mapping(a)) => {
                let name = a.get("header").map(|v| text(v, "auth.header")).transpose()?;
                let var = a.get("value_from").map(|v| var_name(v, "auth.value_from")).transpose()?;
                match (name, var, a.len()) {
                    (Some(name), Some(var), 2) => Auth::Header { name, var },
                    _ => return Err(format!("auth is {AUTH_FORMS}")),
                }
            }
            Some(_) => return Err(format!("auth is {AUTH_FORMS}")),
        };
        let paginate = match get("paginate") {
            None => Paginate::None,
            Some(Yaml::Mapping(p)) if p.len() == 1 => {
                let (k, v) = p.iter().next().expect("one");
                let field = |name: &str| v.as_mapping().and_then(|o| o.get(name)).filter(|x| !x.is_null());
                let only = |allowed: &[&str]| -> Result<(), String> {
                    let o = v.as_mapping().ok_or_else(|| format!("paginate.{} is a mapping", k.as_str().unwrap_or("")))?;
                    match o.keys().find(|x| !allowed.contains(&x.as_str().unwrap_or(""))) {
                        Some(x) => Err(format!("paginate.{} has no {:?} ({})", k.as_str().unwrap_or(""), x.as_str().unwrap_or(""), allowed.join(", "))),
                        None => Ok(()),
                    }
                };
                match k.as_str() {
                    Some("page") => {
                        only(&["param", "start"])?;
                        Paginate::Page {
                            param: text(field("param").ok_or("paginate.page needs `param`")?, "paginate.page.param")?,
                            start: field("start").map(|v| number(v, "paginate.page.start")).transpose()?.unwrap_or(1),
                        }
                    }
                    Some("offset") => {
                        only(&["param", "size_param", "size"])?;
                        let size_param = field("size_param").map(|v| text(v, "paginate.offset.size_param")).transpose()?;
                        let size = field("size").map(|v| number(v, "paginate.offset.size")).transpose()?;
                        let page_size = match (size_param, size) {
                            (None, None) => None,
                            (Some(_), Some(0)) => return Err("paginate.offset.size is at least 1".into()),
                            (Some(sp), Some(n)) => Some((sp, n)),
                            (Some(_), None) => {
                                return Err("paginate.offset.size_param needs `size`: the records each page asks for".into())
                            }
                            // Never sent, so it would decide nothing: the end
                            // is a page with no records, whatever size the
                            // pages before it had.
                            (None, Some(_)) => {
                                return Err("paginate.offset.size is sent as `size_param`: name that parameter, \
                                            or leave both out for the API's own page size"
                                    .into())
                            }
                        };
                        let param = text(field("param").ok_or("paginate.offset needs `param`")?, "paginate.offset.param")?;
                        // One parameter cannot be both: the size would be
                        // written over the offset, and the paging go wrong.
                        if page_size.as_ref().is_some_and(|(sp, _)| *sp == param) {
                            return Err(format!("paginate.offset: `param` and `size_param` are both {param:?}; they are two parameters"));
                        }
                        Paginate::Offset { param, page_size }
                    }
                    Some("cursor") => {
                        only(&["from", "param"])?;
                        Paginate::Cursor {
                            from: Path::parse(&text(field("from").ok_or("paginate.cursor needs `from`: where the next cursor is in the body")?, "paginate.cursor.from")?),
                            param: text(field("param").ok_or("paginate.cursor needs `param`")?, "paginate.cursor.param")?,
                        }
                    }
                    Some("next_url") => Paginate::NextUrl(Path::parse(&text(v, "paginate.next_url")?)),
                    Some("link") if flag(v, "paginate.link") == Ok(true) => Paginate::Link,
                    _ => return Err("paginate is one of page, offset, cursor, next_url, link".into()),
                }
            }
            Some(_) => return Err("paginate is one of page, offset, cursor, next_url, link (a mapping of one)".into()),
        };
        let num = |k: &str, d: u64| get(k).map(|v| number(v, k)).transpose().map(|v| v.unwrap_or(d));
        let spec = Spec {
            url,
            params: get("params").map(|v| pairs(v, "params")).transpose()?.unwrap_or_default(),
            headers: get("headers").map(|v| pairs(v, "headers")).transpose()?.unwrap_or_default(),
            auth,
            records: get("records").map(|v| text(v, "records")).transpose()?.map(|p| Path::parse(&p)).unwrap_or_default(),
            paginate,
            max_pages: num("max_pages", DEFAULT_MAX_PAGES)?,
            max_page_bytes: usize::try_from(num("max_page_bytes", DEFAULT_MAX_PAGE_BYTES)?).map_err(|_| "max_page_bytes is too large")?,
            allow_plain_http: match get("allow_plain_http") {
                None => false,
                Some(v) => flag(v, "allow_plain_http")?,
            },
            output: get("output").map(|v| text(v, "output")).transpose()?,
            timeout_secs: num("timeout_secs", DEFAULT_TIMEOUT_SECS)?,
            retries: u32::try_from(num("retries", u64::from(DEFAULT_RETRIES))?).map_err(|_| "retries is too large")?,
            backoff_ms: num("backoff_ms", DEFAULT_BACKOFF_MS)?,
        };
        if spec.max_pages == 0 {
            return Err("max_pages is at least 1".into());
        }
        if spec.max_page_bytes == 0 {
            return Err("max_page_bytes is at least 1".into());
        }
        // A zero deadline times every request out at once, which would read
        // as the network failing and be retried.
        if spec.timeout_secs == 0 {
            return Err("timeout_secs is at least 1".into());
        }
        // A header that carries a credential, by its name: in the spec it would
        // be stored and shown wherever the spec is. Best effort, as the check
        // of `auth`'s variable is.
        let credential_name = |k: &str| {
            let k = k.to_ascii_lowercase();
            matches!(k.as_str(), "authorization" | "proxy-authorization" | "cookie")
                || ["api-key", "apikey", "api_key", "token", "secret", "password"].iter().any(|w| k.contains(w))
        };
        if let Some((k, _)) = spec.headers.iter().find(|(k, _)| credential_name(k)) {
            return Err(format!(
                "headers.{k}: a credential goes in `auth` (`{{ header: {k}, value_from: VAR }}`), from a variable, not in the spec"
            ));
        }
        // Checked here rather than when the first request is built: a header
        // that cannot be sent is the spec's fault, before any request.
        for (k, v) in &spec.headers {
            ::http::header::HeaderName::from_bytes(k.as_bytes()).map_err(|_| format!("headers: {k:?} is not a header name"))?;
            ::http::header::HeaderValue::from_str(v).map_err(|_| format!("headers.{k}: its value is not one a header can carry"))?;
        }
        if let Auth::Header { name, .. } = &spec.auth {
            ::http::header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| format!("auth.header: {name:?} is not a header name"))?;
        }
        Ok(spec)
    }
}

/// Whether a YAML value holds a `{{ … }}` placeholder anywhere, keys included.
pub(crate) fn yaml_holds(v: &Yaml) -> bool {
    match v {
        Yaml::String(s) => holds_placeholder(s),
        Yaml::Sequence(a) => a.iter().any(yaml_holds),
        Yaml::Mapping(m) => m.iter().any(|(k, x)| yaml_holds(k) || yaml_holds(x)),
        Yaml::Tagged(t) => yaml_holds(&t.value),
        _ => false,
    }
}

/// `v` with each placeholder in its text, keys included, made [`MARK`].
pub(crate) fn marked(v: &Yaml) -> Yaml {
    match v {
        Yaml::String(s) => Yaml::String(mark_placeholders(s)),
        Yaml::Sequence(a) => Yaml::Sequence(a.iter().map(marked).collect()),
        Yaml::Mapping(m) => Yaml::Mapping(m.iter().map(|(k, x)| (marked(k), marked(x))).collect()),
        other => other.clone(),
    }
}

/// What a placeholder stands in as where `auth` names a variable: a name of the
/// shape it takes, so the fields beside it are checked as written.
pub(crate) const VAR_STAND_IN: &str = "DAGRON_PLACEHOLDER";

/// A field whose form is a mapping (`auth`, `paginate`), holding a
/// placeholder: refused where the placeholder is the whole field or a key.
/// dagron fills a placeholder in as text, and in values only (a key is left as
/// written), so neither ever becomes the form: the workflow would be saved and
/// every run refused.
pub(crate) fn held_form<'a>(v: &'a Yaml, field: &str, forms: &str) -> Result<&'a serde_yaml::Mapping, String> {
    let m = match v {
        Yaml::Mapping(m) => m,
        Yaml::String(_) => {
            return Err(format!(
                "{field}: a placeholder cannot stand for the whole of `{field}`, which is {forms}: dagron fills \
                 one in as text. Write the form out, with the placeholder in a value"
            ))
        }
        _ => return Err(format!("{field} is {forms}")),
    };
    if m.keys().any(yaml_holds) {
        return Err(format!(
            "{field}: a placeholder in a key is never filled in (dagron fills values only): write the key out, \
             {forms}"
        ));
    }
    Ok(m)
}

const AUTH_FORMS: &str = "{ bearer: VAR } or { header: NAME, value_from: VAR }";

/// `auth` with each field holding a placeholder stood in for, by what the field
/// takes: a variable's name, or a header's. Refused where the placeholder is
/// its form ([`held_form`]).
fn auth_stood_in(v: &Yaml) -> Result<Yaml, String> {
    let m = held_form(v, "auth", AUTH_FORMS)?;
    let mut out = serde_yaml::Mapping::new();
    for (k, x) in m {
        let x = match (k.as_str(), yaml_holds(x)) {
            (_, false) => x.clone(),
            (Some("bearer" | "value_from"), true) => Yaml::String(VAR_STAND_IN.into()),
            (_, true) => marked(x),
        };
        out.insert(k.clone(), x);
    }
    Ok(Yaml::Mapping(out))
}

/// `paginate` with each field holding a placeholder stood in for: `1` for a
/// number (`start`, `size`), `true` for `link`, plain text for a name or a
/// path. Refused where the placeholder is the form ([`held_form`]).
fn paginate_stood_in(v: &Yaml) -> Result<Yaml, String> {
    let m = held_form(v, "paginate", "one of page, offset, cursor, next_url, link (a mapping of one)")?;
    if m.len() != 1 {
        // Not one form, whatever its placeholders hold: refused as written.
        return Ok(v.clone());
    }
    let (kind, inner) = m.iter().next().expect("one");
    let inner = match (kind.as_str(), inner) {
        (Some("link"), x) if yaml_holds(x) => Yaml::Bool(true),
        (_, Yaml::Mapping(fields)) => {
            let mut out = serde_yaml::Mapping::new();
            for (k, x) in fields {
                let x = match (k.as_str(), yaml_holds(x)) {
                    (_, false) => x.clone(),
                    (Some("start" | "size"), true) => Yaml::Number(1.into()),
                    (_, true) => marked(x),
                };
                out.insert(marked(k), x);
            }
            Yaml::Mapping(out)
        }
        (_, x) => marked(x),
    };
    let mut out = serde_yaml::Mapping::new();
    out.insert(kind.clone(), inner);
    Ok(Yaml::Mapping(out))
}

/// Check a `step: http-extract` task's `with:`, the spec, before the task
/// exists: as the step reads it, with `output` required (a step task is
/// configured by its `with:` alone, so no `HTTP_OUTPUT` stands beside it).
///
/// A field still holding a `{{ … }}` placeholder is checked once it is filled,
/// and only that field is excused: it is stood in for by a value of the shape
/// it takes, so every field beside it is still checked as written. Text keeps
/// its place, a placeholder in it read as plain text (`params`, `headers`,
/// `records`, `output`, a cursor's `param`); a `url` is checked as an https URL
/// would be; a variable's name, a page number or size, and `link` are stood in
/// for by one of their shape. A number or flag at the top (`max_pages`,
/// `allow_plain_http`) holding one is left to the step. A placeholder that is
/// the whole of `auth` or `paginate`, or one of their keys, is refused: dagron
/// fills it in as text, never as the form.
pub fn check(with: &Yaml) -> Result<(), String> {
    let m = with.as_mapping().ok_or_else(|| format!("`with:` is the spec, a mapping ({})", KEYS.join(", ")))?;
    if m.get("output").is_none_or(|v| v.is_null() || v.as_str().is_some_and(|s| s.trim().is_empty())) {
        return Err("`output` is required: where the records land, a path or a URL (.ndjson or .jsonl)".into());
    }
    let mut doc = serde_yaml::Mapping::new();
    for (k, v) in m {
        if !yaml_holds(v) {
            doc.insert(k.clone(), v.clone());
            continue;
        }
        match k.as_str() {
            Some("url") => {
                doc.insert(k.clone(), Yaml::String(format!("https://{}.invalid/", MARK.trim_matches('_'))));
            }
            Some("params" | "headers" | "records" | "output") => {
                doc.insert(k.clone(), marked(v));
            }
            Some("auth") => {
                doc.insert(k.clone(), auth_stood_in(v)?);
            }
            Some("paginate") => {
                doc.insert(k.clone(), paginate_stood_in(v)?);
            }
            // Set aside: the step checks it, filled in.
            Some(known) if KEYS.contains(&known) => {}
            // Not a key the spec has, placeholder or not.
            _ => {
                doc.insert(k.clone(), v.clone());
            }
        }
    }
    Spec::from_yaml(&Yaml::Mapping(doc)).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spec_reads_with_every_pagination() {
        let s = Spec::parse(
            "url: https://api.example.com/v1/orders\nparams: { since: '2026-11-18', per_page: 100 }\n\
             auth: { bearer: SHOP_API_TOKEN }\nrecords: data.orders\npaginate: { cursor: { from: meta.next, param: cursor } }\n\
             output: s3://lake/raw/orders.ndjson\n",
        )
        .unwrap();
        assert_eq!(s.params, [("since".to_string(), "2026-11-18".to_string()), ("per_page".to_string(), "100".to_string())]);
        assert_eq!(s.auth, Auth::Bearer { var: "SHOP_API_TOKEN".into() });
        assert_eq!(s.records, Path(vec!["data".into(), "orders".into()]));
        assert_eq!(s.paginate, Paginate::Cursor { from: Path::parse("meta.next"), param: "cursor".into() });
        assert_eq!((s.max_pages, s.retries, s.timeout_secs), (DEFAULT_MAX_PAGES, DEFAULT_RETRIES, DEFAULT_TIMEOUT_SECS));
        let p = |y: &str| Spec::parse(&format!("url: https://x.io\npaginate: {y}\n")).map(|s| s.paginate);
        assert_eq!(p("{ page: { param: p } }").unwrap(), Paginate::Page { param: "p".into(), start: 1 });
        assert_eq!(
            p("{ offset: { param: offset, size_param: limit, size: 50 } }").unwrap(),
            Paginate::Offset { param: "offset".into(), page_size: Some(("limit".into(), 50)) }
        );
        assert_eq!(p("{ offset: { param: skip } }").unwrap(), Paginate::Offset { param: "skip".into(), page_size: None });
        assert_eq!(p("{ next_url: links.next }").unwrap(), Paginate::NextUrl(Path::parse("links.next")));
        assert_eq!(p("{ link: true }").unwrap(), Paginate::Link);
        let h = Spec::parse("url: https://x.io\nauth: { header: X-Api-Key, value_from: KEY }\n").unwrap();
        assert_eq!(h.auth, Auth::Header { name: "X-Api-Key".into(), var: "KEY".into() });
    }

    #[test]
    fn a_spec_refuses_what_it_cannot_mean() {
        let e = |y: &str| Spec::parse(y).unwrap_err();
        assert!(e("url: https://x.io\npagniate: { link: true }\n").contains("unknown key \"pagniate\""));
        assert!(e("records: data\n").contains("`url` is required"));
        assert!(e("url: ftp://x.io\n").contains("http"));
        let creds = e("url: 'https://ada:s3cret@api.x.io/v1'\n");
        assert!(creds.contains("carries a user or a password") && !creds.contains("s3cret"), "{creds}");
        assert!(Spec::parse("url: 'https://api.x.io/v1?email=a@b.io'\n").is_ok(), "an @ in the query is not a user");
        assert!(e("url: https://x.io\nauth: { bearer: 'sk-live-123abc' }\n").contains("not the credential itself"));
        for token in ["abc123token", "ghp_abcdEFGH1234", concat!("AKIA", "IOSFODNN7EXAMPLE"), "Bearer X", "shop_api_token"] {
            let err = e(&format!("url: https://x.io\nauth: {{ bearer: '{token}' }}\n"));
            assert!(err.contains("not the credential itself") && !err.contains(token), "{token}: {err}");
        }
        assert!(Spec::parse("url: https://x.io\nauth: { bearer: SHOP_API_TOKEN_2 }\n").is_ok());
        assert!(e("url: https://x.io\nheaders: { Authorization: Bearer abc }\n").contains("goes in `auth`"));
        for name in ["Proxy-Authorization", "Cookie", "X-Api-Key", "X-APIKEY", "X-Auth-Token", "Client-Secret", "X-Password"] {
            assert!(e(&format!("url: https://x.io\nheaders: {{ {name}: abc }}\n")).contains("goes in `auth`"), "{name}");
        }
        assert!(Spec::parse("url: https://x.io\nheaders: { Accept: application/json, X-GitHub-Api-Version: '2022-11-28' }\n").is_ok());
        assert!(e("url: https://x.io\npaginate: { page: { param: p, size: 3 } }\n").contains("has no \"size\""));
        assert!(e("url: https://x.io\npaginate: { offset: { param: o, size_param: limit } }\n").contains("needs `size`"));
        assert!(e("url: https://x.io\npaginate: { offset: { param: o, size: 50 } }\n").contains("sent as `size_param`"));
        assert!(e("url: https://x.io\npaginate: { offset: { param: o, size_param: limit, size: 0 } }\n").contains("at least 1"));
        assert!(e("url: https://x.io\npaginate: { offset: { param: o, size_param: o, size: 5 } }\n").contains("two parameters"));
        assert!(e("url: https://x.io\npaginate: { page: { param: p }, link: true }\n").contains("one of"));
        assert!(e("url: https://x.io\nmax_pages: 0\n").contains("at least 1"));
        // A number filled in from a parameter arrives as text.
        assert_eq!(Spec::parse("url: https://x.io\nmax_pages: '500'\n").unwrap().max_pages, 500);
        assert!(e("url: https://x.io\nmax_pages: 'many'\n").contains("whole number"));
        assert!(e("url: https://x.io\nparams: { version: 1.10 }\n").contains("quote it"));
        assert!(e("url: https://x.io\nheaders: { X-Api-Version: 2.0 }\n").contains("quote it"));
        let quoted = Spec::parse("url: https://x.io\nparams: { version: '1.10', per_page: 100 }\n").unwrap();
        assert_eq!(quoted.params, [("version".to_string(), "1.10".to_string()), ("per_page".to_string(), "100".to_string())]);
        assert!(e("url: https://x.io\ntimeout_secs: 0\n").contains("timeout_secs is at least 1"));
        assert!(e("url: https://x.io\nheaders: { 'Bad Name': x }\n").contains("not a header name"));
        assert!(e("url: https://x.io\nheaders: { X-V: \"a\\nb\" }\n").contains("not one a header can carry"));
        assert!(e("url: https://x.io\nauth: { header: 'X Key', value_from: K }\n").contains("not a header name"));
    }

    #[test]
    fn a_step_task_s_spec_needs_its_output_and_waits_for_its_placeholders() {
        let y = |s: &str| serde_yaml::from_str::<Yaml>(s).unwrap();
        assert!(check(&y("url: https://x.io\noutput: s3://lake/r.ndjson\n")).is_ok());
        assert!(check(&y("url: https://x.io\n")).unwrap_err().contains("`output` is required"));
        assert!(check(&y("url: https://x.io\noutput: ''\n")).unwrap_err().contains("`output` is required"));
        assert!(check(&y("- url\n")).unwrap_err().contains("a mapping"));
        // Filled in later: each placeholder excuses its own field.
        let ok = "url: '{{ api }}'\nparams: { day: '{{ ds }}' }\nauth: { bearer: '{{ token_var }}' }\n\
                  paginate: { page: { param: p, start: '{{ first }}' } }\nmax_pages: '{{ pages }}'\n\
                  output: '{{ lake }}/raw/r.ndjson'\n";
        assert!(check(&y(ok)).is_ok(), "{:?}", check(&y(ok)));
        // …and only its own: a typo, a credential header or a bad field beside
        // one is still refused.
        let e = check(&y("url: '{{ api }}'\npagniate: { link: true }\noutput: o.ndjson\n")).unwrap_err();
        assert!(e.contains("unknown key \"pagniate\""), "{e}");
        let e = check(&y("url: '{{ api }}'\nheaders: { Authorization: '{{ token }}' }\noutput: o.ndjson\n")).unwrap_err();
        assert!(e.contains("goes in `auth`"), "{e}");
        let e = check(&y("url: '{{ api }}'\nmax_pages: 0\noutput: o.ndjson\n")).unwrap_err();
        assert!(e.contains("max_pages is at least 1"), "{e}");
        let e = check(&y("url: 'ftp://{{ host }}/x'\noutput: o.ndjson\n"));
        assert!(e.is_ok(), "a url holding a placeholder is checked once it is filled: {e:?}");
        let e = check(&y("url: https://x.io\nmax_pages: '{{ n }}'\nretries: lots\noutput: o.ndjson\n")).unwrap_err();
        assert!(e.contains("retries is a whole number"), "{e}");
        // A placeholder in `auth` or `paginate` excuses its own field, not its
        // siblings: each is still checked as written.
        let base = "url: https://x.io\noutput: o.ndjson\n";
        let e = check(&y(&format!("{base}paginate: {{ offset: {{ param: '{{{{ p }}}}', size_param: limit, size: 0 }} }}\n")))
            .unwrap_err();
        assert!(e.contains("paginate.offset.size is at least 1"), "{e}");
        let e = check(&y(&format!("{base}paginate: {{ page: {{ param: '{{{{ p }}}}', size: 3 }} }}\n"))).unwrap_err();
        assert!(e.contains("has no \"size\""), "{e}");
        assert!(check(&y(&format!("{base}paginate: {{ offset: {{ param: o, size_param: limit, size: '{{{{ n }}}}' }} }}\n"))).is_ok());
        assert!(check(&y(&format!("{base}paginate: {{ link: '{{{{ follow }}}}' }}\n"))).is_ok());
        assert!(check(&y(&format!("{base}paginate: {{ cursor: {{ from: '{{{{ path }}}}', param: c }} }}\n"))).is_ok());
        // The whole form, or its key, a placeholder: filled in as text, never as
        // the form, so refused now rather than on every run.
        let e = check(&y(&format!("{base}paginate: '{{{{ paging }}}}'\n"))).unwrap_err();
        assert!(e.contains("cannot stand for the whole of `paginate`"), "{e}");
        let e = check(&y(&format!("{base}paginate: {{ '{{{{ kind }}}}': {{ param: p }} }}\n"))).unwrap_err();
        assert!(e.contains("a placeholder in a key is never filled in"), "{e}");
        let e = check(&y(&format!("{base}auth: '{{{{ auth }}}}'\n"))).unwrap_err();
        assert!(e.contains("cannot stand for the whole of `auth`"), "{e}");
        let e = check(&y(&format!("{base}auth: {{ '{{{{ kind }}}}': TOKEN }}\n"))).unwrap_err();
        assert!(e.contains("a placeholder in a key is never filled in"), "{e}");
        // A flag filled in from a parameter arrives as text, and is read.
        let s = Spec::parse("url: https://x.io\npaginate: { link: 'true' }\nallow_plain_http: ' false '\n").unwrap();
        assert_eq!((s.paginate, s.allow_plain_http), (Paginate::Link, false));
        assert!(Spec::parse("url: https://x.io\nallow_plain_http: yes\n").unwrap_err().contains("true or false"));
        // Two forms are refused, a placeholder in one of them or not.
        let e = check(&y(&format!("{base}paginate: {{ page: {{ param: '{{{{ p }}}}' }}, link: true }}\n"))).unwrap_err();
        assert!(e.contains("paginate is one of"), "{e}");
        // Two placeholders are two values; one written twice is one.
        let two = format!("{base}paginate: {{ offset: {{ param: '{{{{ a }}}}', size_param: '{{{{ b }}}}', size: 5 }} }}\n");
        assert!(check(&y(&two)).is_ok(), "{:?}", check(&y(&two)));
        let one = format!("{base}paginate: {{ offset: {{ param: '{{{{ a }}}}', size_param: '{{{{ a }}}}', size: 5 }} }}\n");
        assert!(check(&y(&one)).unwrap_err().contains("two parameters"));
        let e = check(&y(&format!("{base}auth: {{ header: 'Bad Name', value_from: '{{{{ var }}}}' }}\n"))).unwrap_err();
        assert!(e.contains("not a header name"), "{e}");
        assert!(check(&y(&format!("{base}auth: {{ header: X-Api-Key, value_from: '{{{{ var }}}}' }}\n"))).is_ok());
        let e = check(&y(&format!("{base}auth: {{ bearer: '{{{{ var }}}}', header: X }}\n"))).unwrap_err();
        assert!(e.contains("auth is { bearer: VAR }"), "{e}");
        // An unknown key holding a placeholder is still unknown.
        let e = check(&y("url: https://x.io\nmax_page: '{{ n }}'\noutput: o.ndjson\n")).unwrap_err();
        assert!(e.contains("unknown key \"max_page\""), "{e}");
    }
}
