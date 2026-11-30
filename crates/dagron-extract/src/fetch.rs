//! `step: file-fetch`: a file drop (a partner's SFTP server, an HTTPS
//! download) copied byte for byte into the landing location, where the clean
//! step reads it.
//!
//! ```yaml
//! - name: fetch_partner
//!   step: file-fetch
//!   env:
//!     - { name: PARTNER_SFTP_KEY, value_from: { secret: PARTNER_SFTP_KEY } }
//!   with:
//!     source: sftp://dagron@sftp.partner.example/outbox/orders_{{ ds }}.csv
//!     auth: { private_key: PARTNER_SFTP_KEY }        # or { password: VAR }
//!     host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAA…  # the server's, pinned
//!     output: s3://lake/raw/partner/orders/ds={{ ds }}/orders.csv
//! ```
//!
//! **Sources**: `sftp://user@host[:port]/path`, `ftps://user@host[:port]/path`
//! (FTP over TLS, explicit: `AUTH TLS`), and `https://` (or `http://`). Plain
//! `ftp://` is refused: it sends the password in the clear.
//!
//! **Several files**: a `*` or `?` in an sftp or ftps path's last part
//! (`/outbox/orders_{{ ds }}_*.csv`), as the clean step reads a pattern, fetches
//! every file it matches, up to `max_files`; `output` is then where they land,
//! ending in `/`, each under its own name. `max_bytes` caps them all together.
//!
//! **SFTP trusts one host key**, the one `host_key` pins: the server's public
//! key as `ssh-keyscan` or its `.pub` file prints it (type, then base64). No
//! key is trusted on first sight, and a server that presents another is
//! refused, so a spoofed server never receives the credential. The credential
//! is a variable the task is given from a secret: a private key (OpenSSH
//! format, unencrypted: the secret store is what protects it) or a password.
//!
//! **FTPS** and **HTTPS** are verified by the server's certificate: against the
//! system's roots, or against `ca_cert` alone where it pins one (a partner's
//! own CA, or a self-signed certificate). FTPS takes a password; HTTPS's
//! `auth` sends a bearer token or an API key header from a variable, as
//! `http-extract` does, and a credential goes over plain `http://` only to
//! this machine or where `allow_plain_http` says the network is trusted.
//!
//! The files land as they were sent, each whole, up to `max_bytes` for them
//! all (10 GiB unless said), past which the run fails and lands nothing. Every
//! file is fetched before any lands, so a source that fails lands none; an
//! output that fails, or a stop, partway through landing several leaves those
//! landed before it, which the step names.

use serde_yaml::Value as Yaml;

use crate::http::{flag, held_form, marked, number, text, var_name, yaml_holds, VAR_STAND_IN};

/// The keys `with:` takes.
pub const KEYS: &[&str] = &[
    "source",
    "auth",
    "host_key",
    "ca_cert",
    "output",
    "max_bytes",
    "max_files",
    "timeout_secs",
    "allow_plain_http",
];

/// The variables the step reads its spec from when it is not a step task:
/// refused beside `with:`. The credential is not among them: it is the
/// variable `auth` names, from a secret.
pub const ENV: &[&str] = &["FETCH_SPEC", "FETCH_SPEC_FILE"];

pub const DEFAULT_MAX_BYTES: u64 = 10 << 30;
pub const DEFAULT_TIMEOUT_SECS: u64 = 30;
/// The most files a wildcard source fetches unless `max_files` says: past it
/// the run fails, rather than land a directory nobody meant.
pub const DEFAULT_MAX_FILES: u64 = 1000;

/// The host key types `host_key` may name, as OpenSSH writes them.
pub const HOST_KEY_TYPES: &[&str] =
    &["ssh-ed25519", "ecdsa-sha2-nistp256", "ecdsa-sha2-nistp384", "ecdsa-sha2-nistp521", "ssh-rsa"];

/// Where the file is.
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    /// `https://…` or `http://…`, fetched with a GET.
    Https { url: String },
    /// `sftp://user@host[:port]/path`.
    Sftp { user: String, host: String, port: u16, path: String },
    /// `ftps://user@host[:port]/path`: FTP over TLS, explicit (`AUTH TLS` on
    /// the control connection, `PROT P` on each data connection).
    Ftps { user: String, host: String, port: u16, path: String },
}

impl Source {
    /// The path on the server, for sftp and ftps.
    pub fn path(&self) -> Option<&str> {
        match self {
            Source::Sftp { path, .. } | Source::Ftps { path, .. } => Some(path),
            Source::Https { .. } => None,
        }
    }

    /// `(directory, pattern)` where the path's last part holds a wildcard
    /// (`*`, `?`): the files beside it whose names it matches.
    pub fn wildcard(&self) -> Option<(&str, &str)> {
        let path = self.path()?;
        let (dir, name) = path.rsplit_once('/')?;
        has_wildcard(name).then_some((if dir.is_empty() { "/" } else { dir }, name))
    }
}

/// Whether a name holds a wildcard, as the clean step reads one.
pub fn has_wildcard(name: &str) -> bool {
    name.contains(['*', '?'])
}

/// Whether `name` is one `pattern` matches: `*` any run of characters, `?`
/// one, by the clean step's own matcher (`dagron_recipe::glob`), so what
/// lands is what its pattern input reads back; and a name starting with `.`
/// only by a pattern that does too (as `sftp` and a shell glob do: an upload
/// in progress is often one).
pub fn matches(pattern: &str, name: &str) -> bool {
    (!name.starts_with('.') || pattern.starts_with('.')) && dagron_recipe::glob(pattern, name)
}

/// How the step proves who it is, from a variable the task is given.
#[derive(Debug, Clone, PartialEq)]
pub enum Auth {
    None,
    /// HTTPS: `Authorization: Bearer $VAR`.
    Bearer { var: String },
    /// HTTPS: `NAME: $VAR`.
    Header { name: String, var: String },
    /// SFTP or FTPS: the user's password.
    Password { var: String },
    /// SFTP: the user's private key, in OpenSSH format.
    PrivateKey { var: String },
}

/// A server's public key, as `ssh-keyscan` prints it.
#[derive(Debug, Clone, PartialEq)]
pub struct HostKey {
    pub kind: String,
    pub base64: String,
}

/// The fetch, as its spec says it.
#[derive(Debug, Clone, PartialEq)]
pub struct Spec {
    pub source: Source,
    pub auth: Auth,
    pub host_key: Option<HostKey>,
    /// FTPS, HTTPS: the certificates (PEM) trusted instead of the system's roots.
    pub ca_cert: Option<String>,
    pub output: String,
    pub max_bytes: u64,
    /// A wildcard source: the most files it fetches.
    pub max_files: u64,
    pub timeout_secs: u64,
    pub allow_plain_http: bool,
}

impl Spec {
    /// Whether `output` is where files land, each under its own name (it ends
    /// in `/`), rather than the one file's own location.
    pub fn lands_under(&self) -> bool {
        self.output.trim_end().ends_with('/')
    }
}

/// The spec's fields, each checked on its own; [`assemble`] checks them
/// against the source.
struct Parts {
    source: String,
    auth: Auth,
    host_key: Option<HostKey>,
    ca_cert: Option<String>,
    output: String,
    max_bytes: u64,
    max_files: Option<u64>,
    timeout_secs: u64,
    allow_plain_http: Option<bool>,
}

impl Spec {
    /// Read a spec from its YAML (`FETCH_SPEC`).
    pub fn parse(text_: &str) -> Result<Spec, String> {
        let doc: Yaml = serde_yaml::from_str(text_).map_err(|e| format!("the spec is not YAML: {e}"))?;
        Spec::from_yaml(&doc)
    }

    /// Read a spec from a YAML value: a step task's `with:`, or the text read.
    pub fn from_yaml(doc: &Yaml) -> Result<Spec, String> {
        let p = parts(doc)?;
        let source = parse_source(&p.source)?;
        assemble(p, source)
    }
}

fn parts(doc: &Yaml) -> Result<Parts, String> {
    let m = doc.as_mapping().ok_or_else(|| format!("the spec is a mapping ({})", KEYS.join(", ")))?;
    for k in m.keys() {
        let k = k.as_str().unwrap_or("");
        if !KEYS.contains(&k) {
            return Err(format!("unknown key {k:?} ({})", KEYS.join(", ")));
        }
    }
    let get = |k: &str| m.get(k).filter(|v| !v.is_null());
    let source = text(get("source").ok_or("`source` is required: sftp://, ftps://user@host/path, or https://…")?, "source")?;
    let output = text(get("output").ok_or("`output` is required: where the file lands, a path or a URL")?, "output")?;
    if output.trim().is_empty() {
        return Err("`output` is required: where the file lands, a path or a URL".into());
    }
    let auth = match get("auth") {
        None => Auth::None,
        Some(Yaml::Mapping(a)) if a.len() == 1 => {
            let (k, v) = a.iter().next().expect("one");
            match k.as_str() {
                Some("bearer") => Auth::Bearer { var: var_name(v, "auth.bearer")? },
                Some("password") => Auth::Password { var: var_name(v, "auth.password")? },
                Some("private_key") => Auth::PrivateKey { var: var_name(v, "auth.private_key")? },
                _ => return Err(format!("auth is {AUTH_FORMS}")),
            }
        }
        Some(Yaml::Mapping(a)) => {
            let name = a.get("header").map(|v| text(v, "auth.header")).transpose()?;
            let var = a.get("value_from").map(|v| var_name(v, "auth.value_from")).transpose()?;
            match (name, var, a.len()) {
                (Some(name), Some(var), 2) => {
                    ::http::header::HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| format!("auth.header: {name:?} is not a header name"))?;
                    Auth::Header { name, var }
                }
                _ => return Err(format!("auth is {AUTH_FORMS}")),
            }
        }
        Some(_) => return Err(format!("auth is {AUTH_FORMS}")),
    };
    let host_key = get("host_key").map(|v| text(v, "host_key").and_then(|t| parse_host_key(&t))).transpose()?;
    let ca_cert = get("ca_cert").map(|v| text(v, "ca_cert").and_then(|t| parse_ca_cert(&t))).transpose()?;
    let num = |k: &str, d: u64| get(k).map(|v| number(v, k)).transpose().map(|v| v.unwrap_or(d));
    let max_bytes = num("max_bytes", DEFAULT_MAX_BYTES)?;
    let timeout_secs = num("timeout_secs", DEFAULT_TIMEOUT_SECS)?;
    if max_bytes == 0 {
        return Err("max_bytes is at least 1".into());
    }
    if timeout_secs == 0 {
        return Err("timeout_secs is at least 1".into());
    }
    let max_files = get("max_files").map(|v| number(v, "max_files")).transpose()?;
    if max_files == Some(0) {
        return Err("max_files is at least 1".into());
    }
    let allow_plain_http = get("allow_plain_http").map(|v| flag(v, "allow_plain_http")).transpose()?;
    Ok(Parts { source, auth, host_key, ca_cert, output, max_bytes, max_files, timeout_secs, allow_plain_http })
}

/// The forms `auth` takes.
const AUTH_FORMS: &str = "{ private_key: VAR } or { password: VAR } for sftp, { password: VAR } for ftps, \
                          { bearer: VAR } or { header: NAME, value_from: VAR } for https";

/// `ca_cert`: one certificate or more, PEM, as a partner hands its CA's (or
/// its server's own, self-signed). Public: a private key is refused, as no
/// key goes in a spec. The step reads the certificates; this checks the shape.
fn parse_ca_cert(t: &str) -> Result<String, String> {
    if t.contains("PRIVATE KEY") {
        return Err("ca_cert holds a private key: it is the server's certificate, or its CA's, which is public; \
                    a key never goes in the spec"
            .into());
    }
    let (begins, ends) = (t.matches("-----BEGIN CERTIFICATE-----").count(), t.matches("-----END CERTIFICATE-----").count());
    if begins == 0 || begins != ends {
        return Err("ca_cert is a certificate in PEM (-----BEGIN CERTIFICATE----- … -----END CERTIFICATE-----): \
                    the server's own, self-signed, or its CA's"
            .into());
    }
    Ok(t.trim().to_string())
}

/// `host_key`: `TYPE BASE64 [comment]`, as `ssh-keyscan` or a `.pub` file
/// prints a public key.
fn parse_host_key(t: &str) -> Result<HostKey, String> {
    let refused = || {
        format!(
            "host_key is the server's public key as `ssh-keyscan -t ed25519 HOST` prints it, after the host: \
             TYPE BASE64 ({}). A fingerprint (SHA256:…) is what to compare it with, out of band, not what to give",
            HOST_KEY_TYPES.join(", ")
        )
    };
    let mut words = t.split_whitespace();
    let (Some(kind), Some(b64)) = (words.next(), words.next()) else { return Err(refused()) };
    let b64_ok = b64.len() >= 20
        && b64.len() % 4 == 0
        && b64.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='));
    if !HOST_KEY_TYPES.contains(&kind) || !b64_ok {
        return Err(refused());
    }
    Ok(HostKey { kind: kind.to_string(), base64: b64.to_string() })
}

/// The source URL, read: `https://…`, `http://…`, `sftp://user@host[:port]/path`
/// or `ftps://user@host[:port]/path`.
pub fn parse_source(s: &str) -> Result<Source, String> {
    let s = s.trim();
    let Some((scheme, rest)) = s.split_once("://") else {
        return Err("source is a URL: sftp:// or ftps://user@host/path, or https://…".into());
    };
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    match scheme.to_ascii_lowercase().as_str() {
        "https" | "http" => {
            // A credential in the URL would be in the spec, and in every
            // message that shows the URL.
            if authority.contains('@') {
                return Err("source carries a user or a password: the credential goes in `auth`, from a variable".into());
            }
            if authority.is_empty() {
                return Err("source names no host".into());
            }
            // Read as the step's client reads it, so what is saved can be fetched.
            let parsed = url::Url::parse(s).map_err(|e| format!("source is not a URL the step can fetch: {e}"))?;
            if parsed.host_str().is_none_or(str::is_empty) {
                return Err("source names no host".into());
            }
            Ok(Source::Https { url: s.to_string() })
        }
        "sftp" => {
            let (user, host, port, path) = remote("sftp", authority, &rest[authority.len()..], 22)?;
            Ok(Source::Sftp { user, host, port, path })
        }
        "ftps" => {
            let (user, host, port, path) = remote("ftps", authority, &rest[authority.len()..], 21)?;
            Ok(Source::Ftps { user, host, port, path })
        }
        "ftp" => Err("source: ftp:// sends the password in the clear: use ftps://, FTP over TLS".into()),
        other => Err(format!("source: {other}:// is not a scheme the step fetches from (sftp, ftps, https)")),
    }
}

/// An sftp or ftps source's user, host, port and path. Each reaches a client
/// as an argument (`sftp`) or a command line (FTP's `USER`, `RETR`): nothing
/// in them may read as an option or break a line.
fn remote(scheme: &str, authority: &str, path: &str, default_port: u16) -> Result<(String, String, u16, String), String> {
    let Some((user, hostport)) = authority.rsplit_once('@') else {
        return Err(format!("source names no user: {scheme}://user@host/path"));
    };
    if user.contains(':') {
        return Err("source carries a password: it goes in `auth: { password: VAR }`, from a variable".into());
    }
    if user.is_empty() {
        return Err(format!("source names no user: {scheme}://user@host/path"));
    }
    let (host, port) = match hostport.strip_prefix('[') {
        // `[::1]:2222`
        Some(v6) => {
            let (h, after) = v6.split_once(']').ok_or("source: an IPv6 host is closed with ]")?;
            if !after.is_empty() && !after.starts_with(':') {
                return Err(format!("source: {after:?} after the host is not a port (:2222)"));
            }
            (h, after.strip_prefix(':'))
        }
        None => match hostport.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (hostport, None),
        },
    };
    if host.is_empty() {
        return Err("source names no host".into());
    }
    // Both reach `sftp` as an argument, or FTP as a command: nothing in
    // them may read as an option (`-oProxyCommand=…`) or break out of it.
    let user_ok = !user.starts_with('-')
        && user.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '@' | '+'));
    if !user_ok {
        return Err("source: the user is letters, digits and . _ - @ +, and does not start with -".into());
    }
    let host_ok = !host.starts_with('-')
        && host.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '%'));
    if !host_ok {
        return Err("source: the host is a name or an address, and does not start with -".into());
    }
    let port = match port {
        None => default_port,
        Some(p) => p.parse::<u16>().ok().filter(|p| *p > 0).ok_or_else(|| format!("source: port {p:?} is not a port"))?,
    };
    if !path.starts_with('/') || path.len() < 2 || path.ends_with('/') {
        return Err(format!("source names a file, or files: {scheme}://user@host/dir/file.csv (or /dir/*.csv)"));
    }
    // Written into an sftp batch or an FTP command: no quote, no
    // backslash, no line break or other control character. `*` and `?`
    // are a wildcard; `[` and `]` are not one the clean step reads.
    if let Some(c) = path.chars().find(|c| matches!(c, '[' | ']' | '"' | '\\') || c.is_control()) {
        return Err(format!("source path holds {c:?}: a file is named as it is, or matched with * and ?"));
    }
    let dir = &path[..path.rfind('/').unwrap_or(0)];
    if has_wildcard(dir) {
        return Err("source: a wildcard may stand only in the file's name, the path's last part \
                    (/outbox/orders_*.csv, not /outbox/*/orders.csv)"
            .into());
    }
    Ok((user.to_string(), host.to_string(), port, path.to_string()))
}

/// Whether a URL's host is this machine: `localhost`, or a loopback address.
pub fn loopback(url: &str) -> bool {
    let rest = url.split_once("://").map_or("", |(_, r)| r);
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let host = match authority.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => authority.split(':').next().unwrap_or(""),
    };
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The fields checked against the source: which `auth`, `host_key` and
/// `ca_cert` it takes, plain http, and where several files land.
fn assemble(p: Parts, source: Source) -> Result<Spec, String> {
    let lands_under = p.output.trim_end().ends_with('/');
    if source.wildcard().is_some() && !lands_under {
        return Err("a source with a wildcard fetches every file it matches: `output` is where they land, \
                    ending in / (s3://lake/raw/partner/ds=…/), each under its own name"
            .into());
    }
    if p.max_files.is_some() && source.wildcard().is_none() {
        return Err("max_files is for a source with a wildcard (/outbox/orders_*.csv)".into());
    }
    if p.ca_cert.is_some() && matches!(source, Source::Sftp { .. }) {
        return Err("ca_cert is for ftps and https; an sftp server is trusted by its pinned `host_key`".into());
    }
    if p.allow_plain_http.is_some() && !matches!(source, Source::Https { .. }) {
        return Err("allow_plain_http is for an http:// source".into());
    }
    match &source {
        Source::Sftp { .. } => {
            match p.auth {
                Auth::Password { .. } | Auth::PrivateKey { .. } => {}
                Auth::None => {
                    return Err("an sftp:// source needs `auth`: { private_key: VAR } or { password: VAR }".into())
                }
                _ => return Err("auth.bearer and auth.header are for https; sftp takes private_key or password".into()),
            }
            if p.host_key.is_none() {
                return Err(
                    "an sftp:// source needs `host_key`: the server's public key, pinned (ssh-keyscan -t ed25519 HOST, \
                     its fingerprint checked with the partner): no key is trusted on first sight"
                        .into(),
                );
            }
        }
        Source::Ftps { .. } => {
            if !matches!(p.auth, Auth::Password { .. }) {
                return Err("an ftps:// source needs `auth: { password: VAR }`, the user's password from a variable".into());
            }
            if p.host_key.is_some() {
                return Err("host_key is for an sftp:// source: ftps is verified by its certificate (`ca_cert` pins one)".into());
            }
        }
        Source::Https { url } => {
            if lands_under {
                return Err("an https source is one file: `output` names where it lands (…/orders.csv), \
                            not a directory. https has no listing to match a wildcard in: a `*` in its URL \
                            is the URL's own character (sftp:// and ftps:// fetch every file a `*` matches)"
                    .into());
            }
            if matches!(p.auth, Auth::Password { .. } | Auth::PrivateKey { .. }) {
                return Err("auth.private_key and auth.password are for sftp and ftps; https takes bearer or header".into());
            }
            if p.host_key.is_some() {
                return Err("host_key is for an sftp:// source: https is verified by its certificate".into());
            }
            let plain = url.to_ascii_lowercase().starts_with("http://");
            if plain && p.auth != Auth::None && !loopback(url) && p.allow_plain_http != Some(true) {
                return Err(
                    "source is plain http, which would send the credential unencrypted: use https, or set \
                     `allow_plain_http: true` if the network is trusted"
                        .into(),
                );
            }
        }
    }
    Ok(Spec {
        source,
        auth: p.auth,
        host_key: p.host_key,
        ca_cert: p.ca_cert,
        output: p.output,
        max_bytes: p.max_bytes,
        max_files: p.max_files.unwrap_or(DEFAULT_MAX_FILES),
        timeout_secs: p.timeout_secs,
        allow_plain_http: p.allow_plain_http.unwrap_or(false),
    })
}

/// A host key of the right shape, standing in for a placeholder.
const HOST_KEY_STAND_IN: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGRhZ3Jvbi1wbGFjZWhvbGRlci1ob3N0LWtleS0wMDA=";

/// Check a `step: file-fetch` task's `with:` before the task exists, as the
/// step reads it. A field still holding a `{{ … }}` placeholder is checked
/// once it is filled, and only that field is excused: it is stood in for by a
/// value of its shape (a variable's name, a host key, plain text in a URL),
/// and a source whose scheme the placeholder decides leaves the checks that
/// depend on it (which `auth`, a `host_key`) to the step. A placeholder that
/// is the whole of `auth`, or one of its keys, is refused: dagron fills it in
/// as text, never as the mapping `auth` is.
pub fn check(with: &Yaml) -> Result<(), String> {
    let m = with.as_mapping().ok_or_else(|| format!("`with:` is the spec, a mapping ({})", KEYS.join(", ")))?;
    let mut doc = serde_yaml::Mapping::new();
    let mut source_held = false;
    // `output: "{{ landing }}"`: whether it ends in `/` is the placeholder's to say.
    let output_end_held = m.get("output").and_then(Yaml::as_str).is_some_and(|o| o.trim_end().ends_with("}}"));
    for (k, v) in m {
        if !yaml_holds(v) {
            doc.insert(k.clone(), v.clone());
            continue;
        }
        match k.as_str() {
            Some("source") => {
                source_held = true;
                doc.insert(k.clone(), marked(v));
            }
            Some("output") => {
                doc.insert(k.clone(), marked(v));
            }
            Some("host_key") => {
                doc.insert(k.clone(), Yaml::String(HOST_KEY_STAND_IN.into()));
            }
            Some("auth") => {
                let stood: serde_yaml::Mapping = held_form(v, "auth", AUTH_FORMS)?
                    .iter()
                    .map(|(k, x)| {
                        let x = match (k.as_str(), yaml_holds(x)) {
                            (_, false) => x.clone(),
                            (Some("header"), true) => marked(x),
                            (_, true) => Yaml::String(VAR_STAND_IN.into()),
                        };
                        (k.clone(), x)
                    })
                    .collect();
                doc.insert(k.clone(), Yaml::Mapping(stood));
            }
            // A number or a flag holding one: the step checks it, filled in.
            Some(known) if KEYS.contains(&known) => {}
            _ => {
                doc.insert(k.clone(), v.clone());
            }
        }
    }
    let doc = Yaml::Mapping(doc);
    let mut p = parts(&doc)?;
    if source_held {
        p.source = port_stood_in(&p.source);
    }
    // An output whose end a placeholder decides is taken as the source needs
    // it: where several files land, for a wildcard.
    let fit = |mut p: Parts, source: &Source| {
        if output_end_held && source.wildcard().is_some() && !p.output.ends_with('/') {
            p.output.push('/');
        }
        p
    };
    match parse_source(&p.source) {
        Ok(source) => assemble(fit(p, &source), source).map(|_| ()),
        // A placeholder may be what is wrong (`sftp://{{ authority }}/f`): the
        // source itself is checked once it is filled. What its scheme alone
        // decides is checked now, where the scheme is written out: an sftp
        // source still needs `auth` and a `host_key`.
        Err(_) if source_held && placeholder_may_fix(&p.source) => {
            let scheme = p.source.split_once("://").map(|(s, _)| s.to_ascii_lowercase());
            // The written name's wildcard kept: it decides where files land.
            let path = if p.source.rsplit('/').next().is_some_and(has_wildcard) { "/f*" } else { "/f" }.to_string();
            let (user, host) = ("u".to_string(), "h".to_string());
            let stand_in = match scheme.as_deref() {
                Some("sftp") => Source::Sftp { user, host, port: 22, path },
                Some("ftps") => Source::Ftps { user, host, port: 21, path },
                Some("https") => Source::Https { url: "https://h/f".into() },
                // http's own rule (a credential to a host that is not this
                // machine) needs the host, which the placeholder may be.
                _ => return Ok(()),
            };
            assemble(fit(p, &stand_in), stand_in).map(|_| ())
        }
        Err(e) => Err(e),
    }
}

/// Whether a placeholder in a source that does not parse may be what is
/// wrong: one in its scheme or its authority (`{{ src }}`, `sftp://u@{{ host }}/f`),
/// which its value may make right. One only in the path, query or fragment
/// cannot: it is marked as plain text, which is right there, so the source
/// fails as written (`https://[:::1]/orders_{{ ds }}.csv`) and filled in too.
fn placeholder_may_fix(marked: &str) -> bool {
    match marked.split_once("://") {
        None => marked.contains(crate::MARK),
        Some((scheme, rest)) => {
            let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
            scheme.contains(crate::MARK) || authority.contains(crate::MARK)
        }
    }
}

/// An sftp source whose port is a placeholder, with port 22 in its place: a
/// port any value of it is, so the rest is checked as written.
fn port_stood_in(source: &str) -> String {
    let Some((scheme, rest)) = source.split_once("://") else { return source.to_string() };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let Some((before, port)) = authority.rsplit_once(':') else { return source.to_string() };
    if !port.contains(crate::MARK) || before.ends_with('[') {
        return source.to_string();
    }
    format!("{scheme}://{before}:22{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ";

    fn spec(y: &str) -> Result<Spec, String> {
        Spec::parse(y)
    }

    #[test]
    fn an_sftp_source_is_read_with_its_pinned_key_and_credential() {
        let s = spec(&format!(
            "source: sftp://dagron@sftp.partner.example:2222/outbox/orders.csv\nauth: {{ private_key: PARTNER_KEY }}\n\
             host_key: {KEY} root@partner\noutput: s3://lake/raw/orders.csv\n"
        ))
        .unwrap();
        assert_eq!(
            s.source,
            Source::Sftp {
                user: "dagron".into(),
                host: "sftp.partner.example".into(),
                port: 2222,
                path: "/outbox/orders.csv".into()
            }
        );
        assert_eq!(s.auth, Auth::PrivateKey { var: "PARTNER_KEY".into() });
        assert_eq!(s.host_key.as_ref().unwrap().kind, "ssh-ed25519");
        assert_eq!((s.max_bytes, s.timeout_secs), (DEFAULT_MAX_BYTES, DEFAULT_TIMEOUT_SECS));
        let v6 = spec(&format!("source: 'sftp://u@[::1]:22/f.csv'\nauth: {{ password: PW }}\nhost_key: {KEY}\noutput: o.csv\n")).unwrap();
        assert!(matches!(v6.source, Source::Sftp { ref host, port: 22, .. } if host == "::1"));
        let https = spec("source: https://partner.example/drops/orders.csv\nauth: { bearer: TOKEN }\noutput: o.csv\n").unwrap();
        assert_eq!(https.source, Source::Https { url: "https://partner.example/drops/orders.csv".into() });
        assert!(spec("source: http://127.0.0.1:8080/f.csv\nauth: { bearer: TOKEN }\noutput: o.csv\n").is_ok(), "loopback");
    }

    #[test]
    fn a_spec_is_refused_where_it_could_leak_or_cannot_mean_one_file() {
        let e = |y: &str| spec(y).unwrap_err();
        let sftp = |extra: &str| format!("source: sftp://u@h/f.csv\noutput: o.csv\n{extra}");
        assert!(e(&sftp(&format!("host_key: {KEY}\n"))).contains("needs `auth`"));
        assert!(e(&sftp("auth: { password: PW }\n")).contains("needs `host_key`"));
        assert!(e(&sftp(&format!("auth: {{ bearer: T }}\nhost_key: {KEY}\n"))).contains("for https"));
        assert!(e(&sftp("auth: { password: PW }\nhost_key: 'SHA256:abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG'\n")).contains("fingerprint"));
        assert!(e(&sftp("auth: { password: 'hunter2hunter2hunter2x9' }\nhost_key: x\n")).contains("not the credential itself"));
        let creds = e("source: 'sftp://u:hunter2@h/f.csv'\noutput: o\n");
        assert!(creds.contains("carries a password") && !creds.contains("hunter2"), "{creds}");
        assert!(e("source: sftp://h/f.csv\noutput: o\n").contains("names no user"));
        assert!(e("source: sftp://u@h/out/\noutput: o\n").contains("names a file"));
        assert!(e("source: sftp://u@h/out/[ab].csv\noutput: o/\n").contains("matched with * and ?"));
        assert!(e("source: 'sftp://u@h:99999/f'\noutput: o\n").contains("not a port"));
        assert!(e("source: 'sftp://u@[::1]junk/f'\noutput: o\n").contains("is not a port"));
        assert!(e("source: ftp://u@h/f.csv\noutput: o\n").contains("in the clear"));
        // Nothing in the user or the host may reach `sftp` as an option.
        assert!(e("source: 'sftp://-oProxyCommand=touch@h/f'\noutput: o\n").contains("does not start with -"));
        assert!(e("source: 'sftp://u@-oProxyCommand=x/f'\noutput: o\n").contains("does not start with -"));
        assert!(e("source: 'sftp://u v@h/f'\noutput: o\n").contains("the user is"));
        assert!(e("source: 'sftp://u@h;id/f'\noutput: o\n").contains("the host is"));
        assert!(e("source: 'https://u:p@h/f.csv'\noutput: o\n").contains("carries a user"));
        assert!(e("source: 'https://[:::1]/orders.csv'\noutput: o\n").contains("not a URL the step can fetch"));
        assert!(e("source: https://h/f.csv\noutput: o\nauth: { password: PW }\n").contains("for sftp"));
        assert!(e(&format!("source: https://h/f.csv\noutput: o\nhost_key: {KEY}\n")).contains("certificate"));
        assert!(e("source: http://partner.example/f.csv\noutput: o\nauth: { bearer: T }\n").contains("plain http"));
        assert!(spec("source: http://partner.example/f.csv\noutput: o\nauth: { bearer: T }\nallow_plain_http: true\n").is_ok());
        assert!(spec("source: http://partner.example/f.csv\noutput: o\n").is_ok(), "no credential, no leak");
        assert!(e("source: https://h/f.csv\n").contains("`output` is required"));
        assert!(e("source: https://h/f.csv\noutput: o\nmax_bytes: 0\n").contains("at least 1"));
        assert!(e("source: https://h/f.csv\noutput: o\nsourse: x\n").contains("unknown key"));
    }

    const CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIBszCCAVmgAwIBAgIUQ0FfZGFncm9u\n-----END CERTIFICATE-----\n";

    #[test]
    fn an_ftps_source_is_read_with_its_password_and_its_certificate() {
        let s = spec(&format!(
            "source: ftps://dagron@ftp.partner.example/outbox/orders.csv\nauth: {{ password: PARTNER_FTP_PW }}\n\
             ca_cert: |\n  {}\noutput: s3://lake/raw/orders.csv\n",
            CERT.trim_end().replace('\n', "\n  ")
        ))
        .unwrap();
        assert_eq!(
            s.source,
            Source::Ftps { user: "dagron".into(), host: "ftp.partner.example".into(), port: 21, path: "/outbox/orders.csv".into() }
        );
        assert_eq!(s.auth, Auth::Password { var: "PARTNER_FTP_PW".into() });
        assert!(s.ca_cert.as_deref().is_some_and(|c| c.starts_with("-----BEGIN CERTIFICATE-----")));
        let ftps = |extra: &str| spec(&format!("source: 'ftps://u@h:2121/f.csv'\noutput: o.csv\n{extra}"));
        assert!(ftps("auth: { password: PW }\n").is_ok_and(|s| s.ca_cert.is_none() && matches!(s.source, Source::Ftps { port: 2121, .. })));
        assert!(ftps("").unwrap_err().contains("needs `auth: { password: VAR }`"));
        assert!(ftps("auth: { private_key: K }\n").unwrap_err().contains("needs `auth: { password: VAR }`"));
        assert!(ftps(&format!("auth: {{ password: PW }}\nhost_key: {KEY}\n")).unwrap_err().contains("ca_cert` pins one"));
        assert!(ftps("auth: { password: PW }\nallow_plain_http: true\n").unwrap_err().contains("for an http://"));
        // A private key is never a certificate; nor is any other text.
        let key = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----\n";
        let e = ftps(&format!("auth: {{ password: PW }}\nca_cert: '{key}'\n")).unwrap_err();
        assert!(e.contains("holds a private key") && !e.contains("MIIE"), "{e}");
        assert!(ftps("auth: { password: PW }\nca_cert: hello\n").unwrap_err().contains("PEM"));
        // A certificate pins https too, but not sftp, which pins its host key.
        assert!(spec(&format!("source: https://h/f.csv\noutput: o\nca_cert: '{CERT}'\n")).is_ok());
        let e = spec(&format!("source: sftp://u@h/f.csv\noutput: o\nauth: {{ password: PW }}\nhost_key: {KEY}\nca_cert: '{CERT}'\n"));
        assert!(e.unwrap_err().contains("pinned `host_key`"));
        // The user and the path reach an FTP command line: no line break.
        assert!(spec("source: \"ftps://u@h/f\\r\\nDELE x\"\noutput: o\nauth: { password: PW }\n").unwrap_err().contains("source path holds"));
        assert!(spec("source: 'ftps://u x@h/f'\noutput: o\nauth: { password: PW }\n").unwrap_err().contains("the user is"));
    }

    #[test]
    fn a_wildcard_fetches_every_file_it_matches_under_a_prefix() {
        let sftp = |src: &str, extra: &str| {
            spec(&format!("source: '{src}'\nauth: {{ password: PW }}\nhost_key: {KEY}\n{extra}"))
        };
        let s = sftp("sftp://u@h/outbox/orders_2026-11-19_*.csv", "output: s3://lake/raw/ds=2026-11-19/\n").unwrap();
        assert_eq!(s.source.wildcard(), Some(("/outbox", "orders_2026-11-19_*.csv")));
        assert!(s.lands_under());
        assert_eq!(s.max_files, DEFAULT_MAX_FILES);
        assert_eq!(sftp("sftp://u@h/*.csv", "output: o/\nmax_files: '20'\n").unwrap().source.wildcard(), Some(("/", "*.csv")));
        assert_eq!(sftp("sftp://u@h/*.csv", "output: o/\nmax_files: '20'\n").unwrap().max_files, 20);
        // Several files land under a prefix, never as one file.
        let e = sftp("sftp://u@h/out/*.csv", "output: s3://lake/raw/orders.csv\n").unwrap_err();
        assert!(e.contains("ending in /"), "{e}");
        // One file may land under a prefix too, by its own name; https names its file.
        assert!(sftp("sftp://u@h/out/a.csv", "output: s3://lake/raw/\n").is_ok_and(|s| s.lands_under()));
        assert!(spec("source: https://h/a.csv\noutput: s3://lake/raw/\n").unwrap_err().contains("not a directory"));
        assert!(spec("source: 'https://h/files/*.csv'\noutput: o/\n").unwrap_err().contains("no listing"));
        // A `*` is a character an https URL may hold: the file it names, fetched as named.
        assert!(spec("source: 'https://h/files/a*b.csv'\noutput: o.csv\n").is_ok());
        // In the name only, and only * and ?.
        let e = sftp("sftp://u@h/out/*/orders.csv", "output: o/\n").unwrap_err();
        assert!(e.contains("only in the file's name"), "{e}");
        assert!(sftp("sftp://u@h/out/a.csv", "output: o\nmax_files: 3\n").unwrap_err().contains("for a source with a wildcard"));
        assert!(sftp("sftp://u@h/*.csv", "output: o/\nmax_files: 0\n").unwrap_err().contains("at least 1"));
        let ftps = spec("source: 'ftps://u@h/drop/*.csv.gz'\nauth: { password: PW }\noutput: o/\n").unwrap();
        assert_eq!(ftps.source.wildcard(), Some(("/drop", "*.csv.gz")));
    }

    #[test]
    fn a_name_is_matched_as_the_clean_step_matches_one() {
        assert!(matches("orders_*.csv", "orders_2026-11-19_a.csv"));
        assert!(matches("orders_??.csv", "orders_01.csv") && !matches("orders_??.csv", "orders_1.csv"));
        assert!(matches("*", "a") && !matches("*.csv", "a.csv.gz") && matches("*.csv*", "a.csv.gz"));
        assert!(matches("ünï_*.csv", "ünï_ç.csv"));
        // A hidden file (an upload in progress, often) is matched only by name.
        assert!(!matches("*.csv", ".part.csv") && matches(".*.csv", ".part.csv"));
        // A `*` or `?` in the name is a character like any other to match.
        assert!(matches("a*b", "a*xb") && matches("a*b", "a*b") && matches("*", "*") && matches("a?c", "a*c"));
        assert!(matches("orders_*.csv", "orders_*_2.csv") && !matches("a*b", "a*x"));
    }

    #[test]
    fn a_placeholder_excuses_its_own_field_only() {
        let y = |s: &str| serde_yaml::from_str::<Yaml>(s).unwrap();
        let ok = "source: 'sftp://dagron@{{ host }}/outbox/orders_{{ ds }}.csv'\nauth: { private_key: '{{ key_var }}' }\n\
                  host_key: '{{ partner_key }}'\noutput: '{{ lake }}/raw/orders.csv'\nmax_bytes: '{{ cap }}'\n";
        assert_eq!(check(&y(ok)), Ok(()));
        // The scheme itself a placeholder: what hangs on it waits for it.
        assert_eq!(check(&y("source: '{{ src }}'\noutput: o.csv\n")), Ok(()));
        // …but a mistake beside a placeholder is still one.
        let e = check(&y(&format!("source: 'sftp://u@{{{{ host }}}}/f.csv'\noutput: o\nhost_key: {KEY}\n"))).unwrap_err();
        assert!(e.contains("needs `auth`"), "{e}");
        let e = check(&y("source: 'sftp://u@{{ host }}/f.csv'\noutput: o\nauth: { password: PW }\n")).unwrap_err();
        assert!(e.contains("needs `host_key`"), "{e}");
        let e = check(&y("source: '{{ src }}'\noutput: o\nmax_bytes: 0\n")).unwrap_err();
        assert!(e.contains("at least 1"), "{e}");
        let e = check(&y("source: '{{ src }}'\noutput: o\nhost_key: 'SHA256:x'\n")).unwrap_err();
        assert!(e.contains("fingerprint"), "{e}");
        assert!(check(&y("source: https://h/f\noutput: o\nmax_byte: '{{ n }}'\n")).unwrap_err().contains("unknown key"));
        // A port that is a placeholder still leaves an sftp source needing
        // `auth` and a `host_key`, and is otherwise checked as written.
        let e = check(&y("source: 'sftp://u@partner.example:{{ port }}/orders.csv'\noutput: o\n")).unwrap_err();
        assert!(e.contains("needs `auth`"), "{e}");
        let ok = format!("source: 'sftp://u@h:{{{{ port }}}}/f.csv'\noutput: o\nauth: {{ password: PW }}\nhost_key: {KEY}\n");
        assert_eq!(check(&y(&ok)), Ok(()));
        // The whole authority a placeholder: the scheme's own needs, still.
        let e = check(&y("source: 'sftp://{{ authority }}/f.csv'\noutput: o\nauth: { password: PW }\n")).unwrap_err();
        assert!(e.contains("needs `host_key`"), "{e}");
        // A placeholder only in the path excuses nothing wrong beside it: a
        // broken host is broken whatever the day.
        let e = check(&y("source: 'https://[:::1]/orders_{{ ds }}.csv'\noutput: o\n")).unwrap_err();
        assert!(e.contains("not a URL"), "{e}");
        let e = check(&y(&format!("source: 'sftp://u@h/out/{{{{ ds }}}}/'\noutput: o\nauth: {{ password: PW }}\nhost_key: {KEY}\n")))
            .unwrap_err();
        assert!(e.contains("source names a file"), "{e}");
        // …while one in the authority or the scheme still waits for its value.
        assert_eq!(check(&y("source: 'https://{{ host }}:{{ port }}/orders_{{ ds }}.csv'\noutput: o\n")), Ok(()));
        assert_eq!(check(&y("source: '{{ scheme }}://h/f.csv'\noutput: o\n")), Ok(()));
        // A wildcard source's output, whose end a placeholder says, waits for it.
        let wild = format!("source: 'sftp://u@h/out/{{{{ ds }}}}_*.csv'\nauth: {{ password: PW }}\nhost_key: {KEY}\n");
        assert_eq!(check(&y(&format!("{wild}output: '{{{{ landing }}}}'\n"))), Ok(()));
        assert_eq!(check(&y(&format!("{wild}output: '{{{{ lake }}}}/raw/'\nmax_files: '{{{{ n }}}}'\n"))), Ok(()));
        let e = check(&y(&format!("{wild}output: '{{{{ lake }}}}/raw/orders.csv'\n"))).unwrap_err();
        assert!(e.contains("ending in /"), "{e}");
        // An ftps source whose host is a placeholder still needs its password.
        let e = check(&y("source: 'ftps://u@{{ host }}/f.csv'\noutput: o\n")).unwrap_err();
        assert!(e.contains("needs `auth: { password: VAR }`"), "{e}");
        assert_eq!(check(&y("source: 'ftps://{{ who }}/*.csv'\noutput: o/\nauth: { password: PW }\nmax_files: 5\n")), Ok(()));
        // A number filled in from a parameter arrives as text, and is read.
        assert_eq!(spec("source: https://h/f\noutput: o\nmax_bytes: '1024'\n").unwrap().max_bytes, 1024);
        // …and a flag, as text.
        let s = spec("source: http://127.0.0.1/f\noutput: o\nauth: { bearer: T }\nallow_plain_http: 'true'\n").unwrap();
        assert!(s.allow_plain_http);
        // `auth` whole a placeholder, or a key of it: dagron fills it in as
        // text, never as the mapping `auth` is, so every run would refuse it.
        let whole = format!("source: sftp://u@h/f.csv\noutput: o\nhost_key: {KEY}\nauth: '{{{{ auth }}}}'\n");
        let e = check(&y(&whole)).unwrap_err();
        assert!(e.contains("cannot stand for the whole of `auth`"), "{e}");
        let key = format!("source: sftp://u@h/f.csv\noutput: o\nhost_key: {KEY}\nauth: {{ '{{{{ kind }}}}': PW }}\n");
        let e = check(&y(&key)).unwrap_err();
        assert!(e.contains("a placeholder in a key is never filled in"), "{e}");
        // A placeholder in a value of `auth` is still its own field's.
        let val = format!("source: sftp://u@h/f.csv\noutput: o\nhost_key: {KEY}\nauth: {{ password: '{{{{ pw_var }}}}' }}\n");
        assert_eq!(check(&y(&val)), Ok(()));
    }
}
