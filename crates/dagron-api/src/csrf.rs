//! Cross-site request forgery: a write a browser makes by itself with the
//! session cookie is let through only from where this API is served.
//!
//! The session cookie (`dagron_session`) is sent by the browser with every
//! request to this API, whichever page asked for it. So a request that
//! changes something (any method but `GET`, `HEAD` and `OPTIONS`) and is
//! authenticated by the cookie alone is let through only where the browser
//! says it came from this origin:
//!
//! - `Sec-Fetch-Site: same-origin`, or `none` (typed in, a bookmark);
//! - without `Sec-Fetch-Site` (an older browser, a webview): an `Origin`, or
//!   a `Referer` where there is no `Origin`, of this API's own origin (its
//!   host and port as the request names them in `Host`), or of one listed in
//!   `DAGRON_CSRF_TRUSTED_ORIGINS`;
//! - `Sec-Fetch-Site` of `same-site` or `cross-site`: only an `Origin` (or
//!   `Referer`) listed in `DAGRON_CSRF_TRUSTED_ORIGINS`.
//!
//! Anything else is refused `403 csrf_refused` before any route sees it,
//! and so is a cookie write with none of the three headers: it fails closed.
//!
//! A request that sends `Authorization: Bearer` (a session JWT, an API
//! token, an agent's token, a runner's or a task's credential) is never asked:
//! no page on another site can make a browser send a bearer credential, and
//! a bearer is always what authenticates a request that sends one
//! ([`crate::auth::by_cookie`]; an invalid bearer is a `401`, never the
//! cookie beside it). Nor is a request that sends no session cookie at all:
//! nothing of the caller's rides on it.
//!
//! This is the one guard for every route, as a layer outside the router
//! (`main.rs`). The action routes keep their own, stricter check
//! (`routes::actions::same_site_or_bearer`, `Sec-Fetch-Site` alone), and a
//! refusal here on one of their paths answers with their code, `cross_site`.

use axum::extract::{Request, State};
use axum::http::header::{HOST, ORIGIN, REFERER};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

/// The code of the refusal: `403 {error, refusal: {code: "csrf_refused", message}}`.
pub const CSRF_REFUSED: &str = "csrf_refused";

/// The setting that lists the origins, other than this API's own, a cookie
/// session's write may come from.
pub const TRUSTED_ORIGINS_SETTING: &str = "DAGRON_CSRF_TRUSTED_ORIGINS";

/// The routes a cookie session's write is let through on from anywhere, each
/// as `(method, path exactly as it is asked, why)`. A test holds each entry
/// to a route the router serves.
///
/// There are none. What was considered, and why each is guarded:
/// - `POST /api/login`: guarded as any write, since the console signs in from
///   this origin. What that stops is a sign-in from another site by a browser
///   that already holds a session cookie (switching it to another account).
///   It does not stop the classic forced sign-in of a victim with no cookie:
///   that request carries no cookie, so this guard never asks it. Against
///   that, two things hold. The route takes only `application/json`, which a
///   page on another site cannot send with a form (a form's navigation is the
///   one cross-site request a browser may keep a `SameSite=Lax` cookie from);
///   axum refuses the body, `415`. And the session cookie is `SameSite=Lax`
///   (`routes::login::session_cookie`), so a browser that follows RFC 6265bis
///   ignores one set in answer to a cross-site `fetch`, which can send JSON.
/// - `POST /api/logout`: from this origin, as any write.
/// - An SSO callback, or a webhook: dagron-api serves neither (the OIDC
///   routes here are the task-identity issuer's, `GET` and a bearer; forge
///   webhooks are dagron-ci's, by signature).
/// - `/runner/v1/*`, `/task/v1/*`, `/oidc/token`: a bearer credential
///   authenticates them, which this guard never asks; a cookie alone there
///   is a `401` the route gives, so nothing needs exempting.
///
/// An entry is a decision: say why the route cannot be forged with the
/// cookie, or why a page on another site must be able to make it.
pub const EXEMPT: &[(&str, &str, &str)] = &[];

/// The origins, other than this API's own, a cookie session's write is let
/// through from: `DAGRON_CSRF_TRUSTED_ORIGINS`, each normalised
/// (`scheme://host[:port]`, lower case, the scheme's default port left out).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Policy {
    trusted: Vec<String>,
}

impl Policy {
    /// From the setting's value: unset or blank is none; otherwise a comma
    /// separated list of origins (`https://console.example.com`,
    /// `http://localhost:3000`). Each must be an origin, `http` or `https`,
    /// with a host, and no path (a single trailing `/` is taken), query,
    /// fragment or user; `*`, `null` and an empty entry are errors, never
    /// skipped, so a list that does not say what was meant stops the start.
    pub fn from_value(raw: Option<&str>) -> anyhow::Result<Self> {
        let raw = match raw.map(str::trim) {
            None | Some("") => return Ok(Policy::default()),
            Some(raw) => raw,
        };
        let mut trusted = Vec::new();
        for entry in raw.split(',').map(str::trim) {
            if entry.is_empty() {
                anyhow::bail!(
                    "{TRUSTED_ORIGINS_SETTING} '{raw}' has an empty entry: list origins \
                     separated by commas, such as https://console.example.com"
                );
            }
            if entry == "*" {
                anyhow::bail!(
                    "{TRUSTED_ORIGINS_SETTING} may not be `*`: that would let any site make \
                     changes with a signed-in browser's cookie. List the origins the console \
                     is served from"
                );
            }
            let origin =
                normalise_origin(entry.strip_suffix('/').unwrap_or(entry)).ok_or_else(|| {
                    anyhow::anyhow!(
                        "{TRUSTED_ORIGINS_SETTING} entry '{entry}' is not an origin: \
                         scheme://host[:port], http or https, with no path, such as \
                         https://console.example.com"
                    )
                })?;
            if !trusted.contains(&origin) {
                trusted.push(origin);
            }
        }
        Ok(Policy { trusted })
    }

    /// [`Self::from_value`] from the process environment.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_value(crate::auth::env_setting(TRUSTED_ORIGINS_SETTING)?.as_deref())
    }

    /// The trusted origins, normalised.
    #[cfg(test)]
    pub fn trusted(&self) -> &[String] {
        &self.trusted
    }

    fn trusts(&self, origin: &str) -> bool {
        self.trusted.iter().any(|t| t == origin)
    }
}

/// `scheme://host[:port]` lower-cased, the port as a number (`0080` is
/// `80`) and left out where it is the scheme's default, or `None` where `s`
/// is not exactly an http(s) origin.
fn normalise_origin(s: &str) -> Option<String> {
    let (scheme, authority) = s.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    let default_port: u16 = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    let authority = authority.to_ascii_lowercase();
    if authority.is_empty()
        || authority
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "/?#@\\".contains(c))
    {
        return None;
    }
    // The port is what follows the last `:` after the host (never one inside
    // an IPv6 literal's brackets).
    let host_end = authority.rfind(']').map_or(0, |i| i + 1);
    let (host, port) = match authority[host_end..].rfind(':') {
        Some(i) => {
            let colon = host_end + i;
            (&authority[..colon], Some(&authority[colon + 1..]))
        }
        None => (authority.as_str(), None),
    };
    // A host: a bracketed one is an IPv6 address, written as a browser
    // writes it (`[0:0:0:0:0:0:0:1]` is `[::1]`); any other holds no bracket
    // and no `:` (a bare IPv6 address without its brackets is none).
    let host = match host.strip_prefix('[') {
        Some(inner) => {
            let addr: std::net::Ipv6Addr = inner.strip_suffix(']')?.parse().ok()?;
            format!("[{addr}]")
        }
        None if host.is_empty() || host.contains(['[', ']', ':']) => return None,
        None => host.to_string(),
    };
    let port = match port {
        None => None,
        // ASCII digits only: `u16::from_str` alone takes `+80`.
        Some(p) if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) => return None,
        Some(p) => Some(p.parse::<u16>().ok()?),
    };
    Some(match port {
        Some(p) if p != default_port => format!("{scheme}://{host}:{p}"),
        _ => format!("{scheme}://{host}"),
    })
}

/// The origin a `Referer` was sent from: its `scheme://authority`.
fn origin_of_referer(referer: &str) -> Option<String> {
    let (scheme, rest) = referer.split_once("://")?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    normalise_origin(&format!("{scheme}://{}", &rest[..end]))
}

/// Whether a request is a write a browser could have been made to send with
/// the session cookie: not a safe method, no bearer credential, and the
/// session cookie sent.
pub fn is_cookie_write(method: &Method, headers: &HeaderMap) -> bool {
    !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
        && crate::auth::by_cookie(headers)
        && crate::auth::session_cookie(headers).is_some()
}

/// Whether `(method, path)` is one of [`EXEMPT`].
fn exempt(method: &Method, path: &str) -> bool {
    EXEMPT
        .iter()
        .any(|(m, p, _)| method.as_str() == *m && path == *p)
}

/// Why a cookie write was refused, for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// `Sec-Fetch-Site` said another origin, and no trusted origin was named.
    OtherSite,
    /// No `Sec-Fetch-Site`, and an `Origin` or `Referer` that is neither this
    /// API's origin nor a trusted one (`Origin: null` among them).
    UntrustedOrigin,
    /// None of `Sec-Fetch-Site`, `Origin` and `Referer`: fails closed.
    NoProvenance,
}

/// How often a refusal is logged, per reason: one line a minute at most, so
/// an operator sees the cause after an upgrade and a flood of refusals cannot
/// fill the log. The line says how many of that reason went unlogged since.
const LOG_EVERY_SECS: u64 = 60;

/// When one reason was last logged (seconds since the epoch, `0` never), and
/// how many of it have been refused since without a line.
struct LogThrottle {
    last: std::sync::atomic::AtomicU64,
    unlogged: std::sync::atomic::AtomicU64,
}

impl LogThrottle {
    const fn new() -> Self {
        LogThrottle {
            last: std::sync::atomic::AtomicU64::new(0),
            unlogged: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// At `now`: `Some(how many went unlogged before this one)` where this
    /// refusal gets a line, `None` where it is counted instead. One caller
    /// wins a minute's line, however many ask at once.
    fn admit(&self, now: u64) -> Option<u64> {
        use std::sync::atomic::Ordering::Relaxed;
        let last = self.last.load(Relaxed);
        if (last != 0 && now < last.saturating_add(LOG_EVERY_SECS))
            || self
                .last
                .compare_exchange(last, now, Relaxed, Relaxed)
                .is_err()
        {
            self.unlogged.fetch_add(1, Relaxed);
            return None;
        }
        Some(self.unlogged.swap(0, Relaxed))
    }
}

/// One throttle a reason.
static LOG_THROTTLE: [LogThrottle; 3] =
    [LogThrottle::new(), LogThrottle::new(), LogThrottle::new()];

/// Log a refusal at info, one line a reason a minute (`LOG_EVERY_SECS`).
fn log_refusal(method: &Method, path: &str, why: Refused) {
    let throttle = &LOG_THROTTLE[match why {
        Refused::OtherSite => 0,
        Refused::UntrustedOrigin => 1,
        Refused::NoProvenance => 2,
    }];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if let Some(unlogged) = throttle.admit(now) {
        tracing::info!(
            %method, path, reason = ?why, unlogged_since_last_line = unlogged,
            "a write made with the session cookie refused: csrf_refused \
             (logged once a minute a reason)"
        );
    }
}

/// The decision for one request, from its method, path and headers: `Ok`
/// where it is let through, whatever it is (a read, a bearer's, not
/// authenticated by the cookie, exempt, or a cookie write from a place
/// trusted).
pub fn check(
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    own_authority: Option<&str>,
    policy: &Policy,
) -> Result<(), Refused> {
    if !is_cookie_write(method, headers) || exempt(method, path) {
        return Ok(());
    }
    // Where the browser says it was sent from: `Origin`, or `Referer` where
    // there is none. `Origin: null` (an opaque origin: a sandboxed frame, a
    // redirect across sites) names no origin, and is no match.
    let source = match headers.get(ORIGIN) {
        Some(o) => Some(o.to_str().ok().and_then(normalise_origin)),
        None => headers
            .get(REFERER)
            .map(|r| r.to_str().ok().and_then(origin_of_referer)),
    };
    let trusted =
        |source: &Option<Option<String>>| matches!(source, Some(Some(o)) if policy.trusts(o));
    match headers.get("sec-fetch-site").map(HeaderValue::to_str) {
        Some(Ok("same-origin" | "none")) => Ok(()),
        // `same-site`, `cross-site`, or a value this does not know: the
        // browser says another origin, which only the setting may vouch for.
        Some(_) => {
            if trusted(&source) {
                Ok(())
            } else {
                Err(Refused::OtherSite)
            }
        }
        None => match &source {
            None => Err(Refused::NoProvenance),
            Some(Some(o)) if policy.trusts(o) || is_own(o, own_authority) => Ok(()),
            Some(_) => Err(Refused::UntrustedOrigin),
        },
    }
}

/// Whether `origin` (normalised) is this API's own: its authority is the
/// one the request was sent to (`Host`). The scheme is not compared: behind
/// a proxy that ends TLS, the browser's `https` origin reaches this API as
/// plain HTTP.
fn is_own(origin: &str, own_authority: Option<&str>) -> bool {
    let Some(own) = own_authority.map(str::to_ascii_lowercase) else {
        return false;
    };
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    let default_port = if scheme == "https" { "443" } else { "80" };
    own == authority || own == format!("{authority}:{default_port}")
}

/// The `403` a refused write is answered with: the refusal shape of the
/// action routes (`{error, refusal: {code, message}}`), whose `error` is what
/// every other route's refusal carries. On an action route's path it is that
/// route's own, `cross_site`, never cached.
pub fn refusal(path: &str) -> Response {
    #[cfg(feature = "postgres")]
    if path.starts_with("/api/actions/") {
        let mut r = crate::routes::actions::cross_site().into_response();
        r.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        return r;
    }
    let _ = path;
    let message = "a change made with the session cookie from another site, or from a browser \
                   that does not say where it came from: make it from this site, or with a \
                   token (Authorization: Bearer)";
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error": message,
            "refusal": { "code": CSRF_REFUSED, "message": message },
        })),
    )
        .into_response()
}

/// The layer: every request, before the router matches it.
pub async fn guard(
    State(policy): State<std::sync::Arc<Policy>>,
    req: Request,
    next: Next,
) -> Response {
    // A read, a bearer's request, or one with no session cookie goes on at
    // once, with nothing copied: the method is asked first.
    if !is_cookie_write(req.method(), req.headers()) {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    let own = req
        .headers()
        .get(HOST)
        .and_then(|h| h.to_str().ok())
        .map(str::to_string)
        .or_else(|| req.uri().authority().map(|a| a.as_str().to_string()));
    match check(req.method(), &path, req.headers(), own.as_deref(), &policy) {
        Ok(()) => next.run(req).await,
        Err(why) => {
            log_refusal(req.method(), &path, why);
            refusal(&path)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        h
    }

    const COOKIE: (&str, &str) = ("cookie", "dagron_session=jwt");
    const OWN: Option<&str> = Some("dagron.test:8080");

    fn post(headers: &[(&str, &str)], policy: &Policy) -> Result<(), Refused> {
        check(&Method::POST, "/api/runs", &h(headers), OWN, policy)
    }

    #[test]
    fn a_cookie_write_from_another_site_or_from_nowhere_is_refused() {
        let none = Policy::default();
        for site in ["cross-site", "same-site", "something-else"] {
            assert_eq!(
                post(&[COOKIE, ("sec-fetch-site", site)], &none),
                Err(Refused::OtherSite),
                "{site}"
            );
            // An Origin of this API's own does not outweigh the browser's
            // word that the request came from another site.
            assert_eq!(
                post(
                    &[
                        COOKIE,
                        ("sec-fetch-site", site),
                        ("origin", "http://dagron.test:8080")
                    ],
                    &none
                ),
                Err(Refused::OtherSite),
                "{site} with this origin"
            );
        }
        assert_eq!(post(&[COOKIE], &none), Err(Refused::NoProvenance));
        for m in [
            Method::PUT,
            Method::DELETE,
            Method::PATCH,
            Method::from_bytes(b"PROPFIND").unwrap(),
        ] {
            assert_eq!(
                check(&m, "/api/x", &h(&[COOKIE]), OWN, &none),
                Err(Refused::NoProvenance),
                "{m}"
            );
        }
        // The cookie among others, and a cookie with an unrelated scheme of
        // `Authorization` beside it, is still the cookie's request.
        assert_eq!(
            post(
                &[
                    ("cookie", "a=1; dagron_session=jwt; b=2"),
                    ("sec-fetch-site", "cross-site")
                ],
                &none
            ),
            Err(Refused::OtherSite)
        );
        assert_eq!(
            post(&[COOKIE, ("authorization", "Basic dTpw")], &none),
            Err(Refused::NoProvenance)
        );
    }

    #[test]
    fn a_cookie_write_from_this_origin_is_let_through() {
        let none = Policy::default();
        for site in ["same-origin", "none"] {
            assert_eq!(
                post(&[COOKIE, ("sec-fetch-site", site)], &none),
                Ok(()),
                "{site}"
            );
        }
    }

    #[test]
    fn a_bearer_or_no_cookie_or_a_read_is_never_asked() {
        let none = Policy::default();
        for site in [None, Some("cross-site"), Some("same-site")] {
            let mut headers = vec![COOKIE, ("authorization", "Bearer dgp_x")];
            if let Some(site) = site {
                headers.push(("sec-fetch-site", site));
            }
            assert_eq!(post(&headers, &none), Ok(()), "bearer, {site:?}");
            assert_eq!(post(&headers[1..], &none), Ok(()), "bearer alone, {site:?}");
        }
        // No credential at all: the route answers (a 401, or a sign-in).
        assert_eq!(post(&[("sec-fetch-site", "cross-site")], &none), Ok(()));
        assert_eq!(
            post(&[("cookie", "dagron_session=")], &none),
            Ok(()),
            "an empty cookie"
        );
        assert_eq!(post(&[("cookie", "other=1")], &none), Ok(()));
        for m in [Method::GET, Method::HEAD, Method::OPTIONS] {
            assert_eq!(
                check(
                    &m,
                    "/api/runs",
                    &h(&[COOKIE, ("sec-fetch-site", "cross-site")]),
                    OWN,
                    &none
                ),
                Ok(()),
                "{m}"
            );
        }
    }

    #[test]
    fn without_sec_fetch_site_the_origin_or_referer_must_be_this_api_s() {
        let none = Policy::default();
        for origin in [
            "http://dagron.test:8080",
            "https://dagron.test:8080",
            "HTTP://Dagron.Test:8080",
        ] {
            assert_eq!(
                post(&[COOKIE, ("origin", origin)], &none),
                Ok(()),
                "{origin}"
            );
        }
        for origin in [
            "http://evil.test",
            "http://dagron.test",
            "http://dagron.test:8081",
            "http://dagron.test:8080.evil.test",
            "null",
            "http://dagron.test:8080/path",
            "",
        ] {
            assert_eq!(
                post(&[COOKIE, ("origin", origin)], &none),
                Err(Refused::UntrustedOrigin),
                "{origin}"
            );
        }
        // An Origin, where there is one, is what is asked: a Referer of this
        // API's beside another site's Origin does not let it through.
        assert_eq!(
            post(
                &[
                    COOKIE,
                    ("origin", "http://evil.test"),
                    ("referer", "http://dagron.test:8080/runs")
                ],
                &none
            ),
            Err(Refused::UntrustedOrigin)
        );
        assert_eq!(
            post(
                &[COOKIE, ("referer", "http://dagron.test:8080/runs/?a=1#b")],
                &none
            ),
            Ok(())
        );
        assert_eq!(
            post(&[COOKIE, ("referer", "http://dagron.test:8080")], &none),
            Ok(())
        );
        assert_eq!(
            post(
                &[
                    COOKIE,
                    ("referer", "http://evil.test/http://dagron.test:8080/")
                ],
                &none
            ),
            Err(Refused::UntrustedOrigin)
        );
        // The default port, named or not.
        let own_default = |origin: &str, host: &str| {
            check(
                &Method::POST,
                "/api/runs",
                &h(&[COOKIE, ("origin", origin)]),
                Some(host),
                &none,
            )
        };
        assert_eq!(own_default("https://dagron.test", "dagron.test"), Ok(()));
        assert_eq!(
            own_default("http://dagron.test:0080", "dagron.test"),
            Ok(())
        );
        assert_eq!(
            own_default("http://dagron.test:+80", "dagron.test:80"),
            Err(Refused::UntrustedOrigin),
            "a port that is not ASCII digits is no origin"
        );
        assert_eq!(
            own_default("https://dagron.test", "dagron.test:443"),
            Ok(())
        );
        assert_eq!(own_default("http://dagron.test", "dagron.test:80"), Ok(()));
        // No Host to compare with: nothing is this API's own.
        assert_eq!(
            check(
                &Method::POST,
                "/api/runs",
                &h(&[COOKIE, ("origin", "http://dagron.test:8080")]),
                None,
                &none
            ),
            Err(Refused::UntrustedOrigin)
        );
    }

    #[test]
    fn a_trusted_origin_is_let_through_from_another_site() {
        let policy =
            Policy::from_value(Some("http://localhost:3000, https://Console.Example.com/"))
                .unwrap();
        assert_eq!(
            policy.trusted(),
            ["http://localhost:3000", "https://console.example.com"]
        );
        for site in [None, Some("same-site"), Some("cross-site")] {
            let mut headers = vec![COOKIE, ("origin", "http://localhost:3000")];
            if let Some(site) = site {
                headers.push(("sec-fetch-site", site));
            }
            assert_eq!(post(&headers, &policy), Ok(()), "{site:?}");
            let mut by_referer = vec![COOKIE, ("referer", "https://console.example.com:443/runs")];
            if let Some(site) = site {
                by_referer.push(("sec-fetch-site", site));
            }
            assert_eq!(post(&by_referer, &policy), Ok(()), "referer {site:?}");
        }
        assert_eq!(
            post(
                &[
                    COOKIE,
                    ("origin", "http://localhost:3001"),
                    ("sec-fetch-site", "same-site")
                ],
                &policy
            ),
            Err(Refused::OtherSite)
        );
        assert_eq!(
            post(
                &[
                    COOKIE,
                    ("origin", "https://localhost:3000"),
                    ("sec-fetch-site", "same-site")
                ],
                &policy
            ),
            Err(Refused::OtherSite),
            "the scheme is part of a trusted origin"
        );
    }

    #[test]
    fn the_setting_fails_closed() {
        assert_eq!(Policy::from_value(None).unwrap(), Policy::default());
        assert_eq!(Policy::from_value(Some("  ")).unwrap(), Policy::default());
        assert_eq!(
            Policy::from_value(Some("https://a.example:8443,https://a.example:8443"))
                .unwrap()
                .trusted(),
            ["https://a.example:8443"]
        );
        assert_eq!(
            Policy::from_value(Some("http://[::1]:3000"))
                .unwrap()
                .trusted(),
            ["http://[::1]:3000"]
        );
        // A port is read as a number: leading zeros are the same port, and
        // the scheme's default is left out however it is written.
        assert_eq!(
            Policy::from_value(Some(
                "http://a.example:0080, https://b.example:08443, https://c.example:0443, \
                 https://d.example:443, http://e.example:80"
            ))
            .unwrap()
            .trusted(),
            [
                "http://a.example",
                "https://b.example:8443",
                "https://c.example",
                "https://d.example",
                "http://e.example",
            ]
        );
        // An IPv6 host is an address, written as a browser writes it.
        assert_eq!(
            Policy::from_value(Some("http://[0:0:0:0:0:0:0:1]:3000, https://[2001:DB8::1]"))
                .unwrap()
                .trusted(),
            ["http://[::1]:3000", "https://[2001:db8::1]"]
        );
        for bad in [
            // A bracketed host that is not an IPv6 address.
            "https://[not-an-ip]",
            "https://[not-an-ip]:443",
            "https://[127.0.0.1]",
            "https://[::1",
            "https://[]",
            "https://a]b",
            "https://a[b]",
            // ASCII digits only, which `u16::from_str` alone does not hold to.
            "http://a.example:+80",
            "http://a.example:-80",
            "http://a.example: 80",
            "http://a.example:8_0",
            "http://a.example:٨٠",
            "*",
            "null",
            "https://a.example,",
            ",https://a.example",
            "https://a.example, ,https://b.example",
            "a.example",
            "ftp://a.example",
            "https://",
            "https://a.example/console",
            "https://a.example?x=1",
            "https://a.example#x",
            "https://user@a.example",
            "https://a.example:99999",
            "https://a.example:",
            "https://a example",
            "https://::1",
        ] {
            let e = Policy::from_value(Some(bad)).unwrap_err().to_string();
            assert!(e.contains(TRUSTED_ORIGINS_SETTING), "{bad}: {e}");
        }
    }

    /// The refusal's shape: `403 {error, refusal: {code: "csrf_refused",
    /// message}}` everywhere, run cancel and gate answers included; on an
    /// action route of the Postgres build, those routes' own `cross_site`,
    /// never cached.
    #[tokio::test]
    async fn the_refusal_is_a_403_coded_csrf_refused() {
        async fn body(r: Response) -> serde_json::Value {
            serde_json::from_slice(&axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap())
                .unwrap()
        }
        for path in [
            "/api/runs",
            "/api/runs/r1/cancel",
            "/api/runs/r1/tasks/t1/approve",
            "/api/login",
        ] {
            let r = refusal(path);
            assert_eq!(r.status(), StatusCode::FORBIDDEN, "{path}");
            let v = body(r).await;
            assert_eq!(v["refusal"]["code"], CSRF_REFUSED, "{path}");
            assert_eq!(v["error"], v["refusal"]["message"], "{path}");
        }
        let r = refusal("/api/actions/intents/i1/withdraw");
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        #[cfg(feature = "postgres")]
        {
            assert_eq!(
                r.headers().get(axum::http::header::CACHE_CONTROL).unwrap(),
                "no-store"
            );
            assert_eq!(body(r).await["refusal"]["code"], "cross_site");
        }
        #[cfg(not(feature = "postgres"))]
        assert_eq!(body(r).await["refusal"]["code"], CSRF_REFUSED);
    }

    /// A refusal's log line: the first of a reason, then none for a minute,
    /// then one that says how many went unlogged meanwhile.
    #[test]
    fn a_refusal_is_logged_once_a_minute_a_reason() {
        let t = LogThrottle::new();
        assert_eq!(t.admit(1_000), Some(0), "the first is logged");
        assert_eq!(t.admit(1_001), None);
        assert_eq!(t.admit(1_000 + LOG_EVERY_SECS - 1), None);
        assert_eq!(
            t.admit(1_000 + LOG_EVERY_SECS),
            Some(2),
            "a minute on: logged, with the two that were not"
        );
        assert_eq!(t.admit(1_000 + LOG_EVERY_SECS + 1), None);
    }

    /// Guards entries added to EXEMPT later: it checks nothing while the list
    /// is empty, as it is.
    ///
    /// An exemption names a method and a route the router serves: a request
    /// of it, with no credential, is answered by its route, never as a
    /// route that is not there (`404`) or a method it does not take (`405`).
    /// Run on either datastore's build, through the router as it is built.
    #[tokio::test]
    async fn every_exemption_names_a_route() {
        for (method, path, why) in EXEMPT {
            assert!(!why.trim().is_empty(), "{method} {path} says why");
            assert!(path.starts_with('/'), "{method} {path}");
            let Some(app) = router().await else {
                return;
            };
            use tower::ServiceExt;
            let req = axum::http::Request::builder()
                .method(*method)
                .uri(*path)
                .body(axum::body::Body::empty())
                .unwrap();
            let r = app.oneshot(req).await.unwrap();
            assert!(
                !matches!(
                    r.status(),
                    StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
                ),
                "{method} {path} answers {}: the exemption names no route",
                r.status()
            );
        }
    }

    #[cfg(feature = "sqlite")]
    async fn router() -> Option<axum::Router> {
        Some(crate::one_node_tests::one_node().await.0)
    }

    #[cfg(feature = "postgres")]
    async fn router() -> Option<axum::Router> {
        let state = crate::routes::ops::redrive_tests::test_state("csrf-exempt").await?;
        Some(crate::build_app(state, "").unwrap())
    }

    /// The router as it is built, and a session JWT it takes: signed in,
    /// on one node; minted with the state's secret, on Postgres.
    #[cfg(feature = "sqlite")]
    async fn router_and_session() -> Option<(axum::Router, String)> {
        let (app, _) = crate::one_node_tests::one_node().await;
        let session = crate::one_node_tests::signed_in(&app).await;
        Some((app, session))
    }

    #[cfg(feature = "postgres")]
    async fn router_and_session() -> Option<(axum::Router, String)> {
        let state = crate::routes::ops::redrive_tests::test_state("csrf-router").await?;
        let claims = crate::auth::SessionClaims {
            sub: "csrf-tester".to_string(),
            email: "csrf-tester@example.com".to_string(),
            name: "CSRF".to_string(),
            groups: vec!["admin".to_string()],
            exp: (chrono::Utc::now() + chrono::TimeDelta::hours(1)).timestamp() as usize,
        };
        let jwt = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(state.jwt_secret.as_bytes()),
        )
        .unwrap();
        Some((crate::build_app(state, "").unwrap(), jwt))
    }

    /// One request through the router: `(status, the refusal's code)`.
    async fn send(
        app: &axum::Router,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<serde_json::Value>,
    ) -> (StatusCode, Option<String>) {
        use tower::ServiceExt;
        let mut req = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(HOST, "dagron.test:8080");
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let body = match body {
            Some(v) => {
                req = req.header("content-type", "application/json");
                axum::body::Body::from(v.to_string())
            }
            None => axum::body::Body::empty(),
        };
        let mut req = req.body(body).unwrap();
        // As `into_make_service_with_connect_info` gives each request its
        // peer (the sign-in's rate limit reads it).
        req.extensions_mut()
            .insert(axum::extract::ConnectInfo(std::net::SocketAddr::from((
                [127, 0, 0, 1],
                40001,
            ))));
        let r = app.clone().oneshot(req).await.unwrap();
        let status = r.status();
        let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
        let code = serde_json::from_slice::<serde_json::Value>(&bytes)
            .ok()
            .and_then(|v| v["refusal"]["code"].as_str().map(str::to_string));
        (status, code)
    }

    /// A submit whose YAML does not parse: `400` from the route, where the
    /// guard lets it through, and nothing made.
    fn bad_submit() -> Option<serde_json::Value> {
        Some(json!({ "yaml": "tasks: [" }))
    }

    fn refused() -> (StatusCode, Option<String>) {
        (StatusCode::FORBIDDEN, Some(CSRF_REFUSED.to_string()))
    }

    /// Through the router: a cookie session's write from another site, or
    /// from a browser that says nothing of where it came from, is refused
    /// `403 csrf_refused` before the route; from this origin it reaches the
    /// route; a bearer reaches it whatever the headers say; and without
    /// `Sec-Fetch-Site`, `Origin` (else `Referer`) decides.
    #[tokio::test]
    async fn the_router_refuses_a_cross_site_cookie_write() {
        let Some((app, session)) = router_and_session().await else {
            return;
        };
        let cookie = format!("{}={session}", crate::auth::SESSION_COOKIE);
        let bearer = format!("Bearer {session}");
        let c = cookie.as_str();
        let refused_from: [&[(&str, &str)]; 6] = [
            &[("cookie", c)],
            &[("cookie", c), ("sec-fetch-site", "cross-site")],
            &[("cookie", c), ("sec-fetch-site", "same-site")],
            &[("cookie", c), ("origin", "https://evil.test")],
            &[("cookie", c), ("origin", "null")],
            &[("cookie", c), ("referer", "https://evil.test/page")],
        ];
        for headers in refused_from {
            assert_eq!(
                send(&app, "POST", "/api/runs", headers, bad_submit()).await,
                refused(),
                "{headers:?}"
            );
        }
        let let_from: [&[(&str, &str)]; 5] = [
            &[("cookie", c), ("sec-fetch-site", "same-origin")],
            &[("cookie", c), ("sec-fetch-site", "none")],
            &[("cookie", c), ("origin", "http://dagron.test:8080")],
            &[("cookie", c), ("referer", "http://dagron.test:8080/runs/")],
            &[("cookie", c), ("origin", "https://dagron.test:8080")],
        ];
        for headers in let_from {
            let (status, _) = send(&app, "POST", "/api/runs", headers, bad_submit()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{headers:?}");
        }
        // A bearer, from anywhere, with the cookie beside it or not.
        let b = bearer.as_str();
        for site in ["cross-site", "same-site", "same-origin"] {
            for headers in [
                &[("authorization", b), ("sec-fetch-site", site)][..],
                &[
                    ("authorization", b),
                    ("cookie", c),
                    ("sec-fetch-site", site),
                    ("origin", "https://evil.test"),
                ][..],
            ] {
                let (status, _) = send(&app, "POST", "/api/runs", headers, bad_submit()).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{headers:?}");
            }
        }
        let (status, _) = send(
            &app,
            "POST",
            "/api/runs",
            &[("authorization", b)],
            bad_submit(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a bearer with no header of where it came from"
        );
        // A read is never asked.
        let (status, _) = send(
            &app,
            "GET",
            "/api/me",
            &[("cookie", c), ("sec-fetch-site", "cross-site")],
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        // No credential: the route's own 401, never this refusal.
        let (status, code) = send(
            &app,
            "POST",
            "/api/runs",
            &[("sec-fetch-site", "cross-site")],
            bad_submit(),
        )
        .await;
        assert_eq!((status, code), (StatusCode::UNAUTHORIZED, None));
    }

    /// Signing in and out are guarded as any write (no exemption): a
    /// sign-in from another site with a session cookie is a login CSRF.
    /// Without the cookie, a sign-in is never asked (a CLI's, a first one).
    #[tokio::test]
    async fn signing_in_and_out_from_another_site_with_the_cookie_is_refused() {
        let Some((app, session)) = router_and_session().await else {
            return;
        };
        let cookie = format!("{}={session}", crate::auth::SESSION_COOKIE);
        let c = cookie.as_str();
        let wrong = Some(json!({ "email": "nobody@example.com", "password": "not-the-password" }));
        for (uri, body) in [("/api/login", wrong.clone()), ("/api/logout", None)] {
            assert_eq!(
                send(
                    &app,
                    "POST",
                    uri,
                    &[("cookie", c), ("sec-fetch-site", "cross-site")],
                    body.clone()
                )
                .await,
                refused(),
                "{uri}"
            );
            let (status, _) = send(
                &app,
                "POST",
                uri,
                &[("cookie", c), ("sec-fetch-site", "same-origin")],
                body,
            )
            .await;
            assert_ne!(status, StatusCode::FORBIDDEN, "{uri}");
        }
        let (status, _) = send(
            &app,
            "POST",
            "/api/login",
            &[("sec-fetch-site", "cross-site")],
            wrong,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "no cookie: the sign-in's own answer"
        );
        // What keeps a forced sign-in with no cookie out (this guard never
        // asks it): a form on another site cannot send JSON, and the route
        // takes nothing else.
        for form in [
            "application/x-www-form-urlencoded",
            "multipart/form-data; boundary=x",
            "text/plain",
        ] {
            let (status, _) = send(
                &app,
                "POST",
                "/api/login",
                &[("content-type", form), ("sec-fetch-site", "cross-site")],
                None,
            )
            .await;
            assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{form}");
        }
    }

    /// On an action route's path the refusal is the action routes' own,
    /// `403 cross_site`, as their check would give.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn on_an_action_route_the_refusal_is_cross_site() {
        let Some((app, session)) = router_and_session().await else {
            return;
        };
        let cookie = format!("{}={session}", crate::auth::SESSION_COOKIE);
        let (status, code) = send(
            &app,
            "POST",
            "/api/actions/intents/some-intent/withdraw",
            &[("cookie", cookie.as_str()), ("origin", "https://evil.test")],
            None,
        )
        .await;
        assert_eq!(
            (status, code.as_deref()),
            (StatusCode::FORBIDDEN, Some("cross_site"))
        );
    }
}
