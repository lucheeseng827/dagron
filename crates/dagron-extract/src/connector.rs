//! `step: connector`: a SaaS source (HubSpot, Salesforce, GitHub, …) extracted
//! by an existing connector image, its records landed as JSON lines, one file
//! per stream, where the clean step reads them.
//!
//! ```yaml
//! - name: extract_stripe
//!   step: connector
//!   docker_image: airbyte/source-stripe:7.1.0   # the connector, as published
//!   env:
//!     - { name: STRIPE_API_KEY, value_from: { secret: STRIPE_API_KEY } }
//!   with:
//!     config:                                    # the connector's own config
//!       account_id: acct_1234
//!       client_secret: { from_env: STRIPE_API_KEY }
//!       start_date: "{{ ds }}T00:00:00Z"
//!     streams: [charges, customers]
//!     output: "s3://lake/raw/stripe/ds={{ ds }}/"  # charges.ndjson, customers.ndjson
//! ```
//!
//! Writing connectors one by one is a maintenance sink (the plan's D8): the
//! step runs one that exists, in its own image, unchanged. dagron installs
//! the adapter that runs it (`dagron-step-connector`, a static binary) into the
//! task beside the image's own files, as it installs the CI step runner, and
//! the adapter speaks the connector's protocol: Airbyte's, the one built.
//!
//! **Credentials stay secrets.** `config` is the connector's config, with any
//! credential in it written `{ from_env: VAR }`: the adapter fills it from the
//! variable, which the task is given from a secret. A literal value under a
//! key that names a credential (`client_secret`, `api_key`, `password`, …) is
//! refused here, when the workflow is saved; when it runs, the connector's own
//! spec says which fields are secrets (`airbyte_secret`), and a literal value
//! in any of them is refused before the connector is asked anything.
//!
//! **Each stream is a file**: `<output><stream>.ndjson`, its records' data one
//! JSON object a line, landed whole, none until the read has ended well; a
//! stream with no records lands an empty file. Up to `max_bytes` for them all
//! (10 GiB unless said).
//!
//! **Only the new rows, by the connector's own state** (`state`, a file in
//! the lake): read before `read` and given to the connector, each stream it
//! can read incrementally read so, and the state it ends with written back
//! once every stream has landed. Without it, each run reads everything from
//! the config's start date.
//!
//! **A stray print is not passed on.** A line the connector prints on stdout
//! that is no message may hold a record's data: it is counted, not logged,
//! unless `log_stray: true` (for debugging a connector), when each is passed
//! on to its first 4 KiB, credentials masked.

use serde_yaml::Value as Yaml;

use crate::http::{flag, marked, number, text, var_name, yaml_holds, VAR_STAND_IN};

/// The keys `with:` takes.
pub const KEYS: &[&str] = &["protocol", "config", "streams", "output", "state", "command", "max_bytes", "log_stray"];

/// The variables the adapter reads its spec from when it is not a step task:
/// refused beside `with:`.
pub const ENV: &[&str] = &["CONNECTOR_SPEC", "CONNECTOR_SPEC_FILE"];

/// The protocols the adapter speaks.
pub const PROTOCOLS: &[&str] = &["airbyte"];

pub const DEFAULT_MAX_BYTES: u64 = 10 << 30;

/// The keys of a config value written as a variable's name.
pub const FROM_ENV: &str = "from_env";

/// The connector's protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// Airbyte's: `spec`, `discover` and `read`, with JSON messages on stdout.
    Airbyte,
}

/// The extract, as its spec says it.
#[derive(Debug, Clone, PartialEq)]
pub struct Spec {
    pub protocol: Protocol,
    /// The connector's config, as JSON, with each `{ from_env: VAR }` kept as
    /// it is written: the adapter fills them in.
    pub config: serde_json::Value,
    /// The streams to read, by name: each lands as `<output><stream>.ndjson`.
    pub streams: Vec<String>,
    /// Where the streams land: a prefix, ending in `/`.
    pub output: String,
    /// Where the connector's state is kept between runs (a path or URL to a
    /// JSON file), if it is: each stream it can read incrementally is read so.
    pub state: Option<String>,
    /// The connector's command, where the image's `AIRBYTE_ENTRYPOINT` is not
    /// the one to run.
    pub command: Option<Vec<String>>,
    pub max_bytes: u64,
    /// Whether a line the connector prints on stdout that is no message is
    /// passed on (masked, cut at 4 KiB) rather than only counted: it may hold
    /// a record's data.
    pub log_stray: bool,
}

impl Spec {
    /// Read a spec from its YAML (`CONNECTOR_SPEC`).
    pub fn parse(text_: &str) -> Result<Spec, String> {
        let doc: Yaml = serde_yaml::from_str(text_).map_err(|e| format!("the spec is not YAML: {e}"))?;
        Spec::from_yaml(&doc)
    }

    /// Read a spec from a YAML value: a step task's `with:`, or the text read.
    pub fn from_yaml(doc: &Yaml) -> Result<Spec, String> {
        let m = doc.as_mapping().ok_or_else(|| format!("the spec is a mapping ({})", KEYS.join(", ")))?;
        for k in m.keys() {
            let k = k.as_str().unwrap_or("");
            if !KEYS.contains(&k) {
                return Err(format!("unknown key {k:?} ({})", KEYS.join(", ")));
            }
        }
        let get = |k: &str| m.get(k).filter(|v| !v.is_null());
        let protocol = match get("protocol").map(|v| text(v, "protocol")).transpose()?.as_deref().map(str::trim) {
            None | Some("airbyte") => Protocol::Airbyte,
            Some(other) => {
                return Err(format!(
                    "protocol {other:?} is not one the adapter speaks ({}; Singer is not built yet)",
                    PROTOCOLS.join(", ")
                ))
            }
        };
        let config = get("config").ok_or("`config` is required: the connector's own config, a mapping")?;
        if !config.is_mapping() {
            return Err("config is the connector's own config: a mapping".into());
        }
        check_config(config, "config")?;
        let config = serde_json::to_value(config).map_err(|e| format!("config: {e}"))?;
        let streams = match get("streams").ok_or("`streams` is required: the streams to read, by name")? {
            Yaml::Sequence(s) if !s.is_empty() => s.iter().map(|v| text(v, "streams")).collect::<Result<Vec<_>, _>>()?,
            _ => return Err("streams is a list of the streams to read, by name ([charges, customers])".into()),
        };
        for (i, s) in streams.iter().enumerate() {
            stream_name(s)?;
            if streams[..i].contains(s) {
                return Err(format!("streams names {s:?} twice"));
            }
        }
        let output = text(get("output").ok_or("`output` is required: where the streams land, ending in /")?, "output")?;
        let output = output.trim().to_string();
        if !output.ends_with('/') {
            return Err(
                "output is where the streams land, ending in / (s3://lake/raw/stripe/ds=…/): each lands as <stream>.ndjson".into()
            );
        }
        let state = match get("state") {
            None => None,
            Some(v) => {
                let state = text(v, "state")?.trim().to_string();
                if state.is_empty() || state.ends_with('/') {
                    return Err(
                        "state is a file the connector's state is kept in between runs (s3://lake/state/stripe.json), \
                         not a prefix"
                            .into(),
                    );
                }
                if under_output(&state, &output) {
                    return Err("state is a file of its own, not under output (each run's output is its own)".into());
                }
                Some(state)
            }
        };
        let command = match get("command") {
            None => None,
            Some(Yaml::Sequence(s)) if !s.is_empty() => {
                let argv = s.iter().map(|v| text(v, "command")).collect::<Result<Vec<_>, _>>()?;
                if argv.iter().any(|a| a.is_empty() || a.contains('\0')) {
                    return Err("command is the connector's argv: no empty argument".into());
                }
                Some(argv)
            }
            Some(_) => {
                return Err(
                    "command is the connector's argv, a list ([python, /airbyte/integration_code/main.py]); \
                     unset, the image's AIRBYTE_ENTRYPOINT"
                        .into(),
                )
            }
        };
        let max_bytes = get("max_bytes").map(|v| number(v, "max_bytes")).transpose()?.unwrap_or(DEFAULT_MAX_BYTES);
        if max_bytes == 0 {
            return Err("max_bytes is at least 1".into());
        }
        let log_stray = get("log_stray").map(|v| flag(v, "log_stray")).transpose()?.unwrap_or(false);
        Ok(Spec { protocol, config, streams, output, state, command, max_bytes, log_stray })
    }
}

/// Whether `state` lies under the `output` prefix as written, where a run's
/// own streams land (and a run with another `ds` would not find it). A guard
/// against the plain mistake, not every spelling of one place.
fn under_output(state: &str, output: &str) -> bool {
    state.starts_with(output)
}

/// A stream's name, as the file it lands as: `<name>.ndjson`.
fn stream_name(s: &str) -> Result<(), String> {
    if s.is_empty() || s == "." || s == ".." || s.len() > 200 || s.contains(['/', '\\']) || s.chars().any(char::is_control) {
        return Err(format!("streams: {s:?} is not a stream's name (it lands as <name>.ndjson)"));
    }
    Ok(())
}

/// The names connectors give a credential.
const CREDENTIAL_NAMES: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "client_secret",
    "api_key",
    "apikey",
    "api_token",
    "access_token",
    "refresh_token",
    "auth_token",
    "token",
    "private_key",
    "secret_key",
    "secret_access_key",
    "personal_access_token",
    "credentials_json",
    "service_account_info",
    "service_account_json",
];

/// How the names connectors give a credential end.
const CREDENTIAL_ENDINGS: &[&str] = &["_secret", "_password", "_api_key", "_token", "_private_key"];

/// `key` in snake_case: lowercase, `-` as `_`, and a `_` before each capital
/// that ends a word in lowercase or digits (`clientSecret`, but `APIKey` is
/// `apikey`).
fn snake(key: &str) -> String {
    let mut k = String::with_capacity(key.len() + 4);
    let mut after_lower = false;
    for c in key.trim().chars() {
        if c.is_ascii_uppercase() && after_lower {
            k.push('_');
        }
        after_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
        k.push(if c == '-' { '_' } else { c.to_ascii_lowercase() });
    }
    k
}

/// Whether a config key names a credential, whose value is a secret: one of
/// the names connectors give one, or ending as they do, in snake_case,
/// kebab-case or camelCase (`clientSecret`, `accessToken`).
pub fn names_a_credential(key: &str) -> bool {
    let k = snake(key);
    CREDENTIAL_NAMES.contains(&k.as_str()) || CREDENTIAL_ENDINGS.iter().any(|end| k.ends_with(end))
}

/// A variable a connector's process runs by (its search path, locale, proxy,
/// trust, runtime, or its image's Airbyte settings): never a credential's, as
/// the variable a credential is read from is withheld from the connector.
fn runs_by(name: &str) -> bool {
    const NAMES: &[&str] = &[
        "PATH", "HOME", "USER", "SHELL", "PWD", "TMPDIR", "TERM", "TZ", "LANG", "LANGUAGE", "HOSTNAME",
        "PYTHONPATH", "PYTHONHOME", "JAVA_HOME", "JAVA_OPTS", "JAVA_TOOL_OPTIONS", "LD_LIBRARY_PATH",
        "LD_PRELOAD", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "SSL_CERT_FILE", "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
    ];
    NAMES.contains(&name) || name.starts_with("LC_") || name.starts_with("AIRBYTE_")
}

/// The config as written: each `{ from_env: VAR }` names a variable as an auth
/// does, and no key that names a credential holds one written out (or filled
/// from a parameter, which is no secret).
fn check_config(v: &Yaml, at: &str) -> Result<(), String> {
    match v {
        Yaml::Mapping(m) => {
            if let Some(var) = m.get(FROM_ENV) {
                if m.len() != 1 {
                    return Err(format!("{at}: {{ from_env: VAR }} is the value, alone (no key beside it)"));
                }
                let name = var_name(var, &format!("{at}.from_env"))?;
                if runs_by(&name) {
                    return Err(format!(
                        "{at}.from_env: {name} is a variable the connector runs by, which a credential's variable \
                         is withheld from it as: name the credential's own"
                    ));
                }
                return Ok(());
            }
            for (k, x) in m {
                let key = k.as_str().unwrap_or("");
                let here = format!("{at}.{key}");
                // A value, or a list holding one (`password: [hunter2]`). A
                // number is one under a credential's own name (`password:
                // 123456`), not under a name that only ends as one does
                // (`page_token: 100`, a page's number).
                let value = |x: &Yaml| match x {
                    Yaml::String(s) => !s.trim().is_empty(),
                    Yaml::Number(_) => CREDENTIAL_NAMES.contains(&snake(key).as_str()),
                    _ => false,
                };
                let written = match x {
                    Yaml::Sequence(s) => s.iter().any(value),
                    x => value(x),
                };
                if written && names_a_credential(key) {
                    return Err(format!(
                        "{here} names a credential: give it as {{ from_env: VAR }}, the variable the task is given from \
                         a secret in its env:, not the value itself"
                    ));
                }
                check_config(x, &here)?;
            }
            Ok(())
        }
        Yaml::Sequence(s) => s.iter().enumerate().try_for_each(|(i, x)| check_config(x, &format!("{at}[{i}]"))),
        _ => Ok(()),
    }
}

/// `config` with each placeholder made plain text, and a variable's name that
/// holds one stood in for by a name of its shape.
fn config_stood_in(v: &Yaml) -> Yaml {
    match v {
        Yaml::Mapping(m) if m.len() == 1 && m.get(FROM_ENV).is_some_and(yaml_holds) => {
            let mut out = serde_yaml::Mapping::new();
            out.insert(Yaml::String(FROM_ENV.into()), Yaml::String(VAR_STAND_IN.into()));
            Yaml::Mapping(out)
        }
        Yaml::Mapping(m) => Yaml::Mapping(m.iter().map(|(k, x)| (marked(k), config_stood_in(x))).collect()),
        Yaml::Sequence(s) => Yaml::Sequence(s.iter().map(config_stood_in).collect()),
        other => marked(other),
    }
}

/// Check a `step: connector` task's `with:` before the task exists, as the
/// adapter reads it. A `{{ … }}` placeholder is plain text where it stands (a
/// date in the config, a stream's name), a variable's name of its shape in a
/// `from_env`, and a prefix's end where it ends `output`; `max_bytes` or
/// `log_stray` holding one is the adapter's to check, filled in. A credential filled from a
/// parameter is refused as one written out is: a parameter is no secret.
pub fn check(with: &Yaml) -> Result<(), String> {
    let m = with.as_mapping().ok_or_else(|| format!("`with:` is the spec, a mapping ({})", KEYS.join(", ")))?;
    let mut doc = serde_yaml::Mapping::new();
    for (k, v) in m {
        if !yaml_holds(v) {
            doc.insert(k.clone(), v.clone());
            continue;
        }
        match k.as_str() {
            Some("config") => {
                doc.insert(k.clone(), config_stood_in(v));
            }
            Some("output") => {
                let mut out = text(&marked(v), "output")?;
                // `{{ landing }}`: whether it ends in `/` is the parameter's to say.
                if v.as_str().is_some_and(|o| o.trim_end().ends_with("}}")) && !out.trim_end().ends_with('/') {
                    out.push('/');
                }
                doc.insert(k.clone(), Yaml::String(out));
            }
            Some("max_bytes" | "log_stray") => {}
            _ => {
                doc.insert(k.clone(), marked(v));
            }
        }
    }
    Spec::from_yaml(&Yaml::Mapping(doc)).map(|_| ())
}

/// The paths in an Airbyte connector's `connectionSpecification` (a JSON
/// Schema) whose fields are secrets (`airbyte_secret: true`), as key paths:
/// `["credentials", "client_secret"]`. A `oneOf` or `anyOf` (a choice of auth)
/// is searched in each of its branches, at the same path.
pub fn airbyte_secrets(schema: &serde_json::Value) -> Vec<Vec<String>> {
    fn walk(s: &serde_json::Value, at: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
        if s.get("airbyte_secret").and_then(serde_json::Value::as_bool) == Some(true) && !at.is_empty() {
            out.push(at.clone());
        }
        if let Some(props) = s.get("properties").and_then(serde_json::Value::as_object) {
            for (k, p) in props {
                at.push(k.clone());
                walk(p, at, out);
                at.pop();
            }
        }
        for choice in ["oneOf", "anyOf", "allOf"] {
            for branch in s.get(choice).and_then(serde_json::Value::as_array).into_iter().flatten() {
                walk(branch, at, out);
            }
        }
        if let Some(items) = s.get("items") {
            walk(items, at, out);
        }
    }
    let mut out = Vec::new();
    walk(schema, &mut Vec::new(), &mut out);
    out.sort();
    out.dedup();
    out
}

/// The secret fields of `config` (by [`airbyte_secrets`]) written out rather
/// than as `{ from_env: VAR }`, by their dotted paths. A list on the way is
/// searched in each of its items.
pub fn written_secrets(config: &serde_json::Value, secrets: &[Vec<String>]) -> Vec<String> {
    fn at<'a>(v: &'a serde_json::Value, path: &[String], here: String, out: &mut Vec<(String, &'a serde_json::Value)>) {
        match (path.split_first(), v) {
            // A list: each item at the same path, whether the path goes on
            // into it (`tunnels[].ssh_key`) or ends at it, a list of secrets
            // (`items` marked one), each a value of its own, one
            // `{ from_env: VAR }` as much as any.
            (_, serde_json::Value::Array(items)) => {
                for (i, x) in items.iter().enumerate() {
                    at(x, path, format!("{here}[{i}]"), out);
                }
            }
            (None, _) => out.push((here, v)),
            (Some((k, rest)), serde_json::Value::Object(o)) => {
                if let Some(x) = o.get(k) {
                    at(x, rest, format!("{here}.{k}"), out);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    for path in secrets {
        let mut values = Vec::new();
        at(config, path, "config".into(), &mut values);
        for (where_, v) in values {
            let from_env = v.as_object().is_some_and(|o| o.len() == 1 && o.contains_key(FROM_ENV));
            let empty = v.is_null() || v.as_str().is_some_and(str::is_empty);
            if !from_env && !empty {
                found.push(where_);
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn y(s: &str) -> Yaml {
        serde_yaml::from_str(s).unwrap()
    }

    const OK: &str = "config:\n  account_id: acct_1\n  client_secret: { from_env: STRIPE_API_KEY }\n  start_date: '2026-11-19T00:00:00Z'\n\
                      streams: [charges, customers]\noutput: s3://lake/raw/stripe/ds=2026-11-19/\n";

    #[test]
    fn a_spec_is_read_with_its_streams_and_its_secrets_by_name() {
        let s = Spec::parse(OK).unwrap();
        assert_eq!(s.protocol, Protocol::Airbyte);
        assert_eq!(s.streams, ["charges", "customers"]);
        assert_eq!(s.config["client_secret"], serde_json::json!({ "from_env": "STRIPE_API_KEY" }));
        assert_eq!((s.output.as_str(), s.command.is_none(), s.max_bytes), ("s3://lake/raw/stripe/ds=2026-11-19/", true, DEFAULT_MAX_BYTES));
        assert!(!s.log_stray, "stray prints are not passed on unless asked");
        let s = Spec::parse(&format!("{OK}protocol: airbyte\ncommand: [python, /airbyte/integration_code/main.py]\nmax_bytes: '1024'\nlog_stray: 'true'\n")).unwrap();
        assert_eq!(s.command.unwrap(), ["python", "/airbyte/integration_code/main.py"]);
        assert_eq!((s.max_bytes, s.log_stray), (1024, true));
        assert_eq!(s.state, None);
        let s = Spec::parse(&format!("{OK}state: s3://lake/state/stripe.json\n")).unwrap();
        assert_eq!(s.state.as_deref(), Some("s3://lake/state/stripe.json"));
    }

    #[test]
    fn a_spec_is_refused_where_it_could_leak_or_cannot_land() {
        let e = |extra: &str| Spec::parse(&format!("{OK}{extra}")).unwrap_err();
        let with = |config: &str| Spec::parse(&format!("config: {config}\nstreams: [a]\noutput: o/\n"));
        // A credential written out, under any key that names one, at any depth.
        for config in [
            "{ client_secret: sk_live_abc }",
            "{ credentials: { auth_type: oauth, refresh_token: rt_123 } }",
            "{ Api-Key: abc }",
            "{ db: { password: hunter2 } }",
            "{ tenants: [{ name: t, my_token: x }] }",
            "{ clientSecret: sk_live_abc }",
            "{ auth: { accessToken: at_123, refreshToken: rt_123 } }",
            "{ OAuthToken: x }",
            "{ password: [hunter2] }",
            "{ api_keys: x, apiKey: [1234] }",
            "{ password: 123456 }",
            "{ page_token: abc }",
        ] {
            let err = with(config).unwrap_err();
            assert!(err.contains("names a credential") && !err.contains("sk_live") && !err.contains("hunter2"), "{config}: {err}");
        }
        // …but a non-credential, or one by a variable's name, is fine.
        assert!(with("{ credentials: { auth_type: oauth, client_secret: { from_env: S } }, token_type: '' }").is_ok());
        assert!(with("{ account_id: acct_1, start_date: '2026-11-19' }").is_ok());
        assert!(with("{ accountId: acct_1, startDate: '2026-11-19', tokenUrl: 'https://x/t', APIVersion: 2 }").is_ok());
        assert!(with("{ apiKeys: [{ from_env: A }, { from_env: B }], password: [] }").is_ok());
        assert!(with("{ page_token: 100, pageToken: [1, 2], max_secret_age: 5 }").is_ok());
        assert!(with("{ client_secret: { from_env: sk_live_abcdefghijklmnop1 } }").unwrap_err().contains("not the credential itself"));
        assert!(with("{ client_secret: { from_env: S, also: x } }").unwrap_err().contains("alone"));
        for runtime in ["PATH", "PYTHONPATH", "HTTPS_PROXY", "LC_ALL", "AIRBYTE_ENTRYPOINT"] {
            let e = with(&format!("{{ client_secret: {{ from_env: {runtime} }} }}")).unwrap_err();
            assert!(e.contains("a variable the connector runs by"), "{runtime}: {e}");
        }
        assert!(with("[a]").unwrap_err().contains("a mapping"));
        assert!(Spec::parse("config: {}\nstreams: []\noutput: o/\n").unwrap_err().contains("a list of the streams"));
        assert!(Spec::parse("config: {}\nstreams: [a, a]\noutput: o/\n").unwrap_err().contains("twice"));
        assert!(Spec::parse("config: {}\nstreams: ['../x']\noutput: o/\n").unwrap_err().contains("not a stream's name"));
        assert!(Spec::parse("config: {}\nstreams: [a]\noutput: o.ndjson\n").unwrap_err().contains("ending in /"));
        assert!(e("protocol: singer\n").contains("not built yet"));
        assert!(e("command: python main.py\n").contains("a list"));
        assert!(e("max_bytes: 0\n").contains("at least 1"));
        assert!(e("log_stray: yes please\n").contains("true or false"));
        assert!(e("state: s3://lake/state/\n").contains("not a prefix"));
        assert!(e("state: ''\n").contains("not a prefix"));
        assert!(e("state: s3://lake/raw/stripe/ds=2026-11-19/state.json\n").contains("not under output"));
        assert!(e("stream: [a]\n").contains("unknown key"));
        assert!(Spec::parse("streams: [a]\noutput: o/\n").unwrap_err().contains("`config` is required"));
    }

    #[test]
    fn a_placeholder_excuses_its_own_field_only() {
        let ok = "config:\n  start_date: '{{ ds }}T00:00:00Z'\n  client_secret: { from_env: '{{ key_var }}' }\n\
                  streams: ['{{ stream }}']\noutput: '{{ lake }}/raw/stripe/ds={{ ds }}/'\nmax_bytes: '{{ cap }}'\n\
                  log_stray: '{{ debug }}'\nstate: '{{ lake }}/state/stripe.json'\n";
        assert_eq!(check(&y(ok)), Ok(()));
        assert_eq!(check(&y("config: {}\nstreams: [a]\noutput: '{{ landing }}'\n")), Ok(()));
        // A credential from a parameter is no secret: refused as one written out.
        let e = check(&y("config: { api_key: '{{ key }}' }\nstreams: [a]\noutput: o/\n")).unwrap_err();
        assert!(e.contains("names a credential"), "{e}");
        // A mistake beside a placeholder is still one.
        let e = check(&y("config: { start_date: '{{ ds }}' }\nstreams: [a]\noutput: '{{ lake }}/raw.ndjson'\n")).unwrap_err();
        assert!(e.contains("ending in /"), "{e}");
        assert!(check(&y("config: {}\nstream: ['{{ s }}']\noutput: o/\n")).unwrap_err().contains("unknown key"));
    }

    #[test]
    fn the_secrets_are_read_from_the_connector_s_own_spec() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "account_id": { "type": "string" },
                "client_secret": { "type": "string", "airbyte_secret": true },
                "credentials": { "oneOf": [
                    { "properties": { "auth_type": { "const": "oauth" }, "refresh_token": { "airbyte_secret": true } } },
                    { "properties": { "auth_type": { "const": "key" }, "api_key": { "airbyte_secret": true } } }
                ] },
                "tunnels": { "type": "array", "items": { "properties": { "ssh_key": { "airbyte_secret": true } } } }
            }
        });
        let secrets = airbyte_secrets(&schema);
        let s = |p: &[&str]| p.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(secrets, [s(&["client_secret"]), s(&["credentials", "api_key"]), s(&["credentials", "refresh_token"]), s(&["tunnels", "ssh_key"])]);
        let config = serde_json::json!({
            "account_id": "acct_1",
            "client_secret": { "from_env": "K" },
            "credentials": { "auth_type": "oauth", "refresh_token": "rt_written_out" },
            "tunnels": [{ "ssh_key": { "from_env": "SSH" } }, { "ssh_key": "-----BEGIN" }]
        });
        assert_eq!(written_secrets(&config, &secrets), ["config.credentials.refresh_token", "config.tunnels[1].ssh_key"]);
        assert!(written_secrets(&serde_json::json!({ "client_secret": "" }), &secrets).is_empty());
        // A list of secrets: each item by a variable's name is fine, each
        // written out is refused, by its place in the list.
        let schema = serde_json::json!({ "properties": { "codes": { "type": "array", "items": { "type": "string", "airbyte_secret": true } } } });
        let secrets = airbyte_secrets(&schema);
        assert_eq!(secrets, [s(&["codes"])]);
        assert!(written_secrets(&serde_json::json!({ "codes": [{ "from_env": "A" }, { "from_env": "B" }] }), &secrets).is_empty());
        assert!(written_secrets(&serde_json::json!({ "codes": [] }), &secrets).is_empty());
        assert_eq!(written_secrets(&serde_json::json!({ "codes": [{ "from_env": "A" }, "c_written"] }), &secrets), ["config.codes[1]"]);
    }
}
