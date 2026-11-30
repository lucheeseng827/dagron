//! Secret masking for task output (fast-win #8).
//!
//! A task's environment routinely carries credentials (a `*_TOKEN`,
//! `*_PASSWORD`, `DATABASE_URL`, …). If the task echoes one — or a library
//! prints it in a stack trace — it would otherwise land verbatim in the stored
//! task output and the UI. [`Redactor`] masks known secret values with `***`
//! before the output is persisted or logged.
//!
//! What counts as a secret:
//!   * any task env var whose **name** matches a sensitive pattern
//!     (`TOKEN`/`PASSWORD`/`SECRET`/`API_KEY`/… — case-insensitive
//!     substring), overridable via `DAGRON_SENSITIVE_ENV_PATTERNS`
//!     (comma-separated; empty disables name-based masking);
//!   * any var of the engine's own process whose name matches one too: a
//!     task the local executor runs unisolated inherits them all, and prints
//!     one as easily as its own. Not one that names a secret and holds none,
//!     as the engine's own settings of that kind do ([`inherited_by_name`]),
//!     nor one whose value is a flag or a number;
//!   * the value of any var named in `DAGRON_REDACT_ENV` (e.g.
//!     `DATABASE_URL,MY_APP_SECRET`), the engine's and the task's alike;
//!   * in any value of the task's or the engine's, whatever its name, the
//!     password of a URL in it, and a query parameter that names a secret
//!     (`postgres://app:***@db/app`, `?sslpassword=***`): [`url_secrets`].
//!
//! Only values of at least [`MIN_LEN`] characters are masked, so a
//! `DEBUG=1`-style flag named `..._KEY` isn't turned into noise.
//!
//! A value of several lines (a PEM key, a JSON credential) is masked whole.
//! A task's log is masked as it is written, a piece at a time, and a piece
//! is a line, so a key printed line by line would be masked only once the
//! whole log is: the log's redactor masks each of its lines that could be
//! secret on its own as well ([`Redactor::with_lines`]). Its output, which a
//! later task may read, is masked with the whole values alone, so that no
//! line of its that happens to be a line of a secret (`name: kubernetes`)
//! is changed.
//!
//! But the value of a line of such a value whose key names a secret, as a
//! sensitive env var's name does (`token: …`, `password = …`,
//! `AWS_SECRET_ACCESS_KEY=…`), is a secret of its own, which a task that
//! reads it out of the whole may print alone: it is masked on its own, in a
//! log and in an output alike ([`named_value`]).

use std::borrow::Cow;

use dagron_core::dag::EnvVar;

/// Shortest value that gets masked — avoids redacting trivial flags like `1`.
const MIN_LEN: usize = 4;

/// The shortest a line of a value of several lines is, or its value where
/// it is a `key: value`, to be masked on its own: a line of one that is
/// shorter (`}`, `  ],`, `kind: Config`) is its shape, and the line of many
/// other texts.
const MIN_LINE_LEN: usize = 8;

/// Default sensitive name substrings (uppercased) when
/// `DAGRON_SENSITIVE_ENV_PATTERNS` is unset.
const DEFAULT_PATTERNS: &[&str] = &[
    "SECRET",
    "TOKEN",
    "PASSWORD",
    "PASSWD",
    "PWD",
    "CREDENTIAL",
    "APIKEY",
    "API_KEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "PASSPHRASE",
    // A key-encryption key (`DAGRON_ENV_KEK`), and a registry's credentials
    // (`DOCKER_AUTH_CONFIG`).
    "KEK",
    "AUTH_CONFIG",
];

/// Names of the engine's process environment that hold one of the default
/// patterns and no secret: the shell's working directories, and the
/// engine's own settings that name a secret (`DAGRON_TASK_SECRET_ENV=secret`
/// would mask every `secret` a task prints). A task's own var of one of
/// these names is masked as any other.
const NOT_SECRETS: &[&str] = &[
    "PWD",
    "OLDPWD",
    "DAGRON_CHECKOUT_TOKEN_URL",
    "DAGRON_ENV_KEK_PROVIDER",
    "DAGRON_ENV_KEK_PROVIDER_OLD",
    "DAGRON_IMAGE_PULL_SECRETS",
    "DAGRON_TASK_AUTOMOUNT_SA_TOKEN",
    "DAGRON_TASK_SECRET_ENV",
];

/// Ends of a name of the engine's process environment that say where a
/// secret is kept, not what it is (`CI_GITHUB_TOKEN_FILE`,
/// `DAGRON_SECRETS_DIR`).
const WHERE_KEPT: &[&str] = &["_FILE", "_DIR", "_PATH"];

/// Whether a var of the engine's own process environment is masked by its
/// name, with the default patterns: one whose name holds one, unless it is
/// one of [`NOT_SECRETS`] or ends in one of [`WHERE_KEPT`]. Its value is
/// masked where it is not a flag or a number besides. The engine's registry
/// of its settings is held to this: none of them that is not a secret is
/// masked.
pub fn inherited_by_name(name: &str) -> bool {
    let patterns: Vec<String> = DEFAULT_PATTERNS.iter().map(|s| s.to_string()).collect();
    names_a_secret(name, &patterns) && !named_a_setting(name)
}

/// Whether `name` holds one of `patterns`, case-insensitively.
fn names_a_secret(name: &str, patterns: &[String]) -> bool {
    let name = name.to_uppercase();
    patterns.iter().any(|p| name.contains(p.as_str()))
}

/// Whether a name of the engine's process environment is one of
/// [`NOT_SECRETS`], or ends in one of [`WHERE_KEPT`].
fn named_a_setting(name: &str) -> bool {
    let name = name.to_uppercase();
    NOT_SECRETS.contains(&name.as_str()) || WHERE_KEPT.iter().any(|end| name.ends_with(end))
}

/// Whether a value of the engine's process environment is a flag or a
/// number (`true`, `off`, `3600`), which no secret is, and which masked
/// would be every one of it a task prints.
fn a_flag(value: &str) -> bool {
    value.chars().all(|c| c.is_ascii_digit())
        || ["true", "false", "yes", "no", "on", "off"]
            .iter()
            .any(|flag| value.eq_ignore_ascii_case(flag))
}

/// Passwords of examples and local setups. Each is the word itself as often
/// as a password, and masked alone would be masked wherever a task prints
/// the word: a URL that holds one is masked by its `user:password` instead.
const PLACEHOLDERS: &[&str] = &[
    "password",
    "passwd",
    "pass",
    "secret",
    "changeme",
    "change_me",
    "example",
    "test",
    "admin",
    "root",
    "postgres",
    "guest",
    "user",
    "default",
];

/// Whether a credential read out of a URL is masked alone, wherever a task
/// prints it, as the value of a sensitive env var is: one of [`MIN_LEN`]
/// characters or more that is not the user's name, nor one of
/// [`PLACEHOLDERS`], nor a character over and over (`xxxx`, `****`), nor a
/// template (`${DB_PASS}`, `<password>`, `{{ pw }}`).
fn masked_alone(secret: &str, user: &str) -> bool {
    let mut chars = secret.chars();
    let first = chars.next();
    secret.chars().count() >= MIN_LEN
        && !secret.eq_ignore_ascii_case(user)
        && !PLACEHOLDERS.iter().any(|p| secret.eq_ignore_ascii_case(p))
        && !chars.all(|c| Some(c) == first)
        && !secret.starts_with(['$', '<', '{'])
}

/// `s` with its `%XX` escapes decoded, where it has any and they decode to
/// UTF-8.
fn percent_decoded(s: &str) -> Option<String> {
    if !s.contains('%') {
        return None;
    }
    let hex = |b: Option<&u8>| b.and_then(|&b| (b as char).to_digit(16));
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if let (Some(high), Some(low)) = (hex(bytes.get(i + 1)), hex(bytes.get(i + 2))) {
                out.push((high * 16 + low) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok().filter(|decoded| decoded != s)
}

/// What is secret in each URL in `value` (`scheme://…`), whatever the
/// value's name, so that a URL a task prints keeps all but it:
///
/// - **Its password** (`postgres://app:***@db:5432/app`), as it is and
///   percent-decoded, where it is masked alone ([`masked_alone`]): a task
///   that prints the password alone, or a URL it built again from its parts,
///   shows it no more than the URL.
/// - **Its `user:password`**, where the password is not masked alone (`x`,
///   `pass`, the user's own name): the URL is masked to `scheme://***@host`,
///   and the word it is is not masked wherever else it is printed.
/// - **The value of a query parameter whose name names a secret**, as an env
///   var's would (`?sslpassword=…`, `?access_token=…`), on the same terms,
///   or the `name=value` where it is not masked alone.
///
/// A user with no password (`user@host`) or an empty one (`user:@host`) is
/// no secret, and a URL with neither credentials nor such a parameter has
/// nothing masked.
fn url_secrets(value: &str, patterns: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut from = 0;
    while let Some(found) = value[from..].find("://") {
        let at = from + found;
        from = at + 3;
        // Bytes, not chars: the character before a scheme can be several bytes
        // long (`“https://…`), and one past its first byte is inside it. Any
        // byte of it ends the scheme, so one past the last is a boundary.
        let scheme_from = value.as_bytes()[..at]
            .iter()
            .rposition(|b| !(b.is_ascii_alphanumeric() || b"+.-".contains(b)))
            .map_or(0, |i| i + 1);
        if !value[scheme_from..at].starts_with(|c: char| c.is_ascii_alphabetic()) {
            continue;
        }
        let rest = &value[from..];
        // A quote ends a URL, a typographic one too (`“https://…?token=…”`):
        // were it read into the URL, its last value would be masked only where
        // the quote follows it.
        let url = &rest[..rest
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '“' | '”' | '‘' | '’'))
            .unwrap_or(rest.len())];
        let authority_end = url.find(['/', '?', '#']).unwrap_or(url.len());
        let authority = &url[..authority_end];
        if let Some((user, password)) = authority
            .rfind('@')
            .and_then(|i| authority[..i].split_once(':'))
        {
            if !password.is_empty() {
                let alone: Vec<String> = std::iter::once(password.to_string())
                    .chain(percent_decoded(password))
                    .filter(|p| masked_alone(p, user))
                    .collect();
                if alone.is_empty() {
                    out.push(format!("{user}:{password}"));
                }
                out.extend(alone);
            }
        }
        let Some(query) = url[authority_end..].split_once('?').map(|(_, q)| q) else {
            continue;
        };
        let query = query.split('#').next().unwrap_or_default();
        for (name, secret) in query.split('&').filter_map(|pair| pair.split_once('=')) {
            if secret.is_empty() || !names_a_secret(name, patterns) {
                continue;
            }
            // The last value of a URL in prose can take in what closes it
            // (`(…?token=…)`, `<…>`, a sentence's `.`): it is masked as read,
            // and without that, as a task prints it alone.
            let bare = secret.trim_end_matches([')', ']', '}', '>', ',', '.', ';', ':', '!', '?']);
            let alone: Vec<String> = [secret, bare]
                .into_iter()
                .filter(|s| !s.is_empty())
                .flat_map(|s| std::iter::once(s.to_string()).chain(percent_decoded(s)))
                .filter(|s| masked_alone(s, ""))
                .collect();
            if alone.is_empty() {
                out.push(format!("{name}={secret}"));
            }
            out.extend(alone);
        }
    }
    out
}

/// A set of secret literals to mask out of task output. Cheap to build
/// per-dispatch; a no-op (borrows its input) when nothing sensitive is present.
#[derive(Debug, Default, Clone)]
pub struct Redactor {
    /// Secret values, de-duplicated and sorted longest-first so a value that
    /// contains another is masked before its substring.
    values: Vec<String>,
}

impl Redactor {
    /// Build a redactor for one task from its declared `env` and the
    /// engine's own process environment, which a task may inherit.
    pub fn from_task_env(task_env: &[EnvVar]) -> Self {
        let process: Vec<(String, String)> = std::env::vars_os()
            .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
            .collect();
        Self::build(
            task_env,
            &process,
            std::env::var("DAGRON_SENSITIVE_ENV_PATTERNS").ok(),
            std::env::var("DAGRON_REDACT_ENV").ok(),
        )
    }

    /// Testable core: `process` is the engine's process environment, and
    /// the two config strings are the raw `DAGRON_SENSITIVE_ENV_PATTERNS` /
    /// `DAGRON_REDACT_ENV`.
    fn build(
        task_env: &[EnvVar],
        process: &[(String, String)],
        patterns_cfg: Option<String>,
        redact_env_cfg: Option<String>,
    ) -> Self {
        let patterns: Vec<String> = match patterns_cfg {
            // Explicitly set (even empty) overrides the defaults; empty ⇒ no
            // name-based masking.
            Some(raw) => raw
                .split(',')
                .map(|p| p.trim().to_uppercase())
                .filter(|p| !p.is_empty())
                .collect(),
            None => DEFAULT_PATTERNS.iter().map(|s| s.to_string()).collect(),
        };

        let redact_env: Vec<&str> = redact_env_cfg
            .as_deref()
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|k| !k.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        let mut values: Vec<String> = Vec::new();
        // 1. Task env vars whose name looks sensitive, any var resolved from a
        //    secret (`value_from`) — explicitly a secret, so masked whatever its
        //    name — and any `DAGRON_REDACT_ENV` names.
        for e in task_env {
            if e.value_from.is_some()
                || names_a_secret(&e.name, &patterns)
                || redact_env.contains(&e.name.as_str())
            {
                values.push(e.value.clone());
            }
        }
        // 2. The engine's own vars, which a task the local executor runs
        //    unisolated inherits: those `DAGRON_REDACT_ENV` names (always
        //    masked), and those whose name looks sensitive, but for a setting
        //    that names a secret and holds none, a flag or a number.
        for (name, value) in process {
            if redact_env.contains(&name.as_str())
                || (names_a_secret(name, &patterns) && !named_a_setting(name) && !a_flag(value))
            {
                values.push(value.clone());
            }
        }
        // 3. In a value of several lines, the value of each line whose key
        //    names a secret as an env var's name would.
        let named: Vec<String> = values
            .iter()
            .filter(|v| v.contains('\n'))
            .flat_map(|v| v.lines().filter_map(|line| named_value(line, &patterns)))
            .map(str::to_string)
            .collect();
        values.extend(named);
        // 4. What is secret in a URL, in any value of the task's or the
        //    engine's, whatever its name: a `DATABASE_URL`'s password.
        let in_urls: Vec<String> = task_env
            .iter()
            .map(|e| e.value.as_str())
            .chain(process.iter().map(|(_, value)| value.as_str()))
            .filter(|value| value.contains("://"))
            .flat_map(|value| url_secrets(value, &patterns))
            .collect();
        values.extend(in_urls);

        Self {
            values: masked(values),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The length of the longest value this masks, in bytes.
    pub fn longest(&self) -> usize {
        self.values.first().map_or(0, String::len)
    }

    /// How far into `text` a value this masks could reach that began
    /// before it: the longest beginning of `text` that is an end of one,
    /// shorter than it.
    pub fn reach(&self, text: &str) -> usize {
        let text = text.as_bytes();
        let mut most = 0;
        for v in &self.values {
            let v = v.as_bytes();
            let head = &text[..text.len().min(v.len() - 1)];
            // How much of each beginning of `head` is also its own end, then
            // `v` read against it: what of `head` it ends on.
            let mut back = vec![0; head.len()];
            for i in 1..head.len() {
                let mut k = back[i - 1];
                while k > 0 && head[i] != head[k] {
                    k = back[k - 1];
                }
                if head[i] == head[k] {
                    k += 1;
                }
                back[i] = k;
            }
            let mut k = 0;
            for &b in v {
                while k > 0 && (k == head.len() || head[k] != b) {
                    k = back[k - 1];
                }
                if k < head.len() && head[k] == b {
                    k += 1;
                }
            }
            most = most.max(k);
        }
        most
    }

    /// Where `text` can be cut, at `at` or past it, without cutting in two
    /// a value this masks: `at`, or the end of the last of them that spans
    /// it, and so on from there, one being able to end inside another.
    pub fn clear_cut(&self, text: &str, at: usize) -> usize {
        let floor = |at: usize| {
            let mut at = at.min(text.len());
            while !text.is_char_boundary(at) {
                at -= 1;
            }
            at
        };
        let mut at = floor(at);
        loop {
            let before = at;
            for v in &self.values {
                // Each as far as it goes first: one that overlaps itself
                // ends inside the next of it, in a run of it, and the others
                // are then looked for once, not at each step.
                loop {
                    // One that ends between these began before `at`, so
                    // spans it, and the last ends latest.
                    let from = floor(at.saturating_sub(v.len() - 1));
                    let till = floor(at + v.len() - 1);
                    match text[from..till].rfind(v.as_str()) {
                        Some(start) if from + start + v.len() > at => at = from + start + v.len(),
                        _ => break,
                    }
                }
            }
            if at == before {
                return at;
            }
        }
    }

    /// This redactor, masking `extra` as well: a secret the task's env does
    /// not hold, such as the credential its checkout was fetched with.
    pub fn with_values<I, S>(mut self, extra: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.values.extend(extra.into_iter().map(Into::into));
        self.values = masked(std::mem::take(&mut self.values));
        self
    }

    /// This redactor, masking each line of each value of several lines that
    /// could be secret ([`secret_line`]) on its own as well, without the
    /// space around it: a task's log's, which is masked a line at a time as
    /// it is written.
    pub fn with_lines(mut self) -> Self {
        let lines: Vec<String> = self
            .values
            .iter()
            .filter(|v| v.contains('\n'))
            .flat_map(|v| v.lines().map(str::trim).filter(|line| secret_line(line)))
            .map(str::to_string)
            .collect();
        self.values.extend(lines);
        self.values = masked(std::mem::take(&mut self.values));
        self
    }

    /// Replace every known secret value in `s` with `***`. Borrows `s` unchanged
    /// when nothing matches (the common case), so it is free on secret-less
    /// output.
    pub fn redact<'a>(&self, s: &'a str) -> Cow<'a, str> {
        if self.values.is_empty() || !self.values.iter().any(|v| s.contains(v.as_str())) {
            return Cow::Borrowed(s);
        }
        let mut out = s.to_string();
        for v in &self.values {
            out = out.replace(v.as_str(), "***");
        }
        Cow::Owned(out)
    }
}

/// The values a redactor masks, of `values`: each, none shorter than
/// [`MIN_LEN`]; longest first, so that a value that holds another is masked
/// before it; and each once.
fn masked(mut values: Vec<String>) -> Vec<String> {
    values.retain(|v| v.chars().count() >= MIN_LEN);
    values.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    values.dedup();
    values
}

/// Whether a line of a value of several lines (its space taken off) could
/// be secret, and is masked on its own: one of at least [`MIN_LINE_LEN`]
/// characters, or, where it is a `key: value` (or `key = value`), whose
/// value is, its quotes and a last comma taken off. Not a key with no value
/// (`clusters:`), an INI file's section (`[default]`), nor a PEM key's
/// armour alone on its line (`-----BEGIN …-----`), which is every key's.
fn secret_line(line: &str) -> bool {
    let armour =
        line.starts_with("-----") && line.ends_with("-----") && line.matches("-----").count() == 2;
    let section = line.starts_with('[') && line.ends_with(']');
    let bare_key = line.ends_with(':') && !line.contains(": ");
    if armour || section || bare_key {
        return false;
    }
    let value = match line.split_once(": ").or_else(|| line.split_once(" = ")) {
        Some((key, value)) if !key.trim_start_matches("- ").contains(char::is_whitespace) => value,
        _ => line,
    };
    let value = value
        .trim()
        .trim_end_matches(',')
        .trim_matches(|c| c == '"' || c == '\'');
    value.chars().count() >= MIN_LINE_LEN
}

/// Keys of a file's lines that hold a secret though no sensitive env var's
/// name would be theirs: a kubeconfig's `client-key-data`, a Docker
/// config's `auth`, a key's `passphrase`. A key is one of these, or ends in
/// `_` and one of them, not merely holds one (`author`).
const SECRET_KEYS: &[&str] = &["KEY_DATA", "AUTH", "PASSPHRASE", "IDENTITYTOKEN"];

/// The value of a line of a value of several lines whose key names a secret,
/// as a sensitive env var's name does (it holds one of `patterns`), or is
/// one of [`SECRET_KEYS`], where it is of [`MIN_LINE_LEN`] characters or
/// more: `token: …`, `"private_key_id": "…",`, `password = …`,
/// `AWS_SECRET_ACCESS_KEY=…`, `client-key-data: …`, `"auth": "…"`. None,
/// with no patterns: masking by name is off. The key is the line's up to
/// its first `: `, ` = ` or `=`, of no space, its quotes, a list's `- ` and
/// an `export ` taken off, a `-` in it read as `_`; the value has its
/// quotes and a last comma taken off.
fn named_value<'a>(line: &'a str, patterns: &[String]) -> Option<&'a str> {
    let line = line.trim();
    let line = line.strip_prefix("- ").unwrap_or(line);
    let line = line.strip_prefix("export ").unwrap_or(line);
    let (at, len) = [": ", " = ", "="]
        .iter()
        .filter_map(|sep| line.find(sep).map(|at| (at, sep.len())))
        .min()?;
    let key = line[..at].trim_matches(|c| c == '"' || c == '\'');
    if key.is_empty() || key.contains(char::is_whitespace) {
        return None;
    }
    let name = key.to_uppercase().replace('-', "_");
    let secret_key = SECRET_KEYS
        .iter()
        .any(|k| name == *k || name.ends_with(&format!("_{k}")));
    if patterns.is_empty() || !(secret_key || patterns.iter().any(|p| name.contains(p.as_str()))) {
        return None;
    }
    let value = line[at + len..]
        .trim()
        .trim_end_matches(',')
        .trim_matches(|c| c == '"' || c == '\'');
    (value.chars().count() >= MIN_LINE_LEN).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> Vec<EnvVar> {
        pairs
            .iter()
            .map(|(n, v)| EnvVar {
                name: n.to_string(),
                value: v.to_string(),
                value_from: None,
            })
            .collect()
    }

    /// A secret of several lines is masked whole, and, in a log, each of its
    /// lines that could be secret on its own: a log masked a line at a time,
    /// as it is written, shows none of those, and one masked whole shows the
    /// secret as one mask. An output is masked with the whole value alone.
    #[test]
    fn each_line_of_a_secret_of_several_is_masked() {
        let key = "-----BEGIN KEY-----\r\nMIIBOgIBAAJBAKj34\nGkxF0d==\nab==\n-----END KEY-----";
        let output = Redactor::build(&env(&[("TLS_PRIVATE_KEY", key)]), &[], None, None);
        let r = output.clone().with_lines();
        let log = format!("before\n{}\nafter\n", key.replace("\r\n", "\n"));
        let by_line: String = log
            .split_inclusive('\n')
            .map(|line| r.redact(line))
            .collect();
        assert_eq!(
            by_line, "before\n-----BEGIN KEY-----\n***\n***\nab==\n-----END KEY-----\nafter\n",
            "a line under the shortest is not masked on its own, nor the armour"
        );
        assert_eq!(r.redact(&format!("x{key}y")), "x***y");
        // An output's redactor masks the whole value alone.
        assert_eq!(output.redact("GkxF0d==\n"), "GkxF0d==\n");
        assert_eq!(output.redact(&format!("x{key}y")), "x***y");
        // A redactor given more values does too.
        let r = Redactor::default().with_values([key]).with_lines();
        assert_eq!(r.redact("GkxF0d==\n"), "***\n");
        // Wherever a line is, whatever is around it.
        assert_eq!(r.redact("    MIIBOgIBAAJBAKj34,\n"), "    ***,\n");
    }

    /// A line of a secret that is its shape, not what is secret in it, is
    /// not masked on its own: so what else a task prints with that shape,
    /// its output a later task reads, is as it was.
    #[test]
    fn a_line_that_is_a_secret_s_shape_is_not_masked_on_its_own() {
        let credential = "{\n    \"type\": \"external_account\",\n    \"credential_source\": {\n        \"file\": \"/var/run/token\"\n        \n    },\n    \"private_key\": \"k3yk3yk3yk3y\"\n}";
        let kubeconfig = "apiVersion: v1\nkind: Config\nclusters:\n- name: default\n  cluster:\n    server: https://10.0.0.1:6443";
        let r = Redactor::build(
            &env(&[("GCP_CREDENTIAL", credential), ("KUBE_TOKEN", kubeconfig)]),
            &[],
            None,
            None,
        )
        .with_lines();
        let output =
            "{\n    \"items\": [\n        {\n            \"name\": \"a\"\n        }\n    ]\n}\n\
                      apiVersion: v1\nkind: Config\n    name: default-token-x\n";
        assert_eq!(r.redact(output), output, "nothing of its shape is masked");
        // What could be secret in it is.
        assert_eq!(r.redact("\"private_key\": \"k3yk3yk3yk3y\""), "***");
        assert_eq!(r.redact("  server: https://10.0.0.1:6443\n"), "  ***\n");
    }

    /// Which lines of a secret could be secret: by their value where they
    /// have a key, else by their length; never the shape around them.
    #[test]
    fn a_line_could_be_secret_by_its_value() {
        for line in [
            "passphrase: correct horse battery staple",
            "client-key-data: LS0tLS1CRUdJTiBSU0E=",
            "\"private_key_id\": \"0a1b2c3d4e5f\",",
            "token = 0a1b2c3d4e5f6a7b",
            "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
            "-----BEGIN KEY----- MIIBOgIBAAJBAKj34 -----END KEY-----",
        ] {
            assert!(secret_line(line), "{line}");
        }
        for line in [
            "",
            "}",
            "kind: Config",
            "- name: default",
            "clusters:",
            "\"credential_source\": {",
            "[default]",
            "-----BEGIN RSA PRIVATE KEY-----",
            "password: S3cr3t!",
        ] {
            assert!(!secret_line(line), "{line}");
        }
    }

    /// The value of a line of a secret of several lines whose key names a
    /// secret is masked on its own, in a log and in an output: a task that
    /// reads it out of the whole and prints it alone shows it no more than
    /// it would the whole. One whose key does not, or that is short, is not.
    #[test]
    fn a_value_whose_key_names_a_secret_is_masked_on_its_own() {
        let kubeconfig = "users:\n- name: kubernetes-admin\n  user:\n    token: abcdefghijkl\n";
        let dotenv = "DB_HOST=db.internal.example\nexport AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMIK7MDENG\nAPI_TOKEN = \"tok_0123456789\"\n";
        let json = "{\n  \"type\": \"service_account\",\n  \"private_key_id\": \"0a1b2c3d4e5f\",\n  \"client_secret\": \"short\"\n}";
        let output = Redactor::build(
            &env(&[
                ("KUBECONFIG_SECRET", kubeconfig),
                ("DOTENV_SECRET", dotenv),
                ("GCP_CREDENTIAL", json),
            ]),
            &[],
            None,
            None,
        );
        let log = output.clone().with_lines();
        for r in [&output, &log] {
            for value in [
                "abcdefghijkl",
                "wJalrXUtnFEMIK7MDENG",
                "tok_0123456789",
                "0a1b2c3d4e5f",
            ] {
                assert_eq!(r.redact(&format!("it is {value}\n")), "it is ***\n");
            }
            for value in [
                "kubernetes-admin",
                "db.internal.example",
                "service_account",
                "short",
            ] {
                assert_eq!(
                    r.redact(&format!("it is {value}\n")),
                    format!("it is {value}\n")
                );
            }
        }
        // An output's line keeps its key; a log's is masked whole, as before.
        assert_eq!(
            output.redact("    token: abcdefghijkl\n"),
            "    token: ***\n"
        );
        assert_eq!(log.redact("    token: abcdefghijkl\n"), "    ***\n");
        // With no name masked by its name, none is masked by its key.
        let secret = EnvVar {
            name: "KUBECONFIG".to_string(),
            value: kubeconfig.to_string(),
            value_from: Some(dagron_core::dag::SecretRef {
                secret: "kubeconfig".to_string(),
                optional: false,
            }),
        };
        let r = Redactor::build(&[secret], &[], Some(String::new()), None);
        assert_eq!(r.redact("abcdefghijkl"), "abcdefghijkl");
    }

    /// Where a text can be cut clear of the secrets in it: where it is
    /// asked, or past the one that would be cut in two, and past one that
    /// one ends in; never inside a character.
    #[test]
    fn a_text_is_cut_clear_of_its_secrets() {
        let r = Redactor::default().with_values(["s3cr3t-token-value", "value-and-more"]);
        // The first secret is at 2..20, and the second at 15..29.
        let text = "a s3cr3t-token-value-and-more b é";
        assert_eq!(r.clear_cut(text, 1), 1);
        assert_eq!(r.clear_cut(text, 2), 2, "at its start, none is cut");
        assert_eq!(r.clear_cut(text, 8), 29, "past it, and the one it ends in");
        assert_eq!(r.clear_cut(text, 20), 29);
        assert_eq!(r.clear_cut(text, 29), 29);
        assert_eq!(r.clear_cut(text, text.len() - 1), text.len() - 2);
        assert_eq!(r.clear_cut(text, 1000), text.len());
        assert_eq!(Redactor::default().clear_cut(text, 8), 8);
        // A run of one that overlaps itself, beside a long one, is cut past
        // whole.
        let r = Redactor::default().with_values(["xxxxxxxx".to_string(), "y".repeat(64 * 1024)]);
        let run = format!("{}z", "x".repeat(256 * 1024));
        assert_eq!(r.clear_cut(&run, 7), run.len() - 1);
        assert_eq!(r.clear_cut(&run, 0), 0);
    }

    /// How far a secret begun before a text could reach into it: the most of
    /// its beginning that is an end of one, never the whole of one.
    #[test]
    fn how_far_a_secret_begun_before_reaches_in() {
        let r = Redactor::default().with_values(["s3cr3t-token-value", "abcabcab"]);
        assert_eq!(r.reach("token-value and on"), 11);
        assert_eq!(r.reach("e and on"), 1);
        assert_eq!(
            r.reach("s3cr3t-token-value and on"),
            0,
            "a whole one is not"
        );
        assert_eq!(r.reach("cabcab and"), 6);
        assert_eq!(r.reach("abcab"), 5, "where it is its own end too");
        assert_eq!(r.reach("abcabcab"), 5, "but not the whole of it");
        assert_eq!(r.reach("plain"), 0);
        assert_eq!(r.reach(""), 0);
        assert_eq!(Redactor::default().reach("token-value"), 0);
        // The cut past it, where what follows it is a whole one.
        assert_eq!(r.clear_cut("abcabcab", r.reach("abcabcab")), 8);
    }

    /// Which lines' values are masked by their key, and what of them.
    #[test]
    fn a_named_value_is_the_line_s_after_its_key() {
        let patterns: Vec<String> = DEFAULT_PATTERNS.iter().map(|s| s.to_string()).collect();
        for (line, value) in [
            ("token: abcdefghijkl", "abcdefghijkl"),
            ("  - access-key: \"AKIAABCDEFGH\",", "AKIAABCDEFGH"),
            ("password = 'correct horse'", "correct horse"),
            ("export GITHUB_TOKEN=ghp_0123456789", "ghp_0123456789"),
            ("db_password=a=b=c=d=e", "a=b=c=d=e"),
            ("\"private_key\": \"k3yk3yk3yk3y\"", "k3yk3yk3yk3y"),
            (
                "client-key-data: LS0tLS1CRUdJTiBSU0E=",
                "LS0tLS1CRUdJTiBSU0E=",
            ),
            ("\"auth\": \"dXNlcjpwYXNzd29yZA==\"", "dXNlcjpwYXNzd29yZA=="),
            ("_auth=dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
            ("passphrase: correct horse battery", "correct horse battery"),
            (
                "\"identitytoken\": \"eyJhbGciOiJIUzI1\"",
                "eyJhbGciOiJIUzI1",
            ),
        ] {
            assert_eq!(named_value(line, &patterns), Some(value), "{line}");
            assert_eq!(named_value(line, &[]), None, "masking by name is off");
        }
        for line in [
            "",
            "token:",
            "token: short",
            "name: kubernetes-admin",
            "[secret_section]",
            "my token = abcdefghijkl",
            "https://user:password@example.com/repository",
            "-----BEGIN PRIVATE KEY-----",
            "author: someone of a long name",
            "authority: https://login.example.com",
            "client-certificate-data: LS0tLS1CRUdJTiBDRVJU",
        ] {
            assert_eq!(named_value(line, &patterns), None, "{line}");
        }
    }

    #[test]
    fn masks_sensitively_named_task_env() {
        let r = Redactor::build(
            &env(&[
                ("API_TOKEN", "sk-abcdef123456"),
                ("REGION", "us-east-1"),
                ("DB_PASSWORD", "hunter2!!"),
            ]),
            &[],
            None,
            None,
        );
        let out = r.redact("connected with sk-abcdef123456 to us-east-1 pw=hunter2!!");
        assert_eq!(out, "connected with *** to us-east-1 pw=***");
    }

    #[test]
    fn short_values_and_nonsensitive_names_are_left_alone() {
        let r = Redactor::build(
            &env(&[("APP_KEY", "1"), ("REGION", "us-east-1")]),
            &[],
            None,
            None,
        );
        // "1" is below MIN_LEN; REGION isn't a sensitive name.
        assert!(r.is_empty());
        assert_eq!(r.redact("region us-east-1 key 1"), "region us-east-1 key 1");
    }

    #[test]
    fn custom_patterns_override_defaults() {
        // Only WITCHCRAFT is sensitive now; TOKEN no longer is.
        let r = Redactor::build(
            &env(&[
                ("MY_TOKEN", "tok-longvalue"),
                ("WITCHCRAFT_VAL", "abracadabra"),
            ]),
            &[],
            Some("WITCHCRAFT".to_string()),
            None,
        );
        assert_eq!(r.redact("tok-longvalue abracadabra"), "tok-longvalue ***");
    }

    #[test]
    fn empty_patterns_disable_name_masking_but_redact_env_still_works() {
        let r = Redactor::build(
            &env(&[("API_TOKEN", "tok-longvalue")]),
            &[(
                "DATABASE_URL".to_string(),
                "postgres://u:p@host/db".to_string(),
            )],
            Some(String::new()), // disable name-based masking
            Some("DATABASE_URL".to_string()),
        );
        assert_eq!(
            r.redact("url postgres://u:p@host/db token tok-longvalue"),
            "url *** token tok-longvalue"
        );
    }

    #[test]
    fn value_from_secrets_are_masked_regardless_of_name() {
        // A resolved secret ref is masked even though "DEPLOY_KEY" isn't a
        // default sensitive-name pattern.
        let e = EnvVar {
            name: "DEPLOY_KEY".to_string(),
            value: "file-secret-xyz".to_string(),
            value_from: Some(dagron_core::dag::SecretRef {
                secret: "deploy-key".to_string(),
                optional: false,
            }),
        };
        let r = Redactor::build(&[e], &[], None, None);
        assert_eq!(r.redact("key=file-secret-xyz"), "key=***");
    }

    #[test]
    fn overlapping_values_mask_longest_first() {
        // A secret that is a superstring of another must not leave a dangling tail.
        let r = Redactor::build(
            &env(&[("A_TOKEN", "abcdef"), ("B_TOKEN", "abcdefghij")]),
            &[],
            None,
            None,
        );
        assert_eq!(r.redact("x abcdefghij y"), "x *** y");
    }

    fn process(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect()
    }

    /// An API key is masked by its name, `API_KEY` alone or at the end of
    /// one, in any case; and a passphrase. Dummy values only.
    #[test]
    fn an_api_key_is_masked_by_its_name() {
        let r = Redactor::build(
            &env(&[
                ("ANTHROPIC_API_KEY", "sk-ant-dummy-0001"),
                ("OPENAI_API_KEY", "sk-dummy-0002"),
                ("API_KEY", "dummy-0003"),
                ("google_api_key", "dummy-0004"),
                ("GPG_PASSPHRASE", "dummy-0005"),
            ]),
            &[],
            None,
            None,
        );
        assert_eq!(
            r.redact("sk-ant-dummy-0001 sk-dummy-0002 dummy-0003 dummy-0004 dummy-0005"),
            "*** *** *** *** ***"
        );
    }

    /// The siblings a secret's name is said with were masked before, and
    /// still are.
    #[test]
    fn a_token_a_secret_and_a_password_are_masked_by_their_name() {
        let r = Redactor::build(
            &env(&[
                ("GITHUB_TOKEN", "dummy-token"),
                ("CLIENT_SECRET", "dummy-secret"),
                ("PGPASSWORD", "dummy-password"),
                ("AWS_ACCESS_KEY_ID", "dummy-access"),
                ("TLS_PRIVATE_KEY", "dummy-private"),
                ("STRIPE_APIKEY", "dummy-apikey"),
            ]),
            &[],
            None,
            None,
        );
        assert_eq!(
            r.redact(
                "dummy-token dummy-secret dummy-password dummy-access dummy-private dummy-apikey"
            ),
            "*** *** *** *** *** ***"
        );
    }

    /// A name that holds `KEY` and says nothing of a secret is not masked,
    /// nor a value too short to be one.
    #[test]
    fn a_key_that_is_no_secret_and_a_short_value_are_left_alone() {
        let r = Redactor::build(
            &env(&[
                ("PUBLIC_KEY", "ssh-ed25519 AAAAdummy"),
                ("KEY_PATH", "/etc/keys/deploy"),
                ("SSH_KEY_PATH", "/home/u/.ssh/id"),
                ("SORT_KEY", "created_at"),
                ("ANTHROPIC_API_KEY", "abc"),
                ("OPENAI_API_KEY", ""),
            ]),
            &process(&[("ANTHROPIC_API_KEY", "xyz"), ("OPENAI_API_KEY", "")]),
            None,
            None,
        );
        assert!(r.is_empty(), "{r:?}");
        assert_eq!(r.redact("abc xyz created_at"), "abc xyz created_at");
    }

    /// A key the engine holds and a task inherits is masked by its name,
    /// as one the task declares is.
    #[test]
    fn an_inherited_api_key_is_masked_by_its_name() {
        let r = Redactor::build(
            &[],
            &process(&[
                ("ANTHROPIC_API_KEY", "sk-ant-dummy-inherited"),
                ("DAGRON_JWT_SECRET", "dummy-jwt-secret"),
                ("DAGRON_ENV_KEK", "dummy-kek-0123456789"),
                ("DAGRON_ENV_KEK_OLD", "dummy-kek-old-0123"),
                (
                    "DOCKER_AUTH_CONFIG",
                    "{\"auths\":{\"r\":{\"auth\":\"ZHVtbXk=\"}}}",
                ),
                ("DAGRON_ENV_KEK_PROVIDER", "local"),
                ("HOME", "/home/dagron"),
            ]),
            None,
            None,
        );
        assert_eq!(
            r.redact("key sk-ant-dummy-inherited jwt dummy-jwt-secret home /home/dagron"),
            "key *** jwt *** home /home/dagron"
        );
        assert_eq!(
            r.redact("dummy-kek-0123456789 dummy-kek-old-0123 local"),
            "*** *** local",
            "a KEK is masked, its provider is not"
        );
        assert_eq!(
            r.redact("{\"auths\":{\"r\":{\"auth\":\"ZHVtbXk=\"}}}"),
            "***"
        );
        // Not with masking by name off.
        let r = Redactor::build(
            &[],
            &process(&[("ANTHROPIC_API_KEY", "sk-ant-dummy-inherited")]),
            Some(String::new()),
            None,
        );
        assert!(r.is_empty());
    }

    /// What of the engine's environment names a secret and holds none is
    /// not masked: its working directory, its own settings of that kind,
    /// where a secret is kept, a flag and a number. Each would mask what
    /// many a task prints that is no secret.
    #[test]
    fn an_inherited_setting_that_names_a_secret_is_left_alone() {
        let r = Redactor::build(
            &[],
            &process(&[
                ("PWD", "/home/dagron"),
                ("OLDPWD", "/home"),
                ("DAGRON_TASK_SECRET_ENV", "secret"),
                ("DAGRON_IMAGE_PULL_SECRETS", "regcred"),
                ("DAGRON_TASK_AUTOMOUNT_SA_TOKEN", "false"),
                ("DAGRON_SECRETS_DIR", "/run/dagron/secrets"),
                ("CI_GITHUB_TOKEN_FILE", "/etc/dagron-ci/token"),
                ("SERVICE_ACCOUNT_TOKEN_PATH", "/var/run/token"),
                ("DAGRON_OIDC_TOKEN_SECS", "3600"),
                ("DAGRON_MCP_ALLOW_PLAINTEXT_TOKEN", "TRUE"),
            ]),
            None,
            None,
        );
        assert!(r.is_empty(), "{r:?}");
        // A task's own var of one of those names is masked as before.
        let r = Redactor::build(
            &env(&[("DAGRON_TASK_SECRET_ENV", "dummy-value")]),
            &[],
            None,
            None,
        );
        assert_eq!(r.redact("dummy-value"), "***");
        assert!(inherited_by_name("ANTHROPIC_API_KEY"));
        assert!(inherited_by_name("db_password"));
        for name in [
            "PWD",
            "DAGRON_TASK_SECRET_ENV",
            "DAGRON_ENV_KEK_PROVIDER",
            "CI_GITHUB_TOKEN_FILE",
            "HOME",
            "PUBLIC_KEY",
        ] {
            assert!(!inherited_by_name(name), "{name}");
        }
    }

    /// A name `DAGRON_REDACT_ENV` lists is masked wherever its value comes
    /// from: the engine's environment, the task's own, or both with values
    /// of their own. Whatever the name, and a flag too: it was asked for.
    #[test]
    fn a_redact_env_name_is_masked_inherited_or_declared() {
        let only = |task: &[(&str, &str)], engine: &[(&str, &str)]| {
            Redactor::build(
                &env(task),
                &process(engine),
                None,
                Some(" ANTHROPIC_API_KEY , MY_DSN".to_string()),
            )
        };
        let declared = only(&[("MY_DSN", "postgres://u:dummy@h/db")], &[]);
        assert_eq!(declared.redact("dsn postgres://u:dummy@h/db"), "dsn ***");
        let inherited = only(&[], &[("MY_DSN", "postgres://u:dummy@h/db")]);
        assert_eq!(inherited.redact("dsn postgres://u:dummy@h/db"), "dsn ***");
        let both = only(
            &[("ANTHROPIC_API_KEY", "sk-ant-dummy-task")],
            &[("ANTHROPIC_API_KEY", "sk-ant-dummy-engine")],
        );
        assert_eq!(
            both.redact("sk-ant-dummy-task sk-ant-dummy-engine"),
            "*** ***"
        );
        // With masking by name off, as it was asked for by name.
        let r = Redactor::build(
            &env(&[("MY_DSN", "postgres://u:dummy@h/db")]),
            &[],
            Some(String::new()),
            Some("MY_DSN".to_string()),
        );
        assert_eq!(r.redact("postgres://u:dummy@h/db"), "***");
        let flag = only(&[], &[("MY_DSN", "true")]);
        assert_eq!(flag.redact("true"), "***");
    }

    /// A URL's password is masked whatever the value's name, declared or
    /// inherited, in the URL and alone; the rest of the URL is kept.
    #[test]
    fn a_url_s_password_is_masked_whatever_its_name() {
        let r = Redactor::build(
            &env(&[("DATABASE_URL", "postgres://app:dummy-pw-0001@db:5432/app")]),
            &process(&[
                ("MQTT_URL", "mqtt://broker:dummy-pw-0002@mqtt.local:1883"),
                ("REDIS_URL", "redis://:dummy-pw-0003@cache:6379/0"),
                ("HTTPS_PROXY", "http://proxy-user:dummy-pw-0004@proxy:3128"),
                (
                    "AZURE_STORE",
                    "https://acct:dummy-pw-0005@blob.example.net/c",
                ),
            ]),
            None,
            None,
        );
        for (printed, shown) in [
            (
                "postgres://app:dummy-pw-0001@db:5432/app",
                "postgres://app:***@db:5432/app",
            ),
            ("pw=dummy-pw-0001", "pw=***"),
            (
                "mqtt://broker:dummy-pw-0002@mqtt.local:1883",
                "mqtt://broker:***@mqtt.local:1883",
            ),
            (
                "redis://:dummy-pw-0003@cache:6379/0",
                "redis://:***@cache:6379/0",
            ),
            ("dummy-pw-0004 dummy-pw-0005", "*** ***"),
            ("app@db broker proxy-user", "app@db broker proxy-user"),
        ] {
            assert_eq!(r.redact(printed), shown, "{printed}");
        }
    }

    /// A percent-encoded password is masked as it is and decoded; several
    /// URLs in one value are each read.
    #[test]
    fn a_percent_encoded_password_and_a_list_of_urls() {
        let r = Redactor::build(
            &env(&[(
                "BROKERS",
                "amqp://u:dummy%40pw%2F01@a:5672/v, amqp://u:dummy-pw-0002@b:5672/v",
            )]),
            &[],
            None,
            None,
        );
        assert_eq!(r.redact("amqp://u:dummy%40pw%2F01@a"), "amqp://u:***@a");
        assert_eq!(r.redact("it is dummy@pw/01"), "it is ***");
        assert_eq!(r.redact("dummy-pw-0002"), "***");
    }

    /// A character of several bytes right before a scheme (a quote of a
    /// prose value, CJK, an emoji) ends the scheme, and the URL is read: the
    /// build does not panic on where the scheme starts.
    #[test]
    fn a_url_after_a_character_of_several_bytes_is_read() {
        let r = Redactor::build(
            &env(&[
                ("NOTE", "see “https://u:dummy-pw-0001@h/x” for it"),
                ("CJK", "数据库postgres://app:dummy-pw-0002@db/app"),
            ]),
            &process(&[("EMOJI", "🔑redis://:dummy-pw-0003@cache:6379")]),
            None,
            None,
        );
        assert_eq!(
            r.redact("“https://u:dummy-pw-0001@h/x”"),
            "“https://u:***@h/x”"
        );
        assert_eq!(r.redact("dummy-pw-0002 dummy-pw-0003"), "*** ***");
    }

    /// A URL quoted or bracketed in prose: its last value is masked without
    /// what closes it, so a task that prints the value alone shows `***`.
    #[test]
    fn a_url_in_prose_does_not_take_in_what_closes_it() {
        let r = Redactor::build(
            &env(&[
                (
                    "NOTE",
                    "see “https://h.example.com/?token=dummy-tok-0001” for it",
                ),
                (
                    "ALSO",
                    "(see https://h.example.com/x?access_token=dummy-tok-0002).",
                ),
            ]),
            &[],
            None,
            None,
        );
        assert_eq!(
            r.redact("“https://h.example.com/?token=dummy-tok-0001”"),
            "“https://h.example.com/?token=***”"
        );
        assert_eq!(r.redact("dummy-tok-0001 dummy-tok-0002"), "*** ***");
        let prose = r.redact("(see https://h.example.com/x?access_token=dummy-tok-0002).");
        assert!(!prose.contains("dummy-tok"), "{prose}");
    }

    /// A URL with no password, an empty one, or no credentials at all has
    /// nothing masked: neither the URL nor the user's name.
    #[test]
    fn a_url_with_no_password_masks_nothing() {
        let r = Redactor::build(
            &env(&[
                ("REPO", "ssh://git@github.com/acme/widgets.git"),
                ("DB", "postgres://app:@db:5432/app"),
                ("SITE", "https://example.com/path?q=1#frag"),
                ("NOT_A_URL", "://dummy:pw@x"),
            ]),
            &process(&[(
                "DAGRON_CHECKOUT_TOKEN_URL",
                "https://mint.example.com/token",
            )]),
            None,
            None,
        );
        assert!(r.is_empty(), "{r:?}");
    }

    /// A weak password (short, a placeholder, the user's own name, one
    /// character over and over, a template) is not masked alone, which would
    /// mask the word wherever it is printed: the URL is masked by its
    /// `user:password`, and the user with it.
    #[test]
    fn a_weak_password_masks_the_url_and_not_the_word() {
        let r = Redactor::build(
            &env(&[
                ("A_URL", "postgres://app:x@db/app"),
                ("B_URL", "postgres://svc:pass@db/app"),
                ("C_URL", "postgres://dagron:dagron@postgres:5432/workflow"),
                ("D_URL", "postgres://ops:xxxxxx@db/app"),
                ("E_URL", "postgres://ci:${DB_PASS}@db/app"),
            ]),
            &[],
            None,
            None,
        );
        assert_eq!(r.redact("postgres://app:x@db/app"), "postgres://***@db/app");
        assert_eq!(
            r.redact("postgres://svc:pass@db/app"),
            "postgres://***@db/app"
        );
        assert_eq!(
            r.redact("postgres://dagron:dagron@postgres:5432/workflow"),
            "postgres://***@postgres:5432/workflow"
        );
        assert_eq!(r.redact("postgres://ops:xxxxxx@db"), "postgres://***@db");
        assert_eq!(r.redact("postgres://ci:${DB_PASS}@db"), "postgres://***@db");
        let words = "x pass a passing dagron run xxxxxx ${DB_PASS}";
        assert_eq!(r.redact(words), words, "no word is masked alone");
    }

    /// A query parameter that names a secret is masked, its name kept; one
    /// that does not is not.
    #[test]
    fn a_query_parameter_that_names_a_secret_is_masked() {
        let r = Redactor::build(
            &env(&[(
                "PG_DSN",
                "postgres://db:5432/app?sslmode=verify-full&sslpassword=dummy-key-pass&application_name=etl",
            )]),
            &process(&[
                ("HOOK", "https://hooks.example.com/x?access_token=dummy-tok-0001#top"),
                ("WEAK", "https://h.example.com/?password=pass"),
            ]),
            None,
            None,
        );
        assert_eq!(
            r.redact("?sslmode=verify-full&sslpassword=dummy-key-pass&application_name=etl"),
            "?sslmode=verify-full&sslpassword=***&application_name=etl"
        );
        assert_eq!(r.redact("access_token=dummy-tok-0001"), "access_token=***");
        assert_eq!(r.redact("/?password=pass"), "/?***");
        assert_eq!(r.redact("pass verify-full etl"), "pass verify-full etl");
        // With masking by name off, a parameter's name names nothing.
        let r = Redactor::build(
            &[],
            &process(&[(
                "HOOK",
                "https://h.example.com/x?access_token=dummy-tok-0001",
            )]),
            Some(String::new()),
            None,
        );
        assert!(r.is_empty(), "{r:?}");
    }
}
