//! dagron-api's slice of central settings management (docs/LOW_LATENCY.md §5).
//!
//! The API edge is configured by environment variables only — its deployment
//! surface (Helm / compose) is already the reviewed file. What this module
//! adds is the same *governance* the engine got: a registry of every knob this
//! process reads, an effective-configuration line at startup, and a stable
//! fingerprint so a fleet can alert when one replica's configuration drifts
//! from the reviewed set. (The `DAGRON_CONFIG` file/profile layer stays an
//! engine feature — every profile knob is an engine knob.)
//!
//! Per-request `env::var` reads elsewhere in this crate are memoized through
//! `OnceLock` (see `ratelimit`, `login`, `gitrepos`): a process's environment
//! never changes after boot, so reading it per request bought nothing and made
//! the effective configuration harder to reason about. Boot-immutable is the
//! policy, matching the engine.

use std::sync::OnceLock;

/// Every env var this binary reads, with the default shown when unset and
/// whether the value is a secret. Keep sorted; docs/CONFIG.md mirrors it.
pub struct Knob {
    pub name: &'static str,
    // Written down beside the name for the reader (docs/CONFIG.md mirrors
    // it); nothing in the binary prints it.
    #[allow(dead_code)]
    pub default: &'static str,
    pub redact: bool,
}

const K: fn(&'static str, &'static str) -> Knob =
    |name, default| Knob { name, default, redact: false };
const KR: fn(&'static str, &'static str) -> Knob =
    |name, default| Knob { name, default, redact: true };

pub fn knobs() -> &'static [Knob] {
    static KNOBS: OnceLock<Vec<Knob>> = OnceLock::new();
    KNOBS.get_or_init(|| {
        vec![
            // How many open action intents a proposer (0 is no cap), and a
            // target (1 alone: any other value stops the start), may hold.
            K("DAGRON_ACTIONS_OPEN_PER_PROPOSER", "10"),
            K("DAGRON_ACTIONS_OPEN_PER_TARGET", "1"),
            // Days a final action intent's decided plan is kept (0 for good).
            K("DAGRON_ACTIONS_PLAN_RETENTION_DAYS", "90"),
            // Who may propose an action: nobody unless on, and then the
            // groups named, or any session but a viewer's (`*`); on with
            // none set stops the start.
            K("DAGRON_ACTIONS_PROPOSE", "off"),
            K(
                "DAGRON_ACTIONS_PROPOSERS",
                "— (required when proposing is on)",
            ),
            // The action sweeper: seconds between its passes (0 off).
            K("DAGRON_ACTIONS_SWEEP_SECS", "10"),
            // How long after its proposal an action's plan may be executed.
            K("DAGRON_ACTION_PLAN_TTL_SECS", "600"),
            KR("DAGRON_ADMIN_EMAIL", "— (no admin seed)"),
            K("DAGRON_ADMIN_NAME", "Administrator"),
            KR("DAGRON_ADMIN_PASSWORD", "— (no admin seed)"),
            // Where it listens, over PORT: a socket address, such as
            // 127.0.0.1:8080 to keep the API on this machine.
            K("DAGRON_API_ADDR", "— (every interface, at PORT)"),
            K("DAGRON_ARTIFACT_DIR", "— (artifact API off)"),
            K("DAGRON_ARTIFACT_MAX_BYTES", "134217728 (128 MiB)"),
            K("DAGRON_ARTIFACT_PRESIGN", "on (where the store signs)"),
            K("DAGRON_ARTIFACT_PRESIGN_SECS", "900"),
            K("DAGRON_ARTIFACT_RETENTION_DAYS", "— (artifacts are kept)"),
            K("DAGRON_ARTIFACT_SWEEP_SECS", "300 (0 disables)"),
            K("DAGRON_ARTIFACT_SYNC_SECS", "60 (0 disables)"),
            K("DAGRON_ARTIFACT_TIER", "— (tiering off)"),
            K("DAGRON_ARTIFACT_UPLINK_BYTES_PER_DAY", "— (unlimited)"),
            K("DAGRON_ARTIFACT_URL", "— (cloud artifact reads off)"),
            KR("DAGRON_AUDIT_SINK_TOKEN", "—"),
            KR("DAGRON_AUDIT_SINK_URL", "— (no central sink)"),
            // The store a GitHub workflow's artifacts are in, as the engine's.
            K(
                "DAGRON_CACHE_URL",
                "— (workflow artifacts listed, not downloaded)",
            ),
            // Where the console's run requests are relayed (POST /api/ci/runs),
            // and whether the caller's credential may go there over http://.
            K("DAGRON_CI_ALLOW_PLAINTEXT_CREDENTIAL", "false"),
            KR("DAGRON_CI_URL", "— (CI run relay off)"),
            K("DAGRON_COOKIE_SECURE", "true"),
            // Origins besides this API's own a cookie session's write may
            // come from (csrf.rs); a list that does not parse stops the start.
            K("DAGRON_CSRF_TRUSTED_ORIGINS", "— (this API's own origin only)"),
            K("DAGRON_DB_ACQUIRE_TIMEOUT_MS", "10000"),
            K("DAGRON_DB_MAX_CONNECTIONS", "8"),
            K("DAGRON_DB_MIN_CONNECTIONS", "0 (no warm floor)"),
            K("DAGRON_DB_TEST_BEFORE_ACQUIRE", "true"),
            // The KEK/KMS envelope family (dagron-crypto, docs/CONFIG.md
            // "Encryption at rest"): this binary encrypts environment secrets
            // on write and serves `POST /api/artifacts/rotate`, which reads
            // the `*_OLD` twins for the retiring KEK — so the fingerprint
            // must cover a rotation in flight. Same rows as the engine's
            // registry; key material redacted, selectors/ids/commands shown.
            KR("DAGRON_ENV_KEK", "— (local provider only)"),
            KR("DAGRON_ENV_KEK_OLD", "— (rotation source off)"),
            K("DAGRON_ENV_KEK_PROVIDER", "— (v1 single-key path)"),
            K("DAGRON_ENV_KEK_PROVIDER_OLD", "— (rotation source off)"),
            K("DAGRON_ENV_KMS_ID", "provider default"),
            K("DAGRON_ENV_KMS_ID_OLD", "provider default"),
            K("DAGRON_ENV_KMS_KEY_ID", "—"),
            K("DAGRON_ENV_KMS_KEY_ID_OLD", "—"),
            K("DAGRON_ENV_KMS_KEY_VERSION", "—"),
            K("DAGRON_ENV_KMS_KEY_VERSION_OLD", "—"),
            K("DAGRON_ENV_KMS_TIMEOUT_SECS", "30"),
            K("DAGRON_ENV_KMS_UNWRAP_CMD", "— (command provider only)"),
            K("DAGRON_ENV_KMS_UNWRAP_CMD_OLD", "—"),
            KR("DAGRON_ENV_KMS_VAULT_URL", "—"),
            KR("DAGRON_ENV_KMS_VAULT_URL_OLD", "—"),
            K("DAGRON_ENV_KMS_WRAP_CMD", "— (command provider only)"),
            K("DAGRON_ENV_KMS_WRAP_CMD_OLD", "—"),
            KR("DAGRON_ENV_SECRET_KEY", "— (env-secret store off)"),
            // The `source` of the test CloudEvent the notification settings
            // send, as the engine's own.
            K("DAGRON_EVENTS_SOURCE", "/dagron"),
            K("DAGRON_GIT_ALLOW_INSECURE", "false"),
            KR("DAGRON_JWT_SECRET", "(required, ≥32 chars)"),
            // What a remote runner's task may keep of its log, as the engine
            // reads it for its own tasks.
            // The live log relay: how many runs it follows at once, and the
            // text its streams' channels hold.
            K("DAGRON_LOG_MAX_STREAMS", "2048"),
            K("DAGRON_LOG_MAX_TAILS", "256"),
            K("DAGRON_LOG_RELAY_BYTES", "67108864 (64 MiB)"),
            K("DAGRON_LOG_SEGMENT_BYTES", "8388608 (8 MiB)"),
            K("DAGRON_LOG_STORE", "— (each log in its task row)"),
            K("DAGRON_LOG_STREAM_LINGER_MS", "5000"),
            K("DAGRON_LOG_STREAM_POLL_MS", "1000"),
            K("DAGRON_LOG_TASK_CAP_BYTES", "67108864 (64 MiB)"),
            K("DAGRON_LOGIN_RATE_LIMIT", "30"),
            K("DAGRON_LOGIN_RATE_WINDOW_SECS", "60"),
            // How many lost workers a task may have before the session sweep
            // fails it (dagron-core's `db::lost_worker_limit`). The engines'
            // lease sweep reads it too: set it the same on both.
            K("DAGRON_LOST_WORKER_LIMIT", "3 (at least 1)"),
            // How many runs may wait for one workflow's `max_active_runs`
            // (`when_full`). Read where a run is made, and a run is made
            // here as it is in the engine: set it the same on both.
            K("DAGRON_MAX_WAITING_RUNS", "100 (floor 1)"),
            // `GET /api/metrics` in two tiers: what has not finished, and
            // the history.
            K("DAGRON_METRICS_CACHE_SECS", "2 (0 disables)"),
            K(
                "DAGRON_METRICS_HISTORY_CACHE_SECS",
                "300, 0 with DAGRON_METRICS_CACHE_SECS=0 (0 disables)",
            ),
            // The OIDC issuer (`oidc`): its URL, its keys, and how long
            // a token lasts.
            K(
                "DAGRON_OIDC_ISSUER",
                "— (no issuer: a task is given no token)",
            ),
            K("DAGRON_OIDC_KEYS", "— (with DAGRON_OIDC_ISSUER)"),
            // Enterprise: the command that signs with the newest key, a KMS's.
            K("DAGRON_OIDC_SIGN_CMD", "— (the newest key is a private key)"),
            K("DAGRON_OIDC_TOKEN_SECS", "600 (60 to 3600)"),
            K("DAGRON_PW_HASH_CONCURRENCY", "2"),
            K("DAGRON_READY_REQUIRE_LISTENER", "false"),
            K("DAGRON_READY_TIMEOUT_MS", "500 (floor 50)"),
            // A read replica's horizon (SCALE_ROADMAP 1.2).
            K("DAGRON_REPLICA_HORIZON_SECS", "300"),
            // The remote runner protocol (`routes::runner`).
            K("DAGRON_RUNNER_BODY_LIMIT", "16777216 (16 MiB)"),
            K("DAGRON_RUNNER_CLAIM_RECHECK_MS", "1000 (floor 100)"),
            K("DAGRON_RUNNER_MIN_VERSION", "— (any release)"),
            K("DAGRON_RUN_LIST_MAX_DAYS", "0 (off)"),
            K("DAGRON_SESSION_LEASE_SECS", "90 (floor 15)"),
            K("DAGRON_SESSION_TTL_SECS", "604800 (7 days)"),
            K("DAGRON_SHUTDOWN_DRAIN_MS", "15000"),
            // One node: how often live updates read the SQLite file.
            K("DAGRON_SQLITE_POLL_MS", "500 (floor 50; the sqlite build)"),
            // The kube-action step's image, at expansion: the engine's must
            // name the same repository (its executor holds a pod to it).
            K("DAGRON_STEP_KUBE_IMAGE", "— (mancube/dagron-step-kube:<release>)"),
            K("DAGRON_TRUST_PROXY_HEADERS", "false"),
            KR("DATABASE_LISTEN_URL", "— (share the pool DSN)"),
            KR("DATABASE_REPLICA_URL", "— (history read from the primary)"),
            KR("DATABASE_URL", "(required)"),
            K("GC_ARCHIVE_DIR", "— (archive reads off)"),
            K("GC_ARCHIVE_URL", "— (archive reads off)"),
            K("GIT_API_BASE", "https://api.github.com"),
            K("GIT_BASE", "main"),
            K("GIT_PATH_PREFIX", "dags/"),
            KR("GIT_REPO", "— (git sync off)"),
            KR("GITHUB_TOKEN", "— (git sync off)"),
            K("LOG_FORMAT", "full"),
            K("LOG_LEVEL", "info"),
            K("LOG_SPAN_EVENTS", "— (off)"),
            // A submit's in-flight valve, as the engine's POST /runs holds it;
            // off here unless set, where the engine's runs default to 64.
            K("MAX_INFLIGHT_RUNS", "0 (off)"),
            K("MAX_INFLIGHT_RUNS_PER_TEAM", "— (no team capped)"),
            K("MAX_INFLIGHT_TASKS", "0 (off)"),
            // The engine's pools, which a remote runner's claims count
            // against as an engine's do: set them the same on both.
            K("POOLS", "— (no pools)"),
            K("PORT", "8080"),
            K("RUST_LOG", "— (LOG_LEVEL applies)"),
        ]
    })
}

/// Where dagron-api listens: `DAGRON_API_ADDR` where it is set, a socket
/// address such as `127.0.0.1:8080` or `[::1]:8080`, and otherwise every
/// interface at `PORT` (8080 where that is unset or no port). An address that
/// does not parse is an error, not every interface: a mistyped loopback
/// address must not open the API to the network.
pub fn listen_addr(addr: Option<&str>, port: Option<&str>) -> anyhow::Result<std::net::SocketAddr> {
    match addr.map(str::trim).filter(|a| !a.is_empty()) {
        Some(addr) => addr.parse().map_err(|_| {
            anyhow::anyhow!(
                "DAGRON_API_ADDR must be a socket address, such as 127.0.0.1:8080 or [::1]:8080, not {addr:?}"
            )
        }),
        None => {
            let port = port.and_then(|p| p.parse().ok()).unwrap_or(8080);
            Ok(std::net::SocketAddr::from(([0, 0, 0, 0], port)))
        }
    }
}

/// `DAGRON_API_ADDR` as the environment holds it: `None` where it is unset.
/// A value that is not text is an error, as one that does not parse is:
/// unset, it would mean every interface.
pub fn api_addr_var(var: Result<String, std::env::VarError>) -> anyhow::Result<Option<String>> {
    match var {
        Ok(addr) => Ok(Some(addr)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(anyhow::anyhow!(
            "DAGRON_API_ADDR must be a socket address, such as 127.0.0.1:8080, and is not text"
        )),
    }
}

/// Stable fingerprint of the raw effective configuration (FNV-1a 64 over
/// `name=value` in registry order; unset knobs hash as the bare name). Same
/// construction as the engine's, so dashboards treat both uniformly. Drift
/// detection, not a security hash.
pub fn fingerprint() -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut eat = |bytes: &[u8]| {
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    for k in knobs() {
        eat(k.name.as_bytes());
        if let Ok(v) = std::env::var(k.name) {
            eat(b"=");
            eat(v.as_bytes());
        }
        eat(b"\n");
    }
    format!("{h:016x}")
}

/// Every cargo feature the manifest declares that names a part of this binary,
/// in the manifest's order, and whether this build has it. `archive-cloud` is
/// plumbing the three object stores share, and not a part.
const FEATURES: &[(&str, bool)] = &[
    // The datastore, one of the two: what a one-node install is
    // built with is the first thing its startup line says.
    ("postgres", cfg!(feature = "postgres")),
    ("sqlite", cfg!(feature = "sqlite")),
    ("enterprise", cfg!(feature = "enterprise")),
    ("archive-s3", cfg!(feature = "archive-s3")),
    ("archive-gcs", cfg!(feature = "archive-gcs")),
    ("archive-azure", cfg!(feature = "archive-azure")),
    ("otel", cfg!(feature = "otel")),
];

/// The optional parts this binary was built with, as the cargo features that
/// compile them in. A lean build has none. Logged at startup: a setting that
/// needs a part the build lacks is refused only when it is used, and this is
/// how an operator knows what an image can do before asking it to.
pub fn built_with() -> Vec<&'static str> {
    FEATURES
        .iter()
        .filter_map(|(name, built)| built.then_some(*name))
        .collect()
}

/// Log the effective configuration once at startup: one line per knob that is
/// explicitly set (secrets redacted) plus the fingerprint — the record an
/// operator diffs against the reviewed deployment when a replica misbehaves.
/// The last line also names what the binary was built with.
pub fn log_effective() {
    for k in knobs() {
        if let Ok(v) = std::env::var(k.name) {
            let value = if k.redact { "<redacted>" } else { v.as_str() };
            tracing::info!(name = k.name, value, "config (env)");
        }
    }
    let features = match built_with() {
        parts if parts.is_empty() => "none".to_string(),
        parts => parts.join(","),
    };
    tracing::info!(fingerprint = %fingerprint(), %features, "configuration resolved");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Env-var mutation is process-global; serialize the tests that do it
    /// (same discipline as the engine's config tests).
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A feature added to the manifest and not to [`FEATURES`] would be a part
    /// an image has and its startup line does not say.
    #[test]
    fn every_part_the_manifest_declares_can_be_said() {
        let manifest = include_str!("../Cargo.toml");
        let table = manifest
            .split("\n[features]")
            .nth(1)
            .and_then(|rest| rest.split("\n[").next())
            .expect("the manifest's [features] table");
        // A feature is a line that starts at the margin with its name: not a
        // comment, and not a line of a list that runs over several.
        let declared: Vec<&str> = table
            .lines()
            .filter(|line| line.starts_with(|c: char| c.is_ascii_lowercase()))
            .filter_map(|line| line.split_once(" = ").map(|(name, _)| name))
            .filter(|name| *name != "archive-cloud" && *name != "default")
            .collect();
        let said: Vec<&str> = FEATURES.iter().map(|(name, _)| *name).collect();
        assert_eq!(said, declared);
    }

    #[test]
    fn it_listens_on_every_interface_at_port_unless_told_where() {
        let every = |port| std::net::SocketAddr::from(([0, 0, 0, 0], port));
        assert_eq!(listen_addr(None, None).unwrap(), every(8080));
        assert_eq!(listen_addr(None, Some("9000")).unwrap(), every(9000));
        // As before DAGRON_API_ADDR: a PORT that is no port is the default.
        assert_eq!(listen_addr(None, Some("nine")).unwrap(), every(8080));
        // An empty DAGRON_API_ADDR, as a template leaves one, is unset.
        assert_eq!(listen_addr(Some(""), Some("9000")).unwrap(), every(9000));
        assert_eq!(listen_addr(Some("  "), None).unwrap(), every(8080));
    }

    #[test]
    fn dagron_api_addr_names_where_it_listens_over_port() {
        let at = |s: &str| s.parse::<std::net::SocketAddr>().unwrap();
        assert_eq!(listen_addr(Some("127.0.0.1:8081"), Some("9000")).unwrap(), at("127.0.0.1:8081"));
        assert_eq!(listen_addr(Some("[::1]:8082"), None).unwrap(), at("[::1]:8082"));
        assert_eq!(listen_addr(Some(" 10.0.0.5:80 "), None).unwrap(), at("10.0.0.5:80"));
    }

    #[test]
    fn an_address_that_does_not_parse_is_an_error_not_every_interface() {
        for bad in ["127.0.0.1", "localhost:8080", "127.0.0.1:99999", "::1:8080", ":8080"] {
            let err = listen_addr(Some(bad), Some("9000")).unwrap_err().to_string();
            assert!(err.contains("DAGRON_API_ADDR"), "{bad}: {err}");
            assert!(err.contains(bad), "{bad}: {err}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_dagron_api_addr_that_is_not_text_is_an_error_not_unset() {
        use std::os::unix::ffi::OsStringExt;
        let not_text = std::ffi::OsString::from_vec(vec![b'1', 0xff, b':', b'8']);
        let err = api_addr_var(Err(std::env::VarError::NotUnicode(not_text))).unwrap_err();
        assert!(err.to_string().contains("DAGRON_API_ADDR"), "{err}");
        assert_eq!(api_addr_var(Err(std::env::VarError::NotPresent)).unwrap(), None);
        assert_eq!(
            api_addr_var(Ok("127.0.0.1:8080".into())).unwrap().as_deref(),
            Some("127.0.0.1:8080")
        );
    }

    #[test]
    fn fingerprint_is_stable_and_moves_with_knobs() {
        let _guard = ENV_LOCK.lock().unwrap();
        let a = fingerprint();
        assert_eq!(a, fingerprint());
        std::env::set_var("GIT_BASE", "release");
        let b = fingerprint();
        std::env::remove_var("GIT_BASE");
        assert_ne!(a, b);
        assert_eq!(a, fingerprint());
    }
}
