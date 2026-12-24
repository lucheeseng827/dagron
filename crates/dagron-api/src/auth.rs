//! Request authentication: the session JWT, or a personal access token.
//!
//! The token is HS256-signed by `routes::login` with the secret in
//! `DAGRON_JWT_SECRET`. dagron-api both mints and validates it — self-contained,
//! with no external IdP. Browsers carry it in the HttpOnly `dagron_session` cookie (so
//! it is out of reach of JS/XSS); non-browser clients may instead send it as
//! `Authorization: Bearer <jwt>`. The extractor accepts either.
//!
//! It also accepts a personal access token ([`crate::routes::tokens`]) in the
//! same header, told apart by its `dgp_` prefix. A token resolves to the same
//! [`SessionClaims`] a login would produce, with the user's groups read live
//! rather than copied at mint time — so demoting a user takes effect on their
//! existing tokens at once. A service's token (a user in `ci:trigger`, such
//! as dagron-ci's own) is the one exception: who it is is kept for
//! [`SERVICE_TOKEN_CACHE`], so a change to its user made other than by a
//! revoke through this process holds within that, not at once.
//!
//! [`authenticate`] is the one place either credential is checked. The audit
//! middleware needs the same answer as the extractor, and it does more than log:
//! it enforces the read-only `viewer` role. A second, JWT-only path there would
//! mean a viewer's *token* sailing past a check their *session* fails.

use axum::extract::FromRequestParts;
use axum::http::header::{AUTHORIZATION, COOKIE};
use axum::http::request::Parts;
use axum::http::StatusCode;
use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::state::AppState;

/// Name of the HttpOnly cookie carrying the session JWT.
pub const SESSION_COOKIE: &str = "dagron_session";

/// Session claims encoded in the HS256 session token minted by `routes::login`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionClaims {
    pub sub: String,
    pub email: String,
    pub name: String,
    #[serde(default)]
    pub groups: Vec<String>,
    pub exp: usize,
}

/// Whether a session carries the `admin` group — the one privilege level this API
/// distinguishes. The console calls the three roles admin / operator / viewer, but only
/// `admin` is a group: an operator is a user with no groups at all, so "not a viewer" is
/// not a thing a handler can ask. Route modules wrap this in their own `require_admin` to
/// build whatever error body they return (plain text, JSON); the predicate is shared so the
/// group name is written once.
pub fn is_admin(claims: &SessionClaims) -> bool {
    claims.groups.iter().any(|g| g == "admin")
}

/// Whether a session is read-only — the `viewer` group. A viewer may read anything they are
/// authenticated for and change nothing; the refusal is [`read_only_refusal_for`], applied by the
/// middleware in `routes::audit` before a request reaches any handler.
pub fn is_viewer(claims: &SessionClaims) -> bool {
    claims.groups.iter().any(|g| g == "viewer")
}

/// Whether reading a run is scoped to some callers (per workflow, per team).
/// It is not: `GET /api/runs` and `GET /api/runs/{id}` ask [`AuthUser`]
/// alone, and their docs point here. Whoever scopes them sets this, and
/// [`may_name_holders`], which follows it, must then decide per caller (a
/// test holds the two together).
pub const RUN_READS_SCOPED: bool = false;

/// Whether reading an action intent, and the runs the intent path made for
/// it (marked `workflow_runs.action_intent_id`), is scoped to its readers:
/// an admin, its proposer, and an approver its decision names
/// (`crate::readscope`). It is (A4.4): anyone else is answered as if it were
/// not there. Every other run is read as [`RUN_READS_SCOPED`] says.
pub const ACTION_READS_SCOPED: bool = true;

/// Whether proposing an action (`POST /api/actions/{name}/propose`) is held
/// to a grant of that action, per caller. It is not yet: who may propose is
/// the installation's one setting for every action ([`ActionProposers`]),
/// and an agent's token may propose none
/// (`routes::actions::agent_not_granted`). A proposal starts a plan run
/// under the action's ServiceAccount, which reads the target and dry-runs
/// the change, and writes nothing to it. Grants of actions to callers (A5)
/// set this, and the propose route asserts against it, so turning it on
/// stops the build until the route checks the grant.
pub const ACTION_PROPOSE_SCOPED: bool = false;

/// The one cap per target `DAGRON_ACTIONS_OPEN_PER_TARGET` takes: one open
/// intent a target is an invariant, not a default.
pub const OPEN_PER_TARGET: u32 = 1;

/// How many open intents (`proposed`, `planned` or `awaiting_execute` until their
/// plan's time passes; at their gate, applying or verifying whatever it is,
/// as their apply run holds the target) one proposer, and one target, may
/// hold at once (`DAGRON_ACTIONS_OPEN_PER_PROPOSER`,
/// default 10, `0` no cap; `DAGRON_ACTIONS_OPEN_PER_TARGET`, `1` and only
/// `1`, [`OPEN_PER_TARGET`]): what keeps a proposer from flooding the plan
/// runs, and two intents from acting on one target at once. With more than
/// one a target, an apply and a recovery, or two applies, could write one
/// target at once, and nothing fences their writes yet. The tests' shared
/// database constructs other values in process ([`ActionLimits::OFF`]); the
/// setting never takes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActionLimits {
    pub open_per_proposer: u32,
    pub open_per_target: u32,
}

impl Default for ActionLimits {
    fn default() -> Self {
        ActionLimits {
            open_per_proposer: 10,
            open_per_target: 1,
        }
    }
}

impl ActionLimits {
    /// No cap on either: the shared live tests' database.
    #[cfg(test)]
    pub const OFF: ActionLimits = ActionLimits {
        open_per_proposer: 0,
        open_per_target: 0,
    };

    /// From the two values, unset being the default; one that is not a
    /// whole number is an error, never a default, and so is a cap per target
    /// other than [`OPEN_PER_TARGET`].
    pub fn from_values(
        per_proposer: Option<&str>,
        per_target: Option<&str>,
    ) -> anyhow::Result<Self> {
        let read = |name: &str, raw: Option<&str>, default: u32| -> anyhow::Result<u32> {
            match raw.map(str::trim) {
                None | Some("") => Ok(default),
                Some(v) => v.parse().map_err(|_| {
                    anyhow::anyhow!("{name} '{v}' is not a whole number (0 is no cap)")
                }),
            }
        };
        let d = ActionLimits::default();
        let open_per_target = read(
            "DAGRON_ACTIONS_OPEN_PER_TARGET",
            per_target,
            d.open_per_target,
        )?;
        if open_per_target != OPEN_PER_TARGET {
            anyhow::bail!(
                "DAGRON_ACTIONS_OPEN_PER_TARGET is {open_per_target}, and only {OPEN_PER_TARGET} \
                 is taken: one open action intent a target is what keeps an apply, a recovery or \
                 another apply from writing one target at once, and no write fence does that \
                 yet. Unset it, or set it to {OPEN_PER_TARGET}"
            );
        }
        Ok(ActionLimits {
            open_per_proposer: read(
                "DAGRON_ACTIONS_OPEN_PER_PROPOSER",
                per_proposer,
                d.open_per_proposer,
            )?,
            open_per_target,
        })
    }

    /// [`Self::from_values`] from the process environment.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_values(
            env_setting("DAGRON_ACTIONS_OPEN_PER_PROPOSER")?.as_deref(),
            env_setting("DAGRON_ACTIONS_OPEN_PER_TARGET")?.as_deref(),
        )
    }
}

/// A setting from the process environment: `None` where `name` is not set
/// (absent alone is unset), and an error naming it where its value is not
/// Unicode, which would otherwise read as unset and fall to the default.
pub(crate) fn env_setting(name: &str) -> anyhow::Result<Option<String>> {
    env_setting_from(name, std::env::var(name))
}

/// [`env_setting`] of what `std::env::var` answered for `name`.
pub(crate) fn env_setting_from(
    name: &str,
    read: Result<String, std::env::VarError>,
) -> anyhow::Result<Option<String>> {
    match read {
        Ok(v) => Ok(Some(v)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("{name} is set to a value that is not Unicode text")
        }
    }
}

/// Who may propose an action, until each action is granted to its callers
/// (A5): nobody (the default), any session but a viewer's, or the members
/// of the groups named. An agent's token never, and a viewer's never.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ActionProposers {
    #[default]
    Off,
    AnyNonViewer,
    Groups(Vec<String>),
}

impl ActionProposers {
    /// From `DAGRON_ACTIONS_PROPOSE` (`on`/`off`, `true`/`false`, `1`/`0`;
    /// unset is off) and `DAGRON_ACTIONS_PROPOSERS` (groups, by commas, or
    /// [`Self::ANY`], `*`, for every session but a viewer's). A value that
    /// is neither is an error, never a default: a typo must not open
    /// proposals, nor shut them without saying. Closed unless said open:
    /// proposing on with no proposers set (unset or blank) is an error, and
    /// open to all is `*`, said.
    pub fn from_values(propose: Option<&str>, proposers: Option<&str>) -> anyhow::Result<Self> {
        let on = match propose.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("off") | Some("false") | Some("0") => false,
            Some("on") | Some("true") | Some("1") => true,
            Some(other) => {
                anyhow::bail!("DAGRON_ACTIONS_PROPOSE '{other}' is not on or off (true/false, 1/0)")
            }
        };
        // Unset or blank is no list; `*` alone, any session but a viewer's.
        // A list that names no group (`" , "`), or `*` among groups, is a
        // mistake, and an error.
        let who: Option<Self> = match proposers.map(str::trim) {
            None | Some("") => None,
            Some(Self::ANY) => Some(ActionProposers::AnyNonViewer),
            Some(raw) => {
                let groups: Vec<String> = raw
                    .split(',')
                    .map(str::trim)
                    .filter(|g| !g.is_empty())
                    .map(str::to_string)
                    .collect();
                if groups.is_empty() {
                    anyhow::bail!(
                        "DAGRON_ACTIONS_PROPOSERS '{raw}' names no group: name the groups that \
                         may propose, or `*` for any session but a viewer's"
                    );
                }
                if groups.iter().any(|g| g == Self::ANY) {
                    anyhow::bail!(
                        "DAGRON_ACTIONS_PROPOSERS '{raw}' mixes `*` with groups: name the \
                         groups that may propose, or `*` alone for any session but a viewer's"
                    );
                }
                Some(ActionProposers::Groups(groups))
            }
        };
        Ok(match (on, who) {
            (false, _) => ActionProposers::Off,
            (true, None) => anyhow::bail!(
                "DAGRON_ACTIONS_PROPOSE is on and DAGRON_ACTIONS_PROPOSERS is not set: name the \
                 groups that may propose, or `*` for any session but a viewer's"
            ),
            (true, Some(who)) => who,
        })
    }

    /// The `DAGRON_ACTIONS_PROPOSERS` that opens proposing to every session
    /// but a viewer's.
    pub const ANY: &'static str = "*";

    /// [`Self::from_values`] from the process environment, with a warning
    /// where proposing is open to every session but a viewer's.
    pub fn from_env() -> anyhow::Result<Self> {
        let proposers = Self::from_values(
            env_setting("DAGRON_ACTIONS_PROPOSE")?.as_deref(),
            env_setting("DAGRON_ACTIONS_PROPOSERS")?.as_deref(),
        )?;
        if proposers == ActionProposers::AnyNonViewer {
            tracing::warn!(
                "DAGRON_ACTIONS_PROPOSERS is `*`: every session but a viewer's may propose an \
                 action, which starts a plan run under the action's ServiceAccount; name the \
                 groups that may instead"
            );
        }
        Ok(proposers)
    }

    /// Whether `claims` may propose, or which refusal code says why not:
    /// `actions_disabled` (off) or `proposer_not_allowed` (in none of the
    /// groups, or a viewer, or an agent).
    pub fn admits(&self, claims: &SessionClaims) -> Result<(), &'static str> {
        use dagron_core::action_intent::refusal;
        if matches!(self, ActionProposers::Off) {
            return Err(refusal::ACTIONS_DISABLED);
        }
        if is_viewer(claims) || is_agent(claims) {
            return Err(refusal::PROPOSER_NOT_ALLOWED);
        }
        match self {
            ActionProposers::Groups(groups)
                if !claims.groups.iter().any(|g| groups.contains(g)) =>
            {
                Err(refusal::PROPOSER_NOT_ALLOWED)
            }
            _ => Ok(()),
        }
    }
}

/// Whether a refusal at `max_active_runs` of the workflow `name` may name
/// the runs that hold the cap (`dagron_core::models::MaxActiveRunsReached::holders`).
/// The holders are runs of that workflow. Where it is one dagron compiles
/// from an action workflow (`dagron_core::action::is_reserved`), they are
/// runs the intent path made, which only their intents' readers read
/// ([`ACTION_READS_SCOPED`]): named here to an admin alone, and to no caller
/// down a path that does not carry one. An action's execute names the ones
/// its caller reads itself (`routes::actions`, `target_locked`). Any other
/// workflow's are named while run reads are not scoped: any caller this API
/// authenticates may read every such run, so a holder's id tells no one what
/// they could not read. Scoping run reads (per workflow, per team) must
/// decide here, for the caller, which holders may be named:
/// `routes::control`'s refusals ask this before they name any (the error's
/// own `Display` never does).
///
/// `who` is the request's caller where the refusal has it at hand (a rerun,
/// a retry, a clear, a redrive), and `None` where the run was made down a
/// submit path that does not carry the caller to the write (`submit_yaml_*`:
/// a person's submit, and the installation's own, a schedule, a runner, a
/// plan). Scoping reads must carry the caller down those paths too: a `None`
/// is then a refusal to name.
pub fn may_name_holders(who: Option<&AuthUser>, name: &str) -> bool {
    if ACTION_READS_SCOPED && dagron_core::action::is_reserved(name) {
        return who.is_some_and(|w| is_admin(&w.0));
    }
    !RUN_READS_SCOPED
}

/// The group whose members may say what started a run they submit.
pub const TRIGGER_GROUP: &str = "ci:trigger";

/// Whether a caller may set a run's trigger record (`run_triggers`): the
/// [`TRIGGER_GROUP`] group. It is what lets a list be narrowed to "the runs CI
/// submitted" and believed, so it is a service's own identity that holds it,
/// not a person's: anyone else's submit that names a trigger is refused, and a
/// run nobody could vouch for reads as it always did.
pub fn may_set_trigger(claims: &SessionClaims) -> bool {
    claims.groups.iter().any(|g| g == TRIGGER_GROUP)
}

/// Whether a request is a *control* mutation: the ones a read-only session may not make, and the
/// ones the enterprise build records in its audit trail. Anything but `GET`/`HEAD`/`OPTIONS`,
/// except logging in and out — those are auth plumbing rather than control actions, and a viewer
/// who cannot sign in cannot read either.
///
/// Shared by both builds so the two cannot answer "is this a mutation?" differently: the open
/// build enforces the role, the enterprise build enforces it *and* audits, off one definition.
pub fn is_control_mutation(method: &axum::http::Method, path: &str) -> bool {
    use axum::http::Method;
    !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
        && !matches!(path, "/api/login" | "/api/logout")
}

/// The refusal a read-only session gets for a control mutation to `path`. JSON, per the error
/// envelope `docs/API.md` documents — a middleware refusal is no less a client-facing error
/// than a handler's. Under `/api/actions/`, in those routes' refusal shape, with its code
/// (`read_only`).
pub fn read_only_refusal_for(path: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    #[cfg(feature = "postgres")]
    if path.starts_with("/api/actions/") {
        return crate::routes::actions::read_only().into_response();
    }
    let _ = path;
    (
        axum::http::StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({ "error": "viewer role is read-only" })),
    )
        .into_response()
}

/// Extractor that authenticates a request and yields the validated claims.
/// Returns 401 on any missing/invalid/expired token, and 503 when the
/// datastore could not say whether a token is good ([`LookupFailed`]).
pub struct AuthUser(pub SessionClaims);

/// Claims a layer ahead of the route has authenticated this request with
/// (`readscope::scope_run_reads`), by [`authenticate`], the one path:
/// [`AuthUser`] takes them, so the request is authenticated once. Put on
/// the request's extensions, which no client can set.
#[derive(Clone)]
pub struct Authenticated(pub SessionClaims);

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        if let Some(Authenticated(claims)) = parts.extensions.get::<Authenticated>() {
            return Ok(AuthUser(claims.clone()));
        }
        // `validate_exp` is on by default in `Validation::new`, so an expired
        // session fails inside `authenticate`; a token's expiry is checked there
        // too, against its own `expires_at` column.
        match authenticate(&parts.headers, state).await {
            Ok(Some(claims)) => Ok(AuthUser(claims)),
            Ok(None) => Err(StatusCode::UNAUTHORIZED),
            Err(LookupFailed) => Err(StatusCode::SERVICE_UNAVAILABLE),
        }
    }
}

/// The path the caller sent: the `OriginalUri` where a layer rewrote it
/// (`readscope::scope_run_reads` asks a non-reader's request of a stand-in
/// run), else the request's own. What the audit middlewares gate and record.
pub fn asked_path<B>(req: &axum::http::Request<B>) -> String {
    req.extensions()
        .get::<axum::extract::OriginalUri>()
        .map_or_else(|| req.uri().path().to_string(), |o| o.path().to_string())
}

/// Who sent a request, by its extensions and headers: the claims a layer
/// ahead already authenticated it with ([`Authenticated`], put there by
/// `readscope::scope_run_reads`), else [`authenticate`]'s answer, a lookup
/// that failed included. What the audit middlewares ask, so a request is
/// authenticated once. (Its parts, not the request: a body is not `Sync`,
/// and a middleware's future holds this across an await.)
pub async fn authenticated(
    extensions: &axum::http::Extensions,
    headers: &axum::http::HeaderMap,
    state: &AppState,
) -> Result<Option<SessionClaims>, LookupFailed> {
    if let Some(Authenticated(claims)) = extensions.get::<Authenticated>() {
        return Ok(Some(claims.clone()));
    }
    authenticate(headers, state).await
}

/// A credential that could not be checked: the datastore did not answer
/// the lookup of a personal access token. Not "no credential" and not "a
/// bad one": a request is refused on it (`503`), never let on as one not
/// authenticated, where a later lookup that does answer would see it
/// through what was to check it first (`readscope::scope_run_reads`, the
/// viewer and agent gates).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupFailed;

/// The answer to a request whose credential could not be checked.
pub fn lookup_failed_refusal() -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "the credential could not be checked: try again",
    )
        .into_response()
}

/// Authenticate a request by either credential. `Ok(None)` means "no valid
/// credential" — callers that must reject map it to 401 themselves;
/// `Err` that it could not be told ([`LookupFailed`]), which no caller
/// lets through.
///
/// The single entry point for both the extractor and the audit middleware; see
/// the module docs for why a second path would be a security bug rather than
/// duplication.
pub async fn authenticate(
    headers: &axum::http::HeaderMap,
    state: &AppState,
) -> Result<Option<SessionClaims>, LookupFailed> {
    let Some(presented) = bearer_or_cookie(headers) else {
        return Ok(None);
    };
    // A personal access token is recognised by its prefix; anything else is
    // tried as a JWT, so an ordinary session is untouched by this path.
    if crate::routes::tokens::prefix_of(presented).is_some() {
        return authenticate_token(presented, state).await;
    }
    Ok(decode_session(presented, &state.jwt_secret))
}

/// Resolve a personal access token to the owning user's live claims.
///
/// Unknown, revoked and expired tokens all return `Ok(None)` — "not
/// authenticated", with no way for a caller to tell which, because that
/// difference would confirm whether a guessed token exists. A lookup the
/// datastore did not answer is `Err` ([`LookupFailed`]).
async fn authenticate_token(
    presented: &str,
    state: &AppState,
) -> Result<Option<SessionClaims>, LookupFailed> {
    let Some(prefix) = crate::routes::tokens::prefix_of(presented) else {
        return Ok(None);
    };
    let computed = crate::routes::tokens::hash_token(presented);
    if let Some(claims) = state.token_cache.get(&computed) {
        return Ok(Some(claims));
    }
    let failed = |e: sqlx::Error| {
        tracing::error!(error = %e, "a token could not be looked up");
        LookupFailed
    };
    // What is read from here on is kept only if no token was revoked
    // meanwhile: a revoke as this reads would otherwise be undone by it.
    let generation = state.token_cache.generation();

    // The cleartext prefix is a unique index, so this is one row read rather
    // than hashing the presented token against every row in the table.
    #[allow(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT user_id, token_hash, expires_at, revoked_at, last_used_at, agent
         FROM api_tokens WHERE prefix = $1",
    )
    .bind(prefix)
    .fetch_optional(&state.read_pool)
    .await
    .map_err(failed)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let (user_id, stored_hash, expires_at, revoked_at, last_used_at, agent) = row;

    if revoked_at.is_some() {
        return Ok(None);
    }
    if let Some(exp) = &expires_at {
        match chrono::DateTime::parse_from_rfc3339(exp) {
            Ok(t) if chrono::Utc::now() >= t.with_timezone(&chrono::Utc) => return Ok(None),
            // Fail closed on a corrupt expiry: a credential whose lifetime
            // cannot be established is not one to trust.
            Err(_) => return Ok(None),
            Ok(_) => {}
        }
    }

    // Constant-time compare. The prefix already narrowed this to a single row so
    // the timing channel is thin, but a hash comparison that leaks its match
    // length is free to get right and awkward to explain.
    if computed
        .as_bytes()
        .ct_eq(stored_hash.as_bytes())
        .unwrap_u8()
        != 1
    {
        return Ok(None);
    }

    // Groups are read live rather than frozen onto the token, so a user demoted
    // to `viewer` loses write access through their existing tokens immediately.
    let user: Option<(String, String, String)> =
        sqlx::query_as("SELECT email, name, groups FROM users WHERE id = $1")
            .bind(&user_id)
            .fetch_optional(&state.read_pool)
            .await
            .map_err(failed)?;
    let Some(user) = user else {
        return Ok(None);
    };
    let (email, name, groups_json) = user;
    let groups: Vec<String> = serde_json::from_str(&groups_json).unwrap_or_default();

    if crate::routes::tokens::should_touch(last_used_at.as_deref()) {
        // Best effort: a failed bookkeeping write must not fail the request it
        // was only observing.
        let _ = sqlx::query("UPDATE api_tokens SET last_used_at = $1 WHERE prefix = $2")
            .bind(chrono::Utc::now().to_rfc3339())
            .bind(prefix)
            .execute(&state.write_pool)
            .await;
    }

    // An agent's token presents as the agent, never as its owner: its
    // own subject, no email to be matched as a person's, and its owner's
    // groups less what no agent holds.
    if let Some(agent) = agent {
        return Ok(Some(SessionClaims {
            sub: format!("{AGENT_PREFIX}{agent}"),
            email: String::new(),
            name: format!("{agent} (an agent of {email})"),
            groups: agent_groups(groups),
            exp: usize::MAX,
        }));
    }
    let claims = SessionClaims {
        sub: user_id,
        email,
        name,
        groups,
        // A token's lifetime is `expires_at`, checked above. This field only
        // satisfies the shared claims shape; nothing re-validates it.
        exp: usize::MAX,
    };
    // A service's token, which asks on every call it makes, is answered from
    // the cache for a while; and only while its own lifetime lasts.
    if claims.groups.iter().any(|g| g == TRIGGER_GROUP) {
        let lasts = expires_at
            .as_deref()
            .and_then(|e| chrono::DateTime::parse_from_rfc3339(e).ok())
            .map(|t| t.with_timezone(&chrono::Utc));
        state.token_cache.put(&computed, &claims, lasts, generation);
    }
    Ok(Some(claims))
}

/// How long a service's token is taken for who it was without asking the
/// database again. A token revoked through this dagron-api is
/// forgotten at once; one revoked through another replica, or a user's
/// groups changed in the database by hand, is refused or seen within this.
pub const SERVICE_TOKEN_CACHE: std::time::Duration = std::time::Duration::from_secs(10);

/// The most tokens the cache holds: past it, it is emptied and fills again.
const SERVICE_TOKEN_CACHE_MAX: usize = 1024;

/// Who each service token was, by its hash, until when. A service
/// is a user in [`TRIGGER_GROUP`]: dagron-ci, whose reporter calls on every
/// run it follows, and was two reads a call. Only such a token is kept;
/// a person's token, and an agent's, are read every call, as before, so
/// that what is done to them holds at once.
#[derive(Default)]
pub struct TokenCache {
    seen: std::sync::Mutex<Seen>,
}

/// What the cache holds, and how many times a revoke emptied it.
#[derive(Default)]
struct Seen {
    tokens: std::collections::HashMap<String, (SessionClaims, std::time::Instant)>,
    generation: u64,
}

impl TokenCache {
    /// Who the token of `hash` was, if that was seen within
    /// [`SERVICE_TOKEN_CACHE`] and its own time has not passed.
    pub fn get(&self, hash: &str) -> Option<SessionClaims> {
        let mut seen = self.seen.lock().ok()?;
        match seen.tokens.get(hash) {
            Some((claims, until)) if std::time::Instant::now() < *until => Some(claims.clone()),
            Some(_) => {
                seen.tokens.remove(hash);
                None
            }
            None => None,
        }
    }

    /// How many times a revoke emptied the cache: taken before a token is
    /// read, and given to [`Self::put`].
    pub fn generation(&self) -> u64 {
        self.seen
            .lock()
            .map(|seen| seen.generation)
            .unwrap_or(u64::MAX)
    }

    /// Keep who the token of `hash` is, for [`SERVICE_TOKEN_CACHE`], or
    /// until `expires` where that is sooner; and not where a token was
    /// revoked since `generation`, so that what was read before a revoke is
    /// not kept after it.
    pub fn put(
        &self,
        hash: &str,
        claims: &SessionClaims,
        expires: Option<chrono::DateTime<chrono::Utc>>,
        generation: u64,
    ) {
        let mut lasts = SERVICE_TOKEN_CACHE;
        if let Some(expires) = expires {
            match (expires - chrono::Utc::now()).to_std() {
                Ok(left) => lasts = lasts.min(left),
                Err(_) => return,
            }
        }
        if let Ok(mut seen) = self.seen.lock() {
            if seen.generation != generation {
                return;
            }
            if seen.tokens.len() >= SERVICE_TOKEN_CACHE_MAX {
                seen.tokens.clear();
            }
            seen.tokens.insert(
                hash.to_string(),
                (claims.clone(), std::time::Instant::now() + lasts),
            );
        }
    }

    /// Forget every token: one was revoked.
    pub fn clear(&self) {
        if let Ok(mut seen) = self.seen.lock() {
            seen.tokens.clear();
            seen.generation += 1;
        }
    }
}

/// The subject an agent's token presents: `agent:<name>`.
pub const AGENT_PREFIX: &str = "agent:";

/// Whether a caller is an agent.
pub fn is_agent(claims: &SessionClaims) -> bool {
    claims.sub.starts_with(AGENT_PREFIX)
}

/// An agent's groups: its owner's, less `admin` (an agent administers
/// nothing) and [`TRIGGER_GROUP`] (an agent never says what started a run).
pub fn agent_groups(owner: Vec<String>) -> Vec<String> {
    owner
        .into_iter()
        .filter(|g| g != "admin" && g != TRIGGER_GROUP)
        .collect()
}

/// What an agent may change through dagron-api: a run it asked for, rerun or
/// cancelled. The run's id, where `path` is one of those; `None` otherwise.
pub fn agent_may_touch<'p>(method: &axum::http::Method, path: &'p str) -> Option<&'p str> {
    if *method != axum::http::Method::POST {
        return None;
    }
    let rest = path.strip_prefix("/api/runs/")?;
    let (id, what) = rest.split_once('/')?;
    (matches!(what, "rerun" | "cancel") && !id.is_empty() && !id.contains('/')).then_some(id)
}

/// The refusal an agent gets for any other change.
fn agent_refusal(why: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        axum::http::StatusCode::FORBIDDEN,
        axum::Json(serde_json::json!({ "error": why })),
    )
        .into_response()
}

/// The gate an agent's control mutation passes, or its refusal. An
/// agent's token reads, and reruns or cancels the runs it asked for, which
/// dagron-ci records with it as their actor. It makes no run here (its runs
/// are made through dagron-ci, as the `agent` trust class), and approves,
/// triages or configures nothing. `None` for any caller not an agent.
pub async fn agent_gate(
    claims: &SessionClaims,
    method: &axum::http::Method,
    path: &str,
    state: &AppState,
) -> Option<axum::response::Response> {
    if !is_agent(claims) {
        return None;
    }
    let Some(run_id) = agent_may_touch(method, path) else {
        // An action is proposed only under a grant of it, which no agent's
        // token holds yet: refused as the action routes refuse, with a code.
        #[cfg(feature = "postgres")]
        if path.starts_with("/api/actions/") {
            use axum::response::IntoResponse;
            return Some(crate::routes::actions::agent_not_granted().into_response());
        }
        return Some(agent_refusal(
            "an agent's token reads, and reruns or cancels the runs it asked for; \
             its runs are made through dagron-ci, as the agent trust class",
        ));
    };
    let actor = dagron_core::db::run_trigger(&state.read_pool, run_id)
        .await
        .ok()
        .flatten()
        .and_then(|t| t.actor);
    (actor.as_deref() != Some(claims.sub.as_str()))
        .then(|| agent_refusal("an agent reruns and cancels the runs it asked for, and no other"))
}

/// Who an audit line names: the caller's email, or, for an agent, its name,
/// which names the person whose agent it is. The audit forwarding that uses
/// it is enterprise.
#[cfg(any(test, feature = "enterprise"))]
pub fn audit_who(claims: &SessionClaims) -> &str {
    if claims.email.is_empty() {
        &claims.name
    } else {
        &claims.email
    }
}

fn decode_session(token: &str, jwt_secret: &str) -> Option<SessionClaims> {
    decode::<SessionClaims>(
        token,
        &DecodingKey::from_secret(jwt_secret.as_bytes()),
        &Validation::new(Algorithm::HS256),
    )
    .ok()
    .map(|d| d.claims)
}

/// Whether the request's credential is the session cookie: it has no
/// bearer `Authorization` ([`bearer_or_cookie`] takes that first), so what
/// authenticated it, if anything, is the cookie a browser sends by itself.
pub(crate) fn by_cookie(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_bearer)
        .is_none()
}

/// The presented credential, from the `Authorization` header or the session
/// cookie, whichever is present.
pub(crate) fn bearer_or_cookie(headers: &axum::http::HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_bearer)
        .or_else(|| session_cookie(headers))
}

/// The session cookie's value, where the request sends one that is not
/// empty, whatever else it sends.
pub(crate) fn session_cookie(headers: &axum::http::HeaderMap) -> Option<&str> {
    headers.get(COOKIE).and_then(|v| v.to_str().ok()).and_then(|header| {
        header.split(';').find_map(|kv| {
            kv.trim()
                .strip_prefix(SESSION_COOKIE)
                .and_then(|rest| rest.strip_prefix('='))
                .filter(|v| !v.is_empty())
        })
    })
}

/// Authenticate, accepting **only** a real session — a personal access token is
/// refused with 403.
///
/// Guards token management itself. If a token could mint tokens, one leaked
/// credential would replace itself faster than an operator could revoke it, and
/// revocation would stop being a control.
pub struct SessionAuth(pub SessionClaims);

impl FromRequestParts<AppState> for SessionAuth {
    type Rejection = (StatusCode, String);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let presented = bearer_or_cookie(&parts.headers)
            .ok_or((StatusCode::UNAUTHORIZED, "not authenticated".to_string()))?;
        if crate::routes::tokens::prefix_of(presented).is_some() {
            return Err((
                StatusCode::FORBIDDEN,
                "managing API tokens requires signing in with a password, not an API token"
                    .to_string(),
            ));
        }
        decode_session(presented, &state.jwt_secret)
            .map(SessionAuth)
            .ok_or((StatusCode::UNAUTHORIZED, "not authenticated".to_string()))
    }
}

/// Pull the token out of a `Bearer <token>` header value (scheme case-insensitive).
pub(crate) fn extract_bearer(value: &str) -> Option<&str> {
    let mut parts = value.splitn(2, ' ');
    match (parts.next(), parts.next()) {
        (Some(scheme), Some(token)) if scheme.eq_ignore_ascii_case("Bearer") => {
            let t = token.trim();
            if t.is_empty() {
                None
            } else {
                Some(t)
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod read_only_tests {
    use super::*;
    use axum::http::Method;

    fn claims(groups: &[&str]) -> SessionClaims {
        SessionClaims {
            sub: "u1".to_string(),
            email: "u1@example.com".to_string(),
            name: "U1".to_string(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            exp: 0,
        }
    }

    /// A refusal names the runs holding a cap exactly while run reads are
    /// not scoped: scoping them (`RUN_READS_SCOPED`) without deciding who
    /// may be told fails here.
    #[test]
    fn holders_are_named_exactly_while_run_reads_are_unscoped() {
        let who = AuthUser(claims(&[]));
        assert_eq!(may_name_holders(Some(&who), "nightly"), !RUN_READS_SCOPED);
        assert_eq!(may_name_holders(None, "nightly"), !RUN_READS_SCOPED);
        // A compiled action run's holders (the intent path's runs): to an
        // admin alone, while action reads are scoped.
        let admin = AuthUser(claims(&["admin"]));
        for name in ["action-apply", "action-plan", "action-recover"] {
            assert!(may_name_holders(Some(&admin), name));
            assert_eq!(may_name_holders(Some(&who), name), !ACTION_READS_SCOPED);
            assert_eq!(may_name_holders(None, name), !ACTION_READS_SCOPED);
        }
    }

    /// The console's three roles as the API sees them: `admin` and `viewer` are groups, and an
    /// operator is a user with none. Only the viewer is read-only — an operator authoring
    /// workflows is the role's whole purpose, so "no groups" must *not* be caught here.
    #[test]
    fn only_the_viewer_group_is_read_only() {
        assert!(is_viewer(&claims(&["viewer"])));
        assert!(is_viewer(&claims(&["viewer", "admin"])), "a group list is not an ordered role");
        assert!(!is_viewer(&claims(&[])), "an operator has no groups and may write");
        assert!(!is_viewer(&claims(&["admin"])));
        assert!(!is_viewer(&claims(&["viewers"])), "a near-miss group name is not the role");
    }

    /// Reads are never refused, and logging in and out are not control actions — a viewer who
    /// cannot POST /api/login cannot read either, which would make the role useless rather than
    /// read-only.
    #[test]
    fn control_mutations_exclude_reads_and_auth_plumbing() {
        for (m, p) in [(Method::GET, "/api/workflows"), (Method::HEAD, "/api/workflows"), (Method::OPTIONS, "/api/workflows")] {
            assert!(!is_control_mutation(&m, p), "{m} {p} is a read");
        }
        assert!(!is_control_mutation(&Method::POST, "/api/login"));
        assert!(!is_control_mutation(&Method::POST, "/api/logout"));

        for (m, p) in [
            (Method::POST, "/api/workflows"),
            (Method::PUT, "/api/workflows/w1"),
            (Method::DELETE, "/api/workflows/w1"),
            (Method::POST, "/api/workflows/w1/state"),
            (Method::POST, "/api/git-repos"),
            // Not a prefix match: only the two exact auth paths are exempt.
            (Method::POST, "/api/login/extra"),
        ] {
            assert!(is_control_mutation(&m, p), "{m} {p} must be judged");
        }
    }

    /// The refusal carries the documented JSON envelope, not a plain-text body.
    #[tokio::test]
    async fn the_refusal_is_a_json_envelope() {
        let res = read_only_refusal_for("/api/runs");
        assert_eq!(res.status(), axum::http::StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).expect("a JSON envelope");
        assert_eq!(body["error"], "viewer role is read-only");
    }

    /// An agent holds its owner's groups less `admin` and the trigger group,
    /// and is known by its subject alone.
    #[test]
    fn an_agent_is_its_owner_less_what_no_agent_holds() {
        let owner = vec![
            "admin".to_string(),
            TRIGGER_GROUP.to_string(),
            "release".to_string(),
        ];
        assert_eq!(agent_groups(owner), ["release"]);
        assert_eq!(
            agent_groups(vec!["viewer".into()]),
            ["viewer"],
            "a viewer's agent reads"
        );
        let mut agent = claims(&[]);
        assert!(!is_agent(&agent));
        agent.sub = "agent:fixer".into();
        assert!(is_agent(&agent));
        // An audit line names a person by email, and an agent by its name,
        // which names its owner.
        assert_eq!(audit_who(&agent), "u1@example.com");
        agent.email.clear();
        agent.name = "fixer (an agent of u1@example.com)".into();
        assert_eq!(audit_who(&agent), "fixer (an agent of u1@example.com)");
    }

    /// What an agent may change is a run, rerun or cancelled: nothing else,
    /// and nothing by a near miss.
    #[test]
    fn an_agent_may_touch_a_run_s_rerun_and_cancel_alone() {
        assert_eq!(
            agent_may_touch(&Method::POST, "/api/runs/r-1/rerun"),
            Some("r-1")
        );
        assert_eq!(
            agent_may_touch(&Method::POST, "/api/runs/r-1/cancel"),
            Some("r-1")
        );
        for (m, p) in [
            (Method::GET, "/api/runs/r-1/rerun"),
            (Method::DELETE, "/api/runs/r-1/cancel"),
            (Method::POST, "/api/runs/r-1/approve"),
            (Method::POST, "/api/runs/r-1/rerun/x"),
            (Method::POST, "/api/runs//rerun"),
            (Method::POST, "/api/runs/r-1"),
            (Method::POST, "/api/workflows/w1/run"),
            (Method::POST, "/api/tokens"),
        ] {
            assert_eq!(agent_may_touch(&m, p), None, "{m} {p}");
        }
    }
}

#[cfg(test)]
mod token_cache_tests {
    use super::*;

    fn service(sub: &str) -> SessionClaims {
        SessionClaims {
            sub: sub.into(),
            email: format!("{sub}@acme.test"),
            name: sub.into(),
            groups: vec![TRIGGER_GROUP.into()],
            exp: usize::MAX,
        }
    }

    /// A service token is answered from the cache within its time, never
    /// past its own expiry, and not at all once one is revoked, nor from
    /// what was read before the revoke.
    #[test]
    fn a_service_token_is_kept_for_a_while_and_forgotten_on_a_revoke() {
        let cache = TokenCache::default();
        assert!(cache.get("h-1").is_none());
        let g = cache.generation();
        cache.put("h-1", &service("dagron-ci"), None, g);
        assert_eq!(
            cache.get("h-1").map(|c| c.sub),
            Some("dagron-ci".to_string())
        );
        // One whose own time has passed is not kept at all, and one that
        // lapses sooner than the cache is kept no longer than it lasts.
        let past = chrono::Utc::now() - chrono::Duration::seconds(1);
        cache.put("h-2", &service("old"), Some(past), g);
        assert!(cache.get("h-2").is_none());
        let soon = chrono::Utc::now() + chrono::Duration::milliseconds(50);
        cache.put("h-3", &service("soon"), Some(soon), g);
        assert!(cache.get("h-3").is_some());
        std::thread::sleep(std::time::Duration::from_millis(80));
        assert!(cache.get("h-3").is_none(), "gone with the token's own time");
        cache.clear();
        assert!(cache.get("h-1").is_none(), "a revoke forgets every one");
        // A lookup that read the token before the revoke does not put it
        // back after.
        cache.put("h-1", &service("dagron-ci"), None, g);
        assert!(
            cache.get("h-1").is_none(),
            "read before the revoke, put after it"
        );
        // A cache that is full starts again rather than grow.
        let g = cache.generation();
        for n in 0..=SERVICE_TOKEN_CACHE_MAX {
            cache.put(&format!("h-{n}"), &service("many"), None, g);
        }
        assert!(cache.seen.lock().unwrap().tokens.len() <= SERVICE_TOKEN_CACHE_MAX);
    }
}
