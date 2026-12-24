//! Who may read an action intent, and the runs it made
//! (`docs/AGENT-ACTUATOR.md` §8.4, A4.4).
//!
//! An intent, and every run the intent path made for it (its plan run, its
//! apply run, its recovery run: marked `workflow_runs.action_intent_id`), is
//! read by an admin, by the intent's proposer, and by an approver its
//! decision names, the same way its gate is answered: by subject or email,
//! or by group (`dagron_core::dag::approver_permits`), a decision that names
//! none naming no one. An approver keeps the read once the gate has closed,
//! for the record. Nobody else reads one, a viewer or an agent included:
//! where they ask, it is not there (`404`), so its existence is not told
//! either ([`crate::auth::ACTION_READS_SCOPED`]).
//!
//! Every other run is read as before, by any caller this API authenticates
//! ([`crate::auth::RUN_READS_SCOPED`]).
//!
//! Where it is applied:
//! - one run, by its id in the path (`/api/runs/{id}` and everything under
//!   it, `/api/archive/runs/{id}`), whatever the method: [`scope_run_reads`],
//!   a middleware, for every route there is and every one added later;
//! - a list (`GET /api/runs`, a workflow's runs, search, the archive, the
//!   pending approvals, a batch of specs): [`ActionScope`], a condition its
//!   SQL is filtered by;
//! - the live feed of every run's task events (`/api/events/stream`):
//!   [`RunReads`], each run asked once a connection, failing closed.

use std::collections::HashMap;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::auth::SessionClaims;
use crate::state::AppState;

/// Whether `claims` reads an intent proposed by `principal` (`proposed_by`
/// the proposer's email, or their subject where their session had none),
/// whose decision names `approvers` (its stored JSON list; `None` where it
/// has no decision yet). The one rule, which every read here asks.
pub fn may_read_intent(
    claims: &SessionClaims,
    principal: &str,
    proposed_by: &str,
    approvers: Option<&str>,
) -> bool {
    if crate::auth::is_admin(claims) {
        return true;
    }
    if !claims.sub.is_empty() && principal == claims.sub {
        return true;
    }
    let me = claims.email.trim_ascii();
    if !me.is_empty() && proposed_by.trim_ascii().eq_ignore_ascii_case(me) {
        return true;
    }
    // An approver its decision names, as its gate is answered: a decision
    // that names none (an empty list is "anyone" to `approver_permits`)
    // names no one here, and one that does not read names no one either.
    let named: Vec<String> = approvers
        .and_then(|a| serde_json::from_str(a).ok())
        .unwrap_or_default();
    !named.is_empty() && dagron_core::dag::approver_permits(&named, me, &claims.sub, &claims.groups)
}

/// The intent a run belongs to, where the intent path made it: its mark
/// (`workflow_runs.action_intent_id`), or, for a run archived and purged
/// since (whose row, and mark, are gone), the intent that names it as its
/// plan, apply or recovery run. `None` for every other run.
#[cfg(feature = "postgres")]
pub async fn intent_of_run(
    pool: &dagron_core::db::Pool,
    run_id: &str,
) -> anyhow::Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT action_intent_id FROM workflow_runs WHERE id = $1 AND action_intent_id IS NOT NULL
         UNION ALL
         SELECT id FROM action_intents
          WHERE plan_run_id = $1 OR apply_run_id = $1 OR recover_run_id = $1
         LIMIT 1",
    )
    .bind(run_id)
    .fetch_optional(pool)
    .await?)
}

/// A one-node (SQLite) datastore makes no action run (actions are
/// Postgres's), so a marked run is not one this build made: its mark alone
/// is read, and [`run_readable`] lets an admin alone read it.
#[cfg(feature = "sqlite")]
pub async fn intent_of_run(
    pool: &dagron_core::db::Pool,
    run_id: &str,
) -> anyhow::Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT action_intent_id FROM workflow_runs WHERE id = $1 AND action_intent_id IS NOT NULL",
    )
    .bind(run_id)
    .fetch_optional(pool)
    .await?)
}

/// Whether `claims` reads the intent `id` ([`may_read_intent`]). An intent
/// that is not there is not read.
#[cfg(feature = "postgres")]
pub async fn intent_readable(
    pool: &dagron_core::db::Pool,
    claims: &SessionClaims,
    id: &str,
) -> anyhow::Result<bool> {
    if crate::auth::is_admin(claims) {
        return Ok(true);
    }
    let Some(row) = dagron_core::db::action_intent(pool, id).await? else {
        return Ok(false);
    };
    let decision = dagron_core::db::action_decision(pool, id).await?;
    Ok(may_read_intent(
        claims,
        &row.principal,
        &row.proposed_by,
        decision.as_ref().map(|d| d.approvers.as_str()),
    ))
}

/// Whether `claims` reads the run `run_id`: any run the intent path did not
/// make; one it made, where the caller reads its intent.
pub async fn run_readable(
    pool: &dagron_core::db::Pool,
    claims: &SessionClaims,
    run_id: &str,
) -> anyhow::Result<bool> {
    if crate::auth::is_admin(claims) {
        return Ok(true);
    }
    let Some(intent) = intent_of_run(pool, run_id).await? else {
        return Ok(true);
    };
    #[cfg(feature = "postgres")]
    {
        intent_readable(pool, claims, &intent).await
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = intent;
        Ok(false)
    }
}

/// A read of who reads what that failed: logged, and a `500` (never a
/// read granted).
pub fn failed(e: anyhow::Error) -> StatusCode {
    tracing::error!(error = %format!("{e:#}"), "who reads an action's runs could not be read");
    StatusCode::INTERNAL_SERVER_ERROR
}

/// Who `claims` is, as a list's SQL asks who reads an intent
/// (`dagron_core::db::readable_sql`): an admin reads them all; anyone else,
/// by subject, email and groups, all of it matched in SQL.
#[cfg(feature = "postgres")]
pub fn readers(claims: &SessionClaims) -> dagron_core::db::Readers {
    if crate::auth::is_admin(claims) {
        return dagron_core::db::Readers {
            admin: true,
            ..Default::default()
        };
    }
    dagron_core::db::Readers {
        admin: false,
        sub: claims.sub.clone(),
        email: claims.email.trim_ascii().to_string(),
        groups: claims
            .groups
            .iter()
            .map(|g| format!("group:{}", g.to_ascii_lowercase()))
            .collect(),
    }
}

/// What a list of runs is filtered by: the runs the intent path made that
/// the caller does not read are left out, in its SQL, before its limit.
pub struct ActionScope {
    #[cfg(feature = "postgres")]
    pub(crate) readers: dagron_core::db::Readers,
    #[cfg(feature = "sqlite")]
    pub(crate) admin: bool,
}

impl ActionScope {
    /// The scope of `claims`'s lists: asked of no datastore (the rule is
    /// the list's own SQL).
    #[cfg(feature = "postgres")]
    pub fn of(claims: &SessionClaims) -> Self {
        Self {
            readers: readers(claims),
        }
    }

    /// A one-node datastore holds no intent: a marked run is listed to an
    /// admin alone.
    #[cfg(feature = "sqlite")]
    pub fn of(claims: &SessionClaims) -> Self {
        Self {
            admin: crate::auth::is_admin(claims),
        }
    }

    /// The condition on the column `mark` (a run's `action_intent_id`): a
    /// run of no intent, or of one its caller reads. Its binds start at
    /// `$n` ([`bind_scope!`]: four of them).
    #[cfg(feature = "postgres")]
    pub fn sql(mark: &str, n: usize) -> String {
        format!(
            "({mark} IS NULL OR EXISTS (SELECT 1 FROM action_intents ri
                                         WHERE ri.id = {mark} AND {}))",
            dagron_core::db::readable_sql("ri", n)
        )
    }

    /// A one-node datastore has no intent: a marked run is listed to an
    /// admin alone (one bind, `$n`).
    #[cfg(feature = "sqlite")]
    pub fn sql(mark: &str, n: usize) -> String {
        format!("({mark} IS NULL OR ${n} IS NOT NULL)")
    }
}

/// Bind an [`ActionScope`]'s values to the query `q`, where its
/// [`ActionScope::sql`] numbered them.
macro_rules! bind_scope {
    ($q:expr, $scope:expr) => {{
        let q = $q;
        let scope = &$scope;
        #[cfg(feature = "postgres")]
        let q = q
            .bind(scope.readers.admin)
            .bind(scope.readers.sub.clone())
            .bind(scope.readers.email.clone())
            .bind(scope.readers.groups.clone());
        #[cfg(feature = "sqlite")]
        let q = q.bind(scope.admin.then_some("all"));
        q
    }};
}
pub(crate) use bind_scope;

/// Which runs one reader reads: the live feed's filter. A run read (or one
/// of no intent) is asked once a connection; one not read is asked again at
/// its first event past [`DENIAL_KEPT`], as its intent may yet be decided
/// with the reader named.
/// A run that cannot be told (the datastore did not answer) is not read, so
/// the feed fails closed. Kept per connection alone: no answer is shared
/// between readers.
pub struct RunReads {
    claims: Option<SessionClaims>,
    /// A run read, for good; one not read, until the instant it is asked
    /// again.
    seen: HashMap<String, Option<std::time::Instant>>,
}

/// How long the feed waits for whether a run is read: past it, it is not.
const FEED_CHECK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long the feed keeps a run's denial before it asks again.
pub(crate) const DENIAL_KEPT: std::time::Duration = std::time::Duration::from_secs(5);

/// The most runs a connection keeps an answer for ([`RunReads`]).
const SEEN_MAX: usize = 4096;

impl RunReads {
    /// For `claims`; `None` where the reader could not be told, who then
    /// reads no run the intent path made.
    pub fn new(claims: Option<SessionClaims>) -> Self {
        Self {
            claims,
            seen: HashMap::new(),
        }
    }

    /// Whether the reader reads the run `run_id`: asked of `pool` (the
    /// primary), within [`FEED_CHECK_WAIT`], a check that takes longer being
    /// a denial (kept as one is).
    pub async fn reads(&mut self, pool: &dagron_core::db::Pool, run_id: &str) -> bool {
        match self.seen.get(run_id) {
            Some(None) => return true,
            Some(Some(until)) if std::time::Instant::now() < *until => return false,
            _ => {}
        }
        let asked = async {
            match &self.claims {
                Some(claims) => run_readable(pool, claims, run_id).await,
                None => intent_of_run(pool, run_id).await.map(|i| i.is_none()),
            }
        };
        let answer = match tokio::time::timeout(FEED_CHECK_WAIT, asked).await {
            Ok(answer) => answer,
            Err(_) => Ok(false),
        };
        // Bounded, whatever is kept (a grant, a denial or an error): a long
        // connection forgets, and asks again.
        if self.seen.len() >= SEEN_MAX {
            self.seen.clear();
        }
        match answer {
            Ok(reads) => {
                let kept = (!reads).then(|| std::time::Instant::now() + DENIAL_KEPT);
                self.seen.insert(run_id.to_string(), kept);
                reads
            }
            Err(e) => {
                tracing::warn!(run = %run_id, error = %format!("{e:#}"), "whether a run is read could not be told: left out of the feed");
                // Kept as a denial is, so a datastore that does not answer is
                // not waited on at each of the run's events.
                self.seen.insert(
                    run_id.to_string(),
                    Some(std::time::Instant::now() + DENIAL_KEPT),
                );
                false
            }
        }
    }
}

/// The run a path names, where it is one read by its id (`/api/runs/{id}`
/// and everything under it, and `/api/archive/runs/{id}`): the byte range
/// of its segment in the path, and the id as the route reads it, its
/// percent escapes decoded as axum's `Path` decodes them. `Some(Err(()))`
/// where the segment does not decode (not UTF-8): no route reads it as an
/// id, and it is refused, never let through unread.
fn run_of_path(path: &str) -> Option<(std::ops::Range<usize>, Result<String, ()>)> {
    let segs: Vec<(usize, &str)> = {
        let mut out = Vec::new();
        let mut at = 0;
        for seg in path.split('/') {
            out.push((at, seg));
            at += seg.len() + 1;
        }
        out
    };
    // `/api/runs/{id}…` or `/api/archive/runs/{id}…`, as the router matches
    // them: the raw path, case and all, from its leading `/`.
    let (start, raw) = match segs.as_slice() {
        [(_, ""), (_, "api"), (_, "runs"), (at, id), ..] => (*at, *id),
        [(_, ""), (_, "api"), (_, "archive"), (_, "runs"), (at, id), ..] => (*at, *id),
        _ => return None,
    };
    // The fixed names beside `{id}` (`/api/runs/specs`, `sources`, `refs`)
    // are lists, filtered by their own SQL, as the router matches them: by
    // their raw text alone. An escaped one is an id like any other.
    if raw.is_empty() || matches!(raw, "specs" | "sources" | "refs") {
        return None;
    }
    let id = percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map(|id| id.into_owned())
        .map_err(|_| ());
    Some((start..start + raw.len(), id))
}

/// The most of an answer for an unknown run that is read, to say it as for
/// the run asked of.
const STAND_IN_BODY_MAX: usize = 1 << 20;

/// Answer a request about a run the intent path made, by a caller who does
/// not read its intent, as for a run that is not there, before any route
/// sees it: a read, and a change too (its refusal would tell the run is
/// there). The route itself answers it, asked of a stand-in id that names
/// no run (a fresh UUID), with the stand-in said back as the id asked of,
/// in its body and its headers: its own status, headers and body for an
/// unknown run, byte for byte. That holds for every answer a route gives an
/// unknown run: each is short, and none is compressed (no layer here
/// compresses); a stream (`text/event-stream`) is passed on as it is, and an
/// answer over [`STAND_IN_BODY_MAX`], which no route gives, would be a bare
/// `404`. A caller who is not authenticated is asked of the stand-in
/// whatever run it names, without asking the datastore: every such route
/// answers it `401` as for any id, and one that someday did not would still
/// read no run of anyone's (a segment that does not decode, or an id outside
/// `[A-Za-z0-9_-]`, which names no run dagron made, goes on as it is). For
/// one who is, a segment that does not decode is a `400`; a datastore that
/// cannot say is a `503`, never a read; and an id outside that set, which
/// no run of dagron's has, is a bare `404`. Who asks is authenticated
/// once: the route's `AuthUser` takes the claims this put on the request
/// (`auth::Authenticated`).
///
/// Layered outside the router (`main::build_app`), so that the stand-in is
/// what the router matches and the route's `Path` reads.
pub async fn scope_run_reads(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let Some((range, id)) = run_of_path(req.uri().path()) else {
        return next.run(req).await;
    };
    // Who asks, first: one not authenticated goes on to the route's own
    // `401`, before anything is said of the id.
    // A credential that could not be checked is never let on (the route
    // would check it again, and could find it good, past this check).
    let claims = match crate::auth::authenticate(req.headers(), &state).await {
        Ok(Some(claims)) => claims,
        // No one: never the run itself (fails closed should a route under
        // it ever forget its `AuthUser`).
        Ok(None) => {
            return match id {
                Ok(run_id) if is_said_back(&run_id) => as_unknown(req, next, range, &run_id).await,
                _ => next.run(req).await,
            };
        }
        Err(crate::auth::LookupFailed) => return crate::auth::lookup_failed_refusal(),
    };
    let Ok(run_id) = id else {
        return (StatusCode::BAD_REQUEST, "a run id that does not decode").into_response();
    };
    // Authenticated once: the route's `AuthUser` takes these claims.
    let mut req = req;
    req.extensions_mut()
        .insert(crate::auth::Authenticated(claims.clone()));
    // From the primary (a replica that is behind could find no mark on a
    // run just made, which reads as one any caller reads).
    match run_readable(&state.write_pool, &claims, &run_id).await {
        Ok(true) => next.run(req).await,
        Ok(false) => as_unknown(req, next, range, &run_id).await,
        Err(e) => {
            tracing::error!(run = %run_id, error = %format!("{e:#}"), "whether a run is read could not be told");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "whether this run may be read could not be told: try again",
            )
                .into_response()
        }
    }
}

/// Whether `run_id` is one a stand-in's answer says back: `[A-Za-z0-9_-]`
/// alone, as every run id dagron makes is (a UUID), so it needs no escaping
/// in JSON or a header value.
fn is_said_back(run_id: &str) -> bool {
    !run_id.is_empty()
        && run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// `req` asked of a stand-in run id in place of the segment at `range`,
/// its answer said of `run_id`: the route's own answer for an unknown run.
async fn as_unknown(
    req: Request,
    next: Next,
    range: std::ops::Range<usize>,
    run_id: &str,
) -> Response {
    // Said back only where the id needs no escaping, in JSON or a header
    // value: a run's id as dagron makes one. A run read here as one the
    // caller does not read is one there is, so its id is one dagron made;
    // one that is not is answered as no run at all.
    if !is_said_back(run_id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let stand_in = uuid::Uuid::new_v4().to_string();
    let (mut parts, body) = req.into_parts();
    // What the caller asked, for whatever reads it inside (an audit row):
    // the path they sent, not the stand-in.
    parts
        .extensions
        .insert(axum::extract::OriginalUri(parts.uri.clone()));
    let path = parts.uri.path();
    let mut asked = format!("{}{stand_in}{}", &path[..range.start], &path[range.end..]);
    if let Some(q) = parts.uri.query() {
        asked.push('?');
        asked.push_str(q);
    }
    // Fails closed: what does not rebuild is answered as no run at all.
    let Ok(uri) = asked.parse::<axum::http::Uri>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    parts.uri = uri;
    let res = next.run(Request::from_parts(parts, body)).await;
    let (mut head, body) = res.into_parts();
    // A stream is not read (an unknown run's is none); every other answer
    // is, to say the stand-in as the id asked of.
    let streams = head
        .headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|t| t.to_str().ok())
        .is_some_and(|t| t.starts_with("text/event-stream"));
    if streams {
        return Response::from_parts(head, body);
    }
    let Ok(bytes) = axum::body::to_bytes(body, STAND_IN_BODY_MAX).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let said = replace_all(&bytes, stand_in.as_bytes(), run_id.as_bytes());
    // Its headers too (a location, a file name): each value naming the
    // stand-in names the id asked of; one that does not rebuild is dropped.
    // Rebuilt value by value, so one dropped takes no other value of its
    // name with it.
    let mut headers = axum::http::HeaderMap::with_capacity(head.headers.len());
    let mut name = None;
    for (n, value) in std::mem::take(&mut head.headers) {
        if let Some(n) = n {
            name = Some(n);
        }
        let Some(name) = name.clone() else { continue };
        let value = match value.to_str() {
            Ok(text) if text.contains(&stand_in) => {
                match axum::http::HeaderValue::from_str(&text.replace(&stand_in, run_id)) {
                    Ok(v) => v,
                    Err(_) => continue,
                }
            }
            _ => value,
        };
        headers.append(name, value);
    }
    head.headers = headers;
    head.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(head, axum::body::Body::from(said))
}

/// `hay` with every `from` replaced by `to`.
fn replace_all(hay: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(hay.len());
    let mut i = 0;
    while i < hay.len() {
        if hay[i..].starts_with(from) {
            out.extend_from_slice(to);
            i += from.len();
        } else {
            out.push(hay[i]);
            i += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn who(sub: &str, email: &str, groups: &[&str]) -> SessionClaims {
        SessionClaims {
            sub: sub.into(),
            email: email.into(),
            name: String::new(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            exp: 0,
        }
    }

    /// The one rule: an admin, the proposer (by subject, or by email), an
    /// approver the decision names (by email, subject or group); no one for
    /// a decision that names none, and never a viewer or an agent as such.
    #[test]
    fn an_intent_is_read_by_its_admin_proposer_and_named_approvers() {
        let approvers = Some(r#"["ops@example.com","group:sre"]"#);
        let read =
            |c: &SessionClaims, a: Option<&str>| may_read_intent(c, "u1", "p@example.com", a);
        assert!(read(&who("adm", "", &["admin"]), None));
        assert!(read(&who("u1", "", &[]), None), "the proposer");
        assert!(
            read(&who("u9", "P@Example.com", &[]), None),
            "the proposer by email"
        );
        assert!(
            read(&who("u2", "OPS@example.com", &[]), approvers),
            "a named approver"
        );
        assert!(read(&who("u3", "", &["sre"]), approvers), "by group");
        assert!(
            !read(&who("u2", "ops@example.com", &[]), Some("[]")),
            "none named"
        );
        assert!(
            !read(&who("u2", "ops@example.com", &[]), None),
            "no decision"
        );
        assert!(!read(&who("u4", "x@example.com", &["viewer"]), approvers));
        assert!(!read(&who("u5", "", &["agent"]), approvers));
        assert!(!read(&who("", "", &[]), Some("not json")));
    }

    #[test]
    fn the_runs_read_by_their_id_are_found_in_the_path() {
        fn id(p: &str) -> Option<(&str, Result<String, ()>)> {
            run_of_path(p).map(|(r, id)| (&p[r], id))
        }
        assert_eq!(id("/api/runs/r1"), Some(("r1", Ok("r1".into()))));
        assert_eq!(
            id("/api/runs/r1/tasks/t/logs"),
            Some(("r1", Ok("r1".into())))
        );
        assert_eq!(id("/api/archive/runs/r1"), Some(("r1", Ok("r1".into()))));
        // Escaped, as the route's `Path` reads it.
        assert_eq!(
            id("/api/runs/%72%31/logs"),
            Some(("%72%31", Ok("r1".into())))
        );
        assert_eq!(
            id("/api/runs/%73pecs"),
            Some(("%73pecs", Ok("specs".into())))
        );
        assert_eq!(id("/api/runs/%ff"), Some(("%ff", Err(()))));
        for none in [
            "/api/runs",
            "/api/runs/",
            "/api/runs//x",
            "/api/runs/specs",
            "/api/runs/sources",
            "/api/runs/refs",
            "/api/archive/runs",
            "/api/workflows/w/runs",
            "/API/runs/r1",
            "api/runs/r1",
        ] {
            assert_eq!(id(none), None, "{none}");
        }
    }

    /// The routes `main.rs` declares whose path names a run, a task, or a
    /// thing of either (an artifact, a dataset, a backfill, an attestation,
    /// an outbox, a dead letter, a conversation), or any `{id}`: each is read
    /// by the read scope (`/api/runs/{id}…`, `/api/archive/runs/{id}…`), or
    /// named here with why it needs not be. A route added that names one is
    /// neither until it is put in one or the other.
    #[test]
    fn every_route_that_names_a_run_is_scoped_or_says_why_not() {
        const EXEMPT: &[(&str, &str)] = &[
            (
                "/api/actions/intents/{id}",
                "an intent's: its readers alone (may_read_intent)",
            ),
            (
                "/api/actions/intents/{id}/confirm-stopped",
                "an intent's: an admin's",
            ),
            (
                "/api/actions/intents/{id}/execute",
                "an intent's: its readers alone, then its proposer",
            ),
            (
                "/api/actions/intents/{id}/plan",
                "an intent's: its readers alone",
            ),
            (
                "/api/actions/intents/{id}/rollback",
                "an intent's: its readers alone, then its proposer",
            ),
            (
                "/api/actions/intents/{id}/withdraw",
                "an intent's: its readers alone, then its proposer",
            ),
            (
                "/api/archive/runs",
                "a list: filtered in its SQL (ActionScope, readable_sql)",
            ),
            (
                "/api/artifacts/rotate",
                "an admin's, of the store as a whole",
            ),
            ("/api/artifacts/sync", "an admin's, of the store as a whole"),
            ("/api/attestations", "an admin's (a key's chain)"),
            (
                "/api/backfills",
                "a schedule's: an action workflow is never scheduled",
            ),
            (
                "/api/backfills/{id}",
                "a schedule's: an action workflow is never scheduled",
            ),
            (
                "/api/backfills/{id}/cancel",
                "a schedule's: an action workflow is never scheduled",
            ),
            ("/api/ci/runs", "makes a CI run, and reads none"),
            ("/api/conversations", "an agent's conversations: no run"),
            ("/api/conversations/{id}", "an agent's conversation: no run"),
            (
                "/api/conversations/{id}/close",
                "an agent's conversation: no run",
            ),
            (
                "/api/conversations/{id}/events",
                "an agent's conversation: no run",
            ),
            (
                "/api/conversations/{id}/journal",
                "an agent's conversation: no run",
            ),
            ("/api/datasets", "datasets by URI: no run"),
            (
                "/api/datasets/events",
                "a list: filtered in its SQL (ActionScope)",
            ),
            (
                "/api/dead-letters",
                "submissions that made no run: no intent path submits one",
            ),
            (
                "/api/dead-letters/{id}",
                "a submission that made no run: no intent path submits one",
            ),
            (
                "/api/dead-letters/{id}/redrive",
                "a compiled action run's name is refused (dead_letter_action_run_refusal)",
            ),
            ("/api/environments/{id}", "an environment: no run"),
            ("/api/environments/{id}/policy", "an environment: no run"),
            (
                "/api/environments/{id}/secrets/{name}",
                "an environment: no run",
            ),
            ("/api/git-repos/{id}", "a repository: no run"),
            ("/api/git-repos/{id}/auth", "a repository: no run"),
            ("/api/git-repos/{id}/sync", "a repository: no run"),
            (
                "/api/outbox/ci/ack",
                "a service in ci:trigger, the CI relay",
            ),
            (
                "/api/outbox/ci/claim",
                "a service in ci:trigger, the CI relay",
            ),
            ("/api/runners", "runners: an admin's"),
            ("/api/runners/join-tokens", "runners: an admin's"),
            (
                "/api/runners/join-tokens/{id}/revoke",
                "runners: an admin's",
            ),
            ("/api/runners/queue", "runners: an admin's"),
            ("/api/runners/{id}/drain", "runners: an admin's"),
            ("/api/runners/{id}/revoke", "runners: an admin's"),
            (
                "/api/runs",
                "a list: filtered in its SQL; a POST makes a run",
            ),
            ("/api/runs/refs", "a list: filtered in its SQL"),
            ("/api/runs/sources", "a list: filtered in its SQL"),
            ("/api/runs/specs", "a list: filtered in its SQL"),
            (
                "/api/schedules/{id}",
                "a schedule: an action workflow is never scheduled",
            ),
            (
                "/api/schedules/{id}/backfill",
                "a schedule: an action workflow is never scheduled",
            ),
            ("/api/settings/dead-letters", "an admin's setting: no run"),
            ("/api/tokens/{id}", "a token: no run"),
            (
                "/api/workflow-artifacts/{id}",
                "read as its run is, in its handler (by_number)",
            ),
            ("/api/workflows/{id}", "a workflow: no run"),
            (
                "/api/workflows/{id}/run",
                "makes a run; an action workflow is refused",
            ),
            ("/api/workflows/{id}/runs", "a list: filtered in its SQL"),
            ("/api/workflows/{id}/state", "a workflow: no run"),
            ("/api/workflows/{id}/sync-to-git", "a workflow: no run"),
            ("/api/workflows/{id}/versions", "a workflow: no run"),
            ("/runner/v1", "a runner's"),
            (
                "/runner/v1/conversations/{id}/complete",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/conversations/{id}/journal",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/conversations/{id}/release",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/conversations/{id}/runs",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/conversations/{id}/tokens/reserve",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/conversations/{id}/tokens/settle",
                "a runner's session, its own claims",
            ),
            ("/runner/v1/queue", "a runner's"),
            ("/runner/v1/register", "a runner's"),
            ("/runner/v1/sessions", "a runner's"),
            (
                "/runner/v1/sessions/{id}",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/sessions/{id}/claim",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/sessions/{id}/heartbeat",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/tasks/{id}/logs/{seq}",
                "a runner's session, its own claims",
            ),
            (
                "/runner/v1/tasks/{id}/result",
                "a runner's session, its own claims",
            ),
            (
                "/task/v1/artifacts/runs/{run}/{task}/{name}",
                "a task's credential: an apply run's plan task, its intent's plan alone",
            ),
            (
                "/task/v1/artifacts/{task}/{name}",
                "a task's credential: its own run",
            ),
        ];
        let src = include_str!("main.rs");
        let names = |p: &str| {
            [
                "run",
                "task",
                "{id}",
                "artifact",
                "dataset",
                "backfill",
                "attest",
                "outbox",
                "dead-letter",
                "conversation",
            ]
            .iter()
            .any(|n| p.contains(n))
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut rest = src;
        while let Some(at) = rest.find("\"/") {
            let tail = &rest[at + 1..];
            let Some(end) = tail.find('"') else { break };
            let path = &tail[..end];
            rest = &tail[end..];
            if !(path.starts_with("/api")
                || path.starts_with("/runner")
                || path.starts_with("/task"))
            {
                continue;
            }
            // A family a one-node build answers 501 for, or the API's own
            // not-found: no route of a run.
            if path.ends_with("{*rest}") || !names(path) {
                continue;
            }
            seen.insert(path.to_string());
        }
        assert!(
            seen.len() > 60,
            "fewer routes read from main.rs than there are: {seen:?}"
        );
        for path in &seen {
            let scoped = run_of_path(path).is_some();
            let exempt = EXEMPT.iter().any(|(p, _)| p == path);
            assert!(
                scoped || exempt,
                "{path} names a run or a thing of one: scope it, or say in EXEMPT why it needs not be"
            );
            assert!(
                !(scoped && exempt),
                "{path} is scoped: it needs no exemption"
            );
        }
        for (path, why) in EXEMPT {
            assert!(
                seen.contains(*path),
                "{path} ({why}) is no route of main.rs now"
            );
        }
    }

    /// The compiled action runs' names are matched lowercased (the archive
    /// list's SQL, `lower(a.name) = ANY(...)`): each is lowercase.
    #[test]
    fn the_reserved_names_are_lowercase() {
        for name in [
            dagron_core::action::PLAN_DAG,
            dagron_core::action::APPLY_DAG,
            dagron_core::action::RECOVER_DAG,
        ] {
            assert_eq!(name, name.to_ascii_lowercase());
        }
    }

    #[test]
    fn a_stand_in_is_said_back_as_the_id_asked_of() {
        assert_eq!(
            replace_all(b"no run 'abc' (abc)", b"abc", b"r1"),
            b"no run 'r1' (r1)"
        );
        assert_eq!(replace_all(b"", b"abc", b"r1"), b"");
        assert_eq!(replace_all(b"ab", b"abc", b"r1"), b"ab");
    }
}
