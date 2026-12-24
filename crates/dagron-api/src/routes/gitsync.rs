//! "Sync to Git" — commit a workflow's raw DAG spec to the configured GitOps
//! repo on a new branch and open a pull request, via the GitHub REST API.
//!
//! A proposal: the body's `spec`, when given, is the edit proposed, committed as
//! written and never stored, so a git-managed workflow (whose `PUT` is refused)
//! can be changed by pull request, and the datastore keeps git's definition until
//! the merge comes back through the pull. It is checked as a `PUT` would check it,
//! and keeps the workflow's name: the file it lands in is named for it. With no
//! body, the stored spec is committed, as before.
//!
//! Server-side auth: dagron-api holds a single GitHub token (env), so PRs are
//! authored by that identity. The committed file is the **raw DAG spec** at
//! `<GIT_PATH_PREFIX><name>.yaml` — it is version history, not a Workflow CR, so
//! merging it does not feed the operator (by design).
//!
//! Config (all required except where noted):
//!   GITHUB_TOKEN        PAT / app token with `repo` (contents + pull_requests)
//!   GIT_REPO            "owner/name"
//!   GIT_BASE            base branch (default "main")
//!   GIT_PATH_PREFIX     path prefix for committed specs (default: the `path` of the connected
//!                       git repo matching GIT_REPO, so a merged PR lands where the pull loop
//!                       watches; "dags/" when no such repo is connected)
//!   GIT_API_BASE        API root (default "https://api.github.com"; set for GHE)

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::AuthUser;
use crate::state::AppState;

type ApiError = (StatusCode, String);

struct GitConfig {
    token: String,
    repo: String,
    base: String,
    path_prefix: String,
    api_base: String,
}

impl GitConfig {
    fn from_env() -> Result<Self, ApiError> {
        let token = env("GITHUB_TOKEN")?;
        let repo = env("GIT_REPO")?;
        Ok(Self {
            token,
            repo,
            base: std::env::var("GIT_BASE").unwrap_or_else(|_| "main".to_string()),
            path_prefix: std::env::var("GIT_PATH_PREFIX").unwrap_or_else(|_| "dags/".to_string()),
            api_base: std::env::var("GIT_API_BASE")
                .unwrap_or_else(|_| "https://api.github.com".to_string()),
        })
    }
}

/// Whether a connected repo URL (`https://github.com/o/n.git`, `git@github.com:o/n.git`, ...) is the
/// `owner/name` in `GIT_REPO`.
fn url_is_repo(url: &str, repo: &str) -> bool {
    let url = url.trim().trim_end_matches('/').trim_end_matches(".git").to_lowercase();
    let repo = repo.trim().to_lowercase();
    url.ends_with(&format!("/{repo}")) || url.ends_with(&format!(":{repo}"))
}

/// `<path>/` of the connected git repo that is `GIT_REPO`: the directory the pull loop already
/// watches. `Ok(None)` means the lookup succeeded and no connected repo is that one.
///
/// The datastore error is returned, never folded into `None`: the caller reads `None` as "keep the
/// `dags/` default", so a transient failure here would open a pull request against a directory the
/// pull loop is not watching and report it as a success — the exact failure this default exists to
/// prevent. Better a 500 the operator retries.
async fn connected_repo_prefix(pool: &sqlx::PgPool, repo: &str) -> Result<Option<String>, ApiError> {
    // Ordered: the https and ssh spellings of one forge repo are distinct `url`s, so the UNIQUE
    // constraint allows both to be connected, and which of the two answered would otherwise be
    // whichever row the scan happened to return first. `created_at` is RFC3339, so it sorts as text.
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT url, path FROM git_repos ORDER BY created_at, id")
        .fetch_all(pool)
        .await
        .map_err(|e| internal(format!("reading the connected repositories: {e}")))?;
    Ok(rows
        .into_iter()
        .find(|(url, _)| url_is_repo(url, repo))
        .map(|(_, path)| format!("{}/", path.trim_matches('/'))))
}

fn env(key: &str) -> Result<String, ApiError> {
    std::env::var(key).map_err(|_| {
        (
            StatusCode::NOT_IMPLEMENTED,
            format!("git sync is not configured: set {key}"),
        )
    })
}

/// `POST /api/workflows/:id/sync-to-git`'s optional body: the spec proposed.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ProposeBody {
    #[serde(default)]
    pub spec: Option<String>,
}

/// The spec a request proposes, read from its raw body: none for an empty body (or one with no
/// `spec`), which commits the stored spec. Any other body must be that JSON, whatever its
/// `Content-Type` says: an `Option<Json<_>>` reads a body sent with no `Content-Type` as no body,
/// and would open a pull request of the stored spec in place of the edit, as a success.
fn proposed_spec(body: &[u8]) -> Result<Option<String>, ApiError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    serde_json::from_slice::<ProposeBody>(body).map(|b| b.spec).map_err(|e| {
        (StatusCode::BAD_REQUEST, format!("the body is not {{\"spec\": \"<yaml>\"}}: {e}"))
    })
}

/// What the pull request commits: the proposed spec, checked, or else the stored one.
///
/// A proposal is validated as an edit would be, and must keep the workflow's name, the one it is
/// stored under: the file is named for it, and the pull applies a file to the workflow its spec's
/// `name:` names, so a renamed spec would come back from the merge as a second workflow. (That
/// name, not the stored spec's `name:`, which a `PUT` with `name` lets differ.)
fn proposal_content(
    name: &str,
    stored_spec: &str,
    proposed: Option<&str>,
) -> Result<(String, Option<crate::routes::control::DagSpecInput>), ApiError> {
    let Some(proposed) = proposed else {
        return Ok((stored_spec.to_string(), None));
    };
    if proposed.trim().is_empty() {
        return Err((StatusCode::BAD_REQUEST, "spec is empty: propose a workflow, or send no body to commit the stored one".into()));
    }
    let spec = crate::routes::control::parse_and_validate(proposed)?;
    if spec.name != name {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "a proposal keeps the workflow's name: the spec's `name:` must be '{name}', the \
                 name it is stored under, and it says '{}'. To rename the workflow, rename it in \
                 git, or create a new one",
                spec.name
            ),
        ));
    }
    Ok((proposed.to_string(), Some(spec)))
}

#[derive(Serialize)]
pub struct SyncResponse {
    pub pr_url: String,
    pub branch: String,
    pub path: String,
}

/// `POST /api/workflows/:id/sync-to-git`, with an optional `{"spec": "<yaml>"}` to propose.
pub async fn sync_to_git(
    AuthUser(claims): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<String>,
    raw: axum::body::Bytes,
) -> Result<Json<SyncResponse>, ApiError> {
    // Who may: any session but a `viewer`, as for a `PUT`. Neither handler checks a role; the
    // read-only gate is `routes::audit::audit_mutations`, layered over every route in main.rs.
    let proposed = proposed_spec(&raw)?;
    let mut cfg = GitConfig::from_env()?;
    if std::env::var("GIT_PATH_PREFIX").is_err() {
        if let Some(prefix) = connected_repo_prefix(&state.read_pool, &cfg.repo).await? {
            cfg.path_prefix = prefix;
        }
    }

    // Load the workflow's name + spec.
    let row: Option<(String, String)> =
        sqlx::query_as("SELECT name, spec FROM workflows WHERE id = $1")
            .bind(&id)
            .fetch_optional(&state.read_pool)
            .await
            .map_err(|e| internal(format!("db: {e}")))?;
    let Some((name, stored)) = row else {
        return Err((StatusCode::NOT_FOUND, format!("workflow '{id}' not found")));
    };
    let (spec, parsed) = proposal_content(&name, &stored, proposed.as_deref())?;
    if let Some(parsed) = &parsed {
        crate::routes::workflows::validate_imports(&state, parsed, &spec).await?;
    }

    let slug = slugify(&name);
    let path = format!("{}{}.yaml", cfg.path_prefix, slug);
    let branch = format!("dagron/{}-{}", slug, &Uuid::new_v4().simple().to_string()[..8]);

    let http = reqwest::Client::builder()
        .user_agent("dagron-api")
        // Bound every GitHub call so a stalled upstream can't pin a request handler.
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .map_err(|e| internal(format!("http client: {e}")))?;

    // 1) base branch head sha.
    let base_sha = gh_get(&http, &cfg, &format!("/git/ref/heads/{}", cfg.base))
        .await?
        .pointer("/object/sha")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| internal("could not read base branch sha".into()))?;

    // 2) create the feature branch off base.
    gh_post(
        &http,
        &cfg,
        "/git/refs",
        json!({ "ref": format!("refs/heads/{branch}"), "sha": base_sha }),
    )
    .await?;

    // 3) existing file sha on the new branch (the PUT's target ref, so an update
    //    carries the right blob sha even if base advanced after we cut the branch).
    let existing_sha = gh_get_opt(&http, &cfg, &format!("/contents/{path}?ref={branch}"))
        .await?
        .as_ref()
        .and_then(|v| v.pointer("/sha"))
        .and_then(Value::as_str)
        .map(str::to_string);

    // 4) commit the spec onto the branch.
    let content_b64 = base64::engine::general_purpose::STANDARD.encode(spec.as_bytes());
    let mut put = json!({
        "message": format!("dagron: sync workflow '{name}'"),
        "content": content_b64,
        "branch": branch,
    });
    if let Some(sha) = existing_sha {
        put["sha"] = Value::String(sha);
    }
    gh_put(&http, &cfg, &format!("/contents/{path}"), put).await?;

    // 5) open the PR.
    // Attribute by display name only; keep the requester's email out of repo metadata.
    let what = if parsed.is_some() {
        "Proposes an edit to"
    } else {
        "Updates"
    };
    let body = format!(
        "Synced from the dagron UI by {}.\n\n{what} the raw DAG spec for `{name}`.",
        claims.name
    );
    let pr = gh_post(
        &http,
        &cfg,
        "/pulls",
        json!({
            "title": format!("dagron: update workflow '{name}'"),
            "head": branch,
            "base": cfg.base,
            "body": body,
        }),
    )
    .await?;
    let pr_url = pr
        .get("html_url")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();

    tracing::info!(%name, %branch, %pr_url, "workflow synced to git");
    Ok(Json(SyncResponse { pr_url, branch, path }))
}

// ── GitHub REST helpers ─────────────────────────────────────────────────────

async fn gh_get(http: &reqwest::Client, cfg: &GitConfig, path: &str) -> Result<Value, ApiError> {
    gh_get_opt(http, cfg, path)
        .await?
        .ok_or_else(|| (StatusCode::BAD_GATEWAY, format!("github: {path} not found")))
}

/// GET that maps 404 to `None` (used to probe whether a file already exists).
async fn gh_get_opt(
    http: &reqwest::Client,
    cfg: &GitConfig,
    path: &str,
) -> Result<Option<Value>, ApiError> {
    let res = http
        .get(format!("{}/repos/{}{}", cfg.api_base, cfg.repo, path))
        .bearer_auth(&cfg.token)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("github request failed: {e}")))?;
    if res.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let v = parse(res).await?;
    Ok(Some(v))
}

async fn gh_post(
    http: &reqwest::Client,
    cfg: &GitConfig,
    path: &str,
    body: Value,
) -> Result<Value, ApiError> {
    let res = http
        .post(format!("{}/repos/{}{}", cfg.api_base, cfg.repo, path))
        .bearer_auth(&cfg.token)
        .header("Accept", "application/vnd.github+json")
        .json(&body)
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("github request failed: {e}")))?;
    parse(res).await
}

async fn gh_put(
    http: &reqwest::Client,
    cfg: &GitConfig,
    path: &str,
    body: Value,
) -> Result<Value, ApiError> {
    let res = http
        .put(format!("{}/repos/{}{}", cfg.api_base, cfg.repo, path))
        .bearer_auth(&cfg.token)
        .header("Accept", "application/vnd.github+json")
        .json(&body)
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("github request failed: {e}")))?;
    parse(res).await
}

/// Turn a GitHub response into JSON, surfacing the API's error message on non-2xx.
async fn parse(res: reqwest::Response) -> Result<Value, ApiError> {
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    if !status.is_success() {
        let msg = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_string))
            .unwrap_or(text);
        return Err((StatusCode::BAD_GATEWAY, format!("github {status}: {msg}")));
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// Make a filesystem/branch-safe slug from a (possibly namespaced) workflow name.
fn slugify(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
        .collect();
    let s = s.trim_matches('-').to_lowercase();
    if s.is_empty() { "workflow".to_string() } else { s }
}

fn internal(msg: String) -> ApiError {
    tracing::error!(%msg, "git sync failed");
    (StatusCode::INTERNAL_SERVER_ERROR, msg)
}

#[cfg(test)]
mod tests {
    use super::{proposal_content, proposed_spec, url_is_repo};
    use axum::http::StatusCode;

    const STORED: &str = "name: nightly\ntasks:\n  - name: a\n    command: [echo, a]\n";

    /// No body commits the stored spec; a proposal is committed as written, and nothing is
    /// stored (the function has no datastore to write to).
    #[test]
    fn a_proposal_is_committed_as_written_and_no_body_commits_the_stored_spec() {
        let (spec, parsed) = proposal_content("nightly", STORED, None).unwrap();
        assert_eq!(spec, STORED);
        assert!(parsed.is_none());

        let edit = "# a comment kept\nname: nightly\ntasks:\n  - name: b\n    command: [echo, b]\n";
        let (spec, parsed) = proposal_content("nightly", STORED, Some(edit)).unwrap();
        assert_eq!(spec, edit, "the author's text, comments and all");
        assert_eq!(parsed.unwrap().name, "nightly");
    }

    /// A proposal is checked as an edit is, keeps the workflow's name, and is not empty.
    #[test]
    fn a_proposal_is_refused_when_it_is_invalid_renamed_or_empty() {
        let bad = proposal_content("nightly", STORED, Some("name: nightly\ntasks: [")).unwrap_err();
        assert_eq!(bad.0, StatusCode::BAD_REQUEST);

        let renamed = "name: weekly\ntasks:\n  - name: a\n    command: [echo, a]\n";
        let refused = proposal_content("nightly", STORED, Some(renamed)).unwrap_err();
        assert_eq!(refused.0, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(refused.1.contains("'nightly'") && refused.1.contains("'weekly'"), "{}", refused.1);

        assert_eq!(proposal_content("nightly", STORED, Some("  \n")).unwrap_err().0, StatusCode::BAD_REQUEST);
    }

    /// The name kept is the one the workflow is stored under, whatever its stored spec says.
    #[test]
    fn the_name_kept_is_the_one_the_workflow_is_stored_under() {
        // Renamed by a PUT with `name`: stored as `renamed-in-ui`, its spec still says `nightly`.
        // The pull applies a file by its spec's name, so the proposal must say `renamed-in-ui`.
        let edit = "name: renamed-in-ui\ntasks:\n  - name: a\n    command: [echo, a]\n";
        assert!(proposal_content("renamed-in-ui", STORED, Some(edit)).is_ok());
        let as_stored = proposal_content("renamed-in-ui", STORED, Some(STORED)).unwrap_err();
        assert_eq!(as_stored.0, StatusCode::UNPROCESSABLE_ENTITY);
    }

    /// No body, or one with no `spec`, commits the stored spec; any other body must be the JSON,
    /// so an edit is never replaced by the stored spec without a word.
    #[test]
    fn a_body_is_the_proposal_or_refused_never_read_as_no_body() {
        assert_eq!(proposed_spec(b"").unwrap(), None);
        assert_eq!(proposed_spec(b" \n").unwrap(), None);
        assert_eq!(proposed_spec(b"{}").unwrap(), None);
        assert_eq!(proposed_spec(b"{\"spec\": null}").unwrap(), None);
        assert_eq!(proposed_spec(b"{\"spec\": \"name: x\"}").unwrap().as_deref(), Some("name: x"));
        for bad in [&b"name: nightly"[..], b"{\"spec\": ", b"{\"spec\": 3}", b"spec=name%3A+x", b"{\"yaml\": \"name: x\"}"] {
            assert_eq!(proposed_spec(bad).unwrap_err().0, StatusCode::BAD_REQUEST, "{}", String::from_utf8_lossy(bad));
        }
    }

    /// The connected repo is found from the forms a URL is stored in, and only when `owner/name` matches whole.
    #[test]
    fn a_connected_url_is_matched_to_git_repo() {
        assert!(url_is_repo("https://github.com/Acme/Flows.git", "acme/flows"));
        assert!(url_is_repo("git@github.com:acme/flows.git", "acme/flows"));
        assert!(url_is_repo("ssh://git@host/acme/flows/", "acme/flows"));
        assert!(!url_is_repo("https://github.com/acme/flows-extra.git", "acme/flows"));
        assert!(!url_is_repo("https://github.com/other-acme/flows.git", "acme/flows"));
    }
}
