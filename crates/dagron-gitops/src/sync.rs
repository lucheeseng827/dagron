//! Clone a connected repo, validate its workflow specs, upsert them.
//!
//! Moved verbatim-in-behaviour out of `dagron-api::routes::gitrepos`, which used
//! to do this inside the HTTP gateway. The gateway runs on distroless (no shell,
//! no git binary), so every sync failed with `running git: No such file or
//! directory` — the feature was unreachable on the shipped image. Rather than put
//! git into the internet-facing container for a feature most deployments never
//! enable, the work lives here, in an image that is deployed only when GitOps is
//! wanted.
//!
//! The hardening the gateway version carried comes along unchanged: symlinks are
//! never followed (a repo cannot `dagron -> /etc`), the clone directory is a
//! scratch dir removed on drop, tokens are injected only for trusted https hosts
//! and redacted from every surfaced error, and both git invocations are bounded
//! by a timeout.
//!
//! **Two shapes of repository.** A *plain* repo is a directory of specs, each
//! validated and upserted on its own — one bad file is a warning, the rest
//! sync. A *signed bundle* is the same directory carrying a `manifest.json` +
//! `manifest.sig` (see `dagron_crypto::bundle` and docs/BUNDLES.md): the
//! presence of the manifest is the switch, and from then on the semantics are
//! all-or-nothing — the signature must verify against `DAGRON_BUNDLE_PUBKEYS`,
//! every listed spec must hash and parse, and the whole set lands in one
//! transaction with a version row per workflow stamped with the bundle's
//! provenance. A bundle that fails any check changes nothing, and
//! `DAGRON_BUNDLE_REQUIRE=1` makes the worker refuse plain repos altogether.
//!
//! **Template libraries.** A spec that imports templates (`use: [lib]`) is only
//! checkable once its libraries are merged in, so it is validated after the
//! other files: against the libraries this sync defines (the version git is
//! about to write) and then those already saved, merged the way dagron-api
//! merges them (`dagron_core::uses`). What is stored is the file as written,
//! `use:` and all; dagron-api resolves the imports again at each run.

use std::collections::{HashMap, HashSet};
use std::path::{Path as FsPath, PathBuf};
use std::time::Duration;

use dagron_crypto::bundle::{MANIFEST_FILE, PUBKEYS_ENV};
use uuid::Uuid;

/// Set to `1`/`true` to refuse repositories that carry no signed manifest —
/// for deployments where "the workflow directory is what Git says" is not a
/// strong enough statement of where a definition came from.
pub const BUNDLE_REQUIRE_ENV: &str = "DAGRON_BUNDLE_REQUIRE";

/// Ceiling on a single `git` invocation — an unreachable host must not wedge the
/// poll loop.
const GIT_TIMEOUT: Duration = Duration::from_secs(60);

/// HTTPS username used with the worker-wide token when none is configured, and
/// the fallback when a stored credential has none. Public so `main.rs` uses this
/// one rather than repeating the literal.
pub const DEFAULT_TOKEN_USER: &str = "x-access-token";

/// Outcome of a repo reconcile: the fetched commit, the workflow names upserted,
/// and any per-file validation errors (which don't abort the whole sync).
pub struct Reconcile {
    pub rev: String,
    pub synced: Vec<String>,
    /// Files that *are* dagron specs but failed to parse or upsert — actionable.
    pub errors: Vec<String>,
    /// Files that are not dagron specs at all (no `tasks:`) and were ignored.
    /// A repo's workflow directory routinely sits beside compose files, CI
    /// config, Argo manifests and Grafana provisioning; counting those as errors
    /// parked the whole repo in a red state and buried the failures worth acting
    /// on among them.
    pub skipped: usize,
    /// When the repo was a signed bundle: its provenance string
    /// (`bundle:<name>@<version>#<digest>`), so the console's last-message
    /// line names what was applied, not merely how many. `None` for a plain
    /// repo.
    pub bundle: Option<String>,
    /// Workflows retired because their file is gone (`Repo::prune`).
    pub retired: usize,
    /// `Repo::prune` was on but the sync had file errors, so nothing was retired: a file that failed
    /// validation must not take its workflow down with it.
    pub prune_skipped: bool,
}

/// What a fetch produced, before anything touches the datastore.
///
/// The bundle arm carries the scratch checkout *by ownership*: the directory
/// is removed when this value drops, so it must outlive
/// [`crate::bundle::reconcile_bundle`], which reads the files from it. The
/// plain arm has already read everything it needs and lets the checkout go.
#[derive(Debug)]
pub enum Fetched {
    Plain {
        rev: String,
        /// `(name, yaml)` of every spec that parsed.
        valid: Vec<(String, String)>,
        errors: Vec<String>,
        skipped: usize,
        /// `(file, yaml)` of every spec that imports template libraries
        /// (`use:`), not yet validated: its libraries may be saved workflows,
        /// which this half cannot see. See [`resolve_imports`].
        imports: Vec<(String, String)>,
        /// The `name:` of every spec this sync defines that failed to parse or
        /// to validate (where its name can be read): a library among them is the
        /// repository's, broken, and not the saved copy. See
        /// [`refuse_importers`].
        broken: Vec<String>,
    },
    Bundle {
        rev: String,
        /// The bundle directory (`<checkout>/<repo.path>`), still on disk.
        dir: PathBuf,
        _scratch: TempDir,
    },
}

/// One connected repo, as far as syncing is concerned.
pub struct Repo {
    /// `git_repos.id`: stamped on every workflow this repo writes (`workflows.managed_by`).
    pub id: String,
    /// Display name, for the version author (`git:<name>@<rev>`).
    pub name: String,
    /// Retire workflows whose file disappeared, after a sync with no file errors.
    pub prune: bool,
    pub url: String,
    pub branch: String,
    pub path: String,
    /// This repo's own credential, already decrypted by the caller. `None` falls
    /// back to the worker-wide `DAGRON_GIT_TOKEN` (trusted forge hosts only), or
    /// to an unauthenticated clone.
    pub auth: Option<GitAuth>,
}

/// A decrypted Git credential. Two kinds because the forges hand out two kinds:
/// HTTPS tokens (GitHub App installation tokens, GitLab project access tokens)
/// and SSH keys (deploy keys, and every host that only speaks `git@`).
#[derive(Clone)]
pub enum GitAuth {
    Token {
        username: String,
        token: String,
    },
    Ssh {
        key: String,
        /// SSH account to connect as. dagron-api stores one for every SSH
        /// credential (operator input, else the URL's, else `git`) and the
        /// console shows it back, so dropping it here would mean the clone
        /// connecting as somebody other than the user the console reports.
        user: Option<String>,
        known_hosts: Option<String>,
    },
}

impl std::fmt::Debug for GitAuth {
    /// Hand-written so a stray `{:?}` in a log line can never print a token or
    /// a private key.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GitAuth::Token { username, .. } => write!(f, "Token {{ username: {username:?} }}"),
            GitAuth::Ssh { user, known_hosts, .. } => {
                write!(f, "Ssh {{ user: {user:?}, known_hosts: {} }}", known_hosts.is_some())
            }
        }
    }
}

/// Clone, validate, and upsert every workflow under `repo.path`.
///
/// `Err` is a human-readable message stored on the row (clone failed, path
/// missing, …); per-file parse errors are collected into `Reconcile::errors` so
/// one bad file doesn't block the good ones.
pub async fn reconcile(pool: &sqlx::PgPool, repo: &Repo) -> Result<Reconcile, String> {
    let (rev, mut valid, mut errors, skipped, imports) =
        match fetch_and_validate(&repo.url, &repo.branch, &repo.path, repo.auth.as_ref()).await? {
            Fetched::Plain { rev, valid, errors, skipped, imports, broken } => {
                let (imports, refused) = refuse_importers(imports, &broken, BROKEN);
                let mut errors = errors;
                errors.extend(refused);
                (rev, valid, errors, skipped, imports)
            }
            Fetched::Bundle { rev, dir, _scratch } => {
                // Fail closed on the worker's own configuration: a bundle on a
                // worker with no trust set is not "unsigned, so sync it the
                // old way" — it is an error the operator sees on the repo row.
                let keys = dagron_crypto::bundle::pubkeys_from_env().map_err(|e| {
                    format!(
                        "'{}' carries a {MANIFEST_FILE} but this worker cannot verify it: {e} — set {PUBKEYS_ENV} on the dagron-gitops worker",
                        repo.path
                    )
                })?;
                let applied = crate::bundle::reconcile_bundle(pool, &repo.id, &dir, &keys).await?;
                // A bundle that applied has no per-file errors by construction.
                let retired = if repo.prune {
                    retire_missing(pool, &repo.id, &applied.synced).await?
                } else {
                    0
                };
                return Ok(Reconcile {
                    rev,
                    synced: applied.synced,
                    errors: Vec::new(),
                    skipped: 0,
                    bundle: Some(applied.provenance),
                    retired,
                    prune_skipped: false,
                });
            }
        };
    if !imports.is_empty() {
        let rows = load_libraries(pool, &libraries_outside(&valid, &imports)).await?;
        let (saved, retiring) = split_retiring(rows, repo.prune.then_some(repo.id.as_str()));
        let (imports, refused) = refuse_importers(imports, &retiring, RETIRING);
        errors.extend(refused);
        for result in resolve_imports(&valid, &imports, Some(&saved)) {
            match result {
                Ok(spec) => valid.push(spec),
                Err(e) => errors.push(e),
            }
        }
    }
    apply_plain(pool, repo, rev, valid, errors, skipped).await
}

/// The saved workflows named `names` (`name`, `spec`, `managed_by`): the
/// template libraries a sync's imports need that the sync does not define
/// itself. The same rows dagron-api resolves `use:` against.
async fn load_libraries(pool: &sqlx::PgPool, names: &[String]) -> Result<Vec<SavedLibrary>, String> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<SavedLibrary> = sqlx::query_as("SELECT name, spec, managed_by FROM workflows WHERE name = ANY($1)")
        .bind(names)
        .fetch_all(pool)
        .await
        .map_err(|e| format!("loading template libraries: {e}"))?;
    Ok(rows)
}

/// Whether a spec imports template libraries (`use:`).
pub(crate) fn has_imports(yaml: &str) -> bool {
    serde_yaml::from_str::<serde_yaml::Value>(yaml)
        .map(|v| !dagron_core::uses::direct_uses(&v).is_empty())
        .unwrap_or(false)
}

/// A spec's `name:`, where it can be read: from the YAML, or, from a file that
/// no longer parses, its top-level `name:` line.
fn spec_name(yaml: &str) -> Option<String> {
    if let Ok(v) = serde_yaml::from_str::<serde_yaml::Value>(yaml) {
        return v.get("name")?.as_str().map(str::to_string);
    }
    let line = yaml.lines().find_map(|l| l.strip_prefix("name:"))?;
    let value = line.split(" #").next().unwrap_or("").trim();
    let value = value.trim_matches(|c| c == '"' || c == '\'');
    (!value.is_empty()).then(|| value.to_string())
}

/// A saved workflow a sync's import may name: `name`, `spec`, `managed_by`.
type SavedLibrary = (String, String, Option<String>);

/// Why a library this sync defines but could not validate is not looked up.
const BROKEN: &str = "whose file in this sync is invalid (its error is listed); not checked against the saved copy";
/// Why a saved library this pruning sync is about to retire is not used.
const RETIRING: &str =
    "whose file is gone from this repository, which prunes: this sync would retire it; not checked against the saved copy";

/// The saved libraries a sync may resolve imports against, and the names of
/// those it must not: with `pruning` (this repository's id, when it prunes),
/// a library this repository manages and no longer defines is retired by this
/// very sync, so a pipeline accepted against it would lose it at once.
fn split_retiring(rows: Vec<SavedLibrary>, pruning: Option<&str>) -> (HashMap<String, String>, Vec<String>) {
    let mut saved = HashMap::new();
    let mut retiring = Vec::new();
    for (name, spec, managed_by) in rows {
        if pruning.is_some() && managed_by.as_deref() == pruning {
            retiring.push(name);
        } else {
            saved.insert(name, spec);
        }
    }
    (saved, retiring)
}

/// Refuse the importing files that use a library named in `libraries`, saying
/// `why`: one this sync defines but could not validate ([`BROKEN`]), or one it
/// is about to retire ([`RETIRING`]). Checked against the saved copy instead,
/// a pipeline would be accepted against a library the repository no longer
/// holds, and run against it. The rest are returned, to resolve.
fn refuse_importers(imports: Vec<(String, String)>, libraries: &[String], why: &str) -> (Vec<(String, String)>, Vec<String>) {
    if libraries.is_empty() {
        return (imports, Vec::new());
    }
    let mut kept = Vec::new();
    let mut refused = Vec::new();
    for (file, yaml) in imports {
        let names = serde_yaml::from_str::<serde_yaml::Value>(&yaml)
            .ok()
            .and_then(|v| dagron_core::uses::library_names(&v).ok())
            .unwrap_or_default();
        match names.iter().find(|n| libraries.contains(n)) {
            Some(lib) => refused.push(format!("{file}: imports library '{lib}', {why}")),
            None => kept.push((file, yaml)),
        }
    }
    (kept, refused)
}

/// The library names `imports` use that no file in `synced` defines: the ones
/// to look for among saved workflows. A malformed `use:` entry is skipped here
/// and reported by [`resolve_imports`].
fn libraries_outside(synced: &[(String, String)], imports: &[(String, String)]) -> Vec<String> {
    let mut names: Vec<String> = imports
        .iter()
        .filter_map(|(_, yaml)| serde_yaml::from_str::<serde_yaml::Value>(yaml).ok())
        .filter_map(|v| dagron_core::uses::library_names(&v).ok())
        .flatten()
        .filter(|n| !synced.iter().any(|(s, _)| s == n))
        .collect();
    names.sort();
    names.dedup();
    names
}

/// Validate each importing spec in `imports` (`(file, yaml)`) with its
/// libraries merged in, as dagron-api validates one on save.
///
/// A library is looked for among the specs this sync defines (`synced`, and
/// the importing files themselves, which a library may not be), then among
/// `saved`. `saved: None` is a signed bundle: what a library holds decides what
/// runs, so a bundle may only import libraries it signs.
///
/// One result per file, in order: `(name, yaml)` with the YAML exactly as
/// written, `use:` and all, or the error, prefixed with the file.
pub(crate) fn resolve_imports(
    synced: &[(String, String)],
    imports: &[(String, String)],
    saved: Option<&HashMap<String, String>>,
) -> Vec<Result<(String, String), String>> {
    // The importing files by their `name:`, for the one-level rule's message.
    let importing: Vec<(String, &str)> = imports
        .iter()
        .filter_map(|(_, yaml)| {
            let v: serde_yaml::Value = serde_yaml::from_str(yaml).ok()?;
            Some((v.get("name")?.as_str()?.to_string(), yaml.as_str()))
        })
        .collect();
    let find = |lib: &str| -> Option<&str> {
        synced
            .iter()
            .find(|(n, _)| n == lib)
            .map(|(_, y)| y.as_str())
            .or_else(|| importing.iter().find(|(n, _)| n == lib).map(|(_, y)| *y))
            .or_else(|| saved.and_then(|s| s.get(lib)).map(String::as_str))
    };
    imports
        .iter()
        .map(|(file, yaml)| {
            let resolve = || -> Result<(String, String), String> {
                let root: serde_yaml::Value =
                    serde_yaml::from_str(yaml).map_err(|e| format!("invalid YAML: {e}"))?;
                let mut libs = HashMap::new();
                for lib in dagron_core::uses::library_names(&root)? {
                    let text = find(&lib).ok_or_else(|| match saved {
                        Some(_) => format!(
                            "`use:` names '{lib}', which is neither a workflow in this repository's path \
                             nor a saved one — add the library beside this file, or save it first"
                        ),
                        None => format!(
                            "`use:` names '{lib}', which this bundle does not define — a signed bundle \
                             may only import libraries it signs, or what runs is not what was signed"
                        ),
                    })?;
                    let spec: serde_yaml::Value = serde_yaml::from_str(text)
                        .map_err(|e| format!("library '{lib}' has an invalid spec: {e}"))?;
                    dagron_core::uses::check_library(&lib, &spec)?;
                    libs.insert(lib, spec);
                }
                let merged = dagron_core::uses::merge_uses(root, &libs)?;
                let probe = serde_yaml::to_string(&merged).map_err(|e| format!("re-serializing spec: {e}"))?;
                Ok((validate(&probe)?, yaml.clone()))
            };
            resolve().map_err(|e| format!("{file}: {e}"))
        })
        .collect()
}

/// The datastore half of a plain (unsigned) sync: upsert every valid spec as git-managed, then prune.
/// Split from [`reconcile`] so it can be tested without a git checkout.
async fn apply_plain(
    pool: &sqlx::PgPool,
    repo: &Repo,
    rev: String,
    valid: Vec<(String, String)>,
    mut errors: Vec<String>,
    skipped: usize,
) -> Result<Reconcile, String> {
    let mut synced = Vec::new();
    let mut seen = HashSet::new();
    let author = format!("git:{}@{}", repo.name, short(&rev));
    for (name, yaml) in valid {
        // `upsert_workflow` keys by name, so two files with the same DAG name
        // would silently clobber each other while `synced` counts both.
        if !seen.insert(name.clone()) {
            errors.push(format!("duplicate workflow name '{name}'"));
            continue;
        }
        match upsert_workflow(pool, &repo.id, &name, &yaml, &author).await {
            Ok(()) => synced.push(name),
            Err(e) => errors.push(format!("{name}: {e}")),
        }
    }
    // Prune only from a clean sync: a file that failed validation has no name here, so its workflow
    // would look "gone" and be retired for a typo.
    let (mut retired, mut prune_skipped) = (0, false);
    if repo.prune {
        if errors.is_empty() {
            match retire_missing(pool, &repo.id, &synced).await {
                Ok(n) => retired = n,
                Err(e) => errors.push(format!("prune: {e}")),
            }
        } else {
            prune_skipped = true;
        }
    }
    Ok(Reconcile { rev, synced, errors, skipped, bundle: None, retired, prune_skipped })
}

/// Retire (soft-delete, history kept) the workflows this repo manages whose name is not in `keep`.
/// They also stop being managed: the file is gone, so the console may edit them again, and if the
/// file comes back the next sync revives them (see [`put_managed`]).
async fn retire_missing(pool: &sqlx::PgPool, repo_id: &str, keep: &[String]) -> Result<usize, String> {
    sqlx::query(
        "UPDATE workflows SET state = 'retired', managed_by = NULL
         WHERE managed_by = $1 AND NOT (name = ANY($2))",
    )
    .bind(repo_id)
    .bind(keep)
    .execute(pool)
    .await
    .map(|r| r.rows_affected() as usize)
    .map_err(|e| format!("retiring workflows whose file is gone: {e}"))
}

/// Clone the branch and look under `path`. A directory carrying a
/// `manifest.json` is returned as [`Fetched::Bundle`] with the checkout still
/// on disk for the verifier; otherwise every workflow YAML is validated here
/// and returned as [`Fetched::Plain`]. No datastore access, so this half is
/// testable offline against a `file://` repo.
async fn fetch_and_validate(
    url: &str,
    branch: &str,
    path: &str,
    auth: Option<&GitAuth>,
) -> Result<Fetched, String> {
    // dagron-api vets a URL when the repo is connected, but this worker clones
    // whatever `git_repos.url` holds — a row written before that check existed,
    // or straight into the datastore, has never been through it. `git` reads
    // `ext::<command>` as a transport that *runs the command*, so an unchecked
    // URL here is remote code execution in the one container that holds the
    // credentials. Re-check at the point of use.
    check_clonable(url)?;
    // One scratch dir per sync, holding the checkout *and* the credential files
    // git is pointed at. They are siblings rather than nested because `git clone`
    // insists on an empty destination — and because a single guard then removes
    // the key and the credential file on every exit path, including the error
    // ones.
    let work = std::env::temp_dir().join(format!("dagron-gitops-{}", Uuid::new_v4()));
    let scratch_guard = TempDir(work.clone());
    std::fs::create_dir_all(&work).map_err(|e| format!("creating scratch dir: {e}"))?;
    let creds = GitCreds::prepare(&work, url, auth)?;
    let scratch = work.join("repo");
    clone(url, branch, &scratch, &creds).await?;
    let rev = rev_parse(&scratch).await?;

    let dir = scratch.join(path);
    // Reject a symlinked top directory (e.g. `dagron -> /etc`) before descending —
    // symlink_metadata does not follow the link.
    match std::fs::symlink_metadata(&dir) {
        Ok(md) if md.file_type().is_symlink() => {
            return Err(format!("path '{path}' is a symlink — refusing to sync"));
        }
        _ => {}
    }
    if !dir.is_dir() {
        return Err(format!("path '{path}' not found in {branch}"));
    }

    // A manifest makes the directory a signed bundle. Its *presence* is the
    // switch — not its validity — so a repo that meant to be signed and got
    // it wrong is refused rather than quietly synced file by file as if the
    // manifest were just more YAML. The checkout is handed over whole: the
    // verifier reads and hashes the files itself, and the scratch guard
    // travels with the value so nothing is removed underneath it.
    match std::fs::symlink_metadata(dir.join(MANIFEST_FILE)) {
        Ok(md) if md.file_type().is_symlink() => {
            return Err(format!("'{path}/{MANIFEST_FILE}' is a symlink — refusing to sync"));
        }
        Ok(_) => return Ok(Fetched::Bundle { rev, dir, _scratch: scratch_guard }),
        Err(_) => {}
    }
    if bundle_required() {
        return Err(format!(
            "'{path}' carries no {MANIFEST_FILE} and {BUNDLE_REQUIRE_ENV} is set — this worker only applies signed bundles (docs/BUNDLES.md)"
        ));
    }

    let mut files = Vec::new();
    collect_yaml(&dir, &mut files).map_err(|e| format!("reading '{path}': {e}"))?;
    files.sort();

    let mut valid = Vec::new();
    let mut errors = Vec::new();
    let mut skipped = 0usize;
    let mut imports = Vec::new();
    let mut broken = Vec::new();
    for file in &files {
        let rel = file.strip_prefix(&scratch).unwrap_or(file).display().to_string();
        let yaml = match std::fs::read_to_string(file) {
            Ok(y) => y,
            Err(e) => {
                errors.push(format!("{rel}: {e}"));
                continue;
            }
        };
        match spec_shape(&yaml) {
            Shape::Foreign => skipped += 1,
            Shape::Unparseable(e) => {
                broken.extend(spec_name(&yaml));
                errors.push(format!("{rel}: {e}"));
            }
            Shape::Spec if has_imports(&yaml) => imports.push((rel, yaml)),
            Shape::Spec => match validate(&yaml) {
                Ok(name) => valid.push((name, yaml)),
                Err(msg) => {
                    broken.extend(spec_name(&yaml));
                    errors.push(format!("{rel}: {msg}"));
                }
            },
        }
    }
    Ok(Fetched::Plain { rev, valid, errors, skipped, imports, broken })
}

/// Whether [`BUNDLE_REQUIRE_ENV`] asks this worker to refuse unsigned repos.
fn bundle_required() -> bool {
    bundle_required_from(std::env::var(BUNDLE_REQUIRE_ENV).ok().as_deref())
}

/// The pure half of [`bundle_required`]: `1` / `true` (any case) opts in;
/// unset, empty, `0` and `false` do not. Same spelling `DAGRON_GIT_SSH_STRICT`
/// accepts, so an operator learns one rule.
fn bundle_required_from(value: Option<&str>) -> bool {
    matches!(value.map(str::trim), Some(v) if v == "1" || v.eq_ignore_ascii_case("true"))
}

/// What a YAML file under the scanned path is, as far as this worker is concerned.
enum Shape {
    /// A mapping carrying a `tasks:` key. `tasks:` is the one field every workflow has and
    /// no unrelated YAML does, so it is the cheapest honest discriminator. Or an action
    /// workflow, which has no `tasks:` and a mapping under `action:` instead.
    Spec,
    /// Parsed cleanly and carries no `tasks:` — someone else's YAML (a compose file, an
    /// ApplicationSet), ignored rather than reported. See [`Reconcile::skipped`].
    Foreign,
    /// Not YAML at all. Reported as a file error, never ignored: a spec whose syntax a typo
    /// broke parses no better than a compose file, and counting it as `Foreign` would drop its
    /// name from the synced set — which under `prune` retires a live workflow for a bad indent.
    /// Unrelated YAML that is *also* broken costs a warning and one suppressed prune; that is the
    /// side to err on.
    Unparseable(String),
}

/// Classify one YAML file — see [`Shape`].
fn spec_shape(yaml: &str) -> Shape {
    match serde_yaml::from_str::<serde_yaml::Value>(yaml) {
        Err(e) => Shape::Unparseable(e.to_string()),
        Ok(v) if v.get("tasks").is_some() => Shape::Spec,
        Ok(v) if v.get("action").is_some_and(serde_yaml::Value::is_mapping) => Shape::Spec,
        Ok(_) => Shape::Foreign,
    }
}

/// Validate one spec with the **engine's** parser and return its DAG name, so a
/// file that syncs is a file the engine can actually run.
///
/// `workflow_ref` tasks are the one thing the engine's parser cannot judge: the
/// reference is resolved by dagron-api against saved workflows at submit, so to
/// the engine such a task looks like a leaf with no command. They are given a
/// placeholder command for validation only — the stored YAML is untouched.
///
/// An action workflow (`action:`) is checked as dagron-api checks one on
/// save (`dagron_core::action::check_yaml`: the class's rules, and that the
/// plan and apply workflows it compiles to build), with the ServiceAccount
/// allowlist where this worker's environment has
/// `DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS`. It is never run as written, and
/// [`put_managed`] does not make a workflow that has schedules into one.
///
/// `pub(crate)` so the bundle path validates through exactly the same gate.
pub(crate) fn validate(yaml: &str) -> Result<String, String> {
    let allowed = dagron_core::action::allowed_service_accounts_from_env();
    match dagron_core::action::check_yaml(yaml, allowed.as_deref()) {
        // Its name is no compiled run's (theirs are reserved: a workflow of
        // tasks so named is refused by `DagGraph::from_yaml` below).
        Ok(Some(action)) => {
            dagron_core::action::refuse_reserved_name(&action.name).map_err(|e| format!("{e}"))?;
            return Ok(action.name);
        }
        Ok(None) => {}
        Err(e) => return Err(format!("{e:#}")),
    }
    let mut doc: serde_yaml::Value =
        serde_yaml::from_str(yaml).map_err(|e| format!("invalid YAML: {e}"))?;
    if let Some(tasks) = doc.get_mut("tasks").and_then(serde_yaml::Value::as_sequence_mut) {
        for task in tasks {
            let is_ref = task.get("workflow_ref").is_some();
            let has_cmd = task.get("command").is_some();
            let has_tpl = task.get("template").is_some();
            let has_step = task.get("step").is_some();
            // The same rule `dagron_api::routes::control::validate_graph`
            // applies: a task is exactly one of a leaf, a sub-DAG call, or a
            // chain. Without it a spec the API refuses could still be admitted
            // through git — and, since `bundle::prepare` validates through here
            // too, through a *signed* bundle, which is precisely the path whose
            // whole claim is that it is equivalent to the API's.
            if [has_cmd, has_step, has_tpl, is_ref].iter().filter(|set| **set).count() > 1 {
                let name = task
                    .get("name")
                    .and_then(serde_yaml::Value::as_str)
                    .unwrap_or("<unnamed>")
                    .to_string();
                return Err(format!(
                    "task '{name}' sets more than one of `command` / `step` / `template` / `workflow_ref` — use exactly one"
                ));
            }
            if is_ref && !has_cmd {
                if let Some(map) = task.as_mapping_mut() {
                    map.insert(
                        serde_yaml::Value::from("command"),
                        serde_yaml::Value::Sequence(vec![serde_yaml::Value::from("true")]),
                    );
                }
            }
        }
    }
    let probe = serde_yaml::to_string(&doc).map_err(|e| format!("re-serializing spec: {e}"))?;
    let dag = dagron_core::dag::DagGraph::from_yaml(&probe).map_err(|e| format!("{e}"))?;
    Ok(dag.spec.name.clone())
}

/// Upsert one workflow definition by name, git-managed and versioned. Idempotent: the same commit
/// synced twice writes nothing (no version row, no `updated_at` churn).
async fn upsert_workflow(
    pool: &sqlx::PgPool,
    repo_id: &str,
    name: &str,
    yaml: &str,
    author: &str,
) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(|e| format!("{name}: beginning transaction: {e}"))?;
    put_managed(&mut tx, repo_id, name, yaml, author, false).await?;
    tx.commit().await.map_err(|e| format!("{name}: committing: {e}"))
}

/// Write `yaml` as the definition of workflow `name`, owned by `repo_id`, recording history.
///
/// * new name: insert, version 1;
/// * spec unchanged: only (re)stamp management, and a version row only when `version_if_unchanged`
///   (a signed bundle names itself in history even when a workflow did not change);
/// * spec changed: git wins. If the row's head version is not what is currently stored (an edit that
///   never got a history row), that spec is recorded first, so nothing overwritten is unrecoverable
///   (a console edit already has its own version row and is left alone); then the new spec and a
///   version row `created_by = author`.
///
/// A retired workflow no longer managed by anyone (its file was pruned) comes back to `active` when
/// its file returns. Note: a workflow a human retired that shares a name with a git file is
/// revived too; git owns the name once the file exists.
async fn put_managed(
    tx: &mut sqlx::PgConnection,
    repo_id: &str,
    name: &str,
    yaml: &str,
    author: &str,
    version_if_unchanged: bool,
) -> Result<(), String> {
    let now = chrono::Utc::now().to_rfc3339();
    let new_md5: String = sqlx::query_scalar("SELECT md5($1)")
        .bind(yaml)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| format!("{name}: hashing the spec: {e}"))?;
    let existing: Option<(String, String, String, i64)> = sqlx::query_as(
        "SELECT id, md5(spec), spec, version FROM workflows WHERE name = $1 FOR UPDATE",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| format!("{name}: locking the workflow row: {e}"))?;
    // An action workflow runs only for an intent, never on a schedule. As
    // dagron-api's edit and bundle paths do, under the row's lock: a
    // workflow that has schedules is not made into one (the whole sync or
    // bundle is refused, as its transaction is), and dagron-api's
    // `POST /api/schedules` takes the same lock before it inserts one.
    if let Some((id, ..)) = &existing {
        if dagron_core::action::declares_action(yaml) {
            let schedules: Vec<String> = sqlx::query_scalar(
                "SELECT id FROM schedules WHERE workflow_id = $1 ORDER BY created_at",
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| format!("{name}: reading the workflow's schedules: {e}"))?;
            if !schedules.is_empty() {
                return Err(format!(
                    "{name}: the spec is an action workflow, which runs only for an intent and \
                     never on a schedule, and the workflow has {} schedule(s): {}. Delete them \
                     first",
                    schedules.len(),
                    schedules.join(", ")
                ));
            }
        }
    }
    let Some((id, head_md5, current, version)) = existing else {
        let id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO workflows (id, name, spec, created_at, updated_at, managed_by, managed_md5)
             VALUES ($1,$2,$3,$4,$4,$5,$6)",
        )
        .bind(&id)
        .bind(name)
        .bind(yaml)
        .bind(&now)
        .bind(repo_id)
        .bind(&new_md5)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("{name}: inserting the workflow: {e}"))?;
        return record_version(tx, &id, name, yaml, author, &now).await.map(|_| ());
    };
    const REVIVE: &str =
        "state = CASE WHEN managed_by IS NULL AND state = 'retired' THEN 'active' ELSE state END";
    if head_md5 == new_md5 {
        sqlx::query(&format!(
            "UPDATE workflows SET managed_by = $1, managed_md5 = $2, {REVIVE}
             WHERE id = $3 AND (managed_by IS DISTINCT FROM $1 OR managed_md5 IS DISTINCT FROM $2)"
        ))
        .bind(repo_id)
        .bind(&new_md5)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("{name}: stamping the workflow: {e}"))?;
        if version_if_unchanged {
            record_version(tx, &id, name, yaml, author, &now).await?;
        }
        return Ok(());
    }
    let head: Option<String> = sqlx::query_scalar(
        "SELECT spec FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(&id)
    .bind(version)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| format!("{name}: reading the head version: {e}"))?;
    if head.as_deref() != Some(current.as_str()) {
        record_version(tx, &id, name, &current, "unrecorded edit (kept before a git sync)", &now).await?;
    }
    sqlx::query(&format!(
        "UPDATE workflows SET spec = $1, updated_at = $2, managed_by = $3, managed_md5 = $4, {REVIVE}
         WHERE id = $5"
    ))
    .bind(yaml)
    .bind(&now)
    .bind(repo_id)
    .bind(&new_md5)
    .bind(&id)
    .execute(&mut *tx)
    .await
    .map_err(|e| format!("{name}: updating the workflow: {e}"))?;
    record_version(tx, &id, name, yaml, author, &now).await.map(|_| ())
}

/// Next per-workflow version number ("version 3" is the third definition of *this* workflow), the
/// history row, and `workflows.version` pointing at it. Mirrors `dagron-api::routes::lifecycle::record_version`
/// (that crate cannot be depended on from here); callers hold the workflow row's `FOR UPDATE` lock,
/// which is what makes the number safe against a concurrent console edit.
async fn record_version(
    tx: &mut sqlx::PgConnection,
    id: &str,
    name: &str,
    spec: &str,
    author: &str,
    now: &str,
) -> Result<i64, String> {
    let next: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(version), 0) + 1 FROM workflow_versions WHERE workflow_id = $1",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| format!("{name}: reading the version history: {e}"))?;
    sqlx::query(
        "INSERT INTO workflow_versions (id, workflow_id, version, name, spec, created_at, created_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(id)
    .bind(next)
    .bind(name)
    .bind(spec)
    .bind(now)
    .bind(author)
    .execute(&mut *tx)
    .await
    .map_err(|e| format!("{name}: recording version {next}: {e}"))?;
    sqlx::query("UPDATE workflows SET version = $1 WHERE id = $2")
        .bind(next)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|e| format!("{name}: stamping version {next}: {e}"))?;
    Ok(next)
}

/// Apply a verified set of `(name, yaml)` specs in **one transaction**, each upserted by name, owned
/// by `repo_id`, and each recorded as a new `workflow_versions` row with `created_by = author` - the
/// bundle's provenance string, so the history of a workflow says which signed bundle put a definition
/// there.
///
/// This is the signed-bundle counterpart of [`upsert_workflow`]. That one is per-file and best-effort
/// because a plain repo's files are independent; a bundle is a single signed statement, so it lands
/// whole or not at all: either every workflow moves to the bundle's definition or none does, and the
/// reconcile reports one error for the set. The `SELECT ... FOR UPDATE` in [`put_managed`] serialises
/// with a concurrent console edit.
pub async fn apply_specs(
    pool: &sqlx::PgPool,
    repo_id: &str,
    specs: &[(String, String)],
    author: &str,
) -> Result<Vec<String>, String> {
    let mut tx = pool.begin().await.map_err(|e| format!("beginning transaction: {e}"))?;
    let mut applied = Vec::with_capacity(specs.len());
    for (name, yaml) in specs {
        put_managed(&mut tx, repo_id, name, yaml, author, true).await?;
        applied.push(name.clone());
    }
    tx.commit().await.map_err(|e| format!("committing the bundle: {e}"))?;
    Ok(applied)
}

/// `git clone --depth 1 --single-branch --branch <branch> -- <url> <dir>`, with
/// the credential supplied out-of-band (see [`GitCreds`]).
async fn clone(url: &str, branch: &str, dir: &FsPath, creds: &GitCreds) -> Result<(), String> {
    let mut cmd = tokio::process::Command::new("git");
    for cfg in &creds.config {
        cmd.arg("-c").arg(cfg);
    }
    for (k, v) in &creds.env {
        cmd.env(k, v);
    }
    let fut = cmd
        .args(["clone", "--depth", "1", "--single-branch", "--branch", branch, "--", url])
        .arg(dir)
        .output();
    let out = tokio::time::timeout(GIT_TIMEOUT, fut)
        .await
        .map_err(|_| "git clone timed out".to_string())?
        .map_err(|e| format!("running git: {e} (is git installed?)"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr = creds.redact(&stderr);
        return Err(format!("git clone failed: {}", stderr.trim()));
    }
    Ok(())
}

/// Full HEAD SHA of the cloned worktree.
async fn rev_parse(dir: &FsPath) -> Result<String, String> {
    let fut = tokio::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["rev-parse", "HEAD"])
        .output();
    let out = tokio::time::timeout(GIT_TIMEOUT, fut)
        .await
        .map_err(|_| "git rev-parse timed out".to_string())?
        .map_err(|e| format!("running git rev-parse: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "git rev-parse failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// How a credential is handed to `git`, without ever putting it on the command
/// line.
///
/// The secret used to be spliced into the clone URL
/// (`https://x-access-token:TOKEN@host/…`), which meant it appeared in this
/// process's argv — and `/proc/<pid>/cmdline` is world-readable, so anything
/// sharing the container could read the deploy token out of it. Both kinds now
/// travel by a path git is told to read:
///
/// * **token** → a `credential.helper=store` file, mode 0600, in the scratch dir;
/// * **ssh key** → a key file, mode 0600, named by `GIT_SSH_COMMAND -i`.
///
/// Only file paths reach argv; the scratch dir is removed when the sync ends.
struct GitCreds {
    /// `-c key=value` settings prepended to the git invocation.
    config: Vec<String>,
    env: Vec<(String, String)>,
    /// Values to scrub from anything git prints back at us.
    secrets: Vec<String>,
}

impl GitCreds {
    /// Materialize the credential for one clone into `work`.
    fn prepare(work: &FsPath, url: &str, auth: Option<&GitAuth>) -> Result<Self, String> {
        // `git` must never stop to ask a human: this is a background worker with
        // no terminal, and without these a missing credential hangs to the
        // timeout instead of failing with the reason.
        let mut creds = GitCreds {
            // `ext::<command>` is a git transport that executes the command.
            // `check_clonable` already refuses to hand git such a URL; this
            // turns it off in git itself as well, so a future path that reaches
            // `clone` without that check is not an execution primitive.
            config: vec!["protocol.ext.allow=never".into()],
            env: vec![("GIT_TERMINAL_PROMPT".into(), "0".into())],
            secrets: Vec::new(),
        };
        match effective_auth(url, auth) {
            None => Ok(creds),
            Some(GitAuth::Token { username, token }) => {
                let file = work.join("git-credentials");
                let origin = credential_origin(url)
                    .ok_or_else(|| "cannot use a token with this URL — it is not http(s)".to_string())?;
                // git-credential-store's format is one URL per line. Both fields
                // are percent-encoded: a token containing '@' or '/' (GitLab's
                // do) would otherwise re-parse as a different host entirely.
                let entry = format!("{}://{}:{}@{}\n", origin.0, pct(&username), pct(&token), origin.1);
                write_private(&file, &entry)?;
                // The empty helper first *clears* any helper inherited from
                // system/global config, so the only credential in play is ours.
                creds.config.push("credential.helper=".into());
                // Quoted for the same reason as GIT_SSH_COMMAND below: git
                // splits a helper value with arguments, and `TMPDIR` is the
                // operator's to set.
                creds.config
                    .push(format!("credential.helper=store --file={}", shell_quote(&file)?));
                // Match on host alone: the stored entry has no path, and with
                // path matching on git would look for a per-path entry and find
                // nothing.
                creds.config.push("credential.useHttpPath=false".into());
                creds.secrets.push(token);
                Ok(creds)
            }
            Some(GitAuth::Ssh { key, user, known_hosts }) => {
                // Symmetric with the token arm, which fails via
                // `credential_origin` when the URL is not http(s). git only
                // consults `GIT_SSH_COMMAND` for the SSH transport, so a key
                // against an https URL is silently ignored and the clone fails
                // as unauthenticated — "repository not found", with the console
                // still reporting a credential as installed. dagron-api refuses
                // to pair them, so this catches a row written around it.
                if !is_ssh_url(url) {
                    return Err(format!(
                        "this repository has an SSH key but '{url}' is not an SSH URL — git would ignore the key; re-connect it as ssh:// (or git@host:owner/repo), or attach a token instead"
                    ));
                }
                let key_file = work.join("id");
                write_private(&key_file, &key)?;
                // A key is not echoed by ssh today, so this scrubs nothing at
                // present. It costs one line and makes the guarantee hold
                // whatever a future ssh or git decides to print.
                creds.secrets.push(key);
                let kh_file = work.join("known_hosts");
                write_private(&kh_file, known_hosts.as_deref().unwrap_or(""))?;
                // Host-key policy. With known_hosts supplied the forge's key is
                // verified for real. Without it there is nothing to verify
                // against — `accept-new` against a scratch file that is deleted
                // after the sync is trust-on-first-use with no memory, i.e. no
                // authentication of the server at all. That is the historical
                // default for this feature and stays the default so existing
                // deployments keep working, but `DAGRON_GIT_SSH_STRICT=1` turns
                // it into a refusal instead of a silent downgrade.
                let strict = match &known_hosts {
                    Some(_) => "yes",
                    None if ssh_strict_required() => {
                        return Err(
                            "DAGRON_GIT_SSH_STRICT is set but this repository has no known_hosts entries — add the forge's host key to its credential"
                                .to_string(),
                        )
                    }
                    None => "accept-new",
                };
                // git splits GIT_SSH_COMMAND on whitespace (and runs it through
                // a shell once it sees metacharacters), so the paths are
                // single-quoted. The scratch root comes from `temp_dir()`, i.e.
                // from `TMPDIR`, which an operator sets — assuming it has no
                // space in it was wrong, and the failure would have been a
                // baffling ssh error rather than an honest one.
                let user_opt =
                    user.as_deref().map(|u| format!(" -o User={u}")).unwrap_or_default();
                creds.env.push((
                    "GIT_SSH_COMMAND".into(),
                    format!(
                        "ssh -i {}{user_opt} -o IdentitiesOnly=yes -o UserKnownHostsFile={} -o StrictHostKeyChecking={strict} -o BatchMode=yes",
                        shell_quote(&key_file)?,
                        shell_quote(&kh_file)?,
                    ),
                ));
                Ok(creds)
            }
        }
    }

    /// Scrub every secret this clone used out of a message before it is stored
    /// on the repo row or logged.
    fn redact(&self, s: &str) -> String {
        let mut out = s.to_string();
        for secret in &self.secrets {
            if !secret.is_empty() {
                out = out.replace(secret, "***");
            }
        }
        out
    }
}

/// The credential this clone will use.
///
/// A repo's own credential is used wherever it points: an operator who attached
/// a token to *this* repository chose the host it goes to. The worker-wide
/// `DAGRON_GIT_TOKEN` gets no such consent, so it stays restricted to trusted
/// forge hosts over https — otherwise registering
/// `https://attacker.example/repo.git` would be enough to have the worker post
/// the shared token to it.
fn effective_auth(url: &str, auth: Option<&GitAuth>) -> Option<GitAuth> {
    if let Some(a) = auth {
        return Some(a.clone());
    }
    let token = std::env::var("DAGRON_GIT_TOKEN")
        .or_else(|_| std::env::var("GITHUB_TOKEN"))
        .ok()
        .filter(|t| !t.is_empty())?;
    if url.starts_with("https://") && is_trusted_git_host(url) {
        Some(GitAuth::Token { username: DEFAULT_TOKEN_USER.to_string(), token })
    } else {
        None
    }
}

/// Whether an SSH sync must refuse to run without pinned host keys.
fn ssh_strict_required() -> bool {
    std::env::var("DAGRON_GIT_SSH_STRICT")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// `(scheme, host[:port])` for a credential-store entry, or `None` when the URL
/// is not one a token applies to.
///
/// **https only.** `http://` is deliberately excluded: dagron-api refuses to
/// store a token against a plaintext URL, and this is the second half of that —
/// the worker will not put a credential on an unencrypted connection even if a
/// row somehow carries one.
fn credential_origin(url: &str) -> Option<(String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    if scheme != "https" {
        return None;
    }
    let authority = rest.split('/').next().unwrap_or_default();
    // Any userinfo is dropped: the credential we are about to write is the one
    // that should apply, and dagron-api rejects userinfo on https URLs anyway.
    let host = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
    if host.is_empty() {
        return None;
    }
    Some((scheme.to_string(), host.to_string()))
}

/// Transports this worker will hand to `git clone`. Deliberately a short
/// allowlist rather than a mirror of dagron-api's classifier: this check exists
/// to stop `git` being handed a *command* (`ext::`, and anything else it may
/// grow), not to re-litigate which forges are acceptable — dagron-api owns that
/// policy and rejects far more than this does.
const CLONABLE_SCHEMES: [&str; 5] = ["https://", "ssh://", "http://", "git://", "file://"];

/// Refuse a stored URL `git` must not be pointed at.
fn check_clonable(url: &str) -> Result<(), String> {
    if url.starts_with('-') || url.contains(char::is_whitespace) {
        return Err(format!("refusing to clone '{url}': not a usable repository URL"));
    }
    if CLONABLE_SCHEMES.iter().any(|s| url.starts_with(s)) {
        return Ok(());
    }
    // scp-style `[user@]host:path`. A second colon is what separates it from
    // `ext::sh -c …`, so it is the thing to reject.
    if !url.contains("://") {
        if let Some((authority, path)) = url.split_once(':') {
            let host = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
            let host_ok = !host.is_empty()
                && host.chars().all(|c| c.is_ascii_alphanumeric() || ".-".contains(c));
            let path_ok = !path.is_empty() && !path.contains(':') && !path.starts_with('/');
            if host_ok && path_ok {
                return Ok(());
            }
        }
    }
    Err(format!(
        "refusing to clone '{url}': only https/ssh (and, where enabled, http/git/file) URLs are supported"
    ))
}

/// Whether git will use the SSH transport for this URL — `ssh://…` or the
/// scp-style `[user@]host:path`. Only meaningful after [`check_clonable`], which
/// is what rules out the other colon-bearing forms.
fn is_ssh_url(url: &str) -> bool {
    url.starts_with("ssh://") || (!url.contains("://") && url.contains(':'))
}

/// Single-quote a scratch path for the two places git re-parses a string it was
/// given: `GIT_SSH_COMMAND` and a `credential.helper` value with arguments.
///
/// A path containing a single quote is refused rather than escaped. These paths
/// are always `$TMPDIR/dagron-gitops-<uuid>/…`, so the only way to get one is a
/// `TMPDIR` with a quote in it, and failing with a clear message beats emitting
/// a command whose quoting depends on which shell git picked.
fn shell_quote(path: &FsPath) -> Result<String, String> {
    let s = path.display().to_string();
    if s.contains('\'') {
        return Err(format!(
            "scratch path {s} contains a single quote — set TMPDIR to a path without one"
        ));
    }
    Ok(format!("'{s}'"))
}

/// Percent-encode everything outside the URL unreserved set, so a token with
/// `@`, `:` or `/` in it survives the credential-store line intact.
fn pct(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Write a credential file only this process can read. The 0600 is not
/// decoration for the SSH key: `ssh` refuses to use a key file others can read
/// and fails the clone with "UNPROTECTED PRIVATE KEY FILE".
fn write_private(path: &FsPath, contents: &str) -> Result<(), String> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .map_err(|e| format!("writing credential file: {e}"))?;
    f.write_all(contents.as_bytes()).map_err(|e| format!("writing credential file: {e}"))?;
    Ok(())
}

/// Hosts the *worker-wide* token may be sent to. Per-repo credentials are not
/// filtered by this — see [`effective_auth`] for why the two differ.
///
/// `bitbucket.org` matches exactly while GitHub and GitLab also match their
/// subdomains — intentional, since those two hand out per-tenant hostnames and
/// Bitbucket does not.
///
/// `DAGRON_GIT_TRUSTED_HOSTS` (comma-separated) adds hosts and their subdomains,
/// which is how a self-managed GHE / GitLab / Gitea reaches the shared token.
/// `docs/CONFIG.md` has documented that variable since the feature shipped, but
/// nothing read it: on any host but the three below, the token was silently
/// dropped and the clone failed as "repository not found".
fn is_trusted_git_host(url: &str) -> bool {
    let rest = match url.split_once("://") {
        Some((_, rest)) => rest,
        None => url,
    };
    let host = rest.split('/').next().unwrap_or("");
    let host = host.rsplit('@').next().unwrap_or(host);
    let host = host.split(':').next().unwrap_or(host).to_ascii_lowercase();
    let builtin = matches!(host.as_str(), "github.com" | "gitlab.com" | "bitbucket.org")
        || host.ends_with(".github.com")
        || host.ends_with(".gitlab.com");
    builtin || configured_trusted_hosts().iter().any(|t| host == *t || host.ends_with(&format!(".{t}")))
}

/// Extra trusted hosts from `DAGRON_GIT_TRUSTED_HOSTS`, lowercased. An entry
/// with a scheme, port or path is ignored rather than half-matched — "trusted
/// host" has to mean a host.
fn configured_trusted_hosts() -> Vec<String> {
    std::env::var("DAGRON_GIT_TRUSTED_HOSTS")
        .unwrap_or_default()
        .split(',')
        .map(|h| h.trim().to_ascii_lowercase())
        .filter(|h| !h.is_empty() && h.chars().all(|c| c.is_ascii_alphanumeric() || ".-".contains(c)))
        .collect()
}

pub fn short(rev: &str) -> String {
    rev.chars().take(8).collect()
}

/// Recursively collect `*.yaml` / `*.yml` under `dir` (hidden dirs skipped).
/// **Symlinks are skipped** (via `file_type()`, which does not follow them) so a
/// malicious repo can't `secret.yaml -> /host/file` and make sync read outside
/// the checkout.
fn collect_yaml(dir: &FsPath, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_symlink() {
            continue;
        }
        let path = entry.path();
        let hidden =
            path.file_name().and_then(|n| n.to_str()).map(|n| n.starts_with('.')).unwrap_or(false);
        if hidden {
            continue;
        }
        if path.is_dir() {
            collect_yaml(&path, out)?;
        } else if matches!(path.extension().and_then(|s| s.to_str()), Some("yaml") | Some("yml")) {
            out.push(path);
        }
    }
    Ok(())
}

/// Removes a scratch clone directory on drop (best-effort). `pub` only so
/// [`Fetched::Bundle`] can carry it; the field stays private, so nothing
/// outside this module can construct one or reach the path through it.
#[derive(Debug)]
pub struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
// The env lock is held across awaits on purpose: it keeps every test that
// sets the process environment from running while another reads it.
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;

    /// The 27-errors-on-a-green-sync case: unrelated YAML beside the workflows
    /// must not be reported as failures, but a broken *workflow* still must be.
    #[test]
    fn ignores_yaml_that_is_not_a_spec() {
        let is_spec = |y| matches!(spec_shape(y), Shape::Spec);
        let foreign = |y| matches!(spec_shape(y), Shape::Foreign);
        assert!(foreign("services:
  db:
    image: postgres
"));
        assert!(foreign("apiVersion: argoproj.io/v1alpha1
kind: ApplicationSet
"));
        assert!(is_spec("name: wf
tasks:
  - name: a
    command: [\"true\"]
"));
        // A file that *is* a spec but is malformed stays an error, not a skip.
        assert!(is_spec("tasks:
  - name: a
"));
    }

    /// YAML that does not parse is neither a spec nor someone else's file: it is reported.
    /// Counting it as `Foreign` is what let a one-character typo in a managed workflow drop out
    /// of the synced set with no error — and, under `prune`, retire the live workflow.
    #[test]
    fn unparseable_yaml_is_an_error_not_a_silent_skip() {
        assert!(matches!(spec_shape("not: yaml: at: all: ["), Shape::Unparseable(_)));
        // The realistic one: a spec whose block sequence lost an indent level.
        assert!(matches!(
            spec_shape("name: churn-model
tasks:
  - name: t
   command: [\"echo\"]
"),
            Shape::Unparseable(_)
        ));
    }

    #[test]
    fn validates_with_the_engine_parser() {
        let name = validate("name: ok\ntasks:\n  - name: a\n    command: [\"true\"]\n").unwrap();
        assert_eq!(name, "ok");
        // A spec the engine would reject never reaches the workflows table.
        assert!(validate("name: bad\ntasks:\n  - name: a\n").is_err());
        // Nor one named as a compiled action run: its runs would hold the
        // compiled runs' keys (the drain lock among them).
        let held = "name: action-apply\nmax_active_runs: 1\nconcurrency_key: k8s.cordon-drain\n\
                    tasks:\n  - name: a\n    command: [\"true\"]\n";
        let e = validate(held).unwrap_err();
        assert!(e.contains("is reserved for the runs dagron compiles"), "{e}");
        let e = validate(&held.replace("action-apply", "action-plan")).unwrap_err();
        assert!(e.contains("is reserved"), "{e}");
    }

    /// An action workflow syncs as dagron-api saves one: checked by its
    /// class's rules, not refused as a workflow that cannot be run as written.
    #[test]
    fn an_action_workflow_is_admitted_as_the_api_admits_it() {
        let action = include_str!("../../../examples/actions/k8s_scale.yaml");
        assert!(
            matches!(spec_shape(action), Shape::Spec),
            "an action workflow is a spec"
        );
        assert_eq!(validate(action).unwrap(), "k8s-scale");
        // A bad one is refused with the class's reason.
        let err =
            validate(&action.replace("rollback: restore_snapshot", "rollback: none")).unwrap_err();
        assert!(err.contains("needs `rollback: restore_snapshot`"), "{err}");
        // Both keys, and a block that does not read, are refused too.
        let both = format!("{action}tasks:\n  - name: a\n    command: [\"true\"]\n");
        assert!(validate(&both)
            .unwrap_err()
            .contains("has both `action:` and `tasks:`"));
        let twice = "name: x\naction:\n  class: a\n  class: b\ntasks:\n  - name: t\n    command: [\"true\"]\n";
        assert!(validate(twice).is_err());
        // Someone else's YAML with a scalar `action:` is still someone else's.
        assert!(matches!(
            spec_shape("on: push\naction: deploy\n"),
            Shape::Foreign
        ));
    }

    /// Parity with `dagron_api::routes::control::validate_graph`: a task that
    /// sets two kinds is refused on both paths. Before this, git — and a signed
    /// bundle, which validates through here — admitted what the API refused.
    #[test]
    fn a_task_setting_two_kinds_is_refused_like_the_api_refuses_it() {
        let both = "name: x\ntasks:\n  - name: a\n    workflow_ref: other\n    command: [\"true\"]\n";
        let err = validate(both).expect_err("command + workflow_ref must be refused");
        assert!(err.contains("more than one"), "{err}");
        assert!(err.contains("'a'"), "the message names the task: {err}");

        // Each kind on its own still passes.
        assert!(validate("name: x\ntasks:\n  - name: a\n    command: [\"true\"]\n").is_ok());
        let step = "name: x\ntasks:\n  - name: a\n    step: csv-clean\n    with: { input: a, output: b, recipe: [{ dedupe: [id] }] }\n";
        assert!(validate(step).is_ok());
        let err = validate(&step.replace("step: csv-clean", "step: csv-clean\n    workflow_ref: other")).unwrap_err();
        assert!(err.contains("more than one of `command` / `step`"), "{err}");
        // …and the step's rules apply to what git syncs, as to what the API saves.
        let err = validate(&step.replace("dedupe", "dedup")).unwrap_err();
        assert!(err.contains("task 'a': with.recipe step 1:"), "{err}");
        assert!(validate("name: x\ntasks:\n  - name: a\n    workflow_ref: other\n").is_ok());
    }

    /// A `workflow_ref` task is command-less on purpose — dagron-api resolves it
    /// at submit. Validation must not reject the file for that alone.
    #[test]
    fn tolerates_workflow_ref_tasks() {
        let name =
            validate("name: chain\ntasks:\n  - name: call\n    workflow_ref: other\n").unwrap();
        assert_eq!(name, "chain");
    }

    /// Serialises the tests that run [`fetch_and_validate`] against each other. Restoring a
    /// variable on drop, as [`EnvGuard`] does, keeps nothing leaking *past* a test, but the
    /// variable is still process-wide *during* one: `BUNDLE_REQUIRE_ENV`, set inside
    /// `a_manifest_turns_the_checkout_into_a_bundle_hand_off`, is otherwise visible to a sync
    /// running on a parallel thread, and fails it at random in a full run. Every test that sets or
    /// reads that variable through production code takes this for its whole body.
    ///
    /// Deliberately not folded into `EnvGuard`: `std::sync::Mutex` is not reentrant and a single
    /// test may hold two guards at once (see `worker_wide_token_only_goes_to_trusted_https_hosts`),
    /// which would deadlock against itself.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Take [`ENV_LOCK`], stepping over a poisoning: one test panicking inside the lock must not
    /// turn every other env-touching test red as well.
    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        ENV_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Sets an environment variable for the length of a test and restores it on
    /// drop — including when an assertion panics part-way through.
    ///
    /// Environment is process-wide and Rust runs these tests in parallel
    /// threads, so a `remove_var` that a failed assertion skips would leak into
    /// whatever runs next: a `DAGRON_GIT_SSH_STRICT` left set turns an unrelated
    /// test red and sends the next reader after the wrong bug.
    struct EnvGuard(&'static str, Option<String>);

    impl EnvGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var(key).ok();
            std::env::set_var(key, value);
            EnvGuard(key, previous)
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.1 {
                Some(v) => std::env::set_var(self.0, v),
                None => std::env::remove_var(self.0),
            }
        }
    }

    #[test]
    fn worker_wide_token_only_goes_to_trusted_https_hosts() {
        let _token = EnvGuard::set("DAGRON_GIT_TOKEN", "secret-token");
        assert!(
            effective_auth("https://evil.example.com/x/y.git", None).is_none(),
            "shared token offered to an untrusted host"
        );
        assert!(effective_auth("ssh://git@github.com/o/r.git", None).is_none());
        match effective_auth("https://github.com/o/r.git", None) {
            Some(GitAuth::Token { username, token }) => {
                assert_eq!(username, DEFAULT_TOKEN_USER);
                assert_eq!(token, "secret-token");
            }
            other => panic!("expected the shared token, got {other:?}"),
        }
        // An internal forge reaches the shared token only once it is named in
        // DAGRON_GIT_TRUSTED_HOSTS — the variable docs/CONFIG.md documents.
        let hosts = EnvGuard::set("DAGRON_GIT_TRUSTED_HOSTS", "git.acme.internal, evil.example");
        assert!(effective_auth("https://git.acme.internal/x/y.git", None).is_some());
        assert!(effective_auth("https://ci.git.acme.internal/x/y.git", None).is_some());
        // A host that merely *ends with* a trusted name is a different host.
        assert!(effective_auth("https://notgit.acme.internal/x/y.git", None).is_none());
        drop(hosts);
        assert!(effective_auth("https://git.acme.internal/x/y.git", None).is_none());
        // Not asserting "no token → no credential" here: `GITHUB_TOKEN` is the
        // documented fallback and is set in plenty of environments this test
        // runs in, including CI.
    }

    /// A repo's own credential is used wherever that repo points — the operator
    /// bound it to this URL — while the shared token is not (test above).
    #[test]
    fn per_repo_credential_is_used_for_any_host() {
        let auth = GitAuth::Token { username: "u".into(), token: "t".into() };
        assert!(matches!(
            effective_auth("https://git.internal.example/o/r.git", Some(&auth)),
            Some(GitAuth::Token { .. })
        ));
    }

    /// The credential must not reach argv — that is the whole reason for the
    /// file-based handoff — and must survive tokens containing URL syntax.
    #[test]
    fn token_is_written_to_a_private_file_not_the_command_line() {
        let work = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(work.clone());
        std::fs::create_dir_all(&work).unwrap();
        let auth = GitAuth::Token { username: "x-access-token".into(), token: "p@ss/w0rd".into() };
        let creds =
            GitCreds::prepare(&work, "https://git.example.com:8443/o/r.git", Some(&auth)).unwrap();
        assert!(
            creds.config.iter().all(|c| !c.contains("p@ss/w0rd")),
            "token leaked into a -c argument: {:?}",
            creds.config
        );
        let stored = std::fs::read_to_string(work.join("git-credentials")).unwrap();
        assert_eq!(stored, "https://x-access-token:p%40ss%2Fw0rd@git.example.com:8443\n");
        assert_eq!(creds.redact("fatal: p@ss/w0rd bad"), "fatal: *** bad");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(work.join("git-credentials")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    /// The key goes to a 0600 file (ssh refuses to read anything looser) and the
    /// host-key policy follows whether known_hosts were supplied.
    #[test]
    fn ssh_key_is_written_0600_and_pins_host_keys_when_given() {
        let work = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(work.clone());
        std::fs::create_dir_all(&work).unwrap();

        let auth = GitAuth::Ssh { key: "KEY\n".into(), user: None, known_hosts: None };
        let creds = GitCreds::prepare(&work, "git@github.com:o/r.git", Some(&auth)).unwrap();
        let ssh_cmd = creds.env.iter().find(|(k, _)| k == "GIT_SSH_COMMAND").unwrap().1.clone();
        assert!(ssh_cmd.contains("StrictHostKeyChecking=accept-new"), "{ssh_cmd}");
        assert!(ssh_cmd.contains("IdentitiesOnly=yes"), "{ssh_cmd}");
        assert!(ssh_cmd.contains("BatchMode=yes"), "{ssh_cmd}");
        assert!(!ssh_cmd.contains("KEY"), "private key leaked into the ssh command");
        // No stored user → ssh uses the URL's, so no -o User at all.
        assert!(!ssh_cmd.contains("-o User="), "{ssh_cmd}");
        // Paths are quoted: TMPDIR is the operator's to set, and git splits this
        // string on whitespace.
        assert!(ssh_cmd.contains(&format!("-i '{}'", work.join("id").display())), "{ssh_cmd}");
        assert_eq!(std::fs::read_to_string(work.join("id")).unwrap(), "KEY\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(work.join("id")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "ssh refuses a key file others can read");
        }

        let auth = GitAuth::Ssh {
            key: "KEY\n".into(),
            user: Some("deploy-bot".into()),
            known_hosts: Some("github.com ssh-ed25519 AAA".into()),
        };
        let creds = GitCreds::prepare(&work, "git@github.com:o/r.git", Some(&auth)).unwrap();
        let ssh_cmd = creds.env.iter().find(|(k, _)| k == "GIT_SSH_COMMAND").unwrap().1.clone();
        assert!(ssh_cmd.contains("StrictHostKeyChecking=yes"), "{ssh_cmd}");
        // The stored account actually reaches ssh — the console reporting a
        // deploy user while the clone connected as someone else was the bug.
        assert!(ssh_cmd.contains("-o User=deploy-bot"), "{ssh_cmd}");
        assert_eq!(
            std::fs::read_to_string(work.join("known_hosts")).unwrap(),
            "github.com ssh-ed25519 AAA"
        );

        // Opting into strict checking must fail the sync rather than quietly
        // downgrade to trust-on-first-use. Kept in this test because
        // `DAGRON_GIT_SSH_STRICT` is process-wide: EnvGuard restores it even on
        // a panic, but a separate test would still race the cases above.
        let _strict = EnvGuard::set("DAGRON_GIT_SSH_STRICT", "1");
        let auth = GitAuth::Ssh { key: "KEY\n".into(), user: None, known_hosts: None };
        // `unwrap_err` would require Debug on GitCreds, and GitCreds holds the
        // secrets — it deliberately has none.
        let err = match GitCreds::prepare(&work, "git@github.com:o/r.git", Some(&auth)) {
            Err(e) => e,
            Ok(_) => panic!("strict mode accepted an SSH sync with no known_hosts"),
        };
        assert!(err.contains("known_hosts"), "{err}");
    }

    /// A key against an https URL is the mirror of a token against ssh:// —
    /// dagron-api refuses to pair either, and both must fail here with the
    /// reason rather than let git ignore the credential and report the
    /// repository as missing.
    #[test]
    fn refuses_a_credential_the_transport_cannot_use() {
        let work = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(work.clone());
        std::fs::create_dir_all(&work).unwrap();

        let ssh = GitAuth::Ssh { key: "KEY\n".into(), user: None, known_hosts: None };
        let err = match GitCreds::prepare(&work, "https://github.com/o/r.git", Some(&ssh)) {
            Err(e) => e,
            Ok(_) => panic!("an SSH key was accepted for an https URL"),
        };
        assert!(err.contains("not an SSH URL"), "{err}");

        let token = GitAuth::Token { username: "u".into(), token: "t".into() };
        let err = match GitCreds::prepare(&work, "ssh://git@github.com/o/r.git", Some(&token)) {
            Err(e) => e,
            Ok(_) => panic!("a token was accepted for an ssh URL"),
        };
        assert!(err.contains("not http(s)"), "{err}");

        assert!(is_ssh_url("ssh://git@host/o/r.git"));
        assert!(is_ssh_url("git@github.com:o/r.git"));
        assert!(!is_ssh_url("https://github.com/o/r.git"));
    }

    #[test]
    fn credential_origin_keeps_the_port_and_drops_userinfo() {
        assert_eq!(
            credential_origin("https://u@host:8443/o/r.git"),
            Some(("https".into(), "host:8443".into()))
        );
        assert_eq!(credential_origin("ssh://git@host/o/r.git"), None);
        // A token is never put on a plaintext connection, whatever
        // DAGRON_GIT_ALLOW_INSECURE says — that flag is consent to fetch over
        // http, not to send a credential in the clear.
        assert_eq!(credential_origin("http://host/o/r.git"), None);
    }

    #[test]
    fn bundle_require_is_spelled_like_ssh_strict() {
        assert!(bundle_required_from(Some("1")));
        assert!(bundle_required_from(Some("true")));
        assert!(bundle_required_from(Some(" TRUE ")));
        assert!(!bundle_required_from(Some("0")));
        assert!(!bundle_required_from(Some("false")));
        assert!(!bundle_required_from(Some("")));
        assert!(!bundle_required_from(Some("yes")));
        assert!(!bundle_required_from(None));
    }

    /// Run `git` in `dir`, with a fixed identity so a commit works on a host
    /// with no global config.
    fn git(dir: &FsPath, args: &[&str]) {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"])
            .args(args)
            .output()
            .expect("git is installed (this worker cannot run without it)");
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }

    /// The switch between the two repository shapes is the presence of
    /// `manifest.json` under the synced path: without it a repo is synced file
    /// by file; with it the checkout is handed over whole, still on disk,
    /// for the verifier. Offline, against a `file://` repo.
    #[tokio::test]
    async fn a_manifest_turns_the_checkout_into_a_bundle_hand_off() {
        // Sets BUNDLE_REQUIRE_ENV below, which a parallel test's sync reads. See [`ENV_LOCK`].
        let _env = env_lock();
        let root = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(root.clone());
        let repo = root.join("repo");
        std::fs::create_dir_all(repo.join("dagron")).unwrap();
        std::fs::write(
            repo.join("dagron/a.yaml"),
            "name: a\ntasks:\n  - name: t\n    command: [\"true\"]\n",
        )
        .unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "plain"]);
        let url = format!("file://{}", repo.display());

        match fetch_and_validate(&url, "main", "dagron", None).await.unwrap() {
            Fetched::Plain { valid, errors, skipped, .. } => {
                assert_eq!(valid.len(), 1, "{errors:?}");
                assert_eq!(valid[0].0, "a");
                assert!(errors.is_empty());
                assert_eq!(skipped, 0);
            }
            Fetched::Bundle { .. } => panic!("a plain repo was taken for a bundle"),
        }

        // The same plain repo on a worker that only accepts signed bundles is
        // refused with the knob's name — not synced as if the knob were unset.
        {
            let _require = EnvGuard::set(BUNDLE_REQUIRE_ENV, "1");
            let err = fetch_and_validate(&url, "main", "dagron", None).await.unwrap_err();
            assert!(err.contains(BUNDLE_REQUIRE_ENV), "{err}");
            assert!(err.contains(MANIFEST_FILE), "{err}");
        }

        // Detection is by presence, not validity: the manifest here is not
        // even a bundle manifest. Deciding that is the verifier's job, which
        // has the keys; this half's job is to never file-sync a directory
        // that claims to be signed.
        std::fs::write(repo.join("dagron").join(MANIFEST_FILE), "{}\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "manifest"]);
        let fetched = fetch_and_validate(&url, "main", "dagron", None).await.unwrap();
        let dir = match &fetched {
            Fetched::Bundle { rev, dir, .. } => {
                assert_eq!(rev.len(), 40, "{rev}");
                assert!(dir.ends_with("dagron"), "{}", dir.display());
                // The checkout is still there for the verifier to read.
                assert!(dir.join(MANIFEST_FILE).is_file());
                assert!(dir.join("a.yaml").is_file());
                dir.clone()
            }
            Fetched::Plain { .. } => panic!("a directory with a manifest was file-synced"),
        };
        // …and gone once the hand-off value is dropped: the scratch guard
        // travels with it.
        drop(fetched);
        assert!(!dir.exists(), "scratch checkout leaked at {}", dir.display());
    }

    // ── `use:` (template libraries) ──────────────────────────────────────────

    const LIB: &str = "name: etl-library\ntasks: []\ntemplates:\n  - name: clean\n    tasks:\n      - { name: step, command: [\"true\"] }\n";
    const PIPE: &str = "name: orders\nuse: [etl-library]\ntasks:\n  - { name: c, template: clean }\n";

    fn one(synced: &[(&str, &str)], import: &str, saved: Option<&[(&str, &str)]>) -> Result<(String, String), String> {
        let synced: Vec<(String, String)> = synced.iter().map(|(n, y)| (n.to_string(), y.to_string())).collect();
        let saved: Option<HashMap<String, String>> =
            saved.map(|s| s.iter().map(|(n, y)| (n.to_string(), y.to_string())).collect());
        let mut out = resolve_imports(&synced, &[("dagron/orders.yaml".into(), import.into())], saved.as_ref());
        assert_eq!(out.len(), 1);
        out.remove(0)
    }

    /// The gap this closes: the engine's parser refuses a spec whose `use:` is
    /// unresolved, so a pipeline that imports never synced at all.
    #[test]
    fn a_pipeline_that_imports_validates_with_its_library_merged_in() {
        assert!(validate(PIPE).unwrap_err().contains("use:"), "the engine alone refuses it");
        let (name, yaml) = one(&[("etl-library", LIB)], PIPE, Some(&[])).unwrap();
        assert_eq!(name, "orders");
        // Stored as written: dagron-api resolves `use:` again at each run.
        assert_eq!(yaml, PIPE);
        // The library may instead be one already saved.
        assert_eq!(one(&[], PIPE, Some(&[("etl-library", LIB)])).unwrap().0, "orders");
    }

    /// The library this sync writes wins over the saved one: it is what the
    /// pipeline will run against once the sync lands.
    #[test]
    fn the_library_in_the_sync_wins_over_the_saved_one() {
        let old = "name: etl-library\ntasks: []\ntemplates:\n  - name: other\n    tasks:\n      - { name: s, command: [\"true\"] }\n";
        assert!(one(&[("etl-library", LIB)], PIPE, Some(&[("etl-library", old)])).is_ok());
        // Against the saved one alone, the template the pipeline calls is missing.
        let err = one(&[], PIPE, Some(&[("etl-library", old)])).unwrap_err();
        assert!(err.contains("clean"), "{err}");
    }

    #[test]
    fn an_import_problem_names_the_file_and_the_cause() {
        let err = one(&[], PIPE, Some(&[])).unwrap_err();
        assert!(err.starts_with("dagron/orders.yaml: "), "{err}");
        assert!(err.contains("'etl-library', which is neither a workflow in this repository's path nor a saved one"), "{err}");

        // A template of the spec's own with an imported template's name.
        let clash = format!("{PIPE}templates:\n  - name: clean\n    tasks:\n      - {{ name: x, command: [\"true\"] }}\n");
        let err = one(&[("etl-library", LIB)], &clash, Some(&[])).unwrap_err();
        assert!(err.contains("template 'clean' is defined by this spec and imported from library 'etl-library'"), "{err}");

        // A `use:` entry that is not a library name.
        let err = one(&[], "name: o\nuse: [a/b/c]\ntasks: []\n", Some(&[])).unwrap_err();
        assert!(err.contains("is not valid"), "{err}");

        // The merged spec still goes through the engine's parser.
        let calls_nothing = "name: o\nuse: [etl-library]\ntasks:\n  - { name: c, template: nope }\n";
        assert!(one(&[("etl-library", LIB)], calls_nothing, Some(&[])).is_err());
    }

    /// One level, as dagron-api has it: a library that itself imports is refused,
    /// whether it is in the sync (where it is one of the importing files) or saved.
    #[test]
    fn a_library_that_imports_is_refused() {
        let chained = "name: etl-library\nuse: [base]\ntasks: []\ntemplates:\n  - name: clean\n    tasks:\n      - { name: s, command: [\"true\"] }\n";
        let imports = vec![("dagron/lib.yaml".to_string(), chained.to_string()), ("dagron/orders.yaml".to_string(), PIPE.to_string())];
        let out = resolve_imports(&[], &imports, Some(&HashMap::new()));
        let err = out[1].as_ref().unwrap_err();
        assert!(err.contains("library 'etl-library' uses other libraries"), "{err}");
        let err = one(&[], PIPE, Some(&[("etl-library", chained)])).unwrap_err();
        assert!(err.contains("uses other libraries"), "{err}");
    }

    /// `saved: None` is a signed bundle: a saved library is ordinary mutable
    /// state, so a bundle importing one would not decide what runs.
    #[test]
    fn a_bundle_may_import_only_libraries_it_defines() {
        assert!(one(&[("etl-library", LIB)], PIPE, None).is_ok());
        let err = one(&[], PIPE, None).unwrap_err();
        assert!(err.contains("which this bundle does not define"), "{err}");
    }

    #[test]
    fn only_libraries_the_sync_lacks_are_looked_up() {
        let imports = vec![
            ("a.yaml".to_string(), "name: a\nuse: [etl-library, shared/x]\ntasks: []\n".to_string()),
            ("b.yaml".to_string(), "name: b\nuse: [shared]\ntasks: []\n".to_string()),
        ];
        let synced = vec![("etl-library".to_string(), LIB.to_string())];
        assert_eq!(libraries_outside(&synced, &imports), ["shared"]);
    }

    /// A library the sync defines but cannot validate is the repository's,
    /// broken: a pipeline importing it is refused, not checked against the
    /// saved (older) copy and accepted.
    #[tokio::test]
    async fn a_pipeline_whose_library_is_broken_in_the_sync_is_refused() {
        let _env = env_lock();
        let root = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(root.clone());
        let repo = root.join("repo");
        std::fs::create_dir_all(repo.join("dagron")).unwrap();
        std::fs::write(repo.join("dagron/a-orders.yaml"), PIPE).unwrap();
        // Valid YAML with its name, and a task that depends on one it lacks.
        let broken_lib = LIB.replace("tasks: []", "tasks:\n  - { name: x, command: [\"true\"], depends_on: [missing] }");
        assert_eq!(spec_name(&broken_lib).as_deref(), Some("etl-library"));
        assert!(validate(&broken_lib).is_err(), "the library must fail validation for this test");
        std::fs::write(repo.join("dagron/z-etl-library.yaml"), &broken_lib).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "a broken library"]);

        let Fetched::Plain { valid, errors, imports, broken, .. } =
            fetch_and_validate(&format!("file://{}", repo.display()), "main", "dagron", None).await.unwrap()
        else {
            panic!("a plain repo was taken for a bundle")
        };
        assert!(valid.is_empty(), "{valid:?}");
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(broken, ["etl-library"]);
        let (kept, refused) = refuse_importers(imports, &broken, BROKEN);
        assert!(kept.is_empty(), "the pipeline is not resolved against a saved copy");
        assert_eq!(refused.len(), 1);
        assert!(refused[0].contains("a-orders.yaml") && refused[0].contains("library 'etl-library'"), "{refused:?}");
        // A library file that no longer parses at all: its name is read from
        // its `name:` line, and the pipeline is refused all the same.
        let unparseable = "name: etl-library\ntemplates:\n  - name: clean\n    tasks: [ { name: x\n";
        assert!(serde_yaml::from_str::<serde_yaml::Value>(unparseable).is_err());
        assert_eq!(spec_name(unparseable).as_deref(), Some("etl-library"));
        assert_eq!(spec_name("name: 'quoted' # a comment\n: : bad\n").as_deref(), Some("quoted"));
        assert_eq!(spec_name("  name: indented\n: : bad\n"), None, "only a top-level name");

        // A pipeline that imports something else is left to resolve.
        let other = vec![("b.yaml".to_string(), "name: b\nuse: [shared]\ntasks: []\n".to_string())];
        let (kept, refused) = refuse_importers(other, &broken, BROKEN);
        assert_eq!((kept.len(), refused.len()), (1, 0));
    }

    /// A pruning sync retires the workflows it manages whose file is gone, so
    /// a pipeline may not lean on one of them: it would be accepted and lose
    /// its library in the same sync. Another repository's library, or a
    /// hand-saved one, or any library when the sync does not prune, is used.
    #[test]
    fn a_library_this_sync_retires_is_not_resolved_against() {
        let rows = || -> Vec<SavedLibrary> {
            vec![
                ("ours-gone".into(), LIB.into(), Some("repo-1".into())),
                ("theirs".into(), LIB.into(), Some("repo-2".into())),
                ("by-hand".into(), LIB.into(), None),
            ]
        };
        let (saved, retiring) = split_retiring(rows(), Some("repo-1"));
        assert_eq!(retiring, ["ours-gone"]);
        let mut names: Vec<&String> = saved.keys().collect();
        names.sort();
        assert_eq!(names, ["by-hand", "theirs"]);
        let (saved, retiring) = split_retiring(rows(), None);
        assert!(retiring.is_empty());
        assert_eq!(saved.len(), 3, "a sync that does not prune retires nothing");

        let imports = vec![("dagron/orders.yaml".to_string(), PIPE.replace("etl-library", "ours-gone"))];
        let (kept, refused) = refuse_importers(imports, &["ours-gone".to_string()], RETIRING);
        assert!(kept.is_empty());
        assert!(refused[0].contains("library 'ours-gone'") && refused[0].contains("would retire it"), "{refused:?}");
    }

    /// End to end over a `file://` repo: the pipeline sorts before its library,
    /// and the order makes no difference.
    #[tokio::test]
    async fn a_repo_with_a_library_and_a_pipeline_syncs_both() {
        let _env = env_lock();
        let root = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(root.clone());
        let repo = root.join("repo");
        std::fs::create_dir_all(repo.join("dagron")).unwrap();
        std::fs::write(repo.join("dagron/a-orders.yaml"), PIPE).unwrap();
        std::fs::write(repo.join("dagron/z-etl-library.yaml"), LIB).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "a library and a pipeline"]);

        let Fetched::Plain { valid, errors, imports, .. } =
            fetch_and_validate(&format!("file://{}", repo.display()), "main", "dagron", None).await.unwrap()
        else {
            panic!("a plain repo was taken for a bundle")
        };
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(valid.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["etl-library"]);
        assert_eq!(imports.len(), 1);
        assert!(imports[0].0.ends_with("a-orders.yaml"), "{imports:?}");
        assert!(libraries_outside(&valid, &imports).is_empty(), "nothing to load from the datastore");
        let resolved = resolve_imports(&valid, &imports, Some(&HashMap::new()));
        assert_eq!(resolved[0].as_ref().unwrap().0, "orders");
    }

    /// The declarative ETL reference layout (examples/etl/declarative): its
    /// library and its pipelines, as a team's repository would hold them.
    #[test]
    fn the_declarative_etl_example_syncs() {
        let dir = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etl/declarative");
        let read = |p: &str| std::fs::read_to_string(dir.join(p)).unwrap();
        let lib = read("etl-library.yaml");
        let synced = vec![(validate(&lib).unwrap(), lib)];
        let mut imports = Vec::new();
        for f in ["contacts_normalize", "customers_dedupe", "events_filter", "orders_clean"] {
            let path = format!("pipelines/{f}.yaml");
            let yaml = read(&path);
            assert!(has_imports(&yaml), "{path} imports etl-library");
            imports.push((path, yaml));
        }
        let names: Vec<String> = resolve_imports(&synced, &imports, Some(&HashMap::new()))
            .into_iter()
            .map(|r| r.unwrap().0)
            .collect();
        assert_eq!(names, ["contacts-normalize", "customers-dedupe", "events-filter", "orders-clean"]);
    }

    /// The `step: csv-clean` flavour (examples/etl/declarative/step-task): the
    /// same pipelines sync against it, the inline one syncs on its own, and a
    /// recipe typo is refused at sync, naming the task and the step.
    #[test]
    fn the_step_task_example_syncs_and_refuses_a_recipe_typo() {
        let dir = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etl/declarative");
        let read = |p: &str| std::fs::read_to_string(dir.join(p)).unwrap();
        let lib = read("step-task/etl-library.yaml");
        let synced = vec![(validate(&lib).unwrap(), lib)];
        let orders = read("pipelines/orders_clean.yaml");
        let imports = vec![("pipelines/orders_clean.yaml".to_string(), orders.clone())];
        assert_eq!(resolve_imports(&synced, &imports, Some(&HashMap::new()))[0].as_ref().unwrap().0, "orders-clean");
        assert_eq!(validate(&read("step-task/orders_clean.yaml")).unwrap(), "orders-clean-step");

        let typo = vec![("pipelines/orders_clean.yaml".to_string(), orders.replace("- dedupe:", "- dedup:"))];
        let err = resolve_imports(&synced, &typo, Some(&HashMap::new())).remove(0).unwrap_err();
        assert!(err.contains("task 'clean.step': with.recipe step 8:") && err.contains("dedup"), "{err}");
    }

    /// A workflow file whose YAML no longer parses must land in `errors`, beside the good files.
    /// That is what makes `apply_plain` set `prune_skipped` rather than treat the workflow as
    /// deleted: `errors` is the only signal the prune guard has, and a syntax error used to
    /// produce none. Offline, against a `file://` repo.
    #[tokio::test]
    async fn a_broken_workflow_file_is_reported_not_skipped() {
        // `fetch_and_validate` reads BUNDLE_REQUIRE_ENV, which a parallel test sets. See [`ENV_LOCK`]:
        // without this the test passes alone and fails at random in a full run.
        let _env = env_lock();
        let root = std::env::temp_dir().join(format!("dagron-gitops-test-{}", Uuid::new_v4()));
        let _guard = TempDir(root.clone());
        let repo = root.join("repo");
        std::fs::create_dir_all(repo.join("dagron")).unwrap();
        std::fs::write(
            repo.join("dagron/good.yaml"),
            "name: good\ntasks:\n  - name: t\n    command: [\"true\"]\n",
        )
        .unwrap();
        // `command:` under-indented by one: valid-looking, and not YAML.
        std::fs::write(
            repo.join("dagron/typo.yaml"),
            "name: typo\ntasks:\n  - name: t\n   command: [\"true\"]\n",
        )
        .unwrap();
        // Unrelated YAML still costs nothing but a skip.
        std::fs::write(repo.join("dagron/compose.yaml"), "services:\n  db:\n    image: postgres\n").unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "one good, one broken, one foreign"]);

        let Fetched::Plain { valid, errors, skipped, .. } =
            fetch_and_validate(&format!("file://{}", repo.display()), "main", "dagron", None).await.unwrap()
        else {
            panic!("a plain repo was taken for a bundle")
        };
        assert_eq!(valid.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["good"]);
        assert_eq!(skipped, 1, "only the compose file is foreign");
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("typo.yaml"), "{errors:?}");
        // A non-empty `errors` is what makes `apply_plain` set `prune_skipped` instead of
        // retiring `typo`'s workflow — see `prune_retires_only_from_a_clean_sync`.
    }

    /// Live-datastore check of the one-transaction apply, gated on
    /// `TEST_DATABASE_URL` (a disposable Postgres; the tables are created here
    /// with the same shape dagron-api's migrations give them).
    #[tokio::test]
    async fn apply_specs_writes_one_version_row_per_workflow_or_nothing() {
        let Some(pool) = test_pool().await else { return };
        let tag = Uuid::new_v4();
        let repo = format!("repo-{tag}");
        let a = format!("bundle-a-{tag}");
        let b = format!("bundle-b-{tag}");

        // First apply: both created at version 1, stamped with the provenance.
        let specs = vec![(a.clone(), "name: a\ntasks: []\n".to_string()), (b.clone(), "name: b\ntasks: []\n".to_string())];
        let applied = apply_specs(&pool, &repo, &specs, "bundle:t@1#aaaaaaaaaaaa").await.unwrap();
        assert_eq!(applied, vec![a.clone(), b.clone()]);
        let managed: Option<String> = sqlx::query_scalar("SELECT managed_by FROM workflows WHERE name = $1")
            .bind(&a)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(managed.as_deref(), Some(repo.as_str()), "a bundle-applied workflow is managed by its repo");
        let head = |name: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_as::<_, (String, i64, String, Option<String>)>(
                    "SELECT w.id, w.version, v.spec, v.created_by FROM workflows w
                     JOIN workflow_versions v ON v.workflow_id = w.id AND v.version = w.version
                     WHERE w.name = $1",
                )
                .bind(name)
                .fetch_one(&pool)
                .await
                .unwrap()
            }
        };
        let (id_a, version, spec, by) = head(a.clone()).await;
        assert_eq!((version, spec.as_str(), by.as_deref()), (1, "name: a\ntasks: []\n", Some("bundle:t@1#aaaaaaaaaaaa")));

        // Second apply of a changed definition: same row, version 2, head
        // spec moved, both history rows kept.
        let specs = vec![(a.clone(), "name: a\ntasks: []\n# v2\n".to_string())];
        apply_specs(&pool, &repo, &specs, "bundle:t@2#bbbbbbbbbbbb").await.unwrap();
        let (id_a2, version, spec, by) = head(a.clone()).await;
        assert_eq!(id_a2, id_a, "an upsert must keep the workflow id");
        assert_eq!((version, by.as_deref()), (2, Some("bundle:t@2#bbbbbbbbbbbb")));
        assert!(spec.ends_with("# v2\n"));
        let history: i64 =
            sqlx::query_scalar("SELECT count(*) FROM workflow_versions WHERE workflow_id = $1")
                .bind(&id_a)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(history, 2);

        // All or nothing: a batch whose second spec Postgres refuses (a NUL
        // byte in TEXT) must not leave the first one behind.
        let c = format!("bundle-c-{tag}");
        let d = format!("bundle-d-{tag}");
        let specs = vec![(c.clone(), "name: c\ntasks: []\n".to_string()), (d.clone(), "name: d\0\n".to_string())];
        let err = apply_specs(&pool, &repo, &specs, "bundle:t@3#cccccccccccc").await.unwrap_err();
        assert!(err.contains(&d), "{err}");
        let orphan: i64 = sqlx::query_scalar("SELECT count(*) FROM workflows WHERE name = $1")
            .bind(&c)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(orphan, 0, "a failed bundle left a workflow behind");

        sqlx::query("DELETE FROM workflows WHERE name LIKE $1")
            .bind(format!("bundle-%-{tag}"))
            .execute(&pool)
            .await
            .unwrap();
    }

    /// Live (`TEST_DATABASE_URL`): a sync does not make a workflow that has
    /// schedules into an action workflow, and nothing of the batch is
    /// applied; without schedules it does.
    #[tokio::test]
    async fn a_scheduled_workflow_is_not_made_an_action_by_a_sync() {
        let Some(pool) = test_pool().await else {
            return;
        };
        let tag = Uuid::new_v4();
        let repo = format!("repo-{tag}");
        let (sched, free, other) = (
            format!("act-s-{tag}"),
            format!("act-f-{tag}"),
            format!("act-o-{tag}"),
        );
        let tasks = "name: w\ntasks: []\n".to_string();
        let specs = vec![
            (sched.clone(), tasks.clone()),
            (free.clone(), tasks.clone()),
        ];
        apply_specs(&pool, &repo, &specs, "bundle:t@1#aaaaaaaaaaaa")
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO schedules (id, workflow_id, cron_expr, created_at, updated_at)
             SELECT $1, id, '0 * * * * *', 't', 't' FROM workflows WHERE name = $2",
        )
        .bind(format!("s-{tag}"))
        .bind(&sched)
        .execute(&pool)
        .await
        .unwrap();
        let action = include_str!("../../../examples/actions/k8s_scale.yaml").to_string();
        let specs = vec![
            (other.clone(), tasks.clone()),
            (sched.clone(), action.clone()),
        ];
        let err = apply_specs(&pool, &repo, &specs, "bundle:t@2#bbbbbbbbbbbb")
            .await
            .unwrap_err();
        assert!(
            err.contains("has 1 schedule(s)") && err.contains(&sched),
            "{err}"
        );
        let spec_of = |name: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, String>("SELECT spec FROM workflows WHERE name = $1")
                    .bind(name)
                    .fetch_optional(&pool)
                    .await
                    .unwrap()
            }
        };
        assert_eq!(
            spec_of(sched.clone()).await.as_deref(),
            Some(tasks.as_str())
        );
        assert_eq!(
            spec_of(other.clone()).await,
            None,
            "nothing of the batch is applied"
        );
        // A workflow with no schedules becomes one.
        apply_specs(
            &pool,
            &repo,
            &[(free.clone(), action.clone())],
            "bundle:t@3#cccccccccccc",
        )
        .await
        .unwrap();
        assert_eq!(
            spec_of(free.clone()).await.as_deref(),
            Some(action.as_str())
        );
        sqlx::query("DELETE FROM schedules WHERE id = $1")
            .bind(format!("s-{tag}"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM workflows WHERE name LIKE $1")
            .bind(format!("act-%-{tag}"))
            .execute(&pool)
            .await
            .unwrap();
    }


    /// Disposable Postgres from `TEST_DATABASE_URL` (skipped when unset), with the tables shaped like
    /// dagron's migrations give them. DDL runs under one advisory lock: the tests below share the
    /// database and run in parallel, and concurrent `CREATE TABLE IF NOT EXISTS` races in the catalog.
    async fn test_pool() -> Option<sqlx::PgPool> {
        let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
            eprintln!("TEST_DATABASE_URL unset - skipping a live-datastore test");
            return None;
        };
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(4).connect(&url).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(76543)").execute(&mut *tx).await.unwrap();
        for ddl in [
            "CREATE TABLE IF NOT EXISTS workflows (
                id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE, spec TEXT NOT NULL,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                version BIGINT NOT NULL DEFAULT 1, state TEXT NOT NULL DEFAULT 'active')",
            "ALTER TABLE workflows ADD COLUMN IF NOT EXISTS managed_by TEXT",
            "ALTER TABLE workflows ADD COLUMN IF NOT EXISTS managed_md5 TEXT",
            "CREATE TABLE IF NOT EXISTS workflow_versions (
                id TEXT PRIMARY KEY NOT NULL,
                workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
                version BIGINT NOT NULL, name TEXT NOT NULL, spec TEXT NOT NULL,
                created_at TEXT NOT NULL, created_by TEXT, UNIQUE (workflow_id, version))",
            // What `put_managed` reads before it makes a workflow an action
            // workflow: as migrations_pg/006 makes it, as the later ones expect.
            "CREATE TABLE IF NOT EXISTS schedules (
                id TEXT PRIMARY KEY NOT NULL,
                workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
                cron_expr TEXT NOT NULL, enabled BIGINT NOT NULL DEFAULT 1,
                next_fire_at TEXT, last_fired_at TEXT,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
        ] {
            sqlx::query(ddl).execute(&mut *tx).await.unwrap();
        }
        tx.commit().await.unwrap();
        Some(pool)
    }

    fn spec(name: &str, extra: &str) -> String {
        format!("name: {name}\ntasks:\n  - name: t\n    command: [\"true\"]\n{extra}")
    }

    fn repo_of(id: &str, prune: bool) -> Repo {
        Repo {
            id: id.into(),
            name: "acme/flows".into(),
            prune,
            url: "file:///unused".into(),
            branch: "main".into(),
            path: "dagron".into(),
            auth: None,
        }
    }

    /// `(version, spec, created_by)`, oldest first.
    async fn history(pool: &sqlx::PgPool, name: &str) -> Vec<(i64, String, Option<String>)> {
        sqlx::query_as(
            "SELECT v.version, v.spec, v.created_by FROM workflow_versions v
             JOIN workflows w ON w.id = v.workflow_id WHERE w.name = $1 ORDER BY v.version",
        )
        .bind(name)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    /// What `PUT /api/workflows/{id}` leaves behind: the new spec, and (`record`) a version row.
    async fn console_edit(pool: &sqlx::PgPool, name: &str, new_spec: &str, record: bool) {
        sqlx::query("UPDATE workflows SET spec = $1 WHERE name = $2").bind(new_spec).bind(name).execute(pool).await.unwrap();
        if record {
            sqlx::query(
                "INSERT INTO workflow_versions (id, workflow_id, version, name, spec, created_at, created_by)
                 SELECT $1, id, (SELECT max(version) + 1 FROM workflow_versions WHERE workflow_id = workflows.id),
                        name, $2, $3, 'me@example.com' FROM workflows WHERE name = $4",
            )
            .bind(Uuid::new_v4().to_string())
            .bind(new_spec)
            .bind(chrono::Utc::now().to_rfc3339())
            .bind(name)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query("UPDATE workflows SET version = (SELECT max(version) FROM workflow_versions v WHERE v.workflow_id = workflows.id) WHERE name = $1")
                .bind(name)
                .execute(pool)
                .await
                .unwrap();
        }
    }

    async fn is_drifted(pool: &sqlx::PgPool, name: &str) -> bool {
        sqlx::query_scalar("SELECT md5(spec) <> managed_md5 FROM workflows WHERE name = $1")
            .bind(name)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// A git sync leaves history, stamped with the commit, and a re-sync of the same commit writes
    /// nothing - not a version row, not `updated_at`.
    #[tokio::test]
    async fn a_git_sync_records_history_only_when_the_spec_changes() {
        let Some(pool) = test_pool().await else { return };
        let tag = Uuid::new_v4();
        let (repo, name) = (repo_of(&format!("repo-{tag}"), false), format!("gm-hist-{tag}"));
        let v1 = spec(&name, "");
        let sync = |rev: &str, yaml: &str| {
            let (pool, repo, name, rev, yaml) = (pool.clone(), &repo, name.clone(), rev.to_string(), yaml.to_string());
            async move { apply_plain(&pool, repo, rev, vec![(name, yaml)], vec![], 0).await.unwrap() }
        };

        sync("aaaaaaaabbbb", &v1).await;
        let h = history(&pool, &name).await;
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].2.as_deref(), Some("git:acme/flows@aaaaaaaa"));
        let managed: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT managed_by, managed_md5 FROM workflows WHERE name = $1").bind(&name).fetch_one(&pool).await.unwrap();
        assert_eq!(managed.0.as_deref(), Some(repo.id.as_str()));
        assert!(managed.1.is_some());
        let stamp: String = sqlx::query_scalar("SELECT updated_at FROM workflows WHERE name = $1").bind(&name).fetch_one(&pool).await.unwrap();

        sync("cccccccccccc", &v1).await;
        assert_eq!(history(&pool, &name).await.len(), 1, "an unchanged spec must not add a version");
        let again: String = sqlx::query_scalar("SELECT updated_at FROM workflows WHERE name = $1").bind(&name).fetch_one(&pool).await.unwrap();
        assert_eq!(again, stamp, "an unchanged spec must not rewrite updated_at");

        let v2 = spec(&name, "# v2\n");
        sync("dddddddddddd", &v2).await;
        let h = history(&pool, &name).await;
        assert_eq!(h.len(), 2);
        assert_eq!(h[1].2.as_deref(), Some("git:acme/flows@dddddddd"));
        let (head, version): (String, i64) =
            sqlx::query_as("SELECT spec, version FROM workflows WHERE name = $1").bind(&name).fetch_one(&pool).await.unwrap();
        assert_eq!((head, version), (v2, 2));
    }

    /// Git wins over a console edit - and the edit is not lost: a `PUT` already has its own version
    /// row; an edit with none (written around the API) is recorded before it is overwritten.
    #[tokio::test]
    async fn git_wins_over_a_console_edit_but_the_edit_stays_in_history() {
        let Some(pool) = test_pool().await else { return };
        let tag = Uuid::new_v4();
        let (repo, name) = (repo_of(&format!("repo-{tag}"), false), format!("gm-edit-{tag}"));
        let git = |n: u32, yaml: String| {
            let (pool, repo, name) = (pool.clone(), &repo, name.clone());
            async move { apply_plain(&pool, repo, format!("{n:08}abcd"), vec![(name, yaml)], vec![], 0).await.unwrap() }
        };
        git(1, spec(&name, "")).await;

        // A PUT: new spec + its own version row (v2). Drift is visible until the next sync.
        let edited = spec(&name, "# edited in the console\n");
        console_edit(&pool, &name, &edited, true).await;
        assert!(is_drifted(&pool, &name).await, "a console edit must show as drift");
        git(2, spec(&name, "# git v2\n")).await;
        let h = history(&pool, &name).await;
        let by: Vec<_> = h.iter().map(|r| r.2.clone().unwrap_or_default()).collect();
        assert_eq!(by, ["git:acme/flows@00000001", "me@example.com", "git:acme/flows@00000002"], "{by:?}");
        assert_eq!(h[1].1, edited, "the console edit stays recoverable from /versions");
        assert!(!is_drifted(&pool, &name).await, "git's definition is back");

        // The same git spec re-synced after another edit still reverts it.
        console_edit(&pool, &name, &spec(&name, "# again\n"), true).await;
        git(3, spec(&name, "# git v2\n")).await;
        assert!(!is_drifted(&pool, &name).await);

        // An edit with no history row of its own is recorded first, then overwritten.
        let raw = spec(&name, "# unrecorded\n");
        console_edit(&pool, &name, &raw, false).await;
        git(4, spec(&name, "# git v3\n")).await;
        let h = history(&pool, &name).await;
        let kept = h.iter().find(|r| r.1 == raw).expect("the unrecorded edit was kept");
        assert!(kept.2.as_deref().unwrap_or("").starts_with("unrecorded edit"), "{:?}", kept.2);
        assert_eq!(h.last().unwrap().2.as_deref(), Some("git:acme/flows@00000004"));
    }

    /// Prune retires a workflow whose file is gone - only from a clean sync, only when the repo asked
    /// for it - keeps its history, and revives it if the file returns.
    #[tokio::test]
    async fn prune_retires_only_from_a_clean_sync() {
        let Some(pool) = test_pool().await else { return };
        let tag = Uuid::new_v4();
        let id = format!("repo-{tag}");
        let (a, b) = (format!("gm-prune-a-{tag}"), format!("gm-prune-b-{tag}"));
        let files = |names: &[&String]| names.iter().map(|n| ((*n).clone(), spec(n, ""))).collect::<Vec<_>>();
        let state = |n: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_as::<_, (String, Option<String>)>("SELECT state, managed_by FROM workflows WHERE name = $1")
                    .bind(n)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };

        // prune off: a missing file leaves its workflow alone.
        let off = repo_of(&id, false);
        apply_plain(&pool, &off, "1".repeat(12), files(&[&a, &b]), vec![], 0).await.unwrap();
        let r = apply_plain(&pool, &off, "2".repeat(12), files(&[&a]), vec![], 0).await.unwrap();
        assert_eq!((r.retired, r.prune_skipped), (0, false));
        assert_eq!(state(b.clone()).await.0, "active");

        let on = repo_of(&id, true);
        // a clean sync without b's file retires b, keeping its row and history.
        let r = apply_plain(&pool, &on, "3".repeat(12), files(&[&a]), vec![], 0).await.unwrap();
        assert_eq!((r.retired, r.prune_skipped), (1, false));
        assert_eq!(state(b.clone()).await, ("retired".to_string(), None), "retired and no longer git-managed");
        assert_eq!(state(a.clone()).await.0, "active");
        assert_eq!(history(&pool, &b).await.len(), 1, "history survives");

        // the file returns: the workflow comes back, managed again.
        apply_plain(&pool, &on, "4".repeat(12), files(&[&a, &b]), vec![], 0).await.unwrap();
        assert_eq!(state(b.clone()).await, ("active".to_string(), Some(id.clone())));

        // a sync with a file error must not retire anything: the broken file's workflow has no name here.
        let r = apply_plain(&pool, &on, "5".repeat(12), files(&[&a]), vec!["dagron/b.yaml: task 'x' depends on unknown task".into()], 0)
            .await
            .unwrap();
        assert_eq!((r.retired, r.prune_skipped), (0, true));
        assert_eq!(state(b.clone()).await.0, "active", "a typo in b.yaml must not retire b");
    }

    /// The worker clones whatever the row holds, so the URL is re-checked here.
    /// `ext::` is the one that matters: git reads it as "run this command".
    #[test]
    fn refuses_a_stored_url_git_must_not_be_handed() {
        assert!(check_clonable("https://github.com/o/r.git").is_ok());
        assert!(check_clonable("ssh://git@host/o/r.git").is_ok());
        assert!(check_clonable("git@github.com:o/r.git").is_ok());
        assert!(check_clonable("file:///srv/git/r").is_ok());
        assert!(check_clonable("ext::sh -c evil").is_err());
        assert!(check_clonable("ext::whoami").is_err());
        assert!(check_clonable("--upload-pack=evil").is_err());
        assert!(check_clonable("hg::https://host/repo").is_err());
    }
}
