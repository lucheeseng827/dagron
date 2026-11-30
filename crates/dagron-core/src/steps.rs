//! Steps dagron knows: a task that names one runs it, configured by `with:`.
//!
//! ```yaml
//! - name: clean
//!   step: csv-clean            # or csv-clean@1, pinning what `with:` means
//!   with:
//!     input:  s3://raw/orders.csv
//!     output: s3://clean/orders.csv
//!     recipe:
//!       steps:
//!         - transform: { "*": trim, email: lower }
//!         - filter:    { email: not_null }
//! ```
//!
//! The steps: `csv-clean` (`dagron-step-csv`, a recipe over a file),
//! `sql-export` (`dagron-step-sql`, a query's rows from Postgres into a file),
//! `http-extract` (`dagron-step-http`, a JSON API's records into a file) and
//! `file-fetch` (`dagron-step-fetch`, a file drop over SFTP, FTPS or HTTPS, copied).
//! The three extracts land what the clean step reads; their `with:` is checked
//! by `dagron-extract`, the clean step's by `dagron-recipe`, each the step's own
//! rules with no I/O in them.
//!
//! A step task is a leaf whose command and image the step supplies. Expansion
//! ([`crate::expand`]) checks its `with:` by the step's own rules and makes it an
//! ordinary leaf: the step's binary as its command, the step's image unless the
//! task names one, and `with:` as JSON in [`WITH_ENV`]. So the executors see
//! nothing new, and a malformed `with:` is refused wherever a workflow is
//! expanded: when it is saved (dagron-api), synced (dagron-gitops) and run,
//! rather than when its task starts.
//!
//! **What can be checked when.** A recipe's structure (its steps, functions,
//! conditions and cast types) is checked as soon as it is written. Its column
//! names need the data's header, so the step checks those as it starts, before
//! it reads a row; `dagron-step-csv --check` does it in CI. A value still
//! holding a `{{ … }}` placeholder is checked once the placeholder is filled.

use serde_json::Value;

use crate::dag::{EnvVar, TaskSpec};

/// The variable a step task's `with:` reaches its process in, as JSON.
pub const WITH_ENV: &str = "DAGRON_STEP_WITH";

/// Where a step runs.
enum Runs {
    /// In the step's own image.
    Image {
        /// The image, unless the task names one or the operator sets `image_var`.
        repository: &'static str,
        /// The operator's override, read where workflows are expanded (dagron-api
        /// and the engine): a mirror, a pinned digest, a locally built image.
        image_var: &'static str,
    },
    /// In the image of what it runs (a connector's, as published), which the
    /// task names (`docker_image`): its binary is a tool dagron installs into
    /// the task at [`crate::workspace::TOOLS_DIR`], with the step runner, from
    /// the operator's `DAGRON_CI_EXEC_IMAGE` ([`crate::workspace::TOOLS`]).
    Tool {
        tool: &'static str,
        /// What the image is, for the message when the task names none.
        image: &'static str,
    },
}

/// A step dagron knows.
struct Known {
    name: &'static str,
    /// The `with:` contracts this dagron reads (`csv-clean@1`).
    versions: &'static [u32],
    /// The command the leaf runs.
    binary: &'static str,
    /// Where it runs.
    runs: Runs,
    /// The keys `with:` takes, for the message about a misspelt one.
    keys: &'static [&'static str],
    /// One line on what the step does, for the console.
    description: &'static str,
    /// The JSON Schema of `with.recipe`, for editors and the console: a step
    /// that takes a recipe's.
    recipe_schema: Option<&'static str>,
    /// Variables the step reads besides [`WITH_ENV`], which a step task must
    /// not set: the step refuses them beside `with:`, so they are refused here,
    /// when the workflow is saved, rather than when the task starts.
    reserved_env: &'static [&'static str],
    check: fn(&serde_json::Map<String, Value>) -> Result<(), String>,
}

const KNOWN: &[Known] = &[
    Known {
        name: "csv-clean",
        versions: &[1],
        binary: "dagron-step-csv",
        runs: Runs::Image { repository: "mancube/dagron-step-csv", image_var: "DAGRON_STEP_CSV_IMAGE" },
        keys: &["input", "output", "recipe", "rejects"],
        description: "Clean a CSV with a YAML recipe: rename, select, drop, transform, replace, filter, cast, dedupe.",
        recipe_schema: Some(dagron_recipe::SCHEMA),
        reserved_env: dagron_recipe::contract::ENV,
        check: check_csv_clean,
    },
    Known {
        name: "sql-export",
        versions: &[1],
        binary: "dagron-step-sql",
        runs: Runs::Image { repository: "mancube/dagron-step-sql", image_var: "DAGRON_STEP_SQL_IMAGE" },
        keys: dagron_extract::sql::KEYS,
        description: "Export a query's rows from Postgres to CSV, JSON lines or Parquet, landed whole or not at all.",
        recipe_schema: None,
        reserved_env: dagron_extract::sql::ENV,
        check: check_sql_export,
    },
    Known {
        name: "http-extract",
        versions: &[1],
        binary: "dagron-step-http",
        runs: Runs::Image { repository: "mancube/dagron-step-http", image_var: "DAGRON_STEP_HTTP_IMAGE" },
        keys: dagron_extract::http::KEYS,
        description: "Page through a JSON API and land its records as JSON lines, landed whole or not at all.",
        recipe_schema: None,
        reserved_env: dagron_extract::http::ENV,
        check: check_http_extract,
    },
    Known {
        name: "file-fetch",
        versions: &[1],
        binary: "dagron-step-fetch",
        runs: Runs::Image { repository: "mancube/dagron-step-fetch", image_var: "DAGRON_STEP_FETCH_IMAGE" },
        keys: dagron_extract::fetch::KEYS,
        description: "Copy a file drop (SFTP, FTPS, HTTPS), or every file a wildcard matches, into the landing location, byte for byte, each whole.",
        recipe_schema: None,
        reserved_env: dagron_extract::fetch::ENV,
        check: check_file_fetch,
    },
    Known {
        name: "connector",
        versions: &[1],
        binary: "dagron-step-connector",
        runs: Runs::Tool { tool: "connector", image: "the connector's image, as published (airbyte/source-stripe:7.1.0)" },
        keys: dagron_extract::connector::KEYS,
        description: "Run an existing connector image (Airbyte's protocol) and land each stream it reads as JSON lines, each whole, once the read ends well (one after another: a commit refused partway leaves those before it).",
        recipe_schema: None,
        reserved_env: dagron_extract::connector::ENV,
        check: check_connector,
    },
];

/// The steps this dagron knows, as `step:` names them.
pub fn names() -> Vec<&'static str> {
    KNOWN.iter().map(|k| k.name).collect()
}

/// A step as the console sees it (`GET /api/steps`).
#[derive(Debug, serde::Serialize)]
pub struct StepInfo {
    pub name: &'static str,
    /// The `with:` contracts this dagron reads: `name@version` pins one.
    pub versions: Vec<u32>,
    /// The keys `with:` takes.
    pub with: Vec<&'static str>,
    pub description: &'static str,
    /// The JSON Schema of `with.recipe`; `null` for a step that takes none.
    pub recipe_schema: Option<Value>,
}

/// Every step this dagron knows, with what it takes.
pub fn catalog() -> Vec<StepInfo> {
    KNOWN
        .iter()
        .map(|k| StepInfo {
            name: k.name,
            versions: k.versions.to_vec(),
            with: k.keys.to_vec(),
            description: k.description,
            recipe_schema: k.recipe_schema.map(|s| serde_json::from_str(s).expect("a step's schema is JSON (tested)")),
        })
        .collect()
}

fn known(step: &str) -> Result<&'static Known, String> {
    let (name, version) = match step.split_once('@') {
        Some((n, v)) => (n.trim(), Some(v.trim())),
        None => (step.trim(), None),
    };
    let k = KNOWN.iter().find(|k| k.name == name).ok_or_else(|| {
        format!("unknown step '{name}' (this dagron knows: {})", names().join(", "))
    })?;
    if let Some(v) = version {
        if !v.parse::<u32>().is_ok_and(|v| k.versions.contains(&v)) {
            let have: Vec<String> = k.versions.iter().map(|v| format!("{}@{v}", k.name)).collect();
            return Err(format!(
                "'{step}' is not a version of {} this dagron reads ({})",
                k.name,
                have.join(", ")
            ));
        }
    }
    Ok(k)
}

/// What a `{{ … }}` placeholder becomes in a recipe's text while it is
/// checked: plain text, which reads as YAML wherever a value may stand, quoted
/// or not, so the recipe's structure can be checked around it.
const MARK: &str = "__dagron_placeholder__";

/// `text` with each `{{ … }}` replaced by [`MARK`].
fn mark_placeholders(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find("{{") {
        let Some(close) = rest[open..].find("}}") else { break };
        out.push_str(&rest[..open]);
        out.push_str(MARK);
        rest = &rest[open + close + 2..];
    }
    out.push_str(rest);
    out
}

/// Whether a YAML value holds `mark` anywhere, keys included.
fn yaml_holds(v: &serde_yaml::Value, mark: &str) -> bool {
    match v {
        serde_yaml::Value::String(s) => s.contains(mark),
        serde_yaml::Value::Sequence(a) => a.iter().any(|x| yaml_holds(x, mark)),
        serde_yaml::Value::Mapping(m) => m.iter().any(|(k, x)| yaml_holds(k, mark) || yaml_holds(x, mark)),
        serde_yaml::Value::Tagged(t) => yaml_holds(&t.value, mark),
        _ => false,
    }
}

/// A recipe's parse error, excused only where a placeholder stands: the step
/// it points at must hold one, and that step is then set aside (a harmless
/// step in its place) so every other step is still checked. A recipe that is
/// one placeholder (`{{ recipe }}`, a template's argument) is checked once it
/// is filled; an error about the recipe as a whole is excused only where
/// `version` or `on_invalid` holds the placeholder.
fn excuse_placeholders(recipe: &Value, first: dagron_recipe::SpecError) -> Result<(), String> {
    let refused = |e: &dagron_recipe::SpecError| Err(format!("with.recipe {e}"));
    let (mut doc, mark): (serde_yaml::Value, &str) = match recipe {
        Value::String(text) => {
            let t = text.trim();
            if t.starts_with("{{") && t.ends_with("}}") && t.matches("{{").count() == 1 {
                return Ok(());
            }
            if !text.contains("{{") {
                return refused(&first);
            }
            match serde_yaml::from_str(&mark_placeholders(text)) {
                Ok(v) => (v, MARK),
                // Not YAML even with its placeholders as plain text.
                Err(_) => return refused(&first),
            }
        }
        other => (serde_yaml::to_value(other).map_err(|e| format!("with.recipe: {e}"))?, "{{"),
    };
    let mut err = match dagron_recipe::parse_value(doc.clone()) {
        Ok(_) => return Ok(()),
        Err(e) => e,
    };
    loop {
        if err.line == 0 {
            // `version: {{ v }}`, `on_invalid: {{ mode }}`: the two top-level
            // values; never an unknown key, whatever it holds.
            let top_holds = doc.as_mapping().is_some_and(|m| {
                ["version", "on_invalid"].iter().any(|k| m.get(*k).is_some_and(|v| yaml_holds(v, mark)))
            });
            return if top_holds { Ok(()) } else { refused(&err) };
        }
        let steps = match &mut doc {
            serde_yaml::Value::Sequence(s) => Some(s),
            serde_yaml::Value::Mapping(m) => m.get_mut("steps").and_then(serde_yaml::Value::as_sequence_mut),
            _ => None,
        };
        let Some(step) = steps.and_then(|s| s.get_mut(err.line - 1)) else { return refused(&err) };
        // Excused only where the placeholder may be what is wrong: a step
        // whose name is the language's (or is itself filled in), not a
        // misspelt one beside a placeholder (`dedpue: ["{{ key }}"]`).
        let excusable = match &*step {
            serde_yaml::Value::Mapping(m) if m.len() == 1 => {
                let op = m.keys().next().and_then(serde_yaml::Value::as_str).unwrap_or("");
                (dagron_recipe::is_step(op) || op.contains(mark)) && yaml_holds(step, mark)
            }
            whole => yaml_holds(whole, mark),
        };
        if !excusable {
            return refused(&err);
        }
        *step = serde_yaml::from_str("{ drop: [placeholder] }").expect("a step");
        match dagron_recipe::parse_value(doc.clone()) {
            Ok(_) => return Ok(()),
            Err(e) => err = e,
        }
    }
}

/// Check a step task's `with:` by the step's rules. See the module docs for
/// what can be checked when.
pub fn check(step: &str, with: Option<&Value>) -> Result<(), String> {
    let k = known(step)?;
    let Some(with) = with else {
        return Err(format!("step {} needs `with:` ({})", k.name, k.keys.join(", ")));
    };
    let Value::Object(map) = with else {
        return Err(format!("`with:` for {} is a mapping ({})", k.name, k.keys.join(", ")));
    };
    for key in map.keys() {
        if !k.keys.contains(&key.as_str()) {
            return Err(format!("`with:` has no '{key}' for {} (it takes {})", k.name, k.keys.join(", ")));
        }
    }
    (k.check)(map)
}

// The formats a location may name, and the options each side takes: the
// step's own lists, which it holds itself to. It checks each option's value,
// and its fit to the format, as it starts.
use dagron_recipe::contract::{FORMATS, INPUT_OPTIONS, OUTPUT_OPTIONS};

/// A location in `with:`: a path or a URL, or `{ url, format, …options }`.
fn check_location(key: &str, v: Option<&Value>, options: &[&str]) -> Result<(), String> {
    match v {
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(()),
        Some(Value::String(_)) | None => Err(format!("with.{key} is required: a path or a URL")),
        Some(Value::Object(o)) => {
            match o.get("url") {
                Some(Value::String(s)) if !s.trim().is_empty() => {}
                _ => return Err(format!("with.{key}.url is required: a path or a URL")),
            }
            if let Some(f) = o.get("format") {
                let known = f.as_str().is_some_and(|f| f.contains("{{") || FORMATS.contains(&f.trim().to_ascii_lowercase().as_str()));
                if !known {
                    return Err(format!("with.{key}.format {f} is not one the step reads (csv, tsv, ndjson, parquet)"));
                }
            }
            match o.keys().find(|k| !options.contains(&k.as_str())) {
                Some(k) => Err(format!("with.{key} has no option '{k}' (it takes {})", options.join(", "))),
                None => Ok(()),
            }
        }
        Some(other) => Err(format!("with.{key} is a path or a URL, or {{ url, format, … }}, not {other}")),
    }
}

fn check_csv_clean(with: &serde_json::Map<String, Value>) -> Result<(), String> {
    check_location("input", with.get("input"), INPUT_OPTIONS)?;
    check_location("output", with.get("output"), OUTPUT_OPTIONS)?;
    // Empty is none: what a template passes for a `rejects` it was not given.
    match with.get("rejects") {
        None | Some(Value::Null) | Some(Value::String(_)) => {}
        v @ Some(Value::Object(_)) => check_location("rejects", v, OUTPUT_OPTIONS)?,
        Some(other) => return Err(format!("with.rejects is a path or a URL for the dropped rows, not {other}")),
    }
    let recipe = with.get("recipe").ok_or("with.recipe is required")?;
    let parsed = match recipe {
        // Text, as a template argument carries it.
        Value::String(text) => dagron_recipe::parse(text),
        Value::Object(_) | Value::Array(_) => {
            let yaml = serde_yaml::to_value(recipe).map_err(|e| format!("with.recipe: {e}"))?;
            dagron_recipe::parse_value(yaml)
        }
        other => return Err(format!("with.recipe is the recipe (a mapping, a list of steps, or YAML text), not {other}")),
    };
    match parsed {
        Ok(_) => Ok(()),
        // Filled later: a placeholder may stand where structure is expected (a
        // whole recipe passed as a template argument, a cast type). Only where
        // the error is: a placeholder in one step does not excuse a typo in
        // another, so `dedup` beside `"== {{ ds }}"` is still refused.
        Err(e) => excuse_placeholders(recipe, e),
    }
}

/// `step: sql-export`: the store, the query and where the rows land, by
/// `dagron-extract`'s rules; the output a location as the clean step's are.
/// The password is no key of `with:`: it comes from a secret in `env:`, and a
/// DSN that carries one is refused here, before it is stored.
fn check_sql_export(with: &serde_json::Map<String, Value>) -> Result<(), String> {
    dagron_extract::sql::vars(with)?;
    check_location("output", with.get("output"), OUTPUT_OPTIONS)
}

/// `step: http-extract`: `with:` is the spec, checked by `dagron-extract`'s
/// rules, which the step reads it by.
fn check_http_extract(with: &serde_json::Map<String, Value>) -> Result<(), String> {
    let yaml = serde_yaml::to_value(with).map_err(|e| format!("with: {e}"))?;
    dagron_extract::http::check(&yaml).map_err(|e| format!("with: {e}"))
}

/// `step: connector`: `with:` is the spec, checked by `dagron-extract`'s
/// rules: the connector's config with each credential by a variable's name,
/// the streams to read, and the prefix they land under.
fn check_connector(with: &serde_json::Map<String, Value>) -> Result<(), String> {
    let yaml = serde_yaml::to_value(with).map_err(|e| format!("with: {e}"))?;
    dagron_extract::connector::check(&yaml).map_err(|e| format!("with: {e}"))
}

/// `step: file-fetch`: `with:` is the spec, checked by `dagron-extract`'s
/// rules: an sftp source with its pinned host key and a credential's variable,
/// an https one with no host key, and nothing that would leak.
fn check_file_fetch(with: &serde_json::Map<String, Value>) -> Result<(), String> {
    let yaml = serde_yaml::to_value(with).map_err(|e| format!("with: {e}"))?;
    dagron_extract::fetch::check(&yaml).map_err(|e| format!("with: {e}"))
}

/// Log the image each step's tasks run in when they name none: once, as a
/// service that expands workflows (dagron-api, the engine) starts, so two
/// services resolving it differently can be told apart from their logs. A
/// release build with no release number of its own runs a moving `latest`,
/// which is said as a warning.
pub fn log_default_images() {
    for k in KNOWN {
        // A step that runs in the task's own image has none of its own.
        let (Runs::Image { image_var, .. }, Some(image)) = (&k.runs, default_image(k)) else { continue };
        let overridden = std::env::var(image_var).ok().is_some_and(|v| !v.trim().is_empty());
        if !overridden && image.ends_with(":latest") && !cfg!(debug_assertions) {
            tracing::warn!(step = k.name, %image, var = image_var,
                "step tasks that name no image run a moving tag: this build has no release number (APP_VERSION); set {} to pin one", image_var);
        } else {
            tracing::info!(step = k.name, %image, overridden, "step tasks that name no image run this image");
        }
    }
}

/// The image a step task runs in when it names none: the operator's
/// `image_var`, or the step's image for this dagron's release (its
/// `major.minor` tag; `latest` for a build that has no release number).
fn default_image(k: &Known) -> Option<String> {
    let Runs::Image { repository, image_var } = &k.runs else { return None };
    if let Some(image) = std::env::var(image_var).ok().filter(|v| !v.trim().is_empty()) {
        return Some(image.trim().to_string());
    }
    Some(format!("{repository}:{}", release_tag(option_env!("APP_VERSION").unwrap_or(""))))
}

/// `0.12` for `0.12.3` or `v0.12.3`; `latest` for anything else (`dev`, unset).
fn release_tag(version: &str) -> String {
    let mut parts = version.trim().trim_start_matches('v').split('.');
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match (parts.next(), parts.next()) {
        (Some(major), Some(minor)) if digits(major) && digits(minor) => format!("{major}.{minor}"),
        _ => "latest".to_string(),
    }
}

/// Make a step task an ordinary leaf: check its `with:`, then give it the
/// step's command, its image (unless it names one), and `with:` as JSON in
/// [`WITH_ENV`]. A step that runs in the task's image ([`Runs::Tool`]) is
/// given none: the task names it, and asks for the step's binary as a tool of
/// its workspace, which the executor installs. The leaf is then plain: no `step:` and no `with:`, so an
/// expanded spec parses and expands again as it is (a run's stored tasks, an
/// export); its command and image say which step it runs.
pub fn into_leaf(task: &mut TaskSpec) -> Result<(), String> {
    let Some(step) = task.step.clone() else { return Ok(()) };
    let k = known(&step)?;
    check(&step, task.with.as_ref())?;
    if task.env.iter().any(|e| e.name == WITH_ENV) {
        return Err(format!("sets {WITH_ENV} in `env:`, which the step's `with:` fills"));
    }
    if let Some(e) = task.env.iter().find(|e| k.reserved_env.contains(&e.name.as_str())) {
        return Err(format!("sets {} in `env:`: a step task is configured by its `with:` alone", e.name));
    }
    let named = task.docker_image.as_deref().is_some_and(|i| !i.trim().is_empty());
    match &k.runs {
        Runs::Image { .. } => {
            task.command = vec![k.binary.to_string()];
            // An image left empty (a template's `image` parameter passed "")
            // is the step's own, as an image left out is.
            if !named {
                task.docker_image = default_image(k);
            }
        }
        Runs::Tool { tool, image } => {
            if !named {
                return Err(format!("runs in {image}: name it with `docker_image:`"));
            }
            task.command = vec![format!("{}/{}", crate::workspace::TOOLS_DIR, k.binary)];
            let ws = task.workspace.get_or_insert_with(Default::default);
            if !ws.tools.iter().any(|t| t == tool) {
                ws.tools.push(tool.to_string());
            }
        }
    }
    let with = task.with.take().unwrap_or(Value::Null);
    task.env.push(EnvVar { name: WITH_ENV.to_string(), value: with.to_string(), value_from: None });
    // A plain leaf from here on: its command, image and environment say what
    // it runs, and the spec it is part of parses and expands again as it is.
    task.step = None;
    Ok(())
}

/// The error expansion raises for a step task's `with:`, so a caller that
/// expands only to check steps can tell it from every other expansion error.
#[derive(Debug)]
pub struct StepError(pub String);

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StepError {}

/// Expand `yaml` as a run would, with its parameters' defaults, and report the
/// first step task whose `with:` is refused. Every other expansion problem is
/// left to the path that already reports it; a spec that does not parse, or
/// imports libraries not merged in yet, has nothing to say here.
///
/// This is how dagron-api checks a recipe passed into a template as an
/// argument when a workflow is saved: the recipe only reaches the step task's
/// `with:` once the call is expanded.
pub fn check_by_expanding(yaml: &str) -> Result<(), String> {
    let Ok(mut spec) = serde_yaml::from_str::<crate::dag::DagSpec>(yaml) else { return Ok(()) };
    let any_step = spec.tasks.iter().chain(spec.templates.iter().flat_map(|t| t.tasks.iter())).any(|t| t.step.is_some());
    if !any_step || !spec.uses.is_empty() {
        return Ok(());
    }
    // A workflow parameter left empty is one each run fills in (`input=…` when
    // it is triggered): it stays a placeholder here, which the checks excuse,
    // rather than the empty text a run given no value would be refused for.
    for (name, value) in spec.parameters.iter_mut() {
        if value.trim().is_empty() {
            *value = format!("{{{{ {name} }}}}");
        }
    }
    match crate::expand::expand(spec) {
        Err(e) => match e.downcast_ref::<StepError>() {
            Some(s) => Err(s.0.clone()),
            None => Ok(()),
        },
        Ok(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_step_is_named_and_may_pin_its_contract() {
        assert!(known("csv-clean").is_ok());
        assert!(known("csv-clean@1").is_ok());
        let e = known("csv-clean@2").map(|_| ()).unwrap_err();
        assert!(e.contains("csv-clean@1"), "{e}");
        let e = known("csv-clena").map(|_| ()).unwrap_err();
        assert!(e.contains("unknown step 'csv-clena'") && e.contains("csv-clean"), "{e}");
    }

    #[test]
    fn with_is_checked_by_the_steps_own_rules() {
        let ok = json!({"input": "a.csv", "output": "b.csv", "recipe": {"steps": [{"dedupe": ["id"]}]}});
        assert!(check("csv-clean", Some(&ok)).is_ok());
        // The recipe as text, as a template argument carries it.
        let text = json!({"input": "a.csv", "output": "b.csv", "recipe": "- dedupe: [id]\n"});
        assert!(check("csv-clean", Some(&text)).is_ok());

        let e = check("csv-clean", Some(&json!({"inptu": "a", "output": "b", "recipe": []}))).unwrap_err();
        assert!(e.contains("no 'inptu'") && e.contains("input, output, recipe, rejects"), "{e}");
        let rejects = json!({"input": "a", "output": "b", "rejects": "r.csv", "recipe": [{"dedupe": ["id"]}]});
        assert!(check("csv-clean", Some(&rejects)).is_ok());
        // Locations as mappings: a format and its options.
        let typed = json!({
            "input": {"url": "s3://raw/a.dat", "format": "tsv", "header": false, "columns": ["id"]},
            "output": {"url": "s3://lake/a.parquet", "row_group_rows": 50000},
            "rejects": {"url": "s3://lake/rejects.ndjson"},
            "recipe": [{"dedupe": ["id"]}],
        });
        assert!(check("csv-clean", Some(&typed)).is_ok());
        let e = check("csv-clean", Some(&json!({"input": {"url": "a", "delimitr": ";"}, "output": "b", "recipe": []}))).unwrap_err();
        assert!(e.contains("no option 'delimitr'"), "{e}");
        let e = check("csv-clean", Some(&json!({"input": {"url": "a", "format": "xlsx"}, "output": "b", "recipe": []}))).unwrap_err();
        assert!(e.contains("format \"xlsx\""), "{e}");
        let e = check("csv-clean", Some(&json!({"input": {"format": "csv"}, "output": "b", "recipe": []}))).unwrap_err();
        assert!(e.contains("with.input.url is required"), "{e}");
        let e = check("csv-clean", Some(&json!({"input": "a", "output": "b", "rejects": 5, "recipe": []}))).unwrap_err();
        assert!(e.contains("with.rejects"), "{e}");
        let e = check("csv-clean", Some(&json!({"output": "b", "recipe": []}))).unwrap_err();
        assert!(e.contains("with.input is required"), "{e}");
        let e = check("csv-clean", None).unwrap_err();
        assert!(e.contains("needs `with:`"), "{e}");
        let typo = json!({"input": "a", "output": "b", "recipe": {"steps": [{"rename": {"A": "a"}}, {"fliter": {"a": "not_null"}}]}});
        let e = check("csv-clean", Some(&typo)).unwrap_err();
        assert!(e.starts_with("with.recipe step 2: "), "{e}");
        assert!(e.contains("fliter"), "{e}");
        let e = check("csv-clean", Some(&json!({"input": "a", "output": "b", "recipe": {"steps": [{"cast": {"id": "integer"}}]}}))).unwrap_err();
        assert!(e.contains("step 1") && e.contains("integer"), "{e}");
    }

    #[test]
    fn a_placeholder_is_checked_once_it_is_filled() {
        let whole = json!({"input": "{{ input }}", "output": "{{ output }}", "recipe": "{{ recipe }}"});
        assert!(check("csv-clean", Some(&whole)).is_ok());
        let cast = json!({"input": "a", "output": "b", "recipe": {"steps": [{"cast": {"id": "{{ id_type }}"}}]}});
        assert!(check("csv-clean", Some(&cast)).is_ok());
        let unquoted = json!({"input": "a", "output": "b", "recipe": "- filter: { day: {{ ds }} }\n"});
        assert!(check("csv-clean", Some(&unquoted)).is_ok(), "a placeholder that keeps the text from reading as YAML");
        // A placeholder in one step does not excuse a typo in another.
        let text = json!({"input": "a", "output": "b", "recipe": "- filter: { day: \"== {{ ds }}\" }\n- dedup: [id]\n"});
        let e = check("csv-clean", Some(&text)).unwrap_err();
        assert!(e.contains("step 2") && e.contains("dedup"), "{e}");
        let structured = json!({"input": "a", "output": "b", "recipe": [{"cast": {"id": "{{ t }}"}}, {"dedup": ["id"]}]});
        assert!(check("csv-clean", Some(&structured)).unwrap_err().contains("step 2"));
        let top = json!({"input": "a", "output": "b", "recipe": {"stesp": [{"filter": {"day": "{{ ds }}"}}]}});
        assert!(check("csv-clean", Some(&top)).unwrap_err().contains("stesp"), "a whole-recipe error is not excused");
        // Nor is a misspelt step that holds a placeholder: the name is wrong
        // whatever fills it.
        let misspelt = json!({"input": "a", "output": "b", "recipe": "- dedpue: [\"{{ key }}\"]\n"});
        assert!(check("csv-clean", Some(&misspelt)).unwrap_err().contains("dedpue"));
        let misspelt = json!({"input": "a", "output": "b", "recipe": [{"dedpue": ["{{ key }}"]}]});
        assert!(check("csv-clean", Some(&misspelt)).unwrap_err().contains("dedpue"));
        // A step filled in whole, or one whose name is, is excused.
        let whole_step = json!({"input": "a", "output": "b", "recipe": ["{{ a_step }}", {"dedupe": ["id"]}]});
        assert!(check("csv-clean", Some(&whole_step)).is_ok());
        let named = json!({"input": "a", "output": "b", "recipe": [{"{{ op }}": ["id"]}]});
        assert!(check("csv-clean", Some(&named)).is_ok());
    }

    #[test]
    fn a_step_task_becomes_an_ordinary_leaf() {
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: clean\nstep: csv-clean\nwith:\n  input: a.csv\n  output: b.csv\n  recipe: [{ dedupe: [id] }]\n",
        )
        .unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(t.command, ["dagron-step-csv"]);
        assert!(t.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-csv:"));
        assert!(t.with.is_none() && t.step.is_none(), "a plain leaf");
        let env = t.env.iter().find(|e| e.name == WITH_ENV).unwrap();
        let with: Value = serde_json::from_str(&env.value).unwrap();
        assert_eq!(with["recipe"][0]["dedupe"][0], "id");

        // The step's own variables beside `with:` are refused at expansion.
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: c\nstep: csv-clean\nenv: [{ name: CSV_INPUT, value: x.csv }]\nwith: { input: a, output: b, recipe: [{ dedupe: [id] }] }\n",
        )
        .unwrap();
        assert!(into_leaf(&mut t).unwrap_err().contains("sets CSV_INPUT"));

        // An image left empty is the step's own, as one left out is.
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: c\nstep: csv-clean\ndocker_image: \" \"\nwith: { input: a, output: b, recipe: [{ dedupe: [id] }] }\n",
        )
        .unwrap();
        into_leaf(&mut t).unwrap();
        assert!(t.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-csv:"), "{:?}", t.docker_image);

        // An image the task names is kept.
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: c\nstep: csv-clean\ndocker_image: mine:1\nwith: { input: a, output: b, recipe: [{ dedupe: [id] }] }\n",
        )
        .unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(t.docker_image.as_deref(), Some("mine:1"));
    }

    const LIBRARY: &str = r#"
name: p
parameters: { input: in.csv }
task_defaults: { docker_image: "python:3.12" }
templates:
  - name: csv-clean
    parameters: { input: "", output: "", recipe: "" }
    tasks:
      - name: step
        step: csv-clean
        with: { input: "{{ input }}", output: "{{ output }}", recipe: "{{ recipe }}" }
tasks:
  - name: clean
    template: csv-clean
    arguments:
      input: "{{ input }}"
      output: out.csv
      recipe: |
        steps:
          - transform: { "*": trim }
          - RECIPE_STEP
  - name: other
    command: ["true"]
"#;

    fn library(step: &str) -> String {
        LIBRARY.replace("RECIPE_STEP", step)
    }

    /// A workflow parameter with an empty default is filled in by each run:
    /// saving does not refuse what a run given a value expands, and a run
    /// given none is still refused.
    #[test]
    fn an_empty_workflow_parameter_is_one_a_run_fills_in() {
        let spec = library("dedupe: [id]").replace("parameters: { input: in.csv }", "parameters: { input: \"\" }");
        assert_eq!(check_by_expanding(&spec), Ok(()));
        let run = |params: &[(&str, &str)]| {
            let p: std::collections::BTreeMap<String, String> = params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            crate::dag::DagGraph::from_yaml_with_params(&spec, &p).map(|_| ()).map_err(|e| e.to_string())
        };
        assert_eq!(run(&[("input", "s3://raw/today.csv")]), Ok(()));
        let err = run(&[]).unwrap_err();
        assert!(err.contains("with.input is required"), "{err}");
        // A recipe left to a parameter is checked once a run fills it in.
        let recipe = r#"
name: q
parameters: { recipe: "" }
tasks:
  - name: c
    step: csv-clean
    with: { input: a.csv, output: b.csv, recipe: "{{ recipe }}" }
"#;
        assert_eq!(check_by_expanding(recipe), Ok(()));
        // The typo is still the typo, beside a parameter left empty.
        let typo = recipe.replace("recipe: \"{{ recipe }}\"", "recipe: [{ dedup: [id] }]");
        assert!(check_by_expanding(&typo).unwrap_err().contains("unknown step"), "{typo}");
    }

    /// The recipe reaches the step task as a template argument; expansion
    /// fills it in and the step's rules check it then.
    #[test]
    fn a_recipe_passed_into_a_template_is_checked_at_expansion() {
        let g = crate::dag::DagGraph::from_yaml(&library("dedupe: [id]")).unwrap();
        let leaf = g.spec.tasks.iter().find(|t| t.name == "clean.step").unwrap();
        assert_eq!(leaf.command, ["dagron-step-csv"]);
        // The workflow's default image is for its own tasks, not the step's.
        assert!(leaf.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-csv:"), "{:?}", leaf.docker_image);
        let other = g.spec.tasks.iter().find(|t| t.name == "other").unwrap();
        assert_eq!(other.docker_image.as_deref(), Some("python:3.12"));
        let with: Value = serde_json::from_str(&leaf.env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(with["input"], "in.csv");
        assert!(with["recipe"].as_str().unwrap().contains("dedupe"));

        // The expanded spec, written out and read again, expands to itself.
        let again = crate::dag::DagGraph::from_yaml(&serde_yaml::to_string(&g.spec).unwrap()).unwrap();
        let leaf2 = again.spec.tasks.iter().find(|t| t.name == "clean.step").unwrap();
        assert_eq!((&leaf2.command, &leaf2.docker_image), (&leaf.command, &leaf.docker_image));
        assert_eq!(leaf2.env.iter().filter(|e| e.name == WITH_ENV).count(), 1);

        let err = crate::dag::DagGraph::from_yaml(&library("fliter: { id: not_null }")).map(|_| ()).unwrap_err().to_string();
        assert!(err.contains("task 'clean.step': with.recipe step 2:"), "{err}");
        assert_eq!(
            check_by_expanding(&library("fliter: { id: not_null }")).unwrap_err(),
            err,
            "dagron-api's save check reports what a run would"
        );
        assert!(check_by_expanding(&library("dedupe: [id]")).is_ok());
    }

    #[test]
    fn a_step_task_is_one_kind_of_task() {
        let parse = |task: &str| crate::dag::DagGraph::from_yaml(&format!("name: p\ntasks:\n  - {task}\n")).map(|_| ());
        let with = "with: { input: a, output: b, recipe: [{ dedupe: [id] }] }";
        assert!(parse(&format!("{{ name: c, step: csv-clean, {with} }}")).is_ok());
        let e = parse(&format!("{{ name: c, step: csv-clean, command: [x], {with} }}")).unwrap_err().to_string();
        assert!(e.contains("the step 'csv-clean' supplies it"), "{e}");
        let e = parse(&format!("{{ name: c, command: [x], {with} }}")).unwrap_err().to_string();
        assert!(e.contains("`with:` but no `step:`"), "{e}");
        let e = parse(&format!("{{ name: c, step: csv-clean, type: approval, {with} }}")).unwrap_err().to_string();
        assert!(e.contains("cannot also be"), "{e}");
        let e = parse("{ name: c, step: csv-clean }").unwrap_err().to_string();
        assert!(e.contains("needs `with:`"), "{e}");
        // Every other expansion problem is not a step's to report.
        assert!(check_by_expanding("name: p\ntasks:\n  - { name: c, template: nowhere }\n").is_ok());
    }

    #[test]
    fn the_catalog_carries_each_steps_schema() {
        let c = catalog();
        assert_eq!(c.iter().map(|s| s.name).collect::<Vec<_>>(), ["csv-clean", "sql-export", "http-extract", "file-fetch", "connector"]);
        let fetch = c.iter().find(|s| s.name == "file-fetch").unwrap();
        assert!(fetch.with.contains(&"host_key") && fetch.recipe_schema.is_none());
        let csv = c.iter().find(|s| s.name == "csv-clean").unwrap();
        assert_eq!(csv.with, ["input", "output", "recipe", "rejects"]);
        assert_eq!(csv.versions, [1]);
        assert!(csv.recipe_schema.as_ref().unwrap()["$defs"]["step"]["properties"]["dedupe"].is_object());
        let sql = c.iter().find(|s| s.name == "sql-export").unwrap();
        assert_eq!(sql.with, ["engine", "dsn", "query", "output"]);
        assert!(sql.recipe_schema.is_none(), "an extract takes no recipe");
        let http = c.iter().find(|s| s.name == "http-extract").unwrap();
        assert!(http.with.contains(&"paginate") && http.with.contains(&"output"));
        assert_eq!(serde_json::to_value(http).unwrap()["recipe_schema"], Value::Null);
    }

    #[test]
    fn the_extract_steps_are_checked_by_their_own_rules() {
        let sql = json!({
            "engine": "postgres", "dsn": "postgres://etl@db:5432/shop",
            "query": "SELECT id FROM orders WHERE day = '{{ ds }}'",
            "output": { "url": "s3://lake/raw/orders.parquet", "row_group_rows": 50000 },
        });
        assert_eq!(check("sql-export", Some(&sql)), Ok(()));
        assert_eq!(check("sql-export@1", Some(&sql)), Ok(()));
        let patched = |base: &Value, k: &str, v: Value| {
            let mut w = base.clone();
            w[k] = v;
            w
        };
        let e = check("sql-export", Some(&patched(&sql, "dsn", json!("postgres://etl:hunter2@db/shop")))).unwrap_err();
        assert!(e.contains("carries a password") && !e.contains("hunter2"), "{e}");
        let e = check("sql-export", Some(&patched(&sql, "engine", json!("snowflake")))).unwrap_err();
        assert!(e.contains("reads from postgres"), "{e}");
        let e = check("sql-export", Some(&patched(&sql, "password", json!("x")))).unwrap_err();
        assert!(e.contains("has no 'password'"), "{e}");
        let e = check("sql-export", Some(&patched(&sql, "output", json!({ "url": "o.csv", "delimitr": ";" })))).unwrap_err();
        assert!(e.contains("with.output has no option 'delimitr'"), "{e}");
        let e = check("sql-export", Some(&patched(&sql, "output", json!({ "url": "o.csv", "format": "xlsx" })))).unwrap_err();
        assert!(e.contains("not one the step reads"), "{e}");
        assert!(check("sql-export", Some(&patched(&sql, "engine", json!("{{ engine }}")))).is_ok(), "filled in later");

        let http = json!({
            "url": "https://api.example.com/v1/reviews",
            "params": { "day": "{{ ds }}" },
            "auth": { "bearer": "REVIEWS_API_TOKEN" },
            "records": "data",
            "paginate": { "cursor": { "from": "next_cursor", "param": "cursor" } },
            "max_pages": 500,
            "output": "s3://lake/raw/reviews.ndjson",
        });
        assert_eq!(check("http-extract", Some(&http)), Ok(()));
        let e = check("http-extract", Some(&patched(&http, "auth", json!({ "bearer": "sk-live-1234567890abcdef" })))).unwrap_err();
        assert!(e.contains("not the credential itself") && !e.contains("sk-live"), "{e}");
        let e = check("http-extract", Some(&patched(&http, "paginate", json!({ "cursor": { "param": "c" } })))).unwrap_err();
        assert!(e.contains("paginate.cursor needs `from`"), "{e}");
        let mut no_output = http.clone();
        no_output.as_object_mut().unwrap().remove("output");
        assert!(check("http-extract", Some(&no_output)).unwrap_err().contains("`output` is required"));
        let e = check("http-extract", Some(&patched(&http, "pagniate", json!({ "link": true })))).unwrap_err();
        assert!(e.contains("has no 'pagniate'"), "{e}");
        assert!(check("http-extract", Some(&patched(&http, "url", json!("{{ api }}")))).is_ok(), "filled in later");
    }

    #[test]
    fn a_file_fetch_is_checked_by_its_own_rules() {
        const KEY: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ";
        let sftp = json!({
            "source": "sftp://dagron@sftp.partner.example/outbox/orders_{{ ds }}.csv",
            "auth": { "private_key": "PARTNER_SFTP_KEY" },
            "host_key": KEY,
            "output": "s3://lake/raw/partner/orders.csv",
        });
        assert_eq!(check("file-fetch", Some(&sftp)), Ok(()));
        let without = |k: &str| {
            let mut w = sftp.clone();
            w.as_object_mut().unwrap().remove(k);
            check("file-fetch", Some(&w)).unwrap_err()
        };
        assert!(without("host_key").contains("needs `host_key`"));
        assert!(without("auth").contains("needs `auth`"));
        let mut leaky = sftp.clone();
        leaky["source"] = json!("sftp://dagron:hunter2@sftp.partner.example/f.csv");
        let e = check("file-fetch", Some(&leaky)).unwrap_err();
        assert!(e.contains("carries a password") && !e.contains("hunter2"), "{e}");
        let mut injected = sftp.clone();
        injected["source"] = json!("sftp://-oProxyCommand=sh@h/f.csv");
        assert!(check("file-fetch", Some(&injected)).unwrap_err().contains("does not start with -"));
        let https = json!({ "source": "https://partner.example/drop.csv", "output": "o.csv" });
        assert_eq!(check("file-fetch", Some(&https)), Ok(()));
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: f\nstep: file-fetch\nenv: [{ name: FETCH_SPEC, value: x }]\nwith: { source: 'https://h/f', output: o }\n",
        )
        .unwrap();
        assert!(into_leaf(&mut t).unwrap_err().contains("sets FETCH_SPEC"));
        let mut t: TaskSpec = serde_yaml::from_str("name: f\nstep: file-fetch\nwith: { source: 'https://h/f', output: o }\n").unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(t.command, ["dagron-step-fetch"]);
        assert!(t.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-fetch:"), "{:?}", t.docker_image);
    }

    #[test]
    fn an_extract_step_task_becomes_an_ordinary_leaf_with_its_secret_beside_it() {
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: x
step: sql-export
env: [{ name: SQL_PASSWORD, value_from: { secret: DB_PW } }]
\
             with: { engine: postgres, dsn: 'postgres://etl@db/shop', query: SELECT 1, output: o.csv }
",
        )
        .unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(t.command, ["dagron-step-sql"]);
        assert!(t.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-sql:"), "{:?}", t.docker_image);
        assert!(t.env.iter().any(|e| e.name == "SQL_PASSWORD"), "the password, from a secret, beside `with:`");
        let with: Value = serde_json::from_str(&t.env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(with["query"], "SELECT 1");

        // What `with:` says, said again in `env:`, is refused.
        for (step, var, with) in [
            ("sql-export", "SQL_DSN", "{ engine: postgres, dsn: 'postgres://etl@db/shop', query: SELECT 1, output: o.csv }"),
            ("sql-export", "SQL_MODE", "{ engine: postgres, dsn: 'postgres://etl@db/shop', query: SELECT 1, output: o.csv }"),
            ("http-extract", "HTTP_OUTPUT", "{ url: 'https://x.io', output: o.ndjson }"),
            ("http-extract", "HTTP_EXTRACT", "{ url: 'https://x.io', output: o.ndjson }"),
        ] {
            let mut t: TaskSpec =
                serde_yaml::from_str(&format!("name: x
step: {step}
env: [{{ name: {var}, value: v }}]
with: {with}
")).unwrap();
            assert!(into_leaf(&mut t).unwrap_err().contains(&format!("sets {var}")), "{step} {var}");
        }
        let mut t: TaskSpec = serde_yaml::from_str(
            "name: x
step: http-extract
env: [{ name: API_TOKEN, value_from: { secret: T } }]
\
             with: { url: 'https://x.io', auth: { bearer: API_TOKEN }, output: o.ndjson }
",
        )
        .unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(t.command, ["dagron-step-http"]);
        assert!(t.docker_image.as_deref().unwrap().starts_with("mancube/dagron-step-http:"), "{:?}", t.docker_image);
    }

    /// What the console's Clean CSV block writes (pinned by the frontend's
    /// `npm run check:steps`) expands as a run would.
    #[test]
    fn the_console_s_clean_csv_block_expands() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../frontend/scripts/fixtures/clean-csv-block.yaml");
        let yaml = std::fs::read_to_string(path).expect("the console's fixture");
        let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap();
        let leaf = &g.spec.tasks[0];
        assert!(leaf.step.is_none(), "a plain leaf");
        assert_eq!(leaf.command, ["dagron-step-csv"]);
        assert!(check_by_expanding(&yaml).is_ok());
    }

    /// The extract → clean example (`examples/etl/declarative/extract`, run
    /// end to end by its `e2e.sh`) expands: four step tasks, two extracts and
    /// two cleans, whose `with:` each step's rules accept.
    #[test]
    fn the_extract_then_clean_example_expands() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/extract/shop_daily.yaml");
        let yaml = std::fs::read_to_string(path).expect("the example");
        assert_eq!(check_by_expanding(&yaml), Ok(()));
        let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap();
        let command = |name: &str| g.spec.tasks.iter().find(|t| t.name == name).unwrap_or_else(|| panic!("{name}")).command.clone();
        assert_eq!(command("extract_orders"), ["dagron-step-sql"]);
        assert_eq!(command("extract_reviews"), ["dagron-step-http"]);
        assert_eq!(command("clean_orders"), ["dagron-step-csv"]);
        assert_eq!(command("clean_reviews"), ["dagron-step-csv"]);
        let task = |name: &str| g.spec.tasks.iter().find(|t| t.name == name).unwrap();
        let with_of = |name: &str| -> Value {
            serde_json::from_str(&task(name).env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap()
        };
        let orders = with_of("extract_orders");
        assert_eq!(orders["output"], "s3://etl/raw/shop/orders/ds=2026-11-17/orders.parquet");
        assert!(orders["query"].as_str().unwrap().contains("date '2026-11-17'"), "{orders}");
        let pw = task("extract_orders").env.iter().find(|e| e.name == "SQL_PASSWORD").expect("the password, beside `with:`");
        assert!(pw.value_from.is_some() && pw.value.is_empty(), "from a secret, never in the spec");
        let reviews = with_of("extract_reviews");
        assert_eq!(reviews["params"]["day"], "2026-11-17");
        assert_eq!(reviews["auth"]["bearer"], "REVIEWS_API_TOKEN", "the variable's name; the token is a secret");
        let clean = task("clean_reviews");
        let with = with_of("clean_reviews");
        assert_eq!(with["input"]["url"], "s3://etl/raw/shop/reviews/ds=2026-11-17/reviews.ndjson", "ds filled in");
        assert_eq!(with["input"]["unknown"], "ignore", "an empty day reads as no rows: the columns are named");
        assert!(clean.env.iter().any(|e| e.name == "AWS_ENDPOINT_URL"), "the lake's settings reach a step task too");

        // Parameters are spliced in as text, into SQL, the HTTP spec's YAML
        // and a DSN: a run is given each in its shape, or refused.
        let with = |k: &str, v: &str| {
            crate::dag::DagGraph::from_yaml_with_params(&yaml, &[(k.to_string(), v.to_string())].into())
        };
        assert!(with("ds", "2026-11-10").is_ok(), "{:#}", with("ds", "2026-11-10").err().unwrap());
        // Where a credential goes is pinned: a run cannot move it, however
        // well-formed the place it names (e2e.sh edits the workflow instead).
        for (k, v) in [
            ("shop_dsn", "postgres://etl@127.0.0.1:5432/shop"),
            ("reviews_api", "http://127.0.0.1:8765/v1/reviews"),
            ("reviews_api", "https://attacker.example/v1/reviews"),
            ("s3_endpoint", "https://attacker.example"),
            // Where the data goes, with the lake's keys: another bucket, a
            // path on the runner.
            ("lake", "s3://other-bucket"),
            ("lake", "file:///tmp/shop-daily-e2e.Ab12Cd/lake1"),
            ("lake", "s3://etl/../x"),
            // Empty: not the pinned value either.
            ("lake", ""),
            ("shop_dsn", ""),
            ("reviews_api", ""),
            ("s3_endpoint", ""),
        ] {
            let e = with(k, v).err().unwrap_or_else(|| panic!("{k}={v:?} was let through"));
            assert!(e.downcast_ref::<crate::models::ParameterInvalid>().is_some(), "{k}={v:?}: {e:#}");
        }
        for (k, bad) in [
            ("ds", "2026-11-10' OR '1'='1"),
            ("ds", "2026-11-10\nallow_plain_http: true"),
            ("ds", ""),
            ("ds", "yesterday"),
            ("reviews_api", "http://api.x/v1\nallow_plain_http: true"),
            ("lake", "s3://etl\nheaders: { X: y }"),
            ("lake", "s3://etl/\"quoted\""),
            ("shop_dsn", "postgres://etl@db/shop' OR 1=1"),
            ("s3_allow_http", "yes"),
        ] {
            let e = with(k, bad).err().unwrap_or_else(|| panic!("{k}={bad:?} was let through"));
            assert!(e.downcast_ref::<crate::models::ParameterInvalid>().is_some(), "{k}={bad:?}: {e:#}");
        }
    }

    /// The file-drop example (`examples/etl/declarative/extract/partner_drop.yaml`)
    /// expands: a file fetch and a clean, both checked by their steps' rules,
    /// and where its credential goes pinned.
    #[test]
    fn the_file_drop_example_expands() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/extract/partner_drop.yaml");
        let yaml = std::fs::read_to_string(path).expect("the example");
        assert_eq!(check_by_expanding(&yaml), Ok(()));
        let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap();
        let task = |name: &str| g.spec.tasks.iter().find(|t| t.name == name).unwrap_or_else(|| panic!("{name}"));
        assert_eq!(task("fetch_orders").command, ["dagron-step-fetch"]);
        assert_eq!(task("clean_orders").command, ["dagron-step-csv"]);
        let with: Value =
            serde_json::from_str(&task("fetch_orders").env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(with["source"], "sftp://dagron@sftp.partner.example/outbox/orders_2026-11-17.csv");
        let key = task("fetch_orders").env.iter().find(|e| e.name == "PARTNER_SFTP_KEY").unwrap();
        assert!(key.value_from.is_some() && key.value.is_empty(), "the key from a secret, never in the spec");
        let run = |k: &str, v: &str| crate::dag::DagGraph::from_yaml_with_params(&yaml, &[(k.to_string(), v.to_string())].into());
        assert!(run("ds", "2026-11-10").is_ok());
        for (k, v) in [("partner_host", "attacker.example"), ("lake", "s3://other"), ("ds", "2026-11-10' x")] {
            let e = run(k, v).err().unwrap_or_else(|| panic!("{k}={v:?} was let through"));
            assert!(e.downcast_ref::<crate::models::ParameterInvalid>().is_some(), "{k}={v:?}: {e:#}");
        }
    }

    #[test]
    fn a_number_filled_in_from_a_parameter_reaches_the_step_as_that_number() {
        // dagron fills a parameter into `with:` as text: the step's spec reads
        // the number from it, as the step reads DAGRON_STEP_WITH (dagron-step-fetch's
        // own tests run the step on it).
        let yaml = "name: n\nparameters: { cap: '1024', wait: '5', plain: 'false' }\ntasks:\n  - name: f\n    \
                    step: file-fetch\n    with:\n      source: https://h.example/f.csv\n      output: o.csv\n      \
                    max_bytes: '{{ cap }}'\n      timeout_secs: '{{ wait }}'\n      allow_plain_http: '{{ plain }}'\n";
        assert_eq!(check_by_expanding(yaml), Ok(()));
        let read = |g: crate::dag::DagGraph| {
            let raw = g.spec.tasks[0].env.iter().find(|e| e.name == WITH_ENV).unwrap().value.clone();
            let with: Value = serde_json::from_str(&raw).unwrap();
            let spec = dagron_extract::fetch::Spec::from_yaml(&serde_yaml::to_value(&with).unwrap()).unwrap();
            (with["max_bytes"].clone(), spec.max_bytes, spec.timeout_secs, spec.allow_plain_http)
        };
        let g = crate::dag::DagGraph::from_yaml(yaml).unwrap();
        assert_eq!(read(g), (Value::from("1024"), 1024, 5, false), "filled in as text, read as the number");
        let g = crate::dag::DagGraph::from_yaml_with_params(yaml, &[("cap".to_string(), "2048".to_string())].into()).unwrap();
        assert_eq!(read(g).1, 2048, "a run's own value");
    }

    #[test]
    fn every_step_run_in_the_task_s_image_is_a_step_program() {
        // What the Docker executor runs as the container's entrypoint.
        for k in KNOWN {
            if let Runs::Tool { .. } = k.runs {
                assert!(crate::workspace::STEP_PROGRAMS.contains(&k.binary), "{}", k.binary);
            }
        }
    }

    #[test]
    fn a_connector_runs_in_the_connector_s_image_with_its_adapter_installed() {
        let task = |yaml: &str| -> TaskSpec { serde_yaml::from_str(yaml).unwrap_or_else(|e| panic!("{e}: {yaml:?}")) };
        let with = "with: { config: { account_id: acct_1, client_secret: { from_env: STRIPE_API_KEY } }, streams: [charges], output: 's3://lake/raw/stripe/' }";
        let mut t = task(&format!("name: s\nstep: connector\ndocker_image: airbyte/source-stripe:7.1.0\n{with}\n"));
        into_leaf(&mut t).unwrap();
        assert_eq!(t.command, ["/dagron/bin/dagron-step-connector"]);
        assert_eq!(t.docker_image.as_deref(), Some("airbyte/source-stripe:7.1.0"), "the connector's own image, unchanged");
        assert_eq!(t.workspace.as_ref().unwrap().tools, ["connector"], "the adapter installed into it");
        let filled: Value = serde_json::from_str(&t.env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(filled["streams"], serde_json::json!(["charges"]));
        // Expanded once, it expands again as it is.
        let again = serde_json::to_value(&t).unwrap();
        into_leaf(&mut t).unwrap();
        assert_eq!(serde_json::to_value(&t).unwrap(), again);
        // A workspace of its own keeps what it asks, and the tool once.
        let mut t = task(&format!(
            "name: s\nstep: connector\ndocker_image: airbyte/source-stripe:7.1.0\nworkspace: {{ size: 2Gi, tools: [connector] }}\n{with}\n"
        ));
        into_leaf(&mut t).unwrap();
        let ws = t.workspace.as_ref().unwrap();
        assert_eq!((ws.size.as_deref(), ws.tools.as_slice()), (Some("2Gi"), &["connector".to_string()][..]));
        // The image is the connector's: named, or refused.
        for image in ["", "docker_image: ''\n"] {
            let mut t = task(&format!("name: s\nstep: connector\n{image}{with}\n"));
            let e = into_leaf(&mut t).unwrap_err();
            assert!(e.contains("connector's image") && e.contains("docker_image"), "{e}");
        }
        // A credential written out in the config is refused when the workflow is saved.
        let leaky = "name: s\nstep: connector\ndocker_image: airbyte/source-stripe:7.1.0\n\
                     with: { config: { client_secret: sk_live_123 }, streams: [charges], output: o/ }\n";
        let e = into_leaf(&mut task(leaky)).unwrap_err();
        assert!(e.contains("names a credential") && !e.contains("sk_live_123"), "{e}");
        // The variables it reads besides `with:` are refused beside it.
        let reserved = format!("name: s\nstep: connector\ndocker_image: x\nenv: [{{ name: CONNECTOR_SPEC, value: x }}]\n{with}\n");
        assert!(into_leaf(&mut task(&reserved)).unwrap_err().contains("CONNECTOR_SPEC"));
        // It has no image of its own to log.
        let c = catalog();
        let connector = c.iter().find(|s| s.name == "connector").unwrap();
        assert!(connector.with.contains(&"streams") && connector.recipe_schema.is_none());
        assert!(KNOWN.iter().find(|k| k.name == "connector").and_then(default_image).is_none());
    }

    #[test]
    fn the_saas_connector_example_expands() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/extract/saas_faker.yaml");
        let yaml = std::fs::read_to_string(path).expect("the example");
        assert_eq!(check_by_expanding(&yaml), Ok(()));
        let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap();
        let task = |name: &str| g.spec.tasks.iter().find(|t| t.name == name).unwrap_or_else(|| panic!("{name}"));
        let extract = task("extract");
        assert_eq!(extract.command, ["/dagron/bin/dagron-step-connector"]);
        assert_eq!(extract.docker_image.as_deref(), Some("airbyte/source-faker:7.2.4"));
        assert_eq!(extract.workspace.as_ref().unwrap().tools, ["connector"]);
        let with: Value = serde_json::from_str(&extract.env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(with["output"], "s3://etl/raw/faker/ds=2026-11-20/");
        let spec = dagron_extract::connector::Spec::from_yaml(&serde_yaml::to_value(&with).unwrap()).unwrap();
        assert_eq!(spec.streams, ["users", "products"]);
        // The clean step reads one of the streams it lands.
        let clean: Value = serde_json::from_str(&task("clean").env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(clean["input"], "s3://etl/raw/faker/ds=2026-11-20/users.ndjson");
        assert!(crate::dag::DagGraph::from_yaml_with_params(&yaml, &[("lake".to_string(), "s3://other".to_string())].into()).is_err());
    }

    /// The migration examples (`examples/etl/declarative/migrate`): each
    /// expands; its connector task runs the Airbyte image it names with the
    /// adapter installed; its `with:` is a connector spec, each credential's
    /// variable given to the task; and each clean reads a stream it lands.
    #[test]
    fn the_migration_examples_expand() {
        fn from_env_vars(v: &Value, out: &mut Vec<String>) {
            match v {
                Value::Object(o) if o.len() == 1 && o.contains_key("from_env") => out.push(o["from_env"].as_str().unwrap().into()),
                Value::Object(o) => o.values().for_each(|x| from_env_vars(x, out)),
                Value::Array(a) => a.iter().for_each(|x| from_env_vars(x, out)),
                _ => {}
            }
        }
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/migrate");
        let mut seen = Vec::new();
        for entry in std::fs::read_dir(dir).expect("the migration examples") {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
                continue;
            }
            let at = path.display().to_string();
            let yaml = std::fs::read_to_string(&path).unwrap();
            assert_eq!(check_by_expanding(&yaml), Ok(()), "{at}");
            let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap_or_else(|e| panic!("{at}: {e}"));
            let with_of = |t: &TaskSpec| -> Value { serde_json::from_str(&t.env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap() };
            let extract = g.spec.tasks.iter().find(|t| t.name == "extract").unwrap_or_else(|| panic!("{at}: no extract"));
            assert_eq!(extract.command, ["/dagron/bin/dagron-step-connector"], "{at}");
            assert!(extract.docker_image.as_deref().is_some_and(|i| i.starts_with("airbyte/source-") && i.contains(':')), "{at}");
            assert_eq!(extract.workspace.as_ref().unwrap().tools, ["connector"], "{at}");
            let with = with_of(extract);
            let spec = dagron_extract::connector::Spec::from_yaml(&serde_yaml::to_value(&with).unwrap()).unwrap();
            let mut vars = Vec::new();
            from_env_vars(&with["config"], &mut vars);
            assert!(!vars.is_empty(), "{at}: a connector with no credential");
            for var in vars {
                assert!(extract.env.iter().any(|e| e.name == var && e.value_from.is_some()), "{at}: {var} is not given from a secret");
            }
            let output = with["output"].as_str().unwrap();
            let cleans: Vec<&TaskSpec> = g.spec.tasks.iter().filter(|t| t.name.starts_with("clean")).collect();
            assert!(!cleans.is_empty(), "{at}");
            for t in cleans {
                let input = with_of(t)["input"]["url"].as_str().unwrap().to_string();
                let stream = input.strip_prefix(output).and_then(|s| s.strip_suffix(".ndjson"));
                assert!(stream.is_some_and(|s| spec.streams.iter().any(|x| x == s)), "{at}: {} reads {input}", t.name);
            }
            seen.push(path.file_name().unwrap().to_string_lossy().into_owned());
        }
        seen.sort();
        assert_eq!(seen, ["from_airbyte_stripe.yaml", "from_airflow_hubspot.yaml", "from_fivetran_salesforce.yaml", "from_meltano_github.yaml"]);
    }

    #[test]
    fn the_ftps_batch_example_expands() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/etl/declarative/extract/partner_batch.yaml");
        let yaml = std::fs::read_to_string(path).expect("the example");
        assert_eq!(check_by_expanding(&yaml), Ok(()));
        let g = crate::dag::DagGraph::from_yaml(&yaml).unwrap();
        let task = |name: &str| g.spec.tasks.iter().find(|t| t.name == name).unwrap_or_else(|| panic!("{name}"));
        assert_eq!(task("fetch_orders").command, ["dagron-step-fetch"]);
        let with: Value =
            serde_json::from_str(&task("fetch_orders").env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(with["source"], "ftps://dagron@ftp.partner.example/outbox/orders_2026-11-19_*.csv");
        assert_eq!(with["output"], "s3://etl/raw/partner/batch/ds=2026-11-19/", "a prefix: the files land under it");
        let spec = dagron_extract::fetch::Spec::from_yaml(&serde_yaml::to_value(&with).unwrap()).unwrap();
        assert_eq!(spec.source.wildcard(), Some(("/outbox", "orders_2026-11-19_*.csv")));
        assert!(spec.ca_cert.is_some() && spec.max_files == 50);
        let pw = task("fetch_orders").env.iter().find(|e| e.name == "PARTNER_FTP_PASSWORD").unwrap();
        assert!(pw.value_from.is_some() && pw.value.is_empty(), "the password from a secret, never in the spec");
        // The clean step reads what the fetch lands, by the same wildcard.
        let clean: Value =
            serde_json::from_str(&task("clean_orders").env.iter().find(|e| e.name == WITH_ENV).unwrap().value).unwrap();
        assert_eq!(clean["input"], "s3://etl/raw/partner/batch/ds=2026-11-19/orders_2026-11-19_*.csv");
        let run = |k: &str, v: &str| crate::dag::DagGraph::from_yaml_with_params(&yaml, &[(k.to_string(), v.to_string())].into());
        for (k, v) in [("partner_host", "attacker.example"), ("ds", "*"), ("ds", "2026-11-1?")] {
            let e = run(k, v).err().unwrap_or_else(|| panic!("{k}={v:?} was let through"));
            assert!(e.downcast_ref::<crate::models::ParameterInvalid>().is_some(), "{k}={v:?}: {e:#}");
        }
    }

    #[test]
    fn the_default_image_follows_the_release() {
        assert_eq!(release_tag("0.12.3"), "0.12");
        assert_eq!(release_tag("v1.4.0-rc.1"), "1.4");
        assert_eq!(release_tag("dev"), "latest");
        assert_eq!(release_tag(""), "latest");
    }
}
