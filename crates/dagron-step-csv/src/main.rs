//! dagron-step-csv: the task-image contract.
//!
//!   CSV_INPUT        what to clean: a path, or an object-store URL (s3://,
//!                    gs://, az://, file://). Its format is its suffix's (.csv,
//!                    .tsv, .ndjson / .jsonl, .parquet; .gz or .zst after it
//!                    compressed), CSV for any other
//!   CSV_INPUT_FORMAT csv, tsv, ndjson or parquet, whatever the suffix says
//!   CSV_INPUT_OPTIONS
//!                    a YAML mapping: CSV `delimiter`, `header`, `columns`,
//!                    `encoding`; JSON lines `columns`, `unknown`, `sample`
//!   CSV_OUTPUT       where to write, in the same formats (+ _FORMAT, _OPTIONS:
//!                    CSV `delimiter`, Parquet `row_group_rows`): a path
//!                    (written beside it and renamed into place) or a URL (a
//!                    multipart upload, completed only once every row is
//!                    written). A failed run never leaves a file
//!   CSV_RECIPE       the recipe, YAML (the dagron-recipe crate), or CSV_RECIPE_FILE naming
//!                    a file. Its `on_invalid:` says what a value that does not
//!                    cast does: drop its row (default) or fail the task (exit 3)
//!
//!   CSV_REJECTS      optional: where every dropped row goes, as it was read,
//!                    with the step that dropped it and why, in its suffix's
//!                    format. Written like the output: whole, or not at all
//!
//!   DAGRON_STEP_WITH all of them at once, as a `step: csv-clean` task's `with:`
//!                    reaches it: JSON `{input, output, recipe, rejects?}`, the
//!                    recipe as structure or as text, each location a string or
//!                    `{ url, format, …options }`. Set by dagron; the CSV_
//!                    variables are then refused, so a task is configured one way
//!
//!   --check          parse the recipe; with CSV_INPUT set, also compile it
//!                    against the header. Reads no rows. For CI.
//!   --version        the release this binary was built for
//!
//! For the person writing a recipe (see `dagron-step-csv help`): `init` drafts
//! one from a sample, `preview` shows what each step drops, and `test` holds
//! each pipeline's recipe to its expected output.
//!
//! stdout: one JSON line of row counts (bounded, so it is safe for the engine's
//! output column); the step-by-step counts go to the run's artifacts as
//! `csv-stats.json` (stats.rs). Exit: 0 ok · 1 I/O · 2 recipe or config ·
//! 3 data · 128 + signal when stopped (143 for SIGTERM), with no output left.
use dagron_step_csv::commands;
use dagron_step_csv::engine;
use dagron_step_csv::formats::{self, InputSpec, OutputSpec, RowSink};
use dagron_step_csv::io::Io;
use dagron_step_csv::spec;
use dagron_step_csv::stats;
use std::process::ExitCode;
use std::time::Instant;

const NAME: &str = "dagron-step-csv";

fn fail(code: u8, msg: impl std::fmt::Display) -> ExitCode {
    eprintln!("{NAME}: {msg}");
    ExitCode::from(code)
}

fn recipe_text() -> Result<String, String> {
    match (std::env::var("CSV_RECIPE").ok(), std::env::var("CSV_RECIPE_FILE").ok()) {
        (Some(_), Some(_)) => Err("set CSV_RECIPE or CSV_RECIPE_FILE, not both".into()),
        (Some(t), None) => Ok(t),
        (None, Some(p)) => std::fs::read_to_string(&p).map_err(|e| format!("CSV_RECIPE_FILE {p}: {e}")),
        (None, None) => Err("CSV_RECIPE (or CSV_RECIPE_FILE) is required".into()),
    }
}

/// Where the task's configuration came from, for its messages: the names the
/// author wrote, `with.input` or `CSV_INPUT`.
struct Names {
    input: &'static str,
    output: &'static str,
    recipe: &'static str,
    rejects: &'static str,
}

const ENV_NAMES: Names = Names { input: "CSV_INPUT", output: "CSV_OUTPUT", recipe: "CSV_RECIPE", rejects: "CSV_REJECTS" };
const WITH_NAMES: Names =
    Names { input: "with.input", output: "with.output", recipe: "with.recipe", rejects: "with.rejects" };

/// The task's configuration, from either source.
struct Config {
    names: Names,
    input: Option<InputSpec>,
    output: Option<OutputSpec>,
    rejects: Option<OutputSpec>,
    recipe: spec::Recipe,
}

/// `DAGRON_STEP_WITH`: a `step: csv-clean` task's `with:`, as JSON.
fn step_with() -> Result<Option<Config>, String> {
    let Some(raw) = std::env::var("DAGRON_STEP_WITH").ok().filter(|v| !v.trim().is_empty()) else {
        return Ok(None);
    };
    // The list dagron refuses beside `with:` too, when the workflow is saved.
    for k in spec::contract::ENV {
        if std::env::var_os(k).is_some() {
            return Err(format!("DAGRON_STEP_WITH and {k} are both set: a step task is configured by its `with:` alone"));
        }
    }
    let with: serde_json::Value =
        serde_json::from_str(&raw).map_err(|e| format!("DAGRON_STEP_WITH is not JSON: {e}"))?;
    let none = serde_json::Value::Null;
    let input = InputSpec::from_with(with.get("input").unwrap_or(&none), "with.input")?;
    let output = OutputSpec::from_with(with.get("output").unwrap_or(&none), "with.output")?;
    let recipe = match with.get("recipe") {
        Some(serde_json::Value::String(text)) => spec::parse(text),
        Some(v @ (serde_json::Value::Object(_) | serde_json::Value::Array(_))) => {
            let yaml = serde_yaml::to_value(v).map_err(|e| format!("with.recipe: {e}"))?;
            spec::parse_value(yaml)
        }
        _ => return Err("with.recipe is required".into()),
    }
    .map_err(|e| format!("with.recipe {e}"))?;
    // Empty is none: what a template passes for a `rejects` it was not given.
    let rejects = match with.get("rejects") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) if s.trim().is_empty() => None,
        Some(v) => Some(OutputSpec::from_with(v, "with.rejects")?),
    };
    Ok(Some(Config { names: WITH_NAMES, input: Some(input), output: Some(output), rejects, recipe }))
}

/// The CSV_ variables: a location, its format, its options.
fn from_env(recipe: spec::Recipe) -> Result<Config, String> {
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
    let opts = |k: &str| -> Result<Option<serde_yaml::Value>, String> {
        env(k).map(|t| serde_yaml::from_str(&t).map_err(|e| format!("{k} is not YAML: {e}"))).transpose()
    };
    let input = match env("CSV_INPUT") {
        Some(loc) => Some(InputSpec::new(&loc, env("CSV_INPUT_FORMAT").as_deref(), opts("CSV_INPUT_OPTIONS")?.as_ref(), "CSV_INPUT")?),
        None => None,
    };
    let output = match env("CSV_OUTPUT") {
        Some(loc) => {
            Some(OutputSpec::new(&loc, env("CSV_OUTPUT_FORMAT").as_deref(), opts("CSV_OUTPUT_OPTIONS")?.as_ref(), "CSV_OUTPUT")?)
        }
        None => None,
    };
    let rejects = env("CSV_REJECTS").map(|loc| OutputSpec::new(&loc, None, None, "CSV_REJECTS")).transpose()?;
    Ok(Config { names: ENV_NAMES, input, output, rejects, recipe })
}

fn stop_code(sig: i32) -> u8 {
    // The shell's convention for death by signal, so a stop reads the same to
    // the engine whether or not the handler ran.
    u8::try_from(128 + sig).unwrap_or(143)
}

fn main() -> ExitCode {
    let started = Instant::now();
    if dagron_logging::version_requested(NAME) {
        return ExitCode::SUCCESS;
    }
    dagron_step_csv::stop::install();
    formats::set_created_by(dagron_logging::version_line(NAME));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let check = match args.first().map(String::as_str) {
        None => false,
        Some("--check") => true,
        Some("init") => return commands::init(&args[1..]),
        Some("preview") => return commands::preview(&args[1..]),
        Some("test") => return commands::test(&args[1..]),
        Some("schema") => {
            println!("{}", dagron_step_csv::spec::SCHEMA);
            return ExitCode::SUCCESS;
        }
        Some("help" | "--help" | "-h") => {
            println!("{}", commands::USAGE);
            return ExitCode::SUCCESS;
        }
        Some(other) => return fail(2, format!("unknown argument {other:?}\n{}", commands::USAGE)),
    };

    let config = match step_with() {
        Err(e) => return fail(2, e),
        Ok(Some(c)) => Ok(c),
        Ok(None) => match recipe_text().and_then(|t| spec::parse(&t).map_err(|e| format!("CSV_RECIPE {e}"))) {
            Ok(recipe) => from_env(recipe),
            Err(e) => Err(e),
        },
    };
    let Config { names, input, output, rejects, recipe } = match config {
        Ok(c) => c,
        Err(e) => return fail(2, e),
    };
    let mut io = Io::default();

    if check {
        let Some(spec) = input else {
            println!("ok: {} steps (syntax only; no CSV_INPUT to compile against)", recipe.steps.len());
            return ExitCode::SUCCESS;
        };
        let src = match formats::open(&mut io, &spec) {
            Ok(r) => r,
            Err(e) => return fail(1, format!("{} {e}", names.input)),
        };
        if let Err(e) = engine::compile(src.header(), &recipe) {
            return fail(2, format!("{} {e}", names.recipe));
        }
        println!("ok: {} steps, compiled against {}", recipe.steps.len(), spec.loc);
        return ExitCode::SUCCESS;
    }

    let (Some(input), Some(output)) = (input, output) else {
        return fail(2, "CSV_INPUT and CSV_OUTPUT are required");
    };
    let mut src = match formats::open(&mut io, &input) {
        Ok(r) => r,
        Err(e) => return fail(1, format!("{} {e}", names.input)),
    };
    let header = src.header().to_vec();
    // Compiled before a single row is read: a recipe naming a column the file
    // does not have fails here, in milliseconds, whatever the file's size.
    let plan = match engine::compile(&header, &recipe) {
        Ok(p) => p,
        Err(e) => return fail(2, format!("{} {e}", names.recipe)),
    };
    if rejects.as_ref().is_some_and(|r| dagron_step_csv::io::same_place(&r.loc, &output.loc)) {
        return fail(2, format!("{} is the output, {}: the dropped rows need a place of their own", names.rejects, output.loc));
    }
    if rejects.is_some() {
        if let Some(c) = engine::REJECT_COLUMNS.iter().find(|c| header.iter().any(|h| h == *c)) {
            return fail(2, format!("{}: the input already has a column {c:?}, which a rejects file adds", names.rejects));
        }
    }

    // From here every way out that does not commit drops the outputs, and a
    // dropped output is aborted: a failed run leaves neither file.
    let mut out = match formats::create(&mut io, &output) {
        Ok(o) => o,
        Err(e) => return fail(1, format!("{} {e}", names.output)),
    };
    let mut rej = match rejects.as_ref().map(|r| formats::create(&mut io, r)).transpose() {
        Ok(r) => r,
        Err(e) => return fail(1, format!("{} {e}", names.rejects)),
    };
    let result = engine::run_with_rejects(&plan, src.as_mut(), out.as_mut(), rej.as_mut().map(|r| r.as_mut() as &mut dyn RowSink));
    let stats = match result {
        Ok(s) => s,
        Err(e) => {
            let code = match e {
                engine::RunError::Invalid { .. } => 3,
                engine::RunError::Stopped(sig) => stop_code(sig),
                engine::RunError::Read(_) | engine::RunError::Write(_) => 1,
            };
            return fail(code, format!("{}: {e}; no output written", input.loc));
        }
    };
    let sink = match out.finish() {
        Ok(s) => s,
        Err(e) => return fail(1, format!("{} {}: {e}; no output written", names.output, output.loc)),
    };
    let rejects_sink = match rej.map(|r| r.finish()).transpose() {
        Ok(r) => r,
        Err(e) => return fail(1, format!("{} {e}; no output written", names.rejects)),
    };
    // A stop that arrives after the last row and before the upload completes
    // still wins: the output is abandoned, not published.
    if let Some(sig) = dagron_step_csv::stop::requested() {
        return fail(stop_code(sig), "stopped before the output was published; no output written");
    }
    // The output first: it is the work. A rejects file that then fails to
    // publish fails the task, saying the output is in place.
    if let Err(e) = sink.commit() {
        return fail(1, format!("{} {e}", names.output));
    }
    if let Some(r) = rejects_sink {
        if let Err(e) = r.commit() {
            return fail(1, format!("{} {e} (the output is in place; the rejects file is not)", names.rejects));
        }
    }

    let elapsed = started.elapsed().as_millis();
    let doc = stats::document(&recipe, &stats, &input.loc, &output.loc, rejects.as_ref().map(|r| r.loc.as_str()), elapsed);
    match stats::publish(&doc, &mut io) {
        Ok(stats::Published::Api(url)) => eprintln!("{NAME}: step counts kept as {url}"),
        Ok(stats::Published::Dir(path)) => eprintln!("{NAME}: step counts kept as {}", path.display()),
        Ok(stats::Published::Nowhere) => {}
        Err(e) => eprintln!("{NAME}: warning: {} not kept: {e}", stats::NAME),
    }
    println!("{}", stats.to_json(elapsed));
    ExitCode::SUCCESS
}
