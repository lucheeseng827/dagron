//! dagron-state — explain and compile a backfill planner's state plan.
//!
//!   dagron-state explain <plan.json>     # markdown + Mermaid, for a PR comment
//!   dagron-state plan    <plan.json>     # the dagron workflow YAML
//!   dagron-state contract                # the wire contract revision this build reads
//!   dagron-state move    <move.json>     # a `freshet move` document → workflow YAML
//!   dagron-state validate [manifest|dir]...       # check deploy-target manifests
//!   dagron-state envelope <manifest> <plan.json>  # a target's manifest + a plan → one envelope
//!   dagron-state verdict  <manifest> <envelope>   # nothing | small | rebuilds, for a `when:`
//!
//! A **target manifest** (`.dagron/state/<target>.yaml`) is the setup half of an
//! envelope — command, env, secret names, ordering, graph — written once per deploy
//! target, so nobody assembles one by hand beside every plan. `validate` checks
//! manifests before any plan exists; `envelope` joins one with the planner's output;
//! `verdict` says whether the result needs a person, under the manifest's
//! `auto_approve`. See `dagron_state::target` and `dagron_state::verdict`.
//!
//! `-` reads the plan from stdin, so it composes with the planner directly:
//!
//!   freshet plan --project ./models --json | dagron-state explain -
//!
//! The input is either a bare planner `PlanResponse` or a full envelope
//! (`{"plan": …, "graph": …, "options": …}`) — the two are told apart by the
//! presence of a `plan` key, so the planner's own output works unwrapped.
//!
//! This binary is **offline**: it never talks to a dagron. Piping the YAML to
//! `POST /api/state/plans/submit` (or to `dagron`'s run submit) is the caller's
//! step, exactly as `dagron-plan` leaves posting the comment to the caller.
//!
//! Exit codes follow `dagron-plan`, which follows `git diff`: `0` success, `1`
//! error. Pass `--exit-code` to also return `2` when the plan is non-empty — the
//! CI gate shape ("this PR rebuilds something, say so").

use std::process::ExitCode;

use dagron_state::compile::{compile, CompileError, CompileOptions, Ordering, PlanEnvelope};
use dagron_state::explain::explain;
use dagron_state::moves::{compile_move, MoveEnvelope, MoveOptions};
use dagron_state::target;
use dagron_state::verdict;
use dagron_state::wire::{PlanResponse, WIRE_CONTRACT_VERSION};

/// Where `validate` looks when it is given nothing: a repository's manifests.
const DEFAULT_MANIFESTS: &str = ".dagron/state";

/// Stand-in command for `explain`, which never renders the command. Only ever
/// used when no `--command` was given and the envelope carried none either.
const PLACEHOLDER_COMMAND: &str = "echo {{ model }}";

const USAGE: &str = "usage:\n  \
    dagron-state explain <plan.json|->\n  \
    dagron-state plan    <plan.json|-> [--command '<shell>']\n  \
    dagron-state contract\n  \
    dagron-state move    <move.json|->   (a bare `freshet move --json`, or {\"move\": …, \"options\": …})\n  \
    dagron-state validate [<manifest.yaml|dir>...]   (default: .dagron/state)\n  \
    dagron-state envelope <manifest.yaml> <plan.json|-> [--commit <sha>] [--repo <host/owner/name>]\n                          \
    [--ci-run <id>] [--restate] [--tag <tag>]... [--env <NAME=value>]...\n  \
    dagron-state verdict  <manifest.yaml> <envelope.json|->   (prints nothing, small or rebuilds)\n\
    \noptions:\n  \
    --command <shell>  per-model argv as `sh -c <shell>`; `{{ model }}`,\n                     \
    `{{ unit }}` and `{{ partitions }}` substitute. `plan` needs this\n                     \
    unless the envelope carries `options.command_template`.\n  \
    --sequential       chain the plan instead of deriving parallel edges\n  \
    --mermaid          print only the Mermaid graph (explain)\n  \
    --json             print the explanation as JSON (explain), or the spec (move)\n  \
    --exit-code        return 2 (not 0) when the plan is non-empty\n  \
    --commit <sha>     (envelope) the commit the plan was made at: its provenance\n  \
    --repo <h/o/n>     (envelope) the repository, `host/owner/name`\n  \
    --ci-run <id>      (envelope) the dagron run that made the plan and holds it\n  \
    --restate          (envelope) the plan is `freshet restate`'s: it never advances state\n  \
    --tag <tag>        (envelope) a further tag for the rebuild run; repeatable.\n                     \
    dagron's tags are [A-Za-z0-9_.-], 1-64 characters\n  \
    --env <NAME=value> (envelope) env for this plan only, e.g. the commit a dbt\n                     \
    command checks out; repeatable. One the manifest sets is refused\n  \
    -h, --help         this help";

fn main() -> ExitCode {
    // `--version`: the release this binary was built for, on one line, and
    // nothing else is done. Every dagron binary answers so. This one links none
    // of their shared crates, so the answer is its own; `dev` is a build no
    // release made.
    const VERSION: &str = match option_env!("APP_VERSION") {
        Some(version) if !version.is_empty() => version,
        _ => "dev",
    };
    let mut asked = std::env::args_os().skip(1);
    if matches!(asked.next(), Some(arg) if arg == "--version" || arg == "-V")
        && asked.next().is_none()
    {
        println!("dagron-state {VERSION}");
        return ExitCode::SUCCESS;
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("dagron-state: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> anyhow::Result<ExitCode> {
    let mut positional: Vec<&str> = Vec::new();
    let mut command: Option<String> = None;
    let (mut sequential, mut mermaid_only, mut as_json, mut exit_code) = (false, false, false, false);
    let (mut tags, mut envs): (Vec<String>, Vec<String>) = (Vec::new(), Vec::new());
    // Where the plan came from (`envelope`): each flag sets one provenance field.
    let mut provenance = dagron_state::compile::Provenance::default();
    let mut provenance_given = false;

    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(ExitCode::SUCCESS);
            }
            "--command" => {
                command = Some(
                    it.next().ok_or_else(|| anyhow::anyhow!("--command needs a value\n{USAGE}"))?.clone(),
                );
            }
            "--tag" => tags.push(
                it.next().ok_or_else(|| anyhow::anyhow!("--tag needs a value\n{USAGE}"))?.clone(),
            ),
            "--env" => envs.push(
                it.next().ok_or_else(|| anyhow::anyhow!("--env needs NAME=value\n{USAGE}"))?.clone(),
            ),
            flag @ ("--commit" | "--repo" | "--ci-run") => {
                let value = it
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("{flag} needs a value\n{USAGE}"))?
                    .clone();
                let field = match flag {
                    "--commit" => &mut provenance.commit,
                    "--repo" => &mut provenance.repo,
                    _ => &mut provenance.ci_run,
                };
                if field.replace(value).is_some() {
                    anyhow::bail!("{flag} given twice: a plan has one\n{USAGE}");
                }
                provenance_given = true;
            }
            "--restate" => {
                provenance.kind = dagron_state::compile::PlanKind::Restate;
                provenance_given = true;
            }
            "--sequential" => sequential = true,
            "--mermaid" => mermaid_only = true,
            "--json" => as_json = true,
            "--exit-code" => exit_code = true,
            // `-` is the stdin sentinel, not a flag. Every other dash-prefixed
            // token is a typo and must error rather than silently becoming a path.
            "-" => positional.push("-"),
            flag if flag.starts_with('-') => anyhow::bail!("unknown flag '{flag}'\n{USAGE}"),
            other => positional.push(other),
        }
    }

    let Some((&subcommand, rest)) = positional.split_first() else {
        anyhow::bail!("missing subcommand\n{USAGE}");
    };

    // A flag a subcommand would ignore is refused rather than ignored: `--tag` on
    // `plan` reads as though the run were tagged, and `--command` on `envelope` as
    // though it overrode the manifest — which is exactly the per-submission drift a
    // manifest exists to end.
    if subcommand != "envelope" && !(tags.is_empty() && envs.is_empty() && !provenance_given) {
        anyhow::bail!(
            "--tag, --env, --commit, --repo, --ci-run and --restate are for `envelope`\n{USAGE}"
        );
    }
    if matches!(subcommand, "envelope" | "validate" | "verdict") {
        let given = [
            ("--command", command.is_some()),
            ("--sequential", sequential),
            ("--mermaid", mermaid_only),
            ("--json", as_json),
            ("--exit-code", exit_code),
        ];
        if let Some((flag, _)) = given.iter().find(|(_, set)| *set) {
            anyhow::bail!(
                "`{subcommand}` takes no {flag}: a target's command and ordering are its \
                 manifest's to say\n{USAGE}"
            );
        }
    }

    match subcommand {
        "validate" => validate(rest),
        "envelope" => {
            let [manifest, plan] = rest else {
                anyhow::bail!("`envelope` takes a manifest and a plan file (or `-`)\n{USAGE}");
            };
            envelope(manifest, plan, &tags, &envs, provenance)
        }
        "verdict" => {
            let [manifest, envelope] = rest else {
                anyhow::bail!("`verdict` takes a manifest and an envelope file (or `-`)\n{USAGE}");
            };
            decide(manifest, envelope)
        }
        "contract" => {
            println!("{WIRE_CONTRACT_VERSION}");
            Ok(ExitCode::SUCCESS)
        }
        "move" => {
            let [path] = rest else {
                anyhow::bail!("`move` takes exactly one move file (or `-`)\n{USAGE}");
            };
            let raw = if *path == "-" {
                std::io::read_to_string(std::io::stdin())?
            } else {
                std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("reading {path}: {e}"))?
            };
            let value: serde_json::Value =
                serde_json::from_str(&raw).map_err(|e| anyhow::anyhow!("{path} is not valid JSON: {e}"))?;
            // An envelope has a `move`; `freshet move --json` itself does not.
            let envelope: MoveEnvelope = if value.get("move").is_some() {
                serde_json::from_value(value).map_err(|e| anyhow::anyhow!("{path} is not a move envelope: {e}"))?
            } else {
                let moved = serde_json::from_value(value)
                    .map_err(|e| anyhow::anyhow!("{path} is not a `freshet move` document: {e}"))?;
                MoveEnvelope { moved, options: MoveOptions::default() }
            };
            let spec = compile_move(&envelope)?;
            // `--json`: the same spec as JSON, for a script that would rather not
            // parse YAML to read the tasks.
            if as_json {
                println!("{}", serde_json::to_string_pretty(&spec)?);
            } else {
                print!("{}", spec.to_yaml()?);
            }
            Ok(ExitCode::SUCCESS)
        }
        "explain" | "plan" => {
            let [path] = rest else {
                anyhow::bail!("`{subcommand}` takes exactly one plan file (or `-`)\n{USAGE}");
            };
            let mut envelope = read_envelope(path, command.as_deref(), sequential)?;

            // A command has to come from somewhere the caller actually chose:
            // the flag, or the envelope's own `command_template`. Only when
            // neither exists do the two subcommands diverge — `plan` emits YAML
            // someone will run, so it refuses to guess; `explain` never renders
            // the command, so a placeholder is harmless and keeps the report
            // readable without a flag.
            if envelope.options.command_template.is_empty() {
                if subcommand == "plan" {
                    anyhow::bail!(
                        "`plan` needs a command: pass --command, or give the envelope an \
                         `options.command_template`\n{USAGE}"
                    );
                }
                envelope.options.command_template =
                    vec!["sh".into(), "-c".into(), PLACEHOLDER_COMMAND.into()];
            }
            emit(subcommand, &envelope, mermaid_only, as_json, exit_code)
        }
        other => anyhow::bail!("unknown subcommand '{other}'\n{USAGE}"),
    }
}

/// `validate`: check each manifest named, or each in a directory named; with no
/// argument, the repository's own (`.dagron/state`). One line per manifest on
/// stdout when it is usable; each problem on stderr. Exit 1 when any manifest has
/// an error — a warning alone does not fail it.
fn validate(paths: &[&str]) -> anyhow::Result<ExitCode> {
    let paths: Vec<&str> = if paths.is_empty() { vec![DEFAULT_MANIFESTS] } else { paths.to_vec() };
    let mut files = Vec::new();
    for path in paths {
        let found = target::manifests_in(std::path::Path::new(path))
            .map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
        if found.is_empty() {
            anyhow::bail!("{path}: no manifest (*.yaml) in it");
        }
        files.extend(found);
    }

    let mut failed = false;
    for file in &files {
        let shown = file.display();
        let loaded = match target::load(file) {
            Ok(loaded) => loaded,
            Err(problems) => {
                failed = true;
                for problem in problems {
                    eprintln!("{shown}: error: {problem}");
                }
                continue;
            }
        };
        for warning in &loaded.findings.warnings {
            eprintln!("{shown}: warning: {warning}");
        }
        if !loaded.findings.is_ok() {
            failed = true;
            for error in &loaded.findings.errors {
                eprintln!("{shown}: error: {error}");
            }
            continue;
        }
        let m = &loaded.manifest;
        let mut about = vec![format!("target {}", m.target), m.contract.clone()];
        about.push(match &loaded.graph {
            Some(graph) => format!("graph of {} models", target::graph_models(graph)),
            None => "no graph".into(),
        });
        if m.needs_sql() {
            about.push("plans need --sql".into());
        }
        about.push(match &m.auto_approve {
            Some(policy) => format!("auto-approves up to {} models", policy.max_models),
            None => "every plan reviewed".into(),
        });
        println!("{shown}: ok ({})", about.join("; "));
    }
    Ok(if failed { ExitCode::FAILURE } else { ExitCode::SUCCESS })
}

/// `envelope`: a target's manifest and the planner's output, joined into one
/// envelope on stdout. Refuses a manifest with an error, and anything `compile`
/// would refuse, so what is uploaded for review is something that can run.
fn envelope(
    manifest: &str,
    plan: &str,
    tags: &[String],
    envs: &[String],
    provenance: dagron_state::compile::Provenance,
) -> anyhow::Result<ExitCode> {
    let loaded = usable_manifest(manifest)?;
    let env = envs
        .iter()
        .map(|pair| {
            pair.split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .ok_or_else(|| anyhow::anyhow!("--env `{pair}` is not NAME=value"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let raw = if plan == "-" {
        std::io::read_to_string(std::io::stdin())?
    } else {
        std::fs::read_to_string(plan).map_err(|e| anyhow::anyhow!("reading {plan}: {e}"))?
    };
    let value: serde_json::Value =
        serde_json::from_str(&raw).map_err(|e| anyhow::anyhow!("{plan} is not valid JSON: {e}"))?;

    let out = target::assemble(&loaded.manifest, loaded.graph.as_ref(), value, tags, &env, provenance)
        .map_err(|e| anyhow::anyhow!("{plan}: {e}"))?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(ExitCode::SUCCESS)
}

/// A manifest `envelope` or `verdict` can act on: read, its warnings said, and
/// refused when it has an error.
fn usable_manifest(manifest: &str) -> anyhow::Result<target::Loaded> {
    let loaded = target::load(std::path::Path::new(manifest))
        .map_err(|problems| anyhow::anyhow!("{manifest}: {}", problems.join("\n")))?;
    for warning in &loaded.findings.warnings {
        eprintln!("{manifest}: warning: {warning}");
    }
    if !loaded.findings.is_ok() {
        anyhow::bail!(
            "{manifest} has {} error(s) — `dagron-state validate {manifest}` lists them:\n{}",
            loaded.findings.errors.len(),
            loaded.findings.errors.join("\n")
        );
    }
    Ok(loaded)
}

/// `verdict`: whether an envelope needs a person, under its target's
/// `auto_approve` — `nothing`, `small` or `rebuilds`, alone on stdout, for a
/// pipeline's `when:`. Each reason goes to stderr, for the job's log.
///
/// It takes the envelope `envelope` made, not a bare plan: the policy is a
/// target's, and the envelope is what says which target it is for.
fn decide(manifest: &str, path: &str) -> anyhow::Result<ExitCode> {
    let loaded = usable_manifest(manifest)?;
    let raw = if path == "-" {
        std::io::read_to_string(std::io::stdin())?
    } else {
        std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("reading {path}: {e}"))?
    };
    let value: serde_json::Value =
        serde_json::from_str(&raw).map_err(|e| anyhow::anyhow!("{path} is not valid JSON: {e}"))?;
    if value.get("plan").is_none() {
        anyhow::bail!(
            "{path} is a bare plan: `verdict` takes the envelope `dagron-state envelope` made \
             from it, which says the target whose policy applies"
        );
    }
    let envelope: PlanEnvelope = serde_json::from_value(value)
        .map_err(|e| anyhow::anyhow!("{path} is not a plan envelope: {e}"))?;
    let decision = verdict::decide(&loaded.manifest, &envelope)
        .map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
    let word = decision.verdict.as_str();
    for reason in &decision.reasons {
        eprintln!("{word}: {reason}");
    }
    println!("{word}");
    Ok(ExitCode::SUCCESS)
}

/// Read the plan, accepting either a bare `PlanResponse` or a full envelope.
///
/// `command` is `None` when the flag was not given. It stays an `Option` all the
/// way down on purpose: collapsing "absent" into a placeholder string made the
/// override test a string comparison, so passing `--command` with *exactly* the
/// placeholder text against an envelope that carried its own `command_template`
/// silently compiled the envelope's command instead of the one the user typed.
fn read_envelope(
    path: &str,
    command: Option<&str>,
    sequential: bool,
) -> anyhow::Result<PlanEnvelope> {
    let raw = if path == "-" {
        std::io::read_to_string(std::io::stdin())?
    } else {
        std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("reading {path}: {e}"))?
    };

    let value: serde_json::Value = serde_json::from_str(&raw)
        .map_err(|e| anyhow::anyhow!("{path} is not valid JSON: {e}"))?;

    // An envelope has a `plan`; the planner's own `--json` output does not. This
    // is what lets `freshet plan --json | dagron-state explain -` work unwrapped.
    let mut envelope: PlanEnvelope = if value.get("plan").is_some() {
        serde_json::from_value(value).map_err(|e| anyhow::anyhow!("{path} is not a plan envelope: {e}"))?
    } else {
        let plan: PlanResponse = serde_json::from_value(value)
            .map_err(|e| anyhow::anyhow!("{path} is not a planner PlanResponse: {e}"))?;
        PlanEnvelope { provenance: None, plan, graph: None, options: CompileOptions::default() }
    };

    // CLI flags win over whatever the envelope carried: the person typing the
    // command is more current than the file they are pointing at. Presence of the
    // flag decides — never the value, which can legitimately equal the fallback.
    // With no flag the envelope's own command stands untouched; supplying the
    // fallback is the caller's decision, made after this returns.
    if let Some(c) = command {
        envelope.options.command_template = vec!["sh".into(), "-c".into(), c.to_string()];
    }
    if sequential {
        envelope.options.ordering = Ordering::Sequential;
    }
    Ok(envelope)
}

fn emit(
    subcommand: &str,
    envelope: &PlanEnvelope,
    mermaid_only: bool,
    as_json: bool,
    exit_code: bool,
) -> anyhow::Result<ExitCode> {
    let spec = match compile(envelope) {
        Ok(spec) => spec,
        // "Nothing to rebuild" is a successful outcome, not a failure — a CI gate
        // that treated it as an error would fail every no-op commit.
        Err(CompileError::EmptyPlan) => {
            println!("No models to rebuild.");
            return Ok(ExitCode::SUCCESS);
        }
        Err(e) => anyhow::bail!(e),
    };

    match subcommand {
        "plan" => print!("{}", spec.to_yaml()?),
        _ => {
            let ex = explain(envelope, &spec);
            if mermaid_only {
                print!("{}", ex.mermaid);
            } else if as_json {
                println!("{}", serde_json::to_string_pretty(&ex)?);
            } else {
                print!("{}", ex.markdown);
            }
        }
    }

    Ok(if exit_code { ExitCode::from(2) } else { ExitCode::SUCCESS })
}
