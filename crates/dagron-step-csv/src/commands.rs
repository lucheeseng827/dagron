//! The author's subcommands: `init`, `preview` and `test`. The task itself
//! (no subcommand) is in `main.rs`; these are for writing and keeping a recipe.

use crate::engine::{self, Stats};
use crate::formats::{self, CsvSink, InputSpec, RowSink, RowSource};
use crate::io::Io;
use crate::spec::{self, Recipe};
use crate::workflow;
use std::collections::HashSet;
use std::io::{self, Write};

use std::path::{Path, PathBuf};
use std::process::ExitCode;

pub const USAGE: &str = "\
usage:
  dagron-step-csv                     clean CSV_INPUT into CSV_OUTPUT with CSV_RECIPE (the task)
  dagron-step-csv --check             check CSV_RECIPE, against CSV_INPUT's header if set
  dagron-step-csv init --sample FILE|URL [--rows N]
                                      draft a recipe from a sample (stdout)
  dagron-step-csv preview [--workflow FILE [--task NAME]] [--input FILE|URL] [--rows N]
                                      what each step drops, and the first rows out
  dagron-step-csv test [--update] [PIPELINE.yaml ...]
                                      run each pipeline's recipe on samples/<name>/input.csv
                                      and compare with samples/<name>/expected.csv (and the
                                      dropped rows with samples/<name>/rejects.csv, the output's
                                      types with samples/<name>/expected.schema, where there are)
  dagron-step-csv schema              the recipe's JSON Schema, for an editor (stdout)
  dagron-step-csv --version";

fn fail(code: u8, msg: impl std::fmt::Display) -> ExitCode {
    eprintln!("dagron-step-csv: {msg}");
    ExitCode::from(code)
}

/// `--name value` pairs and bare flags, in any order.
struct Args {
    pairs: Vec<(String, String)>,
    flags: Vec<String>,
    rest: Vec<String>,
}

impl Args {
    fn parse(args: &[String], with_value: &[&str], flags: &[&str]) -> Result<Args, String> {
        let mut out = Args { pairs: vec![], flags: vec![], rest: vec![] };
        let mut it = args.iter();
        while let Some(a) = it.next() {
            if with_value.contains(&a.as_str()) {
                let v = it.next().ok_or_else(|| format!("{a} needs a value"))?;
                out.pairs.push((a.clone(), v.clone()));
            } else if flags.contains(&a.as_str()) {
                out.flags.push(a.clone());
            } else if a.starts_with("--") {
                return Err(format!("unknown option {a:?}\n{USAGE}"));
            } else {
                out.rest.push(a.clone());
            }
        }
        Ok(out)
    }
    fn get(&self, name: &str) -> Option<&str> {
        self.pairs.iter().rev().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }
    fn has(&self, name: &str) -> bool {
        self.flags.iter().any(|f| f == name)
    }
    fn rows(&self, default: usize) -> Result<usize, String> {
        self.get("--rows").map_or(Ok(default), |v| v.parse().map_err(|_| format!("--rows {v:?} is not a number")))
    }
}

/// A path or an object-store URL, as the task itself reads them, in the
/// format its name says (`.csv`, `.tsv`, `.ndjson`, `.parquet`, `.gz`, …).
fn source(io: &mut Io, loc: &str) -> Result<Box<dyn RowSource>, String> {
    formats::open(io, &InputSpec::new(loc, None, None, loc)?)
}

/// Run a recipe over a file into any writer, as the task would.
fn run_into<W: Write>(recipe: &Recipe, input: &str, out: W) -> Result<Stats, String> {
    run_with_rejects_into(recipe, input, out, None)
}

/// [`run_into`], the dropped rows also written to `rejects` as the task's
/// rejects file has them.
fn run_with_rejects_into<W: Write>(
    recipe: &Recipe,
    input: &str,
    out: W,
    rejects: Option<&mut Vec<u8>>,
) -> Result<Stats, String> {
    run_typed_into(recipe, input, out, rejects).map(|(s, _)| s)
}

/// [`run_with_rejects_into`], and the output's columns with their types: what
/// a typed format (Parquet, JSON lines) writes, which `expected.schema` holds.
fn run_typed_into<W: Write>(
    recipe: &Recipe,
    input: &str,
    out: W,
    rejects: Option<&mut Vec<u8>>,
) -> Result<(Stats, Vec<formats::Column>), String> {
    let mut src = source(&mut Io::default(), input)?;
    let plan = engine::compile(src.header(), recipe).map_err(|e| format!("recipe {e}"))?;
    let mut wr = CsvSink::new(out, b',');
    let mut rw = rejects.map(|r| CsvSink::new(r, b','));
    let stats = engine::run_with_rejects(&plan, src.as_mut(), &mut wr, rw.as_mut().map(|r| r as &mut dyn RowSink))
        .map_err(|e| format!("{input}: {e}"))?;
    Ok((stats, plan.output_columns()))
}

/// The columns and their types, one per line, as `expected.schema` keeps them:
/// `amount: decimal(2)`, `email: text`.
fn schema_text(columns: &[formats::Column]) -> String {
    columns
        .iter()
        .map(|c| format!("{}: {}\n", c.name, c.ty.map(|t| t.to_string()).unwrap_or_else(|| "text".into())))
        .collect()
}

/// A sample's input: `input.csv`, or `input.` in another format
/// (`input.ndjson`, `input.parquet`, `input.csv.gz`, …).
fn sample_input(dir: &Path) -> Option<PathBuf> {
    let csv = dir.join("input.csv");
    if csv.is_file() {
        return Some(csv);
    }
    let mut found: Vec<PathBuf> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("input.")))
        .collect();
    found.sort();
    found.into_iter().next()
}

// ── init ─────────────────────────────────────────────────────────────────────

pub fn init(args: &[String]) -> ExitCode {
    let a = match Args::parse(args, &["--sample", "--rows"], &[]) {
        Ok(a) => a,
        Err(e) => return fail(2, e),
    };
    let Some(sample) = a.get("--sample") else { return fail(2, format!("init needs --sample FILE\n{USAGE}")) };
    let limit = match a.rows(1000) {
        Ok(n) => n,
        Err(e) => return fail(2, e),
    };
    let mut src = match source(&mut Io::default(), sample) {
        Ok(r) => r,
        Err(e) => return fail(1, e),
    };
    let mut rows = Vec::new();
    let mut rec = csv::StringRecord::new();
    while rows.len() < limit {
        match src.read(&mut rec) {
            Ok(true) => rows.push(rec.iter().map(String::from).collect::<Vec<_>>()),
            Ok(false) => break,
            Err(e) => return fail(1, e),
        }
    }
    print!("{}", crate::infer::draft(src.header(), &rows, sample));
    ExitCode::SUCCESS
}

// ── preview ──────────────────────────────────────────────────────────────────

/// Keeps the first `records` CSV records written to it (quote-aware, so a
/// field with a newline in it is one record) and discards the rest.
struct Head {
    buf: Vec<u8>,
    records: usize,
    in_quotes: bool,
}

impl Write for Head {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        for &b in data {
            if self.records == 0 {
                break;
            }
            self.buf.push(b);
            match b {
                b'"' => self.in_quotes = !self.in_quotes,
                b'\n' if !self.in_quotes => self.records -= 1,
                _ => {}
            }
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The recipe a `preview` or `test` names: from a workflow file (one of its
/// tasks), else from CSV_RECIPE / CSV_RECIPE_FILE.
fn recipe_for(workflow_file: Option<&str>, task: Option<&str>) -> Result<(String, String), String> {
    if let Some(wf) = workflow_file {
        let text = std::fs::read_to_string(wf).map_err(|e| format!("{wf}: {e}"))?;
        let found = workflow::recipes(&text).map_err(|e| format!("{wf} {e}"))?;
        let chosen = match (task, found.len()) {
            (_, 0) => return Err(format!("{wf} has no task with a recipe (CSV_RECIPE, or a `recipe` argument)")),
            (Some(t), _) => found.into_iter().find(|f| f.task == t).ok_or_else(|| format!("{wf} has no recipe task {t:?}"))?,
            (None, 1) => found.into_iter().next().expect("one"),
            (None, _) => {
                let names: Vec<String> = found.iter().map(|f| f.task.clone()).collect();
                return Err(format!("{wf} has recipes in {}; pick one with --task", names.join(", ")));
            }
        };
        if !chosen.unfilled.is_empty() {
            return Err(format!(
                "{wf}: the recipe uses {}, which no parameter of the workflow fills",
                chosen.unfilled.iter().map(|u| format!("{{{{ {u} }}}}")).collect::<Vec<_>>().join(", ")
            ));
        }
        return Ok((chosen.recipe, format!("{wf} ({})", chosen.task)));
    }
    match (std::env::var("CSV_RECIPE").ok(), std::env::var("CSV_RECIPE_FILE").ok()) {
        (Some(t), None) => Ok((t, "CSV_RECIPE".into())),
        (None, Some(p)) => std::fs::read_to_string(&p).map(|t| (t, p.clone())).map_err(|e| format!("{p}: {e}")),
        (Some(_), Some(_)) => Err("set CSV_RECIPE or CSV_RECIPE_FILE, not both".into()),
        (None, None) => Err("no recipe: pass --workflow FILE, or set CSV_RECIPE or CSV_RECIPE_FILE".into()),
    }
}

pub fn preview(args: &[String]) -> ExitCode {
    let a = match Args::parse(args, &["--workflow", "--task", "--input", "--rows"], &[]) {
        Ok(a) => a,
        Err(e) => return fail(2, e),
    };
    let (text, from) = match recipe_for(a.get("--workflow"), a.get("--task")) {
        Ok(r) => r,
        Err(e) => return fail(2, e),
    };
    let recipe = match spec::parse(&text) {
        Ok(r) => r,
        Err(e) => return fail(2, format!("{from}: {e}")),
    };
    let input = match a.get("--input").map(String::from).or_else(|| std::env::var("CSV_INPUT").ok()) {
        Some(i) => i,
        None => return fail(2, "no input: pass --input FILE, or set CSV_INPUT"),
    };
    let rows = match a.rows(10) {
        Ok(n) => n,
        Err(e) => return fail(2, e),
    };
    let mut head = Head { buf: Vec::new(), records: rows + 1, in_quotes: false };
    let stats = match run_into(&recipe, &input, &mut head) {
        Ok(s) => s,
        Err(e) => return fail(if e.starts_with("recipe ") { 2 } else { 1 }, e),
    };

    let mut out = String::new();
    out.push_str(&format!("{} steps from {from}, on {input}\n\n", recipe.steps.len()));
    out.push_str(&format!("{:>5}  {:<38} {:>10} {:>9}\n", "step", "does", "rows in", "dropped"));
    for line in &recipe.steps {
        let mut does = line.step.describe();
        if does.chars().count() > 38 {
            does = does.chars().take(37).collect::<String>() + "…";
        }
        match stats.per_step.iter().find(|c| c.step == line.no) {
            Some(c) => out.push_str(&format!("{:>5}  {does:<38} {:>10} {:>9}\n", line.no, c.reached, c.dropped)),
            None => out.push_str(&format!("{:>5}  {does:<38} {:>10} {:>9}\n", line.no, "–", "–")),
        }
    }
    out.push_str(&format!(
        "\n{} rows in, {} out (dropped: {} by filters, {} by casts, {} as duplicates)\n",
        stats.rows_in, stats.rows_out, stats.dropped_filter, stats.dropped_cast, stats.dropped_dedupe
    ));
    out.push_str(&format!("\nfirst {} rows out:\n", rows.min(stats.rows_out as usize)));
    out.push_str(&String::from_utf8_lossy(&head.buf));
    print!("{out}");
    ExitCode::SUCCESS
}

// ── test ─────────────────────────────────────────────────────────────────────

/// What differs between two outputs, as a person reads it: the rows only one
/// side has (order kept), or, when both have the same rows, where the order
/// first differs.
fn difference(expected: &str, actual: &str) -> Vec<String> {
    let (e, a): (Vec<&str>, Vec<&str>) = (expected.lines().collect(), actual.lines().collect());
    let (es, as_): (HashSet<&str>, HashSet<&str>) = (e.iter().copied().collect(), a.iter().copied().collect());
    let mut out: Vec<String> = Vec::new();
    let missing: Vec<&&str> = e.iter().filter(|l| !as_.contains(**l)).collect();
    let extra: Vec<&&str> = a.iter().filter(|l| !es.contains(**l)).collect();
    for l in missing.iter().take(10) {
        out.push(format!("- {l}"));
    }
    if missing.len() > 10 {
        out.push(format!("- … and {} more expected rows missing", missing.len() - 10));
    }
    for l in extra.iter().take(10) {
        out.push(format!("+ {l}"));
    }
    if extra.len() > 10 {
        out.push(format!("+ … and {} more rows not expected", extra.len() - 10));
    }
    if out.is_empty() {
        let at = e.iter().zip(&a).position(|(x, y)| x != y).map(|i| i + 1).unwrap_or(e.len().min(a.len()) + 1);
        out.push(format!("the same rows in a different order (or count): first difference at line {at}"));
    }
    out
}

/// One pipeline file and the sample directory each of its recipes is held to.
fn cases(pipeline: &Path) -> Result<Vec<(String, String, PathBuf)>, String> {
    let text = std::fs::read_to_string(pipeline).map_err(|e| e.to_string())?;
    let found = workflow::recipes(&text)?;
    let stem = pipeline.file_stem().and_then(|s| s.to_str()).unwrap_or("pipeline");
    let base = pipeline.parent().and_then(Path::parent).unwrap_or(Path::new(".")).join("samples").join(stem);
    let many = found.len() > 1;
    let mut out = Vec::new();
    for f in found {
        if !f.unfilled.is_empty() {
            return Err(format!(
                "the recipe of task {:?} uses {}, which no parameter of the workflow fills",
                f.task,
                f.unfilled.iter().map(|u| format!("{{{{ {u} }}}}")).collect::<Vec<_>>().join(", ")
            ));
        }
        let dir = if many { base.join(&f.task) } else { base.clone() };
        out.push((f.task, f.recipe, dir));
    }
    Ok(out)
}

pub fn test(args: &[String]) -> ExitCode {
    let a = match Args::parse(args, &[], &["--update"]) {
        Ok(a) => a,
        Err(e) => return fail(2, e),
    };
    let update = a.has("--update");
    let mut pipelines: Vec<PathBuf> = a.rest.iter().map(PathBuf::from).collect();
    if pipelines.is_empty() {
        let Ok(dir) = std::fs::read_dir("pipelines") else {
            return fail(2, "no pipelines/ here: run from the directory that holds pipelines/ and samples/, or name the files");
        };
        pipelines = dir
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| matches!(p.extension().and_then(|x| x.to_str()), Some("yaml" | "yml")))
            .collect();
        pipelines.sort();
    }

    let (mut passed, mut failed, mut skipped) = (0, 0, 0);
    for p in &pipelines {
        let shown = p.display().to_string();
        let found = match cases(p) {
            Ok(f) => f,
            Err(e) => {
                println!("FAIL  {shown}  {e}");
                failed += 1;
                continue;
            }
        };
        if found.is_empty() {
            println!("SKIP  {shown}  no task with a recipe");
            skipped += 1;
            continue;
        }
        for (task, text, dir) in found {
            let label = if dir.ends_with(&task) { format!("{shown} ({task})") } else { shown.clone() };
            let input = sample_input(&dir).unwrap_or_else(|| dir.join("input.csv"));
            let expected = dir.join("expected.csv");
            // The output's columns and types, held where a sample keeps them.
            let schema_file = dir.join("expected.schema");
            let keeps_schema = schema_file.is_file();
            // Held to its rows only where a sample keeps them: create the file
            // (empty) and `--update` fills it.
            let rejects_file = dir.join("rejects.csv");
            let keeps_rejects = rejects_file.is_file();
            // Parsed before anything else, so a pipeline with no samples is
            // still held to a recipe that reads.
            let recipe = match spec::parse(&text) {
                Ok(r) => r,
                Err(e) => {
                    println!("FAIL  {label}  recipe {e}");
                    failed += 1;
                    continue;
                }
            };
            if !input.is_file() {
                println!("SKIP  {label}  no {} (the recipe parses)", input.display());
                skipped += 1;
                continue;
            }
            let mut out = Vec::new();
            let mut rejected = Vec::new();
            let (stats, columns) = match run_typed_into(
                &recipe,
                &input.to_string_lossy(),
                &mut out,
                keeps_rejects.then_some(&mut rejected),
            ) {
                Ok(s) => s,
                Err(e) => {
                    println!("FAIL  {label}  {e}");
                    failed += 1;
                    continue;
                }
            };
            let counts = format!("{} rows in, {} out", stats.rows_in, stats.rows_out);
            let schema = schema_text(&columns);
            if update {
                let wrote = std::fs::write(&expected, &out)
                    .and_then(|()| if keeps_rejects { std::fs::write(&rejects_file, &rejected) } else { Ok(()) })
                    .and_then(|()| if keeps_schema { std::fs::write(&schema_file, &schema) } else { Ok(()) });
                if let Err(e) = wrote {
                    println!("FAIL  {label}  writing {}: {e}", dir.display());
                    failed += 1;
                } else {
                    let also = match (keeps_rejects, keeps_schema) {
                        (true, true) => ", rejects.csv and expected.schema",
                        (true, false) => " and rejects.csv",
                        (false, true) => " and expected.schema",
                        (false, false) => "",
                    };
                    println!("WROTE {label}  {}{also} ({counts})", expected.display());
                    passed += 1;
                }
                continue;
            }
            if keeps_schema {
                let want = std::fs::read_to_string(&schema_file).unwrap_or_default();
                if want != schema {
                    println!("FAIL  {label}  the output's columns or types differ from {}", schema_file.display());
                    for d in difference(&want, &schema) {
                        println!("        {d}");
                    }
                    failed += 1;
                    continue;
                }
            }
            if keeps_rejects {
                let want = std::fs::read(&rejects_file).unwrap_or_default();
                if want != rejected {
                    println!("FAIL  {label}  rejected rows differ from {} ({counts})", rejects_file.display());
                    for d in difference(&String::from_utf8_lossy(&want), &String::from_utf8_lossy(&rejected)) {
                        println!("        {d}");
                    }
                    failed += 1;
                    continue;
                }
            }
            match std::fs::read(&expected) {
                Ok(want) if want == out => {
                    println!("PASS  {label}  {counts}");
                    passed += 1;
                }
                Ok(want) => {
                    println!("FAIL  {label}  output differs from {} ({counts})", expected.display());
                    for d in difference(&String::from_utf8_lossy(&want), &String::from_utf8_lossy(&out)) {
                        println!("        {d}");
                    }
                    failed += 1;
                }
                Err(_) => {
                    println!(
                        "FAIL  {label}  no {}: review the output with `preview`, then write it with `test --update`",
                        expected.display()
                    );
                    failed += 1;
                }
            }
        }
    }
    println!("{} pipelines: {passed} passed, {failed} failed, {skipped} skipped", pipelines.len());
    if failed > 0 {
        ExitCode::from(1)
    } else if passed == 0 {
        // A CI step that tests nothing must not pass.
        fail(2, "nothing was tested: no pipeline has samples/<name>/input.csv")
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_keeps_whole_records_even_with_newlines_inside_quotes() {
        let mut h = Head { buf: Vec::new(), records: 2, in_quotes: false };
        h.write_all(b"a,b\n\"x\ny\",2\n3,4\n").unwrap();
        assert_eq!(h.buf, b"a,b\n\"x\ny\",2\n");
    }

    #[test]
    fn differences_read_as_rows() {
        assert_eq!(difference("h\n1\n2\n", "h\n1\n3\n"), vec!["- 2", "+ 3"]);
        assert_eq!(
            difference("h\n1\n2\n", "h\n2\n1\n"),
            vec!["the same rows in a different order (or count): first difference at line 2"]
        );
    }
}
