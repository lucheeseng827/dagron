//! `dagron-step-tf graph < plan.json > tfgraph.json`
//!
//! Reads a saved plan's `terraform show -json` (or `tofu show -json`) on stdin
//! and writes `dagron.tfgraph.v1` on stdout; the counts go to stderr, which is
//! the task's log when stdout is redirected to the artifact. `--no-values`
//! leaves each instance's attribute diff out. `--dot FILE` takes the edges from
//! `terraform graph` / `tofu graph` output, which sees through `locals`.

use std::io::{BufReader, Write};

const USAGE: &str = "usage: terraform show -json PLANFILE | dagron-step-tf graph [--no-values] [--dot GRAPH.dot] > tfgraph.json";

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2);
}

fn main() -> anyhow::Result<()> {
    if dagron_logging::version_requested("dagron-step-tf") {
        return Ok(());
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut opts = dagron_step_tf::Options::default();
    let mut rest = args.iter().map(String::as_str);
    if rest.next() != Some("graph") {
        usage();
    }
    while let Some(flag) = rest.next() {
        match flag {
            "--no-values" => opts.values = false,
            "--dot" => {
                let Some(path) = rest.next() else { usage() };
                let text = std::fs::read_to_string(path)
                    .map_err(|e| anyhow::anyhow!("reading the graph {path}: {e}"))?;
                opts.dot = Some(text);
            }
            _ => usage(),
        }
    }
    let graph = dagron_step_tf::graph_from_reader(BufReader::new(std::io::stdin().lock()), &opts)?;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, &graph)?;
    writeln!(out)?;
    eprintln!("{}", graph.summary_line());
    Ok(())
}
