//! `csv-stats.json`: what a run did, step by step, kept as one of the run's
//! artifacts, where the run page shows it.
//!
//! Where it goes is decided by what the engine gave the task:
//!
//! - `DAGRON_ARTIFACTS_API` and `DAGRON_ARTIFACTS_TOKEN` (a task in a container
//!   or a pod with `artifact_api: true`): `PUT {api}/{DAGRON_TASK}/csv-stats.json`;
//! - `DAGRON_ARTIFACTS` (the local executor): `$DAGRON_ARTIFACTS/{DAGRON_TASK}/csv-stats.json`;
//! - neither: nowhere. The one stdout line still carries the totals.
//!
//! It is a report, not the work: a failure to publish it is a warning, and the
//! task, whose output is already in place, still succeeds.

use crate::engine::Stats;
use crate::io::Io;
use crate::spec::Recipe;
use serde_json::{json, Value};
use std::path::PathBuf;

pub const NAME: &str = "csv-stats.json";

pub fn document(
    recipe: &Recipe,
    stats: &Stats,
    input: &str,
    output: &str,
    rejects: Option<&str>,
    elapsed_ms: u128,
) -> Value {
    let steps: Vec<Value> = recipe
        .steps
        .iter()
        .map(|line| {
            let counts = stats.per_step.iter().find(|c| c.step == line.no);
            json!({
                "step": line.no,
                "does": line.step.describe(),
                // null for a column step (rename, select, drop): it costs
                // nothing per row and sees none.
                "rows_in": counts.map(|c| c.reached),
                "dropped": counts.map(|c| c.dropped),
            })
        })
        .collect();
    json!({
        "engine": dagron_logging::version_line("dagron-step-csv"),
        "recipe_version": recipe.version,
        "input": input,
        "output": output,
        "rejects": rejects,
        "rows_in": stats.rows_in,
        "rows_out": stats.rows_out,
        "dropped": { "filter": stats.dropped_filter, "cast": stats.dropped_cast, "dedupe": stats.dropped_dedupe },
        "steps": steps,
        "elapsed_ms": elapsed_ms,
    })
}

/// Where the document went, for the log.
#[derive(Debug, PartialEq)]
pub enum Published {
    Api(String),
    Dir(PathBuf),
    Nowhere,
}

pub fn publish(doc: &Value, io: &mut Io) -> Result<Published, String> {
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let Some(task) = env("DAGRON_TASK") else { return Ok(Published::Nowhere) };
    let body = serde_json::to_vec_pretty(doc).map_err(|e| e.to_string())?;
    if let (Some(api), Some(token)) = (env("DAGRON_ARTIFACTS_API"), env("DAGRON_ARTIFACTS_TOKEN")) {
        let url = format!("{}/{task}/{NAME}", api.trim_end_matches('/'));
        put(io, &url, &token, body)?;
        return Ok(Published::Api(url));
    }
    if let Some(dir) = env("DAGRON_ARTIFACTS") {
        let dir = PathBuf::from(dir).join(&task);
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let path = dir.join(NAME);
        std::fs::write(&path, body).map_err(|e| format!("{}: {e}", path.display()))?;
        return Ok(Published::Dir(path));
    }
    Ok(Published::Nowhere)
}

#[cfg(feature = "object-store")]
fn put(io: &mut Io, url: &str, token: &str, body: Vec<u8>) -> Result<(), String> {
    let handle = io.handle()?;
    // Bounded: a report must never hold a task whose output is already in
    // place, so an artifact API that does not answer costs seconds, not the
    // task's timeout.
    let response = handle
        .block_on(async {
            // Built and sent inside the runtime: the timeouts are its timers.
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(30))
                .build()?;
            client
                .put(url)
                .bearer_auth(token)
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
        })
        .map_err(|e| format!("PUT {url}: {e}"))?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        Err(format!("PUT {url}: {status}"))
    }
}

#[cfg(not(feature = "object-store"))]
fn put(_: &mut Io, url: &str, _: &str, _: Vec<u8>) -> Result<(), String> {
    Err(format!("PUT {url}: this build has no HTTP client (build with the `object-store` feature, as the image is)"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Stats, StepCount};

    #[test]
    fn the_document_lists_every_step_and_nulls_the_column_steps() {
        let recipe = crate::spec::parse("- rename: { A: a }\n- filter: { a: not_null }").unwrap();
        let stats = Stats {
            rows_in: 3,
            rows_out: 2,
            dropped_filter: 1,
            per_step: vec![StepCount { step: 2, reached: 3, dropped: 1 }],
            ..Stats::default()
        };
        let doc = document(&recipe, &stats, "in.csv", "s3://b/out.csv", None, 7);
        assert_eq!(doc["steps"][0], json!({"step": 1, "does": "rename A", "rows_in": null, "dropped": null}));
        assert_eq!(doc["steps"][1], json!({"step": 2, "does": "filter a", "rows_in": 3, "dropped": 1}));
        assert_eq!(doc["rows_out"], 2);
        assert_eq!(doc["output"], "s3://b/out.csv");
    }
}
