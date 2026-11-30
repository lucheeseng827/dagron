//! The declarative-ETL reference examples (examples/etl/declarative), held to
//! what their README promises on every `cargo test`: each pipeline's recipe
//! produces its expected output, `init` drafts a recipe that checks against
//! each sample, and `preview` runs on them.

use std::path::{Path, PathBuf};
use std::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-csv");

fn examples() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etl/declarative")
}

#[test]
fn every_example_pipeline_passes_its_own_test() {
    let out = Command::new(BIN).arg("test").current_dir(examples()).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}{}", String::from_utf8_lossy(&out.stderr));
    assert!(stdout.contains("4 pipelines: 4 passed, 0 failed, 0 skipped"), "{stdout}");
}

/// The same pipeline as a step task (`step: csv-clean`), its recipe structure
/// in `with:`, holds to the same expected output.
#[test]
fn the_step_task_example_passes_its_test() {
    let out = Command::new(BIN).args(["test", "step-task/orders_clean.yaml"]).current_dir(examples()).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}{}", String::from_utf8_lossy(&out.stderr));
    assert!(stdout.contains("1 pipelines: 1 passed"), "{stdout}");
}

/// The console's Clean CSV block (pinned by the frontend's `npm run
/// check:steps`): its starter recipe compiles against every sample, since it
/// names no column, and the starter with one of each step the panel offers
/// appended is a recipe the parser takes.
#[test]
fn the_console_s_clean_csv_block_checks_against_every_sample() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../frontend/scripts/fixtures");
    let block: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(fixtures.join("clean-csv-block.yaml")).unwrap()).unwrap();
    let recipe = block["tasks"][0]["with"]["recipe"].as_str().expect("the block's recipe is text");
    let mut seen = 0;
    for entry in std::fs::read_dir(examples().join("samples")).unwrap() {
        let input = entry.unwrap().path().join("input.csv");
        if !input.is_file() {
            continue;
        }
        seen += 1;
        let check = Command::new(BIN)
            .arg("--check")
            .env("CSV_RECIPE", recipe)
            .env("CSV_INPUT", &input)
            .env_remove("CSV_RECIPE_FILE")
            .env_remove("DAGRON_STEP_WITH")
            .output()
            .unwrap();
        assert!(check.status.success(), "{}: {}", input.display(), String::from_utf8_lossy(&check.stderr));
    }
    assert!(seen >= 3);
    let appended = std::fs::read_to_string(fixtures.join("clean-csv-appended.yaml")).unwrap();
    let parsed = dagron_step_csv::spec::parse(&appended).unwrap_or_else(|e| panic!("{e}\n{appended}"));
    assert_eq!(parsed.steps.len(), 11);
}

#[test]
fn init_drafts_a_recipe_that_checks_against_every_sample() {
    let samples = examples().join("samples");
    let mut seen = 0;
    for entry in std::fs::read_dir(&samples).unwrap() {
        let input = entry.unwrap().path().join("input.csv");
        if !input.is_file() {
            continue;
        }
        seen += 1;
        let draft = Command::new(BIN).args(["init", "--sample"]).arg(&input).output().unwrap();
        assert!(draft.status.success(), "{}", String::from_utf8_lossy(&draft.stderr));
        let check = Command::new(BIN)
            .arg("--check")
            .env("CSV_RECIPE", String::from_utf8(draft.stdout).unwrap())
            .env("CSV_INPUT", &input)
            .env_remove("CSV_RECIPE_FILE")
            .output()
            .unwrap();
        assert!(check.status.success(), "{}: {}", input.display(), String::from_utf8_lossy(&check.stderr));
    }
    assert_eq!(seen, 4, "four samples");
}

#[test]
fn preview_reports_each_step_of_an_example() {
    let out = Command::new(BIN)
        .args(["preview", "--workflow", "pipelines/orders_clean.yaml", "--input", "samples/orders_clean/input.csv", "--rows", "2"])
        .current_dir(examples())
        .env_remove("CSV_RECIPE")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(stdout.contains("dedupe id") && stdout.contains("60 rows in, 31 out"), "{stdout}");
    assert!(stdout.contains("first 2 rows out:\nid,email,full_name,amount,country,signup_date,status\n"), "{stdout}");
}

#[test]
fn a_test_failure_shows_the_rows_that_differ_and_exits_1() {
    let dir = std::env::temp_dir().join(format!("dagron-step-csv-{}-golden", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::create_dir_all(dir.join("samples/p")).unwrap();
    std::fs::write(dir.join("pipelines/p.yaml"), "name: p\ntasks:\n  - name: t\n    env:\n      - { name: CSV_RECIPE, value: '[{ transform: { \"*\": upper } }]' }\n").unwrap();
    std::fs::write(dir.join("samples/p/input.csv"), "a\nx\ny\n").unwrap();
    std::fs::write(dir.join("samples/p/expected.csv"), "a\nX\nZ\n").unwrap();
    let out = Command::new(BIN).arg("test").current_dir(&dir).output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "{stdout}");
    assert!(stdout.contains("- Z") && stdout.contains("+ Y"), "{stdout}");

    std::fs::remove_dir_all(dir.join("samples")).unwrap();
    let none = Command::new(BIN).arg("test").current_dir(&dir).output().unwrap();
    assert_eq!(none.status.code(), Some(2), "nothing tested must not pass");
}
