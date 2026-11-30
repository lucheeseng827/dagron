//! Formats at the edges, through the binary as dagron runs it: the same recipe
//! over CSV, JSON lines and Parquet, compressed or not, giving the same rows.
//! The plan's Phase 5 done-when, on the orders example:
//!
//! - the orders sample as JSON lines in, Parquet out: typed by the recipe's
//!   casts, and its rows the rows of `expected.csv`;
//! - the sample as Parquet in, CSV out: byte-identical to the CSV run.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-csv");
/// A recipe that keeps every column as it is: a format conversion.
const AS_IS: &str = "- select: [\"*\"]";

fn examples() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etl/declarative")
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-csv-fmt-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(BIN);
    for k in [
        "CSV_RECIPE_FILE",
        "CSV_REJECTS",
        "DAGRON_STEP_WITH",
        "CSV_INPUT_FORMAT",
        "CSV_INPUT_OPTIONS",
        "CSV_OUTPUT_FORMAT",
        "CSV_OUTPUT_OPTIONS",
        "DAGRON_TASK",
    ] {
        cmd.env_remove(k);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn clean(input: &Path, output: &Path, recipe: &str, extra: &[(&str, &str)]) {
    let mut env = vec![
        ("CSV_INPUT", input.to_str().unwrap()),
        ("CSV_OUTPUT", output.to_str().unwrap()),
        ("CSV_RECIPE", recipe),
    ];
    env.extend_from_slice(extra);
    let o = run(&env);
    assert!(o.status.success(), "{} -> {}: {}", input.display(), output.display(), String::from_utf8_lossy(&o.stderr));
}

/// The orders example's recipe, from its pipeline file.
fn orders_recipe() -> String {
    let wf: serde_yaml::Value =
        serde_yaml::from_str(&std::fs::read_to_string(examples().join("pipelines/orders_clean.yaml")).unwrap()).unwrap();
    wf["tasks"][0]["arguments"]["recipe"].as_str().unwrap().to_string()
}

#[test]
fn a_csv_output_writes_its_nulls_as_null_as_says() {
    // `null_as: NULL`: an empty cell, a null in dagron, is written NULL; the
    // text NULL itself quoted, so a reader that keeps quotes tells them apart.
    let dir = scratch("null-as");
    std::fs::write(dir.join("in.csv"), "id,note\n1,\n2,NULL\n3,x\n").unwrap();
    clean(&dir.join("in.csv"), &dir.join("out.csv"), "steps:\n  - select: [id, note]\n", &[("CSV_OUTPUT_OPTIONS", "{ null_as: NULL }")]);
    assert_eq!(std::fs::read_to_string(dir.join("out.csv")).unwrap(), "id,note\n1,NULL\n2,\"NULL\"\n3,x\n");
}

#[test]
fn json_lines_in_and_out_hold_the_same_rows_as_csv() {
    let dir = scratch("ndjson");
    let input = examples().join("samples/orders_clean/input.csv");
    let expected = std::fs::read_to_string(examples().join("samples/orders_clean/expected.csv")).unwrap();
    // CSV -> JSON lines, every value a string.
    clean(&input, &dir.join("input.ndjson"), AS_IS, &[]);
    let first = std::fs::read_to_string(dir.join("input.ndjson")).unwrap();
    let line: serde_json::Value = serde_json::from_str(first.lines().next().unwrap()).unwrap();
    assert!(line["id"].is_string(), "untyped: no cast, no number ({line})");
    // JSON lines in, the recipe, JSON lines out: typed by the casts.
    clean(&dir.join("input.ndjson"), &dir.join("out.jsonl"), &orders_recipe(), &[]);
    let out = std::fs::read_to_string(dir.join("out.jsonl")).unwrap();
    let rows: Vec<serde_json::Value> = out.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(rows.len(), expected.lines().count() - 1);
    assert!(rows[0]["id"].is_i64() && rows[0]["amount"].is_number() && rows[0]["signup_date"].is_string(), "{}", rows[0]);
    // …and back to CSV: the CSV run's bytes.
    clean(&dir.join("out.jsonl"), &dir.join("back.csv"), AS_IS, &[]);
    assert_eq!(std::fs::read_to_string(dir.join("back.csv")).unwrap(), expected);
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_out_is_typed_by_the_casts_and_reads_back_as_the_csv_run() {
    use parquet::basic::{LogicalType, Type as Physical};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let dir = scratch("parquet-out");
    let input = examples().join("samples/orders_clean/input.csv");
    let expected = std::fs::read_to_string(examples().join("samples/orders_clean/expected.csv")).unwrap();
    // The done-when's path: the sample as JSON lines in, Parquet out.
    clean(&input, &dir.join("input.ndjson"), AS_IS, &[]);
    clean(&dir.join("input.ndjson"), &dir.join("orders.parquet"), &orders_recipe(), &[("CSV_OUTPUT_OPTIONS", "{ row_group_rows: 7 }")]);

    let reader = SerializedFileReader::new(std::fs::File::open(dir.join("orders.parquet")).unwrap()).unwrap();
    let meta = reader.metadata();
    assert!(meta.num_row_groups() > 1, "row_group_rows splits the file");
    assert_eq!(meta.file_metadata().num_rows() as usize, expected.lines().count() - 1);
    let schema = meta.file_metadata().schema_descr();
    let col = |name: &str| (0..schema.num_columns()).map(|i| schema.column(i)).find(|c| c.name() == name).unwrap();
    assert_eq!(col("id").physical_type(), Physical::INT64);
    assert_eq!(col("amount").physical_type(), Physical::INT64);
    assert_eq!(col("amount").logical_type(), Some(LogicalType::Decimal { scale: 2, precision: 18 }));
    assert_eq!(col("signup_date").physical_type(), Physical::INT32);
    assert_eq!(col("signup_date").logical_type(), Some(LogicalType::Date));
    assert_eq!(col("email").physical_type(), Physical::BYTE_ARRAY);
    assert_eq!(col("email").logical_type(), Some(LogicalType::String));

    // Parquet back to CSV: every typed value as the text its cast wrote.
    clean(&dir.join("orders.parquet"), &dir.join("back.csv"), AS_IS, &[]);
    assert_eq!(std::fs::read_to_string(dir.join("back.csv")).unwrap(), expected);
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_in_cleans_to_the_csv_runs_bytes() {
    let dir = scratch("parquet-in");
    let input = examples().join("samples/orders_clean/input.csv");
    let expected = std::fs::read_to_string(examples().join("samples/orders_clean/expected.csv")).unwrap();
    clean(&input, &dir.join("input.parquet"), AS_IS, &[]);
    clean(&dir.join("input.parquet"), &dir.join("out.csv"), &orders_recipe(), &[]);
    assert_eq!(std::fs::read_to_string(dir.join("out.csv")).unwrap(), expected);
    // init reads it as well, and drafts a recipe that compiles against it.
    let draft = Command::new(BIN).args(["init", "--sample"]).arg(dir.join("input.parquet")).output().unwrap();
    assert!(draft.status.success(), "{}", String::from_utf8_lossy(&draft.stderr));
    let check = Command::new(BIN)
        .arg("--check")
        .env("CSV_RECIPE", String::from_utf8(draft.stdout).unwrap())
        .env("CSV_INPUT", dir.join("input.parquet"))
        .env_remove("CSV_RECIPE_FILE")
        .output()
        .unwrap();
    assert!(check.status.success(), "{}", String::from_utf8_lossy(&check.stderr));
    assert!(String::from_utf8_lossy(&check.stdout).contains("compiled against"));
}

#[cfg(feature = "parquet")]
#[test]
fn an_empty_result_is_still_a_parquet_file_with_its_schema() {
    let dir = scratch("parquet-empty");
    std::fs::write(dir.join("in.csv"), "id,v\n1,a\n").unwrap();
    clean(&dir.join("in.csv"), &dir.join("out.parquet"), "- filter: { v: b }\n- cast: { id: int }", &[]);
    clean(&dir.join("out.parquet"), &dir.join("back.csv"), AS_IS, &[]);
    assert_eq!(std::fs::read_to_string(dir.join("back.csv")).unwrap(), "id,v\n");
}

#[cfg(feature = "compression")]
#[test]
fn gzip_and_zstd_both_ways() {
    use std::io::Write;
    let dir = scratch("compressed");
    let raw = std::fs::read(examples().join("samples/orders_clean/input.csv")).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&raw).unwrap();
    std::fs::write(dir.join("input.csv.gz"), gz.finish().unwrap()).unwrap();
    clean(&dir.join("input.csv.gz"), &dir.join("out.ndjson.zst"), &orders_recipe(), &[]);
    let decoded = zstd::stream::decode_all(&std::fs::read(dir.join("out.ndjson.zst")).unwrap()[..]).unwrap();
    assert!(String::from_utf8(decoded).unwrap().starts_with("{\"id\":"));
    clean(&dir.join("out.ndjson.zst"), &dir.join("back.csv.gz"), AS_IS, &[]);
    let mut back = String::new();
    std::io::Read::read_to_string(&mut flate2::read::GzDecoder::new(&std::fs::read(dir.join("back.csv.gz")).unwrap()[..]), &mut back)
        .unwrap();
    assert_eq!(back, std::fs::read_to_string(examples().join("samples/orders_clean/expected.csv")).unwrap());
    // A failed run leaves no compressed half-file either.
    let o = run(&[
        ("CSV_INPUT", dir.join("input.csv.gz").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("never.csv.gz").to_str().unwrap()),
        ("CSV_RECIPE", "on_invalid: fail\nsteps: [{ cast: { amount: int } }]"),
    ]);
    assert_eq!(o.status.code(), Some(3));
    assert!(std::fs::read_dir(&dir).unwrap().all(|e| !e.unwrap().file_name().to_string_lossy().starts_with("never")));
}

#[test]
fn a_windows_1252_semicolon_file_and_a_headerless_tsv() {
    let dir = scratch("dialects");
    std::fs::write(dir.join("eu.csv"), b"nom;montant\nJos\xe9;1,50\nM\xfcller;2\n").unwrap();
    clean(
        &dir.join("eu.csv"),
        &dir.join("eu-out.csv"),
        "- replace: { column: montant, find: \",\", with: \".\" }\n- cast: { montant: decimal(2) }",
        &[("CSV_INPUT_OPTIONS", "{ delimiter: ';', encoding: windows-1252 }")],
    );
    assert_eq!(std::fs::read_to_string(dir.join("eu-out.csv")).unwrap(), "nom,montant\nJosé,1.50\nMüller,2.00\n");

    std::fs::write(dir.join("raw.tsv"), "7\tAnn\n8\tBo\n").unwrap();
    clean(
        &dir.join("raw.tsv"),
        &dir.join("named.tsv"),
        "- cast: { id: int }",
        &[("CSV_INPUT_OPTIONS", "{ header: false, columns: [id, name] }")],
    );
    assert_eq!(std::fs::read_to_string(dir.join("named.tsv")).unwrap(), "id\tname\n7\tAnn\n8\tBo\n");
}

#[test]
fn a_step_tasks_with_names_formats_and_options_as_mappings() {
    let dir = scratch("with");
    std::fs::write(dir.join("export.dat"), "a|b\n1|x\n").unwrap();
    let with = serde_json::json!({
        "input": { "url": dir.join("export.dat"), "format": "csv", "delimiter": "|" },
        "output": { "url": dir.join("out.txt"), "format": "ndjson" },
        "recipe": [{ "cast": { "a": "int" } }],
    })
    .to_string();
    let o = run(&[("DAGRON_STEP_WITH", &with)]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(std::fs::read_to_string(dir.join("out.txt")).unwrap(), "{\"a\":1,\"b\":\"x\"}\n");
    // An option a format does not take is refused before anything is read.
    let with = serde_json::json!({
        "input": { "url": dir.join("export.dat"), "delimitr": "|" },
        "output": dir.join("o.csv"),
        "recipe": [{ "cast": { "a": "int" } }],
    })
    .to_string();
    let o = run(&[("DAGRON_STEP_WITH", &with)]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("delimitr"));
}

#[test]
fn json_lines_with_a_late_key_fail_or_skip_it_as_asked() {
    let dir = scratch("late-key");
    std::fs::write(dir.join("in.ndjson"), "{\"id\": 1}\n{\"id\": 2, \"extra\": true}\n").unwrap();
    let o = run(&[
        ("CSV_INPUT", dir.join("in.ndjson").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("o.csv").to_str().unwrap()),
        ("CSV_RECIPE", AS_IS),
        ("CSV_INPUT_OPTIONS", "{ sample: 1 }"),
    ]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("key \"extra\""));
    assert!(!dir.join("o.csv").exists());
    clean(&dir.join("in.ndjson"), &dir.join("o.csv"), AS_IS, &[("CSV_INPUT_OPTIONS", "{ sample: 1, unknown: ignore }")]);
    assert_eq!(std::fs::read_to_string(dir.join("o.csv")).unwrap(), "id\n1\n2\n");
}

/// A wildcard in the last part of the input: every file it matches, in name
/// order, as one input; each with the first one's columns.
#[test]
fn many_files_are_one_input() {
    let dir = scratch("many");
    std::fs::create_dir_all(dir.join("day")).unwrap();
    std::fs::write(dir.join("day/part-2.csv"), "id,v\n3,c\n1,dup\n").unwrap();
    std::fs::write(dir.join("day/part-1.csv"), "id,v\n1,a\n2,b\n").unwrap();
    std::fs::write(dir.join("day/notes.txt"), "not a part").unwrap();
    clean(&dir.join("day/part-*.csv"), &dir.join("all.csv"), "- dedupe: [id]", &[]);
    assert_eq!(std::fs::read_to_string(dir.join("all.csv")).unwrap(), "id,v\n1,a\n2,b\n3,c\n");

    std::fs::write(dir.join("day/part-3.csv"), "id,w\n4,d\n").unwrap();
    let o = run(&[
        ("CSV_INPUT", dir.join("day/part-*.csv").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("never.csv").to_str().unwrap()),
        ("CSV_RECIPE", AS_IS),
    ]);
    assert_eq!(o.status.code(), Some(1));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("part-3.csv: its columns (id, w) are not"), "{err}");
    assert!(!dir.join("never.csv").exists());
    let o = run(&[
        ("CSV_INPUT", dir.join("day/nothing-*.csv").to_str().unwrap()),
        ("CSV_OUTPUT", dir.join("never.csv").to_str().unwrap()),
        ("CSV_RECIPE", AS_IS),
    ]);
    assert!(String::from_utf8_lossy(&o.stderr).contains("matches nothing"));
}

/// `test` takes a sample in any format the task reads (`input.ndjson` here),
/// and holds the output's types to `expected.schema` where the sample keeps one.
#[test]
fn test_reads_a_json_lines_sample_and_holds_its_schema() {
    let dir = scratch("test-ndjson");
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::create_dir_all(dir.join("samples/p")).unwrap();
    std::fs::write(
        dir.join("pipelines/p.yaml"),
        "name: p\ntasks:\n  - name: t\n    step: csv-clean\n    with: { input: a, output: b, recipe: [{ cast: { n: int } }] }\n",
    )
    .unwrap();
    std::fs::write(dir.join("samples/p/input.ndjson"), "{\"n\": \"07\", \"s\": \"x\"}\n{\"n\": 8, \"s\": null}\n").unwrap();
    std::fs::write(dir.join("samples/p/expected.schema"), "").unwrap();
    let t = |args: &[&str]| Command::new(BIN).arg("test").args(args).current_dir(&dir).output().unwrap();
    let o = t(&["--update"]);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stdout));
    assert_eq!(std::fs::read_to_string(dir.join("samples/p/expected.csv")).unwrap(), "n,s\n7,x\n8,\n");
    assert_eq!(std::fs::read_to_string(dir.join("samples/p/expected.schema")).unwrap(), "n: int\ns: text\n");
    assert!(t(&[]).status.success());
    // A recipe whose types change fails against the schema it kept.
    std::fs::write(
        dir.join("pipelines/p.yaml"),
        "name: p\ntasks:\n  - name: t\n    step: csv-clean\n    with: { input: a, output: b, recipe: [{ cast: { n: float } }] }\n",
    )
    .unwrap();
    let o = t(&[]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stdout).contains("types differ"), "{}", String::from_utf8_lossy(&o.stdout));
}
