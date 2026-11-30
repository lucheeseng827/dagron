//! The schema says what the parser says. An editor validates a recipe with
//! the schema; dagron and the step parse it with `dagron_recipe::parse`. Both
//! are run over one corpus, valid and invalid recipes for every step, and must
//! give the same verdict, so an editor neither underlines a recipe dagron runs
//! nor passes one dagron refuses — except where JSON Schema cannot say what
//! the parser does, which `KNOWN_GAPS` pins.

use serde_json::Value;

fn validator() -> jsonschema::Validator {
    let schema: Value = serde_json::from_str(dagron_recipe::SCHEMA).expect("the schema is JSON");
    jsonschema::draft202012::new(&schema).expect("the schema is a valid draft 2020-12 schema")
}

/// The verdicts for one recipe, written as YAML: (the parser's, the schema's).
fn verdicts(v: &jsonschema::Validator, yaml: &str) -> (bool, bool) {
    let as_json: Value = serde_yaml::from_str(yaml).unwrap_or_else(|e| panic!("{yaml:?} is not YAML: {e}"));
    (dagron_recipe::parse(yaml).is_ok(), v.is_valid(&as_json))
}

const VALID: &[&str] = &[
    "- dedupe: [id]",
    "steps: [{ dedupe: id }]",
    "version: 1\non_invalid: fail\nsteps: [{ cast: { n: int } }]",
    "on_invalid: drop\nsteps: [{ drop: [notes, \"tmp_*\"] }]",
    "- rename: { Email: email, Num: 1, Flag: true }",
    "- select: [id, \"addr_*\", 7, true]",
    "- select: id",
    "- transform: { \"*\": trim, email: lower, country: [trim, upper] }",
    "- replace: { column: amount, values: { \"N/A\": null, \"n/a*\": null, x: y, z: 3 } }",
    "- replace: { column: amount, find: \",\", with: \"\" }",
    "- replace: { column: amount, find: \",\", with: null }",
    "- replace: { column: a, find: 0, with: 1 }",
    "- filter: { a: null, b: not_null, c: \"== null\", d: \"!= null\" }",
    "- filter: { a: \">= 0\", b: \"< 100\", c: \"!= deleted\", d: \"*@*.*\", e: active }",
    "- filter: { a: { in: [US, GB] }, b: { not_in: [x] }, c: { in: US }, d: 0, e: 1.5, f: -2 }",
    "- filter: { \"*\": not_null }",
    "- cast: { a: int, b: float, c: date, d: decimal(0), e: decimal(18), f: decimal(2) }",
    "- cast: { a: decimal(07), b: decimal(+3) }",
    "- cast: { a: timestamp }",
    "- replace: { column: phone, pattern: '[^0-9+]', with: \"\" }",
    "- replace: { column: d, pattern: '(\\d+)/(\\d+)', with: \"$2-${1}\" }",
    "- replace: { column: d, pattern: x, with: null }",
    "- derive: { full_name: \"{first} {last}\", source: crm, n: 1, key: \"{id}\" }",
    "- derive: { x: \"\" }",
    "- split: { column: full_name, by: \" \", into: [first, last] }",
    "- split: { column: d, by: 0, into: [a, b, c] }",
];

const INVALID: &[&str] = &[
    "[]",
    "steps: []",
    "{}",
    "5",
    "steps: { dedupe: [id] }",
    "version: 2\nsteps: [{ dedupe: [id] }]",
    "version: \"1\"\nsteps: [{ dedupe: [id] }]",
    "on_invalid: maybe\nsteps: [{ dedupe: [id] }]",
    "extra: 1\nsteps: [{ dedupe: [id] }]",
    "- fliter: { a: null }",
    "- {}",
    "- dedupe",
    "- { dedupe: [id], select: [id] }",
    "- dedupe: []",
    "- select: [null]",
    "- select: [[a]]",
    "- drop: { a: b }",
    "- rename: {}",
    "- rename: { a: null }",
    "- rename: [a, b]",
    "- transform: { a: strip }",
    "- transform: { a: [] }",
    "- transform: { a: [trim, 1] }",
    "- transform: {}",
    "- replace: { column: a }",
    "- replace: { values: { a: b } }",
    "- replace: { column: a, values: {} }",
    "- replace: { column: a, values: { x: y }, find: x, with: y }",
    "- replace: { column: a, find: \"\", with: b }",
    "- replace: { column: a, find: x }",
    "- replace: { column: a, with: y }",
    "- replace: { column: a, find: x, with: [y] }",
    "- replace: { column: a, find: x, with: y, extra: z }",
    "- replace: [a, b]",
    "- filter: { a: true }",
    "- filter: { a: \">=\" }",
    "- filter: { a: \"  != \" }",
    "- filter: { a: { in: [] } }",
    "- filter: { a: { among: [x] } }",
    "- filter: { a: { in: [x], not_in: [y] } }",
    "- filter: { a: { in: [null] } }",
    "- filter: { a: {} }",
    "- filter: { a: [x] }",
    "- filter: {}",
    "- cast: { a: integer }",
    "- cast: { a: decimal(19) }",
    "- cast: { a: decimal }",
    "- cast: { a: \" int\" }",
    "- cast: { a: 5 }",
    "- cast: { a: null }",
    "- cast: {}",
    "- cast: { a: timestamp(3) }",
    "- replace: { column: a, pattern: \"\", with: x }",
    "- replace: { column: a, pattern: x }",
    "- replace: { column: a, pattern: x, with: y, find: z }",
    "- derive: {}",
    "- derive: { x: \"{a\" }",
    "- derive: { x: \"a}\" }",
    "- derive: { x: \"{}\" }",
    "- derive: { x: \"{addr_*}\" }",
    "- derive: { x: \"{{ ds }}\" }",
    "- derive: { x: [a] }",
    "- derive: { x: 1.5 }",
    "- split: { column: a, by: x, into: [b] }",
    "- split: { column: a, by: \"\", into: [b, c] }",
    "- split: { column: a, into: [b, c] }",
    "- split: { column: a, by: x, into: [b, c], keep: true }",
    "- split: [a]",
];

/// Where JSON Schema cannot follow the parser, pinned so a change to either
/// side is noticed.
///
/// - YAML's `1.0` is a float the parser refuses rather than re-print as `1`;
///   to JSON Schema it is a number with no fraction, which draft 2020-12 calls
///   an integer. Quote a number that is meant as text.
/// - A `pattern` is a regex the step compiles, in the regex crate's syntax and
///   under a size limit, and `with` may only name groups it has: no schema
///   keyword says either.
const KNOWN_GAPS: &[&str] = &[
    "- select: [1.0]",
    "version: 1.0\nsteps: [{ dedupe: [id] }]",
    "- replace: { column: a, pattern: \"(\", with: \"\" }",
    "- replace: { column: a, pattern: '(\\d+)', with: \"$1a\" }",
    "- replace: { column: a, pattern: '\\w{1000}\\w{1000}\\w{1000}', with: \"\" }",
];

#[test]
fn the_schema_and_the_parser_agree_on_the_corpus() {
    let v = validator();
    let mut wrong = Vec::new();
    for (yaml, want) in VALID.iter().map(|y| (y, true)).chain(INVALID.iter().map(|y| (y, false))) {
        let (parser, schema) = verdicts(&v, yaml);
        assert_eq!(parser, want, "the corpus is wrong about {yaml:?}: {:?}", dagron_recipe::parse(yaml).err());
        if schema != parser {
            wrong.push(format!("{yaml:?}: the parser says {parser}, the schema {schema}"));
        }
    }
    assert!(wrong.is_empty(), "the schema disagrees with the parser:\n{}", wrong.join("\n"));
}

#[test]
fn the_known_gaps_are_still_gaps() {
    let v = validator();
    for yaml in KNOWN_GAPS {
        assert_eq!(verdicts(&v, yaml), (false, true), "{yaml:?} is no longer a gap: move it to the corpus");
    }
}

/// The corpus reaches every step, both ways.
#[test]
fn the_corpus_covers_every_step() {
    for step in ["rename", "select", "drop", "transform", "replace", "filter", "cast", "derive", "split", "dedupe"] {
        let key = format!("{step}:");
        assert!(VALID.iter().any(|y| y.contains(&key)), "no valid recipe uses {step}");
        assert!(INVALID.iter().any(|y| y.contains(&key)), "no invalid recipe uses {step}");
    }
}

/// Each step's `examples` in the schema (the console shows them) is a step
/// the parser takes, and the schema lists exactly the parser's steps.
#[test]
fn every_example_in_the_schema_parses() {
    let schema: Value = serde_json::from_str(dagron_recipe::SCHEMA).unwrap();
    let steps: Vec<&String> = schema["$defs"]["step"]["properties"].as_object().unwrap().keys().collect();
    assert_eq!(steps.len(), 10, "{steps:?}");
    for step in steps {
        let examples = schema["$defs"][step]["examples"].as_array().unwrap_or_else(|| panic!("{step} has no examples"));
        for example in examples {
            let recipe = serde_json::json!([{ step.as_str(): example }]).to_string();
            dagron_recipe::parse(&recipe).unwrap_or_else(|e| panic!("{step}'s example {example}: {e}"));
        }
        assert!(schema["$defs"][step]["description"].is_string(), "{step} has no description");
    }
    let unknown = dagron_recipe::parse("- explode: [a]").unwrap_err().to_string();
    for step in schema["$defs"]["step"]["properties"].as_object().unwrap().keys() {
        assert!(unknown.contains(step.as_str()), "the parser does not list {step}: {unknown}");
    }
}

/// The pipelines in examples/etl/declarative hold to the schema too.
#[test]
fn the_example_recipes_are_valid() {
    let v = validator();
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etl/declarative/pipelines");
    let mut seen = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let doc: serde_yaml::Value = serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        for task in doc["tasks"].as_sequence().unwrap() {
            if let Some(text) = task["arguments"]["recipe"].as_str() {
                let (parser, schema) = verdicts(&v, text);
                assert!(parser && schema, "{}: parser {parser}, schema {schema}", path.display());
                seen += 1;
            }
        }
    }
    assert!(seen >= 3, "found {seen} recipes");
}
