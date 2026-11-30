//! The console's starter workflows (`frontend/src/lib/starters.ts`, the
//! example gallery on the New workflow screen) are workflows dagron takes:
//! each spec there is read here by dagron's own parser, as a submitted run is.
//! A starter that stops being valid fails this test, not the person who
//! picked it.
//!
//! The exception is a starter that chains a saved workflow (`workflow_ref`):
//! dagron-api resolves it against the workflows saved there, which this crate
//! has no part in, so it is not parsed here. Instead the workflow it names
//! must be another starter, so that saving that starter first makes it run.

use std::path::Path;

use dagron_core::dag::DagGraph;

/// The starters as `(id, spec)`, read out of the TypeScript source: each
/// line `id: "…"`, whatever its indent, and the template literal of the next
/// `spec: `. That spec must come before the next starter's id, and there must
/// be as many specs as ids, so a starter whose spec is written some other way
/// fails here rather than being paired with its neighbour's.
fn starters() -> Vec<(String, String)> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../frontend/src/lib/starters.ts");
    let source = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    // Byte offsets of each starter's id line, and of each spec's literal.
    let mut offset = 0;
    let mut ids = Vec::new();
    for line in source.split_inclusive('\n') {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("id: \"") {
            let id = rest.split('"').next().expect("an id's closing quote");
            ids.push((offset, id.to_string()));
        }
        offset += line.len();
    }
    let specs: Vec<usize> = source.match_indices("spec: `").map(|(at, _)| at).collect();
    assert_eq!(ids.len(), specs.len(), "{} starter ids but {} `spec: `` literals", ids.len(), specs.len());

    ids.iter()
        .zip(&specs)
        .enumerate()
        .map(|(n, ((id_at, id), spec_at))| {
            let next_id = ids.get(n + 1).map_or(source.len(), |(at, _)| *at);
            assert!(id_at < spec_at && *spec_at < next_id, "starter {id}'s spec is not its own");
            let (spec, _) = template_literal(&source[spec_at + "spec: `".len()..]);
            (id.clone(), spec)
        })
        .collect()
}

/// A TypeScript template literal's text up to its closing backtick, with its
/// escapes undone, and how many source bytes it took. A `${` in a spec would
/// be an interpolation, which a starter must not have.
fn template_literal(s: &str) -> (String, usize) {
    let mut text = String::new();
    let mut chars = s.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '`' => return (text, i + 1),
            '\\' => {
                let (_, next) = chars.next().expect("an escape at the end of the source");
                match next {
                    'n' => text.push('\n'),
                    't' => text.push('\t'),
                    'r' => text.push('\r'),
                    // A line continuation: the backslash and the newline are both dropped.
                    '\n' => {}
                    // \`, \$, \\ and quotes stand for themselves.
                    other => text.push(other),
                }
            }
            '$' if s[i..].starts_with("${") => {
                let end = s[i..].char_indices().nth(20).map_or(s.len(), |(n, _)| i + n);
                panic!("a starter's spec interpolates: {}", &s[i..end])
            }
            other => text.push(other),
        }
    }
    panic!("a spec's template literal is not closed");
}

#[test]
fn every_starter_is_a_workflow_dagron_takes() {
    let starters = starters();
    assert!(starters.len() >= 20, "found {} starters: is the source read right?", starters.len());

    let names: Vec<String> = starters
        .iter()
        .map(|(id, spec)| {
            let doc: serde_yaml::Value = serde_yaml::from_str(spec).unwrap_or_else(|e| panic!("starter {id}: {e}"));
            doc["name"].as_str().unwrap_or_else(|| panic!("starter {id} has no name")).to_string()
        })
        .collect();

    for (id, spec) in &starters {
        let doc: serde_yaml::Value = serde_yaml::from_str(spec).unwrap();
        let refs: Vec<&str> = doc["tasks"]
            .as_sequence()
            .into_iter()
            .flatten()
            .filter_map(|t| t["workflow_ref"].as_str())
            .collect();
        if !refs.is_empty() {
            for r in refs {
                assert!(names.iter().any(|n| n == r), "starter {id} chains {r:?}, which no starter saves");
            }
            continue;
        }
        let dag = DagGraph::from_yaml(spec).unwrap_or_else(|e| panic!("starter {id} is refused: {e:#}"));
        assert!(!dag.spec.tasks.is_empty(), "starter {id} has no tasks");
    }
}

#[test]
fn starter_ids_are_unique() {
    let mut ids: Vec<String> = starters().into_iter().map(|(id, _)| id).collect();
    let n = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), n, "two starters share an id");
}
