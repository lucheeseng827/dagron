//! The spec both SDKs build from one program (`sdks/spec-vector.json`; each
//! SDK's own test builds it again and compares) is one dagron takes: read here
//! by dagron's own parser, as a submitted run is. It holds what the SDKs
//! write that nothing else exercises end to end: step tasks and their `with:`
//! (checked by each step's own rules here), a service with a secret, a
//! variable from an earlier task, a fan-out counted at run time, an approval
//! gate's fields, and a workflow's `concurrency_key` and `when_full`. An SDK
//! that writes a field dagron does not take, or a shape it refuses, fails
//! here rather than at a user's first submit.

use std::path::Path;

use dagron_core::dag::DagGraph;

fn vector() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdks/spec-vector.json");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn the_sdks_spec_vector_is_a_workflow_dagron_takes() {
    let graph = DagGraph::from_yaml(&vector()).unwrap_or_else(|e| panic!("{e:#}"));
    let task = |name: &str| {
        graph
            .task_spec(name)
            .unwrap_or_else(|| panic!("no task '{name}' in the vector"))
    };

    // A step task is expanded into a leaf: the step's command, and its
    // `with:` handed over as JSON, never left on the stored task.
    let clean = task("clean");
    assert!(!clean.command.is_empty(), "the step supplies the command");
    assert!(clean.with.is_none(), "`with:` is not kept on a leaf");
    assert!(
        clean
            .env
            .iter()
            .any(|e| e.name == dagron_core::steps::WITH_ENV),
        "`with:` is handed to the step"
    );

    // The service keeps its secret by name, never a value.
    let test = task("test");
    let pw = &test.services[0].env[0];
    assert_eq!(
        pw.value_from.as_ref().map(|s| s.secret.as_str()),
        Some("db-password")
    );
    assert!(pw.value.is_empty());
    assert_eq!(test.env_from[0].task, "clean");

    let ship = task("ship");
    assert_eq!(ship.approvers, ["group:sre"]);
    assert!(ship.not_triggerer);

    assert_eq!(task("each").with_output_of.as_deref(), Some("shards"));
    // Filled from the run's parameters, as the rest of the spec is.
    assert_eq!(graph.spec.concurrency_key.as_deref(), Some("2026-11-01"));
}
