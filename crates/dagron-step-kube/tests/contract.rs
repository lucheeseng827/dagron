//! The step reads what dagron compiles: every `step: kube-action@1` task of
//! the golden workflows (`dagron-core/tests/fixtures/actions/`), with its
//! placeholders filled as a run fills them, is a `with:` this step takes,
//! and each task is where the step looks for that operation's artifacts.

use std::path::{Path, PathBuf};

use dagron_step_kube::with::With;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../dagron-core/tests/fixtures/actions")
}

/// `{{ name }}` filled as a run fills it: from the values the run is given,
/// and a parameter it is not given from the workflow's `parameters:`, its
/// default (an optional input left out of the run).
fn fill(text: &str, spec: &serde_yaml::Value, given: &[(&str, &str)]) -> String {
    let digest = "ab".repeat(32);
    let mut values: Vec<(String, String)> = [
        ("intent_id", "intent-1"),
        ("plan_run", "run-1"),
        ("plan_digest", digest.as_str()),
        ("apply_run", "run-2"),
        ("rolls_back_run", "run-0"),
        ("rolls_back_digest", digest.as_str()),
    ]
    .iter()
    .chain(given)
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    if let Some(defaults) = spec["parameters"].as_mapping() {
        for (k, v) in defaults {
            let k = k.as_str().unwrap().to_string();
            if !values.iter().any(|(n, _)| *n == k) {
                values.push((k, v.as_str().unwrap_or_default().to_string()));
            }
        }
    }
    values.iter().fold(text.to_string(), |t, (k, v)| {
        t.replace(&format!("{{{{ {k} }}}}"), v)
    })
}

#[test]
fn every_compiled_task_is_a_with_the_step_takes() {
    let mut seen = 0;
    let scale: &[(&str, &str)] = &[
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("replicas", "5"),
    ];
    // The drain run given no allow_local_storage, and one given true.
    let drain: &[(&str, &str)] = &[("node", "n1")];
    let drain_local: &[(&str, &str)] = &[("node", "n1"), ("allow_local_storage", "true")];
    for (file, given, local) in [
        ("k8s_scale.plan.yaml", scale, None),
        ("k8s_scale.apply.yaml", scale, None),
        ("k8s_scale.recover.yaml", scale, None),
        ("k8s_scale.plan_rollback.yaml", scale, None),
        ("k8s_cordon_drain.plan.yaml", drain, Some(false)),
        ("k8s_cordon_drain.apply.yaml", drain, Some(false)),
        ("k8s_cordon_drain.apply.yaml", drain_local, Some(true)),
    ] {
        let text = std::fs::read_to_string(fixtures().join(file)).unwrap();
        let spec: serde_yaml::Value = serde_yaml::from_str(&text).unwrap();
        for task in spec["tasks"].as_sequence().unwrap() {
            if task["step"].as_str() != Some("kube-action@1") {
                continue;
            }
            let json = serde_json::to_string(&task["with"]).unwrap();
            let with = With::parse(&fill(&json, &spec, given))
                .unwrap_or_else(|e| panic!("{file} {:?}: {e:#}", task["name"]));
            if let (Some(local), false) = (local, with.inputs.is_empty()) {
                assert_eq!(with.inputs().unwrap().allow_local_storage, local, "{file}");
            }
            assert_eq!(
                Some(with.op.task()),
                task["name"].as_str(),
                "{file}: the step looks for op {} under the task it is compiled as",
                with.op.as_str()
            );
            if !with.inputs.is_empty() {
                with.inputs().unwrap();
            }
            seen += 1;
        }
    }
    assert_eq!(
        seen,
        9 + 9 + 6 + 2 + 3,
        "three plan tasks and six apply tasks of each, the drain's apply twice; the scale's \
         recovery (two) and rollback plan (three)"
    );
}

#[test]
fn the_step_and_dagron_name_the_same_operations_and_classes() {
    // `OPS` and `Class` in dagron-core's action.rs, read as text: this crate
    // does not depend on dagron-core.
    let src = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../dagron-core/src/action.rs"),
    )
    .unwrap();
    for op in dagron_step_kube::with::Op::ALL {
        // One line, or the entry rustfmt breaks over three.
        assert!(
            src.contains(&format!("(\"{}\", &[", op.as_str()))
                || src.contains(&format!("    (\n        \"{}\",\n        &[", op.as_str())),
            "OPS has no '{}'",
            op.as_str()
        );
    }
    for class in dagron_step_kube::with::Class::ALL {
        assert!(
            src.contains(&format!("\"{}\"", class.as_str())),
            "{}",
            class.as_str()
        );
        for name in class.preconditions().iter().chain(class.checks()) {
            assert!(
                src.contains(&format!("\"{name}\"")),
                "action.rs has no '{name}'"
            );
        }
    }
    // The longest wait the compiler gives a step is the longest the step
    // takes: one number, on both sides.
    assert!(
        src.contains(&format!(
            "const MAX_STEP_WAIT_SECS: u64 = {};",
            with_underscores(dagron_step_kube::with::MAX_TIMEOUT_SECS)
        )),
        "action.rs' MAX_STEP_WAIT_SECS is not the step's MAX_TIMEOUT_SECS ({})",
        dagron_step_kube::with::MAX_TIMEOUT_SECS
    );
}

/// `86400` as Rust source writes it, `86_400`.
fn with_underscores(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push('_');
        }
        out.push(c);
    }
    out
}
