//! A step image runs what a task's `command` says, the same on every executor.
//!
//! The Docker executor keeps an image's ENTRYPOINT and gives it the task's
//! `command` as its arguments (`container_config` sets `cmd` and no
//! `entrypoint`), which dagron-ci's GitLab fleet relies on (docs/CI_RUNNERS.md:
//! a `gitlab/gitlab-runner` label says `command: [run-single, …]`). Kubernetes
//! sets the container's `command`, which replaces the entrypoint, and the local
//! executor runs the argv as it is.
//!
//! Every step's docs write `command: ["dagron-step-<x>", …]`. An ENTRYPOINT of
//! the binary turns that, on Docker alone, into `dagron-step-<x>
//! dagron-step-<x> …`: a step that reads a verb (`submit`, `graph`) is handed
//! its own name instead and refuses to start. So no step image sets one; each
//! makes its binary the default command, which a bare `docker run` still runs.

use std::path::{Path, PathBuf};

/// The instructions of a Dockerfile's last stage (the image that ships), with
/// comments dropped and continuation lines joined.
fn runtime_stage(text: &str) -> Vec<String> {
    let mut instructions: Vec<String> = Vec::new();
    let mut pending = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('#') || (line.is_empty() && pending.is_empty()) {
            continue;
        }
        match line.strip_suffix('\\') {
            Some(head) => {
                pending.push_str(head);
                pending.push(' ');
            }
            None => {
                pending.push_str(line);
                instructions.push(std::mem::take(&mut pending));
            }
        }
    }
    let last_from = instructions
        .iter()
        .rposition(|i| i.to_ascii_uppercase().starts_with("FROM "))
        .expect("a Dockerfile has a FROM");
    instructions.split_off(last_from)
}

fn keyword(instruction: &str) -> String {
    instruction.split_whitespace().next().unwrap_or("").to_ascii_uppercase()
}

/// Every step image's Dockerfile: `crates/dagron-step-*`, and the closed
/// `ee/` steps where that directory is present (it is not in the OSS mirror).
fn step_dockerfiles() -> Vec<PathBuf> {
    let module = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut found = Vec::new();
    for (dir, step) in [("crates", "dagron-step-"), ("ee", "dagron-step-")] {
        let Ok(entries) = std::fs::read_dir(module.join(dir)) else { continue };
        for entry in entries {
            let path = entry.unwrap().path();
            let is_step = path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(step));
            if is_step && path.join("Dockerfile").is_file() {
                found.push(path.join("Dockerfile"));
            }
        }
    }
    found.sort();
    found
}

#[test]
fn step_images_set_no_entrypoint_and_default_to_their_binary() {
    let dockerfiles = step_dockerfiles();
    assert!(
        dockerfiles.len() >= 4,
        "found {} step images under crates/; did they move? {dockerfiles:?}",
        dockerfiles.len()
    );
    for path in dockerfiles {
        let shown = path.display();
        let stage = runtime_stage(&std::fs::read_to_string(&path).unwrap());

        if let Some(entrypoint) = stage.iter().find(|i| keyword(i) == "ENTRYPOINT") {
            panic!(
                "{shown}: `{entrypoint}`. A step image sets no ENTRYPOINT: on the Docker \
                 executor it would be handed the task's `command`, so the documented \
                 `command: [\"<binary>\", …]` reaches the binary with its own name as its \
                 first argument. Make the binary the image's CMD instead."
            );
        }

        // The binary is what the stage copies into /usr/local/bin.
        let binary = stage
            .iter()
            .filter(|i| keyword(i) == "COPY")
            .filter_map(|i| i.split_whitespace().last())
            .find_map(|dest| dest.strip_prefix("/usr/local/bin/"))
            .unwrap_or_else(|| panic!("{shown}: the runtime stage copies no binary into /usr/local/bin"))
            .to_string();
        let cmd = stage
            .iter()
            .rev()
            .find(|i| keyword(i) == "CMD")
            .unwrap_or_else(|| panic!("{shown}: no CMD; a bare `docker run` would run nothing"));
        let first = cmd["CMD".len()..]
            .trim()
            .trim_start_matches('[')
            .split(',')
            .next()
            .map(|s| s.trim().trim_matches(|c| c == '"' || c == ']').to_string())
            .unwrap_or_default();
        assert!(
            first == binary || first == format!("/usr/local/bin/{binary}"),
            "{shown}: CMD runs {first:?}, not the step's binary {binary:?}"
        );
    }
}

#[test]
fn the_stage_reader_finds_the_last_stage_and_joins_continuations() {
    let stage = runtime_stage(
        "FROM rust AS builder\nENTRYPOINT [\"/x\"]\n# a comment\nFROM distroless\nCOPY --from=builder /a \\\n     /usr/local/bin/x\nCMD [\"/usr/local/bin/x\"]\n",
    );
    assert_eq!(
        stage,
        vec!["FROM distroless", "COPY --from=builder /a  /usr/local/bin/x", "CMD [\"/usr/local/bin/x\"]"]
    );
}
