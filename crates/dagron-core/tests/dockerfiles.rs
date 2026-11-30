//! Every image that builds a crate has that crate's path dependencies.
//!
//! Most images copy all of `crates/`. A few copy crates one by one to keep
//! their build context small (dagron-api, dagron-gitops, the step images),
//! and those break at `cargo build` the day a crate they copy gains a path
//! dependency they were not told about. This holds each such Dockerfile to the
//! crates the manifests of the crates it copies name (and, in turn, theirs),
//! so a new dependency fails here rather than in a release.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn module() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The crates under `crates/` a crate depends on by path, and theirs.
fn path_deps(krate: &str, out: &mut BTreeSet<String>) {
    let manifest = std::fs::read_to_string(module().join("crates").join(krate).join("Cargo.toml")).unwrap();
    for line in manifest.lines() {
        if let Some(rest) = line.split("path = \"../").nth(1) {
            let dep = rest.split('"').next().unwrap().to_string();
            if out.insert(dep.clone()) {
                path_deps(&dep, out);
            }
        }
    }
}

/// Every Dockerfile in the module: `Dockerfile*` at its root and in `crates/*`
/// and `ee/` (where the private tree has it).
fn dockerfiles() -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut walk = vec![module()];
    while let Some(dir) = walk.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for e in entries.flatten() {
            let path = e.path();
            let name = e.file_name().to_string_lossy().to_string();
            if path.is_dir() {
                if !matches!(name.as_str(), "target" | "node_modules" | ".git" | "frontend" | "loadtest" | "examples") {
                    walk.push(path);
                }
            } else if name.starts_with("Dockerfile") {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

/// Whether a Dockerfile copies all of `crates/` (and so every crate in it).
fn copies_all_crates(text: &str) -> bool {
    text.lines().any(|l| {
        let mut words = l.split_whitespace();
        words.next() == Some("COPY") && words.next().is_some_and(|src| src.trim_end_matches('/') == "crates")
    })
}

/// Whether a COPY's sources name `crates/<krate>` itself (or a path in it):
/// not `crates/dagron-ci-exec` for `dagron-ci`, nor the destination.
fn copies(text: &str, krate: &str) -> bool {
    let dir = format!("crates/{krate}");
    text.lines().any(|l| {
        let words: Vec<&str> = l.split_whitespace().collect();
        words.first() == Some(&"COPY")
            && words.len() > 2
            && words[1..words.len() - 1]
                .iter()
                .any(|w| w.trim_end_matches('/') == dir || w.starts_with(&format!("{dir}/")))
    })
}

/// The crates a Dockerfile copies one at a time: each `crates/<name>` a COPY
/// names that is a crate of the module.
fn copied_crates(text: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for line in text.lines().filter(|l| l.trim_start().starts_with("COPY")) {
        for part in line.split("crates/").skip(1) {
            let name: String = part.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_').collect();
            if !name.is_empty() && module().join("crates").join(&name).join("Cargo.toml").is_file() {
                out.insert(name);
            }
        }
    }
    out
}

#[test]
fn an_image_that_copies_a_crate_copies_what_it_depends_on() {
    let mut needed = BTreeSet::new();
    path_deps("dagron-core", &mut needed);
    assert!(needed.contains("dagron-recipe") && needed.contains("dagron-crypto"), "{needed:?}");

    let mut checked = Vec::new();
    let mut missing = Vec::new();
    for file in dockerfiles() {
        let text = std::fs::read_to_string(&file).unwrap();
        if copies_all_crates(&text) {
            continue;
        }
        let copied = copied_crates(&text);
        for krate in &copied {
            let mut needed = BTreeSet::new();
            path_deps(krate, &mut needed);
            for dep in needed.iter().filter(|d| !copies(&text, d)) {
                missing.push(format!("{} copies crates/{krate} but not crates/{dep}, which it depends on", file.display()));
            }
        }
        if !copied.is_empty() {
            checked.push(file.strip_prefix(module()).unwrap_or(&file).display().to_string());
        }
    }
    // The api and gitops images, and the step images, copy crates one by one.
    let step_csv = module().join("crates/dagron-step-csv/Dockerfile");
    let text = std::fs::read_to_string(&step_csv).unwrap();
    assert!(copied_crates(&text).contains("dagron-files"), "the CSV step's image builds dagron-files");
    // By name, so an image that stops being checked is noticed.
    for image in ["crates/dagron-step-csv/Dockerfile", "crates/dagron-step-http/Dockerfile", "crates/dagron-step-sql/Dockerfile"] {
        assert!(checked.iter().any(|c| c == image), "{image} is not checked: {checked:?}");
    }
    assert!(!copies("COPY crates/dagron-ci-exec /app/crates/dagron-ci-exec", "dagron-ci"), "a crate whose name starts another's");
    assert!(!copies("COPY other /app/crates/dagron-ci", "dagron-ci"), "the destination");
    assert!(copies("COPY crates/dagron-ci/Cargo.toml ./Cargo.toml", "dagron-ci"));
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}
