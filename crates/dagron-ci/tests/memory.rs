//! What dagron-ci holds of a pipeline file, whoever wrote it: the chart gives
//! it 256 MiB. A test of its own binary, since what is measured is the most the
//! process ever held.
#![cfg(target_os = "linux")]

use dagron_ci::pipeline::{self, github, gitlab};

/// The most memory this process has held, in MiB.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"));
    let kib = line.unwrap().trim().trim_end_matches(" kB");
    kib.parse::<usize>().unwrap() / 1024
}

/// A list of one mapping, fifty deep, ninety-five times, named `&i`.
fn deep() -> String {
    let one = format!("{}1{}", "{a: ".repeat(50), "}".repeat(50));
    format!("&i [&m {one}{}]", ", *m".repeat(94))
}

/// `first` with that list in it, and `next` for each of thirty-nine more jobs
/// that name it again: some 3 KB.
fn small_file(first: &str, next: impl Fn(usize) -> String) -> String {
    let mut text = first.replace("LIST", &deep());
    (1..40).for_each(|n| text += &next(n));
    assert!(text.len() < 4_000, "{}", text.len());
    text
}

#[test]
fn a_small_file_is_held_in_little_memory() {
    let ours = small_file(
        "name: x\non: { push: {} }\ntasks:\n  - { name: t0, with_items: LIST, steps: [{ run: x }] }\n",
        |n| format!("  - {{ name: t{n}, with_items: *i, steps: [{{ run: x }}] }}\n"),
    );
    let theirs = small_file(
        "on: push\njobs:\n  j0: { runs-on: x, strategy: { matrix: { a: LIST } }, steps: [{ run: x }] }\n",
        |n| format!("  j{n}: {{ runs-on: x, strategy: {{ matrix: {{ a: *i }} }}, steps: [{{ run: x }}] }}\n"),
    );
    let labs = small_file("j0: { script: x, variables: { A: LIST } }\n", |n| {
        format!("j{n}: {{ script: x, variables: {{ A: *i }} }}\n")
    });
    let settings = small_file("github: { a: LIST }\n", |n| format!("b{n}: *i\n"));

    // One script, and thousands of jobs or lines that are it.
    let long = "x".repeat(50_000);
    let extends = format!(".b: {{ script: \"{long}\" }}\n{}", (0..9_000).map(|n| format!("j{n}: {{extends: .b}}\n")).collect::<String>());
    let names = format!(".b: {{ script: \"{long}\" }}\nj: {{ script: [{}] }}\n", "!reference [.b, script], ".repeat(8_000));

    let mut said = Vec::new();
    let mut read = |what: &str, problems: Option<String>| {
        eprintln!("{what}: {} MiB", peak());
        said.push((what.to_string(), problems.unwrap_or_default()));
    };
    let first = |p: Vec<pipeline::Problem>| p[0].to_string();
    read("a pipeline", pipeline::parse(&ours).err().map(first));
    read("a workflow", github::parse(&theirs, &Default::default()).err().map(first));
    read("a GitLab pipeline", gitlab::parse(&labs, &Default::default()).err().map(first));
    read("its includes", gitlab::local_includes(&labs).err());
    read("settings", github::settings(&settings).err().map(first));
    read("GitLab's settings", gitlab::settings_in(&settings).err().map(first));
    for (what, text) in [("templates", extends), ("references", names)] {
        let why = first(gitlab::parse(&text, &Default::default()).unwrap_err());
        eprintln!("{what}: {} MiB", peak());
        assert!(why.contains(&format!("its {what} make more than 16 MiB")), "{why}");
    }
    for (what, why) in said {
        assert!(why.contains("it comes to more than the 16 MiB"), "{what}: {why}");
    }
    assert!(peak() < 100, "{} MiB", peak());
}
