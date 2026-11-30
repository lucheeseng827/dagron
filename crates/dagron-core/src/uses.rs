//! Template libraries: merging a spec's `use:` imports into its `templates:`.
//!
//! A saved workflow can serve as a **template library**: it declares
//! `templates:` (and, because `tasks:` is required, `tasks: []`) and other
//! workflows import from it instead of pasting the same sub-DAG into every spec:
//!
//! ```yaml
//! use:
//!   - iac-library              # every template the library declares
//!   - ci-library/build         # one template, plus the templates it calls
//! tasks:
//!   - { name: prod, template: tf_stage, arguments: { env: prod } }
//! ```
//!
//! Imports are resolved in YAML space, before the engine's parser runs: the
//! library's templates are appended to the spec's own `templates:` block and
//! `use:` is removed, so the engine never sees an import.
//!
//! This is the pure half, shared by every door a spec comes through: dagron-api
//! (save, submit, run) loads the libraries from the datastore, dagron-gitops
//! from the same sync or the datastore, and both merge here, so a spec that
//! imports is judged the same way whichever door it used.

use std::collections::HashMap;

use serde_yaml::Value;

/// The libraries a spec imports (the raw `use:` entries).
pub fn direct_uses(spec: &Value) -> Vec<String> {
    spec.get("use")
        .and_then(Value::as_sequence)
        .map(|s| s.iter().filter_map(|v| v.as_str().map(str::trim).map(str::to_string)).collect())
        .unwrap_or_default()
}

/// Split a `use:` entry into `(library, template)`.
pub fn split_use(entry: &str) -> Result<(&str, Option<&str>), String> {
    let (lib, tpl) = match entry.split_once('/') {
        Some((l, t)) => (l.trim(), Some(t.trim())),
        None => (entry.trim(), None),
    };
    if lib.is_empty() || tpl.is_some_and(str::is_empty) || tpl.is_some_and(|t| t.contains('/')) {
        return Err(format!(
            "`use:` entry '{entry}' is not valid — write `<library>` or `<library>/<template>`"
        ));
    }
    Ok((lib, tpl))
}

/// The library names a spec imports, sorted and without repeats: what the
/// caller has to load before [`merge_uses`].
pub fn library_names(spec: &Value) -> Result<Vec<String>, String> {
    let mut names = Vec::new();
    for e in direct_uses(spec) {
        names.push(split_use(&e)?.0.to_string());
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// One level only: a library that imports another would make a spec's
/// templates depend on a chain nobody can see from the spec.
pub fn check_library(name: &str, library: &Value) -> Result<(), String> {
    if direct_uses(library).is_empty() {
        Ok(())
    } else {
        Err(format!(
            "library '{name}' uses other libraries — a library must declare its templates \
             itself; import both libraries from the spec instead"
        ))
    }
}

fn str_field(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(str::to_string)
}

fn template_name(t: &Value) -> Option<String> {
    str_field(t, "name")
}

fn tasks_of(spec: &Value) -> &[Value] {
    spec.get("tasks").and_then(Value::as_sequence).map(|s| s.as_slice()).unwrap_or(&[])
}

/// The templates `name` needs from `lib`: itself and, transitively, every
/// sibling its tasks call with `template:`.
fn template_closure(lib: &str, templates: &[Value], name: &str) -> Result<Vec<String>, String> {
    let find = |n: &str| templates.iter().find(|t| template_name(t).as_deref() == Some(n));
    if find(name).is_none() {
        let have: Vec<String> = templates.iter().filter_map(template_name).collect();
        return Err(format!(
            "library '{lib}' has no template '{name}' (it declares: {})",
            if have.is_empty() { "none".to_string() } else { have.join(", ") }
        ));
    }
    let mut out: Vec<String> = Vec::new();
    let mut stack = vec![name.to_string()];
    while let Some(n) = stack.pop() {
        if out.contains(&n) {
            continue;
        }
        // A callee the library does not declare is left for the engine to
        // report as an unknown template, with the task that calls it.
        if let Some(t) = find(&n) {
            for task in tasks_of(t) {
                if let Some(callee) = str_field(task, "template") {
                    stack.push(callee);
                }
            }
            out.push(n);
        }
    }
    Ok(out)
}

/// Append the templates named by `root`'s `use:` to its `templates:` block and
/// drop `use:`. `libs` is every library the spec names, already loaded (and
/// each already held to [`check_library`]).
pub fn merge_uses(mut root: Value, libs: &HashMap<String, Value>) -> Result<Value, String> {
    let entries = direct_uses(&root);
    // template name -> the library it came from ("" for the spec's own).
    let mut owner: HashMap<String, String> = HashMap::new();
    if let Some(local) = root.get("templates").and_then(Value::as_sequence) {
        for t in local {
            if let Some(n) = template_name(t) {
                owner.insert(n, String::new());
            }
        }
    }
    let mut imported: Vec<Value> = Vec::new();
    for entry in &entries {
        let (lib, only) = split_use(entry)?;
        let spec = libs
            .get(lib)
            .ok_or_else(|| format!("`use:` names unknown workflow '{lib}' — save that library first"))?;
        let templates: &[Value] =
            spec.get("templates").and_then(Value::as_sequence).map(|s| s.as_slice()).unwrap_or(&[]);
        if templates.is_empty() {
            return Err(format!("`use:` names '{lib}', which declares no `templates:`"));
        }
        let wanted: Vec<String> = match only {
            Some(t) => template_closure(lib, templates, t)?,
            None => templates.iter().filter_map(template_name).collect(),
        };
        for name in wanted {
            match owner.get(&name) {
                Some(o) if o == lib => continue, // the same template imported twice
                Some(o) => {
                    let from = if o.is_empty() { "this spec".to_string() } else { format!("library '{o}'") };
                    return Err(format!(
                        "template '{name}' is defined by {from} and imported from library '{lib}' — \
                         rename one, or import only the templates you need with `use: {lib}/<template>`"
                    ));
                }
                None => {}
            }
            if let Some(t) = templates.iter().find(|t| template_name(t).as_deref() == Some(name.as_str())) {
                imported.push(t.clone());
                owner.insert(name, lib.to_string());
            }
        }
    }
    let map = root.as_mapping_mut().ok_or("spec must be a mapping")?;
    map.remove(Value::from("use"));
    let slot = map.entry(Value::from("templates")).or_insert_with(|| Value::Sequence(Vec::new()));
    match slot {
        Value::Sequence(seq) => seq.extend(imported),
        Value::Null => *slot = Value::Sequence(imported),
        _ => return Err("`templates:` must be a list".to_string()),
    }
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(yaml: &str) -> Value {
        serde_yaml::from_str(yaml).unwrap()
    }

    // The merge's behaviour is covered where it was first written, through
    // dagron-api's wrappers (crates/dagron-api/src/expand.rs); these cover what
    // only this module adds.

    #[test]
    fn library_names_are_sorted_without_repeats_and_drop_the_template() {
        let spec = v("use: [b, a/x, a, ' c ']\ntasks: []\n");
        assert_eq!(library_names(&spec).unwrap(), ["a", "b", "c"]);
        assert!(library_names(&v("use: [a/]\ntasks: []\n")).unwrap_err().contains("not valid"));
        assert!(library_names(&v("tasks: []\n")).unwrap().is_empty());
    }

    #[test]
    fn a_library_that_imports_is_refused() {
        assert!(check_library("lib", &v("tasks: []\ntemplates: []\n")).is_ok());
        let err = check_library("lib", &v("use: [other]\ntasks: []\n")).unwrap_err();
        assert!(err.contains("library 'lib' uses other libraries"), "{err}");
    }

    #[test]
    fn the_merged_spec_parses_with_the_engine() {
        let lib = v("name: lib\ntasks: []\ntemplates:\n  - name: t\n    tasks:\n      - { name: run, command: [\"true\"] }\n");
        let spec = v("name: p\nuse: [lib]\ntasks:\n  - { name: a, template: t }\n");
        let merged = merge_uses(spec, &HashMap::from([("lib".to_string(), lib)])).unwrap();
        let g = crate::dag::DagGraph::from_yaml(&serde_yaml::to_string(&merged).unwrap()).unwrap();
        assert_eq!(g.spec.name, "p");
    }
}
