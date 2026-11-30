//! Recipes as they sit in a dagron workflow file, for `test` and `preview`.
//!
//! A pipeline keeps its recipe in its workflow, in one of three places:
//!
//! - a step task's `with:`: `step: csv-clean`, `with: { recipe: … }`, as
//!   structure or as text;
//! - a task's env: `env: [{ name: CSV_RECIPE, value: | … }]`;
//! - a template call's arguments: `template: csv-clean`, `arguments: { recipe: | … }`
//!   (any template; it is the `recipe` argument that marks it).
//!
//! `{{ name }}` placeholders are filled from the workflow's `parameters:`
//! defaults, as a manual run of it would fill them, with dagron's own rule: one
//! pass, and a name it does not know is left as it was.

use serde_yaml::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    /// The task that carries the recipe.
    pub task: String,
    pub recipe: String,
    /// Placeholders no parameter filled, which the recipe will see literally.
    pub unfilled: Vec<String>,
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// `{{ key }}` -> `params[key]`, one pass; unknown keys stay, and are reported.
pub fn substitute(s: &str, params: &BTreeMap<String, String>) -> (String, Vec<String>) {
    let mut out = String::with_capacity(s.len());
    let mut unfilled = Vec::new();
    let mut rest = s;
    while let Some(open) = rest.find("{{") {
        out.push_str(&rest[..open]);
        let after = &rest[open + 2..];
        let Some(close) = after.find("}}") else {
            out.push_str(&rest[open..]);
            return (out, unfilled);
        };
        let key = after[..close].trim();
        match params.get(key) {
            Some(v) => out.push_str(v),
            None => {
                out.push_str(&rest[open..open + 2 + close + 2]);
                unfilled.push(key.to_string());
            }
        }
        rest = &after[close + 2..];
    }
    out.push_str(rest);
    (out, unfilled)
}

/// [`substitute`] in every string of a YAML value, as dagron fills a step
/// task's `with:`: each value on its own, so a parameter's value never changes
/// the structure around it.
fn substitute_value(v: &Value, params: &BTreeMap<String, String>, unfilled: &mut Vec<String>) -> Value {
    match v {
        Value::String(s) => {
            let (out, missing) = substitute(s, params);
            unfilled.extend(missing);
            Value::String(out)
        }
        Value::Sequence(items) => Value::Sequence(items.iter().map(|x| substitute_value(x, params, unfilled)).collect()),
        Value::Mapping(m) => {
            Value::Mapping(m.iter().map(|(k, x)| (k.clone(), substitute_value(x, params, unfilled))).collect())
        }
        other => other.clone(),
    }
}

/// A step task's recipe (`step: csv-clean`, `with: { recipe }`), filled in.
fn from_with(task: &Value, params: &BTreeMap<String, String>) -> Option<(String, Vec<String>)> {
    let step = task.get("step").and_then(Value::as_str)?;
    if step.split('@').next().map(str::trim) != Some("csv-clean") {
        return None;
    }
    let recipe = task.get("with")?.get("recipe")?;
    let mut unfilled = Vec::new();
    match recipe {
        Value::String(raw) => Some(substitute(raw, params)),
        structure => {
            let filled = substitute_value(structure, params, &mut unfilled);
            Some((serde_yaml::to_string(&filled).ok()?, unfilled))
        }
    }
}

/// Every recipe in a workflow file, in task order.
pub fn recipes(workflow: &str) -> Result<Vec<Found>, String> {
    let doc: Value = serde_yaml::from_str(workflow).map_err(|e| format!("is not YAML: {e}"))?;
    let params: BTreeMap<String, String> = doc
        .get("parameters")
        .and_then(Value::as_mapping)
        .map(|m| m.iter().filter_map(|(k, v)| Some((text(k)?, text(v)?))).collect())
        .unwrap_or_default();
    let tasks = doc.get("tasks").and_then(Value::as_sequence).ok_or("has no `tasks:` list")?;
    let mut found = Vec::new();
    for task in tasks {
        let name = task.get("name").and_then(text).unwrap_or_else(|| "?".into());
        let from_env = task.get("env").and_then(Value::as_sequence).and_then(|env| {
            env.iter()
                .find(|e| e.get("name").and_then(Value::as_str) == Some("CSV_RECIPE"))
                .and_then(|e| e.get("value").and_then(text))
        });
        let from_args = task.get("arguments").and_then(|a| a.get("recipe")).and_then(text);
        if let Some((recipe, unfilled)) = from_with(task, &params) {
            found.push(Found { task: name, recipe, unfilled });
        } else if let Some(raw) = from_env.or(from_args) {
            let (recipe, unfilled) = substitute(&raw, &params);
            found.push(Found { task: name, recipe, unfilled });
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_env_and_template_recipes_and_fills_parameters() {
        let wf = r#"
name: two
parameters: { ds: "2026-11-01", limit: 5 }
tasks:
  - name: raw
    command: ["sh", "-c", "true"]
  - name: clean
    template: csv-clean
    arguments:
      input: /data/a.csv
      recipe: |
        steps:
          - filter: { day: "== {{ ds }}", n: "<= {{ limit }}", x: "{{ nope }}" }
  - name: tidy
    env:
      - { name: OTHER, value: x }
      - name: CSV_RECIPE
        value: "- dedupe: [id]"
"#;
        let f = recipes(wf).unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].task, "clean");
        assert!(f[0].recipe.contains(r#"day: "== 2026-11-01", n: "<= 5""#), "{}", f[0].recipe);
        assert_eq!(f[0].unfilled, vec!["nope"]);
        assert_eq!(f[1], Found { task: "tidy".into(), recipe: "- dedupe: [id]".into(), unfilled: vec![] });
    }

    #[test]
    fn finds_a_step_tasks_recipe_as_structure_or_text() {
        let wf = r#"
name: s
parameters: { country: "US: mainland" }
tasks:
  - name: structured
    step: csv-clean
    with:
      input: a.csv
      output: b.csv
      recipe:
        steps:
          - filter: { country: "{{ country }}" }
  - name: text
    step: csv-clean@1
    with: { input: a, output: b, recipe: "- dedupe: [id]" }
  - name: other-step
    step: something-else
    with: { recipe: "- dedupe: [id]" }
"#;
        let f = recipes(wf).unwrap();
        assert_eq!(f.iter().map(|f| f.task.as_str()).collect::<Vec<_>>(), ["structured", "text"]);
        // Filled in the value, so the colon in it stays the value's.
        let r = dagron_recipe::parse(&f[0].recipe).unwrap();
        assert_eq!(r.steps[0].step.describe(), "filter country");
        assert!(f[0].recipe.contains("US: mainland"), "{}", f[0].recipe);
        assert_eq!(f[1].recipe, "- dedupe: [id]");
    }

    #[test]
    fn one_pass_like_dagron() {
        let p: BTreeMap<String, String> = [("a".to_string(), "{{ b }}".to_string()), ("b".to_string(), "x".to_string())].into();
        assert_eq!(substitute("{{a}}-{{ b }}", &p).0, "{{ b }}-x", "a value is not substituted again");
        assert!(recipes("tasks: 3").is_err());
    }
}
