//! Edges from `terraform graph` or `tofu graph`, for `graph --dot`.
//!
//! The plan's JSON has no `locals`, so a dependency that only passes through
//! one is invisible to it. The graph command's output resolves them. Two shapes
//! are read:
//!
//! - `tofu graph` (OpenTofu 1.13): every node, `"[root] aws_vpc.main (expand)"`,
//!   with variables, locals, outputs, module expand and close nodes, and
//!   providers between the resources.
//! - `terraform graph` (Terraform 1.7+): resources only, `"aws_vpc.main"`, the
//!   dependencies already resolved between them.
//!
//! An edge `"A" -> "B"` says A depends on B in both. A resource's dependencies
//! are the resources reached from it through anything that is not one, stopping
//! at providers. Addresses only: a graph holds no values.

use std::collections::{BTreeSet, HashMap};

/// Each resource's direct dependencies, by address without instance keys.
pub struct Deps(HashMap<String, BTreeSet<String>>);

impl Deps {
    pub fn parse(text: &str) -> Self {
        let mut succ: HashMap<String, Vec<String>> = HashMap::new();
        for line in text.lines() {
            let Some((from, to)) = line.split_once("->") else {
                continue;
            };
            let (Some(a), Some(b)) = (quoted(from), quoted(to)) else {
                continue;
            };
            succ.entry(a).or_default().push(b);
        }
        let mut deps = HashMap::new();
        for node in succ.keys() {
            let Some(addr) = resource(node) else { continue };
            let mut found = BTreeSet::new();
            let mut seen = BTreeSet::new();
            let mut stack: Vec<&String> = succ[node].iter().collect();
            while let Some(n) = stack.pop() {
                if !seen.insert(n) || stops(n) {
                    continue;
                }
                match resource(n) {
                    Some(r) => {
                        if r != addr {
                            found.insert(r);
                        }
                    }
                    None => stack.extend(succ.get(n).into_iter().flatten()),
                }
            }
            deps.entry(addr).or_insert_with(BTreeSet::new).extend(found);
        }
        Deps(deps)
    }

    pub fn of(&self, addr: &str) -> BTreeSet<String> {
        self.0.get(addr).cloned().unwrap_or_default()
    }
}

/// The first `"..."` in `s`, unescaped.
fn quoted(s: &str) -> Option<String> {
    let start = s.find('"')? + 1;
    let mut out = String::new();
    let mut chars = s[start..].chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.push(chars.next()?),
            '"' => return Some(out),
            c => out.push(c),
        }
    }
    None
}

fn stops(node: &str) -> bool {
    let n = node.strip_prefix("[root] ").unwrap_or(node);
    n.starts_with("provider") || n == "root"
}

/// The resource a node stands for, or None for anything else.
fn resource(node: &str) -> Option<String> {
    let n = node.strip_prefix("[root] ").unwrap_or(node);
    let addr = match n.rsplit_once(" (") {
        Some((a, "expand)")) => a,
        Some(_) => return None, // (close), (expand, reference), …
        None => n,
    };
    let mut tail = addr;
    while let Some(rest) = tail.strip_prefix("module.") {
        tail = rest.split_once('.')?.1;
    }
    let parts: Vec<&str> = tail.split('.').collect();
    let is_resource = match parts.as_slice() {
        ["var" | "local" | "output" | "provider" | "module", ..] => false,
        ["data", _, _] => true,
        [_, _] => true,
        _ => false,
    };
    (is_resource && !tail.contains('[') && !tail.starts_with("provider")).then(|| addr.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tofu_graph_is_read_through_locals_and_modules() {
        let dot = r#"digraph {
        "[root] local_file.inventory (expand)" -> "[root] local.endpoints (expand)"
        "[root] local.endpoints (expand)" -> "[root] module.cluster (close)"
        "[root] module.cluster (close)" -> "[root] module.cluster.output.endpoint (expand)"
        "[root] module.cluster.output.endpoint (expand)" -> "[root] module.cluster.terraform_data.cp (expand)"
        "[root] module.cluster (close)" -> "[root] module.cluster.terraform_data.pool (expand)"
        "[root] module.cluster.terraform_data.pool (expand)" -> "[root] module.cluster.terraform_data.cp (expand)"
        "[root] module.cluster.terraform_data.cp (expand)" -> "[root] provider[\"registry.opentofu.org/hashicorp/random\"]"
        "[root] data.local_file.x (expand)" -> "[root] local_file.inventory (expand)"
        }"#;
        let d = Deps::parse(dot);
        assert_eq!(
            d.of("local_file.inventory").into_iter().collect::<Vec<_>>(),
            [
                "module.cluster.terraform_data.cp",
                "module.cluster.terraform_data.pool"
            ]
        );
        assert_eq!(
            d.of("data.local_file.x").into_iter().collect::<Vec<_>>(),
            ["local_file.inventory"]
        );
        assert!(
            d.of("module.cluster.terraform_data.cp").is_empty(),
            "a provider is no dependency"
        );
    }

    #[test]
    fn terraform_graph_is_read_as_it_is() {
        let dot = r#"digraph G {
          rankdir = "RL";
          "local_file.inventory" -> "module.cluster.terraform_data.node_pool";
          subgraph "cluster_module.app" {
            "module.app.terraform_data.service" -> "module.app.random_password.t";
          }
        }"#;
        let d = Deps::parse(dot);
        assert_eq!(
            d.of("local_file.inventory").into_iter().collect::<Vec<_>>(),
            ["module.cluster.terraform_data.node_pool"]
        );
        assert_eq!(
            d.of("module.app.terraform_data.service")
                .into_iter()
                .collect::<Vec<_>>(),
            ["module.app.random_password.t"]
        );
    }
}
