//! A saved plan's `show -json`, from Terraform or OpenTofu, reduced to what the
//! plan changes and which of those changes wait on which.
//!
//! The output is `dagron.tfgraph.v1`: nodes are resources (one per resource
//! block, its `count`/`for_each` instances inside it), edges run from a
//! dependency to what depends on it. Resources the plan leaves alone are not
//! nodes, but a dependency through one is kept: `a → (unchanged) → b` is drawn
//! `a → b`, so hiding the unchanged middle never disconnects the graph.
//!
//! Each instance carries its change attribute by attribute (`diff`), masked
//! where Terraform's own plan output masks: a value the plan marks sensitive is
//! `(sensitive value)`, one not known until apply `(known after apply)`. The
//! plan's JSON holds sensitive values in the clear; this graph holds what
//! `plan.txt` holds. `graph --no-values` leaves the changes out altogether.
//!
//! Edges come from the plan's `configuration`: each resource's references and
//! `depends_on`, followed through module inputs (`var.*`) and outputs
//! (`module.x.out`). The plan JSON does not carry `locals`, so a dependency that
//! only passes through a local is not drawn.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Read;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub mod diff;
pub mod dot;

pub const FORMAT: &str = "dagron.tfgraph.v1";

#[derive(Deserialize)]
struct Plan {
    #[serde(default)]
    terraform_version: Option<String>,
    /// Present in every saved plan's JSON and in no state's: how a state's
    /// `show -json`, piped here by mistake, is told apart from an empty plan.
    #[serde(default)]
    planned_values: Option<Value>,
    #[serde(default)]
    resource_changes: Vec<ResourceChange>,
    #[serde(default)]
    configuration: Option<Value>,
    /// Each root output's change. Only the names and actions are kept.
    #[serde(default)]
    output_changes: BTreeMap<String, OutputChangeIn>,
}

#[derive(Deserialize)]
struct OutputChangeIn {
    actions: Vec<String>,
}

#[derive(Deserialize)]
struct ResourceChange {
    address: String,
    #[serde(default)]
    mode: String,
    #[serde(rename = "type")]
    kind: String,
    name: String,
    #[serde(default)]
    module_address: Option<String>,
    #[serde(default)]
    deposed: Option<String>,
    #[serde(default)]
    action_reason: Option<String>,
    /// Set when a `moved` block (or a refactor Terraform infers) gives the
    /// object a new address in this plan.
    #[serde(default)]
    previous_address: Option<String>,
    change: Change,
}

#[derive(Deserialize)]
struct Change {
    actions: Vec<String>,
    /// Set (Terraform 1.5+, OpenTofu 1.6+) when an `import` block brings the
    /// object under management in this plan.
    #[serde(default)]
    importing: Option<Value>,
    /// `before`, `after` and their masks, for [`diff::lines`].
    #[serde(flatten)]
    rest: Map<String, Value>,
}

#[derive(Serialize, Debug)]
pub struct Graph {
    pub format: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terraform_version: Option<String>,
    /// Instances by action, `no-op` included, so a reader can say "39 to add of
    /// 120" without the unchanged ones being nodes.
    pub summary: BTreeMap<&'static str, usize>,
    pub nodes: Vec<Node>,
    pub edges: Vec<Edge>,
    /// The root outputs the plan changes, by name. Never their values: an
    /// output marked sensitive or not, a value is what this keeps out.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<OutputChange>,
}

#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct OutputChange {
    pub name: String,
    pub action: &'static str,
}

#[derive(Serialize, Debug)]
pub struct Node {
    /// The resource's address with every instance key taken out, e.g.
    /// `module.net.aws_subnet.public`.
    pub id: String,
    pub mode: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    /// The changed instances' action when they agree, else `mixed`. An
    /// instance the plan leaves alone does not count: adding a third cluster
    /// beside two unchanged ones is a `create`.
    pub action: &'static str,
    pub instances: Vec<Instance>,
}

#[derive(Serialize, Debug)]
pub struct Instance {
    pub address: String,
    /// The instance keys in the address, e.g. `["az-a"]`, or `` for none.
    pub key: String,
    pub action: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The address the object had before this plan (a `moved` block): `move`
    /// when nothing else changes, beside the action when something does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub moved_from: Option<String>,
    /// The id an `import` block adopts the object by.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub import_id: Option<String>,
    /// The change, attribute by attribute; see [`diff`].
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub diff: Vec<diff::Line>,
    /// Unchanged attributes left out of `diff`, as Terraform says
    /// "(3 unchanged attributes hidden)".
    #[serde(skip_serializing_if = "is_zero")]
    pub unchanged: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Serialize, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Edge {
    pub source: String,
    pub target: String,
}

impl Graph {
    /// One line for the task's log, in the plan's own order.
    pub fn summary_line(&self) -> String {
        let n = |a| self.summary.get(a).copied().unwrap_or(0);
        let mut line = format!(
            "{} to create, {} to update, {} to replace, {} to delete",
            n("create"),
            n("update"),
            n("replace"),
            n("delete")
        );
        for extra in ["import", "move", "read", "forget", "unknown"] {
            if n(extra) > 0 {
                line.push_str(&format!(", {} to {extra}", n(extra)));
            }
        }
        if !self.outputs.is_empty() {
            line.push_str(&format!(", {} outputs changed", self.outputs.len()));
        }
        format!(
            "{line}; {} resources, {} edges",
            self.nodes.len(),
            self.edges.len()
        )
    }
}

/// How a graph is made.
pub struct Options {
    /// `false` (`--no-values`) leaves every instance's `diff` and import id out.
    pub values: bool,
    /// `terraform graph` / `tofu graph` output (`--dot`). Given, the edges come
    /// from it: it sees through `locals`, which the plan's JSON does not carry.
    pub dot: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            values: true,
            dot: None,
        }
    }
}

pub fn graph_from_reader(r: impl Read, opts: &Options) -> Result<Graph> {
    let plan: Plan = serde_json::from_reader(r).context("reading the plan's JSON")?;
    if plan.planned_values.is_none() {
        bail!(
            "not a plan's JSON: it has no `planned_values`. Give this `show -json <planfile>`, \
             not `show -json` of the state"
        );
    }
    // An empty graph (the command failed, and the task wrote nothing) is no
    // graph: the edges come from the plan's configuration instead.
    let dot = opts
        .dot
        .as_deref()
        .filter(|t| t.contains("->"))
        .map(dot::Deps::parse);
    Ok(build(plan, opts.values, dot))
}

fn action(c: &Change) -> &'static str {
    let a: Vec<&str> = c.actions.iter().map(String::as_str).collect();
    let base = match a.as_slice() {
        ["no-op"] => "no-op",
        ["create"] => "create",
        ["update"] => "update",
        ["delete"] => "delete",
        ["read"] => "read",
        ["delete", "create"] | ["create", "delete"] => "replace",
        ["forget"] => "forget",
        // Never `no-op`: an action this does not know must stay on the graph.
        _ => "unknown",
    };
    let importing = c.importing.as_ref().is_some_and(|v| !v.is_null());
    if importing && matches!(base, "no-op" | "update") {
        "import"
    } else {
        base
    }
}

/// An address split into itself with every `[...]` taken out, and those keys.
/// Quote-aware, so a `for_each` key holding `]` or `.` stays one key.
pub fn split_keys(addr: &str) -> (String, String) {
    let (mut bare, mut keys) = (String::new(), String::new());
    let (mut depth, mut quoted, mut escaped) = (0u32, false, false);
    for ch in addr.chars() {
        if depth == 0 {
            if ch == '[' {
                depth = 1;
                keys.push(ch);
            } else {
                bare.push(ch);
            }
            continue;
        }
        keys.push(ch);
        if quoted {
            match ch {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = false,
                _ => {}
            }
        } else {
            match ch {
                '"' => quoted = true,
                '[' => depth += 1,
                ']' => depth -= 1,
                _ => {}
            }
        }
    }
    (bare, keys)
}

fn join(module: &str, local: &str) -> String {
    if module.is_empty() {
        local.to_string()
    } else {
        format!("{module}.{local}")
    }
}

/// Every `references` list under `v`. Terraform lists `module.net` beside
/// `module.net.vpc_id` for one expression; the bare call would mean every
/// resource in the module, so it is dropped when a deeper reference names it.
fn refs(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Object(map) => {
            if let Some(Value::Array(list)) = map.get("references") {
                // Compared without instance keys: `module.net["a"]` and `module.net`
                // are both the bare call above `module.net["a"].vpc_id`.
                let list: Vec<(&str, String)> = list
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|r| (r, split_keys(r).0))
                    .collect();
                for (r, bare) in &list {
                    let deeper = format!("{bare}.");
                    let bare_call = bare.starts_with("module.") && bare.matches('.').count() == 1;
                    if !(bare_call && list.iter().any(|(_, o)| o.starts_with(&deeper))) {
                        out.push(r.to_string());
                    }
                }
            }
            for (k, child) in map {
                if k != "references" {
                    refs(child, out);
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|i| refs(i, out)),
        _ => {}
    }
}

fn depends_on(v: &Value) -> impl Iterator<Item = String> + '_ {
    v.get("depends_on")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_string)
}

/// The plan's `configuration`, indexed by module path (`` for the root,
/// `module.a.module.b` below it) and by resource address without keys.
#[derive(Default)]
struct Config<'a> {
    modules: HashMap<String, &'a Value>,
    /// A module path → its `module_calls` entry, and the path that calls it.
    calls: HashMap<String, (&'a Value, String)>,
    /// A resource address → the module path it is declared in, and its block.
    resources: HashMap<String, (String, &'a Value)>,
}

impl<'a> Config<'a> {
    fn new(configuration: Option<&'a Value>) -> Self {
        let mut c = Config::default();
        if let Some(root) = configuration.and_then(|v| v.get("root_module")) {
            c.index(root, String::new());
        }
        c
    }

    fn index(&mut self, module: &'a Value, path: String) {
        for r in module
            .get("resources")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let (Some(kind), Some(name)) = (
                r.get("type").and_then(Value::as_str),
                r.get("name").and_then(Value::as_str),
            ) else {
                continue;
            };
            let local = match r.get("mode").and_then(Value::as_str) {
                Some("data") => format!("data.{kind}.{name}"),
                _ => format!("{kind}.{name}"),
            };
            self.resources
                .insert(join(&path, &local), (path.clone(), r));
        }
        for (name, call) in module
            .get("module_calls")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            let child = join(&path, &format!("module.{name}"));
            self.calls.insert(child.clone(), (call, path.clone()));
            if let Some(m) = call.get("module") {
                self.index(m, child);
            }
        }
        self.modules.insert(path, module);
    }

    /// The resources `addr` depends on directly: its own references and
    /// `depends_on`, and those of every module call that encloses it.
    fn deps(&self, addr: &str) -> BTreeSet<String> {
        self.deps_at(addr, 0)
    }

    fn deps_at(&self, addr: &str, depth: u8) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let Some((module, block)) = self.resources.get(addr) else {
            return out;
        };
        let mut found = Vec::new();
        refs(block, &mut found);
        found.extend(depends_on(block));
        for r in &found {
            self.resolve(r, module, depth, &mut out);
        }
        let mut path = module.clone();
        while let Some((call, parent)) = self.calls.get(&path) {
            let mut found: Vec<String> = depends_on(call).collect();
            for key in ["count_expression", "for_each_expression"] {
                if let Some(e) = call.get(key) {
                    refs(e, &mut found);
                }
            }
            for r in &found {
                self.resolve(r, parent, depth, &mut out);
            }
            path = parent.clone();
        }
        out.remove(addr);
        out
    }

    /// What waiting on a whole module waits on, as Terraform draws it (the
    /// module's close node): the resources in it that nothing else in it
    /// depends on, and what its outputs read. Everything else in the module
    /// comes before one of those, so an edge from it would repeat a path the
    /// graph already has (OpenTofu 1.13.9's `tofu graph`, checked by the lab).
    fn exits(&self, module: &str, depth: u8) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        if depth > 32 {
            return out;
        }
        let below = format!("{module}.");
        let inside: Vec<&String> = self
            .resources
            .iter()
            .filter(|(_, (m, _))| m == module || m.starts_with(&below))
            .map(|(a, _)| a)
            .collect();
        let fed: BTreeSet<String> = inside
            .iter()
            .flat_map(|a| self.deps_at(a, depth + 1))
            .collect();
        out.extend(inside.into_iter().filter(|a| !fed.contains(*a)).cloned());
        let outputs = self
            .modules
            .get(module)
            .and_then(|m| m.get("outputs"))
            .and_then(Value::as_object);
        for o in outputs.into_iter().flat_map(|o| o.values()) {
            let mut found = Vec::new();
            refs(o, &mut found);
            for r in &found {
                self.resolve(r, module, depth + 1, &mut out);
            }
        }
        out
    }

    /// The resources a reference written in `module` stands for.
    fn resolve(&self, reference: &str, module: &str, depth: u8, out: &mut BTreeSet<String>) {
        // A module that passes a value back into itself cannot recurse forever.
        if depth > 32 {
            return;
        }
        let (bare, _) = split_keys(reference);
        let parts: Vec<&str> = bare.split('.').collect();
        let mut add = |local: String| {
            let full = join(module, &local);
            if self.resources.contains_key(&full) {
                out.insert(full);
            }
        };
        match parts.as_slice() {
            ["var", name, ..] => {
                let Some((call, parent)) = self.calls.get(module) else {
                    return;
                };
                let mut found = Vec::new();
                if let Some(e) = call.get("expressions").and_then(|e| e.get(*name)) {
                    refs(e, &mut found);
                }
                for r in &found {
                    self.resolve(r, parent, depth + 1, out);
                }
            }
            ["module", call, rest @ ..] => {
                let child = join(module, &format!("module.{call}"));
                match rest.first() {
                    Some(output) => {
                        let mut found = Vec::new();
                        let o = self
                            .modules
                            .get(&child)
                            .and_then(|m| m.get("outputs"))
                            .and_then(|o| o.get(*output));
                        if let Some(o) = o {
                            refs(o, &mut found);
                        }
                        for r in &found {
                            self.resolve(r, &child, depth + 1, out);
                        }
                    }
                    // `depends_on = [module.x]`: all of it, by way of its exits.
                    None => out.extend(self.exits(&child, depth + 1)),
                }
            }
            ["data", kind, name, ..] => add(format!("data.{kind}.{name}")),
            ["local" | "each" | "count" | "path" | "terraform" | "self", ..] => {}
            [kind, name, ..] => add(format!("{kind}.{name}")),
            _ => {}
        }
    }
}

fn build(plan: Plan, values: bool, dot: Option<dot::Deps>) -> Graph {
    let mut summary: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut nodes: Vec<Node> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    for rc in plan.resource_changes {
        let act = match action(&rc.change) {
            "no-op" if rc.previous_address.is_some() => "move",
            a => a,
        };
        *summary.entry(act).or_default() += 1;
        let (id, mut key) = split_keys(&rc.address);
        if let Some(d) = &rc.deposed {
            key.push_str(&format!(" deposed {d}"));
        }
        let i = *at.entry(id.clone()).or_insert_with(|| {
            nodes.push(Node {
                id: id.clone(),
                mode: rc.mode.clone(),
                kind: rc.kind.clone(),
                name: rc.name.clone(),
                module: rc.module_address.as_deref().map(|m| split_keys(m).0),
                action: act,
                instances: Vec::new(),
            });
            nodes.len() - 1
        });
        let node = &mut nodes[i];
        let (diff, unchanged) = if values {
            diff::lines(&rc.change.rest, act)
        } else {
            (Vec::new(), 0)
        };
        // The ID an import adopts is the object's own, as `plan` prints it: a value
        // like the diff's, so `--no-values` leaves it out with them.
        let import_id = rc
            .change
            .importing
            .as_ref()
            .filter(|_| values)
            .and_then(|i| i.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string);
        node.instances.push(Instance {
            address: rc.address,
            key,
            action: act,
            reason: rc.action_reason,
            moved_from: rc.previous_address,
            import_id,
            diff,
            unchanged,
        });
    }
    nodes.retain(|n| n.instances.iter().any(|i| i.action != "no-op"));
    for n in &mut nodes {
        let mut changed = n
            .instances
            .iter()
            .map(|i| i.action)
            .filter(|a| *a != "no-op");
        let first = changed.next().unwrap_or("no-op");
        n.action = if changed.all(|a| a == first) {
            first
        } else {
            "mixed"
        };
    }

    let config = Config::new(plan.configuration.as_ref());
    let changed: BTreeSet<&str> = nodes.iter().map(|n| n.id.as_str()).collect();
    let mut deps_of: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut edges = BTreeSet::new();
    for target in &changed {
        // Walk back through unchanged resources until a changed one is met.
        let mut seen = BTreeSet::new();
        let mut stack: Vec<String> = vec![target.to_string()];
        while let Some(at) = stack.pop() {
            let deps = deps_of
                .entry(at.clone())
                .or_insert_with(|| match &dot {
                    Some(d) => d.of(&at),
                    None => config.deps(&at),
                })
                .clone();
            for d in deps {
                if d == *target || !seen.insert(d.clone()) {
                    continue;
                }
                if changed.contains(d.as_str()) {
                    edges.insert(Edge {
                        source: d,
                        target: target.to_string(),
                    });
                } else {
                    stack.push(d);
                }
            }
        }
    }

    let outputs = plan
        .output_changes
        .into_iter()
        .filter_map(|(name, o)| {
            let a = action(&Change {
                actions: o.actions,
                importing: None,
                rest: Map::new(),
            });
            (a != "no-op").then_some(OutputChange { name, action: a })
        })
        .collect();

    Graph {
        format: FORMAT,
        terraform_version: plan.terraform_version,
        summary,
        nodes,
        edges: reduce(edges),
        outputs,
    }
}

/// Drops an edge another path already implies (`a → c` beside `a → b → c`),
/// as `terraform graph` draws: on a module-heavy plan the implied edges are
/// most of them, and they say nothing the path does not.
fn reduce(edges: BTreeSet<Edge>) -> Vec<Edge> {
    let mut succ: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in &edges {
        succ.entry(e.source.as_str())
            .or_default()
            .push(e.target.as_str());
    }
    let implied = |e: &Edge| {
        // Is the target reachable from the source without this edge?
        let mut stack: Vec<&str> = succ[e.source.as_str()]
            .iter()
            .copied()
            .filter(|t| *t != e.target)
            .collect();
        let mut seen: BTreeSet<&str> = stack.iter().copied().collect();
        while let Some(n) = stack.pop() {
            if n == e.target {
                return true;
            }
            for &m in succ.get(n).into_iter().flatten() {
                if seen.insert(m) {
                    stack.push(m);
                }
            }
        }
        false
    };
    let keep: Vec<bool> = edges.iter().map(|e| !implied(e)).collect();
    edges
        .into_iter()
        .zip(keep)
        .filter_map(|(e, k)| k.then_some(e))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rc(address: &str, kind: &str, name: &str, actions: &[&str]) -> Value {
        json!({ "address": address, "mode": "managed", "type": kind, "name": name, "change": { "actions": actions } })
    }

    fn r(kind: &str, name: &str, exprs: Value) -> Value {
        json!({ "mode": "managed", "type": kind, "name": name, "expressions": exprs })
    }

    fn refs_to(list: &[&str]) -> Value {
        json!({ "references": list })
    }

    /// A root VPC; two subnets in it; a route table the plan leaves alone and a
    /// route through it; a module fed the VPC id whose security group uses it
    /// (and a rule beside it that nothing outside reads);
    /// an instance using the module's output; a bucket being imported; a
    /// replaced key; a deleted orphan that no configuration declares.
    fn plan() -> Value {
        let mut net_mod = rc(
            "module.net[\"a\"].aws_security_group.sg",
            "aws_security_group",
            "sg",
            &["create"],
        );
        net_mod["module_address"] = json!("module.net[\"a\"]");
        let mut net_rule = rc(
            "module.net[\"a\"].aws_security_group_rule.extra",
            "aws_security_group_rule",
            "extra",
            &["create"],
        );
        net_rule["module_address"] = json!("module.net[\"a\"]");
        let mut bucket = rc("aws_s3_bucket.logs", "aws_s3_bucket", "logs", &["no-op"]);
        bucket["change"]["importing"] = json!({ "id": "logs" });
        let mut key = rc("aws_kms_key.k", "aws_kms_key", "k", &["delete", "create"]);
        key["action_reason"] = json!("replace_because_cannot_update");
        json!({
            "format_version": "1.2",
            "terraform_version": "1.9.8",
            "planned_values": {},
            "resource_changes": [
                rc("aws_vpc.main", "aws_vpc", "main", &["create"]),
                rc("aws_subnet.public[\"az-a\"]", "aws_subnet", "public", &["create"]),
                rc("aws_subnet.public[\"az-b\"]", "aws_subnet", "public", &["create"]),
                rc("aws_route_table.rt", "aws_route_table", "rt", &["no-op"]),
                rc("aws_route.r", "aws_route", "r", &["create"]),
                net_mod,
                net_rule,
                rc("aws_instance.web", "aws_instance", "web", &["update"]),
                bucket,
                key,
                rc("aws_eip.old", "aws_eip", "old", &["delete"]),
            ],
            "configuration": { "root_module": {
                "resources": [
                    r("aws_vpc", "main", json!({})),
                    r("aws_subnet", "public", json!({ "vpc_id": refs_to(&["aws_vpc.main.id", "aws_vpc.main"]) })),
                    r("aws_route_table", "rt", json!({ "vpc_id": refs_to(&["aws_vpc.main.id", "aws_vpc.main"]) })),
                    r("aws_route", "r", json!({ "route_table_id": refs_to(&["aws_route_table.rt.id", "aws_route_table.rt"]) })),
                    r("aws_instance", "web", json!({
                        "vpc_security_group_ids": refs_to(&["module.net[\"a\"].sg_id", "module.net[\"a\"]", "module.net"]),
                        "tags": { "references": ["local.tags"] }
                    })),
                    r("aws_s3_bucket", "logs", json!({})),
                    r("aws_kms_key", "k", json!({})),
                ],
                "module_calls": { "net": {
                    "source": "./net",
                    "for_each_expression": refs_to(&["local.envs"]),
                    "expressions": { "vpc_id": refs_to(&["aws_vpc.main.id", "aws_vpc.main"]) },
                    "module": {
                        "resources": [
                            r("aws_security_group", "sg", json!({ "vpc_id": refs_to(&["var.vpc_id"]) })),
                            r("aws_security_group_rule", "extra", json!({})),
                        ],
                        "outputs": { "sg_id": { "expression": refs_to(&["aws_security_group.sg.id", "aws_security_group.sg"]) } }
                    }
                }}
            }}
        })
    }

    fn graph() -> Graph {
        graph_from_reader(plan().to_string().as_bytes(), &Options::default()).unwrap()
    }

    fn edges(g: &Graph) -> Vec<(&str, &str)> {
        g.edges
            .iter()
            .map(|e| (e.source.as_str(), e.target.as_str()))
            .collect()
    }

    #[test]
    fn instances_group_under_their_resource() {
        let g = graph();
        let subnet = g
            .nodes
            .iter()
            .find(|n| n.id == "aws_subnet.public")
            .unwrap();
        assert_eq!(subnet.action, "create");
        let keys: Vec<&str> = subnet.instances.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(keys, ["[\"az-a\"]", "[\"az-b\"]"]);
        let sg = g
            .nodes
            .iter()
            .find(|n| n.id == "module.net.aws_security_group.sg")
            .unwrap();
        assert_eq!(sg.module.as_deref(), Some("module.net"));
        assert_eq!(sg.instances[0].key, "[\"a\"]");
    }

    #[test]
    fn actions_and_summary() {
        let g = graph();
        let act = |id: &str| g.nodes.iter().find(|n| n.id == id).map(|n| n.action);
        assert_eq!(act("aws_s3_bucket.logs"), Some("import"));
        assert_eq!(act("aws_kms_key.k"), Some("replace"));
        assert_eq!(act("aws_eip.old"), Some("delete"));
        // Unchanged resources are counted but are not nodes.
        assert_eq!(act("aws_route_table.rt"), None);
        assert_eq!(g.summary.get("no-op"), Some(&1));
        assert_eq!(g.summary.get("create"), Some(&6));
        let kms = g.nodes.iter().find(|n| n.id == "aws_kms_key.k").unwrap();
        assert_eq!(
            kms.instances[0].reason.as_deref(),
            Some("replace_because_cannot_update")
        );
        assert_eq!(
            g.summary_line(),
            "6 to create, 1 to update, 1 to replace, 1 to delete, 1 to import; 9 resources, 4 edges"
        );
    }

    #[test]
    fn edges_follow_references_modules_and_unchanged_resources() {
        let g = graph();
        assert_eq!(
            edges(&g),
            [
                ("aws_vpc.main", "aws_route.r"), // through the unchanged route table
                ("aws_vpc.main", "aws_subnet.public"),
                ("aws_vpc.main", "module.net.aws_security_group.sg"), // var.vpc_id
                ("module.net.aws_security_group.sg", "aws_instance.web"), // module output, not every resource in it
            ]
        );
    }

    #[test]
    fn depends_on_a_module_waits_on_its_exits() {
        let mut p = plan();
        p["configuration"]["root_module"]["resources"][6]["depends_on"] = json!(["module.net"]);
        let g = graph_from_reader(p.to_string().as_bytes(), &Options::default()).unwrap();
        // Nothing in module.net depends on either, so both are exits.
        assert!(edges(&g).contains(&("module.net.aws_security_group.sg", "aws_kms_key.k")));
        assert!(edges(&g).contains(&("module.net.aws_security_group_rule.extra", "aws_kms_key.k")));

        // Make the rule read the group: the group is no exit any more, the rule
        // is, and waiting on the module draws one edge, not one per resource.
        p["configuration"]["root_module"]["module_calls"]["net"]["module"]["resources"][1]
            ["expressions"] = json!({ "security_group_id": refs_to(&["aws_security_group.sg.id", "aws_security_group.sg"]) });
        p["configuration"]["root_module"]["module_calls"]["net"]["module"]["outputs"] = json!({});
        let g = graph_from_reader(p.to_string().as_bytes(), &Options::default()).unwrap();
        let into_kms: Vec<_> = edges(&g)
            .into_iter()
            .filter(|(_, t)| *t == "aws_kms_key.k")
            .collect();
        assert_eq!(
            into_kms,
            [("module.net.aws_security_group_rule.extra", "aws_kms_key.k")]
        );
    }

    #[test]
    fn a_graph_given_replaces_the_configurations_edges_and_an_empty_one_does_not() {
        // The configuration says vpc -> subnet; a graph saying lb -> web is believed instead.
        let dot =
            r#"digraph { "[root] aws_instance.web (expand)" -> "[root] aws_vpc.main (expand)" }"#;
        let opts = Options {
            values: true,
            dot: Some(dot.into()),
        };
        let g = graph_from_reader(plan().to_string().as_bytes(), &opts).unwrap();
        assert_eq!(edges(&g), [("aws_vpc.main", "aws_instance.web")]);
        // A graph command that failed leaves an empty file: the plan's own edges stand.
        let opts = Options {
            values: true,
            dot: Some(String::new()),
        };
        let g = graph_from_reader(plan().to_string().as_bytes(), &opts).unwrap();
        assert_eq!(g.edges.len(), 4);
    }

    #[test]
    fn keys_split_with_quotes_and_nesting() {
        assert_eq!(
            split_keys(r#"module.a["x.y]"].b.c[0]"#),
            ("module.a.b.c".to_string(), r#"["x.y]"][0]"#.to_string())
        );
        assert_eq!(
            split_keys(r#"a.b["q\"]"]"#),
            ("a.b".to_string(), r#"["q\"]"]"#.to_string())
        );
    }

    #[test]
    fn state_json_is_refused() {
        let err = graph_from_reader(
            json!({ "values": {} }).to_string().as_bytes(),
            &Options::default(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("planned_values"), "{err}");
    }

    #[test]
    fn an_unknown_action_stays_on_the_graph() {
        let mut p = plan();
        p["resource_changes"][3]["change"]["actions"] = json!(["create", "forget"]);
        let g = graph_from_reader(p.to_string().as_bytes(), &Options::default()).unwrap();
        assert_eq!(
            g.nodes
                .iter()
                .find(|n| n.id == "aws_route_table.rt")
                .map(|n| n.action),
            Some("unknown")
        );
    }

    #[test]
    fn sensitive_values_never_reach_the_graph() {
        let mut p = plan();
        p["resource_changes"][0]["change"]["after"] =
            json!({ "password": "hunter2", "name": "main" });
        p["resource_changes"][0]["change"]["after_sensitive"] = json!({ "password": true });
        let out = serde_json::to_string(
            &graph_from_reader(p.to_string().as_bytes(), &Options::default()).unwrap(),
        )
        .unwrap();
        assert!(!out.contains("hunter2"));
        assert!(
            out.contains("(sensitive value)") && out.contains(r#"\"main\""#),
            "{out}"
        );
        let bare = serde_json::to_string(
            &graph_from_reader(
                p.to_string().as_bytes(),
                &Options {
                    values: false,
                    dot: None,
                },
            )
            .unwrap(),
        )
        .unwrap();
        assert!(
            !bare.contains("main\\\"") && !bare.contains("\"diff\""),
            "{bare}"
        );
        // The bucket being imported: its ID is a value, and goes with them.
        assert!(out.contains(r#""import_id":"logs""#), "{out}");
        assert!(!bare.contains("import_id"), "{bare}");
    }
}
