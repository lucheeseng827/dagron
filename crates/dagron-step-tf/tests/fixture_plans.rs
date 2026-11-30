//! The graph of two plans OpenTofu really wrote (`fixtures/README.md` has the
//! configuration). The edges are the ones `tofu graph` draws between them.

use dagron_step_tf::{graph_from_reader, Graph, Options};

fn graph(name: &str) -> Graph {
    let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    graph_from_reader(std::fs::File::open(path).unwrap(), &Options::default()).unwrap()
}

fn edges(g: &Graph) -> Vec<(&str, &str)> {
    g.edges
        .iter()
        .map(|e| (e.source.as_str(), e.target.as_str()))
        .collect()
}

fn action<'a>(g: &'a Graph, id: &str) -> Option<&'a str> {
    g.nodes.iter().find(|n| n.id == id).map(|n| n.action)
}

#[test]
fn a_first_plan_with_a_module_a_for_each_and_an_import() {
    let g = graph("tofu-1.13-create.json");
    assert_eq!(
        g.summary_line(),
        "7 to create, 0 to update, 0 to replace, 0 to delete, 1 to import; 7 resources, 5 edges"
    );
    assert_eq!(action(&g, "random_id.legacy"), Some("import"));
    assert_eq!(
        edges(&g),
        [
            ("module.net.terraform_data.sg", "terraform_data.lb"),
            ("random_pet.stack", "terraform_data.vpc"),
            ("terraform_data.public_subnet", "terraform_data.lb"),
            ("terraform_data.vpc", "module.net.terraform_data.sg"),
            ("terraform_data.vpc", "terraform_data.public_subnet"),
        ]
    );
}

#[test]
fn a_change_with_a_replace_and_a_removed_key() {
    let g = graph("tofu-1.13-change.json");
    assert_eq!(
        g.summary_line(),
        "0 to create, 2 to update, 1 to replace, 1 to delete; 3 resources, 2 edges"
    );
    assert_eq!(action(&g, "terraform_data.vpc"), Some("replace"));
    let subnet = g
        .nodes
        .iter()
        .find(|n| n.id == "terraform_data.public_subnet")
        .unwrap();
    assert_eq!(subnet.action, "mixed");
    let removed = &subnet.instances[1];
    assert_eq!(
        (
            removed.key.as_str(),
            removed.action,
            removed.reason.as_deref()
        ),
        ("[\"az-b\"]", "delete", Some("delete_because_each_key"))
    );
    // `lb` is unchanged, so it is no node and no edge reaches it.
    assert_eq!(
        edges(&g),
        [
            ("terraform_data.vpc", "module.net.terraform_data.sg"),
            ("terraform_data.vpc", "terraform_data.public_subnet"),
        ]
    );
}

/// One instance's diff as `plan` prints it.
fn printed(g: &Graph, address: &str) -> Vec<String> {
    let i = g
        .nodes
        .iter()
        .flat_map(|n| &n.instances)
        .find(|i| i.address == address)
        .unwrap();
    i.diff
        .iter()
        .map(|l| match (&l.before, &l.after) {
            (Some(b), Some(a)) => format!("{} {} = {b} -> {a}", l.op, l.path),
            (Some(v), None) | (None, Some(v)) => format!("{} {} = {v}", l.op, l.path),
            (None, None) => format!("{} {}", l.op, l.path),
        } + if l.forces { " # forces replacement" } else { "" })
        .collect()
}

#[test]
fn the_diffs_say_what_tofu_plan_says() {
    let g = graph("tofu-1.13-change.json");
    // `tofu plan`: "-/+ terraform_data.vpc must be replaced", triggers_replace added.
    let vpc = printed(&g, "terraform_data.vpc");
    assert!(
        vpc.contains(&"+ triggers_replace = \"v2\" # forces replacement".to_string()),
        "{vpc:?}"
    );
    assert!(
        vpc.iter()
            .any(|l| l.starts_with("~ output = ") && l.ends_with("-> (known after apply)")),
        "{vpc:?}"
    );
    let az_a = printed(&g, "terraform_data.public_subnet[\"az-a\"]");
    assert!(
        !az_a.is_empty()
            && az_a
                .iter()
                .all(|l| l.starts_with("~ input") || l.starts_with("~ output")),
        "{az_a:?}"
    );
    let az_b = printed(&g, "terraform_data.public_subnet[\"az-b\"]");
    assert!(
        az_b.iter().all(|l| l.starts_with("- ")) && !az_b.is_empty(),
        "{az_b:?}"
    );

    let g = graph("tofu-1.13-create.json");
    let legacy = g.nodes.iter().find(|n| n.id == "random_id.legacy").unwrap();
    assert_eq!(legacy.instances[0].import_id.as_deref(), Some("p-9hUg"));
    assert!(printed(&g, "random_id.legacy").contains(&"  b64_url = \"p-9hUg\"".to_string()));
    assert!(printed(&g, "random_pet.stack").contains(&"+ id = (known after apply)".to_string()));
}

/// A module-heavy stack (`fixtures/modules-stack/`), planned a second time by
/// OpenTofu 1.13.9 after: a module renamed with `moved`, a module's `count`
/// 2 → 3, a third `for_each` region, a `replace_triggered_by` cascade, a
/// rotated sensitive variable, and `removed` with `destroy = false`. The edges
/// are what `fixtures/oracle.py` computes from `tofu graph` for the changed
/// resources, reduced as `terraform graph` draws: equal, 100% both ways.
#[test]
fn a_module_heavy_plan_with_the_graph_matches_tofu_graph() {
    let dot = std::fs::read_to_string(format!(
        "{}/tests/fixtures/tofu-1.13-modules.dot",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let path = format!(
        "{}/tests/fixtures/tofu-1.13-modules.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let opts = Options {
        values: true,
        dot: Some(dot),
    };
    let g = graph_from_reader(std::fs::File::open(path).unwrap(), &opts).unwrap();
    assert_eq!(
        edges(&g),
        [
            ("local_file.inventory", "data.local_file.inventory"),
            (
                "module.application.random_password.api_token",
                "module.application.terraform_data.service"
            ),
            (
                "module.application.terraform_data.service",
                "terraform_data.dns"
            ),
            (
                "module.cluster.random_id.name",
                "module.cluster.terraform_data.control_plane"
            ),
            (
                "module.cluster.terraform_data.control_plane",
                "module.cluster.terraform_data.node_pool"
            ),
            // Through `local.endpoints`: only the graph shows it.
            (
                "module.cluster.terraform_data.node_pool",
                "local_file.inventory"
            ),
            // `depends_on = [module.cluster]`: the module's exit, not its every resource.
            (
                "module.cluster.terraform_data.node_pool",
                "module.application.random_password.api_token"
            ),
            (
                "module.network.module.subnets.terraform_data.subnet",
                "module.cluster.terraform_data.control_plane"
            ),
            (
                "module.network.module.subnets.terraform_data.subnet",
                "module.network.terraform_data.nat"
            ),
            (
                "module.network.terraform_data.vpc",
                "module.network.module.subnets.terraform_data.subnet"
            ),
            ("terraform_data.dns", "terraform_data.cert"),
        ]
    );
    // A module scaled out reads as what it adds, not as churn.
    assert_eq!(
        action(&g, "module.cluster.terraform_data.node_pool"),
        Some("create")
    );
    let pool = g
        .nodes
        .iter()
        .find(|n| n.id == "module.cluster.terraform_data.node_pool")
        .unwrap();
    assert_eq!(
        pool.instances
            .iter()
            .filter(|i| i.action == "create")
            .count(),
        2
    );
    assert_eq!(pool.instances.len(), 6);
    // A module renamed: the resource that only moved is drawn, as a move.
    assert_eq!(
        action(&g, "module.application.random_password.api_token"),
        Some("move")
    );
    let service = g
        .nodes
        .iter()
        .find(|n| n.id == "module.application.terraform_data.service")
        .unwrap();
    assert_eq!(
        service.instances[0].moved_from.as_deref(),
        Some("module.app.terraform_data.service")
    );
    assert_eq!(action(&g, "terraform_data.audit"), Some("forget"));
    assert_eq!(
        g.outputs
            .iter()
            .map(|o| (o.name.as_str(), o.action))
            .collect::<Vec<_>>(),
        [("db_conn", "update")]
    );
    // The rotated secret is in the plan's JSON in the clear (and `terraform_data`'s
    // `output` drops its mark); it is in no part of the graph.
    let out = serde_json::to_string(&g).unwrap();
    assert!(!out.contains("lab-secret"), "a secret reached the graph");
}

/// The same stack's first plan, by HashiCorp Terraform 1.17.2, with its
/// default `terraform graph` (resources only, already resolved).
#[test]
fn terraform_and_its_simplified_graph_read_the_same() {
    let dot = std::fs::read_to_string(format!(
        "{}/tests/fixtures/terraform-1.17-modules.dot",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap();
    let path = format!(
        "{}/tests/fixtures/terraform-1.17-modules.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let with = graph_from_reader(
        std::fs::File::open(&path).unwrap(),
        &Options {
            values: true,
            dot: Some(dot),
        },
    )
    .unwrap();
    let without =
        graph_from_reader(std::fs::File::open(&path).unwrap(), &Options::default()).unwrap();
    // Every edge of `terraform graph`'s own drawing (which points from the
    // dependent to what it depends on: these are its 13 edges reversed).
    assert_eq!(
        edges(&with),
        [
            ("data.local_file.inventory", "terraform_data.audit"),
            ("local_file.inventory", "data.local_file.inventory"),
            (
                "module.app.random_password.api_token",
                "module.app.terraform_data.service"
            ),
            ("module.app.terraform_data.service", "terraform_data.dns"),
            (
                "module.cluster.random_id.name",
                "module.cluster.terraform_data.control_plane"
            ),
            (
                "module.cluster.terraform_data.control_plane",
                "module.cluster.terraform_data.node_pool"
            ),
            (
                "module.cluster.terraform_data.node_pool",
                "local_file.inventory"
            ),
            (
                "module.cluster.terraform_data.node_pool",
                "module.app.random_password.api_token"
            ),
            (
                "module.network.module.subnets.terraform_data.subnet",
                "module.cluster.terraform_data.control_plane"
            ),
            (
                "module.network.module.subnets.terraform_data.subnet",
                "module.network.terraform_data.nat"
            ),
            (
                "module.network.terraform_data.vpc",
                "module.network.module.subnets.terraform_data.subnet"
            ),
            ("random_pet.stack", "module.network.terraform_data.vpc"),
            ("terraform_data.dns", "terraform_data.cert"),
        ]
    );
    // Without the graph, only the edge through `local.endpoints` is missing.
    let missing: Vec<_> = edges(&with)
        .into_iter()
        .filter(|e| !edges(&without).contains(e))
        .collect();
    assert_eq!(
        missing,
        [(
            "module.cluster.terraform_data.node_pool",
            "local_file.inventory"
        )]
    );
    assert_eq!(edges(&without).len(), 12);
    assert!(!serde_json::to_string(&with).unwrap().contains("lab-secret"));
}
