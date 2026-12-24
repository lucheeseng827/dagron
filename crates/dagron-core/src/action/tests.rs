use super::*;
use crate::dag::DagGraph;

const EXAMPLE: &str = include_str!("../../../../examples/actions/k8s_scale.yaml");

fn example() -> ActionWorkflow {
    parse(EXAMPLE).unwrap().expect("an action workflow")
}

/// A workflow of `class` with the inputs it needs and nothing else, which
/// each test then bends one way.
fn minimal(class: Class) -> String {
    let (inputs, target, pre, checks, rollback, scope, limits) = match class {
        Class::Restart => (
            "namespace: { type: string, pattern: \"[a-z0-9-]{1,63}\" }\n    kind: { type: enum, values: [Deployment, DaemonSet] }\n    name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "k8s:{{ namespace }}/{{ kind }}/{{ name }}",
            "[object_exists, pdb_headroom]",
            "[rollout_complete]",
            "none",
            "workload",
            "{}",
        ),
        Class::Scale => (
            "namespace: { type: string, pattern: \"[a-z0-9-]{1,63}\" }\n    kind: { type: enum, values: [Deployment] }\n    name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }\n    replicas: { type: int, min: 0, max: 50 }",
            "k8s:{{ namespace }}/{{ kind }}/{{ name }}",
            "[object_exists, hpa_absent_or_within]",
            "[ready_replicas_eq_target]",
            "restore_snapshot",
            "workload",
            "{ max_delta_ratio: 0.5 }",
        ),
        Class::Rollback => (
            "namespace: { type: string, pattern: \"[a-z0-9-]{1,63}\" }\n    name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }\n    revision: { type: int, min: 1, default: 1 }",
            "k8s:{{ namespace }}/Deployment/{{ name }}",
            "[object_exists, revision_exists]",
            "[rollout_complete, on_target_revision]",
            "restore_snapshot",
            "workload",
            "{}",
        ),
        Class::CordonDrain => (
            "cluster: { type: enum, values: [east, west], default: east }\n    node: { type: string, pattern: \"[a-z0-9.-]{1,63}\" }",
            "k8s:{{ cluster }}/node/{{ node }}",
            "[pdbs_allow_eviction, not_last_ready_node]",
            "[node_unschedulable, no_evictable_pods]",
            "restore_snapshot",
            "node",
            "{ max_pods: 30 }",
        ),
    };
    let reversible = rollback != "none";
    format!(
        "name: wf\naction:\n  class: {}\n  inputs:\n    {inputs}\n  target: \"{target}\"\n  preconditions: {pre}\n  \
         blast_radius: {{ scope: {scope}, reversible: {reversible}, data_loss: false, limits: {limits} }}\n  \
         verify: {{ timeout: 2m, checks: {checks} }}\n  rollback: {rollback}\n  service_account: sa-{}\n  \
         approval: {{ approvers: [\"group:sre\"] }}\n",
        class.as_str(),
        class.as_str().replace('.', "-"),
    )
}

fn refused(yaml: &str) -> String {
    match check_yaml(yaml, None) {
        Ok(_) => panic!("should be refused:\n{yaml}"),
        Err(e) => format!("{e:#}"),
    }
}

/// One line per task: its dependencies, what it is, and the fields that
/// make the run safe. The exact graph, without the noise of every default.
fn shape(spec: &DagSpec) -> String {
    let mut out = format!(
        "{} cap={:?} key={:?} when_full={:?}\n",
        spec.name,
        spec.max_active_runs,
        spec.concurrency_key,
        spec.when_full.map(|w| w.as_str())
    );
    for t in &spec.tasks {
        let op = t
            .with
            .as_ref()
            .and_then(|w| w.get("op"))
            .and_then(Value::as_str);
        let mut line = format!(
            "{} <- [{}] {}",
            t.name,
            t.depends_on.join(","),
            t.task_type.as_deref().or(op).unwrap_or("?")
        );
        if let Some(r) = &t.trigger_rule {
            line += &format!(" trigger_rule={r}");
        }
        if let Some(h) = &t.hook {
            line += &format!(" hook={h}");
        }
        if let Some(sa) = &t.service_account {
            line += &format!(" sa={sa}");
        }
        if t.is_approval() {
            line += &format!(
                " binds={:?} approvers={:?} not_triggerer={} timeout={:?} on_timeout={:?}",
                t.binds,
                t.approvers,
                t.not_triggerer,
                t.approval_timeout_secs,
                t.approval_on_timeout
            );
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn golden(name: &str, actual: &str) {
    let path = format!(
        "{}/tests/fixtures/actions/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    if std::env::var_os("DAGRON_BLESS").is_some() {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{path}: {e} (DAGRON_BLESS=1 writes it)"));
    assert_eq!(
        actual,
        expected.replace("\r\n", "\n"),
        "{name} changed; DAGRON_BLESS=1 rewrites it once the change is meant"
    );
}

fn params(kv: &[(&str, &str)]) -> BTreeMap<String, String> {
    kv.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn with_of(g: &DagGraph, task: &str) -> Value {
    let t = g
        .task_spec(task)
        .unwrap_or_else(|| panic!("no task {task}"));
    let env = t
        .env
        .iter()
        .find(|e| e.name == crate::steps::WITH_ENV)
        .expect("a step task's with:");
    serde_json::from_str(&env.value).unwrap()
}

#[test]
fn the_example_checks_and_compiles_to_its_golden_workflows() {
    let wf = check_yaml(EXAMPLE, None)
        .unwrap()
        .expect("an action workflow");
    assert_eq!(wf, example());
    golden(
        "k8s_scale.plan.yaml",
        &serde_yaml::to_string(&wf.compile_plan().unwrap()).unwrap(),
    );
    golden(
        "k8s_scale.apply.yaml",
        &serde_yaml::to_string(&wf.compile_apply(Some(&wf.action.approval)).unwrap()).unwrap(),
    );
    golden(
        "k8s_scale.recover.yaml",
        &serde_yaml::to_string(&wf.compile_recover().unwrap()).unwrap(),
    );
    golden(
        "k8s_scale.plan_rollback.yaml",
        &serde_yaml::to_string(&wf.compile_plan_rollback().unwrap()).unwrap(),
    );
}

const DRAIN_EXAMPLE: &str = include_str!("../../../../examples/actions/k8s_cordon_drain.yaml");

/// An intent's inputs, resolved and stored as text, resolve again to the
/// same values (what a rollback intent does with them): a `bool` given as
/// `true` and an `int` as `6` are stored as `"true"` and `"6"`, and an
/// input takes its value as text for every type (`scalar_text`), held to
/// the same rule, so the text resolves to itself.
#[test]
fn resolved_inputs_resolve_again_to_themselves() {
    use serde_json::{json, Map, Value};
    let drain = check_yaml(DRAIN_EXAMPLE, None).unwrap().unwrap();
    let scale = check_yaml(EXAMPLE, None).unwrap().unwrap();
    for (wf, given) in [
        (&drain, json!({ "node": "n1", "allow_local_storage": true })),
        (&drain, json!({ "node": "n1" })),
        (
            &scale,
            json!({ "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": 6 }),
        ),
    ] {
        let first = wf.resolve_inputs(given.as_object().unwrap()).unwrap();
        let as_text: Map<String, Value> = first
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect();
        assert_eq!(wf.resolve_inputs(&as_text).unwrap(), first, "{given}");
    }
    let first = drain
        .resolve_inputs(
            json!({ "node": "n1", "allow_local_storage": true })
                .as_object()
                .unwrap(),
        )
        .unwrap();
    assert_eq!(first["allow_local_storage"], "true");
}

/// The drain example's golden workflows, and an optional input left out of
/// a run filled as the engine fills it: from the parameter's default.
#[test]
fn the_drain_example_compiles_to_its_golden_workflows() {
    let wf = check_yaml(DRAIN_EXAMPLE, None)
        .unwrap()
        .expect("an action workflow");
    golden(
        "k8s_cordon_drain.plan.yaml",
        &serde_yaml::to_string(&wf.compile_plan().unwrap()).unwrap(),
    );
    let apply = wf.apply_run(Some(&wf.action.approval)).unwrap();
    golden("k8s_cordon_drain.apply.yaml", apply.yaml());
    let digest = "a".repeat(64);
    let p = params(&[
        ("intent_id", "i-1"),
        ("plan_run", "0193-run"),
        ("plan_digest", &digest),
        ("node", "n1"),
    ]);
    let g = DagGraph::from_compiled_yaml_with_params(&apply, &p).unwrap();
    assert_eq!(
        with_of(&g, "apply")["inputs"],
        json!({ "node": "n1", "allow_local_storage": "false" }),
        "allow_local_storage left out takes its default"
    );
    // The input can lose data, so the blast radius must say it can.
    let e = refused(&DRAIN_EXAMPLE.replace("data_loss: true ", "data_loss: false "));
    assert!(e.contains("allow_local_storage lets a drain lose"), "{e}");
}

#[test]
fn each_class_compiles_to_the_plan_and_apply_graphs() {
    let plan = |sa: &str| {
        format!(
            "action-plan cap=None key=None when_full=None\n\
             snapshot <- [] snapshot sa={sa}\n\
             preconditions <- [snapshot] check sa={sa}\n\
             plan <- [preconditions] plan sa={sa}\n"
        )
    };
    for class in Class::ALL.iter().copied() {
        let wf = check_yaml(&minimal(class), None)
            .unwrap_or_else(|e| panic!("{}: {e:#}", class.as_str()))
            .unwrap();
        let sa = format!("sa-{}", class.as_str().replace('.', "-"));
        assert_eq!(
            shape(&wf.compile_plan().unwrap()),
            plan(&sa),
            "{}",
            class.as_str()
        );

        // One drain at a time, whatever the node; one action per target
        // otherwise.
        let key = if class == Class::CordonDrain {
            class.as_str().to_string()
        } else {
            wf.action.target.clone()
        };
        let rollback = if class == Class::Restart {
            String::new()
        } else {
            format!("rollback <- [apply,verify] rollback trigger_rule=one_failed sa={sa}\n")
        };
        let gated = format!(
            "action-apply cap=Some(1) key=Some({key:?}) when_full=Some(\"refuse\")\n\
             plan <- [] load-plan\n\
             approve <- [plan] approval binds=[\"plan/plan.json\"] approvers=[\"group:sre\"] not_triggerer=true timeout=Some(900) on_timeout=Some(\"reject\")\n\
             drift_check <- [approve] drift-check sa={sa}\n\
             apply <- [drift_check] apply sa={sa}\n\
             verify <- [apply] verify sa={sa}\n\
             {rollback}\
             record <- [] record hook=on_exit\n"
        );
        assert_eq!(
            shape(&wf.compile_apply(Some(&wf.action.approval)).unwrap()),
            gated,
            "{}",
            class.as_str()
        );
        // Allowed without a human: the same run with no gate.
        let open = gated
            .lines()
            .filter(|l| !l.starts_with("approve "))
            .map(|l| l.replace("drift_check <- [approve]", "drift_check <- [plan]") + "\n")
            .collect::<String>();
        assert_eq!(
            shape(&wf.compile_apply(None).unwrap()),
            open,
            "{}",
            class.as_str()
        );
    }
}

#[test]
fn the_compiled_runs_carry_the_inputs_and_hold_them_to_their_types() {
    let wf = example();
    let plan = wf.plan_run().unwrap();
    let good = [
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("replicas", "6"),
        ("intent_id", "int-1"),
    ];
    let g = DagGraph::from_compiled_yaml_with_params(&plan, &params(&good)).unwrap();
    let snap = g.task_spec("snapshot").unwrap();
    assert_eq!(snap.command, ["dagron-step-kube"]);
    assert!(
        snap.docker_image
            .as_deref()
            .unwrap()
            .starts_with("mancube/dagron-step-kube:"),
        "{:?}",
        snap.docker_image
    );
    assert_eq!(
        snap.service_account.as_deref(),
        Some("dagron-action-k8s-scale")
    );
    assert!(snap.artifact_api);
    let with = with_of(&g, "snapshot");
    assert_eq!(with["op"], "snapshot");
    assert_eq!(with["target"], "k8s:shop/Deployment/web");
    assert_eq!(with["intent"], "int-1");
    assert_eq!(with["inputs"]["replicas"], "6");
    assert_eq!(
        with_of(&g, "plan")["blast_radius"]["limits"]["max_delta_ratio"],
        0.5
    );

    let refusal = |run: &crate::action::CompiledRun, kv: &[(&str, &str)]| {
        let mut p = params(&good);
        p.extend(params(kv));
        let e = DagGraph::from_compiled_yaml_with_params(run, &p)
            .err()
            .expect("refused");
        e.downcast_ref::<crate::models::ParameterInvalid>()
            .unwrap_or_else(|| panic!("not a ParameterInvalid: {e}"))
            .to_string()
    };
    assert_eq!(
        refusal(&plan, &[("replicas", "500")]),
        "parameter 'replicas' must be at most 200"
    );
    assert_eq!(
        refusal(&plan, &[("replicas", "5e1")]),
        "parameter 'replicas' must be a whole number"
    );
    assert!(refusal(&plan, &[("name", "../secrets")]).starts_with("parameter 'name' must match"));
    assert_eq!(
        refusal(&plan, &[("kind", "DaemonSet")]),
        "parameter 'kind' must be one of: Deployment, StatefulSet"
    );
    assert_eq!(
        refusal(&plan, &[("intent_id", "")]),
        "parameter 'intent_id' is required"
    );

    let apply = wf.apply_run(Some(&wf.action.approval)).unwrap();
    let digest = "a".repeat(64);
    let mut p = params(&good);
    p.extend(params(&[
        ("plan_run", "0193-run"),
        ("plan_digest", &digest),
    ]));
    let g = DagGraph::from_compiled_yaml_with_params(&apply, &p).unwrap();
    assert_eq!(
        g.spec.concurrency_key.as_deref(),
        Some("k8s:shop/Deployment/web")
    );
    let gate = g.task_spec("approve").unwrap();
    assert_eq!(gate.binds, [PLAN_ARTIFACT]);
    assert_eq!(gate.approvers, ["group:sre-oncall"]);
    assert!(gate.approval_message.as_deref().unwrap().contains(&digest));
    assert_eq!(
        with_of(&g, "plan")["plan"],
        json!({ "run": "0193-run", "digest": digest })
    );
    assert_eq!(with_of(&g, "drift_check")["approval"], GATE);
    // Apply holds the plan's bytes to the digest and the gate itself.
    assert_eq!(
        with_of(&g, "apply")["plan"],
        json!({ "run": "0193-run", "digest": digest })
    );
    assert_eq!(with_of(&g, "apply")["approval"], GATE);
    assert_eq!(with_of(&g, "verify")["timeout_secs"], 300);
    assert_eq!(with_of(&g, "record")["workflow"], "k8s-scale");
    assert!(
        g.task_spec("plan").unwrap().service_account.is_none(),
        "loading the plan needs no cluster identity"
    );
    assert!(g.task_spec("record").unwrap().service_account.is_none());
    assert_eq!(
        refusal(&apply, &[("plan_run", "0193-run"), ("plan_digest", "abc")]),
        "parameter 'plan_digest' must match [0-9a-f]{64}"
    );
}

/// A drain is told less time than its task has, so it ends partial and
/// keeps its log before the engine ends it; a verify timeout that leaves it
/// less than 30 s is refused.
#[test]
fn a_drain_ends_before_its_task_does() {
    for timeout in ["30s", "2m", "5m", "30m", "1h"] {
        let yaml =
            minimal(Class::CordonDrain).replace("timeout: 2m", &format!("timeout: {timeout}"));
        let wf = parse(&yaml).unwrap().unwrap();
        for gate in [None, Some(&wf.action.approval)] {
            let spec = wf.compile_apply(gate).unwrap();
            // The run's own time holds every task's, one after another:
            // plan, the gate, drift_check, apply (the drain's, the
            // longest), verify, rollback and record.
            let tasks: u64 = spec
                .tasks
                .iter()
                .map(|t| t.timeout_secs.unwrap_or(0) + t.approval_timeout_secs.unwrap_or(0))
                .sum();
            assert!(
                spec.run_timeout_secs.unwrap() >= tasks,
                "{timeout}: the run has {:?}s, its tasks {tasks}s",
                spec.run_timeout_secs
            );
            let task = spec.tasks.iter().find(|t| t.name == "apply").unwrap();
            let task_secs = task.timeout_secs.expect("apply has a timeout");
            let with = task.with.clone().expect("a step task's with:");
            let drain = with["timeout_secs"].as_u64().unwrap();
            assert!(
                drain >= MIN_DRAIN_SECS
                    && drain + (POD_START_SECS + WAIT_MARGIN_SECS).max(task_secs / 10) <= task_secs,
                "{timeout}: the drain has {drain}s of its task's {task_secs}s"
            );
        }
    }
    // The other classes write once, and are told no wait.
    let wf = example();
    let spec = wf.compile_apply(None).unwrap();
    let task = spec.tasks.iter().find(|t| t.name == "apply").unwrap();
    assert!(task.with.as_ref().unwrap().get("timeout_secs").is_none());
    // A verify timeout that leaves the drain less than 30 s is refused when
    // the workflow is saved, with what it needs.
    for short in ["1s", "10s", "29s"] {
        let e = refused(
            &minimal(Class::CordonDrain).replace("timeout: 2m", &format!("timeout: {short}")),
        );
        assert!(
            e.contains("too little time") && e.contains("at least 30s"),
            "{short}: {e}"
        );
    }
    assert!(drain_secs(POD_START_SECS + WAIT_MARGIN_SECS + MIN_DRAIN_SECS - 1).is_err());
    // The least verify.timeout the message names is computed: it, and no
    // second less, leaves a drain its least.
    let least = min_drain_verify_secs();
    assert!(drain_secs(apply_task_secs(Class::CordonDrain, least)).is_ok());
    let e = drain_secs(apply_task_secs(Class::CordonDrain, least - 1))
        .unwrap_err()
        .to_string();
    assert!(e.contains(&format!("is at least {least}s")), "{e}");
    assert_eq!(
        drain_secs(apply_task_secs(Class::CordonDrain, 30)).unwrap(),
        30
    );
    assert_eq!(
        drain_secs(apply_task_secs(Class::CordonDrain, 300)).unwrap(),
        300
    );
    assert_eq!(
        drain_secs(apply_task_secs(Class::CordonDrain, 3600)).unwrap(),
        3402
    );
}

#[test]
fn an_action_workflow_is_never_run_as_written() {
    let e = DagGraph::from_yaml(EXAMPLE)
        .err()
        .expect("refused")
        .to_string();
    assert!(
        e.contains("'k8s-scale' is an action workflow") && e.contains("not run as written"),
        "{e}"
    );
    let e = DagGraph::from_yaml_with_params(EXAMPLE, &BTreeMap::new())
        .err()
        .expect("refused")
        .to_string();
    assert!(e.contains("not run as written"), "{e}");
    // A workflow with tasks of its own and an `action:` block is no
    // workflow an older engine's silence should decide: refused here, and
    // refused as an action workflow, whose keys `tasks:` is not one of.
    // The message says what changed (F): such a workflow ran its tasks
    // before, when the key was ignored.
    let both = format!("{EXAMPLE}tasks:\n  - {{ name: a, command: [\"true\"] }}\n");
    let e = DagGraph::from_yaml(&both).err().unwrap().to_string();
    assert!(
        e.contains("'k8s-scale' has both `action:` and `tasks:`") && e.contains("Remove `action:`"),
        "{e}"
    );
    assert!(refused(&both).contains("has both `action:` and `tasks:`"));
    // A flow-style one is found too, and a workflow that is not one is left alone.
    assert!(declares_action("{name: x, action: {class: k8s.scale}}"));
    assert!(!declares_action(
        "name: w\nparameters: { action: plan }\ntasks: []\n"
    ));
    assert!(!declares_action("name: w\nactions: []\ntasks: []\n"));
    assert!(parse("name: w\ntasks: []\n").unwrap().is_none());
}

#[test]
fn the_inputs_give_a_json_schema() {
    let s = example().input_schema();
    assert_eq!(s["type"], "object");
    assert_eq!(s["additionalProperties"], false);
    assert_eq!(
        s["required"],
        json!(["kind", "name", "namespace", "replicas"])
    );
    assert_eq!(
        s["properties"]["replicas"],
        json!({ "type": "integer", "minimum": 0, "maximum": 200, "description": "Replicas to set" })
    );
    assert_eq!(
        s["properties"]["kind"],
        json!({ "type": "string", "enum": ["Deployment", "StatefulSet"] })
    );
    assert_eq!(
        s["properties"]["namespace"]["pattern"],
        "^(?:[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)$"
    );
    let drain = parse(&minimal(Class::CordonDrain))
        .unwrap()
        .unwrap()
        .input_schema();
    assert_eq!(
        drain["required"],
        json!(["node"]),
        "an input with a default is not required"
    );
}

#[test]
fn what_the_class_does_not_take_is_refused() {
    let scale = minimal(Class::Scale);
    let cases: &[(&str, &str, &str)] = &[
        // A key the block does not have.
        (
            "blast_radius:",
            "blast_radus:",
            "unknown field `blast_radus`",
        ),
        (
            "  service_account:",
            "  serviceaccount: x\n  service_account:",
            "unknown field `serviceaccount`",
        ),
        // A class that is not one.
        (
            "class: k8s.scale",
            "class: k8s.delete",
            "unknown variant `k8s.delete`",
        ),
        // An input the class does not read, or not of its type.
        (
            "    replicas:",
            "    image: { type: string, pattern: \".*\" }\n    replicas:",
            "k8s.scale takes no input 'image'",
        ),
        (
            "replicas: { type: int,",
            "replicas: { type: string, pattern: \"[0-9]+\", x: 1,",
            "unknown field `x`",
        ),
        (
            "replicas: { type: int, min: 0, max: 50 }",
            "replicas: { type: string, pattern: \"[0-9]+\" }",
            "is `type: string`, and k8s.scale reads it as int",
        ),
        (
            "values: [Deployment]",
            "values: [Deployment, DaemonSet]",
            "lists 'DaemonSet', which k8s.scale does not act on",
        ),
        (
            "    replicas: { type: int, min: 0, max: 50 }\n",
            "",
            "k8s.scale needs an input 'replicas'",
        ),
        (
            "namespace: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "namespace: { type: string }",
            "is a string with no `pattern`",
        ),
        (
            "max: 50 }",
            "max: 50, pattern: \"x\" }",
            "sets `pattern`, which a `type: int` does not take",
        ),
        (
            "min: 0, max: 50",
            "min: 0",
            "needs `min` (0 or more) and `max`",
        ),
        ("min: 0, max: 50", "min: 60, max: 50", "min 60 above max 50"),
        (
            "max: 50 }",
            "max: 50, default: 99 }",
            "default '99' must be at most 50",
        ),
        (
            "values: [Deployment] }",
            "values: [] }",
            "is `type: enum` with no `values`",
        ),
        (
            "    replicas:",
            "    intent_id: { type: string, pattern: x }\n    replicas:",
            "the name is the compiled runs' own",
        ),
        // The target.
        (
            "/{{ name }}\"",
            "\"",
            "action.target must name '{{ name }}'",
        ),
        (
            "{{ name }}\"",
            "{{ nmae }}\"",
            "names '{{ nmae }}', which is not an input",
        ),
        ("{{ name }}\"", "{{ name \"", "never closes"),
        // Preconditions and checks.
        (
            "[object_exists, hpa_absent_or_within]",
            "[object_exists, pdb_headroom]",
            "k8s.scale has no 'pdb_headroom'",
        ),
        (
            "[object_exists, hpa_absent_or_within]",
            "[object_exists, object_exists]",
            "lists 'object_exists' twice",
        ),
        (
            "checks: [ready_replicas_eq_target]",
            "checks: []",
            "action.verify.checks is empty",
        ),
        (
            "checks: [ready_replicas_eq_target]",
            "checks: [node_unschedulable]",
            "k8s.scale has no 'node_unschedulable'",
        ),
        ("timeout: 2m", "timeout: 2h", "checks are bounded at 3600s"),
        ("timeout: 2m", "timeout: soon", "invalid duration 'soon'"),
        // Limits.
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { max_delta_ratio: half }",
            "invalid type: string \"half\"",
        ),
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { max_delta_ratio: 0 }",
            "a share above 0",
        ),
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { max_pods: 3 }",
            "limits.max_pods does not apply to k8s.scale",
        ),
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { min_replicas: 5, max_replicas: 2 }",
            "min_replicas 5 is above max_replicas 2",
        ),
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { max_surge: 1 }",
            "unknown field `max_surge`",
        ),
        // A limit no value of the input could pass (the input is 0..50).
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: { min_replicas: 51 }",
            "min_replicas 51 is above action.inputs.replicas' max 50",
        ),
        // A target of no input, and one that leaves one out (no panic).
        (
            "\"k8s:{{ namespace }}/{{ kind }}/{{ name }}\"",
            "\"k8s\"",
            "action.target must name '{{ namespace }}'",
        ),
        (
            "\"k8s:{{ namespace }}/{{ kind }}/{{ name }}\"",
            "\"\"",
            "action.target is empty",
        ),
        (
            "\"k8s:{{ namespace }}/{{ kind }}/{{ name }}\"",
            "\"{{ name }}\"",
            "action.target must name '{{ namespace }}'",
        ),
        // What the class's safety rests on may not be left out.
        (
            "limits: { max_delta_ratio: 0.5 }",
            "limits: {}",
            "limits must set one of max_delta_ratio, min_replicas, max_replicas",
        ),
        (
            ", limits: { max_delta_ratio: 0.5 }",
            "",
            "limits must set one of max_delta_ratio, min_replicas, max_replicas",
        ),
        (
            "[object_exists, hpa_absent_or_within]",
            "[]",
            "action.preconditions must list object_exists: k8s.scale is not safe to run without it",
        ),
        (
            "[object_exists, hpa_absent_or_within]",
            "[hpa_absent_or_within]",
            "must list object_exists",
        ),
        // The target holds what says which object, and nothing else (B).
        (
            "{{ name }}\"",
            "{{ name }}/{{ replicas }}\"",
            "names '{{ replicas }}', which does not say which object k8s.scale acts on",
        ),
        // Two inputs always have '/' or ':' between them, and hold neither.
        (
            "{{ kind }}/{{ name }}\"",
            "{{ kind }}-{{ name }}\"",
            "must put '/' or ':' between two inputs (it has '-')",
        ),
        (
            "{{ kind }}/{{ name }}\"",
            "{{ kind }}{{ name }}\"",
            "must put '/' or ':' between two inputs",
        ),
        (
            "name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "name: { type: string, pattern: \"[a-z0-9/-]{1,63}\" }",
            "action.inputs.name can hold '/' or ':'",
        ),
        (
            "name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "name: { type: string, pattern: \"[a-z]{1,9}(:x)?\" }",
            "action.inputs.name can hold '/' or ':'",
        ),
        (
            "name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "name: { type: string, pattern: \".{1,9}\" }",
            "action.inputs.name can hold '/' or ':'",
        ),
        // Bounded, and within `concurrency_key`'s 200 bytes as rendered.
        (
            "name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "name: { type: string, pattern: \"[a-z0-9-]+\" }",
            "action.inputs.name has no longest value",
        ),
        (
            "name: { type: string, pattern: \"[a-z0-9-]{1,63}\" }",
            "name: { type: string, pattern: \"[a-z0-9-]{1,253}\" }",
            "action.target can render to 332 bytes, and the key is at most 200",
        ),
        // An input's default is a value (C).
        (
            "max: 50 }",
            "max: 50, default: \"\" }",
            "action.inputs.replicas has an empty `default`",
        ),
        (
            "scope: workload",
            "scope: cluster, size: 3",
            "unknown field `size`",
        ),
        ("reversible: true", "reversible: yes please", "invalid type"),
        // Rollback.
        (
            "rollback: restore_snapshot",
            "rollback: none",
            "k8s.scale needs `rollback: restore_snapshot`",
        ),
        (
            "  rollback: restore_snapshot\n",
            "",
            "k8s.scale needs `rollback: restore_snapshot`",
        ),
        (
            "rollback: restore_snapshot",
            "rollback: delete_what_was_applied",
            "unknown variant `delete_what_was_applied`",
        ),
        // The identity.
        (
            "service_account: sa-k8s-scale",
            "service_account: default",
            "not `default`",
        ),
        (
            "service_account: sa-k8s-scale",
            "service_account: Admin_SA",
            "is not a ServiceAccount's name",
        ),
        // The approval.
        (
            "approval: { approvers: [\"group:sre\"] }",
            "approval: { approvers: [\"group:sre\"], timeout: 3d }",
            "waits at most 86400s",
        ),
        (
            "approval: { approvers: [\"group:sre\"] }",
            "approval: { approvers: [\"group:\"] }",
            "action.approval.approvers",
        ),
        // Nobody named, or no approval at all: its gate would be answered
        // by no one.
        (
            "approval: { approvers: [\"group:sre\"] }",
            "approval: { approvers: [] }",
            "action.approval.approvers is empty",
        ),
        (
            "  approval: { approvers: [\"group:sre\"] }\n",
            "",
            "action.approval.approvers is empty",
        ),
    ];
    for (from, to, want) in cases {
        assert!(scale.contains(from), "{from:?} is not in the workflow");
        let e = refused(&scale.replacen(from, to, 1));
        assert!(e.contains(want), "{to:?}: expected {want:?}, got: {e}");
    }

    // Each class's own rules.
    let drain = minimal(Class::CordonDrain);
    assert!(refused(&drain.replace("scope: node", "scope: workload"))
        .contains("narrower than what k8s.cordon-drain acts on"));
    assert!(
        refused(&drain.replace("rollback: restore_snapshot", "rollback: none"))
            .contains("needs `rollback: restore_snapshot`")
    );
    let restart = minimal(Class::Restart);
    assert!(
        refused(&restart.replace("reversible: false", "reversible: true"))
            .contains("says nothing undoes it")
    );
    assert!(
        refused(&restart.replace("values: [Deployment, DaemonSet]", "values: [Pod]"))
            .contains("lists 'Pod'")
    );
    let rollback = minimal(Class::Rollback);
    assert!(
        refused(&rollback.replace("min: 1, default: 1", "min: 0, default: 1"))
            .contains("a revision is 1 or more")
    );
    // A revision given has a floor even where the block sets none (D), and
    // the input stays optional.
    let e = refused(&rollback.replace("min: 1, default: 1", "default: 1"));
    assert!(e.contains("action.inputs.revision needs `min: 1`"), "{e}");
    let no_revision = rollback.replace("\n    revision: { type: int, min: 1, default: 1 }", "");
    check_yaml(&no_revision, None).unwrap().unwrap();
    // Each class's required preconditions and limits (3).
    let e = refused(&rollback.replace("[object_exists, revision_exists]", "[object_exists]"));
    assert!(e.contains("must list revision_exists"), "{e}");
    let e = refused(&rollback.replace("[object_exists, revision_exists]", "[]"));
    assert!(
        e.contains("must list object_exists, revision_exists"),
        "{e}"
    );
    let e = refused(&drain.replace(
        "[pdbs_allow_eviction, not_last_ready_node]",
        "[object_exists]",
    ));
    assert!(
        e.contains("must list pdbs_allow_eviction, not_last_ready_node"),
        "{e}"
    );
    let e = refused(&drain.replace(
        "values: [east, west], default: east",
        "values: [\"us:east\", west], default: west",
    ));
    assert!(
        e.contains("action.inputs.cluster can hold '/' or ':'"),
        "{e}"
    );
    let e = refused(&drain.replace("limits: { max_pods: 30 }", "limits: {}"));
    assert!(e.contains("limits must set max_pods"), "{e}");
    let e = refused(&restart.replace("[object_exists, pdb_headroom]", "[pdb_headroom]"));
    assert!(e.contains("must list object_exists"), "{e}");
    // The rest of a workflow is not an action workflow's to say.
    for key in [
        "parameters: { a: b }",
        "max_active_runs: 3",
        "param_schema: {}",
    ] {
        assert!(
            refused(&format!("{key}\n{scale}")).contains("is not one of its keys"),
            "{key}"
        );
    }
    assert!(
        refused(&format!("tasks: []\n{scale}")).contains("has both `action:` and `tasks:`"),
        "tasks"
    );
    // `version:` is accepted, as the registry keeps versions anyway.
    check_yaml(&format!("version: 3\n{scale}"), None).unwrap();
}

/// A replica limit is held to the values the `replicas` input allows: one
/// that none of them could pass is refused when the workflow is saved, and
/// one at the edge is not.
#[test]
fn a_replica_limit_no_input_value_could_pass_is_refused() {
    let scale = minimal(Class::Scale);
    let with = |input: &str, limits: &str| {
        scale
            .replace("replicas: { type: int, min: 0, max: 50 }", input)
            .replace("limits: { max_delta_ratio: 0.5 }", limits)
    };
    let e = refused(&with(
        "replicas: { type: int, min: 10, max: 50 }",
        "limits: { max_replicas: 9 }",
    ));
    assert!(
        e.contains("max_replicas 9 is below action.inputs.replicas' min 10"),
        "{e}"
    );
    let e = refused(&with(
        "replicas: { type: int, min: 0, max: 50 }",
        "limits: { min_replicas: 51, max_replicas: 60 }",
    ));
    assert!(e.contains("min_replicas 51 is above"), "{e}");
    let e = refused(&with(
        "replicas: { type: int, min: 0, max: 50 }",
        "limits: { min_replicas: 6, max_replicas: 5 }",
    ));
    assert!(e.contains("min_replicas 6 is above max_replicas 5"), "{e}");
    // At the edges, a value passes.
    for limits in [
        "limits: { min_replicas: 50 }",
        "limits: { max_replicas: 10 }",
        "limits: { min_replicas: 10, max_replicas: 10 }",
    ] {
        check_yaml(
            &with("replicas: { type: int, min: 10, max: 50 }", limits),
            None,
        )
        .unwrap_or_else(|e| panic!("{limits}: {e:#}"));
    }
}

/// A text that mentions `action` and does not read as YAML values (a key
/// twice in the block) is refused, not built from its `tasks:` by a reader
/// that ignores the block.
#[test]
fn an_action_block_that_does_not_read_is_refused_not_run() {
    let yaml = "name: x\naction:\n  class: k8s.scale\n  class: k8s.restart\n\
                tasks:\n  - { name: t, command: [\"true\"] }\n";
    assert!(declares_action(yaml));
    for e in [
        DagGraph::from_yaml(yaml).err().expect("refused"),
        DagGraph::from_yaml_with_params(yaml, &BTreeMap::new())
            .err()
            .expect("refused"),
    ] {
        let e = e.to_string();
        assert!(
            e.contains("could not be read to tell whether it is an action workflow")
                && e.contains("duplicate entry"),
            "{e}"
        );
    }
    assert!(check_yaml(yaml, None).is_err());
    // A flow mapping, and the key twice at the top.
    for yaml in [
        "name: x\naction: { class: a, class: b }\ntasks:\n  - { name: t, command: [\"true\"] }\n",
        "name: x\naction: {}\naction: {}\ntasks:\n  - { name: t, command: [\"true\"] }\n",
    ] {
        assert!(DagGraph::from_yaml(yaml).is_err(), "{yaml}");
    }
    // A workflow that does not mention the key is read as before.
    DagGraph::from_yaml("name: w\ntasks:\n  - { name: t, command: [\"true\"] }\n").unwrap();
}

/// The example in docs/AGENT-ACTUATOR.md §2.1 is a workflow this dagron
/// saves. The design doc is not in every copy of the repository, so where it
/// is not, there is nothing to check.
#[test]
fn the_design_docs_example_checks() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/AGENT-ACTUATOR.md");
    let Ok(doc) = std::fs::read_to_string(path) else {
        return;
    };
    let doc = doc.replace("\r\n", "\n");
    let section = doc
        .split_once("### 2.1 An action class, written down")
        .expect("the section")
        .1;
    let yaml = section
        .split_once("```yaml\n")
        .and_then(|(_, rest)| rest.split_once("```"))
        .expect("its yaml block")
        .0;
    let wf = check_yaml(yaml, None)
        .unwrap_or_else(|e| panic!("{e:#}"))
        .expect("an action workflow");
    assert_eq!(wf.action.class, Class::Scale);
}

/// A defaulted input may be left out, and takes its default; given empty,
/// it is refused, whatever its type (C).
#[test]
fn an_input_given_empty_is_refused_and_one_left_out_takes_its_default() {
    let scale = minimal(Class::Scale).replace("max: 50 }", "max: 50, default: 3 }");
    let wf = check_yaml(&scale, None).unwrap().unwrap();
    let plan = wf.plan_run().unwrap();
    let base = [
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("intent_id", "int-1"),
    ];
    let g = DagGraph::from_compiled_yaml_with_params(&plan, &params(&base)).unwrap();
    assert_eq!(with_of(&g, "snapshot")["inputs"]["replicas"], "3");
    for (k, v) in [("replicas", ""), ("name", "")] {
        let mut p = params(&base);
        p.insert(k.to_string(), v.to_string());
        let e = DagGraph::from_compiled_yaml_with_params(&plan, &p)
            .err()
            .expect("refused");
        assert_eq!(e.to_string(), format!("parameter '{k}' is required"));
    }
    let drain = minimal(Class::CordonDrain);
    assert!(refused(&drain.replace("default: east", "default: \"\""))
        .contains("has an empty `default`"));
}

/// The text a workflow's `action:` key hides in is read as YAML, whatever
/// its shape (1, A): each form is an action workflow, refused as a run, and
/// (with tasks beside it) no run of its tasks is made either.
#[test]
fn an_action_key_is_found_in_every_shape_of_yaml() {
    let tasks = "tasks:\n  - {name: t, command: [\"true\"]}";
    let forms = [
        // A uniformly indented mapping (CodeRabbit's repro).
        "  name: x\n  action: {}\n  tasks:\n    - {name: t, command: [\"true\"]}\n".to_string(),
        format!(
            "  name: x\n  action:\n    class: k8s.scale\n  {}\n",
            tasks.replace('\n', "\n  ")
        ),
        // Flow style after a document marker, and after a directive.
        "--- {name: x, action: {class: k8s.scale}, tasks: [{name: t, command: [\"true\"]}]}\n"
            .to_string(),
        format!("%YAML 1.1\n---\nname: x\naction: {{}}\n{tasks}\n"),
        // Comments and blank lines first.
        format!("# a comment\n\n   \nname: x\n# action below\naction: {{}}\n{tasks}\n"),
        // Quoted, tagged, escaped, merged.
        format!("name: x\n\"action\": {{}}\n{tasks}\n"),
        format!("name: x\n!!str action: {{}}\n{tasks}\n"),
        format!("name: x\n\"\\x61ction\": {{}}\n{tasks}\n"),
        format!("name: x\n<<: {{action: {{}}}}\n{tasks}\n"),
        // In a later document.
        format!("name: x\n{tasks}\n---\nname: y\naction: {{}}\n"),
    ];
    for yaml in &forms {
        assert!(declares_action(yaml), "not found in:\n{yaml}");
        let e = DagGraph::from_yaml(yaml)
            .err()
            .unwrap_or_else(|| panic!("ran:\n{yaml}"));
        let e = e.to_string();
        assert!(
            e.contains("is an action workflow") || e.contains("has both `action:` and `tasks:`"),
            "{yaml}\n{e}"
        );
        assert!(
            DagGraph::from_yaml_with_params(yaml, &BTreeMap::new()).is_err(),
            "{yaml}"
        );
        assert!(check_yaml(yaml, None).is_err(), "saved:\n{yaml}");
    }
    // Several documents are no action workflow to save, even a good one first.
    let e = refused(&format!("{EXAMPLE}---\nname: y\ntasks: []\n"));
    assert!(e.contains("one YAML document"), "{e}");
    // A workflow that only mentions the word is left alone.
    for yaml in [
        "name: w\nparameters: { action: plan }\ntasks:\n  - { name: a, command: [\"true\"] }\n",
        "name: w\nactions: []\ntasks:\n  - { name: a, command: [\"true\"] }\n",
        "name: w\ntasks:\n  - { name: action, command: [\"echo\", \"a\\tb\"] }\n",
    ] {
        assert!(!declares_action(yaml), "{yaml}");
        DagGraph::from_yaml(yaml).unwrap();
    }
}

#[test]
fn the_service_account_must_be_the_operators_where_the_list_is_known() {
    let scale = minimal(Class::Scale);
    let listed = vec!["sa-k8s-scale".to_string()];
    check_yaml(&scale, Some(&listed)).unwrap();
    let other = vec!["something-else".to_string()];
    let e = format!("{:#}", check_yaml(&scale, Some(&other)).unwrap_err());
    assert!(
        e.contains("not in DAGRON_TASK_ALLOWED_SERVICE_ACCOUNTS"),
        "{e}"
    );
    // An empty list denies every account, as the executor's does.
    assert!(check_yaml(&scale, Some(&[])).is_err());
}

#[test]
fn the_step_contract_is_checked_as_any_steps_with_is() {
    let ok = json!({
        "op": "verify", "class": "k8s.scale", "target": "k8s:a/b/c", "intent": "{{ intent_id }}",
        "inputs": { "replicas": "{{ replicas }}" }, "checks": ["rollout_complete"], "timeout_secs": 60,
    });
    assert_eq!(crate::steps::check(STEP, Some(&ok)), Ok(()));
    let bent = |k: &str, v: Value| {
        let mut w = ok.clone();
        if v.is_null() {
            w.as_object_mut().unwrap().remove(k);
        } else {
            w[k] = v;
        }
        crate::steps::check(STEP, Some(&w)).unwrap_err()
    };
    assert!(bent("op", json!("delete")).contains("not an operation of the step"));
    assert!(bent("class", json!("k8s.delete")).contains("not a class this dagron knows"));
    assert!(bent("checks", json!(["pdb_headroom"])).contains("is not one k8s.scale has"));
    assert!(bent("checks", json!([])).contains("with.checks is empty"));
    assert!(bent("timeout_secs", Value::Null).contains("op 'verify' needs with.timeout_secs"));
    assert!(bent("timeout_secs", json!(0)).contains("above 0"));
    assert!(bent("intent", Value::Null).contains("with.intent is required"));
    assert!(bent("rollback", json!("restore_snapshot"))
        .contains("with.rollback is not for op 'verify'"));
    assert!(bent("inputs", json!({ "replicas": 3 })).contains("with.inputs.replicas is text"));
    assert!(bent("nonsense", json!(1)).contains("has no 'nonsense'"));
    let load = json!({ "op": "load-plan", "class": "k8s.scale", "target": "t", "intent": "i", "plan": { "run": "r" } });
    assert!(crate::steps::check(STEP, Some(&load))
        .unwrap_err()
        .contains("with.plan is { run, digest }"));
}

fn given(v: serde_json::Value) -> Map<String, Value> {
    v.as_object().cloned().unwrap()
}

/// An intent's inputs: each given value as the text its run is made with,
/// a JSON integer or boolean taken for an `int` or a `bool`, a default
/// filled in where none is given, and the target rendered from them.
#[test]
fn an_intent_s_inputs_are_resolved_and_render_its_target() {
    let wf = example();
    let inputs = wf
        .resolve_inputs(&given(json!({
            "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": 6
        })))
        .unwrap();
    assert_eq!(inputs["replicas"], "6");
    assert_eq!(inputs.len(), 4);
    assert_eq!(
        wf.render_target(&inputs).unwrap(),
        "k8s:shop/Deployment/web"
    );
    // The decimal text of an int is the int.
    let text = wf
        .resolve_inputs(&given(json!({
            "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": "6"
        })))
        .unwrap();
    assert_eq!(text, inputs);

    let drain = parse(DRAIN_EXAMPLE).unwrap().unwrap();
    let inputs = drain
        .resolve_inputs(&given(json!({ "node": "n1" })))
        .unwrap();
    assert_eq!(inputs["allow_local_storage"], "false", "the default");
    let inputs = drain
        .resolve_inputs(&given(json!({ "node": "n1", "allow_local_storage": true })))
        .unwrap();
    assert_eq!(inputs["allow_local_storage"], "true");
    assert_eq!(drain.render_target(&inputs).unwrap(), "k8s:node/n1");
}

/// Each way an input is refused, naming the input and the code.
#[test]
fn an_intent_s_inputs_are_refused_by_name() {
    let wf = example();
    let ok = json!({ "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": 6 });
    let refused = |patch: serde_json::Value| {
        let mut v = ok.clone();
        for (k, x) in patch.as_object().unwrap() {
            if x.is_null() {
                v.as_object_mut().unwrap().remove(k);
            } else {
                v[k] = x.clone();
            }
        }
        wf.resolve_inputs(&given(v)).unwrap_err()
    };
    let r = refused(json!({ "replicas": null }));
    assert_eq!(
        (r.input.as_str(), r.refusal.code()),
        ("replicas", "input_missing")
    );
    let r = refused(json!({ "replicas": 500 }));
    assert_eq!(
        (r.input.as_str(), r.refusal.code()),
        ("replicas", "input_invalid")
    );
    assert!(r.reason.contains("at most 200"), "{r}");
    for bad in [
        json!(6.5),
        json!(true),
        json!([6]),
        json!({ "n": 6 }),
        json!("06"),
        json!(""),
    ] {
        let r = refused(json!({ "replicas": bad }));
        assert_eq!(r.refusal, InputRefusal::Invalid, "{bad}: {r}");
    }
    let r = refused(json!({ "namespace": "a/b" }));
    assert_eq!(
        (r.input.as_str(), r.refusal.code()),
        ("namespace", "input_invalid")
    );
    let r = refused(json!({ "kind": "DaemonSet" }));
    assert_eq!(r.refusal, InputRefusal::Invalid);
    let r = refused(json!({ "namespace": 7 }));
    assert_eq!(
        r.refusal,
        InputRefusal::Invalid,
        "a number is no string input"
    );
    let r = refused(json!({ "colour": "red" }));
    assert_eq!(
        (r.input.as_str(), r.refusal.code()),
        ("colour", "input_unknown")
    );
    for own in RESERVED_INPUTS {
        let mut patch = Map::new();
        patch.insert(own.to_string(), json!("x"));
        let r = refused(Value::Object(patch));
        assert_eq!(r.refusal.code(), "input_reserved", "{own}");
    }
}

/// A target that names an input with no value is an error, never a key
/// with an empty part (which another object could render).
#[test]
fn a_target_is_not_rendered_without_its_inputs() {
    let wf = example();
    let mut inputs: BTreeMap<String, String> =
        [("namespace", "shop"), ("kind", "Deployment"), ("name", "")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    assert!(wf.render_target(&inputs).is_err());
    inputs.remove("name");
    assert!(wf.render_target(&inputs).is_err());
}

/// `k8s.rollback`'s `revision` is optional to declare, not to give: a
/// workflow that declares it without a default asks every caller for one
/// (its compiled runs hold it `required`, as every input), a default fills
/// it in, and a workflow that leaves it out rolls back to the revision
/// before, with no `revision` given to the step at all.
#[test]
fn an_optional_input_is_optional_to_declare_not_to_give() {
    let with_default = minimal(Class::Rollback);
    let given = given(json!({ "namespace": "shop", "name": "web" }));
    let wf = parse(&with_default).unwrap().unwrap();
    wf.check(None).unwrap();
    assert_eq!(wf.resolve_inputs(&given).unwrap()["revision"], "1");

    let declared = with_default.replace(
        "revision: { type: int, min: 1, default: 1 }",
        "revision: { type: int, min: 1 }",
    );
    assert_ne!(declared, with_default);
    let wf = parse(&declared).unwrap().unwrap();
    wf.check(None).unwrap();
    let r = wf.resolve_inputs(&given).unwrap_err();
    assert_eq!(
        (r.input.as_str(), r.refusal),
        ("revision", InputRefusal::Missing)
    );
    // As a run built without it is refused, the same way.
    let mut params: BTreeMap<String, String> =
        [("namespace", "shop"), ("name", "web"), ("intent_id", "i")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    assert!(DagGraph::from_compiled_yaml_with_params(&wf.plan_run().unwrap(), &params).is_err());
    params.insert("revision".to_string(), "2".to_string());
    DagGraph::from_compiled_yaml_with_params(&wf.plan_run().unwrap(), &params).unwrap();

    let left_out = with_default.replace("\n    revision: { type: int, min: 1, default: 1 }", "");
    assert_ne!(left_out, with_default);
    let wf = parse(&left_out).unwrap().unwrap();
    wf.check(None).unwrap();
    assert!(!wf.resolve_inputs(&given).unwrap().contains_key("revision"));
}

/// No action workflow is named as the API's intents are read.
#[test]
fn an_action_is_not_named_intents() {
    let yaml = minimal(Class::Restart);
    let name = yaml
        .lines()
        .find(|l| l.starts_with("name:"))
        .unwrap()
        .to_string();
    for taken in ["intents", "Intents", " intents "] {
        let named = yaml.replace(&name, &format!("name: \"{taken}\""));
        let e = parse(&named).unwrap().unwrap().check(None).unwrap_err();
        assert!(e.to_string().contains("may not be named 'intents'"), "{e}");
    }
}

/// The target a plan run's tasks are given (and the plan names) is the one
/// the intent renders: what an intent holds its plan to.
#[test]
fn a_plan_run_s_target_is_the_intent_s() {
    let wf = example();
    let inputs = wf
        .resolve_inputs(&given(json!({
            "namespace": "shop", "kind": "Deployment", "name": "web", "replicas": 6
        })))
        .unwrap();
    let mut params = inputs.clone();
    params.insert(INTENT_PARAM.to_string(), "int-1".to_string());
    let dag = DagGraph::from_compiled_yaml_with_params(&wf.plan_run().unwrap(), &params).unwrap();
    let rendered = wf.render_target(&inputs).unwrap();
    for task in &dag.spec.tasks {
        // A step's `with:`, as the step is given it (`DAGRON_STEP_WITH`).
        let with = task
            .env
            .iter()
            .find(|e| e.name == crate::steps::WITH_ENV)
            .expect("a step task");
        let with: Value = serde_json::from_str(&with.value).unwrap();
        assert_eq!(with["target"], json!(rendered), "{}", task.name);
    }
}

/// A dead letter named as a compiled action run is refused with the
/// `action_run:` body (any case, trimmed, as `is_reserved` reads it); any
/// other payload, or one that does not read, is not this check's.
#[test]
fn a_dead_letter_of_an_action_run_is_refused() {
    let refused =
        dead_letter_action_run_refusal("dl-1", "name: Action-Plan \ntasks: []\n").expect("refused");
    assert!(refused.starts_with(ACTION_RUN_PREFIX), "{refused}");
    assert!(refused.contains("dead letter 'dl-1'"), "{refused}");
    assert!(refused.contains("driven by its intent"), "{refused}");
    for other in [
        "name: nightly\ntasks: []\n",
        "tasks: []\n",
        "name: [action-plan]\n",
        ": not yaml : [",
    ] {
        assert_eq!(
            dead_letter_action_run_refusal("dl-1", other),
            None,
            "{other}"
        );
    }
}

/// The recovery run and a rollback intent's plan run, as A4.3b compiles
/// them: their names reserved, their tasks, and what each is told.
#[test]
fn the_recovery_and_rollback_plan_runs_are_compiled_as_planned() {
    let wf = check_yaml(EXAMPLE, None).unwrap().unwrap();
    assert!(is_reserved(" Action-Recover "));
    assert!(refuse_reserved_name(RECOVER_DAG).is_err());
    for p in [
        APPLY_RUN_PARAM,
        ROLLS_BACK_RUN_PARAM,
        ROLLS_BACK_DIGEST_PARAM,
    ] {
        assert!(RESERVED_INPUTS.contains(&p), "{p}");
    }
    let recover = wf.compile_recover().unwrap();
    assert_eq!(recover.name, RECOVER_DAG);
    let names: Vec<&str> = recover.tasks.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["plan", "recover"]);
    assert!(
        recover.tasks[0].service_account.is_none(),
        "loading the plan needs no class account"
    );
    assert_eq!(
        recover.tasks[1].service_account.as_deref(),
        Some(wf.action.service_account.as_str())
    );
    let digest = "a".repeat(64);
    let p = params(&[
        ("intent_id", "i-1"),
        ("plan_run", "0193-plan"),
        ("plan_digest", &digest),
        ("apply_run", "0193-apply"),
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("replicas", "5"),
    ]);
    let g = DagGraph::from_compiled_yaml_with_params(&wf.recover_run().unwrap(), &p).unwrap();
    let with = with_of(&g, "recover");
    assert_eq!(with["op"], "recover");
    assert_eq!(with["apply_run"], "0193-apply");
    assert_eq!(
        with["plan"],
        json!({ "run": "0193-plan", "digest": digest })
    );
    assert_eq!(with["checks"], json!(wf.action.verify.checks));
    assert!(with["timeout_secs"].as_u64().is_some_and(|t| t > 0));
    assert_eq!(with["rollback"], "restore_snapshot");
    assert_eq!(with_of(&g, "plan")["op"], "load-plan");
    // Each is a `with:` the step's contract takes.
    for task in ["plan", "recover"] {
        let w = with_of(&g, task);
        check_step_with(w.as_object().unwrap()).unwrap_or_else(|e| panic!("{task}: {e}"));
    }

    let rb = wf.compile_plan_rollback().unwrap();
    assert_eq!(rb.name, PLAN_DAG, "a plan run, as any intent's");
    let p = params(&[
        ("intent_id", "i-2"),
        ("rolls_back_run", "0193-plan"),
        ("rolls_back_digest", &digest),
        ("namespace", "shop"),
        ("kind", "Deployment"),
        ("name", "web"),
        ("replicas", "5"),
    ]);
    let g = DagGraph::from_compiled_yaml_with_params(&wf.plan_rollback_run().unwrap(), &p).unwrap();
    let plan = with_of(&g, "plan");
    assert_eq!(plan["op"], "plan-rollback");
    assert_eq!(
        plan["rolls_back"],
        json!({ "run": "0193-plan", "digest": digest })
    );
    let checks = with_of(&g, "preconditions");
    for p in checks["preconditions"].as_array().unwrap() {
        assert!(
            matches!(p.as_str(), Some("object_exists" | "not_paused")),
            "{p}: a rollback is not judged by the inputs' change"
        );
    }
    for task in ["snapshot", "preconditions", "plan"] {
        let w = with_of(&g, task);
        check_step_with(w.as_object().unwrap()).unwrap_or_else(|e| panic!("{task}: {e}"));
    }
    // The contract refuses what each needs left out.
    let mut w = with_of(&g, "plan");
    w.as_object_mut().unwrap().remove("rolls_back");
    assert!(check_step_with(w.as_object().unwrap())
        .unwrap_err()
        .contains("rolls_back"));
    let mut w = json!({ "op": "recover", "class": "k8s.scale", "target": "t", "intent": "i",
        "inputs": {}, "plan": { "run": "r", "digest": "d" }, "checks": ["rollout_complete"],
        "timeout_secs": 5 });
    assert!(check_step_with(w.as_object().unwrap())
        .unwrap_err()
        .contains("apply_run"));
    w["apply_run"] = json!(7);
    assert!(check_step_with(w.as_object().unwrap())
        .unwrap_err()
        .contains("apply_run is text"));
}
