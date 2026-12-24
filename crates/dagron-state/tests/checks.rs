//! Compiling the check of a rebuild: the document `freshet restate --check` wrote,
//! captured in `tests/fixtures/freshet_check_v1.json`, into one parity task per model.
//! `freshet_check_v1_views.json` is what `freshet plan --check` wrote for a change to a
//! view alone, which leaves nothing to compare.
//!
//! The fixtures are the producer's own output, not a hand-written imitation, so a
//! change on either side of the contract that the other did not follow fails here.

use std::collections::BTreeMap;
use std::process::{Command, Output};

use dagron_state::checks::{
    compile_check, Check, CheckCompileError, CheckEnvelope, CheckOptions, CHECK_CONTRACT_VERSION,
};
use dagron_state::spec::TaskSpec;

const CAPTURED: &str = include_str!("fixtures/freshet_check_v1.json");
const VIEWS: &str = include_str!("fixtures/freshet_check_v1_views.json");

fn captured() -> Check {
    serde_json::from_str(CAPTURED).expect("the captured check parses")
}

fn envelope(options: CheckOptions) -> CheckEnvelope {
    CheckEnvelope { check: captured(), options }
}

fn options() -> CheckOptions {
    CheckOptions {
        env: BTreeMap::from([
            ("PARITY_SOURCE_DSN".into(), "postgresql://reader@warehouse/analytics".into()),
            ("PARITY_TARGET_DSN".into(), "postgresql://reader@warehouse/analytics".into()),
            ("CHECKED".into(), "{{ model }}@{{ partitions }}".into()),
        ]),
        secret_env: BTreeMap::from([
            ("PARITY_SOURCE_PASSWORD".into(), "WAREHOUSE_READER".into()),
            ("PARITY_TARGET_PASSWORD".into(), "WAREHOUSE_READER".into()),
        ]),
        ..CheckOptions::default()
    }
}

fn task<'a>(tasks: &'a [TaskSpec], name: &str) -> &'a TaskSpec {
    tasks.iter().find(|t| t.name == name).unwrap_or_else(|| {
        panic!("no task {name}: {:?}", tasks.iter().map(|t| &t.name).collect::<Vec<_>>())
    })
}

#[test]
fn each_model_is_one_task_and_none_waits_on_another() {
    let spec = compile_check(&envelope(CheckOptions { max_attempts: Some(2), timeout_secs: Some(900), ..options() })).unwrap();
    assert_eq!(spec.name, "backfill-check");
    assert_eq!(spec.tags, ["backfill-check"]);
    let names: Vec<&str> = spec.tasks.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["sales__check", "daily_sales__check", "shops__check"], "one for each unit, in plan order");
    for t in &spec.tasks {
        assert_eq!(t.command, ["dagron-step-sql", "parity"]);
        assert!(t.depends_on.is_empty(), "{}: a comparison only reads", t.name);
        assert_eq!((t.max_attempts, t.timeout_secs), (Some(2), Some(900)));
    }
}

/// A check that does not say how each partition's rows are found, or not for every one:
/// how many there are is passed on, for the step to say that it did not look.
#[test]
fn partitions_that_cannot_be_asked_one_by_one_are_counted() {
    let mut e = envelope(options());
    let of = |e: &CheckEnvelope| {
        let spec = compile_check(e).unwrap();
        task(&spec.tasks, "sales__check").env_value("PARITY_PARTITIONS").map(str::to_string)
    };
    let partitions = e.check.units[0].partitions.as_mut().unwrap();
    partitions.predicates.as_mut().unwrap().remove("2026-06-02").unwrap();
    assert_eq!(of(&e).as_deref(), Some("2"));
    e.check.units[0].partitions.as_mut().unwrap().predicates = None;
    assert_eq!(of(&e).as_deref(), Some("2"));
}

#[test]
fn the_check_sets_what_it_knows_and_the_caller_the_rest() {
    let c = captured();
    let spec = compile_check(&envelope(options())).unwrap();

    let sales = task(&spec.tasks, "sales__check");
    for (k, v) in [
        ("PARITY_SOURCE_ENGINE", "postgres"),
        ("PARITY_SOURCE_SCHEMA", "analytics"),
        ("PARITY_SOURCE_TABLE", "sales"),
        ("PARITY_SOURCE_RELATION", c.units[0].computed.relation.as_str()),
        ("PARITY_SOURCE_WHERE", "day >= DATE '2026-06-01' AND day < DATE '2026-06-03'"),
        ("PARITY_TARGET_ENGINE", "postgres"),
        ("PARITY_TARGET_SCHEMA", "analytics"),
        ("PARITY_TARGET_TABLE", "sales"),
        ("PARITY_TARGET_RELATION", "analytics.sales"),
        ("PARITY_TARGET_WHERE", "day >= DATE '2026-06-01' AND day < DATE '2026-06-03'"),
        ("PARITY_EXCLUDE", "loaded_at"),
        (
            "PARITY_PARTITIONS",
            "{\"2026-06-01\":\"day >= DATE '2026-06-01' AND day < DATE '2026-06-02'\",\
             \"2026-06-02\":\"day >= DATE '2026-06-02' AND day < DATE '2026-06-03'\"}",
        ),
        ("PARITY_SOURCE_DSN", "postgresql://reader@warehouse/analytics"),
        ("CHECKED", "sales@2026-06-01,2026-06-02"),
    ] {
        assert_eq!(sales.env_value(k), Some(v), "{k}");
    }
    assert!(
        sales.env_value("PARITY_SOURCE_RELATION").unwrap().contains("now() as loaded_at from raw_sales"),
        "the source is the model's SQL, byte for byte"
    );
    assert_eq!(sales.env_secret("PARITY_TARGET_PASSWORD"), Some("WAREHOUSE_READER"), "a secret's name, never its value");

    // Nothing volatile: the variable is not set, rather than set to an empty list.
    let daily = task(&spec.tasks, "daily_sales__check");
    assert!(daily.env.iter().all(|e| e.name != "PARITY_EXCLUDE"), "{:?}", daily.env);

    let whole = task(&spec.tasks, "shops__check");
    for k in ["PARITY_SOURCE_WHERE", "PARITY_TARGET_WHERE", "PARITY_PARTITIONS"] {
        assert_eq!(whole.env_value(k), None, "a whole relation compares every row");
    }
    assert_eq!(whole.env_value("CHECKED"), Some("shops@"));
    assert!(spec.tasks.iter().all(|t| !t.artifact_api), "an engine with no artifact API fails a task that asks for it");
    let asked = compile_check(&envelope(CheckOptions { artifact_api: true, ..options() })).unwrap();
    assert!(asked.tasks.iter().all(|t| t.artifact_api));

    // With no `--schema`, the session's own is meant, so none is named.
    let mut bare = envelope(options());
    bare.check.units[0].computed.schema = None;
    bare.check.units[0].built.schema = None;
    let spec = compile_check(&bare).unwrap();
    assert!(spec.tasks[0].env.iter().all(|e| !e.name.ends_with("_SCHEMA")), "{:?}", spec.tasks[0].env);
}

/// The step prints rows that differ unless it is told not to, and a check is run over
/// every table a plan rebuilds.
#[test]
fn no_row_of_data_reaches_the_log_unless_the_caller_asks() {
    let narrow = |o: CheckOptions| {
        let spec = compile_check(&envelope(o)).unwrap();
        let set: Vec<_> = spec.tasks[0].env.iter().filter(|e| e.name == "PARITY_NARROW_ROWS").cloned().collect();
        assert_eq!(set.len(), 1, "set once: {set:?}");
        set[0].value.clone()
    };
    assert_eq!(narrow(options()), "0");
    // A script whose own variable is empty has not asked, and the step's own number is ten.
    for (given, set) in [("5", "5"), ("", "0"), ("  ", "0")] {
        let mut asked = options();
        asked.env.insert("PARITY_NARROW_ROWS".into(), given.into());
        assert_eq!(narrow(asked), set, "{given:?}");
    }
}

/// What the caller leaves out goes with what the document does, and is said in the same place.
#[test]
fn the_caller_can_leave_out_more_columns_of_a_model() {
    let exclude = |of: &[(&str, &[&str])]| CheckOptions {
        exclude: of.iter().map(|(model, columns)| (model.to_string(), columns.iter().map(|c| c.to_string()).collect())).collect(),
        ..options()
    };
    let spec = compile_check(&envelope(exclude(&[
        ("sales", &["LOADED_AT", "payload"]),
        ("daily_sales", &["tags"]),
        ("not_in_this_plan", &["x"]),
    ])))
    .unwrap();
    for (name, left_out) in [("sales__check", vec!["loaded_at", "payload"]), ("daily_sales__check", vec!["tags"])] {
        let t = task(&spec.tasks, name);
        assert_eq!(t.env_value("PARITY_EXCLUDE"), Some(left_out.join(",").as_str()));
        assert_eq!(t.input.as_ref().unwrap()["not_compared"], serde_json::json!(left_out));
    }
    assert_eq!(task(&spec.tasks, "shops__check").env_value("PARITY_EXCLUDE"), None);

    assert_eq!(
        compile_check(&envelope(exclude(&[("sales", &["a, b"])]))).unwrap_err(),
        CheckCompileError::Unlistable { model: "sales".into(), column: "a, b".into() }
    );
    // Whoever sets the step's own variable is told where to say it.
    let mut own = options();
    own.env.insert("PARITY_EXCLUDE".into(), "payload".into());
    let said = compile_check(&envelope(own)).unwrap_err().to_string();
    assert!(said.contains("options.exclude"), "{said}");
}

#[test]
fn what_is_not_compared_is_on_the_run() {
    let spec = compile_check(&envelope(options())).unwrap();
    let input = |name: &str| task(&spec.tasks, name).input.clone().unwrap();

    let sales = input("sales__check");
    assert_eq!(sales["checked_model"], "sales");
    assert_eq!(sales["partition_column"], "day");
    assert_eq!(sales["partitions"], serde_json::json!(["2026-06-01", "2026-06-02"]));
    assert_eq!(sales["not_compared"], serde_json::json!(["loaded_at"]));
    assert_eq!(
        sales["not_checked"],
        serde_json::to_value(captured().not_checked).unwrap(),
        "every model left out, with its reason, on the run's first task"
    );
    assert_eq!(input("shops__check"), serde_json::json!({ "checked_model": "shops" }), "and there alone");
    // A rebuild's tasks say `model`, and the console counts by it what a run rebuilt.
    assert!(spec.tasks.iter().all(|t| t.input.as_ref().unwrap().get("model").is_none()));
}

#[test]
fn a_check_with_nothing_to_compare_is_no_task_and_no_error() {
    let views: Check = serde_json::from_str(VIEWS).unwrap();
    assert!(views.units.is_empty() && !views.not_checked.is_empty(), "{views:?}");
    let spec = compile_check(&CheckEnvelope { check: views, options: options() }).unwrap();
    assert!(spec.tasks.is_empty());
}

#[test]
fn what_cannot_be_compiled_is_refused_and_named() {
    let refused = |change: &dyn Fn(&mut CheckEnvelope)| {
        let mut e = envelope(options());
        change(&mut e);
        compile_check(&e).unwrap_err()
    };

    assert_eq!(CHECK_CONTRACT_VERSION, captured().contract, "the fixture is the contract this build reads");
    assert_eq!(
        refused(&|e| e.check.contract = "freshet-check/2".into()),
        CheckCompileError::Contract { got: "freshet-check/2".into() }
    );

    for name in ["PARITY_SOURCE_WHERE", "PARITY_TARGET_RELATION", "PARITY_TARGET_ENGINE", "PARITY_SOURCE_SCHEMA", "PARITY_TARGET_TABLE", "PARITY_EXCLUDE", "PARITY_PARTITIONS"] {
        let reserved = CheckCompileError::Reserved { name: name.into() };
        assert_eq!(refused(&|e| drop(e.options.env.insert(name.into(), "x".into()))), reserved);
        assert_eq!(refused(&|e| drop(e.options.secret_env.insert(name.into(), "X".into()))), reserved);
    }
    assert_eq!(
        refused(&|e| drop(e.options.env.insert("PARITY_SOURCE_PASSWORD".into(), "x".into()))),
        CheckCompileError::EnvConflict { name: "PARITY_SOURCE_PASSWORD".into() }
    );
    // Options are read before there is anything to compare, so a mistake in them is
    // found by the first check and not by the first one with a unit in it.
    assert_eq!(
        refused(&|e| {
            e.check.units.clear();
            e.options.env.insert("PARITY_EXCLUDE".into(), "x".into());
        }),
        CheckCompileError::Reserved { name: "PARITY_EXCLUDE".into() }
    );

    // The step would compose a blank relation from the schema and the table, and then
    // compare the table with itself.
    assert_eq!(
        refused(&|e| e.check.units[1].computed.relation = " \n".into()),
        CheckCompileError::EmptyRelation { model: "daily_sales".into(), side: "computed" }
    );
    for column in ["net, gross", " loaded_at", ""] {
        assert_eq!(
            refused(&|e| e.check.units[0].volatile.push(column.into())),
            CheckCompileError::Unlistable { model: "sales".into(), column: column.into() }
        );
    }
}

/// A document that does not say what it left out is not read as one that left out nothing.
#[test]
fn a_check_must_say_what_it_left_out() {
    let mut doc: serde_json::Value = serde_json::from_str(CAPTURED).unwrap();
    doc.as_object_mut().unwrap().remove("not_checked");
    let e = serde_json::from_value::<Check>(doc).unwrap_err();
    assert!(e.to_string().contains("not_checked"), "{e}");
}

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dagron-state")).args(args).output().unwrap()
}

fn fixture(name: &str) -> String {
    format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"))
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// `dagron-state check` reads what `freshet plan --check` wrote as it comes, unwrapped.
#[test]
fn the_cli_compiles_the_producer_s_output_unwrapped_and_says_what_it_leaves_out() {
    let out = cli(&["check", &fixture("freshet_check_v1.json")]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    let yaml = text(&out.stdout);
    assert!(yaml.contains("- name: sales__check\n  command:\n  - dagron-step-sql\n  - parity\n"), "{yaml}");
    let said: Vec<String> = text(&out.stderr).lines().map(str::to_string).collect();
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(said[0].starts_with("not checked: last_sale: it is rebuilt by merge"), "{said:?}");
    assert!(said[1].starts_with("not checked: v_sales: a view holds no rows of its own. "), "{said:?}");
}

#[test]
fn the_cli_ends_well_with_no_run_when_there_is_nothing_to_check() {
    let views = fixture("freshet_check_v1_views.json");
    let out = cli(&["check", &views]);
    assert_eq!((out.status.code(), text(&out.stdout)), (Some(0), "Nothing to check.\n".to_string()));
    assert!(text(&out.stderr).starts_with("not checked: v_sales: a view holds no rows of its own. "), "{}", text(&out.stderr));

    let out = cli(&["check", "--json", &views]);
    assert_eq!(out.status.code(), Some(0));
    let spec: serde_json::Value = serde_json::from_slice(&out.stdout).expect("JSON all the same");
    assert_eq!(spec["tasks"], serde_json::json!([]));
}

#[test]
fn the_cli_reads_an_envelope_and_refuses_what_it_would_ignore() {
    let path = std::env::temp_dir().join(format!("dagron-state-check-{}.json", std::process::id()));
    std::fs::write(&path, serde_json::to_vec(&envelope(options())).unwrap()).unwrap();
    let file = path.to_str().unwrap();

    let out = cli(&["check", "--json", file]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    let spec: dagron_state::spec::DagSpec = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(spec, compile_check(&envelope(options())).unwrap(), "the envelope's options, not the defaults");

    let refused = |args: &[&str], why: &str| {
        let out = cli(args);
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        assert!(out.stdout.is_empty() && text(&out.stderr).contains(why), "{args:?}: {}", text(&out.stderr));
    };
    refused(&["check", file, "--command", "true"], "`check` takes no --command");
    refused(&["check", file, "--exit-code"], "`check` takes no --exit-code");
    refused(&["check", file, "--tag", "x"], "are for `envelope`");
    refused(&["check"], "`check` takes exactly one check file");
    refused(&["check", &fixture("freshet_move_v1.json")], "is not a `freshet plan --check` document");
    let _ = std::fs::remove_file(&path);
}

/// The routes, over a socket, in front of a host that keeps the YAML it is handed.
#[cfg(feature = "http")]
mod routes {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::sync::{Arc, Mutex};

    use dagron_state::{router, PlanSubmitter, SubmitError, MOUNT_PREFIX};
    use serde_json::{json, Value};

    #[derive(Default)]
    struct Host {
        submitted: Mutex<Vec<String>>,
        full: bool,
    }

    impl PlanSubmitter for Host {
        async fn submit(&self, yaml: String) -> Result<String, SubmitError> {
            if self.full {
                return Err(SubmitError::Busy("max_active_runs reached".into()));
            }
            self.submitted.lock().unwrap().push(yaml);
            Ok("run-1".into())
        }
    }

    async fn serve(host: Arc<Host>) -> SocketAddr {
        let app = axum::Router::new().nest_service(MOUNT_PREFIX, router(host));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    /// One request, and its answer's status and body.
    async fn call(addr: SocketAddr, method: &'static str, path: &'static str, body: Value) -> (u16, String) {
        tokio::task::spawn_blocking(move || {
            let body = body.to_string();
            let mut s = TcpStream::connect(addr).unwrap();
            write!(
                s,
                "{method} {MOUNT_PREFIX}{path} HTTP/1.1\r\nhost: dagron\r\nconnection: close\r\n\
                 content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            let mut answer = String::new();
            s.read_to_string(&mut answer).unwrap();
            let (head, body) = answer.split_once("\r\n\r\n").expect("a head and a body");
            (head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_string())
        })
        .await
        .unwrap()
    }

    fn json_of(body: &str) -> Value {
        serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {body}"))
    }

    fn doc(text: &str) -> Value {
        json!({ "check": json_of(text) })
    }

    #[tokio::test]
    async fn a_check_is_compiled_or_submitted_and_says_what_it_leaves_out() {
        let host = Arc::new(Host::default());
        let addr = serve(host.clone()).await;
        let left_out = json_of(CAPTURED)["not_checked"].clone();
        let expected = compile_check(&CheckEnvelope { check: captured(), options: CheckOptions::default() }).unwrap().to_yaml().unwrap();

        let (status, body) = call(addr, "POST", "/checks", doc(CAPTURED)).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(json_of(&body), json!({ "yaml": expected, "unit_count": 3, "task_count": 3, "not_checked": left_out }));
        assert!(host.submitted.lock().unwrap().is_empty(), "compiling submits nothing");

        let (status, body) = call(addr, "POST", "/checks/submit", doc(CAPTURED)).await;
        assert_eq!(status, 201, "{body}");
        assert_eq!(json_of(&body), json!({ "run_id": "run-1", "unit_count": 3, "task_count": 3, "not_checked": left_out }));
        assert_eq!(*host.submitted.lock().unwrap(), [expected]);

        let (_, body) = call(addr, "GET", "/contract", Value::Null).await;
        assert_eq!(json_of(&body)["check_contract"], CHECK_CONTRACT_VERSION);
    }

    #[tokio::test]
    async fn a_check_with_nothing_to_compare_makes_no_run_and_is_no_error() {
        let host = Arc::new(Host::default());
        let addr = serve(host.clone()).await;
        for path in ["/checks", "/checks/submit"] {
            let (status, body) = call(addr, "POST", path, doc(VIEWS)).await;
            assert_eq!(status, 200, "{path}: {body}");
            let reply = json_of(&body);
            assert!(reply["message"].as_str().unwrap().starts_with("nothing to check"), "{path}: {body}");
            assert!(reply.get("run_id").is_none() && reply.get("yaml").is_none(), "{path}: {body}");
            assert_eq!(reply["not_checked"][0]["model"], "v_sales", "{path}");
        }
        assert!(host.submitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_check_that_is_refused_says_why() {
        let addr = serve(Arc::new(Host { full: true, ..Host::default() })).await;
        let mut later = doc(CAPTURED);
        later["check"]["contract"] = "freshet-check/2".into();
        let mut reserved = doc(CAPTURED);
        reserved["options"] = json!({ "env": { "PARITY_EXCLUDE": "total" } });
        for path in ["/checks", "/checks/submit"] {
            let (status, body) = call(addr, "POST", path, later.clone()).await;
            assert_eq!((status, body.contains("freshet-check/2")), (400, true), "{path}: {body}");
            let (status, body) = call(addr, "POST", path, reserved.clone()).await;
            assert_eq!((status, body.contains("PARITY_EXCLUDE")), (400, true), "{path}: {body}");
        }
        let (status, body) = call(addr, "POST", "/checks/submit", doc(CAPTURED)).await;
        assert_eq!((status, body.as_str()), (429, "max_active_runs reached"), "the host's answer, as for a move");
    }
}
