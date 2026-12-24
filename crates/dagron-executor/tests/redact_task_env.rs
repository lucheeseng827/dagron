//! A task that prints an API key, through the worker a real task is
//! dispatched by: the log it streams and the output it stores show `***`.
//!
//! Its own test binary: one test sets a var of this process, which a local
//! task inherits, and the redactor reads the process's environment at each
//! dispatch. Dummy values only.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use dagron_core::dag::EnvVar;
use dagron_core::metrics::Metrics;
use dagron_executor::executor::{ExecContext, LocalExecutor, LogChunk};
use dagron_executor::worker::{DispatchPayload, TaskResult, WorkerPool};

/// The engine's own environment: a key and a database URL a task inherits,
/// and a name `DAGRON_REDACT_ENV` lists. Set once, before any dispatch reads it.
fn engine_env() {
    static SET: OnceLock<()> = OnceLock::new();
    SET.get_or_init(|| {
        std::env::set_var("OPENAI_API_KEY", "sk-dummy-inherited-0000");
        std::env::set_var(
            "DATABASE_URL",
            "postgres://app:dummy-db-pw-inherited@db:5432/app",
        );
        std::env::set_var("DAGRON_REDACT_ENV", "MY_SERVICE_DSN");
    });
}

/// Worker actors are registered by name, process-wide: one pool at a time.
static ONE_POOL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `script` run by `sh` through a pool of one, with `env` declared: its
/// result, and every log chunk it streamed. The pool is stopped after it,
/// so that the next can take its workers' names.
async fn dispatch(script: &str, env: &[(&str, &str)]) -> (TaskResult, String) {
    engine_env();
    let _one = ONE_POOL.lock().await;
    let pool = WorkerPool::new(
        1,
        Arc::new(LocalExecutor::default()),
        Arc::new(Metrics::new()),
    )
    .await
    .unwrap();
    let (result_tx, mut results) = tokio::sync::mpsc::unbounded_channel();
    let (log_tx, mut logs) = tokio::sync::mpsc::unbounded_channel::<LogChunk>();
    let mut ctx = ExecContext::new(
        vec!["sh".into(), "-c".into(), script.into()],
        Some(30),
        None,
    );
    ctx.env = env
        .iter()
        .map(|(name, value)| EnvVar {
            name: name.to_string(),
            value: value.to_string(),
            value_from: None,
        })
        .collect();
    pool.dispatch(DispatchPayload {
        task_id: "t-redact".into(),
        worker_id: "w-1".into(),
        ctx,
        attempt: 0,
        max_attempts: 1,
        retry_delay_secs: 0,
        retry_max_delay_secs: None,
        retry_on_timeout: true,
        fence: 1,
        lease_from: None,
        spec: None,
        teardown: false,
        result_tx,
        log_tx: Some(log_tx),
    })
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(60), results.recv())
        .await
        .expect("a result within 60 s")
        .expect("a result");
    pool.stop().await;
    let mut log = String::new();
    while let Ok(chunk) = logs.try_recv() {
        log.push_str(&chunk.chunk);
    }
    (result, log)
}

/// A key the task declares, by a name that ends in `_API_KEY`.
#[tokio::test]
async fn a_declared_api_key_is_masked_in_the_log_and_the_output() {
    let (result, log) = dispatch(
        r#"echo "key=$ANTHROPIC_API_KEY""#,
        &[("ANTHROPIC_API_KEY", "sk-ant-dummy-declared-0000")],
    )
    .await;
    assert!(result.success, "{:?}", result.output);
    let output = result.output.unwrap_or_default();
    for (what, text) in [("log", &log), ("output", &output)] {
        assert!(text.contains("key=***"), "{what}: {text:?}");
        assert!(!text.contains("sk-ant-dummy-declared"), "{what}: {text:?}");
    }
}

/// A key the task inherits from the engine, and declares nowhere.
#[tokio::test]
async fn an_inherited_api_key_is_masked_in_the_log_and_the_output() {
    let (result, log) = dispatch(r#"echo "key=$OPENAI_API_KEY""#, &[]).await;
    assert!(result.success, "{:?}", result.output);
    let output = result.output.unwrap_or_default();
    for (what, text) in [("log", &log), ("output", &output)] {
        assert!(text.contains("key=***"), "{what}: {text:?}");
        assert!(!text.contains("sk-dummy-inherited"), "{what}: {text:?}");
    }
}

/// A name `DAGRON_REDACT_ENV` lists, which no pattern matches, that the task
/// declares rather than inherits.
#[tokio::test]
async fn a_redact_env_name_the_task_declares_is_masked() {
    let (result, log) = dispatch(
        r#"echo "dsn=$MY_SERVICE_DSN plain=$REGION""#,
        &[
            ("MY_SERVICE_DSN", "postgres://app:dummy@db/app"),
            ("REGION", "us-east-1"),
        ],
    )
    .await;
    assert!(result.success, "{:?}", result.output);
    let output = result.output.unwrap_or_default();
    for (what, text) in [("log", &log), ("output", &output)] {
        assert!(text.contains("dsn=*** plain=us-east-1"), "{what}: {text:?}");
    }
}

/// A task that prints a database URL, and its password cut out of it.
const PRINT_DATABASE_URL: &str =
    r#"echo "url=$DATABASE_URL"; pw=${DATABASE_URL#*://*:}; echo "pw=${pw%%@*}""#;

/// A `DATABASE_URL` the task declares: its password is masked in the URL,
/// the rest kept, and alone.
#[tokio::test]
async fn a_declared_database_url_s_password_is_masked() {
    let (result, log) = dispatch(
        PRINT_DATABASE_URL,
        &[(
            "DATABASE_URL",
            "postgres://app:dummy-db-pw-declared@db:5432/app",
        )],
    )
    .await;
    assert!(result.success, "{:?}", result.output);
    let output = result.output.unwrap_or_default();
    for (what, text) in [("log", &log), ("output", &output)] {
        assert!(
            text.contains("url=postgres://app:***@db:5432/app\n"),
            "{what}: {text:?}"
        );
        assert!(text.contains("pw=***\n"), "{what}: {text:?}");
        assert!(!text.contains("dummy-db-pw"), "{what}: {text:?}");
    }
}

/// A `DATABASE_URL` the task inherits from the engine, and declares nowhere.
#[tokio::test]
async fn an_inherited_database_url_s_password_is_masked() {
    let (result, log) = dispatch(PRINT_DATABASE_URL, &[]).await;
    assert!(result.success, "{:?}", result.output);
    let output = result.output.unwrap_or_default();
    for (what, text) in [("log", &log), ("output", &output)] {
        assert!(
            text.contains("url=postgres://app:***@db:5432/app\n"),
            "{what}: {text:?}"
        );
        assert!(text.contains("pw=***\n"), "{what}: {text:?}");
        assert!(!text.contains("dummy-db-pw"), "{what}: {text:?}");
    }
}
