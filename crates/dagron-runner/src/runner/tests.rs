//! The run loop against a stub of dagron-api's protocol, in-process, with the
//! local executor: what it claims runs, its log and result go up, a task it
//! is told to stop is stopped, a session that is gone is replaced, a session
//! cut off is fenced, and a drain ends it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, post};
use axum::{Json, Router};
use dagron_core::isolation::{Enforcer, ExecutorKind};
use dagron_core::runner::{Claimed, Heartbeat, Job, LogSegment, Report, Secrets};
use dagron_executor::executor::LocalExecutor;
use serde_json::json;

use super::*;

#[derive(Default)]
struct Stub {
    jobs: Vec<Job>,
    sessions: Vec<String>,
    /// Sessions answered 410 from now on.
    gone: Vec<String>,
    /// Tasks a heartbeat says to stop.
    cancel: Vec<String>,
    /// Said with the next claim and every heartbeat.
    drain: bool,
    heartbeats: Vec<(String, Vec<String>)>,
    logs: Vec<(String, u64, String)>,
    /// The numbers of the log segments that replace the log.
    resets: Vec<u64>,
    /// Log segments kept and then answered 503, as if the answer were lost.
    lose_log_answers: usize,
    /// Every log segment refused, 409: the log is past what is kept of one.
    refuse_logs: bool,
    /// Every log segment answered so, once it is counted.
    log_status: Option<StatusCode>,
    /// How long a log segment of each of these tasks takes to be answered.
    slow_logs: HashMap<String, Duration>,
    results: Vec<(String, Report)>,
    closed: Vec<String>,
    /// Each segment and each result as it came, and when.
    events: Vec<(std::time::Instant, String)>,
    /// The sessions' lease, in seconds: 30 where not set, so that no test
    /// comes near a fence but those that mean to.
    lease_secs: u64,
    /// Cut off: heartbeats, claims, logs and results answered 503 (1), or
    /// not answered until the cut ends, and then 503 (2). Opening a session
    /// is not cut.
    cut: u8,
    /// Results answered 503, and only counted.
    refuse_results: bool,
    /// Results of this fence answered 409, and only counted: the task was taken back.
    taken_back: Option<i64>,
    result_tries: usize,
    /// Each task a claim handed out, and when.
    handed_out: Vec<(std::time::Instant, String)>,
}

/// Where the stub is cut off: the answer to give, once the cut is over for
/// a hang.
async fn cut_off(stub: &Shared) -> Option<Response> {
    let cut = stub.lock().unwrap().cut;
    match cut {
        0 => None,
        1 => Some(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        _ => {
            while stub.lock().unwrap().cut != 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Some(StatusCode::SERVICE_UNAVAILABLE.into_response())
        }
    }
}

type Shared = Arc<Mutex<Stub>>;

async fn open(State(stub): State<Shared>) -> Response {
    let mut stub = stub.lock().unwrap();
    let id = format!("s{}", stub.sessions.len() + 1);
    stub.sessions.push(id.clone());
    let lease_secs = if stub.lease_secs == 0 { 30 } else { stub.lease_secs };
    (
        StatusCode::CREATED,
        Json(json!({
            "session_id": id, "protocol": 0, "labels": ["test"], "capacity": 2,
            "lease_secs": lease_secs, "heartbeat_secs": 1,
            "lease_expires_at": "2099-01-01T00:00:00+00:00",
        })),
    )
        .into_response()
}

async fn claim(State(stub): State<Shared>, Path(id): Path<String>) -> Response {
    if let Some(cut) = cut_off(&stub).await {
        return cut;
    }
    {
        let mut s = stub.lock().unwrap();
        if s.gone.contains(&id) {
            return StatusCode::GONE.into_response();
        }
        if !s.jobs.is_empty() {
            let tasks = std::mem::take(&mut s.jobs);
            let now = std::time::Instant::now();
            s.handed_out
                .extend(tasks.iter().map(|t| (now, t.task_id.clone())));
            return Json(Claimed {
                tasks,
                drain: s.drain,
                ..Claimed::default()
            })
            .into_response();
        }
        if s.drain {
            return Json(Claimed {
                drain: true,
                ..Claimed::default()
            })
            .into_response();
        }
    }
    // A long-poll that found nothing.
    tokio::time::sleep(Duration::from_millis(100)).await;
    Json(Claimed::default()).into_response()
}

async fn heartbeat(
    State(stub): State<Shared>,
    Path(id): Path<String>,
    Json(hb): Json<Heartbeat>,
) -> Response {
    if let Some(cut) = cut_off(&stub).await {
        return cut;
    }
    let mut s = stub.lock().unwrap();
    if s.gone.contains(&id) {
        return StatusCode::GONE.into_response();
    }
    let running: Vec<String> = hb.running.iter().map(|h| h.task_id.clone()).collect();
    let cancel: Vec<String> = running
        .iter()
        .filter(|t| s.cancel.contains(t))
        .cloned()
        .collect();
    s.heartbeats.push((id, running));
    Json(json!({ "lease_expires_at": "2099-01-01T00:00:00+00:00", "cancel": cancel, "drain": s.drain }))
        .into_response()
}

async fn close(State(stub): State<Shared>, Path(id): Path<String>) -> Response {
    stub.lock().unwrap().closed.push(id);
    Json(json!({ "ended": true })).into_response()
}

async fn log(
    State(stub): State<Shared>,
    Path((task, seq)): Path<(String, u64)>,
    Json(seg): Json<LogSegment>,
) -> Response {
    if let Some(cut) = cut_off(&stub).await {
        return cut;
    }
    let slow = stub.lock().unwrap().slow_logs.get(&task).copied();
    if let Some(slow) = slow {
        tokio::time::sleep(slow).await;
    }
    let mut s = stub.lock().unwrap();
    if seg.reset {
        s.resets.push(seq);
    }
    s.events
        .push((std::time::Instant::now(), format!("log {task} {seq}")));
    s.logs.push((task, seq, seg.text));
    if s.refuse_logs {
        return StatusCode::CONFLICT.into_response();
    }
    if let Some(status) = s.log_status {
        return status.into_response();
    }
    if s.lose_log_answers > 0 {
        s.lose_log_answers -= 1;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn result(
    State(stub): State<Shared>,
    Path(task): Path<String>,
    Json(report): Json<Report>,
) -> Response {
    if let Some(cut) = cut_off(&stub).await {
        return cut;
    }
    let mut s = stub.lock().unwrap();
    if s.refuse_results {
        s.result_tries += 1;
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if s.taken_back == Some(report.fence) {
        s.result_tries += 1;
        return StatusCode::CONFLICT.into_response();
    }
    s.events
        .push((std::time::Instant::now(), format!("result {task}")));
    s.results.push((task, report));
    Json(json!({ "recorded": true })).into_response()
}

/// A stub dagron-api, served on a port of its own: its URL.
async fn serve(stub: Shared) -> String {
    let app = Router::new()
        .route("/runner/v1/sessions", post(open))
        .route("/runner/v1/sessions/{id}", delete(close))
        .route("/runner/v1/sessions/{id}/claim", post(claim))
        .route("/runner/v1/sessions/{id}/heartbeat", post(heartbeat))
        .route("/runner/v1/tasks/{id}/logs/{seq}", post(log))
        .route("/runner/v1/tasks/{id}/result", post(result))
        .with_state(stub);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn job(task_id: &str, script: &str, env: Vec<dagron_core::dag::EnvVar>) -> Job {
    let mut job: Job = serde_json::from_value(json!({
        "task_id": task_id, "run_id": "run-1", "name": task_id, "fence": 5, "attempt": 0,
        "command": ["sh", "-c", script],
    }))
    .unwrap();
    job.env = env;
    job
}

/// Worker actors are registered by name, process-wide: one runner at a time.
/// Each test holds this until its runner has stopped.
static ONE_RUNNER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn start(
    stub: &Shared,
    secrets: Secrets,
) -> (tokio::task::JoinHandle<Result<()>>, watch::Sender<Shutdown>) {
    start_on(stub, secrets, Arc::new(LocalExecutor::default())).await
}

/// [`start`], with the tasks run on `executor`.
async fn start_on(
    stub: &Shared,
    secrets: Secrets,
    executor: Arc<dyn dagron_executor::executor::Executor>,
) -> (tokio::task::JoinHandle<Result<()>>, watch::Sender<Shutdown>) {
    start_with(stub, secrets, executor, true).await
}

/// [`start_on`], self-fencing or not.
async fn start_with(
    stub: &Shared,
    secrets: Secrets,
    executor: Arc<dyn dagron_executor::executor::Executor>,
    self_fence: bool,
) -> (tokio::task::JoinHandle<Result<()>>, watch::Sender<Shutdown>) {
    let runner = build(stub, secrets, executor, self_fence).await;
    let (tx, rx) = watch::channel(Shutdown::No);
    (tokio::spawn(runner.run(rx)), tx)
}

/// A runner of the stub, not yet running.
async fn build(
    stub: &Shared,
    secrets: Secrets,
    executor: Arc<dyn dagron_executor::executor::Executor>,
    self_fence: bool,
) -> Runner {
    let url = serve(Arc::clone(stub)).await;
    let cfg = Config {
        url: url.clone(),
        name: None,
        labels: vec![],
        capacity: 2,
        executor: ExecutorKind::Local,
        secrets,
        token_file: "unused".into(),
        join_token_file: None,
        drain_timeout: None,
        oidc_request_url: format!("{url}/oidc/token"),
        artifact_api_url: format!("{url}/task/v1/artifacts"),
        self_fence,
    };
    let host = Host {
        kind: ExecutorKind::Local,
        executor,
        enforcer: Enforcer::from(ExecutorKind::Local),
        floor: None,
        docker_daemon: None,
        installation: None,
        secrets,
        oidc_request_url: format!("{url}/oidc/token"),
        artifact_api_url: format!("{url}/task/v1/artifacts"),
        metrics: Arc::default(),
    };
    Runner::new(cfg, Client::new(&url).unwrap().with_token("dgr_test"), host)
        .await
        .unwrap()
}

/// Wait up to 20 s for the stub to say `done`.
async fn until(stub: &Shared, what: &str, done: impl Fn(&Stub) -> bool) {
    for _ in 0..200 {
        if done(&stub.lock().unwrap()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn a_claimed_task_runs_and_its_log_and_result_go_up() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-ok", "echo hello; echo bye", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let (task, report) = &s.results[0];
        assert_eq!(
            (task.as_str(), report.fence, report.session_id.as_str()),
            ("t-ok", 5, "s1")
        );
        assert_eq!(report.outcome, Outcome::Succeeded);
        assert!(
            report.output.contains("hello") && report.output.contains("bye"),
            "{}",
            report.output
        );
        // Its log went up before its result, from its first segment.
        let log: String = s
            .logs
            .iter()
            .filter(|(t, _, _)| t == "t-ok")
            .map(|(_, _, text)| text.as_str())
            .collect();
        assert!(log.contains("hello"), "{log}");
        assert_eq!(s.logs.iter().find(|(t, _, _)| t == "t-ok").unwrap().1, 0);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        stub.lock().unwrap().closed,
        ["s1", "s1"],
        "told it drains, then that it is over"
    );
}

/// A tick sends a segment of a task's log: the rest waits, due at the next,
/// or goes with its result.
#[tokio::test]
async fn a_tick_sends_a_segment_of_a_task_s_log_and_the_rest_waits() {
    let stub: Shared = Default::default();
    let client = Client::new(&serve(Arc::clone(&stub)).await)
        .unwrap()
        .with_token("dgr_test");
    let mut bufs = HashMap::new();
    let rest = "y".repeat(10);
    keep(
        &mut bufs,
        LogChunk {
            task_id: "t".into(),
            fence: 5,
            chunk: format!("{}{rest}", "x".repeat(LOG_SEGMENT_MAX)),
            first: true,
        },
    );
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), 1).await;
    assert_eq!(stub.lock().unwrap().logs.len(), 1);
    let buf = &bufs["t"];
    assert_eq!(buf.pending, rest);
    assert!(buf.since.is_some(), "the rest is due at the next tick");
    flush_last(
        &client,
        "s1",
        "t",
        bufs.get_mut("t").unwrap(),
        Instant::now() + RESULT_GIVE_UP,
    )
    .await;
    let s = stub.lock().unwrap();
    assert_eq!(s.logs.len(), 2);
    assert_eq!(s.logs[1].2, rest);
}

/// A segment dagron-api may have written, its answer lost, goes again as the
/// same segment: what the task wrote since goes in the next, not in it, or
/// dagron-api, reading the number as written, would never keep it.
#[tokio::test]
async fn a_log_segment_whose_answer_is_lost_goes_again_as_it_was() {
    let stub: Shared = Default::default();
    let client = Client::new(&serve(Arc::clone(&stub)).await)
        .unwrap()
        .with_token("dgr_test");
    let chunk = |text: &str, first: bool| LogChunk {
        task_id: "t".into(),
        fence: 5,
        chunk: text.into(),
        first,
    };
    let mut bufs = HashMap::new();
    keep(&mut bufs, chunk("one\n", true));
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    keep(&mut bufs, chunk("two\n", false));
    stub.lock().unwrap().lose_log_answers = 1;
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    // The task writes on before the next tick.
    keep(&mut bufs, chunk("three\n", false));
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    let sent: Vec<(u64, String)> = stub
        .lock()
        .unwrap()
        .logs
        .iter()
        .map(|(_, seq, text)| (*seq, text.clone()))
        .collect();
    assert_eq!(
        sent,
        [
            (0, "one\n".to_string()),
            (1, "two\n".to_string()),
            (1, "two\n".to_string()),
            (2, "three\n".to_string()),
        ]
    );

    // A seal while one waits replaces it, as the whole log, and is numbered
    // past it: dagron-api may have written the one that waited.
    stub.lock().unwrap().lose_log_answers = 1;
    keep(&mut bufs, chunk("four\n", false));
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    keep(&mut bufs, chunk("one\ntwo\nthree\nfour\n", true));
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    keep(&mut bufs, chunk("five\n", false));
    flush(&client, "s1", "t", bufs.get_mut("t").unwrap(), usize::MAX).await;
    let s = stub.lock().unwrap();
    assert_eq!(
        s.logs[4..]
            .iter()
            .map(|(_, seq, text)| (*seq, text.as_str()))
            .collect::<Vec<_>>(),
        [(3, "four\n"), (4, "one\ntwo\nthree\nfour\n"), (5, "five\n")]
    );
    assert_eq!(s.resets, [0, 4], "the first, and the seal");
}

#[tokio::test]
async fn a_failing_task_is_said_failed_with_what_it_printed() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-fail", "echo broken >&2; exit 3", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let report = &s.results[0].1;
        assert_eq!(report.outcome, Outcome::Failed);
        assert!(report.output.contains("broken"), "{}", report.output);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// An executor whose every task times out, and whose process it could not
/// see go: the end a local task's executor says once its hold is out
/// (`EndUnconfirmed`). No real process can be made that a kill does not end.
struct UnconfirmedTimeout;

#[async_trait::async_trait]
impl dagron_executor::executor::Executor for UnconfirmedTimeout {
    async fn execute(
        &self,
        _ctx: &dagron_executor::executor::ExecContext,
    ) -> Result<dagron_executor::executor::ExecOutput> {
        use dagron_executor::executor::{EndUnconfirmed, TimeoutError};
        Err(anyhow::Error::new(TimeoutError { secs: 1 })
            .context(EndUnconfirmed("pid 7 still there".into())))
    }
}

/// A timeout whose process the runner could not see go goes up as a timeout
/// that is not to be tried again, so that the engine does not start another
/// attempt beside it; an ordinary failure goes up as one that may be.
#[tokio::test]
async fn a_timeout_whose_process_was_not_seen_to_go_is_said_not_to_be_retried() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-held", "sleep 600", vec![]));
    let (run, stop) = start_on(&stub, Secrets::Server, Arc::new(UnconfirmedTimeout)).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let (task, report) = &s.results[0];
        assert_eq!(task, "t-held");
        assert_eq!(report.outcome, Outcome::TimedOut);
        assert!(!report.retryable, "said not to be tried again");
        assert!(
            report.output.contains("not seen to stop"),
            "{}",
            report.output
        );
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // The same runner's word on an ordinary failure, for contrast.
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-fail", "exit 3", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let report = &s.results[0].1;
        assert_eq!(report.outcome, Outcome::Failed);
        assert!(report.retryable);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_task_the_heartbeat_says_to_stop_is_stopped_and_said_cancelled() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-long", "sleep 60", vec![]));
        s.cancel.push("t-long".into());
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the cancelled result", |s| !s.results.is_empty()).await;
    assert_eq!(
        stub.lock().unwrap().results[0].1.outcome,
        Outcome::Cancelled
    );
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_session_that_is_gone_has_its_tasks_stopped_and_another_is_opened() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-cut", "sleep 60", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the task held", |s| {
        s.heartbeats
            .iter()
            .any(|(_, r)| r.contains(&"t-cut".to_string()))
    })
    .await;
    stub.lock().unwrap().gone.push("s1".into());
    until(&stub, "a second session", |s| s.sessions.len() >= 2).await;
    until(&stub, "the stopped task's result", |s| {
        !s.results.is_empty()
    })
    .await;
    {
        let s = stub.lock().unwrap();
        assert_eq!(s.results[0].1.outcome, Outcome::Cancelled);
        assert_eq!(s.results[0].1.session_id, "s1");
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// dagron-api gives a lost session's tasks to other runners, so a session
/// lost while it drains has its tasks stopped here too: the drain does not
/// wait for work that now runs elsewhere.
#[tokio::test]
async fn a_session_lost_while_it_drains_has_its_tasks_stopped() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-drain-cut", "sleep 60", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the task held", |s| {
        s.heartbeats
            .iter()
            .any(|(_, r)| r.contains(&"t-drain-cut".to_string()))
    })
    .await;
    stop.send(Shutdown::Drain).unwrap();
    until(&stub, "the drain said", |s| s.closed.contains(&"s1".to_string())).await;
    stub.lock().unwrap().gone.push("s1".into());
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("the drain waited on a task its lost session no longer holds")
        .unwrap()
        .unwrap();
    let s = stub.lock().unwrap();
    assert_eq!(s.results.len(), 1);
    assert_eq!(s.results[0].1.outcome, Outcome::Cancelled);
}

#[tokio::test]
async fn a_drain_dagron_api_asks_for_lets_the_task_finish_and_ends_the_runner() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-drain", "sleep 1; echo done", vec![]));
        s.drain = true;
    }
    let (run, _stop) = start(&stub, Secrets::Server).await;
    // It exits by itself, once its task is over and said.
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let s = stub.lock().unwrap();
    assert_eq!(s.results.len(), 1);
    assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
    assert_eq!(s.closed.last().map(String::as_str), Some("s1"));
}

#[tokio::test]
async fn secrets_stay_home_and_are_masked_in_what_goes_up() {
    let _one = ONE_RUNNER.lock().await;
    // The runner's own store: DAGRON_SECRET_<NAME>.
    std::env::set_var("DAGRON_SECRET_RUNNER_TEST_TOKEN", "sup3r-s3cret-value");
    let stub: Shared = Default::default();
    let token = dagron_core::dag::EnvVar {
        name: "TOKEN".into(),
        value: String::new(),
        value_from: Some(dagron_core::dag::SecretRef {
            secret: "runner_test_token".into(),
            optional: false,
        }),
    };
    let missing = dagron_core::dag::EnvVar {
        name: "OTHER".into(),
        value: String::new(),
        value_from: Some(dagron_core::dag::SecretRef {
            secret: "runner_test_absent".into(),
            optional: false,
        }),
    };
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-home", "echo token=$TOKEN", vec![token]));
        s.jobs.push(job("t-absent", "echo never", vec![missing]));
    }
    let (run, stop) = start(&stub, Secrets::Home).await;
    until(&stub, "both results", |s| s.results.len() == 2).await;
    {
        let s = stub.lock().unwrap();
        let home = &s.results.iter().find(|(t, _)| t == "t-home").unwrap().1;
        assert_eq!(home.outcome, Outcome::Succeeded);
        assert!(
            !home.output.contains("sup3r-s3cret-value"),
            "{}",
            home.output
        );
        assert!(home.output.contains("token=***"), "{}", home.output);
        let absent = &s.results.iter().find(|(t, _)| t == "t-absent").unwrap().1;
        assert_eq!(absent.outcome, Outcome::Failed);
        assert!(
            absent.output.contains("runner_test_absent"),
            "{}",
            absent.output
        );
        assert!(s
            .logs
            .iter()
            .all(|(_, _, text)| !text.contains("sup3r-s3cret-value")));
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// The end of a task's log goes up before its result, though the answers to
/// it are lost: the same segment, number and text, until one is answered.
/// It used to go once, and was dropped at the first answer that was lost.
#[tokio::test]
async fn the_end_of_a_log_goes_up_before_its_result_through_lost_answers() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-lost", "echo hello; echo bye", vec![]));
        s.lose_log_answers = 2;
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let sent: Vec<(u64, &str)> = s
            .logs
            .iter()
            .filter(|(t, _, _)| t == "t-lost")
            .map(|(_, seq, text)| (*seq, text.as_str()))
            .collect();
        assert_eq!(sent, [(0, "hello\nbye\n"); 3], "sent again as it was");
        let said = s
            .events
            .iter()
            .position(|(_, e)| e == "result t-lost")
            .unwrap();
        assert!(
            s.events[..said]
                .iter()
                .filter(|(_, e)| e.starts_with("log t-lost"))
                .count()
                == 3
                && s.events[said..].iter().all(|(_, e)| !e.starts_with("log ")),
            "every segment before the result: {:?}",
            s.events.iter().map(|(_, e)| e).collect::<Vec<_>>()
        );
        assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A log dagron-api keeps no more of (409) is given up at once, and the
/// result is said all the same.
#[tokio::test]
async fn a_log_dagron_api_will_not_keep_does_not_hold_up_the_result() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-full", "echo hello", vec![]));
        s.refuse_logs = true;
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
        assert_eq!(s.logs.len(), 1, "tried once: the log is not kept");
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// The end of a task's log is held for its answer past the four seconds it
/// used to be given: the same segment, number and text, until one is
/// answered, and only then the result. The waits are 0.25, 0.5, 1, 2 and 4
/// seconds, so the sixth try, the first answered, comes 7.75 s after the
/// first. It used to be tried five times in all, and the result said
/// without it.
#[tokio::test]
async fn the_end_of_a_log_held_past_four_seconds_goes_up_before_its_result() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-held", "echo hello; echo bye", vec![]));
        s.lose_log_answers = 5;
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let sent: Vec<(u64, &str)> = s
            .logs
            .iter()
            .filter(|(t, _, _)| t == "t-held")
            .map(|(_, seq, text)| (*seq, text.as_str()))
            .collect();
        assert_eq!(sent, [(0, "hello\nbye\n"); 6], "sent again as it was");
        let said = s
            .events
            .iter()
            .position(|(_, e)| e == "result t-held")
            .unwrap();
        assert!(
            s.events[..said]
                .iter()
                .filter(|(_, e)| e.starts_with("log t-held"))
                .count()
                == 6
                && s.events[said..].iter().all(|(_, e)| !e.starts_with("log ")),
            "every segment before the result: {:?}",
            s.events.iter().map(|(_, e)| e).collect::<Vec<_>>()
        );
        let first = s
            .events
            .iter()
            .find(|(_, e)| e.starts_with("log t-held"))
            .unwrap()
            .0;
        let held = s.events[said].0.duration_since(first);
        assert!(held >= Duration::from_secs(7), "held {held:?}");
        assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// dagron-api cut off as a task ends, for six seconds: the end of its log is
/// held, and goes in once dagron-api answers again, before its result. The
/// cut is well inside the fence's 15 s at the stub's 30 s lease.
#[tokio::test]
async fn a_cut_through_a_task_s_end_holds_its_result_until_its_log_is_in() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    stub.lock()
        .unwrap()
        .jobs
        .push(job("t-cut", "sleep 1; echo hello; echo bye", vec![]));
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the task handed out", |s| !s.handed_out.is_empty()).await;
    stub.lock().unwrap().cut = 1;
    tokio::time::sleep(Duration::from_secs(6)).await;
    stub.lock().unwrap().cut = 0;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let log: String = s
            .logs
            .iter()
            .filter(|(t, _, _)| t == "t-cut")
            .map(|(_, _, text)| text.as_str())
            .collect();
        assert_eq!(log, "hello\nbye\n");
        let said = s
            .events
            .iter()
            .position(|(_, e)| e == "result t-cut")
            .unwrap();
        assert!(
            s.events[said..].iter().all(|(_, e)| !e.starts_with("log ")),
            "every segment before the result: {:?}",
            s.events.iter().map(|(_, e)| e).collect::<Vec<_>>()
        );
        assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A log dagron-api refuses for good (422, here) is tried once and dropped:
/// asking again would be answered the same, and the result is said at once.
#[tokio::test]
async fn a_log_dagron_api_refuses_for_good_does_not_hold_up_the_result() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-refused", "echo hello", vec![]));
        s.log_status = Some(StatusCode::UNPROCESSABLE_ENTITY);
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        assert_eq!(s.results[0].1.outcome, Outcome::Succeeded);
        assert_eq!(s.logs.len(), 1, "tried once: the log is not taken");
        let events: Vec<&str> = s.events.iter().map(|(_, e)| e.as_str()).collect();
        assert_eq!(events, ["log t-refused 0", "result t-refused"]);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// The end of a log dagron-api does not answer is given up at its deadline,
/// not held past it: tried at 0, 0.25, 0.75 and 1.75 s, and then once more
/// at the deadline, 2 s.
#[tokio::test]
async fn the_end_of_a_log_is_given_up_at_its_deadline() {
    let stub: Shared = Default::default();
    stub.lock().unwrap().cut = 1;
    let client = Client::new(&serve(Arc::clone(&stub)).await)
        .unwrap()
        .with_token("dgr_test");
    let mut bufs = HashMap::new();
    keep(
        &mut bufs,
        LogChunk {
            task_id: "t".into(),
            fence: 5,
            chunk: "the end\n".into(),
            first: true,
        },
    );
    let started = Instant::now();
    flush_last(
        &client,
        "s1",
        "t",
        bufs.get_mut("t").unwrap(),
        started + Duration::from_secs(2),
    )
    .await;
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(2) && took < Duration::from_millis(3500),
        "took {took:?}"
    );
    let buf = &bufs["t"];
    assert!(!buf.dead, "given up, not refused");
    assert_eq!(buf.pending, "the end\n", "it waits still");
}

/// A result whose deadline has passed, its log having taken all of it, is
/// still tried once, and only once.
#[tokio::test]
async fn a_result_past_its_deadline_is_tried_once() {
    let stub: Shared = Default::default();
    stub.lock().unwrap().refuse_results = true;
    let client = Client::new(&serve(Arc::clone(&stub)).await)
        .unwrap()
        .with_token("dgr_test");
    let report = Report {
        session_id: "s1".into(),
        fence: 5,
        outcome: Outcome::Succeeded,
        exit_code: None,
        output: String::new(),
        retryable: true,
        end_unconfirmed: Some(false),
    };
    let started = Instant::now();
    say(
        client,
        Arc::new(super::Shared::default()),
        Arc::new(AtomicBool::new(false)),
        "t".into(),
        report,
        started,
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(1), "no wait");
    assert_eq!(stub.lock().unwrap().result_tries, 1);
}

/// The end of one task's log, going up slowly after its result, does not
/// hold up another task's log, which goes up at its tick as it did.
#[tokio::test]
async fn a_tail_after_a_result_does_not_hold_up_another_task_s_log() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        // Three segments of a MiB at most, each answered a second and a
        // half late. On stderr, which is in the log and not the output: an
        // output so long is more than the stub takes in a result.
        s.jobs.push(job(
            "t-slow",
            "yes 'line of the slow task' | head -n 140000 >&2",
            vec![],
        ));
        s.jobs
            .push(job("t-quick", "sleep 1; echo quick; sleep 4", vec![]));
        s.slow_logs
            .insert("t-slow".into(), Duration::from_millis(1500));
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "both results", |s| s.results.len() == 2).await;
    {
        let s = stub.lock().unwrap();
        let at = |what: &str| {
            s.events
                .iter()
                .find(|(_, e)| e.starts_with(what))
                .map(|(at, _)| *at)
                .unwrap_or_else(|| panic!("no {what}"))
        };
        assert!(
            s.logs.iter().filter(|(t, _, _)| t == "t-slow").count() >= 3,
            "the slow task's log is three segments"
        );
        assert!(
            at("log t-quick") < at("result t-slow"),
            "the quick task's line went up while the slow one's end was going up"
        );
        let slow: usize = s
            .logs
            .iter()
            .filter(|(t, _, _)| t == "t-slow")
            .map(|(_, _, text)| text.len())
            .sum();
        assert_eq!(slow, 140_000 * 22, "all of it, before its result");
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

// ── Self-fencing ─────────────────────────────────────────────────────────────

/// A file of the test's own, gone first.
fn scratch(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("dagron-runner-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn size_of(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

/// A runner cut off from dagron-api (`cut`: 503s, or calls that hang) stops
/// its task once half the session's lease has gone by without a heartbeat
/// answered, and says nothing of it once the cut is over: no log and no
/// result. It opens another session meanwhile.
async fn a_cut_off_runner_is_fenced(cut: u8, name: &str) {
    let _one = ONE_RUNNER.lock().await;
    let file = scratch(name);
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.lease_secs = 3;
        s.jobs.push(job(
            name,
            &format!("while :; do echo x >> '{}'; sleep 0.1; done", file.display()),
            vec![],
        ));
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the task held", |s| {
        s.heartbeats.iter().any(|(_, r)| r.contains(&name.to_string()))
    })
    .await;
    // Bounded as `until` is: a task that never writes fails the test, and
    // lets the other runner tests go, rather than hanging them all.
    let mut waited = 0;
    while size_of(&file) == 0 {
        assert!(waited < 200, "the task never wrote to {}", file.display());
        waited += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let logs_before = {
        let mut s = stub.lock().unwrap();
        s.cut = cut;
        s.logs.iter().filter(|(t, _, _)| t == name).count()
    };
    // The fence trips 1.5 s after the last heartbeat answered, at most 1 s
    // before the cut; the task is killed at once (a budget of 0 at this
    // lease), within the Keeper's second.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let stopped_at = size_of(&file);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(size_of(&file), stopped_at, "the task still runs");
    stub.lock().unwrap().cut = 0;
    until(&stub, "a second session", |s| s.sessions.len() >= 2).await;
    // Time for anything the runner had left to say.
    tokio::time::sleep(Duration::from_secs(3)).await;
    {
        let s = stub.lock().unwrap();
        assert!(
            s.results.iter().all(|(t, _)| t != name),
            "a fenced task's result was said: {:?}",
            s.results
        );
        assert_eq!(
            s.logs.iter().filter(|(t, _, _)| t == name).count(),
            logs_before,
            "a fenced task's log went up after the cut"
        );
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = std::fs::remove_file(&file);
}

#[tokio::test]
async fn a_cut_off_runner_stops_its_task_and_says_nothing() {
    a_cut_off_runner_is_fenced(1, "t-fenced").await;
}

/// The same with calls that hang: a heartbeat that is not answered does not
/// hold the fence off.
#[tokio::test]
async fn a_hung_heartbeat_does_not_hold_off_the_fence() {
    a_cut_off_runner_is_fenced(2, "t-fenced-hung").await;
}

/// A blip well inside the fence's window: a heartbeat fails, the next is
/// tried two seconds on and answered, and the task runs to its end.
#[tokio::test]
async fn a_blip_shorter_than_the_tolerance_does_not_fence() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        // A window of 4 s: a heartbeat a second, and one tried again 2 s
        // after it failed, is answered within it.
        s.lease_secs = 8;
        s.jobs.push(job("t-blip", "sleep 4; echo done", vec![]));
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the task held", |s| {
        s.heartbeats.iter().any(|(_, r)| r.contains(&"t-blip".to_string()))
    })
    .await;
    stub.lock().unwrap().cut = 1;
    tokio::time::sleep(Duration::from_secs(1)).await;
    stub.lock().unwrap().cut = 0;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let report = &s.results[0].1;
        assert_eq!((report.outcome, report.session_id.as_str()), (Outcome::Succeeded, "s1"));
        assert!(report.output.contains("done"), "{}", report.output);
        assert_eq!(s.sessions, ["s1"], "not fenced");
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// With self-fencing off, a runner cut off for longer than the window runs
/// its task on and says its result, as it always did.
#[tokio::test]
async fn with_self_fence_off_a_cut_off_runner_runs_on() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.lease_secs = 3;
        s.jobs.push(job("t-on", "sleep 7; echo done", vec![]));
    }
    let (run, stop) =
        start_with(&stub, Secrets::Server, Arc::new(LocalExecutor::default()), false).await;
    until(&stub, "the task held", |s| {
        s.heartbeats.iter().any(|(_, r)| r.contains(&"t-on".to_string()))
    })
    .await;
    stub.lock().unwrap().cut = 1;
    tokio::time::sleep(Duration::from_secs(5)).await;
    stub.lock().unwrap().cut = 0;
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let report = &s.results[0].1;
        assert_eq!((report.outcome, report.session_id.as_str()), (Outcome::Succeeded, "s1"));
        assert!(report.output.contains("done"), "{}", report.output);
        assert_eq!(s.sessions, ["s1"]);
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A task that ended, and whose result the uplink was saying, before the
/// fence: the result is still said once dagron-api can be reached. Dropping
/// it would have the task run twice, the very thing the fence is for.
#[tokio::test]
async fn a_result_reached_before_the_fence_is_still_said() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.lease_secs = 3;
        s.refuse_results = true;
        s.jobs.push(job("t-early", "echo early", vec![]));
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result tried", |s| s.result_tries >= 1).await;
    stub.lock().unwrap().cut = 1;
    until(&stub, "the fence, and another session", |s| s.sessions.len() >= 2).await;
    {
        let mut s = stub.lock().unwrap();
        s.cut = 0;
        s.refuse_results = false;
    }
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let (task, report) = &s.results[0];
        assert_eq!(
            (task.as_str(), report.outcome, report.session_id.as_str()),
            ("t-early", Outcome::Succeeded, "s1")
        );
    }
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// A line cut for longer than the lease, through a task's end: dagron-api took the
/// task back and hands it to this runner again. It is not run a second time.
#[tokio::test]
async fn a_task_that_succeeded_unheard_is_not_run_again() {
    let keyed = |attempt: i64, fence: i64| {
        // The task's own of the name comes first, and is not the one it gets.
        serde_json::from_value(json!([
            { "name": "DAGRON_IDEMPOTENCY_KEY", "value": format!("its own, {}", attempt + fence) },
            { "name": "DAGRON_IDEMPOTENCY_KEY", "value": format!("run-1:t-cut:{attempt}") },
        ]))
        .unwrap()
    };
    let _one = ONE_RUNNER.lock().await;
    let dir = scratch("unheard");
    std::fs::create_dir_all(&dir).unwrap();
    let ran = dir.join("ran");
    let script = format!("echo ran >> {}; echo 1204", ran.display());
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.lease_secs = 3;
        s.refuse_results = true;
        s.jobs.push(job("t-cut", &script, keyed(1, 5)));
    }
    let (run, stop) = start(&stub, Secrets::Server).await;
    until(&stub, "the result tried", |s| s.result_tries >= 1).await;
    stub.lock().unwrap().cut = 1;
    until(&stub, "the fence, and another session", |s| s.sessions.len() >= 2).await;
    {
        let mut s = stub.lock().unwrap();
        s.logs.clear();
        s.refuse_results = false;
        s.taken_back = Some(5);
        let mut again = job("t-cut", &script, keyed(1, 6));
        (again.fence, again.attempt) = (6, 1);
        s.jobs.push(again);
        s.cut = 0;
    }
    until(&stub, "the result", |s| !s.results.is_empty()).await;
    {
        let s = stub.lock().unwrap();
        let (task, report) = &s.results[0];
        assert_eq!((task.as_str(), report.outcome, report.fence), ("t-cut", Outcome::Succeeded, 6));
        assert_eq!(report.output.trim(), "1204", "the task after it reads what this one printed");
        assert_ne!(report.session_id, "s1", "said in the session that holds it now");
        let log: String = s.logs.iter().map(|(_, _, text)| text.as_str()).collect();
        assert!(log.contains(SAID_AGAIN) && log.trim_end().ends_with("1204"), "{log}");
    }
    assert_eq!(std::fs::read_to_string(&ran).unwrap(), "ran\n");
    // Said and taken: the same task cleared, and claimed again, runs.
    {
        let mut s = stub.lock().unwrap();
        let mut cleared = job("t-cut", &script, keyed(2, 7));
        cleared.fence = 7;
        s.jobs.push(cleared);
    }
    until(&stub, "the cleared task's result", |s| s.results.len() >= 2).await;
    assert_eq!(std::fs::read_to_string(&ran).unwrap(), "ran\nran\n");
    stop.send(Shutdown::Drain).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run).await.unwrap().unwrap().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Only the claim that follows the lost attempt is answered with its success.
#[test]
fn a_success_unheard_answers_the_next_claim_and_no_other() {
    let said = |fence, key: Option<&str>, at| Unheard { fence, attempt: 0, key: key.map(Into::into), output: "x".into(), at };
    let kept = |fence, attempt, at| {
        let shared = super::Shared::default();
        shared.keep_unheard("t", said(5, Some("k1"), at));
        shared.succeeded_unheard("t", fence, attempt, Some("k1"))
    };
    let now = Instant::now();
    assert_eq!(kept(6, 1, now).as_deref(), Some("x"));
    for (fence, attempt, why) in [(7, 1, "somebody ran it in between"), (6, 0, "it was cleared"), (5, 0, "the attempt itself")] {
        assert_eq!(kept(fence, attempt, now), None, "{why}");
    }
    for (kept, claimed, why) in [
        (Some("k1"), Some("k2"), "dagron-api had it, and this is the task's next iteration"),
        (None, None, "an engine that gives no key does not say which it is"),
    ] {
        let shared = super::Shared::default();
        shared.keep_unheard("t", said(5, kept, now));
        assert_eq!(shared.succeeded_unheard("t", 6, 1, claimed), None, "{why}");
    }
    let shared = super::Shared::default();
    shared.keep_unheard("t", said(6, Some("k1"), now));
    shared.keep_unheard("t", said(5, Some("k1"), now));
    assert!(shared.succeeded_unheard("t", 7, 1, Some("k1")).is_some(), "an earlier attempt that ends later does not take its place");
    let shared = super::Shared::default();
    for n in 0..=UNHEARD_MOST {
        shared.keep_unheard(&format!("t{n}"), said(1, Some("k1"), Instant::now()));
    }
    assert_eq!(shared.lock().unheard.len(), UNHEARD_MOST);
    assert!(shared.succeeded_unheard("t0", 2, 1, Some("k1")).is_none(), "the oldest went");
    shared.heard("t1", 1);
    assert!(shared.succeeded_unheard("t1", 2, 1, Some("k1")).is_none(), "dagron-api has it");
}

/// An executor whose work runs until it is told to stop, and then takes two
/// seconds to go: when each went is kept, by its script.
#[derive(Default)]
struct SlowToStop {
    gone: Arc<Mutex<Vec<(std::time::Instant, String)>>>,
}

#[async_trait::async_trait]
impl dagron_executor::executor::Executor for SlowToStop {
    async fn execute(
        &self,
        ctx: &dagron_executor::executor::ExecContext,
    ) -> Result<dagron_executor::executor::ExecOutput> {
        ctx.stop.requested().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let script = ctx.command.last().cloned().unwrap_or_default();
        self.gone
            .lock()
            .unwrap()
            .push((std::time::Instant::now(), script));
        anyhow::bail!("stopped")
    }
}

/// A fenced task holds its place until its work is gone: the runner, at its
/// capacity, claims nothing in the next session until one of them is.
#[tokio::test]
async fn a_fenced_task_holds_capacity_until_it_is_stopped() {
    let _one = ONE_RUNNER.lock().await;
    let stub: Shared = Default::default();
    {
        let mut s = stub.lock().unwrap();
        s.lease_secs = 3;
        s.jobs.push(job("t-a", "a", vec![]));
        s.jobs.push(job("t-b", "b", vec![]));
    }
    let executor = Arc::new(SlowToStop::default());
    let gone = Arc::clone(&executor.gone);
    let (run, stop) = start_on(&stub, Secrets::Server, executor).await;
    until(&stub, "both tasks held", |s| {
        s.heartbeats.iter().any(|(_, r)| r.len() == 2)
    })
    .await;
    {
        let mut s = stub.lock().unwrap();
        s.jobs.push(job("t-c", "c", vec![]));
        s.cut = 1;
    }
    until(&stub, "the fence, and another session", |s| s.sessions.len() >= 2).await;
    stub.lock().unwrap().cut = 0;
    until(&stub, "the next task handed out", |s| {
        s.handed_out.iter().any(|(_, t)| t == "t-c")
    })
    .await;
    // Checked once the runner is stopped, so that a failure leaves no
    // worker behind to hold up the tests after it.
    let checked = {
        let s = stub.lock().unwrap();
        let claimed_at = s.handed_out.iter().find(|(_, t)| t == "t-c").unwrap().0;
        let gone = gone.lock().unwrap();
        // Each fenced task holds its own place: at capacity, one of them is
        // gone before the next task is claimed. The other may still be
        // stopping.
        let first = gone
            .iter()
            .filter(|(_, g)| g == "a" || g == "b")
            .map(|(at, _)| *at)
            .min();
        let said: Vec<_> = s
            .results
            .iter()
            .filter(|(t, _)| t == "t-a" || t == "t-b")
            .collect();
        match first {
            None => Err(format!("t-c was claimed with both fenced tasks still held: {gone:?}")),
            Some(at) if at > claimed_at => {
                Err(format!("t-c was claimed before either fenced task went: {gone:?}"))
            }
            Some(_) if !said.is_empty() => Err(format!("a fenced result was said: {said:?}")),
            Some(_) => Ok(()),
        }
    };
    stop.send(Shutdown::Now).unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    checked.unwrap();
    let s = stub.lock().unwrap();
    assert!(
        s.results.iter().all(|(t, _)| t != "t-a" && t != "t-b"),
        "{:?}",
        s.results
    );
}

/// A claim answered after the session's fence: the task does not start, is
/// not held, and nothing is said of it. Nor is one of a session with no
/// fence clock at all. One of a session whose lease is sound runs.
#[tokio::test]
async fn a_claim_answered_after_the_fence_is_not_run() {
    let _one = ONE_RUNNER.lock().await;
    let late = scratch("t-late");
    let sound = scratch("t-sound");
    let stub: Shared = Default::default();
    let runner = build(&stub, Secrets::Server, Arc::new(LocalExecutor::default()), true).await;
    let shared = Arc::clone(&runner.shared);
    let now = tokio::time::Instant::now();
    // A 3 s lease last renewed 2 s ago: past its 1.5 s window.
    shared.lease_opened("s-late", now - Duration::from_secs(2), Duration::from_secs(3));
    runner.dispatch(job("t-late", &format!("touch '{}'", late.display()), vec![]), "s-late");
    runner.dispatch(job("t-nowhere", &format!("touch '{}'", late.display()), vec![]), "s-none");
    assert_eq!(shared.held(), 0, "a task claimed after the fence is held");
    shared.lease_opened("s-sound", now, Duration::from_secs(30));
    runner.dispatch(job("t-sound", &format!("touch '{}'", sound.display()), vec![]), "s-sound");
    assert_eq!(shared.held(), 1);
    until(&stub, "the sound task's result", |s| !s.results.is_empty()).await;
    assert!(sound.exists());
    assert!(!late.exists(), "a task claimed after the fence ran");
    {
        let s = stub.lock().unwrap();
        assert_eq!(s.results.len(), 1);
        assert_eq!(s.results[0].0, "t-sound");
    }
    let (tx, rx) = watch::channel(Shutdown::Drain);
    tokio::time::timeout(Duration::from_secs(20), runner.run(rx))
        .await
        .unwrap()
        .unwrap();
    drop(tx);
    let _ = std::fs::remove_file(&sound);
}

/// A fence is taken once, sticks, and lets a result already on its way up
/// go: the session's held tasks are fenced but for that one.
#[tokio::test]
async fn a_fence_takes_each_task_once_and_spares_a_result_on_its_way() {
    let shared = Arc::new(super::Shared {
        self_fence: true,
        ..Default::default()
    });
    let keeper = Keeper(Arc::clone(&shared));
    let t0 = tokio::time::Instant::now();
    shared.lease_opened("s1", t0, Duration::from_secs(90));
    for (task, fence) in [("t-1", 1), ("t-2", 2)] {
        shared.lock().held.insert(
            task.into(),
            Holding {
                key: None,
                fence,
                session_id: "s1".into(),
                saying: false,
            },
        );
    }
    assert!(shared.take_up("t-2", 2, false).is_some(), "its result reached the uplink");
    assert!(!shared.session_fenced("s1"));
    assert_eq!(shared.fence_session("s1"), 1);
    assert_eq!(shared.fence_session("s1"), 0, "once");
    assert!(shared.session_fenced("s1"));
    assert!(shared.is_fenced("t-1", 1) && !shared.is_fenced("t-2", 2));
    // The pool hears it at its next renewal: gone within the budget.
    assert!(!keeper.renew("t-1", "s1", 1).await.unwrap());
    assert_eq!(keeper.fenced("t-1", 1), Some(Duration::from_secs(35)));
    assert!(keeper.renew("t-2", "s1", 2).await.unwrap());
    assert_eq!(keeper.fenced("t-2", 2), None);
    // A heartbeat answered after the fence does not undo it.
    shared.renewed("s1", t0 + Duration::from_secs(1));
    assert!(shared.session_fenced("s1"));
    // Its worker gave it up on the fence: its result is not said.
    assert!(shared.take_up("t-1", 1, true).is_none());
    assert_eq!(shared.self_fenced.load(Ordering::Relaxed), 1);
    // Once it holds nothing, its clock goes; it reads as fenced still.
    shared.forget("t-1", 1);
    shared.forget("t-2", 2);
    assert!(shared.lock().sessions.is_empty());
    assert!(shared.session_fenced("s1"));
}

/// A task whose work ended by itself, and whose result waited for the
/// uplink (held up by a slow call) while the session's fence tripped: its
/// worker did not give it up, so its result is still said, and the task is
/// no longer counted as fenced. Dropping it would have the sweep run it
/// again. One whose worker gave it up on the fence is not said.
#[tokio::test]
async fn a_result_that_waited_through_the_fence_is_still_said() {
    let shared = Arc::new(super::Shared {
        self_fence: true,
        ..Default::default()
    });
    let keeper = Keeper(Arc::clone(&shared));
    shared.lease_opened("s1", tokio::time::Instant::now(), Duration::from_secs(90));
    for (task, fence) in [("t-done", 1), ("t-stopped", 2)] {
        shared.lock().held.insert(
            task.into(),
            Holding {
                key: None,
                fence,
                session_id: "s1".into(),
                saying: false,
            },
        );
    }
    // The fence trips while t-done's result is still in the channel: not
    // yet taken up, so it is fenced with the rest.
    assert_eq!(shared.fence_session("s1"), 2);
    assert!(shared.is_fenced("t-done", 1));
    // Its result reaches the uplink, not fenced by its worker: said.
    let taken = shared.take_up("t-done", 1, false).expect("said");
    assert_eq!((taken.session_id.as_str(), taken.fence), ("s1", 1));
    assert!(shared.lock().held["t-done"].saying);
    assert!(!shared.is_fenced("t-done", 1));
    assert!(keeper.renew("t-done", "s1", 1).await.unwrap(), "nor is it stopped");
    // The other's worker stopped it on the fence: nothing said.
    assert!(shared.take_up("t-stopped", 2, true).is_none());
    assert!(shared.is_fenced("t-stopped", 2));
    assert_eq!(shared.self_fenced.load(Ordering::Relaxed), 1, "one task given up");
}

/// The same through the uplink: the log such a task printed before the
/// fence, due at a tick while its result waits, is not dropped at that tick
/// for the fence. It goes up with its result.
#[tokio::test]
async fn a_result_that_waited_through_the_fence_keeps_its_log() {
    let stub: Shared = Default::default();
    let client = Client::new(&serve(Arc::clone(&stub)).await)
        .unwrap()
        .with_token("dgr_test");
    let shared = Arc::new(super::Shared {
        self_fence: true,
        ..Default::default()
    });
    shared.lease_opened("s1", tokio::time::Instant::now(), Duration::from_secs(90));
    shared.lock().held.insert(
        "t-done".into(),
        Holding {
            key: None,
            fence: 1,
            session_id: "s1".into(),
            saying: false,
        },
    );
    let (results_tx, results_rx) = mpsc::unbounded_channel();
    let (logs_tx, logs_rx) = mpsc::unbounded_channel();
    let (_refused_tx, refused_rx) = mpsc::unbounded_channel();
    logs_tx
        .send(LogChunk {
            task_id: "t-done".into(),
            fence: 1,
            chunk: "the end of its log\n".into(),
            first: true,
        })
        .unwrap();
    assert_eq!(shared.fence_session("s1"), 1);
    let up = tokio::spawn(uplink(
        client,
        Arc::clone(&shared),
        Arc::new(AtomicBool::new(false)),
        results_rx,
        logs_rx,
        refused_rx,
    ));
    // The log is due, and ticks pass over it, while the result waits.
    tokio::time::sleep(LOG_HOLD + Duration::from_millis(600)).await;
    assert!(stub.lock().unwrap().logs.is_empty(), "a fenced task's log waits");
    results_tx
        .send(TaskResult {
            task_id: "t-done".into(),
            worker_id: "w".into(),
            success: true,
            timed_out: false,
            backpressure: false,
            output: Some("the end of its log\n".into()),
            attempt: 0,
            max_attempts: 1,
            retry_delay_secs: 0,
            retry_max_delay_secs: None,
            retry_on_timeout: true,
            retryable: true,
            end_unconfirmed: false,
            fence: 1,
            finished: std::time::Instant::now(),
            spec: None,
            stopped: Stopped::No,
            teardown: false,
            confined: false,
            fenced: false,
            fault: None,
        })
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while stub.lock().unwrap().results.is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "the result is said");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    up.abort();
    let s = stub.lock().unwrap();
    assert_eq!(s.results[0].0, "t-done");
    let logs: Vec<(u64, &str)> = s.logs.iter().map(|(_, seq, t)| (*seq, t.as_str())).collect();
    assert_eq!(logs, [(0, "the end of its log\n")], "its log went up before it");
}

/// A result of an attempt no longer held (the task was claimed again, under
/// a later fence) is not said where the runner fences, and does not mark the
/// attempt now held as being said: that one is still fenced with its
/// session. Where the runner does not fence, it is said as before.
#[tokio::test]
async fn a_stale_attempts_result_does_not_spare_the_attempt_held() {
    for self_fence in [true, false] {
        let shared = Arc::new(super::Shared {
            self_fence,
            ..Default::default()
        });
        let t0 = tokio::time::Instant::now();
        shared.lease_opened("s2", t0, Duration::from_secs(90));
        shared.lock().held.insert(
            "t-1".into(),
            Holding {
                key: None,
                fence: 2,
                session_id: "s2".into(),
                saying: false,
            },
        );
        let taken = shared.take_up("t-1", 1, true);
        assert!(!shared.lock().held["t-1"].saying, "(self-fence: {self_fence})");
        if !self_fence {
            assert_eq!(taken.map(|h| h.fence), Some(2));
            continue;
        }
        assert!(taken.is_none());
        assert!(shared.take_up("t-1", 1, false).is_none());
        assert_eq!(shared.fence_session("s2"), 1);
        assert!(shared.is_fenced("t-1", 2));
    }
}
