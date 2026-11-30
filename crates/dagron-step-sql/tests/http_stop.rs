//! ClickHouse over HTTP, stopped: the step names its query (`query_id`), and the
//! stop kills it by that name. A name is unique, so the kill cannot reach any
//! other query.

#![cfg(unix)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::Uri;
use axum::Router;

type Seen = Arc<Mutex<Vec<(String, String)>>>;

/// A stand-in ClickHouse: it records each request (query string, body), answers a
/// `KILL QUERY` at once, and sits on anything else, as a long query does.
async fn serve() -> (String, Seen) {
    async fn answer(State(seen): State<Seen>, uri: Uri, body: Bytes) -> &'static str {
        let body = String::from_utf8_lossy(&body).into_owned();
        let kill = body.starts_with("KILL QUERY");
        seen.lock().unwrap().push((uri.query().unwrap_or("").to_string(), body));
        if !kill {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        ""
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen: Seen = Arc::default();
    let app = Router::new().fallback(answer).with_state(seen.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/"), seen)
}

async fn stopped_step(dsn: &str, seen: &Seen) -> std::process::Output {
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_dagron-step-sql"))
        .env_clear()
        .env("SQL_ENGINE", "clickhouse")
        .env("SQL_DSN", dsn)
        .env("SQL_STATEMENT", "INSERT INTO t SELECT * FROM big")
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while seen.lock().unwrap().is_empty() {
        assert!(std::time::Instant::now() < until, "the step never sent its statement");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(std::process::Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap()
}

fn query_ids(query: &str) -> Vec<String> {
    let url = reqwest::Url::parse(&format!("http://stand-in/?{query}")).unwrap();
    url.query_pairs().filter(|(k, _)| k == "query_id").map(|(_, v)| v.into_owned()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_step_kills_its_query_by_name() {
    let (dsn, seen) = serve().await;
    let out = stopped_step(&dsn, &seen).await;
    let e = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(143), "{e}");
    let seen = seen.lock().unwrap();
    let ids = query_ids(&seen[0].0);
    assert_eq!(ids.len(), 1, "{:?}", seen[0].0);
    assert!(ids[0].starts_with("dagron-step-sql/"), "{}", ids[0]);
    assert_eq!(seen[1].1, format!("KILL QUERY WHERE query_id = '{}'", ids[0]));
    assert!(e.contains("stopped by SIGTERM") && e.contains(&format!("KILL QUERY was sent for query {}", ids[0])), "{e}");
}

/// A `query_id` the DSN sets is the query's name, used once and escaped in the kill.
#[tokio::test(flavor = "multi_thread")]
async fn the_dsn_s_own_query_id_is_the_one_killed() {
    let (base, seen) = serve().await;
    let out = stopped_step(&format!("{base}?query_id=nightly%27s"), &seen).await;
    assert_eq!(out.status.code(), Some(143), "{}", String::from_utf8_lossy(&out.stderr));
    let seen = seen.lock().unwrap();
    assert_eq!(query_ids(&seen[0].0), ["nightly's"], "not named twice");
    assert_eq!(seen[1].1, "KILL QUERY WHERE query_id = 'nightly\\'s'");
    // The kill is a query of its own: under the running query's id, ClickHouse
    // would refuse it, and the query would run on.
    assert!(query_ids(&seen[1].0).is_empty(), "the kill carries no query_id: {:?}", seen[1].0);
}
