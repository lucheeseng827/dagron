//! `POST /api/ci/runs`: a run of a repository's pipelines, asked for from the
//! console, by way of dagron-ci's run API (`POST /ci/v1/runs`). And
//! `GET /api/ci/pipelines`: what a dispatch of a ref could run, with each
//! pipeline's inputs (dagron-ci's `GET /ci/v1/pipelines`), for the console's
//! "Run pipeline" to offer.
//!
//! dagron-ci's run API stays inside the cluster: the ingress takes one path of
//! dagron-ci's, the forge's webhook, and no other. A page cannot reach it, so
//! this relays one request there, on the caller's behalf:
//!
//! - **As the caller, and no one else.** The caller's own credential (their
//!   session, or their token) goes with the request as `Authorization: Bearer`,
//!   and dagron-ci asks dagron-api who that is, as it does for any request:
//!   what they may run is dagron-ci's to say. This adds no right: the same
//!   person may ask the same from a terminal (`dagron-ci run --remote`).
//! - **Narrow.** The run API's own fields and nothing else (`repo`, `ref`,
//!   `sha`, `pipeline`, `inputs`), and the `Idempotency-Key` header. What
//!   dagron-ci answers is answered, its status and its body.
//! - **A viewer is refused** before a request gets here, as on every write
//!   (`auth::is_control_mutation`); the enterprise build audits it.
//! - **Off** unless the operator says where dagron-ci is (`DAGRON_CI_URL`,
//!   the address dagron-api reaches it at inside the cluster): `501`.
//! - **Not in the clear** by default. The caller's credential is not sent over
//!   plaintext `http://` to anything but loopback unless the operator says the
//!   path is already secured (`DAGRON_CI_ALLOW_PLAINTEXT_CREDENTIAL=1`: a
//!   service mesh, an encrypted pod network), as `DAGRON_MCP_ALLOW_PLAINTEXT_TOKEN`
//!   does for the MCP server; and no redirect is followed, so none can turn
//!   `https://` into `http://` or send the credential elsewhere.

use std::sync::OnceLock;
use std::time::Duration;

use axum::extract::Query;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::auth::{bearer_or_cookie, AuthUser};

/// The fields of a run request (dagron-ci's README, "The run API").
const FIELDS: &[&str] = &["repo", "ref", "sha", "pipeline", "inputs"];

type Answer = (StatusCode, Json<Value>);

fn refusal(status: StatusCode, why: impl Into<String>) -> Answer {
    (status, Json(json!({ "error": why.into() })))
}

/// Where dagron-ci is, from `DAGRON_CI_URL`, read once.
fn ci_url() -> Option<&'static str> {
    static URL: OnceLock<Option<String>> = OnceLock::new();
    URL.get_or_init(|| {
        std::env::var("DAGRON_CI_URL")
            .ok()
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty())
    })
    .as_deref()
}

pub async fn request_run(
    _caller: AuthUser,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Answer, Answer> {
    let Some(base) = ci_url() else {
        return Err(refusal(
            StatusCode::NOT_IMPLEMENTED,
            "this dagron-api is not told where dagron-ci is (DAGRON_CI_URL): ask for the run with `dagron-ci run --remote`",
        ));
    };
    let credential = credential_for(base, &headers)?;
    let key = headers.get("idempotency-key").and_then(|v| v.to_str().ok());
    forward(base, credential, key, body).await
}

/// The caller's credential, to pass on to dagron-ci at `base`: AuthUser read
/// it already, and this is the same one. Never in the clear (see below).
fn credential_for<'h>(base: &str, headers: &'h HeaderMap) -> Result<&'h str, Answer> {
    may_send_credential(
        base,
        std::env::var("DAGRON_CI_ALLOW_PLAINTEXT_CREDENTIAL")
            .is_ok_and(|v| v == "1" || v == "true"),
    )?;
    bearer_or_cookie(headers)
        .ok_or_else(|| refusal(StatusCode::UNAUTHORIZED, "no credential to ask with"))
}

/// Refuses to send a caller's credential to `base` in the clear: plaintext
/// `http://` to a host that is not loopback, unless `opted_in`. Loopback is an
/// IP address that is one, or `localhost`; a name that merely starts like one
/// (`127.0.0.1.example.com`) is not.
fn may_send_credential(base: &str, opted_in: bool) -> Result<(), Answer> {
    let url = reqwest::Url::parse(base).map_err(|e| {
        refusal(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("DAGRON_CI_URL is not a URL: {e}"),
        )
    })?;
    let host = url.host_str().unwrap_or("");
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if url.scheme() == "http" && !loopback && !opted_in {
        return Err(refusal(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "refusing to send your credential to {} over plaintext http://: anything on the path \
                 could read it. The operator sets DAGRON_CI_URL to https://, or \
                 DAGRON_CI_ALLOW_PLAINTEXT_CREDENTIAL=1 where the path is already secured (a \
                 service mesh, an encrypted pod network)",
                url.host_str().unwrap_or("?")
            ),
        ));
    }
    Ok(())
}

/// `GET /api/ci/pipelines`'s query, as dagron-ci's: the repository and the ref.
#[derive(Debug, Deserialize)]
pub struct PipelinesQuery {
    repo: String,
    #[serde(rename = "ref")]
    git_ref: String,
}

/// `GET /api/ci/pipelines?repo=&ref=`: dagron-ci's answer, read as the
/// caller. Any caller may read it, a viewer among them: it runs nothing.
pub async fn pipelines(
    _caller: AuthUser,
    headers: HeaderMap,
    Query(q): Query<PipelinesQuery>,
) -> Result<Answer, Answer> {
    let Some(base) = ci_url() else {
        return Err(refusal(
            StatusCode::NOT_IMPLEMENTED,
            "this dagron-api is not told where dagron-ci is (DAGRON_CI_URL)",
        ));
    };
    let credential = credential_for(base, &headers)?;
    read_pipelines(base, credential, &q.repo, &q.git_ref).await
}

/// The listing, from dagron-ci at `base`, as the holder of `credential`:
/// the repository and the ref alone are sent.
pub(crate) async fn read_pipelines(
    base: &str,
    credential: &str,
    repo: &str,
    git_ref: &str,
) -> Result<Answer, Answer> {
    let request = client()?
        .get(format!("{base}/ci/v1/pipelines"))
        .bearer_auth(credential)
        .query(&[("repo", repo), ("ref", git_ref)]);
    answer(request).await
}

fn client() -> Result<reqwest::Client, Answer> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        // The credential goes to `base` and nowhere else: a redirect could
        // send it to another host, or over plaintext.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| {
            refusal(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("no HTTP client: {e}"),
            )
        })
}

/// What dagron-ci answered, its status and its body; 502 where it did not.
async fn answer(request: reqwest::RequestBuilder) -> Result<Answer, Answer> {
    let response = request.send().await.map_err(|e| {
        refusal(
            StatusCode::BAD_GATEWAY,
            format!("dagron-ci did not answer: {e}"),
        )
    })?;
    let status =
        StatusCode::from_u16(response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    // An answer that cannot be read is no answer: the caller asks again (a
    // run request with the same idempotency key, which makes it the same).
    let text = response.text().await.map_err(|e| {
        refusal(
            StatusCode::BAD_GATEWAY,
            format!("dagron-ci's answer could not be read: {e}"),
        )
    })?;
    let body = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "error": text.trim() }));
    if status.is_success() {
        Ok((status, Json(body)))
    } else {
        Err((status, Json(body)))
    }
}

/// The request, to dagron-ci at `base`, as the holder of `credential`.
pub(crate) async fn forward(
    base: &str,
    credential: &str,
    idempotency_key: Option<&str>,
    body: Value,
) -> Result<Answer, Answer> {
    let Value::Object(fields) = body else {
        return Err(refusal(
            StatusCode::BAD_REQUEST,
            "a run request is a JSON object",
        ));
    };
    if let Some(other) = fields.keys().find(|k| !FIELDS.contains(&k.as_str())) {
        return Err(refusal(
            StatusCode::BAD_REQUEST,
            format!(
                "{other:?} is not a field of a run request ({})",
                FIELDS.join(", ")
            ),
        ));
    }
    let mut request = client()?
        .post(format!("{base}/ci/v1/runs"))
        .bearer_auth(credential)
        .json(&Value::Object(fields));
    if let Some(key) = idempotency_key {
        request = request.header("Idempotency-Key", key);
    }
    answer(request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::post;
    use std::sync::{Arc, Mutex};

    type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>, Value)>>>;

    /// A dagron-ci that writes down what it was asked, and answers `status`.
    async fn fake_ci(status: StatusCode, answer: Value) -> (String, Seen) {
        let seen: Seen = Arc::default();
        let log = seen.clone();
        let app = axum::Router::new().route(
            "/ci/v1/runs",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let log = log.clone();
                let answer = answer.clone();
                async move {
                    let h = |n: &str| {
                        headers
                            .get(n)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string)
                    };
                    log.lock()
                        .unwrap()
                        .push((h("authorization"), h("idempotency-key"), body));
                    (status, Json(answer))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), seen)
    }

    fn unlock() -> Value {
        json!({ "repo": "github.com/acme/infra", "ref": "refs/heads/main", "pipeline": "terraform-unlock",
                "inputs": { "stack": "network", "lock_id": "e94e3f57-95b3-4e4f-86d9-96d9a0e72d2b" } })
    }

    #[tokio::test]
    async fn the_request_goes_as_the_caller_and_the_answer_comes_back() {
        let (base, seen) = fake_ci(
            StatusCode::ACCEPTED,
            json!({ "id": "01a1", "state": "queued" }),
        )
        .await;
        let (status, Json(answer)) = forward(
            &base,
            "the-callers-session",
            Some("unlock-e94e3f57"),
            unlock(),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(answer["id"], "01a1");
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].0.as_deref(), Some("Bearer the-callers-session"));
        assert_eq!(seen[0].1.as_deref(), Some("unlock-e94e3f57"));
        assert_eq!(seen[0].2, unlock());
    }

    #[tokio::test]
    async fn a_refusal_of_dagron_cis_is_the_callers_to_read() {
        let (base, _) = fake_ci(
            StatusCode::FORBIDDEN,
            json!({ "error": "a viewer starts no run" }),
        )
        .await;
        let (status, Json(answer)) = forward(&base, "s", None, unlock()).await.unwrap_err();
        assert_eq!(
            (status, answer["error"].as_str()),
            (StatusCode::FORBIDDEN, Some("a viewer starts no run"))
        );
    }

    #[tokio::test]
    async fn only_a_run_requests_fields_are_relayed() {
        let (base, seen) = fake_ci(StatusCode::ACCEPTED, json!({})).await;
        let mut body = unlock();
        body["trigger"] = json!({ "kind": "ci" });
        let (status, Json(answer)) = forward(&base, "s", None, body).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(answer["error"]
            .as_str()
            .unwrap()
            .contains("\"trigger\" is not a field"));
        assert!(
            seen.lock().unwrap().is_empty(),
            "refused before dagron-ci was asked"
        );
        let (status, _) = forward(&base, "s", None, json!(["repo"]))
            .await
            .unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_credential_is_not_sent_in_the_clear_unless_the_operator_says_so() {
        for safe in [
            "https://dagron-ci:8090",
            "http://127.0.0.1:8090",
            "http://[::1]:8090",
            "http://localhost:8090",
        ] {
            assert!(may_send_credential(safe, false).is_ok(), "{safe}");
        }
        for clear in [
            "http://dagron-ci:8090",
            "http://127.0.0.1.example.com",
            "http://10.0.0.7",
        ] {
            let (status, Json(why)) = may_send_credential(clear, false).unwrap_err();
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{clear}");
            assert!(
                why["error"]
                    .as_str()
                    .unwrap()
                    .contains("DAGRON_CI_ALLOW_PLAINTEXT_CREDENTIAL"),
                "{clear}"
            );
            assert!(
                may_send_credential(clear, true).is_ok(),
                "opted in: {clear}"
            );
        }
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        let app = axum::Router::new().route(
            "/ci/v1/runs",
            post(|| async {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [("location", "http://elsewhere.example/ci/v1/runs")],
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (status, _) = forward(&format!("http://{addr}"), "s", None, unlock())
            .await
            .unwrap_err();
        assert_eq!(
            status,
            StatusCode::TEMPORARY_REDIRECT,
            "answered, not followed"
        );
    }

    #[tokio::test]
    async fn the_listing_is_read_as_the_caller_with_the_repository_and_ref_alone() {
        // Each request's Authorization header and query string.
        type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;
        let seen: Seen = Arc::default();
        let log = seen.clone();
        let app = axum::Router::new().route(
            "/ci/v1/pipelines",
            axum::routing::get(move |headers: HeaderMap, uri: axum::http::Uri| {
                let log = log.clone();
                async move {
                    let auth = headers.get("authorization").and_then(|v| v.to_str().ok()).map(str::to_string);
                    log.lock().unwrap().push((auth, uri.query().map(str::to_string)));
                    Json(json!({ "pipelines": [{ "file": "deploy.yaml", "name": "deploy", "inputs": [] }] }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (status, Json(body)) = read_pipelines(
            &base,
            "the-callers-session",
            "github.com/acme/infra",
            "refs/heads/main & x=1",
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["pipelines"][0]["name"], "deploy");
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].0.as_deref(), Some("Bearer the-callers-session"));
        // Encoded: a ref with `&` in it is one value, not a second parameter.
        assert_eq!(
            seen[0].1.as_deref(),
            Some("repo=github.com%2Facme%2Finfra&ref=refs%2Fheads%2Fmain+%26+x%3D1")
        );
    }

    /// A body that breaks off is no answer: a 502, not the status it came with
    /// and an empty error. (Both relays share this, so the listing is held too.)
    #[tokio::test]
    async fn an_answer_that_cannot_be_read_is_a_bad_gateway() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request).await;
            // 100 bytes promised, 1 sent, then the connection is gone.
            let _ = socket
                .write_all(b"HTTP/1.1 202 Accepted\r\ncontent-length: 100\r\n\r\n{")
                .await;
        });
        let (status, Json(why)) = forward(&format!("http://{addr}"), "s", None, unlock())
            .await
            .unwrap_err();
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{why}");
        assert!(
            why["error"].as_str().unwrap().contains("could not be read"),
            "{why}"
        );
    }

    #[tokio::test]
    async fn a_dagron_ci_that_does_not_answer_is_a_bad_gateway() {
        let (status, _) = forward("http://127.0.0.1:9", "s", None, unlock())
            .await
            .unwrap_err();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }
}
