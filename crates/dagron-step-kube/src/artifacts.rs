//! The run's artifacts: what one task of an action leaves for the next.
//!
//! Where they go is what the engine gave the task:
//!
//! - `DAGRON_ARTIFACTS_API` and `DAGRON_ARTIFACTS_TOKEN` (a task in a pod
//!   with `artifact_api: true`, which every compiled action task is):
//!   `GET`/`PUT {api}/{task}/{name}` on dagron-api, whose store is the one an
//!   approval's `binds` is checked against;
//! - `DAGRON_ARTIFACTS` (the local executor): `$DAGRON_ARTIFACTS/{task}/{name}`.
//!
//! A write is a write or an error, never a warning: the write-ahead marker of
//! a cluster write is one, and a step that could not record that it is about
//! to change the cluster does not change it.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};

/// The run's artifacts, as a task sees them.
#[allow(async_fn_in_trait)]
pub trait Artifacts {
    /// This task's name: what it writes under.
    fn task(&self) -> &str;
    /// An artifact of this run, `None` where there is none.
    async fn get(&self, task: &str, name: &str) -> Result<Option<Vec<u8>>>;
    /// Write one under this task's name. Done when it returns `Ok`.
    async fn put(&self, name: &str, bytes: Vec<u8>) -> Result<()>;
    /// An artifact of another run: the plan run's plan, for the apply run.
    async fn get_from_run(&self, run: &str, task: &str, name: &str) -> Result<Option<Vec<u8>>>;
}

/// dagron-api's artifact API, with the task's own credential.
pub struct HttpArtifacts {
    api: String,
    token: String,
    task: String,
    client: reqwest::Client,
    /// The wait before the first retry of another run's artifact, doubled
    /// before each next ([`CROSS_RUN_TRIES`]).
    retry_wait: Duration,
    /// The longest one try of a read of another run's artifact takes.
    cross_run_try: Duration,
    /// The longest a read of another run's artifact takes, all its tries
    /// and waits told.
    cross_run_budget: Duration,
}

/// The most times a read of another run's artifact is made where dagron-api
/// answers a 5xx or a 429, or not at all (its store away a moment, say),
/// before the read fails; each try given [`CROSS_RUN_TRY`], with waits of 2 s
/// and then 4 s, and all of it [`CROSS_RUN_BUDGET`] at most (no try or wait
/// is started past it), so the task that reads it (120 s,
/// `STEP_TIMEOUT_SECS` in dagron-core's compiled runs) keeps time for its
/// own work.
pub const CROSS_RUN_TRIES: u32 = 3;
/// [`CROSS_RUN_TRIES`]' one try.
pub const CROSS_RUN_TRY: Duration = Duration::from_secs(15);
/// [`CROSS_RUN_TRIES`]' whole.
pub const CROSS_RUN_BUDGET: Duration = Duration::from_secs(45);

impl HttpArtifacts {
    pub fn new(api: &str, token: &str, task: &str) -> Result<HttpArtifacts> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .context("building the artifact API's client")?;
        Ok(HttpArtifacts {
            api: api.trim_end_matches('/').to_string(),
            token: token.to_string(),
            task: task.to_string(),
            client,
            retry_wait: Duration::from_secs(2),
            cross_run_try: CROSS_RUN_TRY,
            cross_run_budget: CROSS_RUN_BUDGET,
        })
    }

    async fn fetch(&self, url: &str) -> Result<Option<Vec<u8>>> {
        self.fetch_once(url, None).await.map_err(|(e, _)| e)
    }

    /// One GET of `url` (given `within`, where one is: the whole of it, its
    /// body read too): its bytes, `None` for a 404, or an error and whether
    /// it is worth trying again (a 5xx, a 429, no answer in time).
    async fn fetch_once(
        &self,
        url: &str,
        within: Option<Duration>,
    ) -> std::result::Result<Option<Vec<u8>>, (anyhow::Error, bool)> {
        let mut get = self.client.get(url).bearer_auth(&self.token);
        if let Some(within) = within {
            get = get.timeout(within);
        }
        let r = match get.send().await {
            Ok(r) => r,
            Err(e) => return Err((anyhow::Error::new(e).context(format!("GET {url}")), true)),
        };
        let status = r.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            // An error's body is for the message alone: a little of it.
            let body = read_capped(r, ERROR_BODY_BYTES, url, true)
                .await
                .unwrap_or_default();
            let again =
                status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
            return Err((
                anyhow!(
                    "GET {url}: {status} {}",
                    String::from_utf8_lossy(&body).trim()
                ),
                again,
            ));
        }
        // A body past its size is an answer (not tried again); one cut off
        // on its way (the connection lost, or a try's time out) is not.
        if let Some(n) = r.content_length() {
            if n > FETCH_MAX_BYTES as u64 {
                return Err((
                    anyhow!(
                        "GET {url}: the body is {n} bytes, past the {FETCH_MAX_BYTES} an artifact \
                         read takes"
                    ),
                    false,
                ));
            }
        }
        let mut r = r;
        let mut body = Vec::new();
        loop {
            match r.chunk().await {
                Ok(Some(chunk)) => {
                    if !push_capped(&mut body, &chunk, FETCH_MAX_BYTES) {
                        return Err((
                            anyhow!(
                                "GET {url}: the body is past the {FETCH_MAX_BYTES} bytes an \
                                 artifact read takes"
                            ),
                            false,
                        ));
                    }
                }
                Ok(None) => return Ok(Some(body)),
                Err(e) => {
                    return Err((
                        anyhow::Error::new(e).context(format!("GET {url}: reading the body")),
                        true,
                    ))
                }
            }
        }
    }

    /// Another run's artifact, tried again ([`CROSS_RUN_TRIES`]) where the
    /// answer is one to try again: a recovery, or a rollback's plan, does
    /// not end over a blip of the store behind dagron-api (which answers
    /// `503` where it cannot tell whether it has the artifact). A `404` is
    /// an answer, and is not tried again.
    async fn fetch_retrying(&self, url: &str) -> Result<Option<Vec<u8>>> {
        let deadline = std::time::Instant::now() + self.cross_run_budget;
        let mut wait = self.retry_wait;
        let mut tries = 0;
        loop {
            tries += 1;
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            match self
                .fetch_once(url, Some(self.cross_run_try.min(left)))
                .await
            {
                Ok(found) => return Ok(found),
                // Another try only where one is left, and its wait (and some
                // of a try) fits what is left of the budget.
                Err((e, true))
                    if tries < CROSS_RUN_TRIES && std::time::Instant::now() + wait < deadline =>
                {
                    eprintln!("{e:#}: trying again in {}s", wait.as_secs_f64());
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
                Err((e, _)) => return Err(e.context(format!("after {tries} tries"))),
            }
        }
    }
}

/// The most a read of an artifact takes: twice the largest document this
/// step writes (a write log, [`crate::ctx::LOG_MAX_BYTES`]). A body past it
/// (its `Content-Length`, or what arrives) is an error, never buffered
/// whole: a plan or an approval is far smaller.
pub const FETCH_MAX_BYTES: usize = 2 * crate::ctx::LOG_MAX_BYTES;

/// What is kept of an error's body, for its message.
const ERROR_BODY_BYTES: usize = 4096;

/// `r`'s body, read a chunk at a time up to `cap` bytes: past it, an error,
/// or with `truncate` (an error's body, for its message) the first `cap`.
async fn read_capped(
    mut r: reqwest::Response,
    cap: usize,
    url: &str,
    truncate: bool,
) -> Result<Vec<u8>> {
    if !truncate {
        if let Some(n) = r.content_length() {
            if n > cap as u64 {
                bail!("GET {url}: the body is {n} bytes, past the {cap} an artifact read takes");
            }
        }
    }
    let mut body = Vec::new();
    while let Some(chunk) = r.chunk().await.with_context(|| format!("GET {url}"))? {
        if !push_capped(&mut body, &chunk, cap) {
            if truncate {
                break;
            }
            bail!("GET {url}: the body is past the {cap} bytes an artifact read takes");
        }
    }
    Ok(body)
}

/// Add `chunk` to `body` while it stays within `cap`; past it, what fits,
/// and `false`.
fn push_capped(body: &mut Vec<u8>, chunk: &[u8], cap: usize) -> bool {
    let room = cap.saturating_sub(body.len());
    if chunk.len() > room {
        body.extend_from_slice(&chunk[..room]);
        return false;
    }
    body.extend_from_slice(chunk);
    true
}

/// Where a task reads another run's artifact: `{api}/runs/{run}/{task}/{name}`.
/// dagron-api serves an action's apply run's `plan` task its intent's plan
/// run's `plan/plan.json` there, and nothing else of another run; the
/// apply run's own artifacts stay at `{api}/{task}/{name}`.
pub fn run_artifact_url(api: &str, run: &str, task: &str, name: &str) -> String {
    format!("{}/runs/{run}/{task}/{name}", api.trim_end_matches('/'))
}

impl Artifacts for HttpArtifacts {
    fn task(&self) -> &str {
        &self.task
    }

    async fn get(&self, task: &str, name: &str) -> Result<Option<Vec<u8>>> {
        self.fetch(&format!("{}/{task}/{name}", self.api)).await
    }

    async fn put(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        let url = format!("{}/{}/{name}", self.api, self.task);
        let r = self
            .client
            .put(&url)
            .bearer_auth(&self.token)
            .header("content-type", "application/json")
            .body(bytes)
            .send()
            .await
            .with_context(|| format!("PUT {url}"))?;
        let status = r.status();
        if !status.is_success() {
            let body = read_capped(r, ERROR_BODY_BYTES, &url, true)
                .await
                .unwrap_or_default();
            bail!(
                "PUT {url}: {status} {}",
                String::from_utf8_lossy(&body).trim()
            );
        }
        Ok(())
    }

    async fn get_from_run(&self, run: &str, task: &str, name: &str) -> Result<Option<Vec<u8>>> {
        self.fetch_retrying(&run_artifact_url(&self.api, run, task, name))
            .await
    }
}

/// The local executor's artifact directory.
pub struct DirArtifacts {
    root: PathBuf,
    task: String,
}

impl DirArtifacts {
    pub fn new(root: impl Into<PathBuf>, task: &str) -> DirArtifacts {
        DirArtifacts {
            root: root.into(),
            task: task.to_string(),
        }
    }
}

impl Artifacts for DirArtifacts {
    fn task(&self) -> &str {
        &self.task
    }

    // The file system's calls run on a blocking thread, off the runtime's:
    // a slow disk then holds that thread, not the drain's clock, whose
    // `bounded` can give up on the answer (the write may still land, and
    // the log's entry says it may have).
    async fn get(&self, task: &str, name: &str) -> Result<Option<Vec<u8>>> {
        let path = self.root.join(task).join(name);
        tokio::task::spawn_blocking(move || match std::fs::read(&path) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(anyhow!("{}: {e}", path.display())),
        })
        .await
        .context("reading a local artifact")?
    }

    async fn put(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        let dir = self.root.join(&self.task);
        let name = name.to_string();
        tokio::task::spawn_blocking(move || put_blocking(&dir, &name, &bytes))
            .await
            .context("writing a local artifact")?
    }

    async fn get_from_run(&self, run: &str, _task: &str, _name: &str) -> Result<Option<Vec<u8>>> {
        bail!(
            "another run's artifact (run {run}) is read through dagron-api's artifact API \
             (`artifact_api: true`), which this task was not given"
        )
    }
}

/// [`DirArtifacts::put`]'s write, on its blocking thread: `bytes` as `name`
/// in the task's directory `dir`, whole or not at all, and synced.
fn put_blocking(dir: &std::path::Path, name: &str, bytes: &[u8]) -> Result<()> {
    // The directories this call makes (the task's, and any above it not
    // there yet): each one's entry is in its parent, synced after the rest
    // below, so a crash cannot take the directory and the file in it.
    let made: Vec<PathBuf> = dir
        .ancestors()
        .take_while(|d| !d.as_os_str().is_empty() && !d.exists())
        .map(std::path::Path::to_path_buf)
        .collect();
    std::fs::create_dir_all(dir).with_context(|| dir.display().to_string())?;
    let path = dir.join(name);
    // Whole or not at all: written beside, then renamed over. And kept
    // before it is said kept (a write-ahead marker is only one once a crash
    // cannot take it): the file synced before the rename, the directory,
    // which holds the rename, after it.
    let tmp = dir.join(format!(".{name}.tmp"));
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp).with_context(|| tmp.display().to_string())?;
        f.write_all(bytes)
            .with_context(|| tmp.display().to_string())?;
        f.sync_all().with_context(|| tmp.display().to_string())?;
    }
    std::fs::rename(&tmp, &path).with_context(|| path.display().to_string())?;
    sync_dir(dir)?;
    // Nearest first: the task directory's parent, then upward. None where
    // the task directory was there already.
    for made in &made {
        if let Some(parent) = made.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Sync a directory, so a rename in it outlives a crash. On Unix a directory
/// opens read-only and syncs; elsewhere (Windows, where a directory cannot be
/// opened so) the rename is as durable as the platform makes it.
fn sync_dir(dir: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .with_context(|| dir.display().to_string())?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_stops_at_its_cap() {
        let mut body = Vec::new();
        assert!(push_capped(&mut body, b"abcd", 6));
        assert!(push_capped(&mut body, b"ef", 6), "exactly the cap fits");
        assert!(!push_capped(&mut body, b"g", 6), "one past it does not");
        assert_eq!(body, b"abcdef");
        let mut body = Vec::new();
        assert!(!push_capped(&mut body, b"abcdefgh", 6));
        assert_eq!(body, b"abcdef", "what fits is kept, for an error's message");
    }

    /// A server that answers each connection with the next of `answers`
    /// (status, body), then closes; how many it answered.
    fn serve(
        answers: Vec<(u16, &'static str)>,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = served.clone();
        std::thread::spawn(move || {
            for (status, body) in answers {
                let Ok((mut conn, _)) = listener.accept() else {
                    return;
                };
                let mut buf = [0u8; 4096];
                let _ = conn.read(&mut buf);
                // Counted before it is answered: the client may have its
                // answer, and be counting, before this thread goes on.
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // 299: a 200 whose body is cut off (it says 100 bytes, sends
                // its own, and closes).
                let (status, length) = if status == 299 {
                    (200, 100)
                } else {
                    (status, body.len())
                };
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                let _ = conn.write_all(reply.as_bytes());
            }
        });
        (url, served)
    }

    /// Another run's artifact is read again after a 503 (the store behind
    /// dagron-api away a moment), up to CROSS_RUN_TRIES; a 404 is an answer
    /// at once, and a 403 is not tried again.
    #[tokio::test]
    async fn another_run_s_artifact_is_read_again_after_a_5xx() {
        let quick = |api: &str| HttpArtifacts {
            retry_wait: Duration::from_millis(5),
            ..HttpArtifacts::new(api, "t", "recover").unwrap()
        };
        assert_eq!(
            (CROSS_RUN_TRY, CROSS_RUN_BUDGET),
            (Duration::from_secs(15), Duration::from_secs(45))
        );
        let (api, served) = serve(vec![(503, "away"), (503, "away"), (200, "{\"plan\":1}")]);
        let got = quick(&api)
            .get_from_run("r1", "plan", "plan.json")
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some(&b"{\"plan\":1}"[..]));
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 3);

        let (api, _) = serve(vec![(503, "a"), (503, "b"), (503, "c"), (200, "late")]);
        let e = quick(&api)
            .get_from_run("r1", "plan", "plan.json")
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("after 3 tries"), "{e:#}");

        let (api, served) = serve(vec![(404, ""), (200, "never")]);
        assert_eq!(
            quick(&api)
                .get_from_run("r1", "plan", "plan.json")
                .await
                .unwrap(),
            None
        );
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 1);

        let (api, served) = serve(vec![(403, "no"), (200, "never")]);
        assert!(quick(&api)
            .get_from_run("r1", "plan", "plan.json")
            .await
            .is_err());
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 1);

        // A body cut off after a 200 is read again; a same-run read is not.
        let (api, served) = serve(vec![(299, "cut"), (200, "{\"plan\":2}")]);
        let got = quick(&api)
            .get_from_run("r1", "plan", "plan.json")
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some(&b"{\"plan\":2}"[..]));
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 2);
        let (api, served) = serve(vec![(299, "cut"), (200, "never")]);
        assert!(quick(&api).get("plan", "plan.json").await.is_err());
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 1);

        // No try or wait past the budget: with none left for a wait, one try.
        let (api, served) = serve(vec![(503, "a"), (200, "too late")]);
        let spent = HttpArtifacts {
            retry_wait: Duration::from_millis(200),
            cross_run_budget: Duration::from_millis(100),
            ..HttpArtifacts::new(&api, "t", "recover").unwrap()
        };
        let e = spent
            .get_from_run("r1", "plan", "plan.json")
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("after 1 tries"), "{e:#}");
        assert_eq!(served.load(std::sync::atomic::Ordering::SeqCst), 1);

        // A try with no answer is given up at its own time, and tried again.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let api = format!("http://{}", silent.local_addr().unwrap());
        let short = HttpArtifacts {
            retry_wait: Duration::from_millis(5),
            cross_run_try: Duration::from_millis(150),
            cross_run_budget: Duration::from_secs(2),
            ..HttpArtifacts::new(&api, "t", "recover").unwrap()
        };
        let started = std::time::Instant::now();
        let e = short
            .get_from_run("r1", "plan", "plan.json")
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("after 3 tries"), "{e:#}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        drop(silent);
    }

    #[tokio::test]
    async fn a_local_artifact_is_put_whole_and_synced() {
        let root =
            std::env::temp_dir().join(format!("dagron-step-kube-artifacts-{}", std::process::id()));
        let a = DirArtifacts::new(&root, "apply");
        let _ = std::fs::remove_dir_all(&root);
        // The first put makes the root and the task directory (and syncs
        // their parents); the second finds them there.
        a.put("touched.json", b"{\"a\":1}".to_vec()).await.unwrap();
        a.put("touched.json", b"{\"a\":2}".to_vec()).await.unwrap();
        assert_eq!(
            a.get("apply", "touched.json").await.unwrap().as_deref(),
            Some(&b"{\"a\":2}"[..])
        );
        // No temporary file is left beside it.
        let left: Vec<_> = std::fs::read_dir(root.join("apply"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, ["touched.json"]);
        let _ = std::fs::remove_dir_all(&root);
    }
}
