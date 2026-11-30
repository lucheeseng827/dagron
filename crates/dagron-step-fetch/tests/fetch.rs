//! The fetch, end to end: HTTPS against a stub on loopback, SFTP against a
//! real OpenSSH server started for the test (skipped where none is installed,
//! unless DAGRON_STEP_FETCH_REQUIRE_SSHD says it must run), FTPS against a
//! TLS FTP server (`tests/ftpsd.py`: pyftpdlib and pyOpenSSL, in python3 or
//! DAGRON_STEP_FETCH_PYTHON) and HTTPS with `ca_cert` against `tests/httpsd.py`
//! (skipped without them, unless DAGRON_STEP_FETCH_REQUIRE_FTPS says they
//! must run). Every failure leaves nothing at the output.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_dagron-step-fetch");

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dagron-step-fetch-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The step as a `step: file-fetch` task runs it: `with:` as JSON.
fn run_with(with: &serde_json::Value, env: &[(&str, &str)]) -> Output {
    Command::new(BIN)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .env("DAGRON_STEP_WITH", with.to_string())
        .envs(env.iter().copied())
        .output()
        .unwrap()
}

fn succeeded(o: &Output) -> String {
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn failed(o: &Output, code: i32) -> String {
    assert_eq!(o.status.code(), Some(code), "stdout {} stderr {}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr));
    String::from_utf8_lossy(&o.stderr).to_string()
}

fn empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().count() == 0
}

/// A file's bytes as a partner might drop them: every byte value, line breaks
/// of both kinds, no trailing newline.
fn payload(n: usize) -> Vec<u8> {
    let mut v: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
    v.extend_from_slice(b"id,note\r\n1,\"a\nb\"\r\n2,x");
    v
}

// ── HTTPS ───────────────────────────────────────────────────────────────────

type Reply = (u16, Vec<(String, String)>, Vec<u8>);
type Seen = Arc<Mutex<Vec<(String, Vec<String>)>>>;

/// A stub server: `answer` gets each request's target and headers.
struct Stub {
    base: String,
    seen: Seen,
}

impl Stub {
    fn start(answer: impl Fn(&str, &[String]) -> Reply + Send + Sync + 'static) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let answer = Arc::new(answer);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let (log, answer) = (log.clone(), answer.clone());
                std::thread::spawn(move || serve(stream, &*answer, &log));
            }
        });
        Stub { base, seen }
    }

    fn requests(&self) -> Vec<(String, Vec<String>)> {
        self.seen.lock().unwrap().clone()
    }
}

fn serve(stream: TcpStream, answer: &dyn Fn(&str, &[String]) -> Reply, log: &Mutex<Vec<(String, Vec<String>)>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    if reader.read_line(&mut line).is_err() {
        return;
    }
    let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
    let mut headers = Vec::new();
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h).unwrap_or(0) == 0 {
            break;
        }
        let h = h.trim_end().to_string();
        if h.is_empty() {
            break;
        }
        headers.push(h);
    }
    log.lock().unwrap().push((target.clone(), headers.clone()));
    let (status, extra, body) = answer(&target, &headers);
    let mut w = stream;
    let mut head = format!("HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n", body.len());
    for (k, v) in extra {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = w.write_all(head.as_bytes()).and_then(|_| w.write_all(&body));
}

#[test]
fn an_https_file_lands_byte_for_byte() {
    let body = payload(300_000);
    let sent = body.clone();
    let stub = Stub::start(move |target, _| match target {
        "/drops/orders.csv" => (200, Vec::new(), sent.clone()),
        _ => (404, Vec::new(), b"no".to_vec()),
    });
    let dir = scratch("https");
    let out = dir.join("orders.csv");
    let with = serde_json::json!({
        "source": format!("{}/drops/orders.csv", stub.base),
        "auth": { "bearer": "PARTNER_TOKEN" },
        "output": out.display().to_string(),
    });
    let stdout = succeeded(&run_with(&with, &[("PARTNER_TOKEN", "t0ken")]));
    assert_eq!(stdout, format!("{{\"bytes\":{},\"output\":{}}}", body.len(), serde_json::to_string(&out.display().to_string()).unwrap()));
    assert_eq!(std::fs::read(&out).unwrap(), body, "every byte as sent");
    let reqs = stub.requests();
    assert_eq!(reqs.len(), 1);
    assert!(reqs[0].1.iter().any(|h| h.eq_ignore_ascii_case("authorization: Bearer t0ken")));
    // The same again: the same bytes.
    let again = dir.join("again.csv");
    let mut w2 = with.clone();
    w2["output"] = serde_json::json!(again.display().to_string());
    succeeded(&run_with(&w2, &[("PARTNER_TOKEN", "t0ken")]));
    assert_eq!(std::fs::read(&again).unwrap(), std::fs::read(&out).unwrap());
}

#[test]
fn an_https_failure_lands_nothing() {
    let stub = Stub::start(|target, _| match target {
        "/big.csv" => (200, Vec::new(), vec![b'x'; 5000]),
        "/elsewhere" => {
            (302, vec![("location".into(), "http://127.0.0.2:9/stolen?X-Amz-Signature=r3dir3ct".into())], Vec::new())
        }
        "/part.csv" => (206, vec![("content-range".into(), "bytes 0-4/10".into())], b"id,no".to_vec()),
        _ => (404, Vec::new(), b"not here, and the token you sent was t0ken".to_vec()),
    });
    let dir = scratch("https-fail");
    let at = |path: &str, extra: serde_json::Value| {
        let mut w = serde_json::json!({ "source": format!("{}{path}", stub.base), "output": dir.join("o.csv").display().to_string() });
        for (k, v) in extra.as_object().unwrap() {
            w[k] = v.clone();
        }
        w
    };
    let e = failed(&run_with(&at("/missing.csv", serde_json::json!({ "auth": { "bearer": "T" } })), &[("T", "t0ken")]), 1);
    assert!(e.contains("answered 404") && !e.contains("t0ken"), "the status, never the body: {e}");
    assert!(empty(&dir));
    let e = failed(&run_with(&at("/big.csv", serde_json::json!({ "max_bytes": 1000 })), &[]), 1);
    assert!(e.contains("past max_bytes"), "{e}");
    assert!(empty(&dir));
    // A range this GET never asked for: part of the file is not the file.
    let e = failed(&run_with(&at("/part.csv", serde_json::json!({})), &[]), 1);
    assert!(e.contains("answered 206"), "{e}");
    assert!(empty(&dir));
    let e = failed(&run_with(&at("/elsewhere", serde_json::json!({ "auth": { "bearer": "T" } })), &[("T", "t0ken")]), 1);
    assert!(e.contains("off the source's own origin") && !e.contains("r3dir3ct"), "its origin alone: {e}");
    assert!(empty(&dir));
    // The credential's variable unset: refused before anything is asked.
    let before = stub.requests().len();
    let e = failed(&run_with(&at("/big.csv", serde_json::json!({ "auth": { "bearer": "T" } })), &[]), 2);
    assert!(e.contains("T is not set"), "{e}");
    assert_eq!(stub.requests().len(), before);
    // Configured by `with:` alone.
    let e = failed(&run_with(&at("/big.csv", serde_json::json!({})), &[("FETCH_SPEC", "source: x")]), 2);
    assert!(e.contains("DAGRON_STEP_WITH and FETCH_SPEC are both set"), "{e}");
    let e = failed(&run_with(&at("/big.csv", serde_json::json!({ "sourse": "x" })), &[]), 2);
    assert!(e.contains("with: unknown key \"sourse\""), "{e}");
    assert!(empty(&dir));
}

#[test]
fn a_signed_url_s_token_stays_out_of_a_failure() {
    // A server that takes the connection and never answers: the request times
    // out, and reqwest's error, which carries the URL, query and all, is said
    // without it.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in listener.incoming().flatten() {
            held.push(s);
        }
    });
    let dir = scratch("signed");
    let with = serde_json::json!({
        "source": format!("{base}/drop.csv?X-Amz-Signature=s3cr3tsig&X-Amz-Credential=AKIDEXAMPLE"),
        "output": dir.join("o.csv").display().to_string(),
        "timeout_secs": 1,
    });
    let e = failed(&run_with(&with, &[]), 1);
    assert!(e.contains("/drop.csv"), "the URL as messages show it: {e}");
    assert!(!e.contains("s3cr3tsig") && !e.contains("AKIDEXAMPLE") && !e.contains("X-Amz"), "{e}");
    assert!(empty(&dir));
}

#[test]
fn numbers_filled_in_from_parameters_run_as_they_save() {
    // dagron fills `max_bytes: "{{ cap }}"` into DAGRON_STEP_WITH as text
    // (dagron-core's steps tests follow it there): the step reads the number.
    let stub = Stub::start(|_, _| (200, Vec::new(), b"id,no\n1,2\n".to_vec()));
    let dir = scratch("params");
    let out = dir.join("o.csv");
    let with = |cap: &str| {
        serde_json::json!({
            "source": format!("{}/f.csv", stub.base), "output": out.display().to_string(),
            "max_bytes": cap, "timeout_secs": "5", "allow_plain_http": "false",
        })
    };
    succeeded(&run_with(&with("1024"), &[]));
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "id,no\n1,2\n");
    std::fs::remove_file(&out).unwrap();
    // …and holds it: four bytes are fewer than the file.
    let e = failed(&run_with(&with("4"), &[]), 1);
    assert!(e.contains("past max_bytes (4)"), "{e}");
    assert!(empty(&dir));
}

#[test]
fn an_ordinary_task_reads_its_spec_from_fetch_spec() {
    let stub = Stub::start(|_, _| (200, Vec::new(), b"a,b\n1,2\n".to_vec()));
    let dir = scratch("fetch-spec");
    let out = dir.join("o.csv");
    let o = Command::new(BIN)
        .env_clear()
        .env("NO_PROXY", "127.0.0.1")
        .env("FETCH_SPEC", format!("source: {}/f.csv\noutput: {}\n", stub.base, out.display()))
        .output()
        .unwrap();
    succeeded(&o);
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "a,b\n1,2\n");
}

// ── SFTP ────────────────────────────────────────────────────────────────────

fn have(program: &str) -> bool {
    Command::new("sh").arg("-c").arg(format!("command -v {program}")).output().is_ok_and(|o| o.status.success())
}

/// A real OpenSSH server on loopback for this test: its host key, a client key
/// it accepts for the current user, its files served from `root`.
struct Sshd {
    child: Child,
    port: u16,
    host_key_pub: String,
    client_key: String,
    user: String,
    dir: PathBuf,
}

impl Sshd {
    /// What the server said, for a failure's message.
    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("sshd.log")).unwrap_or_default()
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn keygen(path: &Path) {
    let o = Command::new("ssh-keygen").args(["-q", "-t", "ed25519", "-N", "", "-f"]).arg(path).output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
}

fn sshd(name: &str) -> Option<Sshd> {
    let required = std::env::var_os("DAGRON_STEP_FETCH_REQUIRE_SSHD").is_some();
    let sshd = ["/usr/sbin/sshd", "/usr/bin/sshd"].into_iter().find(|p| Path::new(p).exists());
    if sshd.is_none() || !have("sftp") || !have("ssh-keygen") {
        assert!(!required, "DAGRON_STEP_FETCH_REQUIRE_SSHD is set, but sshd, sftp or ssh-keygen is missing");
        eprintln!("skipped: no OpenSSH server here");
        return None;
    }
    let dir = std::env::temp_dir().join(format!("dagron-step-fetch-sshd-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let _ = std::fs::create_dir_all("/run/sshd");
    keygen(&dir.join("host"));
    keygen(&dir.join("client"));
    std::fs::copy(dir.join("client.pub"), dir.join("authorized_keys")).unwrap();
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let config = format!(
        "Port {port}\nListenAddress 127.0.0.1\nHostKey {d}/host\nPidFile {d}/pid\nAuthorizedKeysFile {d}/authorized_keys\n\
         StrictModes no\nPermitRootLogin yes\nPasswordAuthentication yes\nKbdInteractiveAuthentication no\nUsePAM no\n\
         Subsystem sftp internal-sftp\nLogLevel VERBOSE\n",
        d = dir.display()
    );
    std::fs::write(dir.join("sshd_config"), config).unwrap();
    let log = std::fs::File::create(dir.join("sshd.log")).unwrap();
    let child = Command::new(sshd.unwrap())
        .args(["-D", "-e", "-f"])
        .arg(dir.join("sshd_config"))
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "sshd did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let host_key_pub = std::fs::read_to_string(dir.join("host.pub")).unwrap();
    let client_key = std::fs::read_to_string(dir.join("client")).unwrap();
    let user = String::from_utf8(Command::new("id").arg("-un").output().unwrap().stdout).unwrap().trim().to_string();
    Some(Sshd { child, port, host_key_pub, client_key, user, dir })
}

#[test]
fn an_sftp_file_lands_byte_for_byte_from_the_pinned_server() {
    let Some(server) = sshd("land") else { return };
    let drop_dir = scratch("sftp-drop");
    let body = payload(2_000_000);
    let remote = drop_dir.join("orders 2026-11-18.csv");
    std::fs::write(&remote, &body).unwrap();
    let out_dir = scratch("sftp-out");
    let out = out_dir.join("orders.csv");
    let with = |extra: serde_json::Value| {
        let mut w = serde_json::json!({
            "source": format!("sftp://{}@127.0.0.1:{}{}", server.user, server.port, remote.display()),
            "auth": { "private_key": "PARTNER_SFTP_KEY" },
            "host_key": server.host_key_pub.trim(),
            "output": out.display().to_string(),
        });
        for (k, v) in extra.as_object().unwrap() {
            w[k] = v.clone();
        }
        w
    };
    // A temporary directory of this test's own, so what it checks is left
    // behind is its fetches' alone.
    let tmp = scratch("sftp-tmp");
    let tmp_s = tmp.display().to_string();
    let key = [("PARTNER_SFTP_KEY", server.client_key.as_str()), ("TMPDIR", tmp_s.as_str())];
    let o = run_with(&with(serde_json::json!({})), &key);
    assert!(o.status.success(), "{}\n--- sshd:\n{}", String::from_utf8_lossy(&o.stderr), server.log());
    let stdout = String::from_utf8_lossy(&o.stdout);
    assert!(stdout.starts_with(&format!("{{\"bytes\":{},", body.len())), "{stdout}");
    assert_eq!(std::fs::read(&out).unwrap(), body, "every byte as dropped");
    std::fs::remove_file(&out).unwrap();

    // Another server's key pinned: refused before the credential is used.
    let other = server.dir.join("other");
    keygen(&other);
    let other_pub = std::fs::read_to_string(other.with_extension("pub")).unwrap();
    let e = failed(&run_with(&with(serde_json::json!({ "host_key": other_pub.trim() })), &key), 1);
    assert!(e.to_lowercase().contains("host key"), "{e}");
    assert!(empty(&out_dir));
    // A file that is not there; a file past the cap.
    let missing = format!("sftp://{}@127.0.0.1:{}{}/nope.csv", server.user, server.port, drop_dir.display());
    let e = failed(&run_with(&with(serde_json::json!({ "source": missing })), &key), 1);
    assert!(e.contains("nope.csv"), "{e}");
    assert!(empty(&out_dir));
    let e = failed(&run_with(&with(serde_json::json!({ "max_bytes": 1000 })), &key), 1);
    assert!(e.contains("past max_bytes"), "{e}");
    assert!(empty(&out_dir));
    // A key the server does not take.
    let stranger = server.dir.join("stranger");
    keygen(&stranger);
    let stranger_key = std::fs::read_to_string(&stranger).unwrap();
    let e = failed(&run_with(&with(serde_json::json!({})), &[("PARTNER_SFTP_KEY", stranger_key.as_str()), ("TMPDIR", tmp_s.as_str())]), 1);
    assert!(e.to_lowercase().contains("permission denied"), "{e}");
    assert!(empty(&out_dir));
    // Nothing of the step's left behind: its private directories are gone.
    assert!(empty(&tmp), "{:?}", std::fs::read_dir(&tmp).unwrap().flatten().map(|e| e.path()).collect::<Vec<_>>());
}

/// A password, answered through SSH_ASKPASS. Needs an account with one:
/// DAGRON_STEP_FETCH_PW_USER and DAGRON_STEP_FETCH_PW name it (skipped
/// otherwise, as most machines have none to spare).
#[test]
fn an_sftp_password_is_answered_from_its_variable() {
    let (Some(user), Some(pw)) = (std::env::var("DAGRON_STEP_FETCH_PW_USER").ok(), std::env::var("DAGRON_STEP_FETCH_PW").ok()) else {
        eprintln!("skipped: no DAGRON_STEP_FETCH_PW_USER / DAGRON_STEP_FETCH_PW");
        return;
    };
    let Some(server) = sshd("password") else { return };
    let drop_dir = scratch("sftp-pw");
    // Readable by that user.
    let remote = PathBuf::from("/tmp").join(format!("dagron-step-fetch-pw-{}.csv", std::process::id()));
    std::fs::write(&remote, b"a,b\n1,2\n").unwrap();
    let out = drop_dir.join("o.csv");
    let with = serde_json::json!({
        "source": format!("sftp://{user}@127.0.0.1:{}{}", server.port, remote.display()),
        "auth": { "password": "PARTNER_SFTP_PASSWORD" },
        "host_key": server.host_key_pub.trim(),
        "output": out.display().to_string(),
    });
    succeeded(&run_with(&with, &[("PARTNER_SFTP_PASSWORD", pw.as_str())]));
    assert_eq!(std::fs::read(&out).unwrap(), b"a,b\n1,2\n");
    std::fs::remove_file(&out).unwrap();
    let e = failed(&run_with(&with, &[("PARTNER_SFTP_PASSWORD", "wrong")]), 1);
    assert!(e.to_lowercase().contains("permission denied") && !e.contains(&pw), "{e}");
    assert!(empty(&drop_dir));
    let _ = std::fs::remove_file(&remote);
}

#[test]
fn an_sftp_wildcard_lands_every_file_it_matches_under_a_prefix() {
    let Some(server) = sshd("wild") else { return };
    let drop_dir = scratch("sftp-wild-drop");
    let first = payload(500_000);
    std::fs::write(drop_dir.join("orders_1.csv"), &first).unwrap();
    std::fs::write(drop_dir.join("orders_2.csv"), b"id\n2\n").unwrap();
    // Neither matches: another name, and a hidden file (an upload in progress).
    std::fs::write(drop_dir.join("other.txt"), b"x").unwrap();
    std::fs::write(drop_dir.join(".orders_3.csv"), b"partial").unwrap();
    let out_dir = scratch("sftp-wild-out");
    let tmp = scratch("sftp-wild-tmp");
    let tmp_s = tmp.display().to_string();
    let key = [("PARTNER_SFTP_KEY", server.client_key.as_str()), ("TMPDIR", tmp_s.as_str())];
    let with = |pattern: &str, into: &str, extra: serde_json::Value| {
        let mut w = serde_json::json!({
            "source": format!("sftp://{}@127.0.0.1:{}{}/{pattern}", server.user, server.port, drop_dir.display()),
            "auth": { "private_key": "PARTNER_SFTP_KEY" },
            "host_key": server.host_key_pub.trim(),
            "output": format!("{}/{into}/", out_dir.display()),
        });
        for (k, v) in extra.as_object().unwrap() {
            w[k] = v.clone();
        }
        w
    };
    let o = run_with(&with("orders_*.csv", "batch", serde_json::json!({})), &key);
    assert!(o.status.success(), "{}\n--- sshd:\n{}", String::from_utf8_lossy(&o.stderr), server.log());
    let said: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(said["count"], 2);
    assert_eq!(said["files"], serde_json::json!(["orders_1.csv", "orders_2.csv"]));
    assert_eq!(said["bytes"], first.len() + 5);
    let batch = out_dir.join("batch");
    assert_eq!(std::fs::read(batch.join("orders_1.csv")).unwrap(), first);
    assert_eq!(std::fs::read(batch.join("orders_2.csv")).unwrap(), b"id\n2\n");
    assert_eq!(std::fs::read_dir(&batch).unwrap().count(), 2, "the matches, and nothing else");
    // Each failure lands none of them.
    let none = |into: &str| {
        let d = out_dir.join(into);
        !d.exists() || empty(&d)
    };
    let e = failed(&run_with(&with("orders_*.csv", "few", serde_json::json!({ "max_files": 1 })), &key), 1);
    assert!(e.contains("max_files (1)"), "{e}");
    assert!(none("few"));
    let e = failed(&run_with(&with("orders_*.csv", "small", serde_json::json!({ "max_bytes": 500_000 })), &key), 1);
    assert!(e.contains("past max_bytes"), "{e}");
    assert!(none("small"));
    let e = failed(&run_with(&with("nothing_*.csv", "nothing", serde_json::json!({})), &key), 1);
    assert!(e.contains("nothing_*.csv"), "{e}");
    assert!(none("nothing"));
    // An output that fails partway through landing (a directory where the
    // second file goes) leaves the files landed before it, and names them.
    std::fs::create_dir_all(out_dir.join("partly").join("orders_2.csv")).unwrap();
    let e = failed(&run_with(&with("orders_*.csv", "partly", serde_json::json!({})), &key), 1);
    assert!(e.contains("landed before it, and left: orders_1.csv") && e.contains("orders_2.csv and the rest were not committed"), "{e}");
    assert!(!e.contains("nothing was committed"), "{e}");
    assert_eq!(std::fs::read(out_dir.join("partly").join("orders_1.csv")).unwrap(), first);
    assert!(empty(&tmp), "the step's private directories are gone");
}

// ── FTPS, and HTTPS with ca_cert ────────────────────────────────────────────

/// A certificate for 127.0.0.1 made as `openssl req -x509` makes one: self-
/// signed, and so a CA by its own say, which a chain refuses at its end.
fn self_signed(dir: &Path, name: &str) -> (PathBuf, PathBuf, String) {
    let (cert, key) = (dir.join(format!("{name}.crt")), dir.join(format!("{name}.key")));
    let o = Command::new("openssl")
        .args(["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1"])
        .args(["-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost", "-keyout"])
        .arg(&key)
        .arg("-out")
        .arg(&cert)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let pem = std::fs::read_to_string(&cert).unwrap();
    (cert, key, pem)
}

/// A python that runs `script` (`import` holds what it needs), or none: then
/// the test is skipped, unless DAGRON_STEP_FETCH_REQUIRE_FTPS is set.
fn python_with(import: &str) -> Option<String> {
    let required = std::env::var_os("DAGRON_STEP_FETCH_REQUIRE_FTPS").is_some();
    let python = std::env::var("DAGRON_STEP_FETCH_PYTHON").unwrap_or_else(|_| "python3".into());
    let can = Command::new(&python).args(["-c", &format!("import {import}")]).output().is_ok_and(|o| o.status.success());
    if !can || !have("openssl") {
        assert!(!required, "DAGRON_STEP_FETCH_REQUIRE_FTPS is set, but {python} cannot import {import}, or openssl is missing");
        eprintln!("skipped: no {python} with {import}, or no openssl");
        return None;
    }
    Some(python)
}

/// A server one of the test scripts runs, on loopback: stopped when dropped.
struct Served {
    child: Child,
    port: u16,
    log: PathBuf,
}

impl Served {
    fn start(python: &str, script: &str, args: &[&std::ffi::OsStr], log: PathBuf) -> Served {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join(script);
        let mut child = Command::new(python)
            .arg(&script)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let port = line.trim().parse().unwrap_or_else(|_| panic!("{} did not start: {}", script.display(), std::fs::read_to_string(&log).unwrap_or_default()));
        Served { child, port, log }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn an_ftps_drop_lands_whole_from_the_pinned_server() {
    let Some(python) = python_with("pyftpdlib.handlers, OpenSSL") else { return };
    let dir = scratch("ftps");
    let outbox = dir.join("root").join("outbox");
    std::fs::create_dir_all(&outbox).unwrap();
    let first = payload(300_000);
    std::fs::write(outbox.join("orders_1.csv"), &first).unwrap();
    std::fs::write(outbox.join("orders_2.csv"), b"id\n2\n").unwrap();
    std::fs::write(outbox.join("other.txt"), b"x").unwrap();
    std::fs::write(outbox.join(".orders_3.csv"), b"partial").unwrap();
    // A `*` in a name the pattern matches, which the wildcard still matches.
    std::fs::write(outbox.join("orders_a*b.csv"), b"id\n3\n").unwrap();
    // A directory the pattern matches: MLSD says it is one, and it is left out.
    std::fs::create_dir_all(outbox.join("orders_9.csv")).unwrap();
    let (cert, key, pem) = self_signed(&dir, "server");
    let server = Served::start(
        &python,
        "ftpsd.py",
        &[dir.join("root").as_os_str(), cert.as_os_str(), key.as_os_str(), "partner".as_ref(), "s3cret".as_ref()],
        dir.join("ftpsd.log"),
    );
    let base = format!("ftps://partner@127.0.0.1:{}/outbox", server.port);
    let out = scratch("ftps-out");
    let with = |name: &str, into: &str, extra: serde_json::Value| {
        let mut w = serde_json::json!({
            "source": format!("{base}/{name}"),
            "auth": { "password": "PARTNER_FTP_PW" },
            "ca_cert": pem,
            "output": out.join(into).display().to_string(),
        });
        for (k, v) in extra.as_object().unwrap() {
            w[k] = v.clone();
        }
        w
    };
    let pw = [("PARTNER_FTP_PW", "s3cret")];
    // One file, every byte as dropped.
    let o = run_with(&with("orders_1.csv", "one.csv", serde_json::json!({})), &pw);
    assert!(o.status.success(), "{}\n--- server:\n{}", String::from_utf8_lossy(&o.stderr), server.log());
    assert_eq!(std::fs::read(out.join("one.csv")).unwrap(), first);
    // Every file the wildcard matches, under the prefix by its own name.
    let said: serde_json::Value = serde_json::from_str(&succeeded(&run_with(&with("orders_*.csv", "batch/", serde_json::json!({})), &pw))).unwrap();
    assert_eq!(said["files"], serde_json::json!(["orders_1.csv", "orders_2.csv", "orders_a*b.csv"]));
    assert_eq!(std::fs::read(out.join("batch").join("orders_1.csv")).unwrap(), first);
    assert_eq!(std::fs::read(out.join("batch").join("orders_2.csv")).unwrap(), b"id\n2\n");
    assert_eq!(std::fs::read(out.join("batch").join("orders_a*b.csv")).unwrap(), b"id\n3\n");
    assert_eq!(std::fs::read_dir(out.join("batch")).unwrap().count(), 3, "the files, not the directory");
    // Each failure lands nothing.
    let none = |into: &str| {
        let d = out.join(into);
        !d.exists() || empty(&d)
    };
    let e = failed(&run_with(&with("orders_*.csv", "pw/", serde_json::json!({})), &[("PARTNER_FTP_PW", "wrong")]), 1);
    assert!(e.contains("530") && !e.contains("wrong"), "{e}");
    assert!(none("pw"));
    let e = failed(&run_with(&with("nothing_*.csv", "nothing/", serde_json::json!({})), &pw), 1);
    assert!(e.contains("matches no file"), "{e}");
    assert!(none("nothing"));
    let e = failed(&run_with(&with("orders_*.csv", "few/", serde_json::json!({ "max_files": 1 })), &pw), 1);
    assert!(e.contains("max_files (1)"), "{e}");
    assert!(none("few"));
    let e = failed(&run_with(&with("orders_*.csv", "small/", serde_json::json!({ "max_bytes": first.len() + 1 })), &pw), 1);
    assert!(e.contains("past max_bytes"), "{e}");
    assert!(none("small"));
    let e = failed(&run_with(&with("missing.csv", "gone/", serde_json::json!({})), &pw), 1);
    assert!(e.contains("missing.csv") && e.contains("550"), "{e}");
    assert!(none("gone"));
    // Another certificate pinned, or none: the server is refused before the
    // password is sent, so it sees no login.
    let logins = || server.log().matches("logged in").count();
    let before = logins();
    assert!(before > 0, "the server logs each login, so a count of none means none: {}", server.log());
    let (_, _, other) = self_signed(&dir, "other");
    let e = failed(&run_with(&with("orders_1.csv", "other/", serde_json::json!({ "ca_cert": other })), &pw), 1);
    assert!(e.contains("not the one `ca_cert` pins"), "{e}");
    let mut unpinned = with("orders_1.csv", "unpinned/", serde_json::json!({}));
    unpinned.as_object_mut().unwrap().remove("ca_cert");
    let e = failed(&run_with(&unpinned, &pw), 1);
    assert!(e.contains("pin it with `ca_cert`"), "{e}");
    assert!(none("other") && none("unpinned"));
    assert_eq!(logins(), before, "{}", server.log());
}

#[test]
fn an_https_server_s_own_certificate_is_trusted_where_ca_cert_pins_it() {
    let Some(python) = python_with("ssl, http.server") else { return };
    let dir = scratch("https-pinned");
    std::fs::create_dir_all(dir.join("root")).unwrap();
    let body = payload(100_000);
    std::fs::write(dir.join("root").join("report.csv"), &body).unwrap();
    let (cert, key, pem) = self_signed(&dir, "server");
    let server = Served::start(&python, "httpsd.py", &[dir.join("root").as_os_str(), cert.as_os_str(), key.as_os_str()], dir.join("httpsd.log"));
    let out = scratch("https-pinned-out");
    let with = |ca: Option<&str>| {
        let mut w = serde_json::json!({
            "source": format!("https://127.0.0.1:{}/report.csv", server.port),
            "output": out.join("report.csv").display().to_string(),
        });
        if let Some(ca) = ca {
            w["ca_cert"] = ca.into();
        }
        w
    };
    let o = run_with(&with(Some(&pem)), &[]);
    assert!(o.status.success(), "{}\n--- server:\n{}", String::from_utf8_lossy(&o.stderr), server.log());
    assert_eq!(std::fs::read(out.join("report.csv")).unwrap(), body);
    std::fs::remove_file(out.join("report.csv")).unwrap();
    let (_, _, other) = self_signed(&dir, "other");
    let e = failed(&run_with(&with(Some(&other)), &[]), 1);
    assert!(e.contains("not the one `ca_cert` pins"), "{e}");
    let e = failed(&run_with(&with(None), &[]), 1);
    assert!(e.contains("pin it with `ca_cert`"), "{e}");
    // A certificate the step cannot read: the spec's fault, said before the source is asked.
    let garbled = pem.replacen("MII", "MIX", 1);
    let e = failed(&run_with(&with(Some(&garbled)), &[]), 2);
    assert!(e.contains("ca_cert"), "{e}");
    assert!(empty(&out));
}

#[test]
fn a_stop_ends_an_ftps_fetch_whatever_it_is_waiting_for() {
    // A server that takes the connection and never greets: the client waits
    // on it (for up to `timeout_secs`), and a stop ends the step at once.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in listener.incoming().flatten() {
            held.push(s);
        }
    });
    let out = scratch("ftps-stop");
    let with = serde_json::json!({
        "source": format!("ftps://partner@127.0.0.1:{port}/outbox/*.csv"),
        "auth": { "password": "PW" },
        "output": format!("{}/", out.display()),
        "timeout_secs": 120,
    });
    let mut child = Command::new(BIN)
        .env_clear()
        .env("DAGRON_STEP_WITH", with.to_string())
        .env("PW", "s3cret")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(800));
    let started = Instant::now();
    assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "the step went on past its stop");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(128 + 15));
    assert!(started.elapsed() < Duration::from_secs(2), "stopped in {:?}", started.elapsed());
    let mut said = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut said).unwrap();
    assert!(said.contains("stopped by SIGTERM"), "{said}");
    assert!(empty(&out));
}

#[test]
fn odd_names_are_fetched_and_land_as_they_were_sent() {
    let Some(server) = sshd("odd") else { return };
    // A directory whose own name `sftp` must be given escaped: a space, a quote, a `#`.
    let drop_dir = scratch("sftp-odd").join("drop it's #2");
    std::fs::create_dir_all(&drop_dir).unwrap();
    let names = ["50%.csv", "a*b.csv", "it's #1.csv", "plain.csv", "q?.csv"];
    for (i, n) in names.iter().enumerate() {
        std::fs::write(drop_dir.join(n), format!("id\n{i}\n")).unwrap();
    }
    let out = scratch("sftp-odd-out");
    let tmp = scratch("sftp-odd-tmp");
    let tmp_s = tmp.display().to_string();
    let key = [("PARTNER_SFTP_KEY", server.client_key.as_str()), ("TMPDIR", tmp_s.as_str())];
    let with = |name: &str, output: String| {
        serde_json::json!({
            "source": format!("sftp://{}@127.0.0.1:{}{}/{name}", server.user, server.port, drop_dir.display()),
            "auth": { "private_key": "PARTNER_SFTP_KEY" },
            "host_key": server.host_key_pub.trim(),
            "output": output,
        })
    };
    // One file, by its name.
    let o = run_with(&with("it's #1.csv", out.join("one.csv").display().to_string()), &key);
    assert!(o.status.success(), "{}\n--- sshd:\n{}", String::from_utf8_lossy(&o.stderr), server.log());
    assert_eq!(std::fs::read_to_string(out.join("one.csv")).unwrap(), "id\n2\n");
    // Every one, under a path, each by its own name.
    let said: serde_json::Value =
        serde_json::from_str(&succeeded(&run_with(&with("*.csv", format!("{}/all/", out.display())), &key))).unwrap();
    assert_eq!(said["files"], serde_json::json!(names));
    for (i, n) in names.iter().enumerate() {
        assert_eq!(std::fs::read_to_string(out.join("all").join(n)).unwrap(), format!("id\n{i}\n"), "{n}");
    }
    assert_eq!(std::fs::read_dir(out.join("all")).unwrap().count(), names.len());
    // Under a URL, a `#`, `?` or `%` in a name is the name's, not the URL's.
    #[cfg(feature = "object-store")]
    {
        let o = run_with(&with("*.csv", format!("file://{}/url/", out.display())), &key);
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        for (i, n) in names.iter().enumerate() {
            assert_eq!(std::fs::read_to_string(out.join("url").join(n)).unwrap(), format!("id\n{i}\n"), "{n}");
        }
        assert_eq!(std::fs::read_dir(out.join("url")).unwrap().count(), names.len());
    }
    // A directory the pattern matches: `sftp`'s `get` refuses it, and the run
    // fails, landing nothing, rather than leave a match out unsaid.
    std::fs::create_dir_all(drop_dir.join("sub.csv")).unwrap();
    let e = failed(&run_with(&with("*.csv", format!("{}/dir/", out.display())), &key), 1);
    assert!(e.contains("sub.csv") && e.contains("not a regular file"), "{e}");
    assert!(!out.join("dir").exists() || empty(&out.join("dir")));
    assert!(empty(&tmp), "the step's private directories are gone");
}

#[test]
fn a_password_with_a_line_break_is_never_sent() {
    // Refused before the source is asked: nothing listens at this port, and
    // the step never tries it.
    let out = scratch("pw-break");
    let with = serde_json::json!({
        "source": "ftps://partner@127.0.0.1:9/outbox/f.csv",
        "auth": { "password": "PW" },
        "output": out.join("f.csv").display().to_string(),
    });
    let e = failed(&run_with(&with, &[("PW", "s3cret\r\nDELE f.csv")]), 2);
    assert!(e.contains("PW holds a line break") && !e.contains("s3cret") && !e.contains("DELE"), "{e}");
    assert!(empty(&out));
}
