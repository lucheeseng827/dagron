//! What the live-Postgres tests share: where the server is, and its password kept
//! out of the DSN, as a task would keep it.

/// The server, from `DAGRON_STEP_SQL_PG_URL` or `TEST_DATABASE_URL` (what
/// `scripts/ci-test.sh` starts in CI). Without one, the caller's test says so and
/// passes, unless `DAGRON_STEP_SQL_REQUIRE_PG` is set (CI's live leg): then it
/// fails.
pub fn url() -> Option<String> {
    let url = std::env::var("DAGRON_STEP_SQL_PG_URL")
        .or_else(|_| std::env::var("TEST_DATABASE_URL"))
        .ok()
        .filter(|u| !u.trim().is_empty());
    if url.is_none() {
        // Where they must run (CI's live leg), a missing server fails them.
        assert!(
            std::env::var_os("DAGRON_STEP_SQL_REQUIRE_PG").is_none(),
            "DAGRON_STEP_SQL_REQUIRE_PG is set and no Postgres is: set TEST_DATABASE_URL or DAGRON_STEP_SQL_PG_URL"
        );
        eprintln!("skipping: set TEST_DATABASE_URL or DAGRON_STEP_SQL_PG_URL to run the live Postgres tests");
    }
    url
}

/// The URL without its password, and the password, decoded. The step refuses a DSN
/// that carries one (CI's does), and splices `SQL_PASSWORD` back in itself.
pub fn split_password(url: &str) -> (String, Option<String>) {
    let Some((scheme, rest)) = url.split_once("://") else { return (url.into(), None) };
    let Some((userinfo, host)) = rest.split_once('@') else { return (url.into(), None) };
    let Some((user, pw)) = userinfo.split_once(':') else { return (url.into(), None) };
    let mut raw = Vec::with_capacity(pw.len());
    let mut bytes = pw.bytes();
    while let Some(b) = bytes.next() {
        let hex = |b: Option<u8>| (b? as char).to_digit(16);
        match b {
            b'%' => {
                let mut ahead = bytes.clone();
                match (hex(ahead.next()), hex(ahead.next())) {
                    (Some(h), Some(l)) => {
                        raw.push((h * 16 + l) as u8);
                        bytes = ahead;
                    }
                    _ => raw.push(b),
                }
            }
            _ => raw.push(b),
        }
    }
    (format!("{scheme}://{user}@{host}"), Some(String::from_utf8_lossy(&raw).into_owned()))
}


/// What base64 stands for. The crate's own tests are to need no crate for it.
#[allow(dead_code)]
pub fn unbase64(text: &str) -> Vec<u8> {
    const OF: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut out, mut held, mut bits) = (Vec::new(), 0u32, 0);
    for c in text.bytes().filter(|c| *c != b'=') {
        held = held << 6 | OF.iter().position(|o| *o == c).expect("base64") as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((held >> bits) as u8);
        }
    }
    out
}
