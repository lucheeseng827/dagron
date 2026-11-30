//! Where a recipe reads and writes: a local path, or an object-store URL.
//!
//! `CSV_INPUT` and `CSV_OUTPUT` (and `init --sample`, `preview --input`) take
//! either. A path is read and written as it always was. A URL — `s3://bucket/key`,
//! `gs://…`, `az://…`, or `file:///…` — goes through `object_store`, streamed
//! both ways, with credentials from the environment the way each cloud's own
//! tools read them (`AWS_*` including IRSA's web identity and
//! `AWS_ENDPOINT_URL` for S3-compatible stores, `GOOGLE_*` and workload
//! identity, `AZURE_*`). Built with the `object-store` feature; a build
//! without it reads and writes local paths only, and says so.
//!
//! **No partial output, either way.** A local output is written beside the
//! target and renamed into place. An object is written with a multipart upload
//! straight to its key: a store makes the object exist only when the upload
//! completes, so a run that fails or is stopped before its commit aborts the
//! upload and leaves nothing. (A temporary key renamed into place would cost a
//! server-side copy, which S3 refuses above 5 GB.) A commit that fails is
//! another matter: a local rename that failed did not take, but an object
//! store's completion may have (its answer lost; `file://`'s local store
//! renames before a read that can fail). So a failed commit is an error, with
//! no promise about the target either way: check it. What a completion that
//! did not take leaves differs by store: a cloud store keeps its parts until
//! a lifecycle rule removes them (S3's and GCS's
//! `AbortIncompleteMultipartUpload`; Azure discards uncommitted blocks after 7
//! days), and `file://`'s local store, which has no such rule, can leave its
//! staged file beside the target (`<target>#<n>`), to be removed by hand.
//!
//! A URL's fragment (`#…`) is refused: an object's key has none, and the URL
//! parser would drop it, so every name appended after one would land at the
//! same key. A `#` in a name is written `%23` ([`under`] does).

use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::PathBuf;

/// A location given as a URL rather than a path.
pub fn is_url(loc: &str) -> bool {
    loc.split_once("://").is_some_and(|(scheme, _)| {
        !scheme.is_empty() && scheme.chars().all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
    })
}

/// Where a file named `name` lands under an output prefix (ending in `/`).
/// Under a URL, whose path is read as a URL's (and decoded into the object's
/// key), every character but a letter, a digit and `- . _ ~` is
/// percent-encoded, so a `#`, a `?` or a `%` in the name is the name's, not a
/// fragment, a query or an escape. Under a path, the name is as it is.
pub fn under(prefix: &str, name: &str) -> String {
    if !is_url(prefix) {
        return format!("{prefix}{name}");
    }
    let mut out = String::with_capacity(prefix.len() + name.len() * 3);
    out.push_str(prefix);
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Whether two locations name one file: the same URL, or two paths that reach
/// the same place (`o.csv`, `./o.csv`, `out/../o.csv`, or through a symlinked
/// directory). Neither file need exist yet. A URL is its object's key, which
/// is what it says, so two URLs are one place only when they read the same.
pub fn same_place(a: &str, b: &str) -> bool {
    match (is_url(a), is_url(b)) {
        (true, true) => a.trim() == b.trim(),
        (false, false) => local_place(a) == local_place(b),
        _ => false,
    }
}

/// A path made absolute and plain: `.` and `..` taken out, and its directory
/// resolved through symlinks where it exists.
fn local_place(loc: &str) -> PathBuf {
    use std::path::Component;
    let p = std::path::Path::new(loc);
    let abs = if p.is_absolute() { p.to_path_buf() } else { std::env::current_dir().unwrap_or_default().join(p) };
    let mut plain = PathBuf::new();
    for c in abs.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                plain.pop();
            }
            c => plain.push(c),
        }
    }
    match (plain.parent().and_then(|d| d.canonicalize().ok()), plain.file_name()) {
        (Some(dir), Some(name)) => dir.join(name),
        _ => plain,
    }
}

/// Where the output goes until `commit` makes it the output.
///
/// Dropped without `commit` it is aborted, so a writer that fails on its way
/// to handing the sink back cannot leave a half-written output behind.
pub trait Sink: Write + Send {
    /// Publish what was written. Nothing is visible at the target before this.
    fn commit(self: Box<Self>) -> Result<(), String>;
    /// Throw away what was written; the target is left as it was.
    fn abort(self: Box<Self>);
}

struct LocalSink {
    /// `None` once committed or aborted.
    file: Option<BufWriter<File>>,
    tmp: PathBuf,
    target: PathBuf,
}

impl Write for LocalSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.as_mut().ok_or_else(|| io::Error::other("written after commit"))?.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().map_or(Ok(()), BufWriter::flush)
    }
}

impl Sink for LocalSink {
    fn commit(mut self: Box<Self>) -> Result<(), String> {
        let mut file = self.file.take().expect("not yet committed");
        // On disk before the rename: a filesystem may otherwise make the
        // rename durable first, so a crash would leave the target name on an
        // empty or short file, the partial output the rename exists to avoid.
        let done = file.flush().and_then(|_| file.get_ref().sync_all()).and_then(|_| {
            drop(file);
            std::fs::rename(&self.tmp, &self.target)
        });
        done.map_err(|e| {
            let _ = std::fs::remove_file(&self.tmp);
            format!("{}: {e}", self.target.display())
        })?;
        // And the rename itself, which lives in the directory. Best effort:
        // the output is complete either way, and not every platform opens a
        // directory to sync it.
        if let Some(dir) = self.target.parent() {
            let dir = if dir.as_os_str().is_empty() { std::path::Path::new(".") } else { dir };
            if let Ok(d) = File::open(dir) {
                let _ = d.sync_all();
            }
        }
        Ok(())
    }
    fn abort(mut self: Box<Self>) {
        drop(self.file.take());
        let _ = std::fs::remove_file(&self.tmp);
    }
}

impl Drop for LocalSink {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

/// A number no other call in any process is likely to draw: the standard
/// library's per-process random hash keys, a counter and the time.
fn unique() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(N.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos()));
    h.finish()
}

/// A location's directory and its last part. The separator is kept for a
/// location right under the root (`/x*.csv` lists `/`, not the working
/// directory).
fn split_last(loc: &str) -> (&str, &str) {
    match loc.rfind('/') {
        Some(0) => ("/", &loc[1..]),
        Some(i) => (&loc[..i], &loc[i + 1..]),
        None => ("", loc),
    }
}

/// A temporary copy of an object, removed when dropped.
pub struct TempCopy(PathBuf);

impl Drop for TempCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Opens inputs and creates outputs. Holds the async runtime that object-store
/// I/O runs on, made the first time a URL needs it, and shared: every reader
/// and writer it hands out keeps the runtime alive, so one outlives the `Io`
/// it came from (`init --sample s3://…` opens through a temporary one), and a
/// clone shares the runtime rather than starting another.
#[derive(Default, Clone)]
pub struct Io {
    #[cfg(feature = "object-store")]
    rt: Option<std::sync::Arc<tokio::runtime::Runtime>>,
}

impl Io {
    pub fn open(&mut self, loc: &str) -> Result<Box<dyn Read + Send>, String> {
        if is_url(loc) {
            return self.open_url(loc);
        }
        File::open(loc).map(|f| Box::new(f) as Box<dyn Read + Send>).map_err(|e| format!("{loc}: {e}"))
    }

    /// The locations a pattern names, in name order: a `*` or `?` in the last
    /// segment (`/data/raw/2026-11-*.csv`, `s3://raw/day=18/*.parquet`) matches
    /// the files or objects beside it, not below. A location with no wildcard
    /// is itself, whether or not it exists.
    pub fn expand(&mut self, loc: &str) -> Result<Vec<String>, String> {
        let (dir, name) = split_last(loc);
        if !crate::spec::has_wildcard(name) {
            return Ok(vec![loc.to_string()]);
        }
        if crate::spec::has_wildcard(dir) {
            return Err(format!("{loc}: a wildcard may stand only in the last part of a location"));
        }
        let mut found: Vec<String> = if is_url(loc) {
            self.list_url(dir)?
                .into_iter()
                .filter(|n| crate::spec::glob(name, n))
                .map(|n| format!("{dir}/{n}"))
                .collect()
        } else {
            let base = if dir.is_empty() { "." } else { dir };
            std::fs::read_dir(base)
                .map_err(|e| format!("{loc}: {e}"))?
                .filter_map(|e| e.ok())
                .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| crate::spec::glob(name, n))
                .map(|n| match dir {
                    "" => n,
                    "/" => format!("/{n}"),
                    d => format!("{d}/{n}"),
                })
                .collect()
        };
        found.sort();
        if found.is_empty() {
            return Err(format!("{loc}: matches nothing"));
        }
        Ok(found)
    }

    #[cfg(not(feature = "object-store"))]
    fn list_url(&mut self, dir: &str) -> Result<Vec<String>, String> {
        Err(format!("{dir}: this build reads local paths only (build with the `object-store` feature, as the image is)"))
    }

    /// The names of the objects directly under a URL's prefix.
    #[cfg(feature = "object-store")]
    fn list_url(&mut self, dir: &str) -> Result<Vec<String>, String> {
        let handle = self.handle()?;
        // The prefix itself is the "object" a URL names: a placeholder name
        // makes store_for accept it, then the listing is of its directory.
        let (store, placeholder) = remote::store_for(&format!("{dir}/_"))?;
        let prefix = placeholder.parts().take(placeholder.parts().count().saturating_sub(1)).collect::<object_store::path::Path>();
        // One level, as a directory listing is: not every object below it.
        let listed = handle
            .block_on(store.list_with_delimiter((!prefix.as_ref().is_empty()).then_some(&prefix)))
            .map_err(|e| format!("{dir}: listing: {e}"))?;
        Ok(listed.objects.into_iter().filter_map(|m| m.location.filename().map(String::from)).collect())
    }

    /// A file to seek in (Parquet is read from its end): the path itself, or a
    /// temporary copy of an object, streamed down and removed when the copy is
    /// dropped.
    pub fn local_file(&mut self, loc: &str) -> Result<(File, Option<TempCopy>), String> {
        if !is_url(loc) {
            return File::open(loc).map(|f| (f, None)).map_err(|e| format!("{loc}: {e}"));
        }
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = std::env::temp_dir().join(format!("dagron-step-csv-{}-{n}-{:016x}.copy", std::process::id(), unique()));
        let copy = TempCopy(tmp.clone());
        let mut src = self.open(loc)?;
        let mut f = File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        io::copy(&mut src, &mut f).map_err(|e| format!("{loc}: copying it down: {e}"))?;
        drop(f);
        let f = File::open(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        Ok((f, Some(copy)))
    }

    /// A small file read whole (a step's saved state), or `None` where there
    /// is none: a path or an object not there. Any other failure is an error,
    /// and so is one past `limit` bytes.
    pub fn read_if_exists(&mut self, loc: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        if is_url(loc) {
            return self.read_url_if_exists(loc, limit);
        }
        match File::open(loc) {
            Ok(f) => read_capped(f, loc, limit).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{loc}: {e}")),
        }
    }

    pub fn create(&mut self, loc: &str) -> Result<Box<dyn Sink>, String> {
        if is_url(loc) {
            return self.create_url(loc);
        }
        let target = PathBuf::from(loc);
        if let Some(dir) = target.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(|e| format!("{loc}: {e}"))?;
        }
        // Beside the target, so the rename stays on one filesystem; named
        // uniquely and created exclusively, so two runs writing one output (in
        // containers both are PID 1) never write into the same temporary file.
        let (tmp, file) = loop {
            let tmp = PathBuf::from(format!("{loc}.tmp.{}.{:016x}", std::process::id(), unique()));
            match std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp) {
                Ok(f) => break (tmp, f),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(format!("{}: {e}", tmp.display())),
            }
        };
        Ok(Box::new(LocalSink { file: Some(BufWriter::with_capacity(1 << 20, file)), tmp, target }))
    }

    /// Run a future on the runtime: for the artifact upload, which shares it.
    #[cfg(feature = "object-store")]
    pub fn handle(&mut self) -> Result<tokio::runtime::Handle, String> {
        Ok(self.runtime()?.handle().clone())
    }

    #[cfg(feature = "object-store")]
    fn runtime(&mut self) -> Result<std::sync::Arc<tokio::runtime::Runtime>, String> {
        if self.rt.is_none() {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|e| format!("starting the I/O runtime: {e}"))?;
            self.rt = Some(std::sync::Arc::new(rt));
        }
        Ok(self.rt.clone().expect("just made"))
    }

    #[cfg(not(feature = "object-store"))]
    fn open_url(&mut self, loc: &str) -> Result<Box<dyn Read + Send>, String> {
        Err(format!("{loc}: this build reads local paths only (build with the `object-store` feature, as the image is)"))
    }

    #[cfg(not(feature = "object-store"))]
    fn read_url_if_exists(&mut self, loc: &str, _limit: usize) -> Result<Option<Vec<u8>>, String> {
        Err(format!("{loc}: this build reads local paths only (build with the `object-store` feature, as the image is)"))
    }

    #[cfg(feature = "object-store")]
    fn read_url_if_exists(&mut self, loc: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let handle = self.handle()?;
        let (store, path) = remote::store_for(loc)?;
        let got = match handle.block_on(store.get(&path)) {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(format!("{loc}: {e}")),
        };
        if got.meta.size > limit {
            return Err(format!("{loc}: past {limit} bytes, the most it may be"));
        }
        let bytes = handle.block_on(got.bytes()).map_err(|e| format!("{loc}: {e}"))?;
        Ok(Some(bytes.to_vec()))
    }

    #[cfg(not(feature = "object-store"))]
    fn create_url(&mut self, loc: &str) -> Result<Box<dyn Sink>, String> {
        Err(format!("{loc}: this build writes local paths only (build with the `object-store` feature, as the image is)"))
    }

    #[cfg(feature = "object-store")]
    fn open_url(&mut self, loc: &str) -> Result<Box<dyn Read + Send>, String> {
        use futures_util::TryStreamExt;
        let rt = self.runtime()?;
        let handle = rt.handle().clone();
        let (store, path) = remote::store_for(loc)?;
        let got = handle.block_on(store.get(&path)).map_err(|e| format!("{loc}: {e}"))?;
        let stream = got.into_stream().map_err(io::Error::other);
        let reader = tokio_util::io::StreamReader::new(stream);
        Ok(Box::new(remote::Held { inner: tokio_util::io::SyncIoBridge::new_with_handle(reader, handle), _rt: rt }))
    }

    #[cfg(feature = "object-store")]
    fn create_url(&mut self, loc: &str) -> Result<Box<dyn Sink>, String> {
        let rt = self.runtime()?;
        let handle = rt.handle().clone();
        let (store, path) = remote::store_for(loc)?;
        let writer = object_store::buffered::BufWriter::new(store, path);
        Ok(Box::new(remote::ObjectSink {
            bridge: Some(tokio_util::io::SyncIoBridge::new_with_handle(writer, handle.clone())),
            handle,
            loc: loc.to_string(),
            _rt: rt,
        }))
    }
}

#[cfg(feature = "object-store")]
mod remote {
    use super::Sink;
    use object_store::path::Path as ObjectPath;
    use object_store::ObjectStore;
    use std::io::{self, Write};
    use std::sync::Arc;

    /// The store and the object a URL names, configured from the environment.
    pub fn store_for(loc: &str) -> Result<(Arc<dyn ObjectStore>, ObjectPath), String> {
        let url = url::Url::parse(loc).map_err(|e| format!("{loc}: not a URL: {e}"))?;
        // An object's key has no fragment: one the parser would drop leaves
        // every name after it at the same key.
        if url.fragment().is_some() {
            return Err(format!("{loc}: a `#` is not part of an object's key; write it %23"));
        }
        let bad = |e: object_store::Error| format!("{loc}: {e}");
        let store: Arc<dyn ObjectStore> = match url.scheme() {
            "s3" | "s3a" => Arc::new(object_store::aws::AmazonS3Builder::from_env().with_url(loc).build().map_err(bad)?),
            "gs" => Arc::new(
                object_store::gcp::GoogleCloudStorageBuilder::from_env().with_url(loc).build().map_err(bad)?,
            ),
            "az" | "adl" | "azure" | "abfs" | "abfss" => Arc::new(
                object_store::azure::MicrosoftAzureBuilder::from_env().with_url(loc).build().map_err(bad)?,
            ),
            "file" => {
                let (store, path) = object_store::parse_url(&url).map_err(bad)?;
                return Ok((Arc::from(store), path));
            }
            other => return Err(format!("{loc}: {other}:// is not a store this step reads (s3, gs, az, file)")),
        };
        let path = ObjectPath::from_url_path(url.path()).map_err(|e| format!("{loc}: {e}"))?;
        if path.as_ref().is_empty() {
            return Err(format!("{loc}: names a bucket, not an object"));
        }
        Ok((store, path))
    }

    /// A reader that keeps the runtime its I/O runs on alive. `inner` is
    /// declared first, so it is dropped before the runtime is.
    pub struct Held<R> {
        pub inner: R,
        pub _rt: Arc<tokio::runtime::Runtime>,
    }

    impl<R: io::Read> io::Read for Held<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.inner.read(buf)
        }
    }

    pub struct ObjectSink {
        /// `None` once committed or aborted.
        pub bridge: Option<tokio_util::io::SyncIoBridge<object_store::buffered::BufWriter>>,
        pub handle: tokio::runtime::Handle,
        pub loc: String,
        /// The runtime `handle` belongs to, kept alive until the upload is
        /// committed or aborted (the last field, so dropped last).
        pub _rt: Arc<tokio::runtime::Runtime>,
    }

    impl ObjectSink {
        fn abort_upload(&mut self) {
            if let Some(bridge) = self.bridge.take() {
                let mut writer = bridge.into_inner();
                if let Err(e) = self.handle.block_on(writer.abort()) {
                    eprintln!("dagron-step-csv: {}: aborting the upload: {e}", self.loc);
                }
            }
        }
    }

    impl Write for ObjectSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.bridge.as_mut().ok_or_else(|| io::Error::other("written after commit"))?.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.bridge.as_mut().map_or(Ok(()), |b| b.flush())
        }
    }

    impl Sink for ObjectSink {
        fn commit(mut self: Box<Self>) -> Result<(), String> {
            // Completing the upload is what makes the object exist. If that
            // fails, its error is the answer: the writer is shut down by then
            // and cannot be aborted (object_store's `BufWriter::abort` panics
            // once shutdown has begun), and whether the store completed it
            // anyway is not known here. Parts a failed completion leaves are
            // the store's to expire (an S3 lifecycle rule for incomplete
            // multipart uploads).
            let mut bridge = self.bridge.take().expect("not yet committed");
            bridge.shutdown().map_err(|e| format!("{}: {e}", self.loc))
        }
        fn abort(mut self: Box<Self>) {
            self.abort_upload();
        }
    }

    impl Drop for ObjectSink {
        fn drop(&mut self) {
            self.abort_upload();
        }
    }
}

/// `r` read whole, refused past `limit` bytes.
fn read_capped(r: impl Read, loc: &str, limit: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    r.take(limit as u64 + 1).read_to_end(&mut out).map_err(|e| format!("{loc}: {e}"))?;
    if out.len() > limit {
        return Err(format!("{loc}: past {limit} bytes, the most it may be"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_small_file_is_read_whole_or_found_missing() {
        let dir = std::env::temp_dir().join(format!("dagron-read-if-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("state.json");
        let loc = f.display().to_string();
        let mut io = Io::default();
        assert_eq!(io.read_if_exists(&loc, 64), Ok(None));
        std::fs::write(&f, b"[1, 2]").unwrap();
        assert_eq!(io.read_if_exists(&loc, 64), Ok(Some(b"[1, 2]".to_vec())));
        assert!(io.read_if_exists(&loc, 3).unwrap_err().contains("past 3 bytes"));
        // A directory where the file would be is no "missing".
        assert!(io.read_if_exists(&dir.display().to_string(), 64).is_err());
        #[cfg(feature = "object-store")]
        {
            let url = format!("file://{loc}");
            assert_eq!(io.read_if_exists(&url, 64), Ok(Some(b"[1, 2]".to_vec())));
            assert_eq!(io.read_if_exists(&format!("file://{}/none.json", dir.display()), 64), Ok(None));
            assert!(io.read_if_exists(&url, 3).unwrap_err().contains("past 3 bytes"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pattern_splits_at_its_last_separator_and_keeps_the_root() {
        assert_eq!(split_last("/x*.csv"), ("/", "x*.csv"));
        assert_eq!(split_last("/data/raw/*.csv"), ("/data/raw", "*.csv"));
        assert_eq!(split_last("part-*.csv"), ("", "part-*.csv"));
        assert_eq!(split_last("s3://b/day/*.csv"), ("s3://b/day", "*.csv"));
    }

    #[test]
    fn one_place_however_it_is_written() {
        let dir = std::env::temp_dir().join(format!("dagron-place-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("out")).unwrap();
        let d = dir.display();
        assert!(same_place(&format!("{d}/o.csv"), &format!("{d}/./o.csv")));
        assert!(same_place(&format!("{d}/o.csv"), &format!("{d}/out/../o.csv")));
        assert!(same_place("o.csv", "./o.csv"), "relative, against the working directory");
        assert!(!same_place(&format!("{d}/o.csv"), &format!("{d}/out/o.csv")));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.join("out"), dir.join("link")).unwrap();
            assert!(same_place(&format!("{d}/out/o.csv"), &format!("{d}/link/o.csv")), "through a symlinked directory");
        }
        assert!(same_place("s3://b/o.csv", "s3://b/o.csv"));
        assert!(!same_place("s3://b/o.csv", "s3://b/x/o.csv"));
        assert!(!same_place("s3://b/o.csv", "o.csv"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn urls_and_paths() {
        for u in ["s3://b/k.csv", "gs://b/k", "az://c/k", "file:///tmp/x.csv"] {
            assert!(is_url(u), "{u}");
        }
        for p in ["/data/in.csv", "in.csv", "./a://b", "C:\\data\\x.csv"] {
            assert!(!is_url(p), "{p}");
        }
    }

    #[test]
    fn a_local_output_appears_only_on_commit_and_never_on_abort() {
        let dir = std::env::temp_dir().join(format!("dagron-step-csv-io-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let target = dir.join("sub/out.csv");
        let mut io = Io::default();
        let mut sink = io.create(target.to_str().unwrap()).unwrap();
        sink.write_all(b"a\n1\n").unwrap();
        assert!(!target.exists(), "nothing at the target before commit");
        sink.commit().unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"a\n1\n");

        let mut sink = io.create(target.to_str().unwrap()).unwrap();
        sink.write_all(b"half").unwrap();
        // Two outputs open on one target at once each get a file of their own.
        let mut other = io.create(target.to_str().unwrap()).unwrap();
        other.write_all(b"other").unwrap();
        assert_eq!(std::fs::read_dir(dir.join("sub")).unwrap().count(), 3, "the output and two temporary files");
        other.abort();
        sink.abort();
        assert_eq!(std::fs::read(&target).unwrap(), b"a\n1\n", "an abort leaves the old output as it was");
        assert_eq!(std::fs::read_dir(dir.join("sub")).unwrap().count(), 1, "and no temporary file");
    }

    /// The steps lean on this: every way out of a write but the commit drops
    /// the sink, and dropped, it is aborted.
    #[test]
    fn a_sink_dropped_uncommitted_is_aborted() {
        let dir = std::env::temp_dir().join(format!("dagron-files-drop-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut io = Io::default();
        let local = dir.join("local/out.csv");
        let mut sink = io.create(local.to_str().unwrap()).unwrap();
        sink.write_all(b"half").unwrap();
        drop(sink);
        assert!(!local.exists(), "nothing at the target");
        assert_eq!(std::fs::read_dir(dir.join("local")).unwrap().count(), 0, "and no temporary file");

        // An object: a multipart upload, its parts staged beside the target by
        // the local object store as a cloud store keeps them, until completed
        // or aborted.
        #[cfg(feature = "object-store")]
        {
            std::fs::create_dir_all(dir.join("object")).unwrap();
            let object = dir.join("object/out.csv");
            let url = format!("file://{}", object.display());
            let mut sink = io.create(&url).unwrap();
            sink.write_all(&vec![b'x'; 12 << 20]).unwrap();
            sink.flush().unwrap();
            assert!(std::fs::read_dir(dir.join("object")).unwrap().count() > 0, "parts staged while it is open");
            drop(sink);
            assert!(!object.exists(), "nothing at the object");
            assert_eq!(std::fs::read_dir(dir.join("object")).unwrap().count(), 0, "and no staged part");

            // A URL with a fragment is refused, not written to the key before it.
            let e = io.create(&format!("file://{}/a#b/out.csv", dir.display())).err().expect("a fragment is refused");
            assert!(e.contains("%23"), "{e}");

            // A commit the store refuses (its place a directory) is an error,
            // not a panic, small (one put) or large (a multipart upload).
            for size in [16, 12 << 20] {
                let taken = dir.join(format!("object/taken-{size}"));
                std::fs::create_dir_all(taken.join("in-the-way")).unwrap();
                let mut sink = io.create(&format!("file://{}", taken.display())).unwrap();
                sink.write_all(&vec![b'x'; size]).unwrap();
                let e = sink.commit().unwrap_err();
                assert!(e.contains(&taken.display().to_string()), "{size}: {e}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
