//! The receipt of a parity check: `receipt: true` in `with:`, or `PARITY_RECEIPT=true`.
//!
//! `dagron-receipt` says what is in one, and writes none that would not check. The rest is
//! here: what the host adds, where it is kept, and what signs it.
//!
//! It is kept with the run's artifacts under the task's name, as `parity.json` is, and
//! never beside the other checks' in `$DAGRON_ARTIFACTS` itself. It is asked for because
//! something will rest on it, so **a check that cannot keep it does not succeed**: with no
//! place for it, or a key that does not sign, nothing is compared; and two relations shown
//! equal end the task with 1 where it could not be kept. Shown different, they still are.

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use dagron_bisect::{Options, Tally};
use dagron_receipt::sign::{sign, SigningKey};
use dagron_receipt::{sha256, Column, Comparison, Recorder, Table};
use dagron_step_sql::parity::{from, Fingerprint, Pair, Side, ALIAS};
use dagron_step_sql::{Engine, Settings};
use serde_json::{json, Value};

use crate::parity_driver::{api, env, folder_of, put, warn};
use crate::stop;

const RECEIPT: &str = "receipt.json";
const SIGNATURE: &str = "receipt.sig.json";
const KEY: &str = "PARITY_RECEIPT_PRIVATE_KEY";
/// What stands in the place of one that is not there.
const NONE: &str = "the comparison is running, or it ended with no receipt: the task's log says why";

/// Where the run keeps this task's files.
pub enum Place {
    /// The run's artifact API, as [`api`] gives it.
    Api([String; 3]),
    Folder(PathBuf),
}

/// A receipt that was asked for.
pub struct Asked {
    place: Place,
    key: Option<SigningKey>,
    started: String,
}

/// Whether the settings ask for a receipt, before anything has said that they are good ones.
fn wanted() -> bool {
    let with = env("DAGRON_STEP_WITH").map(|with| serde_json::from_str::<Value>(&with).unwrap_or_default());
    let asked = match with {
        Some(with) => with.get("receipt").cloned().unwrap_or_default(),
        None => env("PARITY_RECEIPT").into(),
    };
    !matches!(&asked, Value::Null | Value::Bool(false)) && !asked.as_str().is_some_and(|v| matches!(v.trim(), "" | "false"))
}

/// Take away what an earlier attempt left. This comes first of all, or an attempt that ends at
/// its settings or its key would have the evidence of another's verdict beside it. Where a
/// receipt is wanted, this is its place, which has been seen to take one: that is found out
/// before an hour of comparing.
pub async fn forget_older() -> Result<Option<Place>> {
    if !wanted() {
        // A folder that is no task's is somebody's, whose `receipt.json` can be another thing. And
        // the API has no delete, so there this would make one for every check.
        if let (Some(_), Ok(place @ Place::Folder(_))) = (env("DAGRON_TASK"), Place::find()) {
            if let Err(e) = place.clear().await {
                warn(format!("an earlier attempt's {RECEIPT} may still be there: {e:#}"));
            }
        }
        return Ok(None);
    }
    let place = Place::find()?;
    let ready = async {
        place.clear().await?;
        match &place {
            Place::Folder(_) => {
                place.write(vec![(RECEIPT, Vec::new())]).await?;
                place.clear().await
            }
            // It has just been sent something.
            Place::Api(_) => Ok(()),
        }
    };
    ready.await.context("a receipt is asked for, and it cannot be kept, so nothing is compared")?;
    Ok(Some(place))
}

/// The receipt that the settings ask for, if they do. `place` is what [`forget_older`] gave.
pub fn asked(get: &impl Fn(&str) -> Option<String>, place: Result<Option<Place>>) -> Result<Option<Asked>> {
    let key = std::env::var_os(KEY);
    match get("PARITY_RECEIPT").unwrap_or_default().trim() {
        "true" => {}
        "false" => return Ok(None),
        "" => {
            if key.is_some() {
                warn(format!("{KEY} is set, and no receipt is asked for (`receipt: true`)"));
            }
            return Ok(None);
        }
        other => anyhow::bail!("PARITY_RECEIPT is true or false, got '{other}'"),
    }
    // Set to nothing, it is a secret that did not arrive, and no receipt goes unsigned for that.
    let key = match key {
        None => None,
        Some(pem) => Some(SigningKey::from_pem(&pem.to_string_lossy()).with_context(|| format!("reading {KEY}"))?),
    };
    let place = match (place, stop::stopping()) {
        (Err(_), Some(signal)) => return Err(stop::stopped(signal, "nothing had been compared")),
        (place, _) => place?.context("a receipt is asked for in a way that was not seen at first")?,
    };
    Ok(Some(Asked { place, key, started: now() }))
}

impl Place {
    fn find() -> Result<Place> {
        const NOWHERE: &str = "a receipt is asked for, and there is nowhere to keep it, so nothing is compared";
        const HOW: &str =
            "A task in a container keeps it with `artifact_api: true`, on an engine that has a DAGRON_ARTIFACT_API_URL";
        if let Some(api) = api() {
            return Ok(Place::Api(api));
        }
        let Some(dir) = env("DAGRON_ARTIFACTS").map(PathBuf::from) else {
            anyhow::bail!("{NOWHERE}: the engine gave the task no artifact store. {HOW}. By hand, set DAGRON_ARTIFACTS to a folder")
        };
        // As for the report: one that is not here is on the engine's side of a container.
        anyhow::ensure!(dir.is_dir(), "{NOWHERE}: DAGRON_ARTIFACTS is {}, and there is no such folder here. {HOW}", dir.display());
        Ok(Place::Folder(match env("DAGRON_TASK") {
            Some(task) => dir.join(folder_of(&task)),
            None => dir,
        }))
    }

    /// Leave neither file. The API has no delete, so there each says that there is none.
    async fn clear(&self) -> Result<()> {
        match self {
            Place::Api(api) => {
                let none = json!({ "receipt": null, "reason": NONE }).to_string().into_bytes();
                let names = std::iter::once(RECEIPT).chain(std::env::var_os(KEY).map(|_| SIGNATURE));
                futures_util::future::try_join_all(names.map(|name| put(api, name, none.clone()))).await?;
            }
            Place::Folder(dir) => {
                for path in [RECEIPT, SIGNATURE].iter().flat_map(|name| [dir.join(name), part(dir, name)]) {
                    match std::fs::remove_file(&path) {
                        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e).context(path.display().to_string()),
                        _ => {}
                    }
                }
            }
        }
        Ok(())
    }

    /// Put these there, in this order. A file in a folder is whole or is not there.
    async fn write(&self, files: Vec<(&str, Vec<u8>)>) -> Result<()> {
        match self {
            Place::Api(api) => {
                for (name, body) in files {
                    put(api, name, body).await?;
                }
            }
            Place::Folder(dir) => {
                std::fs::create_dir_all(dir).with_context(|| dir.display().to_string())?;
                for (name, body) in &files {
                    std::fs::write(part(dir, name), body).with_context(|| dir.join(name).display().to_string())?;
                }
                for (name, _) in &files {
                    std::fs::rename(part(dir, name), dir.join(name)).with_context(|| dir.join(name).display().to_string())?;
                }
            }
        }
        Ok(())
    }

    /// [`Self::write`] them all or, as far as that can be, leave none: a signature alone would
    /// say what no receipt here shows, and a part of one takes the room that the report needs.
    async fn keep(&self, files: Vec<(&str, Vec<u8>)>) -> Result<()> {
        let kept = self.write(files).await;
        if kept.is_err() {
            if let Err(e) = self.clear().await {
                warn(format!("a part of what was to be kept may be there: {e:#}"));
            }
        }
        kept
    }
}

/// The name of a file while it is being written.
fn part(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!(".{name}.part"))
}

/// Why there is nothing to check in one of these files, if it is what [`Place::clear`] left.
pub fn none_there(files: &[OsString]) -> Option<String> {
    let is_none = |file: &&OsString| {
        let said: Option<Value> = std::fs::read(file).ok().and_then(|text| serde_json::from_slice(&text).ok());
        said.is_some_and(|said| said.get("receipt").is_some_and(Value::is_null))
    };
    files.iter().take(2).find(is_none).map(|file| format!("{} has none in it: {NONE}", Path::new(file).display()))
}

impl Asked {
    /// Begin it: two sides, each with the schema that its columns were found in and what its
    /// store says its version is, the columns as they are compared, and those that are not.
    pub fn of(
        self,
        sides: [(&Settings, &Side, Found); 2],
        (key, pairs, left_out, float_digits): (&[String], &[Pair], &[String], u32),
        options: Options,
    ) -> Receipt {
        let [source, target] = sides.map(|(conn, side, found)| {
            let mut table = Table::new(&format!("{:?}", side.engine).to_ascii_lowercase(), &from(side), ALIAS);
            table.version = found.version;
            table.predicate = side.predicate.clone();
            table.columns_of = side.columns_of.clone();
            // Which table a name with no schema is, the session says and nothing else here does.
            let schema = found.schema.filter(|_| side.schema.is_none());
            table.store = store(side.engine, &conn.dsn, schema.as_deref());
            if let Some(schema) = schema {
                table.columns_of = table.columns_of.map(|name| format!("{schema}.{name}"));
            }
            table
        });
        let column = |c: &dagron_step_sql::parity::Column| Column::new(&c.name, &c.data_type, c.family);
        let columns = pairs.iter().map(|p| (column(&p.source), column(&p.target))).collect();
        let tool = dagron_logging::version_line("dagron-step-sql");
        let mut comparison = Comparison::new(&tool, &self.started, source, target, columns);
        (comparison.job.run, comparison.job.task) = (env("DAGRON_RUN_ID"), env("DAGRON_TASK"));
        comparison.job.attempt = attempt();
        comparison.float_digits = float_digits;
        comparison.key = key.to_vec();
        comparison.left_out = left_out.to_vec();
        comparison.options = options;
        Receipt { recorder: Recorder::new(comparison.clone()), comparison, place: self.place, key: self.key }
    }
}

/// What a side's store said of it, apart from its columns.
pub struct Found {
    pub schema: Option<String>,
    pub version: Option<String>,
}

/// A receipt being written.
pub struct Receipt {
    pub recorder: Recorder,
    comparison: Comparison,
    place: Place,
    key: Option<SigningKey>,
}

impl Receipt {
    /// The two queries of a comparison with no key, source first.
    pub fn tallies(&self) -> Result<(String, String)> {
        Ok(self.comparison.tallies()?)
    }

    /// Record what they gave.
    pub fn tally(&mut self, sql: (&str, &str), (s, t): (&Fingerprint, &Fingerprint)) -> Result<()> {
        let tally = |f: &Fingerprint| -> Result<Tally> {
            Ok(Tally { rows: f.row_count.parse()?, sum: f.checksum.parse()? })
        };
        self.recorder.tally((sql.0, tally(s)?), (sql.1, tally(t)?));
        Ok(())
    }

    /// Finish it, sign it and keep it: what `parity.json` says of it.
    pub async fn keep(self) -> Result<Value> {
        let receipt = self.recorder.finish(&now())?;
        let mut kept = json!({ "name": RECEIPT, "sha256": sha256(&receipt) });
        let signature = self.key.as_ref().map(|key| sign(&receipt, RECEIPT, key)).transpose()?;
        let mut files = vec![(RECEIPT, receipt)];
        if let (Some(key), Some(signature)) = (&self.key, signature) {
            files.push((SIGNATURE, signature));
            kept["signature"] = SIGNATURE.into();
            kept["signed_by"] = key.public().id().into();
        }
        self.place.keep(files).await?;
        Ok(kept)
    }
}

/// The time, in RFC 3339.
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Which attempt of the task this is: the last part of its idempotency key.
fn attempt() -> Option<String> {
    env("DAGRON_IDEMPOTENCY_KEY")?.rsplit_once(':').map(|(_, attempt)| attempt.to_string())
}

/// Which database a side is: where its DSN leads, and not who goes there. `looked_in` is the
/// schema that a name without one was found in.
fn store(engine: Engine, dsn: &str, looked_in: Option<&str>) -> Option<String> {
    let (mut said, mut schema) = match engine {
        Engine::Snowflake | Engine::BigQuery | Engine::Databricks => statement_api(dsn)?,
        // What another wire's driver makes of a DSN is not known here, and no guess is written down.
        _ => (postgres(dsn).unwrap_or_default(), None),
    };
    schema = schema.or_else(|| looked_in.map(str::to_string));
    if let Some(schema) = schema {
        said.push_str(&format!(" schema={schema}"));
    }
    Some(said.trim_start().to_string()).filter(|said| !said.is_empty())
}

/// A statement API's host, where a relation with a short name is looked for, and its schema. Its
/// DSN has been read by then, and takes no name twice and none that it does not know.
fn statement_api(dsn: &str) -> Option<(String, Option<String>)> {
    let url = reqwest::Url::parse(dsn.trim()).ok()?;
    let says = |name: &str| url.query_pairs().find(|(k, _)| k == name).map(|(_, v)| v.trim().to_string());
    let mut said = url.host_str()?.to_string();
    if let Some(port) = url.port() {
        said.push_str(&format!(":{port}"));
    }
    for name in ["project", "dataset", "database", "catalog"] {
        if let Some(value) = says(name) {
            said.push_str(&format!(" {name}={value}"));
        }
    }
    Some((said, says("schema")))
}

/// The host, or a Unix socket's folder, and the database that the driver connects to. The driver
/// is asked: which of `host`, `hostaddr` and `dbname` wins, how often each may stand, what it
/// passes over (a `schema`) and what it takes from `PGHOST` are its own rules.
#[cfg(feature = "postgres")]
fn postgres(dsn: &str) -> Option<String> {
    let dsn = crate::socket_user_in_query(dsn).unwrap_or_else(|| dsn.to_string());
    let to: sqlx::postgres::PgConnectOptions = dsn.parse().ok()?;
    let mut said = match to.get_socket() {
        Some(folder) => folder.display().to_string(),
        None => to.get_host().to_string(),
    };
    if to.get_port() != 5432 {
        said.push_str(&format!(":{}", to.get_port()));
    }
    if let Some(database) = to.get_database() {
        said.push_str(&format!("/{database}"));
    }
    Some(said)
}

#[cfg(not(feature = "postgres"))]
fn postgres(_: &str) -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_api_is_its_host_and_where_a_short_name_is_looked_for() {
        for (engine, dsn, looked_in, is) in [
            (
                Engine::Snowflake,
                "https://acme.snowflakecomputing.com/?warehouse=CHECK&database=ANALYTICS&schema=MARTS&role=READER",
                Some("MARTS"),
                "acme.snowflakecomputing.com database=ANALYTICS schema=MARTS",
            ),
            (
                Engine::BigQuery,
                "https://bigquery.googleapis.com/?project=acme&dataset=marts&location=EU",
                None,
                "bigquery.googleapis.com project=acme dataset=marts",
            ),
            (
                Engine::Databricks,
                "https://dbc-1.cloud.databricks.com/?warehouse_id=1&catalog=main",
                Some("default"),
                "dbc-1.cloud.databricks.com catalog=main schema=default",
            ),
        ] {
            assert_eq!(store(engine, dsn, looked_in).as_deref(), Some(is), "{dsn}");
        }
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn a_store_is_where_the_driver_goes_and_not_who_goes_there() {
        for (dsn, is) in [
            ("postgresql://etl@old-db/shop?sslmode=require", "old-db/shop"),
            ("postgres://etl@old-db:5433/shop", "old-db:5433/shop"),
            ("postgresql:///shop?host=/var/run/postgresql&user=etl", "/var/run/postgresql/shop"),
            ("postgresql://etl@/shop?host=/var/run/postgresql", "/var/run/postgresql/shop"),
            ("postgresql://etl@pooler/ignored?dbname=shop&port=6432", "pooler:6432/shop"),
            // The last of each, whichever name the host goes by.
            ("postgresql://etl@db/a?host=x&host=y&dbname=b&dbname=shop", "y/shop"),
            ("postgresql://etl@db/shop?hostaddr=10.0.0.1", "10.0.0.1/shop"),
            // The driver passes these over, so neither says which table was read.
            ("postgresql://etl@db/shop?schema=old&database=other&catalog=c&project=p&dataset=d", "db/shop"),
        ] {
            assert_eq!(store(Engine::Postgres, dsn, None).as_deref(), Some(is), "{dsn}");
            let with = store(Engine::Redshift, dsn, Some("sales")).unwrap();
            assert_eq!(with, format!("{is} schema=sales"), "{dsn}");
        }
        assert_eq!(store(Engine::Postgres, "not a url", None), None);
        assert_eq!(store(Engine::Postgres, "not a url", Some("sales")).as_deref(), Some("schema=sales"));
    }
}
