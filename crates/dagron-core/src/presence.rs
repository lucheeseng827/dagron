//! The engines that are up, as each says it is (`engine_presence`, Postgres).
//!
//! An engine writes its row on its reconcile tick, every [`HEARTBEAT`], live
//! for [`lifetime_secs`] from it, and lapses it as it stops; a lapsed row is
//! kept for an hour. dagron-api reads the rows to refuse, at submit, a run
//! that is not trusted where engines are up, none of them runs such work, and
//! none that does has been up within the hour ([`submit_refusal`]): restarting
//! the only engine with a floor does not refuse such runs while it is down.
//! An engine from before this writes no row; with no row live a run is taken
//! as it always was, and the failure at dispatch stays the backstop.
//!
//! SQLite keeps no rows: it is one engine, and has no runners.

use std::time::Duration;

use crate::confine::{confined, ENV_FLOOR};

/// How often an engine says it is up.
pub const HEARTBEAT: Duration = Duration::from_secs(15);

/// How long a row is live from a heartbeat: 60 s, or [`HEARTBEAT`] and four
/// of the engine's poll intervals where that is longer (a tick may come only
/// that often).
pub fn lifetime_secs(poll_interval: Duration) -> u64 {
    let poll = poll_interval.as_secs() + u64::from(poll_interval.subsec_nanos() > 0);
    60u64.max(HEARTBEAT.as_secs() + 4 * poll)
}

/// What an engine says of itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advert {
    /// The engine's id, as it claims work (`WORKER_ID`).
    pub holder: String,
    /// `EXECUTOR` as the engine took it.
    pub executor: String,
    /// Whether it runs work that is not trusted: DAGRON_UNTRUSTED_ISOLATION_FLOOR
    /// is set, and its executor can hold it.
    pub confines: bool,
    /// Its `RUNNER_CLASSES`: empty where it claims tasks of every class.
    pub runner_classes: Vec<String>,
    /// Its release.
    pub version: String,
}

/// A live row of `engine_presence`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnginePresence {
    pub holder: String,
    pub executor: String,
    pub confines: bool,
    pub runner_classes: Vec<String>,
    pub version: String,
    /// Its first heartbeat since it last started (rfc3339, the database's clock).
    pub started_at: String,
    /// Its last heartbeat.
    pub seen_at: String,
    /// When the row stops being live where no heartbeat comes.
    pub expires_at: String,
}

impl EnginePresence {
    /// Whether it claims tasks of `class`: an engine with no RUNNER_CLASSES
    /// claims every class.
    pub fn serves(&self, class: &str) -> bool {
        self.runner_classes.is_empty() || self.runner_classes.iter().any(|c| c == class)
    }
}

/// The part of [`submit_refusal`]'s text that does not change: what a client
/// (dagron-ci) matches to tell this refusal from a failure worth retrying.
pub const REFUSAL_MARK: &str = "no engine of this installation runs work that is not trusted";

/// Why a run of trust class `trust` is refused at submit, where it is: it is
/// confined, at least one engine is up, none of those up runs such work, and
/// none that does has been up within the hour (`confined_lately`: an engine
/// with a floor that is restarting, or was stopped a moment ago, keeps such
/// runs taken). With none up (an engine from before this, or none started
/// yet) it is taken, and the failure at dispatch stays the backstop.
pub fn submit_refusal(
    trust: &str,
    live: &[EnginePresence],
    confined_lately: bool,
) -> Option<String> {
    if !confined(trust) || live.is_empty() || confined_lately || live.iter().any(|e| e.confines) {
        return None;
    }
    let n = live.len();
    Some(format!(
        "this run is {trust}, and {REFUSAL_MARK}: \
         none of the {n} engine(s) up has {ENV_FLOOR} set, and none that has it has been up \
         within the last hour, so each of its tasks would fail as it is dispatched. Set {ENV_FLOOR} on an engine that can hold such work: on Docker, with \
         DAGRON_DOCKER_NETWORK naming the network its containers are made on; on Kubernetes, \
         with a floor that says what a pod may reach (network=none, or network=allow:<name>). \
         An engine with EXECUTOR=local runs none, and neither does a remote runner"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine(holder: &str, confines: bool) -> EnginePresence {
        EnginePresence {
            holder: holder.into(),
            executor: "docker".into(),
            confines,
            runner_classes: Vec::new(),
            version: "0.13.0".into(),
            started_at: "2026-01-01T00:00:00+00:00".into(),
            seen_at: "2026-01-01T00:00:00+00:00".into(),
            expires_at: "2026-01-01T00:01:00+00:00".into(),
        }
    }

    #[test]
    fn a_trusted_run_is_never_refused() {
        assert_eq!(submit_refusal("trusted", &[engine("e1", false)], false), None);
        assert_eq!(submit_refusal("trusted", &[], false), None);
    }

    #[test]
    fn no_engine_up_takes_it_as_before() {
        assert_eq!(submit_refusal("untrusted", &[], false), None);
        assert_eq!(submit_refusal("agent", &[], false), None);
    }

    #[test]
    fn one_engine_that_confines_takes_it() {
        let live = [engine("e1", false), engine("e2", true)];
        assert_eq!(submit_refusal("untrusted", &live, false), None);
        assert_eq!(submit_refusal("agent", &live, false), None);
    }

    #[test]
    fn engines_up_none_confining_refuse_and_say_what_to_set() {
        let live = [engine("e1", false), engine("e2", false)];
        for class in ["untrusted", "agent"] {
            let why = submit_refusal(class, &live, false).expect("refused");
            for want in [
                class,
                REFUSAL_MARK,
                "DAGRON_UNTRUSTED_ISOLATION_FLOOR",
                "DAGRON_DOCKER_NETWORK",
                "network=none",
                "EXECUTOR=local",
                "none of the 2 engine(s) up",
            ] {
                assert!(why.contains(want), "{want:?} not in {why}");
            }
        }
    }

    /// The only engine with a floor is restarting: its row has lapsed, and
    /// the others up have none. Such runs are taken, as they were before.
    #[test]
    fn an_engine_that_confines_seen_lately_takes_it() {
        let live = [engine("e1", false), engine("e2", false)];
        assert_eq!(submit_refusal("untrusted", &live, true), None);
        assert_eq!(submit_refusal("agent", &live, true), None);
    }

    #[test]
    fn an_engine_serves_its_classes_or_every_class() {
        let every = engine("e1", false);
        assert!(every.serves("x"));
        let gpu = EnginePresence { runner_classes: vec!["gpu".into()], ..engine("e2", true) };
        assert!(gpu.serves("gpu"));
        assert!(!gpu.serves("cpu"));
    }

    #[test]
    fn the_lifetime_outlasts_a_tick() {
        assert_eq!(lifetime_secs(Duration::from_millis(500)), 60);
        assert_eq!(lifetime_secs(Duration::from_secs(30)), 135);
        assert_eq!(lifetime_secs(Duration::from_millis(10_500)), 60);
        assert_eq!(lifetime_secs(Duration::from_millis(11_500)), 63);
    }
}
