//! Ready tasks of a runner class nothing serves (`DAGRON_UNSERVED_SECS`).
//!
//! A task whose `runner_class` no engine claims and no runner is labelled
//! with waits `ready` with no error: an engine with `RUNNER_CLASSES` set
//! passes it by, and so does every runner. With `DAGRON_UNSERVED_SECS` set,
//! the leader of a resident daemon fails such a task, as `config` and not
//! retried, once its class has had nothing serving it for that long and the
//! task itself has been ready that long.
//!
//! A class is served while one of these is so:
//! - an engine is up (a live `engine_presence` row) whose `RUNNER_CLASSES`
//!   is unset, or lists it;
//! - a runner session is live (its lease not lapsed, not draining, its
//!   runner not revoked) and labelled with it;
//! - a runner or an autoscaler asked `GET /runner/v1/queue` for it within
//!   the bound (`runner_class_asks`): a pool scaled to zero boots its runners
//!   with no session open yet.
//!
//! Busy is not unserved: a served class is never failed, however long its
//! tasks wait. The clock that measures how long a class has gone unserved is
//! the leader's, in memory ([`Clocks`]): it starts again on a leader change,
//! which errs toward waiting.
//!
//! On SQLite, one engine and no runners, the served classes are the
//! engine's own `RUNNER_CLASSES`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// The setting.
pub const ENV: &str = "DAGRON_UNSERVED_SECS";

/// Longest bound taken: 30 days. A longer one is a typo, not a policy.
pub const MAX_SECS: u64 = 30 * 24 * 3600;

/// The part of [`reason`]'s text that does not change: what a client or a
/// test matches in the failure.
pub const REASON_MARK: &str = "no engine or runner serves its runner_class";

/// `DAGRON_UNSERVED_SECS` as set. Unset, or blank: 0, which is off.
/// Otherwise a whole number of seconds, 0 to [`MAX_SECS`]. Anything else is an
/// error that names the value; the engine refuses to start on it.
pub fn parse_secs(raw: Option<&str>) -> Result<u64, String> {
    let Some(raw) = raw else { return Ok(0) };
    let value = raw.trim();
    if value.is_empty() {
        return Ok(0);
    }
    match value.parse::<u64>() {
        Ok(secs) if secs <= MAX_SECS => Ok(secs),
        Ok(_) => Err(format!(
            "`{value}` is longer than {MAX_SECS} s (30 days); 0 turns the check off"
        )),
        Err(_) => Err(format!(
            "`{value}` is not a whole number of seconds (0 to {MAX_SECS}; 0 turns the check off)"
        )),
    }
}

/// How often the leader checks: a quarter of the bound, between 1 s and
/// 60 s.
pub fn check_interval(bound_secs: u64) -> Duration {
    Duration::from_secs((bound_secs / 4).clamp(1, 60))
}

/// What the served set is read from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServedInputs {
    /// The `RUNNER_CLASSES` of each live engine, empty for every class. On
    /// SQLite: this engine's own.
    pub engines: Vec<Vec<String>>,
    /// Whether the engine that reads is among the live ones: its own row is
    /// live. Always so on SQLite.
    pub own_live: bool,
    /// The labels of the live runner sessions (lease not lapsed, not
    /// draining, runner not revoked).
    pub session_labels: Vec<String>,
    /// The classes a runner or a scaler asked `GET /runner/v1/queue` for
    /// within the window.
    pub asked: Vec<String>,
}

/// The runner classes something serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Served {
    /// An engine with no `RUNNER_CLASSES` is up: it claims every class.
    Every,
    /// These classes, and no other.
    Classes(BTreeSet<String>),
}

impl Served {
    /// Whether `class` is served.
    pub fn serves(&self, class: &str) -> bool {
        match self {
            Served::Every => true,
            Served::Classes(classes) => classes.contains(class),
        }
    }
}

/// The served set: every class where an engine has no classes; else the
/// union of the engines' classes, the session labels and the classes asked
/// for.
pub fn served(inputs: &ServedInputs) -> Served {
    if inputs.engines.iter().any(|classes| classes.is_empty()) {
        return Served::Every;
    }
    let classes = inputs
        .engines
        .iter()
        .flatten()
        .chain(&inputs.session_labels)
        .chain(&inputs.asked)
        .cloned()
        .collect();
    Served::Classes(classes)
}

/// The leader's unserved-since clock, a class at a time, on a monotonic
/// clock.
#[derive(Debug, Default)]
pub struct Clocks {
    since: BTreeMap<String, Instant>,
}

impl Clocks {
    /// Look at the classes with ready tasks now (`waiting`). A class served,
    /// or with no ready task, has its clock dropped; one unserved starts its
    /// clock at `now` where it has none. Returns the classes whose clock is
    /// `bound` old or older, in order.
    pub fn observe(
        &mut self,
        now: Instant,
        waiting: &[String],
        served: &Served,
        bound: Duration,
    ) -> Vec<String> {
        let unserved: BTreeSet<&String> = waiting.iter().filter(|c| !served.serves(c)).collect();
        self.since.retain(|class, _| unserved.contains(class));
        for class in unserved {
            self.since.entry(class.clone()).or_insert(now);
        }
        self.since
            .iter()
            .filter(|(_, since)| now.saturating_duration_since(**since) >= bound)
            .map(|(class, _)| class.clone())
            .collect()
    }

    /// Forget every clock: on a leader change, a read that failed, or this
    /// engine's own row not live.
    pub fn reset(&mut self) {
        self.since.clear();
    }

    /// Forget `class`'s clock: it must be seen unserved for the whole bound
    /// again before its tasks fail. For a class the write found served.
    pub fn forget(&mut self, class: &str) {
        self.since.remove(class);
    }

    /// When `class` was first seen unserved, where it is.
    pub fn since(&self, class: &str) -> Option<Instant> {
        self.since.get(class).copied()
    }
}

/// The failed task's output and `fault_detail`.
pub fn reason(class: &str, bound_secs: u64) -> String {
    format!(
        "{REASON_MARK} `{class}`: none has for {bound_secs} s ({ENV}), and the task \
         was ready that long; not retried. Start an engine whose RUNNER_CLASSES includes `{class}` \
         (or is unset), or a runner labelled `{class}`; if `{class}` is a typo, fix the task's \
         runner_class; or drop runner_class so the task runs in `default`"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn classes(v: &[&str]) -> Served {
        Served::Classes(v.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn parse_secs_takes_unset_zero_and_seconds_and_refuses_nonsense() {
        assert_eq!(parse_secs(None), Ok(0));
        assert_eq!(parse_secs(Some("")), Ok(0));
        assert_eq!(parse_secs(Some(" ")), Ok(0));
        assert_eq!(parse_secs(Some("0")), Ok(0));
        assert_eq!(parse_secs(Some(" 900 ")), Ok(900));
        assert_eq!(parse_secs(Some(&MAX_SECS.to_string())), Ok(MAX_SECS));
        let too_long = (MAX_SECS + 1).to_string();
        for bad in ["-1", "abc", "1.5", "15m", too_long.as_str()] {
            let err = parse_secs(Some(bad)).expect_err(bad);
            assert!(err.contains(bad), "{err}");
        }
    }

    #[test]
    fn the_check_runs_a_quarter_of_the_bound_at_most_a_minute_apart() {
        assert_eq!(check_interval(900), Duration::from_secs(60));
        assert_eq!(check_interval(8), Duration::from_secs(2));
        assert_eq!(check_interval(2), Duration::from_secs(1));
        assert_eq!(check_interval(1), Duration::from_secs(1));
    }

    #[test]
    fn an_engine_with_no_classes_serves_every_class() {
        let inputs = ServedInputs { engines: vec![strings(&["gpu"]), vec![]], ..Default::default() };
        assert_eq!(served(&inputs), Served::Every);
        assert!(served(&inputs).serves("anything"));
    }

    #[test]
    fn an_engine_serves_its_listed_classes_only() {
        let s = served(&ServedInputs { engines: vec![strings(&["gpu"])], ..Default::default() });
        assert!(s.serves("gpu"));
        assert!(!s.serves("cpu"));
    }

    #[test]
    fn a_live_session_serves_its_labels() {
        let s = served(&ServedInputs { session_labels: strings(&["tpu", "arm"]), ..Default::default() });
        assert!(s.serves("tpu") && s.serves("arm"));
        assert!(!s.serves("gpu"));
    }

    #[test]
    fn a_queue_ask_serves_its_class() {
        let s = served(&ServedInputs { asked: strings(&["tpu"]), ..Default::default() });
        assert!(s.serves("tpu"));
        assert!(!s.serves("gpu"));
    }

    #[test]
    fn nothing_live_serves_nothing() {
        assert_eq!(served(&ServedInputs::default()), classes(&[]));
    }

    #[test]
    fn a_class_unserved_for_the_bound_is_due() {
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let mut clocks = Clocks::default();
        let waiting = strings(&["tpu"]);
        let none = classes(&[]);
        assert!(clocks.observe(t0, &waiting, &none, bound).is_empty());
        assert!(clocks.observe(t0 + Duration::from_secs(9), &waiting, &none, bound).is_empty());
        assert_eq!(clocks.observe(t0 + Duration::from_secs(10), &waiting, &none, bound), ["tpu"]);
        assert_eq!(clocks.since("tpu"), Some(t0), "the clock is kept from when it started");
    }

    #[test]
    fn a_served_class_is_never_due_however_long_it_waits() {
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let mut clocks = Clocks::default();
        let waiting = strings(&["gpu"]);
        let gpu = classes(&["gpu"]);
        assert!(clocks.observe(t0, &waiting, &gpu, bound).is_empty());
        assert!(clocks.observe(t0 + Duration::from_secs(36_000), &waiting, &gpu, bound).is_empty());
        assert_eq!(clocks.since("gpu"), None, "busy is not unserved");
    }

    #[test]
    fn serving_again_restarts_the_clock() {
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let at = |s| t0 + Duration::from_secs(s);
        let mut clocks = Clocks::default();
        let waiting = strings(&["tpu"]);
        let (none, tpu) = (classes(&[]), classes(&["tpu"]));
        assert!(clocks.observe(at(0), &waiting, &none, bound).is_empty());
        assert!(clocks.observe(at(9), &waiting, &tpu, bound).is_empty());
        assert!(clocks.observe(at(10), &waiting, &none, bound).is_empty());
        assert!(clocks.observe(at(19), &waiting, &none, bound).is_empty());
        assert_eq!(clocks.observe(at(20), &waiting, &none, bound), ["tpu"]);
    }

    #[test]
    fn a_class_with_no_ready_task_drops_its_clock() {
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let mut clocks = Clocks::default();
        let none = classes(&[]);
        clocks.observe(t0, &strings(&["tpu", "arm"]), &none, bound);
        assert!(clocks.since("tpu").is_some());
        let due = clocks.observe(t0 + Duration::from_secs(5), &strings(&["arm"]), &none, bound);
        assert!(due.is_empty());
        assert_eq!(clocks.since("tpu"), None);
        assert_eq!(clocks.since("arm"), Some(t0));
    }

    #[test]
    fn forget_restarts_one_clock() {
        let mut clocks = Clocks::default();
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let waiting = strings(&["tpu", "arm"]);
        clocks.observe(t0, &waiting, &classes(&[]), bound);
        clocks.forget("tpu");
        assert!(clocks.since("tpu").is_none());
        let due = clocks.observe(t0 + Duration::from_secs(10), &waiting, &classes(&[]), bound);
        assert_eq!(due, ["arm"], "tpu's clock starts again");
        assert!(clocks.since("tpu").is_some());
    }

    #[test]
    fn reset_forgets_every_clock() {
        let (t0, bound) = (Instant::now(), Duration::from_secs(10));
        let mut clocks = Clocks::default();
        let waiting = strings(&["tpu", "arm"]);
        let none = classes(&[]);
        clocks.observe(t0, &waiting, &none, bound);
        clocks.reset();
        assert_eq!((clocks.since("tpu"), clocks.since("arm")), (None, None));
        assert!(clocks.observe(t0 + Duration::from_secs(10), &waiting, &none, bound).is_empty(), "starts again");
    }

    #[test]
    fn the_reason_names_the_class_and_what_to_do() {
        let why = reason("tpu", 900);
        for part in [REASON_MARK, "`tpu`", "RUNNER_CLASSES", "runner", "typo", "drop runner_class", ENV, "900 s"] {
            assert!(why.contains(part), "{part}: {why}");
        }
    }
}
