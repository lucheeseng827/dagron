//! Self-fencing: work whose lease this process cannot renew is stopped
//! before the lease can lapse and the task be handed to someone else.
//!
//! A lease says who holds a task until when. Its holder renews it while the
//! work runs; a holder that cannot reach whoever keeps the lease (a network
//! partition, a database failover) used to keep the work running and wait,
//! while the lease lapsed on the other side and another holder was given
//! the task. For as long as the partition lasted, the task ran twice.
//!
//! With the fence on, the holder counts from the moment it sent the last
//! renewal that was answered. Half a lease later, with nothing answered
//! since, it gives the work up: it stops it within a budget that leaves it
//! gone before the lease can lapse on the other side, and says nothing of
//! it afterwards. The task is handed on by the lease's own sweep, once.
//!
//! The clock starts at the *send* of a renewal, not at its answer: the
//! other side stamped the new expiry somewhere between the two, so the send
//! is the earliest it can be, and counting from it is on the safe side.
//!
//! There are two switches, read alike ([`switch`]): the runner's,
//! [`ENV_SELF_FENCE`], on by default ([`enabled`]); and the engine's,
//! [`ENV_ENGINE_SELF_FENCE`], off by default ([`engine_enabled`]; see
//! there for why). Off, the lease is
//! renewed exactly as before: a failed renewal never stops the work.

use std::time::Duration;

use tokio::time::Instant;

/// The runner's switch: whether a dagron-runner fences the work of a
/// session it cannot renew. On unless set to an off value.
pub const ENV_SELF_FENCE: &str = "DAGRON_RUNNER_SELF_FENCE";

/// The engine's switch: whether an engine fences the work of a claim it
/// cannot renew in the database. Off unless set to an on value: at the
/// default 30 s lease the fence trips after about 6-8 s without the
/// database, so a Postgres failover would stop every task the engine runs.
/// Worth turning on with `LEASE_SECS` of 60 or more.
pub const ENV_ENGINE_SELF_FENCE: &str = "DAGRON_ENGINE_SELF_FENCE";

/// What the kill budget leaves of half a lease, for what comes after the
/// work is told to stop and before the lease's sweep could hand it on:
/// the runner's 1 s poll of its claims, the 5 s the Docker and Kubernetes
/// executors add past a task's grace, the sweep's 0.5 s tick, and 3.5 s for
/// clocks that disagree between the host that stamps the lease and the one
/// that sweeps it.
pub const SELF_FENCE_MARGIN: Duration = Duration::from_secs(10);

/// How soon a renewal that failed is tried again while the fence is on: a
/// fixed short wait, so that a blip shorter than the window does not trip
/// it, rather than a backoff that could skip past the window.
pub const RENEW_RETRY: Duration = Duration::from_secs(2);

/// The runner's switch, [`ENV_SELF_FENCE`], from its value if set: on
/// unless it says off.
pub fn enabled(raw: Option<&str>) -> anyhow::Result<bool> {
    switch(ENV_SELF_FENCE, raw, true)
}

/// The engine's switch, [`ENV_ENGINE_SELF_FENCE`], from its value if set:
/// off unless it says on.
pub fn engine_enabled(raw: Option<&str>) -> anyhow::Result<bool> {
    switch(ENV_ENGINE_SELF_FENCE, raw, false)
}

/// Reads a fence switch: `raw` is the variable's value, if set. Unset or
/// empty is `default`; true/1/yes/on and false/0/no/off, in any case, are
/// what they say. Anything else is an error naming `var`, so that a typo
/// stops startup rather than quietly choosing for the operator.
pub fn switch(var: &str, raw: Option<&str>, default: bool) -> anyhow::Result<bool> {
    let Some(raw) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(default);
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => anyhow::bail!(
            "{var}={raw:?}: expected one of true/1/yes/on or false/0/no/off"
        ),
    }
}

/// How long work may go without a renewal before it is fenced: half its
/// lease.
pub fn window(lease: Duration) -> Duration {
    lease / 2
}

/// How long fenced work is given to stop: what is left of half the lease
/// once [`SELF_FENCE_MARGIN`] is taken off. Zero for a lease of 20 s or
/// less, where the work is killed at once and the margin is thinner than
/// the one above.
pub fn budget(lease: Duration) -> Duration {
    (lease / 2).saturating_sub(SELF_FENCE_MARGIN)
}

/// How often a lease is renewed. `told` is what the lease's keeper asked
/// for, if anything; a third of the lease otherwise. With the fence on, no
/// less often than every sixth of the lease, so that a few renewals fit in
/// the window before the fence trips. At least once a second either way.
pub fn beat_every(lease: Duration, told: Option<Duration>, on: bool) -> Duration {
    let every = told.unwrap_or(lease / 3);
    let every = if on { every.min(lease / 6) } else { every };
    every.max(Duration::from_secs(1))
}

/// One lease's fence: when its last answered renewal was sent, and whether
/// the fence has tripped. A tripped fence stays tripped; a renewal answered
/// after it changes nothing.
#[derive(Debug, Clone)]
pub struct Clock {
    last_ok: Instant,
    window: Duration,
    budget: Duration,
    tripped: bool,
}

impl Clock {
    /// A fence for a lease of `lease`, counted from `granted`: when the
    /// request that granted the lease was sent.
    pub fn new(granted: Instant, lease: Duration) -> Self {
        Self {
            last_ok: granted,
            window: window(lease),
            budget: budget(lease),
            tripped: false,
        }
    }

    /// A renewal sent at `sent` was answered: the lease runs from there.
    /// One answered out of order never moves the clock back.
    pub fn renewed(&mut self, sent: Instant) {
        if !self.tripped && sent > self.last_ok {
            self.last_ok = sent;
        }
    }

    /// Whether, at `now`, the lease has gone longer than the window without
    /// a renewal.
    pub fn due(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_ok) > self.window
    }

    /// When the fence trips, if nothing is renewed before then.
    pub fn deadline(&self) -> Instant {
        self.last_ok + self.window
    }

    pub fn trip(&mut self) {
        self.tripped = true;
    }

    pub fn tripped(&self) -> bool {
        self.tripped
    }

    /// How long work fenced by this clock is given to stop.
    pub fn budget(&self) -> Duration {
        self.budget
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_switch_reads_the_usual_words_and_refuses_the_rest() {
        let read = enabled;
        assert!(read(None).unwrap());
        assert!(read(Some("")).unwrap());
        for on in ["true", "1", "yes", "on", "ON", " True "] {
            assert!(read(Some(on)).unwrap(), "{on}");
        }
        for off in ["false", "0", "no", "off", "OFF"] {
            assert!(!read(Some(off)).unwrap(), "{off}");
        }
        let err = read(Some("maybe")).unwrap_err().to_string();
        assert!(err.contains(ENV_SELF_FENCE), "{err}");
        // The engine's is off where it is not set.
        assert!(!engine_enabled(None).unwrap());
        assert!(!engine_enabled(Some("")).unwrap());
        assert!(engine_enabled(Some("on")).unwrap());
        let err = engine_enabled(Some("bogus")).unwrap_err().to_string();
        assert!(err.contains(ENV_ENGINE_SELF_FENCE), "{err}");
    }

    #[test]
    fn the_window_and_the_budget_come_from_the_lease() {
        assert_eq!(window(Duration::from_secs(90)), Duration::from_secs(45));
        assert_eq!(budget(Duration::from_secs(90)), Duration::from_secs(35));
        assert_eq!(budget(Duration::from_secs(30)), Duration::from_secs(5));
        assert_eq!(budget(Duration::from_secs(15)), Duration::ZERO);
    }

    #[test]
    fn the_beat_is_a_sixth_of_the_lease_with_the_fence_on() {
        let s = Duration::from_secs;
        assert_eq!(beat_every(s(90), Some(s(30)), true), s(15));
        assert_eq!(beat_every(s(90), Some(s(30)), false), s(30));
        assert_eq!(beat_every(s(90), None, false), s(30));
        assert_eq!(beat_every(s(30), None, true), s(5));
        assert_eq!(beat_every(s(3), Some(s(1)), true), s(1));
        assert_eq!(beat_every(s(2), None, false), s(1), "at least a second");
    }

    #[test]
    fn the_clock_counts_from_the_last_answered_send_and_stays_tripped() {
        let t0 = Instant::now();
        let lease = Duration::from_secs(90);
        let ms = Duration::from_millis;
        let mut clock = Clock::new(t0, lease);
        assert_eq!(clock.deadline(), t0 + Duration::from_secs(45));
        assert!(!clock.due(t0 + Duration::from_secs(45) - ms(1)));
        assert!(clock.due(t0 + Duration::from_secs(45) + ms(1)));

        clock.renewed(t0 + Duration::from_secs(20));
        assert!(!clock.due(t0 + Duration::from_secs(50)));
        // A renewal sent earlier and answered later does not move it back.
        clock.renewed(t0 + Duration::from_secs(10));
        assert_eq!(clock.deadline(), t0 + Duration::from_secs(65));

        clock.trip();
        clock.renewed(t0 + Duration::from_secs(60));
        assert!(clock.tripped());
        assert_eq!(clock.deadline(), t0 + Duration::from_secs(65), "tripped is for good");
        assert_eq!(clock.budget(), Duration::from_secs(35));
    }
}
