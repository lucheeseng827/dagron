//! A read of the run history, bounded (SCALE_ROADMAP 0.2): newest first,
//! created in `[since, until)`, and from a cursor rather than an offset.
//!
//! An offset makes the datastore walk every row before the page to find it,
//! so the hundredth page of a busy installation's history costs a hundred
//! pages. A cursor names the last row a caller was handed, by `created_at`
//! and `id`, and the next page is read from there down the `created_at`
//! index (Postgres's, `migrations_pg/047`): every page costs one. The
//! one-node SQLite build has no index led by `created_at` and sorts the list
//! as it always has; the cursor still keeps the pages whole as runs are
//! made. The two keys make the order total, as runs made in one instant
//! would otherwise page in any order.
//!
//! `created_at` is RFC 3339 text, written in UTC as chrono writes it
//! (`2026-10-27T08:49:42.123+00:00`), which orders as the instants do byte
//! by byte. A bound a caller gives is read as an instant and written the
//! same way, so that comparing the two as text compares them as times: as
//! the list's own order already does, this takes a database that compares
//! `created_at` byte by byte, as the `C` collation does. Under an ICU
//! collation, which sorts `.` before `+`, a run made a part of a second
//! after a whole-second bound falls on the wrong side of it.
//!
//! The lookback cap (`DAGRON_RUN_LIST_MAX_DAYS`, off unless set) bounds how
//! far back a read of the history may reach: one without `since` reads that
//! many days, and one with an earlier `since` is refused. A read of the live
//! runs alone (`status=pending` or `running`) is not held to it, so a run
//! that has been going longer than the cap is still found, by those who
//! would stop it, in the list of the live runs.

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use std::fmt;

use crate::models::LIVE_RUN_STATUSES;

/// The knob the lookback cap is read from, by every service that lists runs.
pub const MAX_DAYS_KNOB: &str = "DAGRON_RUN_LIST_MAX_DAYS";

/// Where the next page of a newest-first run list starts: just past the
/// last row of the page before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub created_at: String,
    pub id: String,
}

impl Cursor {
    /// The cursor past this row.
    pub fn past(created_at: &str, id: &str) -> Cursor {
        Cursor {
            created_at: created_at.to_string(),
            id: id.to_string(),
        }
    }

    /// As a caller is handed it: hex, so it goes in a query string as it is,
    /// and is no promise of its shape.
    pub fn encode(&self) -> String {
        format!("{}\n{}", self.created_at, self.id)
            .bytes()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    /// One [`Cursor::encode`] made, or `None` for anything else.
    pub fn decode(s: &str) -> Option<Cursor> {
        if !s.len().is_multiple_of(2) || s.len() > 2048 {
            return None;
        }
        let bytes = (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
            .collect::<Option<Vec<u8>>>()?;
        let text = String::from_utf8(bytes).ok()?;
        let (created_at, id) = text.split_once('\n')?;
        if created_at.is_empty() || id.is_empty() || id.contains('\n') {
            return None;
        }
        Some(Cursor::past(created_at, id))
    }
}

/// Why a run list's bounds were refused: each a `400`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// `since` or `until` is not an instant.
    NotAnInstant { param: &'static str, value: String },
    /// The cursor is not one a page was answered with.
    BadCursor,
    /// `since` reaches back past the lookback cap.
    TooFarBack { since: String, max_days: i64 },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::NotAnInstant { param, value } => write!(
                f,
                "{param}={value:?} is not an instant: give RFC 3339 \
                 (2026-10-27T08:00:00Z) or a date (2026-10-27)"
            ),
            Refused::BadCursor => {
                write!(f, "cursor is not one a page of this list was answered with")
            }
            Refused::TooFarBack { since, max_days } => write!(
                f,
                "since={since} reaches further back than the {max_days} days \
                 {MAX_DAYS_KNOB} allows a read of the run history"
            ),
        }
    }
}

impl std::error::Error for Refused {}

/// A run list's bounds: created at or after `since`, before `until`, and
/// past `cursor`. Each `None` bounds nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Window {
    pub since: Option<String>,
    pub until: Option<String>,
    pub cursor: Option<Cursor>,
}

impl Window {
    /// The bounds a caller asked for, as text from a query string: an empty
    /// value is no bound. `status` is the list's status filter, if any, and
    /// `max_days` the lookback cap (`0` none), measured back from `now`.
    pub fn read(
        since: Option<&str>,
        until: Option<&str>,
        cursor: Option<&str>,
        status: Option<&str>,
        max_days: i64,
        now: DateTime<Utc>,
    ) -> Result<Window, Refused> {
        fn given(v: Option<&str>) -> Option<&str> {
            v.map(str::trim).filter(|v| !v.is_empty())
        }
        let mut since = match given(since) {
            Some(v) => Some(instant("since", v)?),
            None => None,
        };
        let until = match given(until) {
            Some(v) => Some(instant("until", v)?),
            None => None,
        };
        let cursor = match given(cursor) {
            Some(v) => Some(Cursor::decode(v).ok_or(Refused::BadCursor)?),
            None => None,
        };
        let live_only = status.is_some_and(|s| LIVE_RUN_STATUSES.contains(&s));
        // A cap so long its floor is before the first year bounds nothing,
        // rather than overflowing the arithmetic.
        let floor = Duration::try_days(max_days)
            .and_then(|days| now.checked_sub_signed(days))
            .filter(|floor| floor.year() >= 1)
            .map(|floor| floor.to_rfc3339());
        if let Some(floor) = floor.filter(|_| max_days > 0 && !live_only) {
            match &since {
                Some(s) if *s < floor => {
                    return Err(Refused::TooFarBack {
                        since: s.clone(),
                        max_days,
                    })
                }
                Some(_) => {}
                None => since = Some(floor),
            }
        }
        Ok(Window {
            since,
            until,
            cursor,
        })
    }

    /// The conditions these bounds put on a read of `workflow_runs` as `wr`,
    /// to be joined by `AND`, with a placeholder from `param` for each value,
    /// and the values in the order their placeholders are written. The
    /// cursor is written so the `created_at` index can serve it as a range:
    /// at or before its instant, and before its row among those of the same.
    pub fn predicates(&self, mut param: impl FnMut() -> String) -> (Vec<String>, Vec<String>) {
        let mut conditions = Vec::new();
        let mut binds = Vec::new();
        if let Some(since) = &self.since {
            conditions.push(format!("wr.created_at >= {}", param()));
            binds.push(since.clone());
        }
        if let Some(until) = &self.until {
            conditions.push(format!("wr.created_at < {}", param()));
            binds.push(until.clone());
        }
        if let Some(c) = &self.cursor {
            let (at, before, id) = (param(), param(), param());
            conditions.push(format!(
                "wr.created_at <= {at} AND (wr.created_at < {before} OR wr.id < {id})"
            ));
            binds.extend([c.created_at.clone(), c.created_at.clone(), c.id.clone()]);
        }
        (conditions, binds)
    }

    /// The latest a run in this window can have been made: the earlier of
    /// `until` and the cursor's row, or `None` where neither bounds it and it
    /// holds the runs being made now. What a read replica is asked for a
    /// list by (`crate::replica::Reads::made_by`).
    pub fn newest(&self) -> Option<DateTime<Utc>> {
        let instant = |at: &str| {
            DateTime::parse_from_rfc3339(at)
                .ok()
                .map(|at| at.with_timezone(&Utc))
        };
        let until = self.until.as_deref().map(instant);
        let cursor = self.cursor.as_ref().map(|c| instant(&c.created_at));
        // A bound that does not read as an instant bounds nothing this can
        // trust, and the list is read from the primary.
        match (until, cursor) {
            (Some(None), _) | (_, Some(None)) => None,
            (Some(Some(a)), Some(Some(b))) => Some(a.min(b)),
            (Some(Some(a)), None) | (None, Some(Some(a))) => Some(a),
            (None, None) => None,
        }
    }

    /// The cursor to the page after one of `limit` rows whose last is
    /// `last`, as `(created_at, id)`: none where the page was not full, as
    /// there is nothing after it.
    pub fn next(limit: i64, rows: usize, last: Option<(&str, &str)>) -> Option<String> {
        let full = i64::try_from(rows).is_ok_and(|n| n >= limit);
        last.filter(|_| full)
            .map(|(created_at, id)| Cursor::past(created_at, id).encode())
    }
}

/// The order every page of the run list is read in: newest first, and by id
/// among runs made in one instant, so that a cursor names one place in it.
pub const ORDER: &str = "ORDER BY wr.created_at DESC, wr.id DESC";

/// The lookback cap, as [`MAX_DAYS_KNOB`] sets it: whole days, `0` (or
/// unset, unreadable or below zero) for none.
pub fn max_days_from(raw: Option<String>) -> i64 {
    raw.and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(0)
        .max(0)
}

/// The lookback cap this process runs with, read once: the environment does
/// not change after boot.
pub fn max_days() -> i64 {
    static MAX_DAYS: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *MAX_DAYS.get_or_init(|| max_days_from(std::env::var(MAX_DAYS_KNOB).ok()))
}

/// `value` as an instant, written as `created_at` is: RFC 3339 at any
/// offset, or a date for its midnight in UTC.
fn instant(param: &'static str, value: &str) -> Result<String, Refused> {
    if let Ok(at) = DateTime::parse_from_rfc3339(value) {
        return Ok(at.with_timezone(&Utc).to_rfc3339());
    }
    if let Ok(day) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        if let Some(midnight) = day.and_hms_opt(0, 0, 0) {
            return Ok(midnight.and_utc().to_rfc3339());
        }
    }
    Err(Refused::NotAnInstant {
        param,
        value: value.chars().take(64).collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// What a caller is handed comes back as the same place in the list,
    /// and nothing else reads as a cursor.
    #[test]
    fn a_cursor_comes_back_as_it_went_out() {
        let c = Cursor::past("2026-10-27T08:49:42.123+00:00", "run-1");
        let out = c.encode();
        assert!(out.bytes().all(|b| b.is_ascii_hexdigit()), "{out}");
        assert_eq!(Cursor::decode(&out), Some(c));
        for bad in ["", "abc", "zz", "00", &"0a".repeat(2000), "6869"] {
            assert_eq!(Cursor::decode(bad), None, "{bad}");
        }
    }

    /// A bound reads as the instant it names, written as `created_at` is, so
    /// comparing the text compares the times, whatever the offset given.
    #[test]
    fn a_bound_is_written_as_created_at_is() {
        let now = at("2026-10-27T09:00:00Z");
        let w = Window::read(
            Some("2026-10-27T10:00:00+02:00"),
            Some("2026-10-28"),
            None,
            None,
            0,
            now,
        )
        .unwrap();
        assert_eq!(w.since.as_deref(), Some("2026-10-27T08:00:00+00:00"));
        assert_eq!(w.until.as_deref(), Some("2026-10-28T00:00:00+00:00"));
        // A run made in that instant, or a part of a second after, is in.
        let made = Utc::now().to_rfc3339();
        assert!(made.ends_with("+00:00"), "{made}");
        let since = w.since.unwrap();
        assert!("2026-10-27T08:00:00+00:00" >= since.as_str());
        assert!("2026-10-27T08:00:00.000001+00:00" >= since.as_str());
        assert!("2026-10-27T07:59:59.999999+00:00" < since.as_str());

        let empty = Window::read(Some(""), Some(" "), Some(""), None, 0, now).unwrap();
        assert_eq!(empty, Window::default(), "an empty value bounds nothing");

        for (since, until) in [(Some("yesterday"), None), (None, Some("2026-13-01"))] {
            assert!(matches!(
                Window::read(since, until, None, None, 0, now),
                Err(Refused::NotAnInstant { .. })
            ));
        }
        assert_eq!(
            Window::read(None, None, Some("nope"), None, 0, now),
            Err(Refused::BadCursor)
        );
    }

    /// The cap bounds a read of the history and leaves the live runs alone.
    #[test]
    fn the_lookback_cap_bounds_the_history_alone() {
        let now = at("2026-10-27T09:00:00Z");
        let floor = "2026-10-20T09:00:00+00:00";
        let w = Window::read(None, None, None, None, 7, now).unwrap();
        assert_eq!(w.since.as_deref(), Some(floor), "the cap is the default");
        let w = Window::read(None, None, None, Some("failed"), 7, now).unwrap();
        assert_eq!(w.since.as_deref(), Some(floor));
        assert!(Window::read(Some("2026-10-25"), None, None, None, 7, now).is_ok());
        let refused = Window::read(Some("2026-10-01"), None, None, None, 7, now).unwrap_err();
        assert!(refused.to_string().contains(MAX_DAYS_KNOB), "{refused}");
        for live in LIVE_RUN_STATUSES {
            let w = Window::read(None, None, None, Some(live), 7, now).unwrap();
            assert_eq!(w.since, None, "{live} runs are listed however old");
        }
        assert_eq!(
            Window::read(None, None, None, None, 0, now).unwrap().since,
            None
        );
        // A cap too long to count back from now is no cap, not a panic.
        for days in [3_000_000, 100_000_000, 200_000_000_000, i64::MAX] {
            let w = Window::read(Some("1970-01-01"), None, None, None, days, now).unwrap();
            assert_eq!(
                w.since.as_deref(),
                Some("1970-01-01T00:00:00+00:00"),
                "{days}"
            );
            let w = Window::read(None, None, None, None, days, now).unwrap();
            assert_eq!(w.since, None, "{days}");
        }

        assert_eq!(max_days_from(None), 0);
        assert_eq!(max_days_from(Some(" 30 ".into())), 30);
        assert_eq!(max_days_from(Some("-1".into())), 0);
        assert_eq!(max_days_from(Some("lots".into())), 0);
    }

    /// Each bound adds its predicate and its values, in the order written.
    #[test]
    fn the_predicates_bind_in_the_order_they_are_written() {
        let w = Window {
            since: Some("s".into()),
            until: Some("u".into()),
            cursor: Some(Cursor::past("c", "id")),
        };
        let mut n = 3;
        let (conditions, binds) = w.predicates(|| {
            n += 1;
            format!("${n}")
        });
        assert_eq!(
            conditions,
            [
                "wr.created_at >= $4",
                "wr.created_at < $5",
                "wr.created_at <= $6 AND (wr.created_at < $7 OR wr.id < $8)",
            ]
        );
        assert_eq!(binds, ["s", "u", "c", "c", "id"]);
        assert_eq!(
            Window::default().predicates(|| "?".into()),
            (vec![], vec![])
        );
    }

    /// A full page names the next; one short of full is the last.
    #[test]
    fn a_full_page_has_a_next() {
        let at = "2026-10-27T08:00:00+00:00";
        let last = Some((at, "r9"));
        let next = Window::next(10, 10, last).unwrap();
        assert_eq!(Cursor::decode(&next), Some(Cursor::past(at, "r9")));
        assert_eq!(Window::next(10, 9, last), None);
        assert_eq!(Window::next(10, 0, None), None);
    }

    /// The newest run a window can hold is the earlier of its bounds; a
    /// window with neither holds the runs being made now.
    #[test]
    fn a_window_s_newest_run_is_its_earlier_bound() {
        let now = at("2026-10-27T09:00:00Z");
        let read = |until: Option<&str>, cursor: Option<&str>| {
            let cursor = cursor.map(|c| Cursor::past(c, "r1").encode());
            Window::read(None, until, cursor.as_deref(), None, 0, now).unwrap()
        };
        assert_eq!(read(None, None).newest(), None);
        assert_eq!(
            read(Some("2026-10-27T08:00:00Z"), None).newest(),
            Some(at("2026-10-27T08:00:00Z"))
        );
        assert_eq!(
            read(None, Some("2026-10-27T07:30:00.5+00:00")).newest(),
            Some(at("2026-10-27T07:30:00.5Z"))
        );
        assert_eq!(
            read(Some("2026-10-27T08:00:00Z"), Some("2026-10-27T08:30:00+00:00")).newest(),
            Some(at("2026-10-27T08:00:00Z")),
            "the earlier of the two"
        );
        assert_eq!(
            read(Some("2026-10-27T08:00:00Z"), Some("not a time")).newest(),
            None,
            "a cursor that does not read as an instant bounds nothing"
        );
        // `since` alone bounds the oldest, not the newest.
        let since = Window::read(Some("2026-10-01"), None, None, None, 0, now).unwrap();
        assert_eq!(since.newest(), None);
    }
}
