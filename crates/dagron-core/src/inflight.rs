//! The in-flight valve (SCALE_ROADMAP 0.6): a run is refused, and its caller
//! told to come back, where making it would take the installation past how
//! many runs (`MAX_INFLIGHT_RUNS`) or tasks (`MAX_INFLIGHT_TASKS`) may be in
//! flight at once. The backlog is then the caller's to hold, and not an
//! unbounded one in the datastore.
//!
//! One check for every door a run is made through: the engine's `POST /runs`,
//! dagron-api's submits and the ingest actor ask it the same question, so a
//! run is not taken by one and refused by another for the same load.
//!
//! A run is a poor unit on its own: one submission can expand to 100k tasks
//! and still count as one. So the tasks of the run being asked for are added
//! before the comparison, rather than asking whether the installation is at
//! the cap already: a fleet one task under it would otherwise admit a run of
//! any size and land far above it, which is the case the cap exists for.
//! Each count is read from the database written to, as a gate must be.
//!
//! What is in flight is read before the run's spec is ([`room`]), so that a
//! run that cannot fit is refused before it is built: the run cap, or a task
//! cap with no room left, refuses before the spec is parsed, and the room the
//! task cap leaves bounds the expansion ([`Room::rows`],
//! [`crate::expand::PastTheRoom`]), which stops as soon as the run passes it.
//! Before, a run was expanded whole, up to `DAGRON_MAX_TASKS_PER_RUN`, and
//! refused after. The run as built is asked again ([`Room::admit`]), counted
//! as the datastore will hold it.
//!
//! A team's runs are capped too, where `MAX_INFLIGHT_RUNS_PER_TEAM` sets a cap
//! for it ([`TeamCaps`], SCALE_ROADMAP 1.5), so that one team's burst cannot
//! take every run the installation may hold in flight. A run's team is the
//! one its workflow names (`team:`), which is known once the run is built.
//! A door gives the built run the caps
//! ([`crate::dag::DagGraph::within_team_caps`]), and the transaction that
//! writes it counts the team's runs and refuses it there
//! ([`Refused::TeamRuns`], as an error), as it does a workflow's
//! `max_active_runs`: a count read before that transaction would let
//! concurrent submits of one team each see a place free and all take it. It
//! is a fairness between teams that share one installation, not a
//! permission: a workflow may name any team.
//!
//! The ingest actor reads the room before it takes a message, and holds its
//! source where there is none, as it always has. It expands the run it reads
//! within the whole task cap, not the room: a run past the whole cap could
//! never be admitted and is dead-lettered, and one that fits the cap but not
//! the room is put back for later.

use std::collections::BTreeMap;
use std::fmt;

use crate::dag::DagGraph;
use crate::db::{self, Pool};

/// How many runs and tasks may be in flight at once. `0` is no cap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Caps {
    pub runs: i64,
    pub tasks: i64,
}

impl Caps {
    /// No cap on either.
    pub const OFF: Caps = Caps { runs: 0, tasks: 0 };

    /// From `MAX_INFLIGHT_RUNS` and `MAX_INFLIGHT_TASKS` as `lookup` gives
    /// them: the first `default_runs` where it is unset or unreadable, the
    /// second off. A value below zero is no cap, as `0` is, rather than a mode
    /// of its own.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>, default_runs: i64) -> Caps {
        let read = |key: &str, default: i64| {
            lookup(key)
                .and_then(|v| v.trim().parse::<i64>().ok())
                .unwrap_or(default)
                .max(0)
        };
        Caps {
            runs: read("MAX_INFLIGHT_RUNS", default_runs),
            tasks: read("MAX_INFLIGHT_TASKS", 0),
        }
    }
}

/// Why a run was refused: what is in flight, and the cap it would pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// As many runs are in flight as may be.
    Runs { active: i64, cap: i64 },
    /// The run's own tasks would take those in flight past the cap.
    Tasks {
        active: i64,
        incoming: i64,
        cap: i64,
    },
    /// The run expands past the room the cap leaves those in flight, so it
    /// was refused before it was built whole: how many tasks it has is not
    /// known, only that it is more than the room.
    TasksPastRoom { active: i64, cap: i64 },
    /// As many runs of the run's team are in flight as may be. Returned, as
    /// an error, by the `create_run*` write that would have made the run, and
    /// a capacity refusal ([`crate::models::is_capacity_refusal`]).
    TeamRuns { team: String, active: i64, cap: i64 },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::Runs { active, cap } => write!(
                f,
                "too many in-flight runs: {active} in flight, and no more than {cap} may be \
                 (MAX_INFLIGHT_RUNS); try again once some have finished"
            ),
            Refused::Tasks {
                active,
                incoming,
                cap,
            } => write!(
                f,
                "too many in-flight tasks: {active} in flight, and this run's {incoming} would \
                 take them past {cap} (MAX_INFLIGHT_TASKS); try again once some have finished"
            ),
            Refused::TasksPastRoom { active, cap } => write!(
                f,
                "too many in-flight tasks: {active} in flight, and this run's tasks would take \
                 them past {cap} (MAX_INFLIGHT_TASKS); try again once some have finished"
            ),
            Refused::TeamRuns { team, active, cap } => write!(
                f,
                "too many in-flight runs of team '{team}': {active} in flight, and no more than \
                 {cap} may be (MAX_INFLIGHT_RUNS_PER_TEAM); try again once some have finished"
            ),
        }
    }
}

impl std::error::Error for Refused {}

/// What is in flight, read before a run is built: the room the task cap
/// leaves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    caps: Caps,
    active_tasks: i64,
}

impl Room {
    /// The task rows a run may expand to before it is refused, for
    /// [`crate::dag::DagGraph::from_yaml_within`]: `None` where the task cap
    /// is off.
    pub fn rows(&self) -> Option<usize> {
        (self.caps.tasks > 0)
            .then(|| usize::try_from(self.caps.tasks - self.active_tasks).unwrap_or(0))
    }

    /// Whether the run as built may be made: `Some(why)` where its task rows
    /// would take those in flight past the cap.
    pub fn admit(&self, dag: &DagGraph) -> Option<Refused> {
        let incoming = dag.task_row_count();
        (self.caps.tasks > 0 && self.active_tasks + incoming > self.caps.tasks).then_some(
            Refused::Tasks {
                active: self.active_tasks,
                incoming,
                cap: self.caps.tasks,
            },
        )
    }

    /// The refusal for a run whose expansion passed [`Self::rows`]
    /// ([`crate::expand::PastTheRoom`]).
    pub fn past(&self) -> Refused {
        Refused::TasksPastRoom {
            active: self.active_tasks,
            cap: self.caps.tasks,
        }
    }
}

/// What is in flight under `caps`, read before a run's spec is: `Ok(Ok(room))`
/// to build the run within, `Ok(Err(why))` where it is refused whatever it
/// is (as many runs in flight as may be, or no task row left), and `Err`
/// where what is in flight could not be counted, which is never an
/// admission. A cap that is off is not counted for.
pub async fn room(pool: &Pool, caps: Caps) -> anyhow::Result<Result<Room, Refused>> {
    if caps.runs > 0 {
        let active = db::count_active_runs(pool).await?;
        if active >= caps.runs {
            return Ok(Err(Refused::Runs {
                active,
                cap: caps.runs,
            }));
        }
    }
    let active_tasks = if caps.tasks > 0 {
        db::count_active_tasks(pool).await?
    } else {
        0
    };
    let room = Room { caps, active_tasks };
    if room.rows() == Some(0) {
        return Ok(Err(room.past()));
    }
    Ok(Ok(room))
}

/// How many runs of each team may be in flight at once, as
/// `MAX_INFLIGHT_RUNS_PER_TEAM` sets them: `data:8,ml:4,*:16`, a team's own
/// cap, and `*` for every team not named, `default` (the team of a workflow
/// that names none) among them. A cap of `0` is none, so that a named team may
/// be left out of `*`'s. Unset or empty is no cap for any team.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TeamCaps {
    named: BTreeMap<String, i64>,
    others: Option<i64>,
}

impl TeamCaps {
    /// Where the caps are set.
    pub const KNOB: &'static str = "MAX_INFLIGHT_RUNS_PER_TEAM";

    /// No cap for any team.
    pub fn off() -> TeamCaps {
        TeamCaps::default()
    }

    /// The caps `raw` sets. A malformed entry is an error, never a cap
    /// silently ignored, as `POOLS` reads: an entry without `:`, a name that
    /// is not a team's (a tag's charset and length) or `*`, a cap that is not
    /// a whole number of at least 0, a name given twice.
    pub fn parse(raw: &str) -> anyhow::Result<TeamCaps> {
        let mut caps = TeamCaps::default();
        for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let (name, cap) = entry.split_once(':').ok_or_else(|| {
                anyhow::anyhow!("invalid {} entry '{entry}': expected team:runs", Self::KNOB)
            })?;
            let name = name.trim();
            let cap: i64 = cap.trim().parse().ok().filter(|c| *c >= 0).ok_or_else(|| {
                anyhow::anyhow!(
                    "invalid {} cap for '{name}': '{}', expected a whole number of at least 0",
                    Self::KNOB,
                    cap.trim()
                )
            })?;
            let twice = if name == "*" {
                caps.others.replace(cap).is_some()
            } else {
                crate::dag::validate_tag(name).map_err(|_| {
                    anyhow::anyhow!(
                        "invalid {} team '{name}': 1-64 characters of [A-Za-z0-9_.-], or *",
                        Self::KNOB
                    )
                })?;
                caps.named.insert(name.to_string(), cap).is_some()
            };
            if twice {
                anyhow::bail!("{} names '{name}' twice: give each team once", Self::KNOB);
            }
        }
        Ok(caps)
    }

    /// The caps `lookup` gives [`Self::KNOB`].
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<TeamCaps> {
        TeamCaps::parse(&lookup(Self::KNOB).unwrap_or_default())
    }

    /// How many of `team`'s runs may be in flight: `None` where none caps it.
    pub fn cap(&self, team: &str) -> Option<i64> {
        self.named
            .get(team)
            .copied()
            .or(self.others)
            .filter(|&cap| cap > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each team's own cap, `*` for the rest, `0` for none; and every
    /// malformed entry an error.
    #[test]
    fn a_team_s_cap_is_its_own_or_the_rest_s() {
        let caps = TeamCaps::parse(" data:8, ml:0 ,*:16 ").unwrap();
        assert_eq!(caps.cap("data"), Some(8));
        assert_eq!(caps.cap("ml"), None, "0 leaves a team out of *'s cap");
        assert_eq!(
            caps.cap("default"),
            Some(16),
            "a workflow that names no team"
        );
        assert_eq!(caps.cap("web"), Some(16));
        let named = TeamCaps::parse("data:2").unwrap();
        assert_eq!((named.cap("data"), named.cap("web")), (Some(2), None));
        assert_eq!(TeamCaps::parse("").unwrap(), TeamCaps::off());
        assert_eq!(TeamCaps::from_lookup(|_| None).unwrap(), TeamCaps::off());
        for bad in [
            "data",
            "data:x",
            "data:-1",
            "bad name:2",
            "data:1,data:2",
            "*:1,*:2",
        ] {
            assert!(TeamCaps::parse(bad).is_err(), "{bad}");
        }
        let said = TeamCaps::parse("data:1,data:2").unwrap_err().to_string();
        assert!(
            said.contains("MAX_INFLIGHT_RUNS_PER_TEAM") && said.contains("twice"),
            "{said}"
        );
    }

    /// The runs default where unset or unreadable, tasks off, and anything
    /// below zero no cap: what the engine read before the check was shared.
    #[test]
    fn caps_are_read_as_the_engine_has_always_read_them() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |key: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| v.to_string())
            }
        };
        assert_eq!(
            Caps::from_lookup(env(&[]), 64),
            Caps { runs: 64, tasks: 0 },
            "the runs default where unset, and tasks off"
        );
        assert_eq!(Caps::from_lookup(env(&[]), 0), Caps::OFF);
        assert_eq!(
            Caps::from_lookup(
                env(&[("MAX_INFLIGHT_RUNS", " 8 "), ("MAX_INFLIGHT_TASKS", "500")]),
                64
            ),
            Caps {
                runs: 8,
                tasks: 500
            }
        );
        assert_eq!(
            Caps::from_lookup(
                env(&[("MAX_INFLIGHT_RUNS", "-3"), ("MAX_INFLIGHT_TASKS", "-1")]),
                64
            ),
            Caps::OFF,
            "below zero is no cap"
        );
        assert_eq!(
            Caps::from_lookup(env(&[("MAX_INFLIGHT_RUNS", "lots")]), 64).runs,
            64,
            "an unreadable value is the default"
        );
    }

    /// The room a run is built within is what the task cap leaves; a run as
    /// built is refused where its rows pass it; and no room is left where the
    /// cap is reached or passed.
    #[test]
    fn the_room_is_what_the_task_cap_leaves() {
        let caps = Caps {
            runs: 0,
            tasks: 100,
        };
        let room = Room {
            caps,
            active_tasks: 90,
        };
        assert_eq!(room.rows(), Some(10));
        for active in [100, 120] {
            assert_eq!(
                Room {
                    caps,
                    active_tasks: active
                }
                .rows(),
                Some(0)
            );
        }
        for tasks in [0, -1] {
            assert_eq!(
                Room {
                    caps: Caps { runs: 0, tasks },
                    active_tasks: 0
                }
                .rows(),
                None,
                "no cap, no room to keep to"
            );
        }
        let two = DagGraph::from_yaml(
            "name: d\ntasks:\n  - { name: a, command: [\"true\"], gang: { size: 4 } }\n",
        )
        .unwrap();
        assert_eq!(
            Room {
                caps,
                active_tasks: 96
            }
            .admit(&two),
            None,
            "96 and 4 make 100"
        );
        assert_eq!(
            Room {
                caps,
                active_tasks: 97
            }
            .admit(&two),
            Some(Refused::Tasks {
                active: 97,
                incoming: 4,
                cap: 100
            })
        );
        assert_eq!(
            room.past(),
            Refused::TasksPastRoom {
                active: 90,
                cap: 100
            }
        );
        assert!(room.past().to_string().contains("90 in flight"));
    }

    /// A refusal's text, which dagron-api answers its `429` with, names the
    /// count in flight and the knob that refused it.
    #[test]
    fn a_refusal_says_what_is_in_flight_and_which_cap() {
        let runs = Refused::Runs { active: 4, cap: 4 }.to_string();
        assert!(
            runs.contains("4 in flight") && runs.contains("MAX_INFLIGHT_RUNS"),
            "{runs}"
        );
        let tasks = Refused::Tasks {
            active: 90,
            incoming: 20,
            cap: 100,
        }
        .to_string();
        assert!(
            tasks.contains("90 in flight")
                && tasks.contains("run's 20")
                && tasks.contains("past 100"),
            "{tasks}"
        );
    }
}
