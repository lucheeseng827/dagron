//! What the Kubernetes executor decides as it clears a pod held to an
//! allowlist (`KubeExecutor::clear` in `kube_executor`), and what it says
//! when it is done, apart from the reads and writes it makes: so that each
//! answer the API server can give, and each order they can come in, is
//! tested without a cluster.
//!
//! Clearing is at most [`Clearing::WRITES`] patches of the pod's
//! `dagron.dev/network-cleared` annotation, each after reading the pod, and
//! the sentinel and the policies, again. The one thing that changes how the
//! rest is read is a patch whose outcome is not known (no answer, or a
//! 5xx, which may come after the write): from then on the task may have
//! started, and only the pod read cleared lets it go on.

use crate::executor::Backpressure;
use crate::kube_executor::SWEEP_CALL_TIMEOUT_SECS;

/// What came of a patch that clears a pod.
#[derive(Debug)]
pub(crate) enum PatchOutcome {
    /// Done.
    Done,
    /// The pod changed since it was read (409, against the resourceVersion
    /// the patch names): nothing was written.
    Conflict,
    /// Refused with an answer that says nothing was written: another 4xx,
    /// its code and the error.
    Refused { code: u16, err: kube::Error },
    /// No answer, or one that does not say whether it was written (a 5xx
    /// can come after the write): this, said.
    Unknown(String),
}

/// [`PatchOutcome`] of a patch, as `timeout` returned it.
pub(crate) fn patch_outcome<T>(
    patched: Result<Result<T, kube::Error>, tokio::time::error::Elapsed>,
) -> PatchOutcome {
    match patched {
        Ok(Ok(_)) => PatchOutcome::Done,
        Ok(Err(kube::Error::Api(s))) if s.code == 409 => PatchOutcome::Conflict,
        Ok(Err(kube::Error::Api(s))) if (400..500).contains(&s.code) => PatchOutcome::Refused {
            code: s.code,
            err: kube::Error::Api(s),
        },
        Ok(Err(e)) => PatchOutcome::Unknown(e.to_string()),
        Err(_) => PatchOutcome::Unknown(format!("no answer in {SWEEP_CALL_TIMEOUT_SECS} s")),
    }
}

/// What a read of the pod showed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PodRead {
    /// It carries this pod's word.
    Cleared,
    /// It does not.
    NotCleared,
    /// It could not be read: the error alone (what is said of it is said
    /// here, once), and `leave` where that was a 403.
    Failed { leave: bool, why: String },
}

/// What the checks before a patch found (`KubeExecutor::checked`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Checked {
    /// All hold: the patch may be sent.
    Passed,
    /// The sentinel moved: for now. Why.
    Wait(String),
    /// The pod or a policy is not as it was made to be: for good. Why.
    Refuse(String),
    /// A read failed: why, and `leave` where that was a 403.
    Unread { leave: bool, why: String },
}

/// What to do next, or how it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// Read the pod (again).
    Read,
    /// No writes left, and one unresolved: read the pod once more, to see.
    ReadLast,
    /// The pod read not cleared: check everything it is cleared on.
    Check,
    /// The checks hold: send the patch.
    Patch,
    /// Done, one way or another.
    End(End),
}

/// How a clearing ended, with what it has to say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum End {
    /// Cleared: the task goes on.
    Cleared,
    /// Nothing ran, and it may come right: handed back. Why (the sentinel
    /// moved).
    HandBack(String),
    /// Nothing ran, and it will not come right by waiting: refused. Why.
    Refuse(String),
    /// A read, or the patch, failed with an answer and nothing unresolved:
    /// a 403 (`leave`) refuses the task, anything else hands it back.
    Unread { leave: bool, why: String },
    /// The patch was refused as such (400, 422, an admission webhook) with
    /// no write left to try it again, or for the second time: the attempt
    /// counts. The refusal.
    RefusedPatch(String),
    /// The pod changed under every write: handed back.
    KeptChanging,
    /// An earlier write is unresolved (`earlier`, what it said) and nothing
    /// shows it landed (`then`): the task may have run, and the attempt
    /// counts. `leave` where the last answer was a 403.
    MayHaveRun {
        leave: bool,
        earlier: String,
        then: String,
    },
    /// The pod carried its word before this clearing had sent a patch that
    /// could have set it: someone else did. Refused, the attempt counted.
    Forged,
}

/// Where a clearing is: whose, what is unresolved, and how many writes and
/// refusals it has had.
#[derive(Debug)]
pub(crate) struct Clearing {
    pod: String,
    /// What the last write whose outcome is not known said.
    unresolved: Option<String>,
    writes: u32,
    refusals: u32,
}

impl Clearing {
    /// The most patches one clearing sends.
    pub(crate) const WRITES: u32 = 3;

    /// A clearing of the pod `pod`, and its first step.
    pub(crate) fn start(pod: &str) -> (Self, Step) {
        let clearing = Self {
            pod: pod.to_string(),
            unresolved: None,
            writes: 0,
            refusals: 0,
        };
        (clearing, Step::Read)
    }

    /// An earlier write unresolved, and `then`: the task may have run.
    fn may_have_run(&self, leave: bool, then: String) -> Step {
        Step::End(End::MayHaveRun {
            leave,
            earlier: self.unresolved.clone().unwrap_or_default(),
            then,
        })
    }

    /// The pod was read (before a write).
    pub(crate) fn read(&mut self, read: PodRead) -> Step {
        match read {
            // An earlier write of this clearing that got no answer landed.
            PodRead::Cleared if self.unresolved.is_some() => Step::End(End::Cleared),
            // Only this engine sets it, and only by a patch it is sure of
            // or one it has not had an answer to: neither has been sent.
            PodRead::Cleared => Step::End(End::Forged),
            PodRead::NotCleared => Step::Check,
            PodRead::Failed { leave, why } if self.unresolved.is_some() => self.may_have_run(
                leave,
                format!("the pod could not be read to see whether it was ({why})"),
            ),
            PodRead::Failed { leave, why } => Step::End(End::Unread {
                leave,
                why: format!("its pod '{}' could not be read ({why})", self.pod),
            }),
        }
    }

    /// The checks before a write came to `checked`.
    pub(crate) fn checked(&mut self, checked: Checked) -> Step {
        match (checked, self.unresolved.is_some()) {
            (Checked::Passed, _) => Step::Patch,
            (Checked::Unread { leave, why }, true) => {
                self.may_have_run(leave, format!("then {why}"))
            }
            (Checked::Wait(why) | Checked::Refuse(why), true) => {
                self.may_have_run(false, format!("then {why}"))
            }
            (Checked::Wait(why), false) => Step::End(End::HandBack(why)),
            (Checked::Refuse(why), false) => Step::End(End::Refuse(why)),
            (Checked::Unread { leave, why }, false) => Step::End(End::Unread { leave, why }),
        }
    }

    /// A patch came to `outcome`.
    pub(crate) fn wrote(&mut self, outcome: PatchOutcome) -> Step {
        self.writes += 1;
        let more = self.writes < Self::WRITES;
        let next = |unresolved: bool| match (more, unresolved) {
            (true, _) => Step::Read,
            (false, true) => Step::ReadLast,
            (false, false) => Step::End(End::KeptChanging),
        };
        match outcome {
            PatchOutcome::Done => Step::End(End::Cleared),
            // Changed since it was read: not this one. Read and checked
            // again (an earlier write that landed shows there).
            PatchOutcome::Conflict => next(self.unresolved.is_some()),
            // Refused with an answer, so this one was not written; but an
            // earlier one may have been.
            PatchOutcome::Refused { code, err } if self.unresolved.is_some() => {
                self.may_have_run(code == 403, format!("a later one was refused ({err})"))
            }
            // Leave refused; a pod gone, deleted by another; the API server
            // asking for less.
            PatchOutcome::Refused {
                code: code @ (403 | 404 | 429),
                err,
            } => Step::End(End::Unread {
                leave: code == 403,
                why: self.cannot(&err),
            }),
            // The patch itself refused (400, 422, a webhook), which waiting
            // does not change: asked once more from a fresh read.
            PatchOutcome::Refused { err, .. } => {
                self.refusals += 1;
                if self.refusals < 2 && more {
                    Step::Read
                } else {
                    Step::End(End::RefusedPatch(err.to_string()))
                }
            }
            PatchOutcome::Unknown(why) => {
                self.unresolved = Some(why);
                next(true)
            }
        }
    }

    /// The pod was read once more after the last write, an earlier one
    /// unresolved.
    pub(crate) fn last(&mut self, read: PodRead) -> Step {
        match read {
            PodRead::Cleared => Step::End(End::Cleared),
            PodRead::NotCleared => self.may_have_run(
                false,
                format!("after {} writes the pod was read not cleared", Self::WRITES),
            ),
            PodRead::Failed { leave, why } => self.may_have_run(
                leave,
                format!("the pod could not be read after the last of them ({why})"),
            ),
        }
    }

    /// That this pod could not be cleared, for `e`.
    fn cannot(&self, e: &dyn std::fmt::Display) -> String {
        cannot(&self.pod, e)
    }
}

/// That the pod `pod` could not be cleared, for `e`, and what the engine
/// needs to.
fn cannot(pod: &str, e: &dyn std::fmt::Display) -> String {
    format!(
        "its pod '{pod}' could not be cleared ({e}). The engine needs get and patch on `pods` \
         there (the chart grants them with engine.taskNetworkAllowlists)"
    )
}

/// What an [`End`] comes to for the task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ending {
    /// It goes on.
    Cleared,
    /// It is handed back, nothing of it run, without spending an attempt,
    /// labelled with what it waits on.
    HandBack(Backpressure),
    /// It fails: why.
    Fail(String),
    /// It fails, its pod carried a word not this engine's: why.
    Forged(String),
}

/// Why a task that `says` waits on a read or write of the API in `namespace`
/// that failed (`e`, not a 403), for [`Backpressure::api`] to label: the
/// clearing's and the policy and sentinel reads' alike.
pub(crate) fn unread_reason(says: &str, namespace: &str, e: &dyn std::fmt::Display) -> String {
    format!("{says}, and in namespace '{namespace}' {e}: tried again later")
}

/// What `end` comes to for the task that `says` (how its network was
/// asked, the opening of a sentence), of the pod `pod` in `namespace`.
pub(crate) fn ending(end: End, says: &str, pod: &str, namespace: &str) -> Ending {
    match end {
        End::Cleared => Ending::Cleared,
        // The sentinel moved: the sentinel's, for the engine to say what the
        // task waits on (not quota).
        End::HandBack(why) => Ending::HandBack(Backpressure::sentinel(format_args!(
            "{says}, and {why}. The task was not started: tried again later"
        ))),
        End::Refuse(why) => Ending::Fail(format!("{says}, and {why}. The task was not started")),
        End::Unread { leave: true, why } => Ending::Fail(format!(
            "{says}, and in namespace '{namespace}' {why}: the API server refused the engine \
             leave to do that, which a retry does not change. The task was not started"
        )),
        // A read or write of the pod that failed, and one that kept
        // changing: the API's, for the engine to say so (not quota).
        End::Unread { leave: false, why } => {
            Ending::HandBack(Backpressure::api(unread_reason(says, namespace, &why)))
        }
        End::RefusedPatch(e) => Ending::Fail(format!(
            "{says}, and {}: the API server refuses the patch that clears the pod (an \
             admission webhook over pods, or a field it will not take), which no wait changes. \
             The pod is deleted, the task was not started, and the attempt counts",
            cannot(pod, &e)
        )),
        End::KeptChanging => Ending::HandBack(Backpressure::api(format_args!(
            "{says}, and in namespace '{namespace}' its pod '{pod}' changed each of the {} \
             times it was to be cleared: tried again later",
            Clearing::WRITES
        ))),
        End::MayHaveRun {
            leave: true,
            earlier,
            then,
        } => Ending::Fail(format!(
            "{says}, and {}; and {then}, the API server refusing the engine leave. The earlier \
             write could not be confirmed, so the task may have run. Fix the engine's Role \
             (get and patch on `pods`). The pod is deleted, and the attempt counts",
            cannot(pod, &earlier)
        )),
        End::MayHaveRun {
            leave: false,
            earlier,
            then,
        } => Ending::Fail(format!(
            "{says}, and {}; and {then}, so whether its task started is not known. The pod is \
             deleted, and the attempt counts",
            cannot(pod, &earlier)
        )),
        End::Forged => Ending::Forged(format!(
            "{says}, and its pod '{pod}' carried its dagron.dev/network-cleared word before \
             this engine had cleared it: something else set it, which may have started the \
             task without the engine's reading of the sentinel. It is not taken; the pod is \
             deleted, and the attempt counts. See who may patch pods in namespace \
             '{namespace}' (docs/HARDENING.md)"
        )),
    }
}

/// What the task's log says of a pod whose deadline came with a clearing
/// patch on its way, by what a read of it then showed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AtDeadline {
    /// Read not cleared: it did not start, and is deleted.
    DidNotStart,
    /// Read cleared: it may have started before it was deleted.
    MayHaveStarted,
    /// Not read: it may have started, for all that is known.
    NotKnown,
}

/// [`AtDeadline`] of the read made at the deadline: whether the pod was read
/// cleared, or `None` where it could not be read.
pub(crate) fn at_deadline(cleared: Option<bool>) -> AtDeadline {
    match cleared {
        Some(false) => AtDeadline::DidNotStart,
        Some(true) => AtDeadline::MayHaveStarted,
        None => AtDeadline::NotKnown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api(code: u16) -> kube::Error {
        kube::Error::Api(Box::new(kube::core::Status {
            code,
            message: format!("code {code}"),
            ..Default::default()
        }))
    }

    fn refused(code: u16) -> PatchOutcome {
        PatchOutcome::Refused {
            code,
            err: api(code),
        }
    }

    fn unknown() -> PatchOutcome {
        PatchOutcome::Unknown("no answer in 10 s".into())
    }

    fn failed(leave: bool) -> PodRead {
        PodRead::Failed {
            leave,
            why: "unreadable".into(),
        }
    }

    /// A clearing driven through `events`, each the answer to the step
    /// before it: the steps it took.
    enum Event {
        Read(PodRead),
        Checked(Checked),
        Wrote(PatchOutcome),
    }

    fn run(events: Vec<Event>) -> Vec<Step> {
        let (mut clearing, mut step) = Clearing::start("sched-1");
        let mut steps = vec![step.clone()];
        for event in events {
            step = match (&step, event) {
                (Step::Read, Event::Read(read)) => clearing.read(read),
                (Step::ReadLast, Event::Read(read)) => clearing.last(read),
                (Step::Check, Event::Checked(checked)) => clearing.checked(checked),
                (Step::Patch, Event::Wrote(outcome)) => clearing.wrote(outcome),
                (step, _) => panic!("no such event at {step:?}"),
            };
            steps.push(step.clone());
        }
        steps
    }

    use Event::{Checked as C, Read as R, Wrote as W};

    fn last(events: Vec<Event>) -> Step {
        run(events).pop().unwrap()
    }

    /// How a run of `events` ended, or a panic where it had not.
    fn end(events: Vec<Event>) -> End {
        match last(events) {
            Step::End(end) => end,
            step => panic!("not ended: {step:?}"),
        }
    }

    /// Whether an end is MayHaveRun, and with `leave`.
    fn may_have_run(end: &End, want: bool) -> bool {
        matches!(end, End::MayHaveRun { leave, .. } if *leave == want)
    }

    /// Read, checked, written: cleared.
    #[test]
    fn a_pod_read_checked_and_written_is_cleared() {
        assert_eq!(
            run(vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(PatchOutcome::Done)
            ]),
            [
                Step::Read,
                Step::Check,
                Step::Patch,
                Step::End(End::Cleared)
            ]
        );
    }

    /// The word there before this clearing sent anything was set by someone
    /// else; after an unresolved write of its own, it is its own.
    #[test]
    fn a_word_this_clearing_did_not_write_is_forged() {
        assert_eq!(end(vec![R(PodRead::Cleared)]), End::Forged);
        // After a 409: nothing of this clearing's was written.
        assert_eq!(
            end(vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(PatchOutcome::Conflict),
                R(PodRead::Cleared),
            ]),
            End::Forged
        );
        // After a write with no answer: that write landed.
        assert_eq!(
            end(vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(unknown()),
                R(PodRead::Cleared),
            ]),
            End::Cleared
        );
    }

    /// A 409 reads and checks again, up to the last write; then, with
    /// nothing unresolved, the pod kept changing, and with a write
    /// unresolved, it is read once more.
    #[test]
    fn a_pod_changed_since_it_was_read_is_read_and_checked_again() {
        let conflict = || {
            vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(PatchOutcome::Conflict),
            ]
        };
        let steps = run(conflict().into_iter().chain(conflict()).collect());
        assert_eq!(steps.last(), Some(&Step::Read));
        let thrice: Vec<Event> = conflict()
            .into_iter()
            .chain(conflict())
            .chain(conflict())
            .collect();
        assert_eq!(end(thrice), End::KeptChanging);
        let mut after_unknown = vec![R(PodRead::NotCleared), C(Checked::Passed), W(unknown())];
        after_unknown.extend(conflict());
        after_unknown.extend(conflict());
        assert_eq!(run(after_unknown).last(), Some(&Step::ReadLast));
    }

    /// A write with no answer, or a 5xx: the pod is read again; at the last
    /// write, once more; cleared then goes on, and anything else may have
    /// run.
    #[test]
    fn a_write_with_no_answer_is_settled_by_reading_the_pod() {
        let outcomes: [fn() -> PatchOutcome; 3] = [
            unknown,
            || patch_outcome::<()>(Ok(Err(api(503)))),
            || patch_outcome::<()>(Ok(Err(api(500)))),
        ];
        for outcome in outcomes {
            let three = || {
                vec![
                    R(PodRead::NotCleared),
                    C(Checked::Passed),
                    W(outcome()),
                    R(PodRead::NotCleared),
                    C(Checked::Passed),
                    W(outcome()),
                    R(PodRead::NotCleared),
                    C(Checked::Passed),
                    W(outcome()),
                ]
            };
            assert_eq!(run(three()).last(), Some(&Step::ReadLast));
            let mut cleared = three();
            cleared.push(R(PodRead::Cleared));
            assert_eq!(end(cleared), End::Cleared);
            for (read, leave) in [
                (PodRead::NotCleared, false),
                (failed(false), false),
                (failed(true), true),
            ] {
                let mut events = three();
                events.push(R(read.clone()));
                let got = end(events);
                assert!(may_have_run(&got, leave), "{read:?}: {got:?}");
            }
        }
    }

    /// With nothing unresolved: a 403 or a read that fails ends unread
    /// (which refuses a 403 and hands the rest back), as do a pod gone
    /// (404) and the API server asking for less (429).
    #[test]
    fn a_refusal_with_nothing_unresolved_is_unread() {
        for code in [403, 404, 429] {
            let got = end(vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(refused(code)),
            ]);
            assert!(
                matches!(&got, End::Unread { leave, why }
                    if *leave == (code == 403) && why.contains(&format!("code {code}"))),
                "{code}: {got:?}"
            );
        }
        assert!(matches!(
            end(vec![R(failed(true))]),
            End::Unread { leave: true, .. }
        ));
        assert!(matches!(
            end(vec![
                R(PodRead::NotCleared),
                C(Checked::Unread {
                    leave: false,
                    why: "x".into()
                })
            ]),
            End::Unread { leave: false, .. }
        ));
    }

    /// A 400 or a 422 (or a webhook's denial) is asked once more from a
    /// fresh read, then counts the attempt; with no write left, at once.
    #[test]
    fn a_patch_refused_as_such_is_tried_once_more() {
        for code in [400, 422] {
            let once = vec![R(PodRead::NotCleared), C(Checked::Passed), W(refused(code))];
            assert_eq!(run(once).last(), Some(&Step::Read), "{code}");
            let twice = vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(refused(code)),
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(refused(code)),
            ];
            assert!(
                matches!(end(twice), End::RefusedPatch(why) if why.contains(&format!("code {code}"))),
                "{code}"
            );
            let at_the_last = vec![
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(PatchOutcome::Conflict),
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(PatchOutcome::Conflict),
                R(PodRead::NotCleared),
                C(Checked::Passed),
                W(refused(code)),
            ];
            assert!(matches!(end(at_the_last), End::RefusedPatch(_)), "{code}");
        }
    }

    /// Once a write is unresolved, nothing but the pod read cleared lets the
    /// task go on: a refusal, a read that fails, a check that fails, all say
    /// it may have run; a 403 says so too, as leave refused.
    #[test]
    fn after_an_unresolved_write_anything_but_cleared_may_have_run() {
        let unresolved = || vec![R(PodRead::NotCleared), C(Checked::Passed), W(unknown())];
        for (code, leave) in [(403, true), (404, false), (422, false), (429, false)] {
            let mut events = unresolved();
            events.extend([R(PodRead::NotCleared), C(Checked::Passed), W(refused(code))]);
            let got = end(events);
            assert!(may_have_run(&got, leave), "{code}: {got:?}");
        }
        for (read, leave) in [(failed(false), false), (failed(true), true)] {
            let mut events = unresolved();
            events.push(R(read));
            assert!(may_have_run(&end(events), leave));
        }
        for (checked, leave) in [
            (Checked::Wait("moved".into()), false),
            (Checked::Refuse("wrong".into()), false),
            (
                Checked::Unread {
                    leave: false,
                    why: "x".into(),
                },
                false,
            ),
            (
                Checked::Unread {
                    leave: true,
                    why: "x".into(),
                },
                true,
            ),
        ] {
            let mut events = unresolved();
            events.extend([R(PodRead::NotCleared), C(checked.clone())]);
            assert!(may_have_run(&end(events), leave), "{checked:?}");
        }
    }

    /// With nothing unresolved, a check that fails says what it is: the
    /// sentinel moved hands the task back; a pod or policy wrong refuses it.
    #[test]
    fn a_failed_check_hands_back_or_refuses() {
        assert_eq!(
            end(vec![
                R(PodRead::NotCleared),
                C(Checked::Wait("moved".into()))
            ]),
            End::HandBack("moved".into())
        );
        assert_eq!(
            end(vec![
                R(PodRead::NotCleared),
                C(Checked::Refuse("wrong".into()))
            ]),
            End::Refuse("wrong".into())
        );
    }

    /// What is said is built from how it ended, and of nothing older: the
    /// sentinel moved hands the task back in its own words; a write with
    /// no answer and the pod read not cleared after the last says the task
    /// may have run, naming the write and the read.
    #[test]
    fn what_is_said_is_how_it_ended() {
        let says = "this task asked for the allowlist 'narrow' (isolation.network: allow:narrow)";
        let back = end(vec![
            R(PodRead::NotCleared),
            C(Checked::Wait(
                "the network sentinel did not stand still".into(),
            )),
        ]);
        assert_eq!(
            ending(back, says, "sched-1", "dagron"),
            Ending::HandBack(Backpressure::sentinel(format!(
                "{says}, and the network sentinel did not stand still. The task was not \
                 started: tried again later"
            )))
        );
        let write = || vec![R(PodRead::NotCleared), C(Checked::Passed), W(unknown())];
        let mut events = write();
        events.extend(write());
        events.extend(write());
        events.push(R(PodRead::NotCleared));
        match ending(end(events), says, "sched-1", "dagron") {
            Ending::Fail(said) => assert_eq!(
                said,
                format!(
                    "{says}, and its pod 'sched-1' could not be cleared (no answer in 10 s). \
                     The engine needs get and patch on `pods` there (the chart grants them \
                     with engine.taskNetworkAllowlists); and after 3 writes the pod was read \
                     not cleared, so whether its task started is not known. The pod is \
                     deleted, and the attempt counts"
                )
            ),
            other => panic!("{other:?}"),
        }
        // And the rest, each in its own way.
        let ends = [
            (End::Refuse("wrong".into()), "The task was not started"),
            (
                End::Unread {
                    leave: true,
                    why: "x".into(),
                },
                "refused the engine leave",
            ),
            (End::RefusedPatch("code 422".into()), "the attempt counts"),
            (
                End::MayHaveRun {
                    leave: true,
                    earlier: "no answer".into(),
                    then: "then x".into(),
                },
                "the task may have run",
            ),
        ];
        for (end, words) in ends {
            match ending(end.clone(), says, "sched-1", "dagron") {
                Ending::Fail(said) => assert!(said.contains(words), "{end:?}: {said}"),
                other => panic!("{end:?}: {other:?}"),
            }
        }
        assert!(matches!(
            ending(
                End::Unread {
                    leave: false,
                    why: "x".into()
                },
                says,
                "sched-1",
                "dagron"
            ),
            Ending::HandBack(said) if said.reason().starts_with(dagron_core::quota_wait::API_WAIT)
        ));
        assert!(matches!(
            ending(End::KeptChanging, says, "sched-1", "dagron"),
            Ending::HandBack(said) if said.reason().starts_with(dagron_core::quota_wait::API_WAIT)
        ));
        assert!(matches!(
            ending(End::Forged, says, "sched-1", "dagron"),
            Ending::Forged(said) if said.contains("may have started the task")
        ));
        assert_eq!(
            ending(End::Cleared, says, "sched-1", "dagron"),
            Ending::Cleared
        );
    }

    /// At the deadline with a patch on its way: read not cleared, it did not
    /// start; read cleared, or not read, it may have.
    #[test]
    fn at_the_deadline_the_pod_says_whether_the_task_may_have_started() {
        assert_eq!(at_deadline(Some(false)), AtDeadline::DidNotStart);
        assert_eq!(at_deadline(Some(true)), AtDeadline::MayHaveStarted);
        assert_eq!(at_deadline(None), AtDeadline::NotKnown);
    }

    /// A clearing patch done is done; a 409 a conflict; another 4xx refused
    /// with its code; no answer, or a 5xx, not known.
    #[tokio::test]
    async fn a_clearing_patch_is_done_refused_or_not_known() {
        type Patched = Result<Result<(), kube::Error>, tokio::time::error::Elapsed>;
        let answered = |r: Result<(), kube::Error>| -> Patched { Ok(r) };
        assert!(matches!(
            patch_outcome(answered(Ok(()))),
            PatchOutcome::Done
        ));
        assert!(matches!(
            patch_outcome(answered(Err(api(409)))),
            PatchOutcome::Conflict
        ));
        for code in [400, 403, 404, 422, 429] {
            match patch_outcome(answered(Err(api(code)))) {
                PatchOutcome::Refused { code: got, err } => {
                    assert_eq!(got, code);
                    assert!(err.to_string().contains(&format!("code {code}")), "{err}");
                }
                other => panic!("{code}: {other:?}"),
            }
        }
        for code in [500, 503, 504] {
            assert!(
                matches!(
                    patch_outcome(answered(Err(api(code)))),
                    PatchOutcome::Unknown(_)
                ),
                "{code}"
            );
        }
        let elapsed: Patched = tokio::time::timeout(
            std::time::Duration::from_millis(1),
            std::future::pending::<Result<(), kube::Error>>(),
        )
        .await;
        match patch_outcome(elapsed) {
            PatchOutcome::Unknown(said) => {
                assert_eq!(said, format!("no answer in {SWEEP_CALL_TIMEOUT_SECS} s"))
            }
            other => panic!("{other:?}"),
        }
    }
}
