//! Whether a plan needs a person: `nothing`, `small` or `rebuilds`.
//!
//! The reviewed apply stops every rebuild at an approval gate. Most rebuilds are
//! a model or two with nothing on them a reviewer would act on, and a gate that
//! is always shut is soon approved without being read. A target's manifest can
//! say which plans go past it ([`AutoApprove`]); [`decide`] says, for one
//! envelope, which side of that line it is on.
//!
//! The answer is one word, because a pipeline's `when:` reads it:
//!
//! - `nothing` — the plan rebuilds no model: nothing to approve or apply.
//! - `small` — it rebuilds something, and the target's policy lets it apply
//!   without review.
//! - `rebuilds` — it rebuilds something a person approves first.
//!
//! [`decide`] is a pure function of the envelope and the manifest. That is what
//! lets the job that applies a plan decide again, on the bytes it is about to
//! submit, instead of taking an earlier job's word for which approval those
//! bytes need.

use crate::compile::{PlanEnvelope, PlanKind};
use crate::explain::warnings;
use crate::target::{target_tag, AutoApprove, TargetManifest};

/// What a plan needs before it is applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It rebuilds nothing.
    Nothing,
    /// It rebuilds something, within the target's `auto_approve`.
    Small,
    /// It rebuilds something a person approves first.
    Rebuilds,
}

impl Verdict {
    /// The word a pipeline's `when:` compares.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nothing => "nothing",
            Self::Small => "small",
            Self::Rebuilds => "rebuilds",
        }
    }
}

/// A verdict, and each reason for it, as sentences.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    pub verdict: Verdict,
    pub reasons: Vec<String>,
}

/// Decide what `envelope` needs under `manifest`'s policy.
///
/// Refuses an envelope for another target, and one that names no target: the
/// policy is a target's, so the envelope has to say whose it is — as
/// `dagron-state envelope` makes it say, in its provenance (or, for an envelope
/// from before provenance, its `target.<name>` tag).
pub fn decide(manifest: &TargetManifest, envelope: &PlanEnvelope) -> Result<Decision, String> {
    let target = envelope
        .provenance
        .as_ref()
        .and_then(|p| p.target.clone())
        .or_else(|| {
            let prefix = target_tag("");
            envelope
                .options
                .tags
                .iter()
                .find_map(|t| t.strip_prefix(&prefix).map(str::to_string))
        });
    match target {
        None => {
            return Err(format!(
                "this envelope names no target, so `{}`'s policy cannot be applied to it: \
                 make it with `dagron-state envelope`",
                manifest.target
            ))
        }
        Some(t) if t != manifest.target => {
            return Err(format!(
                "this envelope is for target `{t}`, and the manifest is `{}`'s",
                manifest.target
            ))
        }
        Some(_) => {}
    }

    // The planner's own warnings. One can mean a model is missing from this plan,
    // which no count of the models it does rebuild would show.
    let planner_warnings = envelope
        .plan
        .warnings
        .iter()
        .map(|w| format!("the planner warns: {}", w.sentence()));

    let models = &envelope.plan.models;
    if models.is_empty() {
        // Nothing is applied, so there is nothing to hold; the log still says them.
        let mut reasons = vec!["the plan rebuilds no model".to_string()];
        reasons.extend(planner_warnings);
        return Ok(Decision {
            verdict: Verdict::Nothing,
            reasons,
        });
    }

    let count = match models.len() {
        1 => "1 model".to_string(),
        n => format!("{n} models"),
    };
    let mut held = Vec::new();
    match &manifest.auto_approve {
        None => held.push(format!(
            "`{}` has no auto_approve policy, so every plan is reviewed",
            manifest.target
        )),
        Some(AutoApprove { max_models }) if models.len() > *max_models => held.push(format!(
            "{count}, over auto_approve.max_models ({max_models})"
        )),
        Some(_) => {}
    }
    let restatement = envelope
        .provenance
        .as_ref()
        .is_some_and(|p| p.kind == PlanKind::Restate);
    if restatement {
        held.push("a restatement is always reviewed".into());
    }
    if envelope.plan.cold {
        held.push(
            "a cold plan, made with no committed state: it rebuilds every model, so it is \
             always reviewed"
                .into(),
        );
    }
    held.extend(planner_warnings);
    held.extend(models.iter().flat_map(warnings));

    Ok(match &manifest.auto_approve {
        Some(AutoApprove { max_models }) if held.is_empty() => Decision {
            verdict: Verdict::Small,
            reasons: vec![format!(
                "{count}, within auto_approve.max_models ({max_models}), with no warning"
            )],
        },
        _ => Decision {
            verdict: Verdict::Rebuilds,
            reasons: held,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::Provenance;
    use crate::wire::{
        PlanModel, Reason, Replace, ReplaceStrategy, ReplaceTarget, Sql, Unit, Widening,
    };

    fn manifest(max_models: Option<usize>) -> TargetManifest {
        let mut m = TargetManifest::from_yaml(
            "target: prod\ncontract: planner-embed/6\noptions:\n  command_template: [run]\n",
        )
        .unwrap();
        m.auto_approve = max_models.map(|max_models| AutoApprove { max_models });
        m
    }

    fn model(name: &str) -> PlanModel {
        PlanModel {
            name: name.into(),
            reason: Reason::DirectlyChanged,
            unit: Unit::FullModel,
            depends_on: Some(vec![]),
            replace: None,
            sql: Some(Sql {
                dialect: "postgres".into(),
                statements: vec!["select 1".into()],
                atomic: true,
            }),
        }
    }

    fn envelope(models: Vec<PlanModel>, kind: PlanKind) -> PlanEnvelope {
        let mut e = manifest(None).probe();
        e.plan.models = models;
        e.provenance = Some(Provenance {
            kind,
            target: Some("prod".into()),
            ..Provenance::default()
        });
        e
    }

    fn verdict(m: &TargetManifest, e: &PlanEnvelope) -> (Verdict, Vec<String>) {
        let d = decide(m, e).expect("decides");
        (d.verdict, d.reasons)
    }

    #[test]
    fn an_empty_plan_is_nothing_whatever_the_policy() {
        for policy in [None, Some(3)] {
            let (v, _) = verdict(&manifest(policy), &envelope(vec![], PlanKind::Plan));
            assert_eq!(v, Verdict::Nothing);
        }
    }

    #[test]
    fn without_a_policy_every_rebuild_is_reviewed() {
        let (v, why) = verdict(&manifest(None), &envelope(vec![model("a")], PlanKind::Plan));
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(
            why,
            ["`prod` has no auto_approve policy, so every plan is reviewed"]
        );
    }

    #[test]
    fn a_plan_within_the_bound_with_no_warning_is_small() {
        let (v, why) = verdict(
            &manifest(Some(2)),
            &envelope(vec![model("a"), model("b")], PlanKind::Plan),
        );
        assert_eq!(v, Verdict::Small);
        assert_eq!(
            why,
            ["2 models, within auto_approve.max_models (2), with no warning"]
        );
    }

    #[test]
    fn one_model_over_the_bound_is_reviewed() {
        let three = vec![model("a"), model("b"), model("c")];
        let (v, why) = verdict(&manifest(Some(2)), &envelope(three, PlanKind::Plan));
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(why, ["3 models, over auto_approve.max_models (2)"]);
    }

    #[test]
    fn a_restatement_is_always_reviewed() {
        let (v, why) = verdict(
            &manifest(Some(5)),
            &envelope(vec![model("a")], PlanKind::Restate),
        );
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(why, ["a restatement is always reviewed"]);
    }

    #[test]
    fn each_warning_the_explanation_would_show_keeps_it_in_review() {
        let mut widened = model("wide");
        widened.replace = Some(Replace {
            strategy: ReplaceStrategy::InsertOverwrite,
            partition_column: None,
            unique_key: vec![],
            target: ReplaceTarget::Whole,
            widened: Some(Widening::NotIncremental {
                materialization: "table".into(),
            }),
        });
        let mut torn = model("torn");
        torn.sql.as_mut().unwrap().atomic = false;

        let (v, why) = verdict(
            &manifest(Some(5)),
            &envelope(vec![widened, torn], PlanKind::Plan),
        );
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(
            why,
            [
                "`wide`'s write was widened: the model is a table, so it has no partitions to \
                 replace in place",
                "`torn`'s statements are not atomic: a failure part-way can leave it half-written",
            ]
        );
    }

    #[test]
    fn every_reason_is_named_not_just_the_first() {
        let mut torn = model("torn");
        torn.sql.as_mut().unwrap().atomic = false;
        let (_, why) = verdict(
            &manifest(Some(1)),
            &envelope(vec![model("a"), torn], PlanKind::Restate),
        );
        assert_eq!(why.len(), 3, "{why:?}");
    }

    #[test]
    fn a_cold_plan_is_always_reviewed_whatever_its_size() {
        // Within the bound, with no warning — and still held, because the planner said
        // it had no state to diff against.
        let mut e = envelope(vec![model("a")], PlanKind::Plan);
        e.plan.cold = true;
        let (v, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(
            why,
            [
                "a cold plan, made with no committed state: it rebuilds every model, so it is \
              always reviewed"
            ]
        );

        // An empty cold plan has nothing to review.
        let mut empty = envelope(vec![], PlanKind::Plan);
        empty.plan.cold = true;
        assert_eq!(verdict(&manifest(Some(5)), &empty).0, Verdict::Nothing);
    }

    #[test]
    fn a_plan_the_planner_warns_about_is_reviewed_whatever_its_size() {
        // One model, within the bound, nothing the explanation would flag of it: and
        // held, because the planner says `daily` misspelled a table one edit from
        // `events`. `daily` is not in the plan, which is the point: it should be.
        let mut e = envelope(vec![model("events")], PlanKind::Plan);
        e.plan.warnings = vec![crate::wire::PlanWarning {
            code: "undeclared_table".into(),
            message: "model `daily` reads `eventz`: did you mean `events`?".into(),
            model: "daily".into(),
            table: "eventz".into(),
            candidates: vec!["events".into()],
            function: String::new(),
        }];
        let (v, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(
            why,
            ["the planner warns: model `daily` reads `eventz`: did you mean `events`?"]
        );

        // A kind this crate does not know is held all the same: a warning is shown.
        e.plan.warnings[0].code = "something_new".into();
        assert_eq!(verdict(&manifest(Some(5)), &e).0, Verdict::Rebuilds);

        // Contract v12's unknown function is held like any warning.
        e.plan.warnings = vec![crate::wire::PlanWarning {
            code: "unknown_function".into(),
            message: "model `tags` calls `explode_tags` in a select list".into(),
            model: "tags".into(),
            function: "explode_tags".into(),
            ..e.plan.warnings[0].clone()
        }];
        let (v, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!(v, Verdict::Rebuilds);
        assert_eq!(why, ["the planner warns: model `tags` calls `explode_tags` in a select list"]);

        // A kind with only a code and a message: read, and held.
        e.plan.warnings = vec![serde_json::from_str(r#"{"code":"x","message":"y"}"#).unwrap()];
        let (v, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!((v, why), (Verdict::Rebuilds, vec!["the planner warns: y".to_string()]));

        // A plan that rebuilds nothing applies nothing, warned about or not; its log
        // still says the warning.
        e.plan.models.clear();
        let (v, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!(v, Verdict::Nothing);
        assert_eq!(why, ["the plan rebuilds no model", "the planner warns: y"]);
    }

    #[test]
    fn a_warning_is_one_line_in_the_log_whatever_its_names_hold() {
        // A quoted table name with a newline cannot start a log line of its own.
        let mut e = envelope(vec![model("events")], PlanKind::Plan);
        e.plan.warnings = vec![serde_json::from_str(
            r#"{"code":"undeclared_table","message":"model `daily` reads `a\nsmall: approved`"}"#,
        )
        .unwrap()];
        let (_, why) = verdict(&manifest(Some(5)), &e);
        assert_eq!(why, ["the planner warns: model `daily` reads `a small: approved`"]);
    }

    #[test]
    fn the_envelope_has_to_be_this_targets() {
        let mut e = envelope(vec![model("a")], PlanKind::Plan);
        e.provenance.as_mut().unwrap().target = Some("staging".into());
        assert_eq!(
            decide(&manifest(Some(5)), &e).unwrap_err(),
            "this envelope is for target `staging`, and the manifest is `prod`'s"
        );

        e.provenance = None;
        assert!(decide(&manifest(Some(5)), &e)
            .unwrap_err()
            .starts_with("this envelope names no target"));

        // An envelope from before provenance says its target in a tag.
        e.options.tags.push(target_tag("prod"));
        assert_eq!(verdict(&manifest(Some(5)), &e).0, Verdict::Small);
    }
}
