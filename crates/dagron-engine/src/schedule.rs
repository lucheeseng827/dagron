//! DB-backed workflow schedules (v7 UI).
//!
//! The file-based [cron](crate::cron) loop fires DAG files from a static config.
//! This loop fires **first-class workflows** scheduled through the UI: rows in the
//! `schedules` table (managed by dagron-api) pair a workflow with a cron
//! expression. Each tick the leadership holder selects due rows, submits the
//! workflow's spec via [`db::create_run`], and advances `next_fire_at`.
//!
//! **Singleton + shared state.** Unlike file cron (which tracks `next` per
//! process), `next_fire_at` lives in the DB. Only the leader fires *and* advances
//! it, so N schedulers never double-fire — there is no per-process bookkeeping to
//! drift. Opt out with `DB_SCHEDULES=0`.
//!
//! **After an outage** the loop fires the slot that was due and goes on from the
//! present. The slots between are the auto-backfill loop's to run, for a schedule
//! with `catchup` on and where that loop runs: it starts from `last_fired_at`,
//! which a fire therefore leaves as it is until they are run ([`has_gap`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tracing::{info, warn};

use crate::dag::{DagGraph, WhenFull};
use crate::db;
use crate::metrics::Metrics;
use crate::schedule_time::{gate_context, next_fire_after, parse_tz_or_utc, passes_when, should_stop, window_start};

/// How often the loop wakes to check for due schedules.
const TICK: Duration = Duration::from_secs(1);

/// Park a schedule far out when its cron has no further fire time.
const FAR_FUTURE_DAYS: i64 = 36_500;

/// Drive the DB-schedule loop until the process exits. Fires only while
/// `is_leader` is set; `next_fire_at` is shared DB state, so a follower simply
/// does nothing (no local bookkeeping to keep warm). `catch_up_window_secs` is
/// how far back the auto-backfill loop looks for a schedule that does not say, or
/// `None` where that loop does not run.
pub async fn run(
    pool: db::Pool,
    is_leader: Arc<AtomicBool>,
    metrics: Arc<Metrics>,
    admission: crate::pressure::AdmissionGate,
    catch_up_window_secs: Option<i64>,
) {
    info!("DB schedule loop running");
    // Up to when this loop has looked, for as long as it is the one that does:
    // a slot due before that was missed, not one that has just come due.
    let mut looked_to: Option<DateTime<Utc>> = None;
    loop {
        tokio::time::sleep(TICK).await;
        if !is_leader.load(Ordering::SeqCst) {
            looked_to = None;
            continue;
        }
        let now = Utc::now();
        let now_s = now.to_rfc3339();

        let due = match db::claim_due_schedules(&pool, &now_s).await {
            Ok(d) => d,
            Err(e) => {
                warn!(error = %e, "schedule sweep query failed");
                continue;
            }
        };
        let looked = looked_to.replace(now);

        for s in due {
            // ── stopStrategy: auto-stop before firing if the expression trips ──
            // Evaluate against this schedule's run outcome counts. On a true
            // result, disable the schedule (recording why) and do NOT fire or
            // advance — it won't be claimed again.
            if let Some(expr) = &s.stop_expr {
                match db::schedule_run_counts(&pool, &s.id).await {
                    Ok((succeeded, failed, total)) => match should_stop(expr, succeeded, failed, total) {
                        Ok(true) => {
                            let reason = format!("{expr} (succeeded={succeeded} failed={failed} total={total})");
                            if let Err(e) = db::stop_schedule(&pool, &s.id, &reason, &now_s).await {
                                warn!(schedule = %s.id, error = %e, "stop_schedule failed");
                            } else {
                                metrics.inc_schedules_stopped();
                                info!(schedule = %s.id, %reason, "schedule auto-stopped (stopStrategy)");
                            }
                            continue; // stopped — skip fire + advance
                        }
                        Ok(false) => {}
                        Err(e) => warn!(schedule = %s.id, error = %e, stop_expr = %expr, "stopStrategy expression invalid — ignoring"),
                    },
                    Err(e) => warn!(schedule = %s.id, error = %e, "stopStrategy count query failed — firing anyway"),
                }
            }

            // ── when: gate — skip this fire when the condition is false ────────
            // Evaluated against the scheduled time's calendar fields in the
            // schedule's timezone. A malformed gate fires-on-error (a typo must
            // not silently stop a pipeline) but is logged.
            let gated = match &s.when_expr {
                Some(expr) => {
                    let tz = parse_tz_or_utc(&s.timezone);
                    let scheduled = DateTime::parse_from_rfc3339(&s.next_fire_at)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or(now);
                    let ctx = gate_context(scheduled, tz);
                    match passes_when(expr, &ctx) {
                        Ok(passes) => !passes,
                        Err(e) => {
                            warn!(schedule = %s.id, error = %e, when = %expr, "when gate invalid — firing anyway");
                            false
                        }
                    }
                }
                None => false,
            };

            // An admission refusal is the same KIND of skip as a `when:` gate, so
            // it rides the same flag rather than jumping past the advancement
            // below. Both consume the slot without firing: `advance_schedule_gated`
            // moves `next_fire_at` and leaves `last_fired_at` alone, because
            // nothing ran.
            //
            // An early `continue` here was wrong twice over. The due row stayed
            // claimable, so every tick re-refused it — a warning line and a
            // counter increment per tick for as long as the gate stayed closed.
            // And because the slot was never consumed, reopening the gate fired
            // the stale slot, which is the opposite of the "skipped, not
            // deferred" contract this comment used to claim.
            let refused = !gated && admission.is_closed();
            let gated = if refused {
                metrics.inc_admission_refused_gate();
                warn!(schedule = %s.id, scheduled_time = %s.next_fire_at, "schedule fire skipped — admission gate closed");
                true
            } else {
                gated
            };

            // Where the schedule moves to, fired or not (the next fire is
            // independent of this one), so a transient failure or a gated slot
            // doesn't wedge the row. Evaluated in the schedule's timezone
            // (default UTC) so DST shifts the UTC instant, not the wall clock.
            let next = next_fire_after(&s.cron_expr, &s.timezone, now).unwrap_or_else(|e| {
                warn!(schedule = %s.id, error = %e, "advance: cron/timezone no longer valid");
                None
            });
            let next_s = next
                .map(|d| d.to_rfc3339())
                .unwrap_or_else(|| (now + chrono::TimeDelta::days(FAR_FUTURE_DAYS)).to_rfc3339());
            // Whether slots this schedule missed wait for the catch-up sweep.
            let mut gap = catch_up_window_secs.is_some_and(|window| has_gap(&s, window, now));
            // Whether that sweep runs for this schedule at all: a slot it has
            // taken is then not run here too.
            let ledger = s.catchup && catch_up_window_secs.is_some();
            // Set when the sweep has run this slot: the schedule moves on, and
            // nothing is said to have fired here.
            let mut run_by_sweep = false;
            // Set when this slot needs no advance here: the fire's run was
            // written and moved the schedule on in its own transaction, or
            // another fire had moved it on already.
            let mut slot_consumed = false;

            if gated {
                metrics.inc_schedule_gated();
                info!(schedule = %s.id, when = s.when_expr.as_deref().unwrap_or(""), scheduled_time = %s.next_fire_at, "schedule fire gated (when: false) — skipping");
                // The sweep reads `when:` itself. The gate may be open by the
                // time it comes, and a slot that came due while it was closed
                // is skipped, not queued. One missed before that, with no
                // engine up, is still the sweep's.
                let just_due = DateTime::parse_from_rfc3339(&s.next_fire_at)
                    .is_ok_and(|due| looked.is_some_and(|looked| due > looked));
                if refused && ledger && just_due {
                    if let Err(e) = db::skip_missed_slot(&pool, &s.id, &s.next_fire_at, &now_s).await {
                        warn!(schedule = %s.id, error = %e, "the refused slot is left to the catch-up sweep");
                    }
                }
            } else {
                // Fire: submit the workflow's spec as a run (validated at save
                // time, but re-check so a bad edit can't panic the loop). The
                // row's nominal due time is injected as the `{{ scheduled_time }}`
                // parameter so tasks can reference their logical date.
                let mut params = std::collections::BTreeMap::new();
                crate::schedule_time::insert_logical_date(&mut params, &s.next_fire_at);
                // `{{ env.* }}` variables from the spec's declared environment;
                // an unknown environment skips the fire (and logs) rather than
                // running without its variables.
                let parsed = match crate::environments::template_params(&pool, &s.spec).await {
                    Ok(extra) => {
                        params.extend(extra);
                        DagGraph::from_yaml_with_params(&s.spec, &params)
                    }
                    Err(e) => Err(e),
                };
                // The schedule, and which of its fires this is.
                let trigger = crate::models::RunTrigger::engine(
                    crate::models::trigger_kind::SCHEDULE,
                    format!("schedule:{}", s.id),
                )
                .of_event(s.next_fire_at.clone());
                // The run, its stamp with this schedule, and the schedule's
                // move past this slot, in one transaction: an engine stopped
                // between a run and its advance used to leave the slot due,
                // and the next leader fired it again.
                let fire = |gap| db::ScheduleFire {
                    id: &s.id,
                    due_at: &s.next_fire_at,
                    next_fire_at: &next_s,
                    fired_at: &now_s,
                    ledger,
                    gap,
                };
                // Where a new run takes the place of the one going, a missed
                // slot run after this one would stop it: the rest are let go.
                if parsed.as_ref().is_ok_and(|dag| dag.spec.when_full == Some(WhenFull::Supersede)) {
                    gap = false;
                }
                match parsed {
                    Ok(dag) => match db::create_run_for_schedule(&pool, &dag, &s.spec, &trigger, &fire(gap)).await {
                        Ok(Some(run_id)) => {
                            metrics.inc_runs_created();
                            slot_consumed = true;
                            info!(schedule = %s.id, %run_id, name = %dag.spec.name, scheduled_time = %s.next_fire_at, "schedule fired run");
                        }
                        // Moved since the sweep read it, or run by the catch-up
                        // sweep: moved on below, if it is still at this slot.
                        Ok(None) if ledger => run_by_sweep = true,
                        Ok(None) => {
                            // Fired already, or moved since the sweep read it:
                            // whoever moved it owns it, so it is not moved again.
                            slot_consumed = true;
                            info!(schedule = %s.id, scheduled_time = %s.next_fire_at, "schedule slot already fired or moved — skipping");
                        }
                        Err(e) => {
                            warn!(schedule = %s.id, error = %e, "schedule create_run failed");
                            // Refused for the workflow's cap, which skips a slot:
                            // it does not join those that wait for the sweep, or
                            // a workflow slower than its schedule never catches up.
                            if gap && e.is::<crate::models::MaxActiveRunsReached>() {
                                if let Err(e) = db::skip_missed_slot(&pool, &s.id, &s.next_fire_at, &now_s).await {
                                    warn!(schedule = %s.id, error = %e, "the skipped slot is left to the catch-up sweep");
                                }
                            }
                        }
                    },
                    Err(e) => warn!(schedule = %s.id, error = %e, "scheduled workflow no longer parses"),
                }
            }

            if slot_consumed {
                continue;
            }
            // A slot skipped (gated, refused, a run that could not be made) is
            // consumed all the same. A gated fire advances next_fire_at only
            // (last_fired_at unchanged, since nothing ran).
            // Only while the schedule is still at this slot: one another fire
            // moved on since (after this one's run was refused) is not moved
            // back to a slot already fired. With a gap, `last_fired_at` stays
            // too, and a slot whose run could not be made is caught up with the
            // rest.
            let advanced = if gated || gap || run_by_sweep {
                db::advance_schedule_gated(&pool, &s.id, &s.next_fire_at, &next_s, &now_s).await
            } else {
                db::advance_schedule(&pool, &s.id, &s.next_fire_at, &next_s, &now_s).await
            };
            match advanced {
                Ok(true) => {}
                Ok(false) => info!(schedule = %s.id, scheduled_time = %s.next_fire_at, "schedule moved on since the sweep — left where it is"),
                Err(e) => warn!(schedule = %s.id, error = %e, "advance_schedule failed"),
            }
        }
    }
}

/// Whether `s`, whose slot at `next_fire_at` is due, missed others that the
/// catch-up sweep is still to run: between its last fire, or the start of its
/// window if that is later, and this slot, or between this slot and `now`.
fn has_gap(s: &crate::models::DueSchedule, default_window_secs: i64, now: DateTime<Utc>) -> bool {
    let read = |t: &str| DateTime::parse_from_rfc3339(t).ok().map(|t| t.with_timezone(&Utc));
    let Some(due) = read(&s.next_fire_at).filter(|_| s.catchup) else {
        return false;
    };
    let start = window_start(now, s.catchup_window_secs.unwrap_or(default_window_secs));
    let next = |after| next_fire_after(&s.cron_expr, &s.timezone, after).ok().flatten();
    let before = s.last_fired_at.as_deref().and_then(read).and_then(|last| next(last.max(start)));
    before.is_some_and(|slot| slot < due) || next(due.max(start)).is_some_and(|slot| slot <= now)
}
