//! A turn written (`super`): the Journey, what the turn made, the Instance
//! and its correlation keys, in one hand-on — a flow's error no scope
//! caught among it, written Failed — or the Message alone written Failed,
//! nothing the turn made with it, kept in its queue for an operator
//! ([`failed`]): a turn that could not be taken, and a turn that panicked
//! ([`panicked`]; ADR-0066, amendment 2026-11-12).
//!
//! **Either way the Message lets go of its place in its Work Process's
//! sequence as the one rule says** (`crate::sequence::let_go`): completed,
//! or failed where the Work Process's Correlation says `on_failure =
//! "skip"`, so the next Message of its key is taken its turn; failed where
//! it blocks, it keeps the place until an operator acts.
//!
//! **A flow's error no scope caught is written as the Instance stood before
//! the turn** (ADR-0066, amendment 2026-11-25): failed with the code and
//! why, holding the keys the turn took, its history saying which Journey
//! failed it, and nothing the turn made, so an operator's Resume takes the
//! turn again from there and no Message it published goes out twice.

use journey::{XmipJourney, XmipJourneyEntry, XmipJourneyState};
use persist::storage::{
    Claim, Failure, HandOn, Hop, InstanceKey, InstanceRecord, InstanceWrite, Step, Turn, Wait,
};
use process::{Handled, Handling, Instance, Outcome, form};
use xcore::told::told;

use super::super::acts::Made;
use super::super::running::Running;
use super::{Taking, Turned};
use crate::generation::ReceivedWork;
use crate::ledger::journey_record;
use crate::message_path::Runtime;
use crate::sequence::let_go;

impl Taking<'_> {
    /// The turn as one write: the Journey, what was made, the Instance and
    /// its correlations, and the Message kept with a due time where a timer
    /// waits. A failed turn arrives with its earlier state already restored.
    pub(super) fn written(
        &mut self,
        work: ReceivedWork,
        (instance_id, over): (u128, u64),
        (checkpoint, mut instance): (form::Checkpoint, Instance),
        ended: Option<&Outcome>,
        now: i128,
    ) -> super::Prepared {
        let queue = self.running.queue;
        let mut journey: XmipJourney = work.journey;
        journey.current_work_process = Some(self.running.name.clone());
        let failed = matches!(ended, Some(Outcome::Failed { .. }));
        let mut made = if failed {
            Made::default()
        } else {
            std::mem::take(&mut self.made)
        };
        self.staged.append(&mut made.staged);
        self.published = std::mem::take(&mut made.plan.pickups);
        let mut hand_on = hand_on(&self.claim, &journey, made);
        // The turn is a step its Message took, kept as its hop on this node
        // (open problem 445).
        hand_on.hop = Some(Hop {
            step: Step::WorkProcessed,
            node: self.claim.holder.clone(),
            definition: self.running.name.clone(),
            port: String::new(),
        });
        let handled = journey.journey_id().value();
        std::mem::take(&mut self.history).apply(&mut instance, now, handled, failed);
        if failed {
            let message = work.message.message_id().value();
            instance.handled(entry(now, Handling::Failed, message, handled));
        }
        let due = instance.next_due().filter(|_| ended.is_none());
        match (ended, due) {
            (Some(Outcome::Failed { code, reason }), _) => {
                journey.state = XmipJourneyState::Failed;
                hand_on.failed = Some(Failure {
                    queue,
                    reason: format!("{} threw {code}: {reason}", self.running.name),
                });
            }
            (_, Some(due)) => {
                journey.state = XmipJourneyState::Waiting;
                let after = u64::try_from(due.saturating_sub(now)).unwrap_or(0);
                hand_on.waits = Some(Wait {
                    queue,
                    after_nanos: after,
                });
            }
            _ => {
                journey.state = XmipJourneyState::Completed;
                hand_on.leaves.push(queue);
            }
        }
        hand_on.leaves.extend(let_go(&journey));
        hand_on.result = journey_record(&journey);
        let correlations: Vec<u128> = instance
            .keys
            .iter()
            .map(|key| self.correlation(key))
            .collect();
        // Failed, it is kept for an operator, its keys held, never ended.
        let finished = ended.is_some() && !failed;
        let owned: Vec<InstanceKey> = correlations
            .iter()
            .map(|key| InstanceKey {
                key: *key,
                instance: instance_id,
            })
            .collect();
        let (keys, unkeyed) = if finished {
            (Vec::new(), owned)
        } else {
            (owned, Vec::new())
        };
        let turn = Box::new(Turn {
            audit: Vec::new(),
            hand_on,
            instances: vec![InstanceWrite {
                life: Some(crate::work_step::lifecycle::of(
                    self.running,
                    &instance,
                    false,
                )),
                record: InstanceRecord {
                    instance: instance_id,
                    work_process: self.running.name.clone(),
                    turns: instance.turns.max(over + 1),
                    ended: finished,
                    body: checkpoint.finish(&instance),
                    // Xmip Storage's to set as it writes it.
                    updated_unix_nanos: 0,
                },
                over,
            }],
            keys,
            unkeyed,
        });
        super::Prepared {
            turn,
            id: instance_id,
            finished,
            instance,
        }
    }

    /// `work` written Failed with `why`, kept in its queue for an operator,
    /// nothing the turn made with it.
    pub(super) fn fail(&mut self, work: Box<ReceivedWork>, why: &str) -> Turned {
        self.made = Made::default();
        failed((self.runtime, self.running), &self.claim, work.journey, why)
    }
}

/// One entry of an Instance's history: at `now`, `what` happened to the
/// Message `message` on the Journey `journey`.
pub(in crate::work_step) const fn entry(
    now: i128,
    what: Handling,
    message: u128,
    journey: u128,
) -> Handled {
    Handled {
        at_unix_nanos: now,
        what,
        message,
        journey,
    }
}

/// The hand-on of `journey` under `claim`, with what the turn `made`.
pub(in crate::work_step) fn hand_on(
    claim: &Claim,
    journey: &XmipJourney,
    mut made: Made,
) -> HandOn {
    HandOn {
        claim: claim.clone(),
        result: journey_record(journey),
        messages: made.finish_records(),
        next: made.plan.opened,
        leaves: Vec::new(),
        queued: made.plan.holds,
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: None,
        audit: None,
        hop: None,
    }
}

/// A refusal or panic leaves no new Instance history. Keep the event
/// on the failed Journey in the same write so Resume can repeat it.
pub(in crate::work_step) const TIMER_FAILED: &str = "work_timer_failed";

/// `journey`, of `running`'s queue, written Failed with `why` under
/// `claim`, kept in its queue for an operator: `Failed` where written,
/// waiting where its claim was another's — a turn whose write landed ended
/// its claim, so nothing written is overwritten — and unwritten where Xmip
/// Storage did not take it.
fn failed(
    (runtime, running): (&Runtime<'_>, &Running),
    claim: &Claim,
    mut journey: XmipJourney,
    why: &str,
) -> Turned {
    if journey.state == XmipJourneyState::Waiting
        && let Some(message) = journey.messages().last().copied()
    {
        let entry = XmipJourneyEntry {
            execution_id: xcore::ExecutionId::new(runtime.ids.next_u128()),
            message_id: message.message_id,
            action: TIMER_FAILED.to_string(),
            outcome: why.to_string(),
            timestamp_unix_nanos: runtime.clock.unix_timestamp_nanos(),
        };
        journey = journey.append(entry, XmipJourneyState::Failed);
    } else {
        journey.state = XmipJourneyState::Failed;
    }
    journey.current_work_process = Some(running.name.clone());
    let mut hand_on = hand_on(claim, &journey, Made::default());
    hand_on.failed = Some(Failure {
        queue: running.queue,
        reason: why.to_string(),
    });
    hand_on.leaves = let_go(&journey);
    match runtime.storage.hand_on(hand_on) {
        Ok((true, _)) => Turned::Failed(why.to_string()),
        Ok((false, _)) => Turned::Waits {
            why: "its claim was another's".to_string(),
            on: Vec::new(),
        },
        Err(failed) => Turned::Unwritten(failed.to_string()),
    }
}

/// The turn of the Message `held` names, which panicked under `claim`
/// having `said` what it said, written Failed with it, the Journey read
/// again under the claim and no Message touched — one may be what
/// panicked. Where the Journey cannot be read, or Xmip Storage does not
/// take the write, its claim is given back and it is unwritten, taken up
/// again at once (as the send step abandons a send).
pub(super) fn panicked(
    runtime: &Runtime<'_>,
    running: &Running,
    (id, claim): (xcore::XmipJourneyId, &Claim),
    said: &str,
) -> Turned {
    let why = format!("its turn panicked: {said}");
    let read = runtime.storage.read_journey(id);
    let journey = match read {
        Ok(Some(record)) => XmipJourney::from_record(&record.body).map_err(|e| e.to_string()),
        Ok(None) => Err("the Ledger holds no such Journey".to_string()),
        Err(not) => Err(not.to_string()),
    };
    let unread = match journey {
        Ok(journey) => match failed((runtime, running), claim, journey, &why) {
            Turned::Unwritten(not) => not,
            turned => return turned,
        },
        Err(not) => not,
    };
    told(
        runtime.storage.release(claim),
        "the claim of a turn that panicked and was not written given back",
    );
    Turned::Unwritten(format!(
        "{}: the Journey {}: {why}, and it was not written Failed ({unread}); \
         its claim given back",
        running.name, id
    ))
}
