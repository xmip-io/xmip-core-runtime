//! One turn of one Instance: the Message claimed, its Instance read from
//! the Ledger, the unit advanced and its acts carried out until it waits
//! or ends, and all of it handed on in one write (`XmipStorage::turn`).
//!
//! **A turn that panics ends Failed** (ADR-0066, amendment 2026-11-12):
//! everything after its claim is caught at the turn's boundary — the flow,
//! a unit's call or split, the runtime's own acts and the turn's write —
//! and the Journey written Failed with what the panic said, through the
//! write a turn that could not be taken takes (`written::panicked`), or its
//! claim given back where that cannot be written. The write is made after
//! the catch, never while unwinding. However a turn fails, its place in its
//! Work Process's sequence is let go of where the Correlation skips a
//! failure (`crate::sequence::let_go`).
//!
//! **An error no scope catches writes nothing its turn made** (ADR-0066,
//! amendment 2026-11-25; open problem 193): the Instance is kept as it
//! stood before that turn, failed with the code and why, holding its keys,
//! and its Journey Failed for an operator. A Message of its key waits on it
//! meanwhile; the failed Journey's own turn, once an operator resumed it,
//! alone takes it on from where it stood (`super::message_act`).
//!
//! **Each turn adds to the Instance's history** what it took, made and
//! published, each Message with the Journey of the turn (open problem 192).

use std::panic::{self, AssertUnwindSafe};

use journey::JourneyState;
use persist::storage::{Claim, InstanceRecord, Position, Turn, Watched};
use process::{Event, Handling, Instance, Outcome, Refused, form};
use xcore::told::told;

use super::acts::{self, Made};
use super::running::Running;
use crate::generation::ReceivedWork;
use crate::message_path::Runtime;
use crate::pickup::{Pickup, Totals};
use crate::send_step::under_claim::Under;
use crate::sequence::{Placing, Queued, behind, waits_on};

mod advance;
mod claim;
mod history;
mod order;
mod publications;
pub(super) mod written;

/// The most acts one turn carries out: a flow that keeps asking for work
/// without waiting is stopped, never run forever.
const MOST_ACTS: usize = 10_000;

/// How a turn ended.
#[derive(Debug)]
pub enum Turned {
    /// Written: the Instance moved on.
    Done,
    /// No longer at its queued place, or failed there: nothing was tried.
    Gone,
    /// Not now, its claim given back, `why`: another holds it, its Stream does not head its
    /// sequence, no step of its Instance waits for it, its Instance moved on since it was read,
    /// or another Instance took a key it starts by — taken again, it joins that one. And `on`,
    /// what it waits on: a sequence's head, the Instance as it read it, each key it correlates
    /// by that no Instance holds — taken up the moment any node moves one, at once where one
    /// moved already (open problem 46, 2026-11-12); none where another holds it, or it is no
    /// Message to take a turn of.
    Waits { why: String, on: Vec<Position> },
    /// Written Failed with why, kept in its queue for an operator.
    Failed(String),
    /// Xmip Storage did not take it, in words.
    Unwritten(String),
}

/// The Message `held` names by its Journey, of `running`'s queue, taken a turn of on one
/// Storage node: its claim, its reads, the Streams it splits and its write (`Runtime::over`).
pub(super) fn turn(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    running: &Running,
    queued: &Queued,
) -> Turned {
    let step = runtime.work;
    let statement = persist::storage::statement(&step.storage);
    let runtime = &runtime.over(&statement);
    let id = queued.journey;
    let (taken, asked) = match claim::take(runtime, running, queued) {
        Ok(taken) => taken,
        Err(ended) => return ended,
    };
    let claim = taken.claim.clone();
    let turned = || claimed((runtime, pickup), running, queued, &claim, taken, asked);
    match panic::catch_unwind(AssertUnwindSafe(turned)) {
        Ok(turned) => turned,
        Err(thrown) => {
            let said = xcore::told::said(thrown.as_ref());
            written::panicked(runtime, running, (id, &claim), &said)
        }
    }
}

/// The turn of the Message `held` names, under `claim`: its Instance found
/// and advanced, its acts carried out and all of it written, or its claim
/// given back where it waits.
fn claimed(
    (runtime, pickup): (&Runtime<'_>, &Pickup),
    running: &Running,
    queued: &Queued,
    claim: &Claim,
    taken: Box<persist::storage::Taken>,
    asked: i128,
) -> Turned {
    let step = runtime.work;
    let id = queued.journey;
    let waits = |why: &str| Turned::Waits {
        why: why.to_string(),
        on: Vec::new(),
    };
    let release = |why: String, on: Vec<Position>| {
        told(
            runtime.storage.release(claim),
            "the claim of a turn that waits given back",
        );
        Turned::Waits { why, on }
    };
    let (read, record) = match claim::read(runtime, running, queued, claim, *taken, asked) {
        Ok(read) => read,
        Err(ended) => return ended,
    };
    let (mut work, held) = match read {
        Under::Waiting(found, held) => (found.0, held),
        Under::Moved | Under::Failed => {
            told(
                runtime.storage.release(claim),
                "the claim of an unavailable queue entry given back",
            );
            return Turned::Gone;
        }
        Under::Unanswered(why) => return release(why, Vec::new()),
        _ => return release("it is not one to take a turn of".to_string(), Vec::new()),
    };
    let held = &held;
    // Its place at the Work Process, taken once its Stream heads its own.
    let to = route::Subscriber::WorkProcess(running.name.clone());
    let configured = (step.cluster(), runtime.sends, runtime.gathering);
    let at = (&mut work.journey, &work.message, &to);
    let lease = (claim, step.lease);
    match crate::sequence::heading(runtime.storage.as_ref(), configured, at, lease) {
        Ok(Placing::Placed) => {}
        Ok(Placing::Behind) => {
            let on = behind(runtime.storage.as_ref(), &work.journey).unwrap_or_default();
            return release("its Stream waits behind another".to_string(), on);
        }
        Ok(Placing::Lost) => return waits("its claim was another's"),
        Err(why) => return release(why, Vec::new()),
    }
    // A Message bound for a Work Process holds one place at it: the Work
    // Process's own sequence, where it names a set.
    if let Some(sequenced) = work.journey.sequences.first() {
        match waits_on(runtime.storage.as_ref(), sequenced.queue, id.value()) {
            Ok(None) => {}
            Ok(Some(ahead)) => {
                let why = "it waits behind another at its Work Process".to_string();
                return release(why, vec![ahead]);
            }
            Err(why) => return release(why, Vec::new()),
        }
    }
    let mut taking = Taking {
        runtime,
        pickup,
        running,
        claim: claim.clone(),
        record,
        body: &held.hold.body,
        made: Made::default(),
        published: Totals::default(),
        staged: Vec::new(),
        on: Vec::new(),
        why: "no step of its Instance waits for it",
        history: history::History::default(),
    };
    // Only the accepted write below consumes the pending marker. A
    // release, conflict or panic leaves it on the stored Journey.
    let bytes = work.message.length();
    let publisher = work.journey.pending_publisher.take();
    match taking.take(work) {
        Ok(Some(Prepared {
            mut turn,
            instance,
            id: instance_id,
            finished,
        })) => {
            let mut records = Vec::new();
            for stage in &mut taking.staged {
                if let Err(why) = stage.keep().and_then(|()| stage.drain_inline(&mut records)) {
                    return Turned::Unwritten(why);
                }
            }
            let inline = (!records.is_empty()).then_some(records);
            let summaries = taking.published.summaries(pickup, instance_id);
            turn.audit.extend(
                summaries
                    .iter()
                    .map(|summary| crate::ledger::audit_entry(summary.record().clone())),
            );
            let saved = runtime.storage.commit_turn(turn, inline);
            // A lost reply can also mean Storage committed the turn.
            if !summaries.is_empty() && !matches!(saved, Ok(false)) {
                pickup.deliver_summaries();
            }
            match saved {
                Ok(true) => {
                    for stage in &taking.staged {
                        stage.committed();
                    }
                    runtime.send.handovers.accept(publisher, bytes);
                    taking.published.publish(pickup);
                    step.seen(running, instance_id, finished, &instance);
                    Turned::Done
                }
                Ok(false) => release(
                    "its Instance moved on since it was read, or another took its key".to_string(),
                    taking.on,
                ),
                Err(why) => Turned::Unwritten(why.to_string()),
            }
        }
        Ok(None) => release(taking.why.to_string(), taking.on),
        Err((work, why)) => {
            let outcome = taking.fail(work, &why);
            if matches!(outcome, Turned::Failed(_)) {
                runtime.send.handovers.accept(publisher, bytes);
            }
            outcome
        }
    }
}

/// A turn under way.
struct Taking<'a> {
    runtime: &'a Runtime<'a>,
    pickup: &'a Pickup,
    running: &'a Running,
    claim: Claim,
    record: Option<InstanceRecord>,
    body: &'a [u8],
    made: Made,
    /// Pickup bookkeeping counted only after the turn's durable write.
    published: Totals,
    staged: Vec<crate::arrival::Staged>,
    /// What it waits on where its Instance does not take it, or its write
    /// finds the Instance moved: the Instance as it read it, and — where no
    /// key named one — each key it correlates by, held by no Instance.
    on: Vec<Position>,
    /// Why its Instance did not take it, where it did not.
    why: &'static str,
    /// What the turn took, made and published, in order, each Message by
    /// its identifier: the Instance's history it adds to.
    history: history::History,
}

struct Prepared {
    turn: Box<Turn>,
    id: u128,
    finished: bool,
    instance: Instance,
}

type Taken = Result<Option<Prepared>, (Box<ReceivedWork>, String)>;

impl Taking<'_> {
    /// The turn `work` takes, ready to write; `None` where its Instance
    /// does not take it now.
    fn take(&mut self, work: ReceivedWork) -> Taken {
        let fail = |work: &ReceivedWork, why: String| Err((Box::new(work.clone()), why));
        let keys = match self.keys(&work) {
            Ok(keys) => keys,
            Err(why) => return fail(&work, why),
        };
        let (instance_id, record, priority) = match self.instance(&work, &keys) {
            Ok(persist::storage::TurnRead::Ready(id, record, mine)) => (id, record, mine),
            Ok(persist::storage::TurnRead::Behind { queue, at }) => {
                self.why = "a resumed Message of the same key takes its turn first";
                self.on.push(Position {
                    watched: Watched::Head(queue),
                    at,
                });
                return Ok(None);
            }
            Err(why) => return fail(&work, why),
        };
        let over = record.as_ref().map_or(0, |record| record.turns);
        self.on = self.waits_for((instance_id, over), &work, &keys);
        let (mut checkpoint, mut instance) = match record.filter(|record| !record.ended) {
            Some(record) => match form::Checkpoint::open(record.body) {
                Ok(opened) => opened,
                Err(why) => return fail(&work, why.to_string()),
            },
            None => (form::Checkpoint::default(), Instance::new()),
        };
        let message = work.message.message_id().value();
        if instance.ended.is_some() {
            // Failed, kept for an operator: only the Journey that failed it,
            // resumed, takes it on from where it stood.
            if instance.failed_by() != Some(work.journey.journey_id().value()) {
                self.why = "its Instance failed and waits for an operator's Resume or Dismiss";
                return Ok(None);
            }
            instance.ended = None;
            self.history.push((Handling::Resumed, message));
        }
        self.made.remember(work.message.clone());
        let event = if work.journey.state == JourneyState::Waiting {
            self.history.push((Handling::Due, message));
            Event::Due
        } else {
            let mut arrival = match acts::arrival(self.running, message, &self.made) {
                Ok(arrival) => arrival,
                Err(why) => return fail(&work, why),
            };
            arrival.keys = keys;
            let started = instance.is_new() && instance.tokens.is_empty();
            let what = if started {
                Handling::Started
            } else {
                Handling::Arrived
            };
            self.history.push((what, message));
            Event::Arrived(arrival)
        };
        let now = self.runtime.clock.unix_timestamp_nanos();
        let ended = match self.advance(&work, &mut instance, &mut checkpoint, event, now) {
            Ok(Some(ended)) => Some(ended),
            Ok(None) => None,
            Err(Refused::NotWaiting) => return Ok(None),
            Err(Refused::Ended) => Some(Outcome::Completed),
            Err(Refused::Unfit(why)) => return fail(&work, why),
        };
        // A failed turn alone needs the earlier state. Restore from the exact
        // checkpoint we read, even if another node has since advanced.
        if matches!(ended, Some(Outcome::Failed { .. })) {
            let keys = std::mem::take(&mut instance.keys);
            let turns = instance.turns;
            drop(instance);
            instance = match checkpoint.rollback() {
                Ok(before) => Instance {
                    keys,
                    turns,
                    ended: ended.clone(),
                    ..before
                },
                Err(why) => return fail(&work, why.to_string()),
            };
        }
        let mut prepared = self.written(
            work,
            (instance_id, over),
            (checkpoint, instance),
            ended.as_ref(),
            now,
        );
        prepared.turn.hand_on.leaves.extend(priority);
        Ok(Some(prepared))
    }

    /// `work`'s key in each set the Work Process follows that it has every
    /// key part of.
    fn keys(&self, work: &ReceivedWork) -> Result<Vec<(u32, String)>, String> {
        self.running.keys(&work.journey, &work.message)
    }

    /// The correlation key `key`'s identifier.
    fn correlation(&self, key: &(u32, String)) -> u128 {
        self.running.correlation(key)
    }

    /// The Instance `work` belongs to: the one a key of its correlates to,
    /// else the one it started, by its Journey.
    fn instance(
        &mut self,
        work: &ReceivedWork,
        keys: &[(u32, String)],
    ) -> Result<persist::storage::TurnRead, String> {
        use persist::storage::TurnRead;

        let journey = work.journey.journey_id().value();
        if self.running.sets.is_empty() {
            return Ok(TurnRead::Ready(journey, self.record.take(), Vec::new()));
        }
        let storage = self.runtime.storage.as_ref();
        let queues = super::resume::queues(self.running, &work.journey, keys);
        if queues.is_empty() {
            let (id, record) = self.running.instance(storage, journey, keys)?;
            return Ok(TurnRead::Ready(id, record, Vec::new()));
        }
        storage
            .read_turn(&queues, journey)
            .map_err(|why| why.to_string())
    }
}
