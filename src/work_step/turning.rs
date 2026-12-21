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
use process::{Act, Event, Handling, Instance, Outcome, Refused, form};
use xcore::told::told;

use super::acts::{self, Made};
use super::running::Running;
use crate::generation::ReceivedWork;
use crate::message_path::Runtime;
use crate::pickup::{Holding, Pickup};
use crate::send_step::under_claim::Under;
use crate::sequence::{Placing, Queued, behind, waits_on};

mod claim;
mod history;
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
        published: Vec::new(),
        staged: Vec::new(),
        on: Vec::new(),
        why: "no step of its Instance waits for it",
        history: history::History::default(),
    };
    match taking.take(work) {
        Ok(Some(Prepared {
            turn,
            instance,
            id: instance_id,
            finished,
        })) => {
            let mut records = Vec::new();
            for stage in &taking.staged {
                match stage.keep().and_then(|()| stage.inline()) {
                    Ok(parts) => records.extend(parts),
                    Err(why) => return Turned::Unwritten(why),
                }
            }
            let inline = (!records.is_empty()).then_some(records);
            let saved = runtime.storage.commit_turn(turn, inline);
            match saved {
                Ok(true) => {
                    for stage in &taking.staged {
                        stage.committed();
                    }
                    for holding in &taking.published {
                        pickup.published(holding);
                    }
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
        Err((work, why)) => taking.fail(work, &why),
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
    published: Vec<Holding>,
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
        let (instance_id, record) = match self.instance(&work, &keys) {
            Ok(found) => found,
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
        Ok(Some(self.written(
            work,
            (instance_id, over),
            (checkpoint, instance),
            ended.as_ref(),
            now,
        )))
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

    /// What a turn of `work` over the Instance `instance`, read at the turn
    /// `over`, waits on where that Instance does not take it, or moved since:
    /// the Instance, and where it is the one `work` started — no key of
    /// `keys` naming one — each key, held by none.
    fn waits_for(
        &self,
        (instance, over): (u128, u64),
        work: &ReceivedWork,
        keys: &[(u32, String)],
    ) -> Vec<Position> {
        let mut on = vec![Position {
            watched: Watched::Instance(instance),
            at: over,
        }];
        if instance == work.journey.journey_id().value() {
            on.extend(keys.iter().map(|key| Position {
                watched: Watched::Key(self.correlation(key)),
                at: 0,
            }));
        }
        on
    }

    /// The Instance `work` belongs to: the one a key of its correlates to,
    /// else the one it started, by its Journey.
    fn instance(
        &mut self,
        work: &ReceivedWork,
        keys: &[(u32, String)],
    ) -> Result<(u128, Option<InstanceRecord>), String> {
        let journey = work.journey.journey_id().value();
        if self.running.sets.is_empty() {
            return Ok((journey, self.record.take()));
        }
        self.running
            .instance(self.runtime.storage.as_ref(), journey, keys)
    }

    fn publish(&mut self, work: &ReceivedWork, message: u128) -> Result<(), Refused> {
        acts::publish(
            self.runtime,
            self.pickup,
            &mut self.made,
            (&work.journey, self.body),
            message,
        )
        .map_err(Refused::Unfit)?;
        self.history.push((Handling::Published, message));
        Ok(())
    }

    /// `instance` advanced on `event` and every act carried out, until no
    /// work is asked for: how it ended, where it did.
    fn advance(
        &mut self,
        work: &ReceivedWork,
        instance: &mut Instance,
        checkpoint: &mut form::Checkpoint,
        event: Event,
        now: i128,
    ) -> Result<Option<Outcome>, Refused> {
        use publications::Children;
        let mut events = std::collections::VecDeque::from([(event, Children::None)]);
        let mut ended = None;
        let mut carried = 0;
        while let Some((event, children)) = events.pop_front() {
            let acts = self
                .running
                .flow
                .advance_checkpoint(instance, checkpoint, &event, now)?;
            let mut expected = children.reported(&event);
            if let Children::Direct(range) = children {
                for index in range {
                    self.publish(work, self.made.new[index])?;
                }
            }
            for act in acts {
                publications::charge(&mut carried, &mut expected, &act)?;
                let mut output = Children::None;
                let next = match act {
                    Act::Work {
                        node,
                        work: asked,
                        message,
                    } => {
                        let split = matches!(asked, process::program::Work::Debatch(_));
                        let direct = split && self.running.flow.publishes_debatch(node);
                        let start = self.made.new.len();
                        let result = acts::work(
                            self.runtime,
                            self.running,
                            &mut self.made,
                            (node, &asked, message),
                            direct,
                        );
                        if split && matches!(result, Ok(Event::Done { .. })) {
                            output = if direct {
                                Children::Direct(start..self.made.new.len())
                            } else {
                                Children::Reported
                            };
                        }
                        result
                    }
                    Act::Combine { node, messages } => acts::combine(
                        self.runtime,
                        self.running,
                        &mut self.made,
                        (node, checkpoint.members().chain(messages)),
                    ),
                    Act::Publish { message } => {
                        self.publish(work, message)?;
                        continue;
                    }
                    Act::Ended(outcome) => {
                        ended = Some(outcome);
                        continue;
                    }
                };
                let next = next.map_err(Refused::Unfit)?;
                if let Children::Direct(range) = &output {
                    for &id in &self.made.new[range.clone()] {
                        self.history.push((Handling::Made, id));
                    }
                } else if let Event::Done { made, .. } = &next {
                    let made = made.iter().map(|one| (Handling::Made, one.message));
                    for event in made {
                        self.history.push(event);
                    }
                }
                events.push_back((next, output));
            }
        }
        Ok(ended)
    }
}
