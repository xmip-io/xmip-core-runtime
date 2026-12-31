//! What a turn's acts make: the work done on a Message — an Assignment, a
//! unit's call, a split — the Messages of a Batch made one, and a Message
//! published back through routing, each a new Message generation and
//! nothing edited (`doc/terminology.md`, *Message and Section*).
//!
//! The owner, 2026-10-22: *Transformation and Assignment wherever they
//! occur, create a new message from a previous or created message.*

mod combine;
pub(super) use combine::combine;
use std::collections::HashMap;

use journey::{ChainCause, ChainLimit, XmipJourney, XmipJourneyMessageRef, XmipJourneyOpening};
use message::XmipMessage;
use process::program::{Call, Work};
use process::{Arrival, Event};
use route::Subscriber;
use xcore::{XmipJourneyId, XmipMessageId};

use super::keys::promoted;
use super::running::{Running, Thrown};
use crate::budget::Budget;
use crate::ledger::{Opening, journey_record, message_record};
use crate::message_path::Runtime;
use crate::pickup::{Pickup, Totals};
use persist::storage::{Hold, XmipJourneyRecord, XmipMessageRecord};

/// What a turn has made so far: the Messages, by identifier, and which of
/// them are new; the Journeys it opened and the places they take.
#[derive(Default)]
pub(super) struct Made {
    pub(super) staged: Vec<crate::arrival::Staged>,
    messages: HashMap<u128, Member>,
    new: Vec<u128>,
    pub(super) records: Vec<XmipMessageRecord>,
    pub(super) plan: Plan,
    /// What the turn needs of the node's batch allowance, where a split was
    /// refused some that other work holds at the moment.
    pub(super) needs: Option<u64>,
}

/// Keep sibling plans apart until the flow accepts each Done event.
#[derive(Default)]
pub(super) struct Plan {
    pub(super) opened: Vec<XmipJourneyRecord>,
    pub(super) holds: Vec<Hold>,
    pub(super) pickups: Totals,
}

impl Plan {
    pub(super) fn append(&mut self, mut other: Self) {
        if self.opened.is_empty() && self.holds.is_empty() {
            *self = other;
        } else {
            self.opened.append(&mut other.opened);
            self.holds.append(&mut other.holds);
            self.pickups.merge(other.pickups);
        }
    }
}

pub(super) struct Direct<'a> {
    pub(super) pickup: &'a Pickup,
    pub(super) source: (&'a XmipJourney, &'a [u8]),
    pub(super) plan: &'a mut Plan,
}

struct Member {
    message: XmipMessage,
    queued_for_write: bool,
}

impl Made {
    pub(super) fn remember(&mut self, message: XmipMessage) {
        self.messages
            .entry(message.message_id().value())
            .or_insert(Member {
                message,
                queued_for_write: false,
            });
    }

    /// A split stopped, what it had made let go of, `wanted` what it would
    /// have held of the allowance: what the whole turn needs then kept,
    /// unless even a node doing nothing else has less.
    fn stopped(&mut self, wanted: Option<u64>, budget: &Budget) {
        let staged: u64 = self.staged.iter().map(crate::arrival::Staged::held).sum();
        self.needs = wanted
            .map(|wanted| wanted.saturating_add(staged))
            .filter(|needs| *needs <= budget.most());
    }

    fn add(&mut self, message: XmipMessage) -> u128 {
        let id = message.message_id().value();
        if self
            .messages
            .insert(
                id,
                Member {
                    message,
                    queued_for_write: true,
                },
            )
            .is_none_or(|old| !old.queued_for_write)
        {
            self.new.push(id);
        }
        id
    }

    // Ordinary outputs can still be inputs to later acts. Encode them
    // in creation order before inserting a run of direct child records.
    pub(super) fn prepare_direct(&mut self) -> usize {
        self.records.extend(
            self.new
                .drain(..)
                .map(|id| message_record(&self.messages[&id].message)),
        );
        self.records.len()
    }

    pub(super) fn finish_records(&mut self) -> Vec<XmipMessageRecord> {
        self.records.extend(self.new.drain(..).map(|id| {
            let record = message_record(&self.messages[&id].message);
            self.messages.remove(&id);
            record
        }));
        std::mem::take(&mut self.records)
    }

    pub(super) fn message(
        &mut self,
        runtime: &Runtime<'_>,
        id: u128,
    ) -> Result<XmipMessage, String> {
        if let Some(message) = self.messages.get(&id) {
            return Ok(message.message.clone());
        }
        let message = stored(runtime, id)?;
        self.remember(message.clone());
        Ok(message)
    }
}

fn stored(runtime: &Runtime<'_>, id: u128) -> Result<XmipMessage, String> {
    crate::ledger::read_message(runtime.storage, XmipMessageId::new(id))?
        .ok_or_else(|| format!("the Ledger holds no Message {id}"))
}

/// `work` done at `node` on the Message `on`: the event the flow takes next.
pub(super) fn work(
    runtime: &Runtime<'_>,
    running: &Running,
    made: &mut Made,
    (node, work, on): (u32, &Work, u128),
    mut direct: Option<Direct<'_>>,
) -> Result<Event, String> {
    let message = made.message(runtime, on)?;
    let mut arrivals = Vec::new();
    let mut accept = |message: XmipMessage| {
        let id = made.add(message);
        arrivals.push(arrival(running, id, made)?);
        Ok::<(), String>(())
    };
    let outcome = match work {
        Work::Assign(assignments) => {
            let context = assign::apply(message.context().clone(), assignments);
            accept(message.assigned(XmipMessageId::new(runtime.ids.next_u128()), context))?;
            Ok(())
        }
        Work::Unit(call) => match running.units.call(call, &message, runtime.ids) {
            Ok(messages) => {
                for child in messages {
                    accept(child)?;
                }
                Ok(())
            }
            Err(thrown) => Err(thrown),
        },
        Work::Debatch(call) => {
            let split = debatch(runtime, running, call, &message, |child, stage| {
                if let Some(output) = direct.as_mut() {
                    promoted(&running.gathering, &child)?;
                    let record = message_record(&child);
                    stage.charge(record.body.len())?;
                    plan(runtime, output.pickup, output.plan, output.source, &child)?;
                    made.records.push(record);
                } else {
                    stage.charge(child.record().len())?;
                    let id = made.add(child);
                    arrivals.push(arrival(running, id, made)?);
                }
                Ok(())
            });
            match split {
                Ok(Ok(stage)) => {
                    made.staged.push(stage);
                    Ok(())
                }
                Ok(Err(thrown)) => Err(thrown),
                Err((why, wanted)) => {
                    made.stopped(wanted, &runtime.budget.batches);
                    return Err(why);
                }
            }
        }
    };
    match outcome {
        Ok(()) => Ok(Event::Done {
            node,
            made: arrivals,
        }),
        Err(thrown) => Ok(Event::Threw {
            node,
            code: thrown.code,
            reason: thrown.reason,
        }),
    }
}

/// `message` split by the unit `call` names, through the one splitting
/// implementation (`crate::split`): its parts, or — where the unit refused
/// any record, all or nothing — `split::REFUSED`, its reason the report:
/// a summary line, then each failed record's block, for the flow's scopes.
///
/// # Errors
/// A Section that could not be read, a part Xmip Storage did not take, or
/// no room left in the node's batch allowance: with it, what the split would
/// have held (`Staged::wanted`).
fn debatch(
    runtime: &Runtime<'_>,
    running: &Running,
    call: &Call,
    message: &XmipMessage,
    accept: impl FnMut(XmipMessage, &crate::arrival::Staged) -> Result<(), String>,
) -> Result<Result<crate::arrival::Staged, Thrown>, (String, Option<u64>)> {
    let mut split = match running.units.splitter(call) {
        Ok(split) => split,
        Err(thrown) => return Ok(Err(thrown)),
    };
    let unit = format!("unit '{}' of '{}'", call.unit, call.module);
    let mut staged = crate::arrival::Staged::new(runtime, message);
    let parts = staged
        .checked(runtime, None, message, split.as_mut(), Some(&unit), accept)
        .map_err(|why| (why, staged.wanted()))?;
    Ok(parts.map(|()| staged).map_err(|failures| Thrown {
        code: crate::split::REFUSED.to_string(),
        reason: failures.to_string(),
    }))
}

/// The Message `id` as a turn sees it: the values the flow reads of it.
pub(super) fn arrival(running: &Running, id: u128, made: &Made) -> Result<Arrival, String> {
    let message = made
        .messages
        .get(&id)
        .map(|member| &member.message)
        .ok_or("a Message the turn did not make")?;
    let promoted = promoted(&running.gathering, message)?;
    let values = running
        .flow
        .declared()
        .reads
        .iter()
        .filter_map(|name| {
            promoted
                .get(name)
                .map(|value| (name.clone(), value.to_string()))
        })
        .collect();
    Ok(Arrival {
        message: id,
        values,
        keys: Vec::new(),
    })
}

/// `message` published back through routing from `from`: a Journey for
/// every Subscription it matches, each following `from` in the chain and
/// held in its destination's queue, or held where its Subscription holds
/// it; refused where it matches none.
pub(super) fn publish(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    made: &mut Made,
    (from, body): (&XmipJourney, &[u8]),
    message: u128,
) -> Result<(), String> {
    let published = made.message(runtime, message)?;
    plan(runtime, pickup, &mut made.plan, (from, body), &published)?;
    let member = made
        .messages
        .get_mut(&message)
        .ok_or("missing published Message")?;
    if !member.queued_for_write {
        member.queued_for_write = true;
        made.new.push(message);
    }
    Ok(())
}

fn plan(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    made: &mut Plan,
    (from, body): (&XmipJourney, &[u8]),
    published: &XmipMessage,
) -> Result<(), String> {
    let promoted = promoted(runtime.gathering, published)?;
    let routing = runtime.route(&promoted, published.length());
    let held = XmipJourneyMessageRef {
        message_id: published.message_id(),
        stream_id: published.sections()[0].stream().id(),
    };
    let mut opening = Vec::new();
    for matched in &routing.matches {
        let name = &matched.subscription_id;
        let cause = match &matched.destination {
            Subscriber::WorkProcess(process) => ChainCause::process(name, process),
            _ => ChainCause::subscription(name),
        };
        for to in pickup.reaches(name, &matched.destination) {
            let id = XmipJourneyId::new(runtime.ids.next_u128());
            let limit = ChainLimit::DEFAULT;
            let mut journey = XmipJourneyOpening::following(id, from, cause.clone(), limit, held)
                .map_err(|refused| refused.to_string())?;
            journey.publisher = Some(pickup.node().to_string());
            if let Subscriber::SendPort(port) = &to {
                journey.send_port = Some(port.clone());
            }
            opening.push(Opening {
                journey,
                subscription: name.clone(),
                to,
                group: crate::ledger::through(&matched.destination),
            });
        }
    }
    if opening.is_empty() {
        // Each decline's words: a large Message at a destination that takes
        // none says so (open problem 256).
        let why: Vec<String> = routing
            .declines()
            .iter()
            .map(|(name, why)| format!("'{name}': {why}"))
            .collect();
        return Err(format!(
            "the Message {} it published matched no Subscription{}",
            published.message_id(),
            if why.is_empty() {
                String::new()
            } else {
                format!("; {}", why.join("; "))
            }
        ));
    }
    crate::sequence::delivered(runtime.sends, &mut opening, runtime.ids);
    let cluster = runtime.work.cluster();
    let places = crate::sequence::places(cluster, runtime.sends, &mut opening, &promoted)?;
    let opened: Vec<_> = opening.into_iter().map(Opening::opened).collect();
    made.holds.extend(places);
    let mut holding = pickup
        .holding(&opened, &promoted, || body.to_vec())
        .measured(published.length());
    let departing = holding.departing(&opened);
    made.holds.extend(holding.take_holds());
    made.pickups.add(&mut holding);
    let identity = crate::sequence::Kept::read(body)?.identity;
    for (journey, to) in departing {
        made.holds.push(Hold {
            queue: runtime.send.queue(to),
            journey: journey.journey_id(),
            body: crate::sequence::Kept::bound(to, journey, identity),
        });
    }
    made.opened
        .extend(opened.into_iter().map(|one| journey_record(&one.journey)));
    Ok(())
}
