//! What a turn's acts make: the work done on a Message — an Assignment, a
//! unit's call, a split — the Messages of a Batch made one, and a Message
//! published back through routing, each a new Message generation and
//! nothing edited (`doc/terminology.md`, *Message and Section*).
//!
//! The owner, 2026-10-22: *Transformation and Assignment wherever they
//! occur, create a new message from a previous or created message.*

use std::collections::HashMap;

use journey::{ChainCause, ChainLimit, Journey, JourneyMessageRef};
use message::{Message, MessageCreationSource};
use process::program::{Call, Work};
use process::{Arrival, Event};
use route::Subscriber;
use xcore::{JourneyId, MessageId};

use super::keys::promoted;
use super::running::{Running, Thrown};
use crate::ledger::Opened;
use crate::message_path::Runtime;
use crate::pickup::{Holding, Pickup};
use persist::storage::Hold;

/// What a turn has made so far: the Messages, by identifier, and which of
/// them are new; the Journeys it opened and the places they take.
#[derive(Default)]
pub(super) struct Made {
    pub(super) staged: Vec<crate::arrival::Staged>,
    messages: HashMap<u128, Member>,
    pub(super) new: Vec<u128>,
    pub(super) opened: Vec<Journey>,
    pub(super) holds: Vec<Hold>,
    pub(super) pickups: Vec<Holding>,
}

struct Member {
    message: Message,
    queued_for_write: bool,
}

impl Made {
    pub(super) fn remember(&mut self, message: Message) {
        self.messages
            .entry(message.message_id().value())
            .or_insert(Member {
                message,
                queued_for_write: false,
            });
    }

    fn add(&mut self, message: Message) -> u128 {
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

    pub(super) fn take_message(&mut self, id: u128) -> Option<Message> {
        self.messages.remove(&id).map(|member| member.message)
    }

    /// The Message `id`, made in this turn or read from the Ledger.
    pub(super) fn message(&mut self, runtime: &Runtime<'_>, id: u128) -> Result<Message, String> {
        if let Some(message) = self.messages.get(&id) {
            return Ok(message.message.clone());
        }
        let message = stored(runtime, id)?;
        self.remember(message.clone());
        Ok(message)
    }
}

fn stored(runtime: &Runtime<'_>, id: u128) -> Result<Message, String> {
    crate::ledger::read_message(runtime.storage, MessageId::new(id))?
        .ok_or_else(|| format!("the Ledger holds no Message {id}"))
}

/// `work` done at `node` on the Message `on`: the event the flow takes next.
pub(super) fn work(
    runtime: &Runtime<'_>,
    running: &Running,
    made: &mut Made,
    (node, work, on): (u32, &Work, u128),
    direct: bool,
) -> Result<Event, String> {
    let message = made.message(runtime, on)?;
    let mut arrivals = Vec::new();
    let mut accept = |message| {
        let id = made.add(message);
        if direct {
            // Validate promotion without building a list of unused Arrival values.
            promoted(&running.gathering, &made.messages[&id].message)?;
        } else {
            arrivals.push(arrival(running, id, made)?);
        }
        Ok::<(), String>(())
    };
    let outcome = match work {
        Work::Assign(assignments) => {
            let context = assign::apply(message.context().clone(), assignments);
            accept(message.assigned(MessageId::new(runtime.ids.next_u128()), context))?;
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
        Work::Debatch(call) => match debatch(runtime, running, call, &message, accept)? {
            Ok(stage) => {
                made.staged.push(stage);
                Ok(())
            }
            Err(thrown) => Err(thrown),
        },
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
/// A Section that could not be read, or a part Xmip Storage did not take.
fn debatch(
    runtime: &Runtime<'_>,
    running: &Running,
    call: &Call,
    message: &Message,
    accept: impl FnMut(Message) -> Result<(), String>,
) -> Result<Result<crate::arrival::Staged, Thrown>, String> {
    let mut split = match running.units.splitter(call) {
        Ok(split) => split,
        Err(thrown) => return Ok(Err(thrown)),
    };
    let unit = format!("unit '{}' of '{}'", call.unit, call.module);
    let mut staged = crate::arrival::Staged::new(runtime, message);
    let parts = staged.checked(runtime, None, message, split.as_mut(), Some(&unit), accept)?;
    Ok(parts.map(|()| staged).map_err(|failures| Thrown {
        code: crate::split::REFUSED.to_string(),
        reason: failures.to_string(),
    }))
}

/// The Messages `messages` made one at `node`: their Sections in order,
/// the first one's context.
pub(super) fn combine(
    runtime: &Runtime<'_>,
    running: &Running,
    made: &mut Made,
    (node, mut messages): (u32, impl Iterator<Item = u128>),
) -> Result<Event, String> {
    let Some(head) = messages.next() else {
        return Ok(Event::Done {
            node,
            made: Vec::new(),
        });
    };
    let budget = runtime.budget;
    let available = budget.batches.most().saturating_sub(budget.batches.held());
    let window = budget.chunk.min(available);
    let mut bytes = 0_u64;
    let mut member = |id| {
        // A Message created in this turn has no Ledger row yet.
        if let Some(message) = made.messages.get(&id) {
            return Ok(message.message.clone());
        }
        let message = stored(runtime, id)?;
        // Empty records consume cache space too. Never insert an entry just to evict it.
        let metadata = size_of::<Message>().saturating_add(size_of_val(message.sections()));
        bytes = bytes
            .saturating_add(message.length())
            .saturating_add(metadata as u64);
        if !budget.batch_persist.unwrap_or(bytes > window) {
            made.remember(message.clone());
        }
        Ok::<_, String>(message)
    };
    let first = member(head)?;
    let mut sections = first.sections().to_vec();
    for id in messages {
        sections.extend_from_slice(member(id)?.sections());
    }
    let batch = first.transformed(
        MessageId::new(runtime.ids.next_u128()),
        sections,
        first.context().clone(),
        MessageCreationSource::Batch,
    );
    let id = made.add(batch);
    Ok(Event::Done {
        node,
        made: vec![arrival(running, id, made)?],
    })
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
    (from, body): (&Journey, &[u8]),
    message: u128,
) -> Result<(), String> {
    let published = made.message(runtime, message)?;
    let promoted = promoted(runtime.gathering, &published)?;
    let routing = runtime.route(&promoted, published.length());
    let held = JourneyMessageRef {
        message_id: published.message_id(),
        stream_id: published.sections()[0].stream.id(),
    };
    let mut opened = Vec::new();
    for evaluation in routing.evaluations.iter().filter(|e| e.matched()) {
        let name = &evaluation.subscription_id;
        let cause = match &evaluation.destination {
            Subscriber::WorkProcess(process) => ChainCause::process(name, process),
            _ => ChainCause::subscription(name),
        };
        for to in pickup.reaches(name, &evaluation.destination) {
            let id = JourneyId::new(runtime.ids.next_u128());
            let mut journey = Journey::following(id, from, cause.clone(), ChainLimit::DEFAULT)
                .map_err(|refused| refused.to_string())?
                .holding(held);
            if let Subscriber::SendPort(port) = &to {
                journey.send_port = Some(port.clone());
            }
            opened.push(Opened {
                journey,
                subscription: name.clone(),
                to,
                group: crate::ledger::through(&evaluation.destination),
            });
        }
    }
    if opened.is_empty() {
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
    // Each child already has a slot. Searching every preceding ID here
    // made a large Debatch quadratic.
    let member = made
        .messages
        .get_mut(&message)
        .ok_or("missing published Message")?;
    if !member.queued_for_write {
        member.queued_for_write = true;
        made.new.push(message);
    }
    crate::sequence::delivered(runtime.sends, &mut opened, runtime.ids);
    let cluster = runtime.work.cluster();
    let places = crate::sequence::places(cluster, runtime.sends, &mut opened, &promoted)?;
    made.holds.extend(places);
    let mut holding = pickup
        .holding(&opened, || body.to_vec())
        .measured(published.length());
    let departing = holding.departing(&opened);
    made.holds.extend(holding.take_holds());
    made.pickups.push(holding);
    for (journey, to) in departing {
        made.holds.push(Hold {
            queue: runtime.send.queue(to),
            journey: journey.journey_id(),
            body: body.to_vec(),
        });
    }
    made.opened
        .extend(opened.into_iter().map(|one| one.journey));
    Ok(())
}
