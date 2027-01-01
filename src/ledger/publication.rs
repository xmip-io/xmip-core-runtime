//! Publication's one write into the Ledger (`runtime-model.md` sections 5
//! and 9): the Message record, a Journey for every Subscription routing
//! matched — one for each Send Port of a Send Port Group (section 10) —
//! what a paused Subscription holds, the rest in the queue of where
//! each leads with this node's claims, or — where nothing matched — the
//! Dead Message Queue entry, and the audit record, all or nothing.

use std::fmt;

use journey::{
    ChainCause, Received, XmipJourney, XmipJourneyCreation, XmipJourneyMessageRef,
    XmipJourneyStanding,
};
use message::XmipMessage;
use persist::storage::{Durable, Hold, Hop, Publication, Step, XmipStorage};
use route::{Promoted, Routing, Subscriber};
use xaudit::origin::Origin;
use xcore::{Clock, IdGenerator, XmipJourneyId};

mod audited;
use audited::audited;

use crate::dead_message::{self, Unmatched};
use crate::pickup::{Holding, Pickup};
use crate::send_step::{LinedUp, SendStep};
use crate::sending::Sends;

/// What a Publication wrote: a Journey for every Subscription routing
/// matched and every Send Port it reaches, in the order they were asked,
/// which of them a paused Subscription holds, and where the rest wait to be
/// sent — those this node claimed among them — and when it is durable.
#[derive(Debug)]
pub struct Published {
    pub journeys: Vec<XmipJourneyStanding>,
    pub holding: Holding,
    pub lined: LinedUp,
    /// Waited on before the receive cycle ends and before a far end sees a
    /// Message of it: the Publication is answered before its sync.
    pub durable: Durable,
}

/// What a Publication is written with: Xmip Storage, how its identifiers
/// are minted, the clock, who its audit record says it came from, the
/// node's send step and its Send Ports.
pub struct Publisher<'a> {
    pub storage: &'a dyn XmipStorage,
    pub ids: &'a dyn IdGenerator,
    pub clock: &'a dyn Clock,
    pub origin: &'a Origin,
    pub send: &'a SendStep,
    pub sends: &'a Sends,
    /// The cluster its sequences are named in (`crate::sequence`).
    pub cluster: &'a str,
}

impl fmt::Debug for Publisher<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Publisher")
            .field("origin", self.origin)
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
}

/// A Journey routing created: the Subscription that matched and
/// where the Message leads on it — a Send Port, a Work Process, or a Send
/// Port Group no Application of this node declares.
#[derive(Clone, Debug)]
pub struct Created {
    pub journey: XmipJourneyStanding,
    pub subscription: String,
    pub to: Subscriber,
}

/// What a Journey is created with, gathered before it is made: where its
/// Stream came in, its Send Port Group's delivery and the places its Message
/// takes. Once made ([`Creation::created`]) nothing of it changes.
#[derive(Clone, Debug)]
pub struct Creation {
    pub journey: XmipJourneyCreation,
    pub subscription: String,
    pub to: Subscriber,
    /// The Send Port Group it is created through, where its Subscription
    /// routes to one (`crate::sequence::delivered`).
    pub group: Option<String>,
}

impl Creation {
    /// The Journey made of it.
    #[must_use]
    pub fn created(self) -> Created {
        Created {
            journey: XmipJourney::create(self.journey).into(),
            subscription: self.subscription,
            to: self.to,
        }
    }
}

/// The Send Port Group a Journey of a Message routed to `destination` is
/// created through, where it is one.
pub(crate) fn through(destination: &Subscriber) -> Option<String> {
    match destination {
        Subscriber::SendGroup(group) => Some(group.clone()),
        Subscriber::SendPort(_) | Subscriber::WorkProcess(_) => None,
    }
}

/// A Journey for every Subscription `routing` matched and every Send Port
/// `pickup` says it reaches — one per Port of a Send Port Group, each led
/// to its Port (`runtime-model.md` section 10: *A Send Port Group is only a
/// named set: routing already made one Journey per Send Port in it*) — in
/// the order they were asked, holding `held`, caused by that Subscription,
/// at depth zero, its identifier minted by `ids`: at a Publication,
/// and at a Replay from the Dead Message Queue.
pub(crate) fn created(
    routing: &Routing,
    pickup: &Pickup,
    held: XmipJourneyMessageRef,
    ids: &dyn IdGenerator,
) -> Vec<Creation> {
    let mut created = Vec::new();
    for matched in &routing.matches {
        let name = &matched.subscription_id;
        let cause = match &matched.destination {
            Subscriber::WorkProcess(process) => ChainCause::process(name, process),
            Subscriber::SendPort(_) | Subscriber::SendGroup(_) => ChainCause::subscription(name),
        };
        let group = through(&matched.destination);
        let create = |cause: ChainCause, group: Option<String>, to: Subscriber| {
            let id = XmipJourneyId::new(ids.next_u128());
            let mut journey = XmipJourneyCreation::matched(id, cause, held)
                .with_context(matched.journey.shared());
            journey.publisher = Some(pickup.node().to_string());
            if let Subscriber::SendPort(port) = &to {
                journey.send_port = Some(port.clone());
            }
            Creation {
                journey,
                subscription: name.clone(),
                to,
                group,
            }
        };
        // Every Send Port it reaches but the last given a copy of its cause
        // and its Group, in their order; the last takes them.
        let mut reaches = pickup.reaches(name, &matched.destination);
        let last = reaches.pop();
        for to in reaches {
            created.push(create(cause.clone(), group.clone(), to));
        }
        if let Some(to) = last {
            created.push(create(cause, group, to));
        }
    }
    created
}

/// Publication's write, through `publisher`: `message`'s record, a Journey
/// for every Subscription `routing` matched over `promoted`, what arrival
/// promoted of it — the places its Journeys take read from it too, so the
/// Message is promoted once — and every Send Port it reaches
/// (`created`), those of them
/// `pickup` says a Subscription holds, the rest each in the queue of where
/// it leads, to be sent — claimed by this node where it sends it
/// ([`SendStep::line_up`]) — each with what `body` says is kept beside it,
/// and the audit record of the Publication, as one write, all or nothing,
/// answered before its sync and durable once its [`Durable`] says
/// (`XmipStorage::publish`). Nothing is sent here: the receive cycle ends
/// once this write is durable, and the acknowledgement; once it is, the
/// caller tells `pickup` ([`Pickup::published`]). No Journey where nothing matched: the
/// Message is kept with its entry in the node's Dead Message Queue — its
/// receive context, `unmatched`, every Subscription's decline and `body` —
/// in the same write (`runtime-model.md` section 9).
///
/// # Errors
///
/// In words, where Xmip Storage did not take it: the receive cycle has
/// failed, nothing is held or kept, and the sender is not acknowledged.
pub fn publish(
    publisher: &Publisher<'_>,
    pickup: &Pickup,
    (location, received): (&str, (Received, Vec<Hold>)),
    (message, promoted): (&XmipMessage, &Promoted),
    routing: &Routing,
    unmatched: &Unmatched<'_>,
    body: impl FnOnce() -> Vec<u8>,
) -> Result<Published, String> {
    let (publication, mut planned) = plan(
        publisher,
        pickup,
        (location, received),
        (message, promoted),
        routing,
        unmatched,
        body,
    )?;
    commit(publisher, publication, &mut planned, None)?;
    Ok(planned)
}

pub(crate) fn plan(
    publisher: &Publisher<'_>,
    pickup: &Pickup,
    (location, received): (&str, (Received, Vec<Hold>)),
    (message, promoted): (&XmipMessage, &Promoted),
    routing: &Routing,
    unmatched: &Unmatched<'_>,
    body: impl FnOnce() -> Vec<u8>,
) -> Result<(Publication, Published), String> {
    let held = XmipJourneyMessageRef {
        message_id: message.message_id(),
        stream_id: message.sections()[0].stream().id(),
    };
    let (received, places) = received;
    // Every Journey born from the Stream says where it came in and which
    // sequences its Stream holds a place in (`crate::sequence`).
    let mut creation = created(routing, pickup, held, publisher.ids);
    for one in &mut creation {
        one.journey.received = Some(received.clone());
    }
    // The members of each delivery by a Send Port Group naming a
    // Correlation know their delivery (`crate::sequence::delivered`).
    crate::sequence::delivered(publisher.sends, &mut creation, publisher.ids);
    // A Stream holding sequences end to end has its Messages take no place
    // where they are bound yet: each takes its places once its Stream heads
    // its own, so destinations hold Streams in the order they are let
    // through (`crate::sequence::take_late`). One holding none takes them
    // now, in this write.
    let send_places = if received.sequences.is_empty() {
        crate::sequence::places(publisher.cluster, publisher.sends, &mut creation, promoted)?
    } else {
        Vec::new()
    };
    let created: Vec<Created> = creation.into_iter().map(Creation::created).collect();
    // What the write keeps at the end of each queue: what a Subscription
    // holds, each Message lined up with what is kept beside it, and the
    // Stream's places — moved in, never copied.
    let (holding, lined, mut waiting, dead) = if created.is_empty() {
        let now = publisher.clock.unix_timestamp_nanos();
        let at = (pickup.node(), location, now);
        // A Replay creates its Journeys holding no place of the Stream's.
        let kept = crate::sequence::Kept::write(std::iter::empty(), &body());
        let entry = dead_message::entry(at, held, routing, unmatched, kept);
        (
            Holding::default(),
            LinedUp::default(),
            Vec::new(),
            Some(entry),
        )
    } else {
        // Beside each, the places it holds: what a step reads its queue by
        // (`crate::sequence::Kept`).
        let identity = body();
        let streamed = crate::sequence::streamed(Some(&received));
        let holding = pickup
            .holding(&created, promoted, || {
                crate::sequence::Kept::write(streamed, &identity)
            })
            .measured(message.length());
        let departing = holding.departing(&created);
        let lined = (publisher.send).line_up(publisher.sends, &departing, publisher.ids);
        let mut waiting = holding.holds().to_vec();
        waiting.extend(lined.holds(&departing, &identity));
        waiting.extend(places);
        (holding, lined, waiting, None)
    };
    waiting.extend(send_places);
    let record = super::message_record(message);
    let said = (publisher.ids, publisher.clock, publisher.origin);
    let mut audit = audited(said, location, message, &created, &pickup.versions);
    // The Message spelled out in its audit record, and its Stream's bytes
    // kept beside it by the audit keeper (ADR-0070).
    audit.audited = Some(super::audited(message, &record.body));
    let publication = Publication {
        message: record,
        journeys: created
            .iter()
            .map(|one| super::journey_record(&one.journey))
            .collect(),
        held: waiting,
        audit,
        dead,
        claims: lined.claims(),
        lease_nanos: xcore::clock::nanos_u64(publisher.send.lease()),
        // Received here: the first step its Message took, kept as its hop
        // with the Receive Port the Location is at (open problem 445).
        hop: Some(Hop {
            step: Step::Received,
            node: pickup.node().to_string(),
            definition: location.to_string(),
            port: received.port,
        }),
    };
    Ok((
        publication,
        Published {
            journeys: created.into_iter().map(|one| one.journey).collect(),
            holding,
            lined,
            durable: Durable::kept(),
        },
    ))
}

pub(crate) fn commit(
    publisher: &Publisher<'_>,
    publication: Publication,
    planned: &mut Published,
    source: Option<crate::message_path::Source>,
) -> Result<bool, String> {
    publisher.send.carry_crossed(publisher.storage);
    let id = publication.message.message;
    let answer = match source {
        Some(record) => record.publish(publication.into()),
        None => publisher
            .storage
            .publish(publication)
            .map(|(claims, durable)| (Some(claims), durable)),
    };
    let (holds, durable) = answer.map_err(|why| {
        publisher.send.withdrawn(&planned.lined);
        format!("Xmip Storage did not take the Publication of the Message {id}: {why}")
    })?;
    let Some(holds) = holds else {
        publisher.send.withdrawn(&planned.lined);
        durable.wait().map_err(|why| why.to_string())?;
        return Ok(false);
    };
    publisher.send.confirmed(&mut planned.lined, &holds);
    planned.durable = durable;
    Ok(true)
}
