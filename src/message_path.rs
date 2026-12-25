//! What both halves of the path need, and neither owns.
//!
//! Arrival and departure are mirror images and share one runtime. Putting the
//! shared thing here keeps `arrival.rs` and `departure.rs` about what happens
//! rather than about what is wired up. [`carry`] is the receive cycle: one
//! Stream in, arrival — its Stream into the Ledger once the transport gates
//! have passed — routing, and Publication into the Ledger. What it returns
//! says whether the receive cycle finished ([`Carried::cycle`]), so the
//! Receive Location acknowledges the sender, or not. Departure is the send
//! step's, from the Ledger ([`crate::send_step`]).

use std::sync::Arc;

use authenticate::{Authenticator, PartyRegistry};
use authorize::Authorizer;
use identify::{MessageIdentifier, TransportIdentifier};
use journey::Journey;
use message::MessageTreatment;
use persist::storage::XmipStorage;
use receive::ReceivedStream;
use route::{Gathering, Subscription};
use xaudit::origin::Origin;
use xcore::{Clock, IdGenerator};
use xfirewall::Direction;

use crate::arrival::arriving;
use crate::budget::NodeBudget;
use crate::crossed;
use crate::dead_message::Unmatched;
use crate::ledger::{self, Published};
use crate::outcome::Arrived;
use crate::pickup::Pickup;
use crate::receiving::ReceiveGate;
use crate::send_step::SendStep;
use crate::sending::Sends;
use crate::sequence;
use crate::work_step::WorkStep;

/// Everything the message path needs that is not the Message itself, built
/// once as a node starts and shared by every Receive Location it runs.
pub struct Runtime<'a> {
    pub ids: &'a dyn IdGenerator,
    pub authenticators: &'a [&'a dyn Authenticator],
    pub parties: &'a dyn PartyRegistry,
    pub subscriptions: &'a [Subscription],

    /// Every name the Subscriptions' filters use, compiled once, when the
    /// Runtime is built, through the route technologies loaded
    /// (`Gathering::of`): each reads the properties its prefix names in a
    /// filter, `header:`, `party:` and the rest (ADR-0046). A bare name is
    /// context and needs none of them. A node refuses to start while a name
    /// does not compile (ADR-0066 clause 1); a gathering used without asking
    /// refuses each Message at arrival instead.
    pub gathering: &'a Gathering,
    pub treatment: MessageTreatment,

    /// The node's Send Locations, each with the transport built for it once,
    /// by the Send Port name routing resolves, and its Send Ports' policy.
    pub sends: &'a Sends,

    /// The node's send step: what a Publication claims it hands to it, and
    /// it sends every Message this node sends from the Ledger
    /// ([`crate::send_step`]).
    pub send: &'a SendStep,

    /// The node's Work Process step: what it runs of the Messages bound for
    /// a Work Process, a turn of its Instance at a time
    /// ([`crate::work_step`]).
    pub work: &'a WorkStep,

    /// What the node holds at once beside each pool's own bound: the
    /// arrivals its Receive Locations carry and their bytes, and the bytes
    /// its sends hold ([`crate::budget`]).
    pub budget: &'a NodeBudget,

    /// The first gate, before a Message exists.
    pub transport_identifiers: &'a [&'a dyn TransportIdentifier],

    /// The first gate again, after one does. ADR-0013 runs it twice because the
    /// two layers become readable at different moments, not because they are two
    /// different questions.
    pub message_identifiers: &'a [&'a dyn MessageIdentifier],

    /// The policies consulted before any work is done, at every point.
    pub policies: &'a [&'a dyn Authorizer],

    /// Read at each gate rather than once. A Message may wait days between
    /// arriving and sending, and both gates need to know when they are.
    pub clock: &'a dyn Clock,

    /// Xmip Storage, the doorway to the Ledger: every Stream permitted in is
    /// written there in chunks, and every Publication's Message and
    /// Journeys, durably, before the receive cycle finishes
    /// ([`crate::ledger`]).
    pub storage: &'a Arc<dyn XmipStorage>,

    /// The size a Stream is written to the Ledger in ([`ledger::CHUNK`]).
    pub chunk: usize,

    /// Where the node's audit records say they came from: a Publication's
    /// among them.
    pub origin: &'a Origin,
}

impl std::fmt::Debug for Runtime<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("subscriptions", &self.subscriptions.len())
            .field("chunk", &self.chunk)
            .finish_non_exhaustive()
    }
}

impl Runtime<'_> {
    /// This Runtime over `statement`, the Xmip Storage one statement is
    /// bound to (`persist::storage::statement`): every write a receive
    /// cycle or a Work Process's turn makes on the one Storage node whose
    /// sync makes its unsynced chunks durable with it.
    #[must_use]
    pub fn over<'b>(&'b self, statement: &'b Arc<dyn XmipStorage>) -> Runtime<'b> {
        Runtime {
            storage: statement,
            ..*self
        }
    }

    /// `promoted` routed over the node's Subscriptions, for a Message of
    /// `length` bytes: one over the node's ceiling is large, and matches
    /// only a destination that takes large Messages, every other match
    /// declined in words (`crate::sending::large_only`; open problem 256).
    #[must_use]
    pub fn route(&self, promoted: &route::Promoted, length: u64) -> route::Routing {
        crate::sending::large_only(
            route::publish(promoted, self.subscriptions),
            length,
            self.budget.ceiling,
            |to| self.sends.takes_large(to),
        )
    }
}

/// How a receive cycle ended, which is what the sender is told: only a
/// completed one is acknowledged (`runtime-model.md` section 5: *The sender
/// is acknowledged after the whole receive cycle*).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiveCycle {
    /// Accepted and durable: the Stream, the Message and its Journeys are
    /// in the Ledger. Acknowledge it.
    Completed,
    /// Refused at a gate: nothing is kept before Message creation, and the
    /// sender is refused, not acknowledged.
    Refused,
    /// Permitted and not kept: Xmip Storage did not take it, or the Stream
    /// could not be read. Not acknowledged, so the sender sends again.
    Failed,
}

/// What became of one Stream: its arrival, the Journeys its Publication
/// opened — none when it was refused, failed or unroutable — and how many
/// paused Subscriptions held it. Where each goes is the send step's.
#[derive(Debug)]
pub struct Carried {
    pub arrived: Arrived,
    /// Paused Subscriptions that matched it and hold its Message in the
    /// Ledger (ADR-0013, amendment 2026-09-30).
    pub held: usize,
    /// The Journeys its Publication wrote to the Ledger, one per matched
    /// Subscription; none where it was refused, failed or matched nothing.
    pub journeys: Vec<Journey>,
    /// Original identifiers to reconcile after Storage recovery, before a
    /// source retries a failed single-Message Publication. Never an acknowledgement.
    pub unconfirmed: Option<AttemptedPublication>,
}

mod source;
pub(crate) use source::Source;
pub use source::carry_record;
mod attempted;
pub use attempted::AttemptedPublication;

impl Carried {
    /// How the receive cycle ended: whether to acknowledge the sender.
    #[must_use]
    pub const fn cycle(&self) -> ReceiveCycle {
        match self.arrived {
            Arrived::Routed { .. } | Arrived::Unroutable { .. } | Arrived::Debatched { .. } => {
                ReceiveCycle::Completed
            }
            Arrived::Refused { .. } => ReceiveCycle::Refused,
            Arrived::Failed { .. } => ReceiveCycle::Failed,
        }
    }
}

/// One Stream through the receive cycle: arrival at `gate` — the Stream
/// into the Ledger once its transport gates pass — routing, and the
/// Publication into the Ledger, with what a paused Subscription of
/// `pickup`'s holds and every other Message in the queue of where it
/// leads. **The cycle sends nothing** (`runtime-model.md` section 5): it
/// ends at the Publication's durable write, and the Messages this node
/// claimed in it are handed to its send step, which sends them from there.
pub fn carry(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    received: ReceivedStream,
) -> Carried {
    carry_reserved(runtime, pickup, gate, received, None, None, None)
}

pub(crate) fn carry_reserved(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    received: ReceivedStream,
    reserved: Option<xcore::MessageId>,
    record: Option<[u8; 32]>,
    checkpoint: Option<Box<([u8; 32], String)>>,
) -> Carried {
    // One statement, one Storage node: the Stream's chunks, the Publication
    // and its Journeys (the owner, 2026-10-03).
    let statement = persist::storage::statement(runtime.storage);
    let runtime = &runtime.over(&statement);
    // What reached the node crossed the firewall: one attempt let through.
    let attempt = crossed::Attempt {
        direction: Direction::Inbound,
        address: &received.source_uri,
        location: &gate.location,
        refused: false,
    };
    let at = runtime.clock.unix_timestamp_nanos();
    runtime.send.crossed().attempted(&attempt, at);
    let mut input = Source::new(record, Arc::clone(runtime.storage));
    input.checkpoint = checkpoint;
    let mut source = Some(input);
    let arrived = arriving(runtime, gate, received, Some(pickup), reserved, &mut source);
    let arrived = if matches!(arrived, Arrived::Refused { .. })
        && let Some(record) = &source
        && let Err(why) = record.retain_refusal()
    {
        Arrived::Failed {
            reason: why.to_string(),
        }
    } else {
        arrived
    };
    if let Arrived::Debatched {
        staged, children, ..
    } = &arrived
    {
        if let Some(summary) = &staged.summary {
            return Carried {
                held: summary.held,
                unconfirmed: None,
                arrived,
                journeys: Vec::new(),
            };
        }
        return match batch::publish(runtime, pickup, gate, staged, children, source) {
            Ok((held, journeys)) => Carried {
                unconfirmed: None,
                arrived,
                held,
                journeys,
            },
            Err(reason) => Carried {
                unconfirmed: None,
                arrived: Arrived::Failed { reason },
                held: 0,
                journeys: Vec::new(),
            },
        };
    }
    let mut unconfirmed = None;
    let (arrived, published) = published(runtime, pickup, gate, arrived, source, &mut unconfirmed);
    let Some((message, published)) = published else {
        return Carried {
            unconfirmed,
            arrived,
            held: 0,
            journeys: Vec::new(),
        };
    };
    let Published {
        journeys,
        holding,
        lined,
        durable,
    } = published;
    // Handed on as soon as it is decided, so a send that holds its far end
    // back is written while the Ledger syncs (ADR-0018, amendment
    // 2026-10-20); the cycle itself ends once the Publication is durable.
    if let Arrived::Routed { work, facts, .. } = &arrived {
        // A Message bound for a Work Process this node runs is read now.
        for &(_, queue) in &lined.queued {
            runtime.work.ask(queue);
        }
        runtime.send.handed(lined, &journeys, work, facts, &durable);
    } else {
        runtime.send.withdrawn(&lined);
    }
    if let Err(why) = durable.wait() {
        let reason = format!("Xmip Storage did not keep the Publication: {why}");
        return Carried {
            unconfirmed: Some(AttemptedPublication::new(message, &journeys)),
            arrived: Arrived::Failed { reason },
            held: 0,
            journeys: Vec::new(),
        };
    }
    pickup.published(&holding);
    Carried {
        unconfirmed: None,
        arrived,
        held: holding.holds().len(),
        journeys,
    }
}

/// Publication into the Ledger of what arrival published: the Message
/// record, its Journeys, what a paused Subscription holds — or, where
/// nothing matched, its Dead Message Queue entry — and the audit record,
/// durable, or the cycle failed.
fn published(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    arrived: Arrived,
    source: Option<Source>,
    unconfirmed: &mut Option<AttemptedPublication>,
) -> (Arrived, Option<(xcore::MessageId, Published)>) {
    if matches!(arrived, Arrived::Refused { .. } | Arrived::Failed { .. }) {
        return (arrived, None);
    }
    let publisher = publisher(runtime);
    match plan(&publisher, pickup, gate, &arrived).and_then(|(write, mut planned)| {
        let message = write.message.message;
        match ledger::commit(&publisher, write, &mut planned, source) {
            Ok(true) => Ok(Some((message, planned))),
            Ok(false) => Ok(None),
            Err(reason) => {
                *unconfirmed = Some(AttemptedPublication::new(message, &planned.journeys));
                Err(reason)
            }
        }
    }) {
        Ok(written) => (arrived, written),
        Err(reason) => (Arrived::Failed { reason }, None),
    }
}

mod batch;

pub(crate) fn publisher<'a>(runtime: &'a Runtime<'_>) -> ledger::Publisher<'a> {
    ledger::Publisher {
        storage: runtime.storage.as_ref(),
        ids: runtime.ids,
        clock: runtime.clock,
        origin: runtime.origin,
        send: runtime.send,
        sends: runtime.sends,
        cluster: runtime.work.cluster(),
    }
}

pub(crate) fn plan(
    publisher: &ledger::Publisher<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    arrived: &Arrived,
) -> Result<(persist::storage::Publication, Published), String> {
    // The Message is promoted once, at arrival: its sequences' keys and
    // its Publication's places read what arrival promoted.
    let ((work, facts, routing, promoted), unmatched) = match &arrived {
        Arrived::Routed {
            work,
            facts,
            routing,
            promoted,
            ..
        } => ((work, facts, routing, promoted), Unmatched::default()),
        Arrived::Unroutable {
            work,
            facts,
            routing,
            promoted,
            ..
        } => (
            (work, facts, routing, promoted),
            Unmatched {
                promoted: Some(promoted),
                facts: Some(facts),
            },
        ),
        _ => return Err("only a validated Message can be published".into()),
    };
    let (message, location) = (&work.message, &gate.location);
    // Where its Stream came in, and its places in the sequences it holds
    // end to end, its own Receive Location's by default (`sequence`).
    let points = (
        location.as_str(),
        gate.port.as_str(),
        gate.points.as_slice(),
    );
    let received = sequence::received(publisher.cluster, points, (message, promoted))?;
    ledger::plan(
        publisher,
        pickup,
        (location, received),
        (message, promoted),
        routing,
        &unmatched,
        || facts.record(),
    )
}
