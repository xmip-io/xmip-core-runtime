//! The departure path: what a Host Service does with a Message that is going
//! somewhere.
//!
//! The mirror of [`crate::arrival`], and the same shape. A Stream arrives at a
//! Receive Location; a Message departs from a Send Location. Both are gated,
//! both are recorded, and the vocabulary is deliberately symmetric because an
//! operator watching an estate is reading one board.
//!
//! ```text
//! a Message's destination   its Send Port: a Group's Journeys one per Port
//!   -> resolve   its Send Locations on this node, in configured order
//!   -> authorize may this identity still send, now
//!   -> identity  whose identity Xmip presents, per ADR-0006
//!   -> depart    through the Location's transport, built once
//! ```
//!
//! Authorization runs again here rather than being inherited from arrival.
//! Time has passed — a Process may have waited days for a human — and what was
//! true then is never a license to act now.
//!
//! **One pass, never a wait.** [`depart_to`] tries the Port once on its
//! active Send Location and fails over at once where the Port says so; a
//! Location that may be tried again after its backoff is left waiting in
//! the [`Progress`] the send step keeps — the Journey's `attempts` in the
//! Ledger, so its count survives a restart — never slept on here
//! (`runtime-model.md` section 10: *A retry waiting for its backoff holds no
//! thread*). The Journey's identifier goes with every send, the key an
//! endpoint that deduplicates delivers it once by (section 15).
//!
//! **No attempt without the claim.** Before each Location is tried, the
//! send step is asked whether the Message's claim is still surely this
//! node's; where it is not — found another's, or unconfirmed for longer
//! than its lease — the pass stops, and no Location is tried again from
//! here (section 10, *Corrected 2026-10-06*). It is asked again once the
//! Message is authorized and its bytes have room, before the transport is
//! called, and once more as its first byte would go — after a transport that
//! gathers has read the Message whole (`transport::Outgoing::checked`) — so
//! a claim lost while a send waited, or while a large payload was read,
//! starts no send. A send already under way goes on: its Journey's
//! identifier lets the far end deduplicate it.
//!
//! **The Message is never read whole here** (open problem 38, 2026-10-19).
//! The transport is handed it as the Ledger keeps it, a chunk at a time
//! (`transport::Outgoing`), each chunk read once for every departure of
//! the same Stream on this node keeping up (`crate::stream_share`); a
//! transport that streams writes it on as it reads, one whose protocol
//! needs the whole body gathers it and says so (`transport::Sending`). What
//! the send holds, by that, is held within the node's byte budget for sends
//! (`crate::budget`), beside the Send pool's count of Messages: a send with
//! no room waits for one, its claim renewed. Until 2026-10-19 each
//! departure read its Message whole before its transport sent it. A
//! transport that gathers takes a Message only up to the node's ceiling,
//! `[tuning] whole_chunks`: above it the send fails in words, for good, and
//! its Journey waits Failed for an operator's Resume or Dismiss (open problem
//! 38; the owner, 2026-12-02: *Yes, go ahead*).

use std::cell::Cell;
use std::io::Read;

use context::IdentityFacts;
use identity::authorize::{Action, Attempt, Decision, authorize};
use journey::Prepared;
use route::Subscriber;
use transport::error::TransportError;
use transport::{Outgoing, outgoing::Delivery};
use xcore::{XmipStreamId, clock::between, spent::on_io};

use crate::encoding::{Leaving, made_measured};
use crate::generation::ReceivedWork;
use crate::message_path::Runtime;
use crate::presenting::Presentation;
use crate::sending::{Destination, Port, Sending, Sends};

mod progress;

pub use progress::Progress;

/// What waits until a departure's Message is durable in the Ledger, and
/// why it could not be, in words.
pub type Kept<'a> = dyn Fn() -> Result<(), String> + 'a;

/// What became of one Message on its way out to one destination.
#[derive(Clone, Debug)]
pub enum Departed {
    Sent {
        to: Subscriber,
        /// What the Send Location presented (ADR-0019 clause 3; ADR-0006):
        /// whose, found at which level, and each identity by its mechanism,
        /// value and secret's name — never the secret — as its node
        /// resolved it and handed it to its transport.
        presented: Presentation,
    },
    /// Routing named a destination this node has no Send Location for.
    ///
    /// A Send Port bound to another node, or one no configuration gives a
    /// Location: the same class of mistake `never_satisfiable` catches on the
    /// receive side, found here at run time.
    NoSuchDestination { to: Subscriber },
    /// Routing matched a Work Process, and this runtime runs none yet: a
    /// Process is compiled at design time into a module a node loads
    /// (ADR-0066 clause 4).
    ProcessNotRun { to: Subscriber },
    /// Authorized to arrive, and not authorized to leave this way.
    ///
    /// The two are different questions and time may have passed between them.
    NotPermitted { to: Subscriber, decision: Decision },
    /// The transport tried and failed. `retryable` is the transport's answer,
    /// not the runtime's: only it knows whether a refused connection is a
    /// restart away from working.
    Failed {
        to: Subscriber,
        retryable: bool,
        delivery: Delivery,
        detail: String,
    },
}

impl Departed {
    #[must_use]
    pub const fn sent(&self) -> bool {
        matches!(self, Self::Sent { .. })
    }
}

/// One pass of a Message to `to`, its Send Port, unless it was sent or
/// given up already: tried once on its active Send Location, failing over
/// at once to the next where the Port's policy says `failover = "next"`,
/// `progress` keeping where it stands. The departures of this pass, one per
/// Location tried, each carrying the Journey's identifier as its
/// deduplication key. A Location that may be tried again is left waiting,
/// its backoff the send step's to keep. A Send Port Group is sent as one
/// Journey per Port, opened at its Publication, so one that reaches here is
/// declared by no Application of this node. `owned` says, before each
/// Location is tried and again just before its transport sends, whether the
/// Message is still this node's to send; the pass stops where it is not,
/// nothing more tried. `kept` waits until the Message is durable in the
/// Ledger: a far end sees nothing before (ADR-0018, amendment 2026-10-20).
pub fn depart_to(
    runtime: &Runtime<'_>,
    work: &ReceivedWork,
    facts: &IdentityFacts,
    to: &Subscriber,
    (progress, owned, kept): (&mut Progress, &dyn Fn() -> bool, &Kept<'_>),
) -> Vec<Departed> {
    if !progress.waiting() {
        return Vec::new();
    }
    progress.prepared.clear();
    match (to, runtime.sends.to(to)) {
        (Subscriber::SendPort(_), Destination::Ports(ports)) => {
            ports.first().map_or_default(|port| {
                depart_port(runtime, (work, facts), (to, port), (progress, owned, kept))
            })
        }
        (_, Destination::Process) => vec![Departed::ProcessNotRun { to: to.clone() }],
        _ => {
            progress.given_up = Some(format!(
                "no Send Port Group {} is declared on this node",
                to.name()
            ));
            vec![Departed::NoSuchDestination { to: to.clone() }]
        }
    }
}

/// One Port's part of a pass: its active Location tried, and the next
/// after it where it fails over — each only while `owned` says the Message
/// is still this node's. `to` is the Port, as routing named it.
fn depart_port(
    runtime: &Runtime<'_>,
    (work, facts): (&ReceivedWork, &IdentityFacts),
    (to, port): (&Subscriber, &Port<'_>),
    (standing, owned, kept): (&mut Progress, &dyn Fn() -> bool, &Kept<'_>),
) -> Vec<Departed> {
    let mut departed = Vec::new();
    loop {
        if !owned() {
            return departed;
        }
        let Some(sending) = port.locations.get(standing.location) else {
            standing.given_up = Some(format!("no Send Location for {to} on this node"));
            departed.push(Departed::NoSuchDestination { to: to.clone() });
            return departed;
        };
        let asked = (*sending, owned, kept, standing.fence);
        let prepared = &mut standing.prepared;
        let trying = runtime.clock.monotonic_nanos();
        let Some(one) = depart_one(runtime, (work, facts), to, asked, prepared) else {
            return departed;
        };
        standing.tries += 1;
        if let Departed::Sent { .. } = one {
            standing.sent = true;
            departed.push(one);
            return departed;
        }
        let said = said(std::slice::from_ref(&one));
        // A station may already have acted. An alternate Location would
        // replay the same operation just as surely as a transport retry.
        if matches!(
            one,
            Departed::Failed {
                delivery: Delivery::UnconfirmedNoReplay,
                ..
            }
        ) {
            standing.after = None;
            standing.given_up = Some(said);
            departed.push(one);
            return departed;
        }
        // Its Port's guards judge the try (ADR-0048, amendment 2026-11-14).
        let took = between(trying, runtime.clock.monotonic_nanos());
        standing.after = Sends::again(runtime.sends, port.name, (standing.tries, took), &one);
        departed.push(one);
        if standing.after.is_some() {
            return departed;
        }
        if port.fails_over() && standing.location + 1 < port.locations.len() {
            standing.location += 1;
            standing.tries = 0;
            continue;
        }
        standing.given_up = Some(said);
        return departed;
    }
}

/// One Location tried; nothing where the claim was lost before its
/// transport was reached, or what it is sent under was never durable. What
/// it came to names `to`, its own copy made only then. A Stream made for the
/// far end, by its steps or by its encoding, is added to `prepared`.
fn depart_one(
    runtime: &Runtime<'_>,
    (work, facts): (&ReceivedWork, &IdentityFacts),
    to: &Subscriber,
    (sending, owned, kept, fence): (&Sending, &dyn Fn() -> bool, &Kept<'_>, u64),
    prepared: &mut Vec<Prepared>,
) -> Option<Departed> {
    let location = &sending.configured;

    // Authorized again, now, against the clock. What receive concluded may be
    // days old by the time a Process finished waiting for a human. The
    // verdicts were held to their Receive Location's minimum as they arrived,
    // so what was taken there is taken here.
    let permitted = authorize(
        runtime.policies,
        facts,
        &Attempt::new(
            Action::Send,
            &location.name,
            runtime.clock.unix_timestamp_nanos(),
        ),
        context::OnMisalignment::Accept,
        context::Minimum::TAKEN,
    );

    if !permitted.allowed() {
        return Some(Departed::NotPermitted {
            to: to.clone(),
            decision: permitted,
        });
    }

    // What the send holds, within its lane's byte budget for sends — the
    // large lane's where its Send Port takes large Messages (open problem
    // 256): the whole Message where its transport gathers it — refused in
    // words above the node's ceiling, never held — a chunk or two where it
    // streams. A send with no room waits here for one.
    let length = work.payload_bytes();
    let steps = runtime.sends.steps(to, &location.name);
    // A step reads the Message whole, whatever its transport does.
    let gathered = steps.is_some() || sending.transport.sending().gathered();
    let lane = runtime.sends.lane(to);
    let held = match runtime.budget.hold_send(lane, length, gathered) {
        Ok(held) => held,
        Err(over) => return Some(Departed::unsent(to, false, over.to_string())),
    };

    // Seen by the far end only once what it is sent under — its Publication,
    // or its claim — is durable in the Ledger and its claim still this
    // node's: by a technology that holds its delivery back, as it delivers,
    // so its own work overlaps the Ledger's sync; by every other, before it
    // sends. Where either fails, nothing reached the far end and nothing is
    // counted (ADR-0018, amendments 2026-10-20 and 2026-11-12).
    let let_go = Cell::new(false);
    let durable = || {
        let kept = kept().and_then(|()| {
            owned()
                .ok_or("its claim is not surely this node's")
                .map_err(String::from)
        });
        let_go.update(|gone| gone || kept.is_err());
        kept.map_err(TransportError::retryable)
    };
    if sending.transport.holds_back().is_none() && durable().is_err() {
        return None;
    }

    // Asked again at the edge: the wait above may have outlasted the claim.
    if !owned() {
        return None;
    }
    // What leaves is the Message its steps make of it, and it is still the
    // Message routed: its identifier and its context go with it.
    let ceiling = runtime.budget.ceiling;
    let said = runtime.sends.encoding(to, sending);
    let made = match steps.map(|steps| steps.sent(runtime, &work.message, said, ceiling)) {
        None => None,
        Some(Ok(made)) => Some(made),
        Some(Err(why)) => return Some(Departed::unsent(to, why.retryable, why.detail)),
    };
    let share = runtime.send.share();
    let sections = work.message.sections();
    // Text its Send Location wants in another encoding is written so as it
    // is read, its length — and that it can be written so at all — known
    // before the far end sees a byte. Every other Message goes as it is.
    // What is made is measured whole, for the entry to prove what left.
    let leaving = Leaving::of(said, &work.message).filter(|_| made.is_none());
    let told = match (&leaving, &made) {
        (Some(leaving), _) => Some(leaving.measured(share, sections)),
        (None, Some((_, made))) => Some(made_measured(made)),
        (None, None) => None,
    };
    let told = match told.transpose() {
        Ok(told) => told,
        Err((retryable, detail)) => return Some(Departed::unsent(to, retryable, detail)),
    };
    let length = told.map_or(length, |(length, _)| length);
    // Prepared, it leaves as another Stream of the same Message; transformed,
    // as another Message.
    let made_as = match (&made, &leaving) {
        (Some((message, made)), _) => Some((*message, made.id())),
        (None, Some(_)) => Some((
            work.message.message_id(),
            XmipStreamId::new(runtime.ids.next_u128()),
        )),
        (None, None) => None,
    };
    if let (Some((message, made)), Some((length, digest)), Some(first)) =
        (made_as, told, sections.first())
    {
        prepared.push(Prepared {
            message,
            taken: first.stream().id(),
            made,
            length,
            digest,
        });
    }
    let key = work.journey.journey_id().to_string();
    let still = || {
        let still = owned();
        let_go.update(|gone| gone || !still);
        still
    };
    // The Message's context and identifier go with it, so a technology
    // that names what it writes reads the name the Message carries: a file
    // Send Location the name it was received under, else its pattern's or
    // the identifier (ADR-0024, amendments 2026-10-20 and 2026-10-21).
    let message = work.message.message_id().to_string();
    let delivery = Cell::new(Delivery::NotSent);
    let outgoing = Outgoing::new(length, || match (&made, &leaving) {
        (Some((_, made)), _) => Ok(made.reader()? as Box<dyn Read + '_>),
        (None, Some(leaving)) => Ok(leaving.reader(share, sections)),
        (None, None) => Ok(Box::new(share.sections(sections)) as Box<dyn Read + '_>),
    })
    .reporting(&delivery)
    .keyed(&key)
    .fenced(fence)
    .checked(&still)
    .kept_by(&durable)
    .carrying(work.message.context())
    .of_message(&message);
    // The send is the payload's I/O, not Xmip's own share
    // (`xcore::spent`): its far end written — synced and renamed into
    // place, for a file — and the Message read back from the Ledger as it
    // is written. Watched for a refusal met on its way: a firewall's, or a
    // folder's (`transport::refusal`).
    let deliver = || on_io(|| sending.transport.send_from(&sending.target, outgoing));
    let (sent, refused) = transport::refusal::watched(deliver);
    drop(held);
    // The claim lost while the Message was read, before its first byte
    // went, or what it is sent under never durable: nothing was sent, and
    // nothing more is tried from here.
    if let_go.get() {
        return None;
    }
    let tried = outcome::Tried {
        sending,
        delivery: delivery.get(),
        refused: refused && sent.is_err(),
    };
    Some(tried.departed(runtime, to, sent))
}

mod outcome;
pub use outcome::said;
