//! A Message a scan found, claimed: on a send thread, so a backlog's claims
//! share their commits, or, on a Destination naming a Correlation, in the
//! scan, in its queue's order. Claimed ahead of its sync, then read with
//! its place under the readable claim, and owned by this node in the place
//! the Send pool admitted for it — or given back, and why.

use context::IdentityFacts;
use persist::storage::{Claim, Durable};
use route::Subscriber;
use xcore::XmipJourneyId;
use xcore::clock::{between, nanos};
use xcore::told::told;

use super::found::Found;
use super::steps::{Step, Steps};
use super::under_claim::{Under, under_claim};
use super::{Departure, Owned};
use crate::budget::Lane;
use crate::departure::Progress;
use crate::generation::ReceivedWork;
use crate::message_path::Runtime;
use crate::sequence::Queued;

/// A Message a scan found that no live claim holds: where it leads, where
/// it stands in its queue, what is kept beside it, and what finding it
/// took.
pub(super) struct Unclaimed {
    pub(super) to: Subscriber,
    /// Its Send Port's lane, the one its place was admitted in.
    pub(super) lane: Lane,
    pub(super) spot: Spot,
    pub(super) steps: Steps,
}

impl Unclaimed {
    /// Where it stands in its queue.
    pub(super) const fn spot(&self) -> &Spot {
        &self.spot
    }
}

/// Where a Message a scan took up stands in its queue: its Journey, its
/// queue, its due time as the queue's index keeps it and its place there,
/// and, where the step's heads took it up, as they keep it — what it is let
/// go of by where it is not claimed here after all
/// ([`super::SendStep::untake`]), or once its send settles.
#[derive(Clone, Debug)]
pub(super) struct Spot {
    pub(super) id: XmipJourneyId,
    pub(super) queue: u128,
    pub(super) at: (u64, u64),
    pub(super) kept: Option<Queued>,
}

/// Why a Message a scan took up was not claimed here after all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Untaken {
    /// Another holds it, it is not to be sent, or it moved: the reads of its
    /// queue go on past it.
    Passed,
    /// No claim answer, including a preference change before asking.
    /// Resume the queue from this entry.
    Unanswered,
}

/// `unclaimed`, on a destination naming a Correlation, claimed and its
/// places taken where it still waits for them and its Stream heads.
pub(super) fn placed(runtime: &Runtime<'_>, unclaimed: &Unclaimed) -> Result<Departure, Untaken> {
    let mut departure = take(runtime, unclaimed)?;
    if crate::sequence::waits_for_places(runtime.sends, &departure.work.journey, &departure.to) {
        // Behind another Stream or not, its pass says: one still waiting
        // for its places is passed, its claim given back.
        #[expect(
            clippy::let_underscore_must_use,
            reason = "its pass reads its sequences again and says what came of them, Xmip \
                      Storage not answering among it"
        )]
        let _ = crate::sequence::heading(
            runtime.storage.as_ref(),
            (runtime.work.cluster(), runtime.sends, runtime.gathering),
            (
                &mut departure.work.journey,
                &departure.work.message,
                &departure.to,
            ),
            (&departure.claim, runtime.send.lease()),
        );
    }
    Ok(departure)
}

/// `unclaimed` claimed, then read: owned and ready to send, or why not —
/// its place then the caller's to give back
/// ([`super::SendStep::untake`]).
///
/// # Errors
///
/// Where another holds it, it is not to be sent, or Xmip Storage did not
/// answer ([`Untaken`]).
pub(super) fn take(runtime: &Runtime<'_>, unclaimed: &Unclaimed) -> Result<Departure, Untaken> {
    let Unclaimed {
        to,
        lane,
        spot,
        steps,
    } = unclaimed;
    let mut steps = steps.clone();
    steps.taken_up();
    let place = (spot.id, spot.at.1);
    match claimed_first(runtime, (to, spot.queue), place, &mut steps) {
        Taken::One(one) => Ok(owned(runtime.send, (to, *lane), spot, (*one, steps))),
        Taken::Passed => Err(Untaken::Passed),
        Taken::Unanswered => Err(Untaken::Unanswered),
    }
}

/// What a claim took, owned by this node in the place admitted for it, as
/// the departure it is sent as, with what its send took so far: its claim
/// surely held a lease from when it was asked, where it stands in its queue
/// known.
fn owned(
    step: &super::SendStep,
    (to, lane): (&Subscriber, Lane),
    spot: &Spot,
    (one, steps): (Took, Steps),
) -> Departure {
    let (work, facts, (claim, durable), asked) = one;
    let departure = Departure {
        progress: Progress::of(work.journey.attempts()),
        work,
        facts,
        to: to.clone(),
        lane,
        queue: spot.queue,
        claim,
        until: asked.saturating_add(nanos(step.lease)),
        durable: Some(durable),
        handed: false,
        spent: None,
        measured: None,
        steps,
    };
    let mut owning = Owned::of(&departure);
    owning.at = Some(spot.at);
    owning.kept.clone_from(&spot.kept);
    step.own(spot.id, owning);
    departure
}

/// What a claim took: the Journey and its Message, the identity it arrived
/// with, the claim with when it is durable, and when the claim was asked.
type Took = (ReceivedWork, IdentityFacts, (Claim, Durable), i128);

impl super::SendStep {
    /// The Message at `place` in `queue` passed over by every scan after.
    fn passed(&self, queue: u128, place: (XmipJourneyId, u64)) {
        self.lock().passed.entry(queue).or_default().insert(place);
    }
}

/// What a scan made of one entry.
enum Taken {
    One(Box<Took>),
    Passed,
    /// No answer or the executor yielded before asking. Retry this entry.
    Unanswered,
}

/// An entry of a queue, at its `place`, bound for `to`: claimed ahead of
/// its sync, then read with its place under the readable claim
/// ([`under_claim`]), each timed in `steps`: the claim's answer, never its
/// sync, which the send waits on before its far end sees anything (ADR-0018,
/// amendment 2026-11-12).
fn claimed_first(
    runtime: &Runtime<'_>,
    (to, queue): (&Subscriber, u128),
    place: (XmipJourneyId, u64),
    steps: &mut Steps,
) -> Taken {
    let step = runtime.send;
    if step
        .preference
        .as_ref()
        .is_some_and(|p| !p.sends(to.name()))
    {
        return Taken::Unanswered;
    }
    let id = place.0;
    let token = runtime.ids.next_u128();
    let asked = step.clock.monotonic_nanos();
    // Asked again under the one token, so a claim whose answer was lost is
    // the claim answered (`super::asking`).
    let claimed = step.answered(
        || true,
        || step.storage.claim_ahead(id, &step.node, token, step.lease),
    );
    steps.set(Step::Claim, between(asked, step.clock.monotonic_nanos()));
    let (claim, durable) = match claimed {
        Ok((Some(claim), durable)) => (claim, durable),
        Ok((None, _)) => return Taken::Passed,
        Err(_) => return Taken::Unanswered,
    };
    let under = under_claim(runtime, queue, place, (step.clock.as_ref(), steps));
    if let Under::Waiting(found, _) = under {
        let (work, facts) = *found;
        return Taken::One(Box::new((work, facts, (claim, durable), asked)));
    }
    // Given back once durable, so the claim's word is read, never dropped.
    #[expect(
        clippy::let_underscore_must_use,
        reason = "only waited for: the release after it meets a sync that failed"
    )]
    let _ = durable.wait();
    told(
        step.answered(|| true, || step.storage.release(&claim)),
        "a claim a scan took and did not send on given back",
    );
    match under {
        Under::Waiting(_, _) | Under::Moved | Under::Failed => Taken::Passed,
        Under::NotDue(at) => {
            step.not_due((to.name(), queue), at);
            Taken::Passed
        }
        Under::Not(Found::Unreadable(why)) => {
            step.passed(queue, place);
            step.failed(&format!(
                "the Message of the Journey {id} is not sent: {why}"
            ));
            Taken::Passed
        }
        Under::Not(_) => {
            step.passed(queue, place);
            Taken::Passed
        }
        Under::Unanswered(_) => Taken::Unanswered,
    }
}
