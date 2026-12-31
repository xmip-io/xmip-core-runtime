//! A Message a paused Subscription held, picked up once it is resumed
//! (ADR-0013, amendment 2026-09-30; `runtime-model.md` section 9).
//!
//! **Picked up is moved on.** A held Message goes where every Message that
//! is not held goes at its Publication: to the queue of the Send Port it
//! leads to, from which the send step sends it (`crate::send_step`). The
//! move is one hand-on under a claim — its place in the Subscription's
//! queue let go of, its place at the end of the Send Port's taken — so a
//! held Message is in one queue or the other, never both and never
//! neither. Where this node sends that Port and its Send pool admits it,
//! the claim is kept and the Message handed to the pool at once; otherwise
//! it waits in the Port's queue, unclaimed, for a node that sends it or for
//! room — a resume of a long hold never fills memory with it.
//!
//! **Everything is read back from the Ledger.** The Journey, its Message
//! and the Message's Stream were written by the receive; what the hold kept
//! beside the Message is the identity arrival concluded, in its one binary
//! form (`context::facts_record`), and it moves with it. So a Message held
//! before a restart, or on another node, departs as it would have then.
//! Departure authorizes again, now, as it always does. A read or a write
//! Xmip Storage did not answer leaves it, and everything after it in its
//! queue, to be read again from its place, so nothing is passed over that
//! was not read.

use journey::XmipJourneyStanding;
use persist::storage::{Claim, HandOn, Hold};
use xcore::told::told;

use crate::debugging::PausedHere;
use crate::departure::Progress;
use crate::message_path::Runtime;
use crate::pickup::{Pickup, Released};
use crate::send_step::{self, Departure, read};
use crate::stopping::Stopping;

/// The most held Messages taken at once.
const MOST: usize = 64;

/// What the node picks up, as it is let go of, until it stops. A
/// Subscription whose held Message is to be read again has the rest of
/// what it let go of this time read again too, so its order holds. It
/// waits for a resume or a hold, and the node's stop ends the wait: it looks
/// at nothing meanwhile.
pub(crate) fn pick_up_released(runtime: &Runtime<'_>, pickup: &Pickup, stopping: &Stopping) {
    while !stopping.raised() {
        let mut stalled: Vec<String> = Vec::new();
        for released in pickup.awaited(MOST) {
            if stalled.contains(&released.subscription) {
                pickup.again(&released);
                continue;
            }
            if pick_up(runtime, pickup, &released).is_err() {
                pickup.again(&released);
                stalled.push(released.subscription);
            }
        }
    }
}

/// Pick up `released`: its Message moved from its Subscription's queue to
/// the queue of where it leads, in one hand-on, and handed to the send step
/// where this node sends it. One the Ledger holds no Message to send for is
/// audited and passed over, still held, for an operator.
///
/// # Errors
///
/// In words, where Xmip Storage did not answer a read or take the move, or
/// the Message's claim is another's: the node reads it again
/// ([`Pickup::again`]).
pub fn pick_up(runtime: &Runtime<'_>, pickup: &Pickup, released: &Released) -> Result<(), String> {
    let (step, storage) = (runtime.send, runtime.storage);
    let id = released.held.hold.journey;
    let token = runtime.ids.next_u128();
    let claim = storage
        .claim(id, pickup.node(), token, step.lease())
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("the Message of the Journey {id} is claimed by another"))?;
    let body = &released.held.hold.body;
    let given_back = || {
        told(
            storage.release(&claim),
            "a held Message's claim given back as it was not picked up",
        )
    };
    let (mut work, facts) = match read(runtime, id, body) {
        Ok(send_step::Found::Waiting(found)) => *found,
        Ok(send_step::Found::Failed(_) | send_step::Found::Finished) => {
            given_back();
            pickup.unreadable(released, "its Journey has ended");
            return Ok(());
        }
        Ok(send_step::Found::Unreadable(why)) => {
            given_back();
            pickup.unreadable(released, &why);
            return Ok(());
        }
        Err(why) => {
            given_back();
            return Err(why);
        }
    };
    // Its Send Port, where it leads to one — a Send Port Group's Message
    // to its own Port — or where its Subscription leads.
    let to = work
        .journey
        .send_port
        .clone()
        .map_or_else(|| released.destination.clone(), route::Subscriber::SendPort);
    // A breakpoint on its Subscription pauses it here, as it does one that is
    // published to an active one: it waits paused then, sent by nobody.
    let paused = pauses_here(runtime, pickup, released, &work);
    let queue = paused
        .as_ref()
        .map_or_else(|| step.queue(&to), |(queue, _)| *queue);
    // Sent here only under a place the Send pool admits in its Port's lane;
    // without one it waits in the Port's queue, unclaimed, for room, and so
    // it does where an operator paused the Port (`crate::scope_pause`).
    let lane = runtime.sends.lane(&to);
    let sent_here = paused.is_none()
        && runtime.sends.serves(&to)
        && !send_step::sequential(runtime.sends, &to)
        && !step.held(&to)
        && step.admit(lane, 1) == 1;
    let onward = Hold {
        queue,
        journey: id,
        body: body.clone(),
    };
    let mut moved = moved_on(
        runtime,
        claim.clone(),
        (&mut work.journey, "pick_up"),
        onward,
    );
    moved.leaves = vec![released.held.hold.queue];
    moved.kept_for_nanos = sent_here.then(|| xcore::clock::nanos_u64(step.lease()));
    let not_moved = |why: String| {
        step.withdraw(lane, usize::from(sent_here));
        Err(why)
    };
    let asked = step.now();
    match storage.hand_on(moved) {
        Ok((true, _)) => {}
        Ok((false, _)) => {
            return not_moved(format!(
                "the claim on the Message of the Journey {id} lapsed"
            ));
        }
        Err(error) => {
            // Given back, so reading it again claims it again at once.
            given_back();
            return not_moved(error.to_string());
        }
    }
    if let Some((_, paused)) = &paused {
        paused.written();
    }
    pickup.moved(released, Some(work.payload_bytes()));
    if sent_here {
        step.hand(Departure {
            progress: Progress::of(work.journey.attempts()),
            work,
            facts,
            to,
            lane,
            queue,
            claim,
            until: asked.saturating_add(xcore::clock::nanos(step.lease())),
            durable: None,
            handed: false,
            spent: None,
            measured: None,
            steps: send_step::Steps::default(),
        });
    } else if paused.is_none() {
        step.ask(queue);
    }
    Ok(())
}

/// The hand-on that moves the Message of `journey` under `claim` to the end
/// of `onward`'s queue, its claim released with it, `action` its Journey's
/// next entry: a held Message picked up, and a paused one resumed
/// (`crate::debugging`). The queues it leaves are its caller's to say.
pub(crate) fn moved_on(
    runtime: &Runtime<'_>,
    claim: Claim,
    (journey, action): (&mut XmipJourneyStanding, &str),
    onward: Hold,
) -> HandOn {
    let execution = xcore::ExecutionId::new(runtime.ids.next_u128());
    let step = journey.step(execution, action, runtime.clock.unix_timestamp_nanos());
    let (moved, result) = crate::ledger::entered(journey, step);
    *journey = moved;
    HandOn {
        claim,
        result,
        messages: Vec::new(),
        next: Vec::new(),
        leaves: Vec::new(),
        queued: vec![onward],
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: None,
        audit: None,
        hop: None,
    }
}

/// `released` paused at a breakpoint on its Subscription, where it reaches
/// one, and the queue it waits in then (`crate::debugging`). Its Message is
/// promoted again only where a breakpoint stands there.
fn pauses_here(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    released: &Released,
    work: &crate::generation::ReceivedWork,
) -> Option<(u128, PausedHere)> {
    let reaching = pickup.debugging().reaching()?;
    let name = released.subscription.as_str();
    if !reaching.stands_on(name) {
        return None;
    }
    let promoted = told(
        runtime.gathering.promote(&work.message),
        "a held Message promoted for a breakpoint",
    )
    .unwrap_or_default();
    let kept = &released.held.hold.body;
    let paused = reaching.paused((name, &work.journey), &promoted, kept)?;
    Some((reaching.queue(), paused))
}
