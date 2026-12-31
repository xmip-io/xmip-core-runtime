//! A Message's places at its destination taken once its Stream heads its
//! end-to-end sequences, never before (the owner, 2026-10-22: *Default one
//! stream, message, journey at a time. Put it in the ledger if it is not
//! processed now*).
//!
//! A Stream behind the head of its Receive Location's sequence is not
//! being processed, so a Message born of it takes no place at the Send
//! Port, Send Location or Work Process it is bound for: it waits in the
//! Ledger. Its places are taken in the write that first takes it up once
//! its Stream heads, so a destination's queue holds Streams' Messages in
//! the order the Streams were let through, and a Stream's Message a Work
//! Process publishes later never waits behind a Stream that waits for it.

use std::time::Duration;

use journey::XmipJourneyStanding;
use message::XmipMessage;
use persist::storage::{Claim, HandOn, XmipStorage};
use route::{Gathering, Subscriber};
use xcore::{Clock as _, ExecutionId, IdGenerator as _, SystemClock, UuidV7Generator};

use super::points_of;
use crate::sending::Sends;

/// Where a Message stands as a step takes it up: its Stream behind
/// another's, its places at its destination held, or its claim another's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placing {
    Behind,
    Placed,
    Lost,
}

/// `journey`'s Stream asked whether it heads its own sequences and, where
/// it does, its places at `to` taken ([`take_late`]): its Send Port Group's
/// for its delivery first, and the rest once the delivery heads it.
///
/// # Errors
/// As [`take_late`], or Xmip Storage not answering.
pub fn heading(
    storage: &dyn XmipStorage,
    configured: (&str, &Sends, &Gathering),
    (journey, message, to): (&mut XmipJourneyStanding, &XmipMessage, &Subscriber),
    claimed: (&Claim, Duration),
) -> Result<Placing, String> {
    let (_, sends, _) = configured;
    if !super::stream_heads(storage, journey)? {
        return Ok(Placing::Behind);
    }
    // A Send Port Group's place first, and the places after it once its
    // delivery heads the Group's sequence: in path order.
    loop {
        if !super::group_heads(storage, journey)? {
            return Ok(Placing::Behind);
        }
        if !waits_for_places(sends, journey, to) {
            return Ok(Placing::Placed);
        }
        if !take_late(storage, configured, (journey, message, to), claimed)? {
            return Ok(Placing::Lost);
        }
    }
}

/// Whether the Message of `journey`, bound for `to`, still waits for its
/// places there: its Send Port Group's for its delivery, or its point names
/// a set and it holds no place yet.
#[must_use]
pub fn waits_for_places(sends: &Sends, journey: &XmipJourneyStanding, to: &Subscriber) -> bool {
    super::waits_for_group(sends, journey)
        || (journey.sequences().is_empty() && !points_of(sends, to).is_empty())
}

/// `journey`'s places at `to` — its Send Port Group's alone where it has
/// not taken that yet — taken now under `claim` in one write — an
/// entry of the Journey saying so, the claim kept a `lease` on — where it still waits
/// for them ([`waits_for_places`]) and its Stream heads its end-to-end
/// sequences, as the caller has asked. `false` where the claim was not its
/// holder's any more: nothing written.
///
/// # Errors
/// A key part its Message lacks, or Xmip Storage not answering, in words.
pub fn take_late(
    storage: &dyn XmipStorage,
    (cluster, sends, gathering): (&str, &Sends, &Gathering),
    (journey, message, to): (&mut XmipJourneyStanding, &XmipMessage, &Subscriber),
    (claim, lease): (&Claim, Duration),
) -> Result<bool, String> {
    if !waits_for_places(sends, journey, to) {
        return Ok(true);
    }
    let promoted = gathering.promote(message).map_err(|why| why.to_string())?;
    let execution = ExecutionId::new(UuidV7Generator.next_u128());
    let mut step = journey.step(execution, "place", SystemClock.unix_timestamp_nanos());
    let read = (&*journey).into();
    // One that has its Group's place asks for its own.
    let group = journey.group.as_ref();
    let group = group.filter(|_| journey.group_queue().is_none());
    let queued = if let Some(place) = super::group_placed(cluster, sends, group, read, &promoted)? {
        step.group_queue = Some(place.queue);
        vec![place]
    } else {
        let points = points_of(sends, to);
        let member = journey.journey_id().value();
        let places = super::placed(cluster, &points, member, read, &promoted)?;
        step.sequences = super::sequenced(&points, &places);
        places
    };
    step.outcome = format!("took {} place(s) at {}", queued.len(), to.name());
    let (placed, result) = crate::ledger::entered(journey, step);
    let hand_on = HandOn {
        claim: claim.clone(),
        result,
        messages: Vec::new(),
        next: Vec::new(),
        leaves: Vec::new(),
        queued,
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: Some(xcore::clock::nanos_u64(lease)),
        audit: None,
        hop: None,
    };
    let (taken, _) = storage.hand_on(hand_on).map_err(|why| {
        format!(
            "Xmip Storage did not take the places of the Message of the Journey {}: {why}",
            journey.journey_id()
        )
    })?;
    if taken {
        *journey = placed;
    }
    Ok(taken)
}
