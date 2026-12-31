//! A Message a scan claimed, read again under its claim with its place in
//! its queue (`runtime-model.md` section 10, *A read is acted on only under
//! its claim*, corrected 2026-10-17): the page the scan read may be older
//! than the claim, read before another pass's hand-on landed. Its place,
//! its Journey, its Message and its Stream's record are one request
//! (`XmipStorage::read_claimed`; open problem 46, 2026-11-12: until then
//! four, one after another, 0.9 ms in the System Tests).

use context::IdentityFacts;
use xcore::XmipJourneyId;
use xcore::clock::{between, nanos};

use super::found::{Found, found};
use super::steps::{Step, Steps};
use crate::generation::ReceivedWork;
use crate::message_path::Runtime;

/// What a Message a scan claimed is, read again under its claim.
pub(crate) enum Under {
    /// At its place, due, and still to be sent.
    Waiting(Box<(ReceivedWork, IdentityFacts)>, persist::storage::Held),
    /// At its place, its retry due at this reading of the step's Clock: a
    /// hand-on since the scan's read kept its due time there and released
    /// its claim.
    NotDue(i128),
    /// No longer at its place: sent, dismissed or moved since.
    Moved,
    /// Its queue entry is failed and must wait for an operator.
    Failed,
    /// At its place and due, and not to be sent: failed, finished or not
    /// readable as a Message to send.
    Not(Found),
    /// Xmip Storage did not answer.
    Unanswered(String),
}

/// The Message at `place` in `queue`, read under this node's claim with
/// its Journey and its Message in one request, its place checked first —
/// still there, still this Message's, and due — then read with the identity
/// its queue now keeps beside it; the read timed in `steps`.
pub(crate) fn under_claim(
    runtime: &Runtime<'_>,
    queue: u128,
    (id, at): (XmipJourneyId, u64),
    (clock, steps): (&dyn xcore::Clock, &mut Steps),
) -> Under {
    let asked = clock.monotonic_nanos();
    let claimed = runtime.storage.read_claimed(queue, at, id);
    steps.set(Step::Read, between(asked, clock.monotonic_nanos()));
    under_read(
        runtime,
        (id, at),
        asked,
        claimed.map_err(|why| why.to_string()),
        steps,
    )
}

/// Decode the same current records when a batched request already read them.
pub(crate) fn under_read(
    runtime: &Runtime<'_>,
    (id, at): (XmipJourneyId, u64),
    asked: i128,
    claimed: Result<persist::storage::Claimed, String>,
    steps: &mut Steps,
) -> Under {
    let mut claimed = match claimed {
        Ok(claimed) => claimed,
        Err(why) => return Under::Unanswered(why),
    };
    let page = &claimed.place;
    let Some(held) = page
        .held
        .first()
        .filter(|held| held.sequence == at && held.hold.journey == id)
    else {
        return Under::Moved;
    };
    if held.failed {
        return Under::Failed;
    }
    if let Some(left) = page.due_in(held) {
        return Under::NotDue(asked.saturating_add(nanos(left)));
    }
    let mut held = claimed.place.held.remove(0);
    let body = std::mem::take(&mut held.hold.body);
    let found = found(runtime, claimed, &body, steps);
    held.hold.body = body;
    match found {
        Ok(Found::Waiting(found)) => Under::Waiting(found, held),
        Ok(found) => Under::Not(found),
        Err(why) => Under::Unanswered(why),
    }
}
