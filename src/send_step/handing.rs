//! The hand-over: each Message the step keeps behind the head of a sequence
//! it holds a place in (`crate::sequence::Heads`), handed over as
//! that head moves, offered by its place and read under its claim. No
//! separate read before that claim is needed (ADR-0018, amendment
//! 2026-12-05). A scan hands over first and reads after.

use persist::storage::DuePart;
use route::Subscriber;
use xcore::lock::Locked;

use super::scan::{Entry, Ready, offer};
use crate::message_path::Runtime;
use crate::sequence::{Heads, Positions, Queued, TakenUp};

/// Each Message now heading a sequence of `queue` whose head moved, handed
/// over by `crate::sequence::Heads`: offered by its place and read under
/// its claim, those gone let go of; each head the next waits on named to the watch. `None`
/// where the pool has no place left.
pub(super) fn handing(
    runtime: &Runtime<'_>,
    (to, queue): (&Subscriber, u128),
    ready: &dyn Fn(Ready),
) -> Option<()> {
    let step = runtime.send;
    // Taken up to wait beside the send ahead of it (`super::beside`).
    let mut goes = step.beside_next(queue);
    let fresh = step.lock().fresh.get(&queue).copied().unwrap_or(0);
    let mut waits = Positions::new();
    // Where a page read on kept none of what waits: the next page is read at
    // the next round, after what else the step has to do.
    let mut on = false;
    {
        let mut heads = step.heads.locked();
        if let Some(heads) = heads.get_mut(&queue) {
            // Twice at most: a hand-over that reads a head heading none kept
            // where its sequence is cut reads on from the cut, and hands over
            // what it found (`Heads::refill`).
            let mut read = None;
            for _ in 0..2 {
                if let Some(cut) = heads.refill() {
                    refill(step, queue, heads, (cut, fresh));
                    read = Some(cut);
                }
                if !heads.to_hand() {
                    break;
                }
                // Asked again at the next hand-over where Xmip Storage did
                // not answer: what was not asked yet is kept.
                let Ok((handed, waiting)) = heads.handed_for_send(step.storage.as_ref()) else {
                    break;
                };
                goes.extend(handed);
                waits.extend(waiting);
                if heads.refill().is_none() {
                    break;
                }
            }
            on = read.is_some() && heads.refill().is_some_and(|cut| Some(cut) != read);
        }
    }
    if on {
        step.heads_moved();
    }
    if !waits.is_empty() {
        step.wait_on_remote(&waits, queue);
    }
    // Claimed in its queue's order, as a read of it would.
    goes.sort_by_key(Queued::place);
    let mut goes = goes.into_iter();
    while let Some(queued) = goes.next() {
        let entry = Entry::handed(queued);
        if offer(runtime, (to, queue), entry, (None, true), ready).is_none() {
            // No place: it and the rest handed over kept again, and handed
            // over once one frees (`super::admission`).
            for left in goes {
                step.ended(queue, &left, TakenUp::Back);
            }
            return None;
        }
    }
    Some(())
}

/// A page of `queue` read on from where the sequence `cut` names was cut,
/// up to where the reads of the queue have gone, `fresh`: the Messages of
/// that sequence there kept behind its head (`Heads::refilled`), as the
/// Work Process step refills its own. Read again at the next hand-over
/// where Xmip Storage does not answer.
fn refill(
    step: &super::SendStep,
    queue: u128,
    heads: &mut Heads,
    ((sequence, cut), fresh): ((u128, u64), u64),
) {
    let Ok(page) = step
        .storage
        .read_due(queue, DuePart::Due, (0, cut), crate::queue_watch::DUE)
    else {
        return;
    };
    // Read on from after the last due since it was held, however short the
    // page: none read, none is left before where its reads have gone.
    let next = page
        .held
        .iter()
        .rev()
        .find(|held| held.due_at() == 0)
        .map(|last| last.sequence.saturating_add(1));
    let read: Vec<Queued> = page
        .held
        .iter()
        .filter(|held| !held.failed)
        .filter_map(|held| Queued::of(held).ok())
        .collect();
    heads.refilled(sequence, &read, (next, fresh));
}
