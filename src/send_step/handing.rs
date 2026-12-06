//! The hand-over: each Message the step keeps behind the head of a sequence
//! its Stream holds end to end (`crate::sequence::Heads`), handed over as
//! that head moves, read by its place and offered as a read of its queue
//! would offer it, never claimed or read before (ADR-0018, amendment
//! 2026-12-05). A scan hands over first and reads after.

use persist::storage::DuePart;
use route::Subscriber;
use xcore::lock::Locked;

use super::scan::{Entry, Ready, offer};
use super::steps::Steps;
use crate::message_path::Runtime;
use crate::sequence::{Heads, Positions, Queued, TakenUp};

/// Each Message now heading a sequence of `queue` whose head moved, handed
/// over by `crate::sequence::Heads`: read by its place and offered, those
/// gone let go of; each head the next waits on named to the watch. `None`
/// where the pool has no place left.
pub(super) fn handing(
    runtime: &Runtime<'_>,
    (to, queue): (&Subscriber, u128),
    found: &mut Vec<Ready>,
) -> Option<()> {
    let step = runtime.send;
    // Taken up to wait beside the send ahead of it (`super::beside`).
    let mut goes = step.beside_next(queue);
    let fresh = step.lock().fresh.get(&queue).copied().unwrap_or(0);
    let mut waits = Positions::new();
    {
        let mut heads = step.heads.locked();
        if let Some(heads) = heads.get_mut(&queue) {
            // Twice at most: a hand-over that reads a head heading none kept
            // where its sequence is cut reads on from the cut, and hands over
            // what it found (`Heads::refill`).
            for _ in 0..2 {
                if let Some(cut) = heads.refill() {
                    refill(step, queue, heads, (cut, fresh));
                }
                if !heads.to_hand() {
                    break;
                }
                // Asked again at the next hand-over where Xmip Storage did
                // not answer: what was not asked yet is kept.
                let Ok((handed, waiting)) = heads.handed(step.storage.as_ref()) else {
                    break;
                };
                goes.extend(handed);
                waits.extend(waiting);
                if heads.refill().is_none() {
                    break;
                }
            }
        }
    }
    if !waits.is_empty() {
        step.watch.wait_on(&waits, queue);
    }
    // Claimed in its queue's order, as a read of it would.
    goes.sort_by_key(Queued::place);
    let mut goes = goes.into_iter();
    while let Some(queued) = goes.next() {
        let held = step
            .storage
            .read_held(queue, queued.place(), 1)
            .ok()
            .and_then(|read| {
                let at = read.read_unix_nanos;
                read.held.into_iter().next().filter(|held| {
                    held.hold.journey == queued.journey && !held.failed && held.due_in(at).is_none()
                })
            });
        let Some(held) = held else {
            // Gone from its place, failed, not due, or Xmip Storage did not
            // answer: let go of, and its queue read again from it, where it
            // is still there.
            step.ended(queue, &queued, TakenUp::Gone);
            step.lower(queue, queued.at);
            step.ask(queue);
            continue;
        };
        let entry = Entry {
            held: &held,
            steps: Steps::default(),
            due: None,
        };
        if offer(runtime, (to, queue), entry, (None, true), found).is_none() {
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
