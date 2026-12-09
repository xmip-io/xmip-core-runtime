//! A turn a quantum took, settled (`super`): on a thread of the Work pool,
//! or on the quantum's own where its Work Process names a Correlation; what
//! it ended as told, its place given back, and what waits behind it in
//! either step let go on where it ended what a Stream held a sequence for.

use persist::storage::{Held, Watched};
use xcore::lock::Locked;

use super::queued;
use crate::message_path::Runtime;
use crate::pickup::Pickup;
use crate::pool::Pool;
use crate::sequence::{Positions, Queued, TakenUp};
use crate::work_step::admission::Owning;
use crate::work_step::turning::{Turned, turn};
use crate::work_step::{Running, WorkStep};

/// The turn of `held` under the place `owning` holds, taken on a thread of
/// `pool` and settled there.
pub(super) fn take<'env>(
    pool: &Pool<'_, 'env>,
    on: (&'env Runtime<'env>, &'env Pickup),
    running: (&'env Running, usize),
    (held, owning): (Held, Owning<'env>),
) {
    pool.run(Box::new(move || {
        settled(on, running, (&held, owning));
    }));
}

/// A turn of the Message `held` names taken under the place `owning`
/// holds, what it ended as told, and the place given back.
pub(super) fn settled(
    (runtime, pickup): (&Runtime<'_>, &Pickup),
    (running, at): (&Running, usize),
    (held, owning): (&Held, Owning<'_>),
) {
    let step = runtime.work;
    let turned = turn(runtime, pickup, running, held);
    match &turned {
        Turned::Failed(why) => step.failed(&format!("{}: {why}", running.name)),
        Turned::Unwritten(why) => step.failed(why),
        // What it waits on, waited on: its queue read the moment any node
        // moves one (open problem 46, 2026-11-12).
        Turned::Waits { on, .. } if !on.is_empty() => step.watch.wait_on(on, running.queue),
        _ => {}
    }
    let queued = queued(held);
    step.took(at, &queued, &turned);
    let done = matches!(turned, Turned::Done);
    owning.ended(done);
    // A turn may have ended what a Stream held a sequence for: what waits
    // behind it in either step may go on now.
    if done {
        runtime.send.moved(&queued.places);
        step.moved_beside(Some(at), &queued.places);
    }
}

impl WorkStep {
    /// The turn of `queued`, of the Work Process at `at`, ended as `turned`
    /// says: gone from where it waited, kept behind a head it keeps after
    /// all, or loose, waiting on what is no head of a sequence it keeps.
    fn took(&self, at: usize, queued: &Queued, turned: &Turned) {
        let behind_a_kept_head = |on: &Positions| {
            on.iter().any(|position| match position.watched {
                Watched::Head(head) => queued.places.iter().any(|(held, _)| *held == head),
                _ => false,
            })
        };
        let taken = match turned {
            Turned::Done | Turned::Failed(_) => Some(TakenUp::Gone),
            Turned::Waits { on, .. } if behind_a_kept_head(on) => Some(TakenUp::Back),
            Turned::Waits { .. } | Turned::Unwritten(_) => None,
        };
        match taken {
            Some(_) if queued.places.is_empty() => {}
            Some(how) => {
                self.heads[at].locked().ended(queued, how);
                self.lock().readings[at].hand();
            }
            None => self.lock().readings[at].park(queued.clone()),
        }
    }
}
