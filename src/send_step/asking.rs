//! What a send asks of Xmip Storage about one Message, asked again while
//! none of its nodes answers and the Message is surely this node's: a claim
//! under the token it was first asked under, a hand-on under its claim, a
//! claim given back.
//!
//! **An answer lost is no answer.** The primary may have written what was
//! asked and died, or stopped in order, before it said so, and its successor
//! holds what was written. Asked again as it was, each of these is answered
//! as it stands: a claim is that claim, a hand-on done is done and written
//! once (`persist::storage::StorageClient`, *Asking again is safe*). Until
//! 2026-12-27 a claim was asked again under a new token, so the one the
//! successor held blocked an ordered queue until it lapsed, and a hand-on
//! refused at a primary's stop left its Message to be sent a second time
//! once its claim lapsed (open problems 700 and 121).
//!
//! **Asked again when told, never on a timer** (the owner, 2026-12-27:
//! *timers is not a solution, events are*). Where none answered, every
//! Storage node listed holds a wait, and the one that serves answers it: a
//! standby as it is promoted (`persist::storage::XmipStorage::serving`).
//! One asking serves every send that waits. Where none is left to hold one,
//! the step's watch is what hears Storage next, and tells.
//!
//! **For one lease at most**, from the first time it was asked: past that
//! another node may hold the Message. A step that closes asks no more, so a
//! stop never waits for Storage.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use persist::PersistError;
use persist::storage::Waiter;
use xcore::clock::{between, nanos};
use xcore::lock::Locked;

use super::SendStep;
use crate::queue_watch::QueueWatch;

/// The step's one wait for a Storage node to serve.
#[derive(Debug, Default)]
pub(super) struct Serving {
    /// Held by the send that asks, the rest waiting for what it hears.
    asking: Mutex<()>,
    waiter: Arc<Waiter>,
}

impl Serving {
    /// Its step closes: the wait ends now, and no other is asked.
    pub(super) fn stop(&self, watch: &QueueWatch) {
        self.waiter.stop();
        watch.answers().wake();
    }
}

impl SendStep {
    /// What `ask` was answered: asked again while no Storage node answers
    /// and `held` says the Message is this node's to ask about.
    ///
    /// # Errors
    ///
    /// The last failure, where nothing answered within a lease or the step
    /// closed; at once, one that asking again would not change.
    pub(super) fn answered<T>(
        &self,
        held: impl Fn() -> bool,
        ask: impl Fn() -> Result<T, PersistError>,
    ) -> Result<T, PersistError> {
        let until = self
            .clock
            .monotonic_nanos()
            .saturating_add(nanos(self.lease));
        loop {
            // Read before it is asked, so what is told meanwhile counts.
            let seen = self.watch.answers().now();
            let failed = match ask() {
                Err(failed) if unanswered(&failed) => failed,
                answered => return answered,
            };
            let left = between(self.clock.monotonic_nanos(), until);
            if left.is_zero() || self.lock().closed || !held() {
                return Err(failed);
            }
            self.until_served(seen, left);
        }
    }

    /// Wait until a Storage node is told to serve since the answer `seen`,
    /// `left` at the longest, or until the step closes.
    fn until_served(&self, seen: u64, left: Duration) {
        let answers = self.watch.answers();
        let asking = self.serving.asking.locked();
        if answers.now() != seen {
            return;
        }
        if self.storage.serving(left, &self.serving.waiter).is_ok() {
            answers.raise();
        } else {
            answers.wait_unless(seen, left, || self.lock().closed);
        }
        drop(asking);
    }
}

/// Whether `failed` says nothing of what was asked: no Storage node
/// answered, or the one that did is no primary now.
const fn unanswered(failed: &PersistError) -> bool {
    matches!(
        failed,
        PersistError::Unreachable { .. } | PersistError::Standby { .. }
    )
}
