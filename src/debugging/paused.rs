//! A Journey this node paused, until the write that makes it a Journey of
//! the Ledger is known to have been taken (`super`).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use debugger::Change;
use xcore::told::told;

use super::Debugging;

/// Who a paused Journey is resumed by whose Publication was not written.
const UNWRITTEN: &str = "the node: its Publication was not written";

/// A Journey paused in a write not known to be taken. Dropped before it is
/// ([`PausedHere::written`]), its record is resumed where the Ledger has no
/// such Journey: it then holds no other back at its breakpoint, and is moved
/// on should the write land after all.
pub(crate) struct PausedHere {
    debugging: Arc<Debugging>,
    journey: u128,
    written: AtomicBool,
}

impl PausedHere {
    pub(super) fn new(debugging: &Arc<Debugging>, journey: u128) -> Self {
        Self {
            debugging: Arc::clone(debugging),
            journey,
            written: AtomicBool::new(false),
        }
    }

    pub(crate) const fn journey(&self) -> u128 {
        self.journey
    }

    /// The write that holds the Journey was taken.
    pub(crate) fn written(&self) {
        self.written.store(true, Ordering::Release);
    }
}

impl fmt::Debug for PausedHere {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PausedHere")
            .field("journey", &self.journey)
            .finish_non_exhaustive()
    }
}

impl Drop for PausedHere {
    fn drop(&mut self) {
        // Where the Ledger did not answer it is left paused: an operator
        // resumes it, and what is paused is never passed unasked.
        if *self.written.get_mut() || self.debugging.written(self.journey) != Ok(false) {
            return;
        }
        let resumed = Change::Resume {
            journey: self.journey,
            by: UNWRITTEN.to_string(),
        };
        told(
            self.debugging.storage.change_debugger(&resumed),
            "a paused Journey whose Publication was not written",
        );
    }
}
