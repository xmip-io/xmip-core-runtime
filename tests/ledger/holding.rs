//! A far end holding each send until the test lets it go, so a test carries
//! the next of a sequence while the one ahead is in its send: what
//! `send_beside.rs` and `stream_order.rs` send to.

use std::sync::{Condvar, Mutex, PoisonError};
use std::time::Instant;
use xcore::lock::Locked;

use transport::TransportError;

use super::sending::PATIENCE;

/// A far end holding each send until the test lets it go: how many reached
/// it, and how many it let go.
#[derive(Default)]
pub(crate) struct Holding {
    counts: Mutex<(u32, u32)>,
    moved: Condvar,
}

impl Holding {
    /// One send reached it: held until the test lets it go, at most the
    /// tests' patience.
    pub(crate) fn hold(&self) -> transport::Result<()> {
        let deadline = Instant::now() + PATIENCE;
        let mut counts = self.counts.locked();
        counts.0 += 1;
        let this = counts.0;
        self.moved.notify_all();
        while counts.1 < this {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(TransportError {
                    message: "never let go".to_string(),
                    retryable: false,
                });
            }
            counts = self
                .moved
                .wait_timeout(counts, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        Ok(())
    }

    /// Wait, bounded, until `sends` reached it.
    pub(crate) fn reached(&self, sends: u32) {
        let deadline = Instant::now() + PATIENCE;
        let mut counts = self.counts.locked();
        while counts.0 < sends {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "never reached: {sends}");
            counts = self
                .moved
                .wait_timeout(counts, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The next send held let go.
    pub(crate) fn let_go(&self) {
        self.counts.locked().1 += 1;
        self.moved.notify_all();
    }
}
