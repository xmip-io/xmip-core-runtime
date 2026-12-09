//! A far end holding each send until the test lets it go, so a test carries
//! the next of a sequence while the one ahead is in its send: what
//! `send_beside.rs` and `stream_order.rs` send to.

use std::time::Instant;

use transport::TransportError;
use xcore::wake::Watched;

use super::sending::PATIENCE;

/// A far end holding each send until the test lets it go: how many reached
/// it, and how many it let go.
#[derive(Default)]
pub(crate) struct Holding {
    counts: Watched<(u32, u32)>,
}

impl Holding {
    /// One send reached it: held until the test lets it go, at most the
    /// tests' patience.
    pub(crate) fn hold(&self) -> transport::Result<()> {
        let deadline = Instant::now() + PATIENCE;
        let this = {
            let mut counts = self.counts.lock();
            counts.0 += 1;
            counts.0
        };
        self.counts.notify_all();
        let (counts, never) = self
            .counts
            .lock()
            .wait_until_while(deadline, |counts| counts.1 < this);
        drop(counts);
        if never {
            return Err(TransportError {
                message: "never let go".to_string(),
                retryable: false,
            });
        }
        Ok(())
    }

    /// Wait, bounded, until `sends` reached it.
    pub(crate) fn reached(&self, sends: u32) {
        let deadline = Instant::now() + PATIENCE;
        let (counts, never) = self
            .counts
            .lock()
            .wait_until_while(deadline, |counts| counts.0 < sends);
        drop(counts);
        assert!(!never, "never reached: {sends}");
    }

    /// The next send held let go.
    pub(crate) fn let_go(&self) {
        self.counts.lock().1 += 1;
        self.counts.notify_all();
    }
}
