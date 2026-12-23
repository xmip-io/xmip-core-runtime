//! What a Receive Location's serve has carrying: its node, how many
//! arrivals are not yet told, and every reason a telling that may mend was
//! heard for, each audited once (`super::Receiving::serve`).

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::message_path::ReceiveCycle;

/// What a Location's serve has carrying.
pub(super) struct Carrying<'a> {
    pub(super) node: &'a str,
    /// How many arrivals are carried and not yet told.
    pub(super) count: usize,
    heard: BTreeSet<String>,
    failed: Option<Instant>,
}

impl<'a> Carrying<'a> {
    /// Nothing carrying yet on a Location of the node at `node`.
    pub(super) const fn new(node: &'a str) -> Self {
        Self {
            node,
            count: 0,
            heard: BTreeSet::new(),
            failed: None,
        }
    }

    /// A failed carry puts the input back. Its own rename is no evidence
    /// that Storage has recovered. Pace the next poll once for the group.
    pub(super) fn settled(&mut self, cycle: ReceiveCycle) {
        if cycle == ReceiveCycle::Failed {
            self.failed = Some(Instant::now());
        }
    }

    pub(super) fn retry_after(&mut self, backoff: Duration) -> Option<Duration> {
        self.failed
            .take()
            .map(|since| backoff.saturating_sub(since.elapsed()))
    }

    /// Whether `why` is heard for the first time on this serve; kept, so
    /// it is heard once.
    pub(super) fn first_heard(&mut self, why: &str) -> bool {
        !self.heard.contains(why) && self.heard.insert(why.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_failed_group_paces_its_next_poll_once() {
        let mut carrying = Carrying::new("node");
        let budget = Duration::from_secs(30);
        carrying.settled(ReceiveCycle::Refused);
        carrying.settled(ReceiveCycle::Completed);
        assert!(carrying.retry_after(budget).is_none());
        carrying.settled(ReceiveCycle::Failed);
        carrying.settled(ReceiveCycle::Completed);
        assert!(
            carrying
                .retry_after(budget)
                .is_some_and(|rest| rest <= budget)
        );
        assert!(carrying.retry_after(budget).is_none());
        carrying.settled(ReceiveCycle::Failed);
        assert_eq!(carrying.retry_after(Duration::ZERO), Some(Duration::ZERO));
    }

    #[test]
    fn a_reason_is_heard_once() {
        let mut carrying = Carrying::new("node");
        assert!(carrying.first_heard("busy"));
        assert!(!carrying.first_heard("busy"));
        assert!(carrying.first_heard("refused"));
    }
}
