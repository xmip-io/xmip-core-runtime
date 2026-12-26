//! A Receive Location's drain once its node's stop is raised (ADR-0018
//! clause 12; `runtime-model.md` section 5, *How a receive runs*).
//!
//! A far end that keeps what it hands over until it is told — a file left
//! in its directory, a message leased, a caller waiting for its answer —
//! loses nothing when the Location stops taking: it is sent again. One
//! that let go of it already loses it. Raw TCP's sender is done once its
//! kernel took the bytes (`xmip-core-transport-tcp`'s `AT_MOST_ONCE`), and
//! a connection the operating system completed and queued in the
//! listener's backlog before the stop is a Stream the sender was told went
//! through; so is a datagram in a socket's buffer. Until 2026-10-15 a
//! Location took nothing more once the stop was raised, the listener was
//! closed with its backlog in it, and those Streams were lost.
//!
//! So a Location whose receive waits for what arrives
//! (`transport::Waiting::Waits`), and whose far end has let go of what it
//! handed over (`transport::Acknowledgement::at_most_once`), goes on
//! receiving after the stop until a receive finds nothing — which its own
//! wait bounds, as it bounds every receive — and never past `[tuning]
//! receive_drain` from the stop, so senders that never pause cannot hold
//! the stop. A polled Location's far end keeps what it holds, and a
//! Location whose far end is told is stopped as before: it loses nothing.
//!
//! Whether its far end lets go is learned from what a receive hands over,
//! so a Location that has handed over nothing yet drains too. Its listener
//! is bound as its node starts (the owner, 2026-11-16, *Bind at open*), so
//! callers queue before its first receive; until 2026-12-05 a stop raised
//! that early closed them away unreceived, the node saying *received 0*
//! (open problem 84).

use std::time::Duration;

use schedule::pace::Ended;
use xcore::Clock;
use xcore::clock::nanos;

use crate::stopping::Stopping;

/// One Location's drain: whether it is one that drains, and once the stop
/// is raised, until when and whether a receive has found nothing.
pub(super) struct Drain<'a> {
    /// The receive waits for what arrives: a polled far end keeps it.
    waits: bool,
    /// Whether the far end of an arrival handed over let go of it: `None`
    /// until a receive hands one over.
    let_go: Option<bool>,
    /// `[tuning] receive_drain`.
    bound: Duration,
    /// When the drain ends at the latest, from the first receive asked
    /// after the stop.
    until: Option<i128>,
    /// A receive asked after the stop found nothing, or failed.
    quiet: bool,
    clock: &'a dyn Clock,
}

impl<'a> Drain<'a> {
    /// The drain of a Location whose receive `waits`, bounded by `bound` on
    /// `clock`.
    pub(super) const fn new(waits: bool, bound: Duration, clock: &'a dyn Clock) -> Self {
        Self {
            waits,
            let_go: None,
            bound,
            until: None,
            quiet: false,
            clock,
        }
    }

    /// Whether the Location asks its transport again: always until the
    /// stop is raised; after it, while it drains — unless what it handed
    /// over showed a far end that keeps it.
    pub(super) fn asks(&mut self, stopping: &Stopping) -> bool {
        if !stopping.raised() {
            return true;
        }
        if !self.waits || self.let_go == Some(false) || self.quiet {
            return false;
        }
        let now = self.clock.monotonic_nanos();
        let until = *self
            .until
            .get_or_insert_with(|| now.saturating_add(nanos(self.bound)));
        now < until
    }

    /// A receive handed over `arrivals`, `let_go` where any's far end let
    /// go of it.
    pub(super) const fn handed(&mut self, let_go: bool) {
        self.let_go = Some(let_go || matches!(self.let_go, Some(true)));
    }

    /// A receive ended as `ended`: one asked after the stop that found
    /// nothing, or failed, ends the drain.
    pub(super) fn received(&mut self, ended: Ended) {
        if self.until.is_some() && ended != Ended::Found {
            self.quiet = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use schedule::pace::RECEIVE_DRAIN;
    use xcore::SystemClock;
    use xcore::clock::Stepped;

    use super::*;

    fn stopped() -> Stopping {
        let stopping = Stopping::default();
        stopping.raise();
        stopping
    }

    #[test]
    fn until_the_stop_every_location_asks() {
        let mut drain = Drain::new(false, RECEIVE_DRAIN, &SystemClock);
        assert!(drain.asks(&Stopping::default()));
    }

    #[test]
    fn after_the_stop_a_waiting_location_drains_unless_its_far_end_keeps_what_it_handed_over() {
        let stopping = stopped();
        assert!(
            !Drain::new(false, RECEIVE_DRAIN, &SystemClock).asks(&stopping),
            "polled"
        );
        assert!(
            Drain::new(true, RECEIVE_DRAIN, &SystemClock).asks(&stopping),
            "nothing handed over yet: callers queued before its first receive"
        );
        let mut polled = Drain::new(false, RECEIVE_DRAIN, &SystemClock);
        polled.handed(true);
        assert!(!polled.asks(&stopping));
        let mut drain = Drain::new(true, RECEIVE_DRAIN, &SystemClock);
        drain.handed(false);
        assert!(!drain.asks(&stopping), "a far end that is told keeps it");
        drain.handed(true);
        assert!(drain.asks(&stopping));
    }

    #[test]
    fn a_drain_ends_at_the_first_receive_that_finds_nothing() {
        let stopping = stopped();
        for ended in [Ended::Nothing, Ended::Mendable] {
            let mut drain = Drain::new(true, RECEIVE_DRAIN, &SystemClock);
            drain.handed(true);
            assert!(drain.asks(&stopping));
            drain.received(Ended::Found);
            assert!(drain.asks(&stopping));
            drain.received(ended);
            assert!(!drain.asks(&stopping), "{ended:?}");
        }
    }

    #[test]
    fn what_a_receive_under_way_at_the_stop_found_does_not_end_the_drain() {
        let mut drain = Drain::new(true, RECEIVE_DRAIN, &SystemClock);
        drain.handed(true);
        drain.received(Ended::Nothing);
        assert!(drain.asks(&stopped()), "the backlog may have filled since");
    }

    #[test]
    fn a_drain_ends_at_its_bound_whatever_keeps_arriving() {
        let stopping = stopped();
        let clock = Stepped::default();
        let mut drain = Drain::new(true, RECEIVE_DRAIN, &clock);
        drain.handed(true);
        assert!(drain.asks(&stopping));
        clock.pass(RECEIVE_DRAIN.saturating_sub(Duration::from_nanos(1)));
        drain.received(Ended::Found);
        assert!(drain.asks(&stopping), "until its bound");
        clock.pass(Duration::from_nanos(1));
        drain.received(Ended::Found);
        assert!(!drain.asks(&stopping));
    }
}
