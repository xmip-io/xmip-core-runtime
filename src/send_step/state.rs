//! What the send step keeps under its lock (`super`): what it sends, what it
//! holds claimed, where each queue's reads stand and its figures per Send
//! Port.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use xcore::JourneyId;

use super::admission::{Owned, Places};
use super::{Departure, PortFigures, behind, figures, settles, steps};
use crate::budget::Lane;
use crate::queue_watch::Woken;
use crate::sequence::Queued;

/// One active local send and the next holder seen in the same head read.
pub(super) struct Ahead {
    pub(super) id: JourneyId,
    pub(super) holder: u128,
    pub(super) next: Option<u128>,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) receipts: super::receipt::Receipts,
    /// Claimed and ready to send.
    pub(super) handed: VecDeque<Departure>,
    /// By queue, when its earliest retry is due and how many wait for one,
    /// as its last read of the Ledger showed: one entry per queue, however
    /// many wait, as `xmip-core-schedule` decides ([`schedule::due::Due`]).
    pub(super) due: HashMap<u128, schedule::due::Due>,
    pub(super) owned: HashMap<JourneyId, Owned>,
    /// Places in the Send pool admitted for Messages not yet owned, in
    /// each lane.
    pub(super) admitted: Places,
    pub(super) peak: Places,
    /// Found unclaimed by a scan, each under a place admitted in its lane,
    /// being claimed on a send thread.
    pub(super) taking: HashMap<JourneyId, Lane>,
    /// Claimed by this node in a Publication not yet handed to it, by
    /// Journey, each with its due time and place where a read met it: its
    /// place is readable once the write is, before
    /// [`super::SendStep::handed`], and a read passes it as one owned here,
    /// its place kept for the pass it is handed to (`super::admission`).
    pub(super) publishing: HashMap<JourneyId, Option<(u64, u64)>>,
    /// Queues holding Messages the pool had no room for, read again once a
    /// place frees.
    pub(super) starved: Vec<u128>,
    /// By queue, the lane of a Message found with no place and since when
    /// it waits (`crate::pressure::since`): kept until a read of the queue
    /// reaches its end, so a place freed and taken again is no new wait.
    pub(super) waiting: HashMap<u128, (Lane, i64)>,
    /// Read at their place in a queue and found not to be sent —
    /// unreadable, or finished though still in a queue — passed over by
    /// every scan after; one that failed is passed over by its place's mark
    /// in the Ledger instead (`persist::storage::Held::failed`). A Resume
    /// moves a Message to a new place, where it is read again. By queue, so
    /// a whole read of one forgets what has left it.
    pub(super) passed: HashMap<u128, HashSet<(JourneyId, u64)>>,
    /// Found behind a head its Stream holds no place in — its Send Port's,
    /// its Send Location's or its Group's sequence — its claim given back:
    /// taken up again once what it waits on moves (`super::behind`). One
    /// behind its Stream's own is kept by the step's heads instead
    /// (`super::SendStep`'s `heads`).
    pub(super) behind: behind::Behind,
    /// By queue, where its reads go on from: the place after the last
    /// Message due since it was held that a read passed
    /// (`persist::storage::DueQueue::after`); from the start where none
    /// (ADR-0018, amendment 2026-12-05).
    pub(super) fresh: HashMap<u128, u64>,
    /// By queue, the earliest place let go of while a read of it was under
    /// way: where that read's reads go on from at the latest, so what it
    /// passed while held here is read again.
    pub(super) lowered: HashMap<u128, u64>,
    /// Queues read from their start at their next read: what waits behind a
    /// head their reads passed moved (`super::behind`).
    pub(super) whole: HashSet<u128>,
    /// Taken up from the step's heads to wait beside the send ahead of it
    /// (`super::beside`), each with its queue: read by its place and
    /// claimed.
    pub(super) beside_next: Vec<(u128, Queued)>,
    /// A head the step keeps Messages behind moved: who heads it now is
    /// handed over.
    pub(super) hand: bool,
    /// By sequence, the Message heading it whose send is under way here,
    /// and who holds its place there (`super::beside`).
    pub(super) ahead: HashMap<u128, Ahead>,
    /// By the Message ahead of it in its send here, the next of its
    /// sequence, waiting beside it under its claim (`super::beside`).
    pub(super) beside: HashMap<JourneyId, Departure>,
    /// The Send Ports this node sends, each with whether a Message of it
    /// that failed blocks its sequence: what an operator's act on one of
    /// its Messages is decided by.
    pub(super) ports: BTreeMap<String, bool>,
    /// Only destinations where a failed Message can give up a place.
    pub(super) skipping: BTreeMap<String, super::message_act::Skipping>,
    /// Queues to read now, beside the scan of them all.
    pub(super) asked: Vec<u128>,
    /// Queues another node's write moved, to read now: what is due in each,
    /// as the wake brought it where it did, never its failed Messages,
    /// which no such write moves (`crate::queue_watch`).
    pub(super) woken: Vec<(u128, Woken)>,
    /// By Send Port, what its latest sends took, step by step.
    pub(super) timed: BTreeMap<String, steps::Kept>,
    /// How many scans of every queue it made.
    pub(super) scans: u64,
    pub(super) figures: BTreeMap<String, PortFigures>,
    pub(super) retry_waits: BTreeMap<String, super::retries::Waits>,
    /// By Send Port, how many failed Messages wait in its queue and the
    /// oldest of them, at most its `window`: read from the queue's
    /// index of them in the Ledger, so the evidence outlives a restart,
    /// covers what another node failed, and is bounded however many fail.
    pub(super) failing: BTreeMap<String, figures::Window>,
    /// What it let go of while its scans read, so none takes what it
    /// settled after its read began (`super::settles`).
    pub(super) settles: settles::Settles,
    pub(super) closed: bool,
}

impl State {
    /// The Message due at `at`, a time and a place in `queue`, let go of:
    /// where it is due since it was held, the reads of `queue` go on from its
    /// place at the latest, a read under way among them; a retry is read by
    /// every read.
    pub(super) fn lower(&mut self, queue: u128, (due, place): (u64, u64)) {
        if due != 0 {
            return;
        }
        if let Some(fresh) = self.fresh.get_mut(&queue) {
            *fresh = (*fresh).min(place);
        }
        let lowered = self.lowered.entry(queue).or_insert(place);
        *lowered = (*lowered).min(place);
    }

    /// A page predating settlement cannot decide whether this Message
    /// still needs sending. Rewind and request a fresh read together. A
    /// cursor alone does not wake the dispatcher. Retried Messages have
    /// their own due time and are always considered by a queue read.
    pub(super) fn revisit(&mut self, queue: u128, at: (u64, u64)) {
        if at.0 == 0 {
            self.lower(queue, at);
            if !self.asked.contains(&queue) {
                self.asked.push(queue);
            }
        }
    }

    /// What waits behind the head `watched` moved, here: the first behind
    /// it in each queue it waits in taken up by the next read of that queue,
    /// read from its start, since the reads there passed it.
    pub(super) fn take_up(&mut self, watched: persist::storage::Watched) {
        for queue in self.behind.take_up(watched) {
            self.whole.insert(queue);
            if !self.asked.contains(&queue) {
                self.asked.push(queue);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::State;

    #[test]
    fn a_stale_page_requests_one_fresh_read_from_the_earliest_skipped_place() {
        let mut state = State::default();
        state.fresh.insert(7, 100);
        state.revisit(7, (0, 12));
        state.revisit(7, (0, 4));
        state.revisit(7, (0, 8));
        state.revisit(9, (50, 1));
        assert_eq!(state.asked, [7]);
        assert_eq!(state.fresh[&7], 4);
        assert_eq!(state.lowered[&7], 4);
    }
}
