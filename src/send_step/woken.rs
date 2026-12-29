//! A queue the send step sends from, woken, and the heads it keeps Messages
//! behind moved (`super`): what is read of it next, who heads a sequence now
//! handed over, and where its reads go on from.

use xcore::lock::Locked;

use super::SendStep;
use super::admission::Owned;
use crate::queue_watch::Woken;
use crate::sequence::{Queued, TakenUp};

impl SendStep {
    /// Read what is due in `queue` now, starting from what `woken` brought
    /// of it: a write, on any node, put a Message in it, or moved a head it
    /// keeps Messages behind (`crate::queue_watch`). Woken again before it
    /// is read, what the latest wake brought is read, since the earliest
    /// wake.
    pub(crate) fn woken(&self, queue: u128, woken: Woken) {
        // A head it keeps Messages behind moved, on any node: who heads it
        // now handed over, the queue not read for it
        // (`crate::sequence::Heads`). One it read since the move already is
        // named to the watch again, which let go of it.
        let (kept, again) = match woken.moved.map(|moved| (moved.watched, moved.at)) {
            Some((persist::storage::Watched::Head(sequence), at)) => {
                let mut heads = self.heads.locked();
                heads.get_mut(&queue).map_or((false, None), |heads| {
                    let kept = heads.moved_to(sequence, at);
                    (kept, heads.waits_at(sequence))
                })
            }
            _ => (false, None),
        };
        if let Some(again) = again {
            self.wait_on_remote(&[again], queue);
        }
        let mut state = self.lock();
        state.hand |= kept;
        if !kept || woken.due.is_some() {
            match state.woken.iter_mut().find(|(kept, _)| *kept == queue) {
                Some((_, kept)) => kept.due = woken.due,
                None => state.woken.push((queue, woken)),
            }
        }
        drop(state);
        self.wake.notify_all();
    }

    /// A pass here, or a turn of the Work Process step, of what holds
    /// `places` ended: each of those heads may have moved, and who heads it
    /// now is handed over in every queue that keeps Messages behind one, no
    /// queue read (ADR-0018, amendment 2026-12-05).
    #[expect(
        clippy::iter_over_hash_type,
        reason = "each queue's heads are told alone, so no order among them is seen"
    )]
    pub fn moved(&self, places: &[(u128, u128)]) {
        let mut moved = false;
        {
            let mut heads = self.heads.locked();
            for heads in heads.values_mut() {
                for (sequence, _) in places {
                    moved |= heads.moved(*sequence);
                }
            }
        }
        if moved {
            self.heads_moved();
        }
    }

    /// A head the step keeps Messages behind moved: who heads it now is
    /// handed over by the dispatching.
    pub(super) fn heads_moved(&self) {
        self.lock().hand = true;
        self.wake.notify_all();
    }

    /// `queued`, of `queue`, taken up from the step's heads, ended as `how`
    /// says (`crate::sequence::Heads::ended`): what it held handed over
    /// again at the next hand-over.
    pub(super) fn ended(&self, queue: u128, queued: &Queued, how: TakenUp) {
        if let Some(heads) = self.heads.locked().get_mut(&queue) {
            heads.ended(queued, how);
        }
    }

    /// `owned`, of `queue`, let go of: where the step's heads took it up,
    /// gone from them, and who heads what it held handed over.
    pub(super) fn let_go_kept(&self, queue: u128, owned: Option<&Owned>) {
        if let Some(kept) = owned.and_then(|owned| owned.kept.as_ref()) {
            self.recheck(queue, kept, TakenUp::Gone);
        }
    }

    /// `queued`, of `queue`, its pass here ended behind a head: kept by the
    /// step's heads by every place it holds, `owned` as it was let go of.
    pub(super) fn kept_behind(&self, queue: u128, owned: Option<&Owned>, queued: &Queued) {
        self.heads
            .locked()
            .entry(queue)
            .or_default()
            .behind(owned.and_then(|owned| owned.kept.as_ref()), queued);
        self.heads_moved();
    }

    /// Revisit the lane even when a local claim was refused. The dispatcher
    /// may have deferred its only head check while this take was in flight.
    pub(super) fn recheck(&self, queue: u128, queued: &Queued, how: TakenUp) {
        self.ended(queue, queued, how);
        self.heads_moved();
    }

    /// Those of `queue` taken up to wait beside the send ahead of them
    /// (`super::beside`), each to be read by its place and claimed.
    pub(super) fn beside_next(&self, queue: u128) -> Vec<Queued> {
        let mut state = self.lock();
        let mut next = Vec::new();
        state.beside_next.retain(|(of, queued)| {
            let here = *of == queue;
            if here {
                next.push(queued.clone());
            }
            !here
        });
        next
    }

    /// Whether `queue` has a Message to hand over from the step's heads:
    /// one taken up to wait beside a send here, a head moved, or a sequence
    /// cut whose kept Messages are all gone.
    pub(super) fn hands(&self, queue: u128) -> bool {
        let beside = self.lock().beside_next.iter().any(|(of, _)| *of == queue);
        if beside {
            return true;
        }
        let heads = self.heads.locked();
        heads
            .get(&queue)
            .is_some_and(|heads| heads.to_hand() || heads.refill().is_some())
    }

    /// The bound on a wake that never came, at every scan of every queue:
    /// each head the step keeps Messages behind read again, and every queue
    /// read from its start.
    #[expect(
        clippy::iter_over_hash_type,
        reason = "each queue's heads are read again alone, so no order among them is seen"
    )]
    pub(super) fn every(&self) {
        for heads in self.heads.locked().values_mut() {
            heads.moved_every();
        }
        self.lock().fresh.clear();
    }

    /// Where a read of `queue` begins now: from its start where `whole`
    /// says or none went before, else on from where its reads went
    /// (`persist::storage::DueQueue::after`).
    pub(super) fn reads_from(&self, queue: u128, whole: bool) -> (u64, u64) {
        let mut state = self.lock();
        state.lowered.remove(&queue);
        let whole = state.whole.remove(&queue) || whole;
        if whole {
            return (0, 0);
        }
        (0, state.fresh.get(&queue).copied().unwrap_or(0))
    }

    /// A read of `queue` ended, its reads gone on to `fresh` — `None` where
    /// Xmip Storage did not answer — at the latest to what was let go of
    /// while it read.
    pub(super) fn went(&self, queue: u128, fresh: Option<u64>) {
        let mut state = self.lock();
        let lowered = state.lowered.remove(&queue);
        let was = state.fresh.get(&queue).copied().unwrap_or(0);
        let now = fresh.unwrap_or(was).min(lowered.unwrap_or(u64::MAX));
        state.fresh.insert(queue, now);
    }
}
