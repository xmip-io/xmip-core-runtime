//! Admission to the Send pool: the one door every Message this node sends
//! goes through, whether a Publication claims it in its own write, a
//! resumed Subscription moves it, or a scan finds it in its queue.
//!
//! **What the node holds is bounded by the pool's threads.** A Message is
//! claimed and taken into memory only under a place the pool has room for:
//! its most threads, less every Message this node owns — handed, queued or
//! sending — and every place admitted and not yet owned. What has no place
//! stays durable and unclaimed in its queue, and its queue is read again
//! the moment a place frees, so a slow far end leaves its backlog in the
//! Ledger, never in memory. Until 2026-10-06 only a scan asked for room: a
//! Publication claimed every Message it queued for a Port this node sends
//! and handed it on, and the pool queued whatever came, however much.
//!
//! **Each lane has places of its own** (open problem 256): the small lane
//! the pool's most, the large lane `[tuning] large_threads`, a Message's
//! place taken in its Send Port's lane ([`crate::budget::Lane`]), so a
//! large Message never takes a place a small one waits for.
//!
//! **A Message waiting for a retry holds no place** (the owner,
//! 2026-10-16; open problem 43). Its hand-on releases its claim and keeps
//! its due time at its place in its queue, and its place in the pool frees
//! with it, so one far end that fails cannot fill the places every Port
//! shares: a scan takes it up again once it is due. Until 2026-10-16 it
//! stayed owned, its claim kept to its due time, and counted here.
//!
//! **What it owns, it owns under a claim** ([`Owned`]): each Message's
//! claim, its Send Port, its lane, and where the claim stands
//! ([`super::renewal`]). A Publication's claims are owned only where Xmip
//! Storage's answer says this node holds them ([`SendStep::confirmed`]).

use persist::storage::Claim;
use xcore::XmipJourneyId;

use super::claimed::{Spot, Untaken};
use super::{Departure, LinedUp, SendStep, State, renewal};
use crate::budget::Lane;
use crate::sequence::{Queued, TakenUp};

/// A Message this node holds claimed, in flight on the Send pool: its Send
/// Port, the lane its place is in, where its claim stands, its due time and
/// place in its queue where a read met it, and, where the step's heads took
/// it up, as they keep it — ended as its send settles.
#[derive(Clone, Debug)]
pub(super) struct Owned {
    pub(super) claim: Claim,
    pub(super) port: String,
    pub(super) lane: Lane,
    pub(super) standing: renewal::Standing,
    pub(super) at: Option<(u64, u64)>,
    pub(super) kept: Option<Queued>,
}

impl Owned {
    /// `departure`, owned: its claim confirmed until its `until`; where it
    /// stands in its queue not known yet.
    pub(super) fn of(departure: &Departure) -> Self {
        Self {
            claim: departure.claim.clone(),
            port: departure.to.name().to_string(),
            lane: departure.lane,
            standing: renewal::Standing::confirmed(departure.until),
            at: None,
            kept: None,
        }
    }
}

/// Places in the Send pool, in each lane.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Places {
    small: usize,
    large: usize,
}

impl Places {
    /// The places in `lane`.
    pub(super) const fn of(self, lane: Lane) -> usize {
        match lane {
            Lane::Small => self.small,
            Lane::Large => self.large,
        }
    }

    /// `count` more in `lane`.
    pub(super) const fn add(&mut self, lane: Lane, count: usize) {
        *self.at(lane) += count;
    }

    /// `count` fewer in `lane`, none at least.
    pub(super) const fn take(&mut self, lane: Lane, count: usize) {
        let at = self.at(lane);
        *at = at.saturating_sub(count);
    }

    /// `other`'s fewer, in each lane.
    pub(super) const fn less(&mut self, other: Self) {
        self.take(Lane::Small, other.small);
        self.take(Lane::Large, other.large);
    }

    const fn is_empty(self) -> bool {
        self.small == 0 && self.large == 0
    }

    const fn at(&mut self, lane: Lane) -> &mut usize {
        match lane {
            Lane::Small => &mut self.small,
            Lane::Large => &mut self.large,
        }
    }
}

impl SendStep {
    pub(crate) fn peak_share(&self, lane: Lane) -> f64 {
        let mut state = self.lock();
        let places = self.places(lane).max(1);
        let held = places - self.room_in(&state, lane);
        let peak = std::mem::replace(state.peak.at(lane), held);
        drop(state);
        crate::pressure::share(peak.max(held) as u64, places as u64)
    }

    fn reserve(&self, state: &mut State, lane: Lane, wanted: usize) -> usize {
        let room = self.room_in(state, lane);
        let admitted = wanted.min(room);
        state.admitted.add(lane, admitted);
        let held = self.places(lane).max(1) - (room - admitted);
        let peak = state.peak.at(lane);
        *peak = (*peak).max(held);
        admitted
    }

    /// Places in the Send pool for up to `wanted` Messages in `lane`: as
    /// many as it has room for there now, each held until the Message it
    /// was taken for is owned ([`SendStep::own`]) or the place is given
    /// back ([`SendStep::withdraw`]).
    pub(crate) fn admit(&self, lane: Lane, wanted: usize) -> usize {
        let mut state = self.lock();
        self.reserve(&mut state, lane, wanted)
    }

    /// Places for up to `wanted` Messages, in each lane: as
    /// [`SendStep::admit`], under one lock.
    pub(super) fn admit_each(&self, wanted: Places) -> Places {
        let mut state = self.lock();
        let mut admitted = Places::default();
        for lane in [Lane::Small, Lane::Large] {
            admitted.add(lane, self.reserve(&mut state, lane, wanted.of(lane)));
        }
        admitted
    }

    /// `places` admitted in `lane` and not used: what a move Xmip Storage
    /// did not take had them, or a scan claimed nothing with one.
    pub(crate) fn withdraw(&self, lane: Lane, places: usize) {
        let mut given = Places::default();
        given.add(lane, places);
        self.give_back(given);
    }

    /// What `lined` claims, this node's from before its Publication's write
    /// is readable until it is handed here ([`SendStep::handed`]) or given
    /// up: a read of its queue between the two passes it, its place kept
    /// for its pass (`super::scan::offer`). Until 2026-12-07 such a read
    /// took it up as no one's, and gave it back once its claim was refused
    /// as another's; its pass, ended behind its Stream's head, found the
    /// reads gone past it, and it waited for the scan of every queue (open
    /// problem 443).
    pub(super) fn publishing(&self, lined: &LinedUp) {
        if lined.claimed.is_empty() {
            return;
        }
        let mut state = self.lock();
        for (id, ..) in &lined.claimed {
            state.publishing.insert(*id, None);
        }
    }

    /// What `lined` claims, no longer this node's to be handed.
    fn unpublished(&self, lined: &LinedUp) {
        if lined.claimed.is_empty() {
            return;
        }
        let mut state = self.lock();
        for (id, ..) in &lined.claimed {
            state.publishing.remove(id);
        }
    }

    /// The places `lined` was admitted, given back, and what it claims no
    /// longer this node's: its Publication was not written, or nothing it
    /// claimed is to be sent here.
    pub(crate) fn withdrawn(&self, lined: &LinedUp) {
        self.unpublished(lined);
        self.give_back(lined.admitted);
    }

    /// `places` admitted and not used, given back, in each lane.
    fn give_back(&self, places: Places) {
        if places.is_empty() {
            return;
        }
        let mut state = self.lock();
        state.admitted.less(places);
        state.freed();
        drop(state);
        self.wake.notify_all();
    }

    /// `lined` as its Publication's write answered: only the claims Xmip
    /// Storage says this node `holds` are sent from here, and the place of
    /// every other is given back. A Publication asked again after a lost
    /// answer holds none another node has taken up since, so a Message sent
    /// meanwhile is never sent a second time from here, nor known here as
    /// this node's.
    pub(crate) fn confirmed(&self, lined: &mut LinedUp, holds: &[Claim]) {
        // Each claim as Xmip Storage holds it: with the fence it set.
        let held = |claim: &Claim| {
            holds
                .iter()
                .find(|kept| kept.journey == claim.journey && kept.token == claim.token)
                .cloned()
        };
        let mut gone = Places::default();
        let mut others = Vec::new();
        lined.claimed = std::mem::take(&mut lined.claimed)
            .into_iter()
            .filter_map(|(id, to, queue, claim, lane)| {
                let Some(kept) = held(&claim) else {
                    gone.add(lane, 1);
                    others.push(id);
                    return None;
                };
                Some((id, to, queue, kept, lane))
            })
            .collect();
        if !others.is_empty() {
            let mut state = self.lock();
            for id in &others {
                state.publishing.remove(id);
            }
        }
        lined.admitted.less(gone);
        self.give_back(gone);
    }

    /// How many more Messages the Send pool can take in `lane` now: its
    /// places there, less every Message this node owns there and every
    /// place admitted there for one.
    pub(crate) fn room(&self, lane: Lane) -> usize {
        self.room_in(&self.lock(), lane)
    }

    fn room_in(&self, state: &State, lane: Lane) -> usize {
        let owned = state
            .owned
            .values()
            .filter(|owned| owned.lane == lane)
            .count();
        let held = owned + state.admitted.of(lane);
        self.places(lane).max(1).saturating_sub(held)
    }

    /// The places in `lane`: the pool's most in the small lane, `[tuning]
    /// large_threads` in the large.
    const fn places(&self, lane: Lane) -> usize {
        match lane {
            Lane::Small => self.limits.most,
            Lane::Large => self.large,
        }
    }

    /// The bounds of the pool its sends run on: the threads of both lanes,
    /// each lane held to its own by admission.
    pub(super) const fn pool(&self) -> crate::pool::Limits {
        crate::pool::Limits {
            most: self.limits.most + self.large,
            ..self.limits
        }
    }

    /// The Message of the Journey `id`, claimed under a place admitted for
    /// it in its lane, owned now.
    pub(super) fn own(&self, id: XmipJourneyId, owned: Owned) {
        let mut state = self.lock();
        state.admitted.take(owned.lane, 1);
        state.taking.remove(&id);
        state.owned.insert(id, owned);
    }

    /// The Message standing at `spot`, found by a scan and not claimed by
    /// this node after all, as `untaken` says, and its place given back: let
    /// go of by the step's heads where they took it up, and its queue read
    /// again from it where Xmip Storage did not answer.
    pub(super) fn untake(&self, spot: &Spot, untaken: Untaken) {
        let mut state = self.lock();
        if let Some(lane) = state.taking.remove(&spot.id) {
            state.admitted.take(lane, 1);
        }
        if untaken == Untaken::Unanswered {
            state.lower(spot.queue, spot.at);
        }
        state.freed();
        drop(state);
        if let Some(kept) = &spot.kept {
            self.recheck(spot.queue, kept, TakenUp::Gone);
        }
        self.wake.notify_all();
    }

    /// Whether a scan of this node took the Message of the Journey `id` and
    /// is claiming it now: what a test reads of a scan's take. A test's,
    /// never a node's.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn takes(&self, id: XmipJourneyId) -> bool {
        self.lock().taking.contains_key(&id)
    }

    /// `queue` holds Messages the pool had no room for: read again as soon
    /// as a place frees. `found`, where its read found one: its lane and
    /// since when it waits, the oldest waiting there now, since the queue
    /// is read in order; kept until the queue is read whole.
    pub(super) fn starve(&self, queue: u128, found: Option<(Lane, i64)>) {
        let mut state = self.lock();
        if !state.starved.contains(&queue) {
            state.starved.push(queue);
        }
        if let Some(found) = found {
            state.waiting.insert(queue, found);
        }
    }

    /// The pressure on its places in `lane` at `now`: the Messages it holds
    /// there against its places, the queues holding one with no place, and
    /// how long the oldest of those has waited (ADR-0076 clause 1). Read
    /// once a publication, under the lock its figures are read under.
    pub(crate) fn pressure(&self, lane: Lane, now: i64) -> observe::Pressure {
        let state = self.lock();
        let places = self.places(lane).max(1);
        let held = places - self.room_in(&state, lane);
        let waiting = state.waiting.values().filter(|(at, _)| *at == lane);
        let oldest = waiting.clone().map(|(_, since)| *since).min();
        let waiting = waiting.count();
        drop(state);
        observe::Pressure {
            held: held as u64,
            most: places as u64,
            waiting: waiting as u64,
            waited_ms: oldest.map_or(0, |since| crate::pressure::waited_ms(since, now)),
        }
    }
}

impl State {
    /// A place in the Send pool freed: every queue that had Messages
    /// waiting for one is read now.
    pub(super) fn freed(&mut self) {
        for queue in std::mem::take(&mut self.starved) {
            if !self.asked.contains(&queue) {
                self.asked.push(queue);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tuning::Tuning;

    #[test]
    fn each_lane_admits_to_its_own_places_and_a_full_one_leaves_the_other_room() {
        let tuning = Tuning {
            large_threads: 2,
            ..Tuning::default()
        };
        let step = super::super::fixture::step_tuned(&tuning);
        let small = step.room(Lane::Small);
        assert_eq!(small, tuning.send().most);
        assert_eq!(step.room(Lane::Large), 2);
        assert_eq!(step.pool().most, small + 2);

        assert_eq!(step.admit(Lane::Large, 5), 2, "the large lane's places");
        assert_eq!(step.room(Lane::Large), 0);
        assert_eq!(step.room(Lane::Small), small, "the small lane untouched");
        assert_eq!(step.admit(Lane::Small, 1), 1);

        step.withdraw(Lane::Large, 1);
        assert_eq!(step.room(Lane::Large), 1);
        let mut wanted = Places::default();
        wanted.add(Lane::Large, 3);
        wanted.add(Lane::Small, 1);
        let admitted = step.admit_each(wanted);
        assert_eq!((admitted.of(Lane::Small), admitted.of(Lane::Large)), (1, 1));
    }
}
