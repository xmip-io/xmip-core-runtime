//! The claims of work in flight, renewed while it runs, and what a renewal
//! that does not succeed means (`runtime-model.md` section 10, *Corrected
//! 2026-10-06*; ADR-0018, amendment 2026-10-06).
//!
//! **Lost is lost.** A renewal Xmip Storage answers with no claim — the
//! claim lapsed and another node took it, or it ended — means the Message
//! is another holder's: no Location is tried for it again from here, no
//! hand-on is written for it, its loss is counted at its Send Port and
//! audited once. A send already under way cannot be called back; it carries
//! the Journey's identifier, the key the far end deduplicates by (section
//! 15), so the other holder's send of it is the same delivery.
//!
//! **Xmip Storage not answering is a flat-out error.** A renewal it does not
//! answer leaves the claim unconfirmed, and its Send Port is Done from the
//! first, its evidence naming Xmip Storage as what did not answer and since
//! when (the owner, 2026-10-06: *Storage is not here is a flat-out error*);
//! until 2026-10-06 it was Stressed. **Attempts are bounded.** A claim is
//! surely held a lease from when the request that last
//! confirmed it was asked — a lease the Storage node counts from its own
//! later now — so this node goes on trying Locations only until then, on
//! its own clock, never comparing two. Past it the claim is presumed lost:
//! audited once, and no Location is tried from here until a renewal
//! answers again. Whatever this node writes after is conditional on the
//! claim in Xmip Storage, which decides. Until 2026-10-06 every renewal's
//! answer was dropped, and a node that had lost its claim went on sending.

use xcore::JourneyId;
use xcore::clock::{between, nanos};

use super::figures::at;
use super::{Departure, SendStep};
use crate::sequence::TakenUp;

/// Where a claim this node owns stands, each moment a reading of the
/// step's Clock (ADR-0068, amendment 2026-11-15).
#[derive(Clone, Copy, Debug)]
pub(super) struct Standing {
    /// Surely held until then, on this node's clock.
    until: i128,
    /// Since when its renewal has not been answered.
    unconfirmed: Option<i128>,
    /// A renewal found it another's.
    lost: bool,
    /// Its prolonged uncertainty was audited.
    said: bool,
}

impl Standing {
    /// A claim confirmed until `until`.
    pub(super) const fn confirmed(until: i128) -> Self {
        Self {
            until,
            unconfirmed: None,
            lost: false,
            said: false,
        }
    }

    const fn holds(&self, now: i128) -> bool {
        !self.lost && now < self.until
    }

    /// Since when its renewal has been unanswered, if it is now: when the
    /// first renewal Xmip Storage did not answer was asked.
    pub(super) const fn unanswered_since(&self) -> Option<i128> {
        self.unconfirmed
    }
}

/// What a renewal answered.
enum Renewed {
    Held(persist::storage::Claim),
    Lost,
    Unanswered(String),
}

impl SendStep {
    /// Whether the Message of the Journey `id` is surely this node's to send
    /// now: owned,
    /// its claim not found another's, and confirmed within a lease.
    #[must_use]
    pub fn holds(&self, id: JourneyId) -> bool {
        let now = self.clock.monotonic_nanos();
        self.lock()
            .owned
            .get(&id)
            .is_some_and(|owned| owned.standing.holds(now))
    }

    /// Whether a renewal found the claim on the Message of the Journey `id`
    /// another's.
    #[must_use]
    pub fn is_lost(&self, id: JourneyId) -> bool {
        self.lock()
            .owned
            .get(&id)
            .is_some_and(|owned| owned.standing.lost)
    }

    /// Renew the claim of every Message in flight every third of a lease,
    /// counted from when the last round began, until the step is closed and
    /// nothing is in flight: its own thread, so a send that takes longer
    /// than a lease, or one queued behind a long scan, is not taken up by
    /// another node meanwhile. A round is one request for every claim, so
    /// an answer Xmip Storage is slow to give costs the round one wait, never
    /// one per claim, and a round always ends well inside a lease. **The
    /// first round is at once** (2026-11-15): what a Publication claimed
    /// before this thread began — one a loaded machine starts a while after
    /// it is spawned — is renewed as soon as it can be, never a third of a
    /// lease later on top.
    pub(super) fn renewing(&self) {
        let mut next = self.clock.monotonic_nanos();
        let mut state = self.lock();
        loop {
            if state.closed && state.owned.is_empty() {
                return;
            }
            let now = self.clock.monotonic_nanos();
            if next <= now {
                drop(state);
                self.renew();
                next = now.saturating_add(nanos(self.lease / 3));
                state = self.lock();
                continue;
            }
            state = self
                .wake
                .wait_timeout(&self.state, state, between(now, next))
                .0;
        }
    }

    /// Renew the claim of every Message in flight that is not found lost,
    /// in one request, and keep where each stands.
    fn renew(&self) {
        let state = self.lock();
        let flying: Vec<_> = state
            .owned
            .values()
            .filter(|owned| !owned.standing.lost)
            .map(|owned| owned.claim.clone())
            .collect();
        drop(state);
        if flying.is_empty() {
            return;
        }
        let asked = self.clock.monotonic_nanos();
        let mut answered = self.storage.renew(&flying, self.lease);
        for claim in flying {
            let renewed = match &mut answered {
                // Each answer taken by the one claim it is for, never copied.
                Ok(held) => held
                    .iter()
                    .position(|held| held.journey == claim.journey && held.token == claim.token)
                    .map_or(Renewed::Lost, |found| {
                        Renewed::Held(held.swap_remove(found))
                    }),
                Err(why) => Renewed::Unanswered(why.to_string()),
            };
            self.renewed(&claim, asked, renewed);
        }
    }

    /// Where `claim`, renewed as asked at `asked`, stands now; a loss and a
    /// prolonged uncertainty each audited once. An answer for a claim this
    /// node no longer holds the Message by — the send ended and an operator's
    /// Resume claimed it again under a new token — says nothing of the new
    /// claim, and is dropped.
    fn renewed(&self, claim: &persist::storage::Claim, asked: i128, renewed: Renewed) {
        let id = claim.journey;
        let mut state = self.lock();
        let Some(owned) = state.owned.get_mut(&id) else {
            return;
        };
        if owned.claim.token != claim.token {
            return;
        }
        let standing = &mut owned.standing;
        let said = match renewed {
            Renewed::Held(claim) => {
                owned.claim = claim;
                let until = standing.until.max(asked.saturating_add(nanos(self.lease)));
                *standing = Standing::confirmed(until);
                None
            }
            Renewed::Lost if standing.lost => None,
            Renewed::Lost => {
                standing.lost = true;
                Some(format!(
                    "the claim on the Message of the Journey {id} is another's now: no \
                     Location is tried for it again from here, and a send already under way \
                     carries its Journey's identifier for the far end to deduplicate"
                ))
            }
            Renewed::Unanswered(why) => {
                standing.unconfirmed.get_or_insert(asked);
                if standing.holds(self.clock.monotonic_nanos()) || standing.said {
                    None
                } else {
                    standing.said = true;
                    Some(format!(
                        "Xmip Storage has not confirmed the claim on the Message of the \
                         Journey {id} for longer than its lease, so it is presumed lost: no \
                         Location is tried for it from here until a renewal is answered ({why})"
                    ))
                }
            }
        };
        drop(state);
        if let Some(problem) = said {
            self.failed(&problem);
        }
    }

    /// The Message of `departure` no longer this node's — found another's,
    /// or its claim presumed lapsed — let go of, counted at its Send Port,
    /// and, where it was not said before, audited with `why`.
    pub(super) fn lost(&self, departure: &Departure, why: &str) {
        let id = departure.work.journey.journey_id();
        let mut state = self.lock();
        let said = state
            .owned
            .get(&id)
            .is_some_and(|owned| owned.standing.lost || owned.standing.said);
        at(&mut state.figures, departure.to.name(), |figures| {
            figures.lost += 1;
        });
        let owned = state.let_go((id, departure.queue), self.letting_go(), false);
        state.freed();
        drop(state);
        self.let_go_kept(departure.queue, owned.as_ref(), TakenUp::Gone);
        self.wake.notify_all();
        if !said {
            self.failed(&format!(
                "the Message of the Journey {id} to {}: {why}",
                departure.to
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use persist::storage::Claim;

    use super::*;
    use crate::send_step::admission::Owned;
    use crate::send_step::fixture::step;

    /// `leases` leases from now on `step`'s clock.
    fn leases_on(step: &SendStep, leases: u32) -> i128 {
        step.clock.monotonic_nanos() + nanos(step.lease * leases)
    }

    fn claim(token: u128) -> Claim {
        Claim {
            journey: JourneyId::new(7),
            holder: configure::fixture::test_cluster().node_scope(0),
            token,
            until_unix_nanos: 0,
            fence: 0,
        }
    }

    /// The Message owned under `claim`, confirmed a lease from now.
    fn owning(step: &SendStep, claim: Claim) {
        let owned = Owned {
            claim,
            port: "Out".to_string(),
            lane: crate::budget::Lane::Small,
            standing: Standing::confirmed(leases_on(step, 1)),
            at: None,
            kept: None,
        };
        step.lock().owned.insert(JourneyId::new(7), owned);
    }

    #[test]
    fn a_late_answer_for_an_earlier_claim_says_nothing_of_the_claim_held_now() {
        let step = step();
        let (old, new) = (claim(1), claim(2));
        // The renewal of `old` asked, then the send ended and an operator's
        // Resume claimed the Message again under `new`, before it answered.
        owning(&step, new.clone());
        let asked = step.clock.monotonic_nanos() - nanos(step.lease * 2);

        step.renewed(&old, asked, Renewed::Lost);
        step.renewed(&old, asked, Renewed::Unanswered("late".to_string()));

        let id = JourneyId::new(7);
        assert!(!step.is_lost(id), "the new claim is not marked lost");
        assert!(step.holds(id), "the new claim still holds");
        let owned = step.lock().owned[&id].clone();
        assert_eq!(owned.standing.unanswered_since(), None, "nor unconfirmed");

        step.renewed(&new, step.clock.monotonic_nanos(), Renewed::Lost);
        assert!(step.is_lost(id), "an answer for the claim held now counts");
    }

    #[test]
    fn a_renewer_that_begins_after_its_claims_were_taken_renews_them_at_once() {
        let step = step();
        let id = JourneyId::new(7);
        let holder = configure::fixture::test_cluster().node_scope(0);
        let taken = step.storage.claim(id, &holder, 1, step.lease);
        let taken = taken.expect("asked").expect("taken");
        owning(&step, taken.clone());
        let renewed = || step.lock().owned[&id].claim.until_unix_nanos != taken.until_unix_nanos;
        std::thread::scope(|scope| {
            scope.spawn(|| step.renewing());
            let _closing = Closing(&step);
            // At once: a sixth of a lease, half the third a round waited for
            // until 2026-11-15 before its first.
            let within = Instant::now() + step.lease / 6;
            while !renewed() {
                assert!(Instant::now() < within, "renewed as the renewer began");
                std::thread::yield_now();
            }
        });
    }

    /// The step let go of, owning nothing, however the test ends: its
    /// renewer ends with it.
    struct Closing<'a>(&'a SendStep);

    impl Drop for Closing<'_> {
        fn drop(&mut self) {
            self.0.lock().owned.clear();
            self.0.close();
        }
    }

    #[test]
    fn a_renewal_keeps_a_later_deadline_it_knew() {
        let step = step();
        let id = JourneyId::new(7);
        let kept = leases_on(&step, 10);
        owning(&step, claim(1));
        step.lock().owned.get_mut(&id).expect("owned").standing = Standing::confirmed(kept);

        step.renewed(
            &claim(1),
            step.clock.monotonic_nanos(),
            Renewed::Held(claim(1)),
        );

        let owned = step.lock().owned[&id].clone();
        assert!(owned.standing.until >= kept, "not shortened to a lease");
    }
}
