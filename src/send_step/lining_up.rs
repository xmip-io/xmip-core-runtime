//! The Messages a Publication opens that go on to be sent, lined up
//! (`super`): each kept at the end of its destination's queue, and those
//! this node sends claimed in the same write and handed to the Send pool
//! once the Publication is written.

use context::IdentityFacts;
use journey::XmipJourneyStanding;
use message::XmipMessage;
use persist::storage::{Claim, Durable, Hold};
use route::Subscriber;
use xcore::clock::nanos;
use xcore::{IdGenerator, XmipJourneyId};

use super::admission::{Owned, Places};
use super::{Departure, SendStep, Steps, sequential};
use crate::budget::Lane;
use crate::departure::Progress;
use crate::generation::ReceivedWork;
use crate::sending::Sends;

/// What a Publication writes for the Messages that go on to be sent: each
/// in its destination's queue ([`LinedUp::holds`]), and the claims this
/// node takes on those it sends itself ([`LinedUp::claims`]).
#[derive(Debug, Default)]
pub struct LinedUp {
    /// Each Message lined up, by its Journey, and the queue it waits in.
    pub queued: Vec<(XmipJourneyId, u128)>,
    /// The claimed ones, by Journey: where each leads, its queue, its claim
    /// and the lane it is sent in.
    pub(super) claimed: Vec<(XmipJourneyId, Subscriber, u128, Claim, Lane)>,
    /// The places in the Send pool admitted for them, in each lane.
    pub(super) admitted: Places,
    /// When it was lined up, before its Publication was asked, on the
    /// step's Clock: what its claims are surely held a lease from.
    asked: Option<i128>,
}

impl LinedUp {
    /// Each Message of `departing`, lined up here, as its Publication keeps
    /// it, at the end of its queue: beside each the places it holds and the
    /// `identity` it arrived with ([`crate::sequence::Kept::bound`]).
    #[must_use]
    pub fn holds(
        &self,
        departing: &[(&XmipJourneyStanding, &Subscriber)],
        identity: &[u8],
    ) -> Vec<Hold> {
        self.queued
            .iter()
            .zip(departing)
            .map(|(&(journey, queue), (bound, to))| Hold {
                queue,
                journey,
                body: crate::sequence::Kept::bound(to, bound, identity),
            })
            .collect()
    }

    /// The claims this node takes, as its Publication writes them.
    #[must_use]
    pub fn claims(&self) -> Vec<Claim> {
        self.claimed
            .iter()
            .map(|(_, _, _, claim, _)| claim.clone())
            .collect()
    }
}

impl SendStep {
    /// The Messages of the Journeys a Publication creates that go on to be
    /// sent — each with
    /// where it leads — lined up: each kept at the end of its destination's
    /// queue, beside it the identity it arrived with in its one form
    /// ([`LinedUp::holds`]); and those this node sends, on a Send Port that
    /// is not Sequential, claimed by it in the same write, minted by `ids` —
    /// as many as the Send pool admits in each one's lane; the rest wait
    /// unclaimed for room. Each it claims is this node's from now, before
    /// its write is readable: a read of its queue meeting it before it is
    /// handed here passes it and keeps its place (open problem 443).
    #[must_use]
    pub fn line_up(
        &self,
        sends: &Sends,
        departing: &[(&XmipJourneyStanding, &Subscriber)],
        ids: &dyn IdGenerator,
    ) -> LinedUp {
        // A Send Port an operator paused claims nothing new: what is bound
        // for it waits unclaimed in its queue (`crate::scope_pause`).
        let sent_here =
            |to: &Subscriber| sends.serves(to) && !sequential(sends, to) && !self.held(to);
        let lanes: Vec<Option<Lane>> = departing
            .iter()
            .map(|(_, to)| sent_here(to).then(|| sends.lane(to)))
            .collect();
        let mut wanted = Places::default();
        for lane in lanes.iter().flatten() {
            wanted.add(*lane, 1);
        }
        let mut lined = LinedUp {
            admitted: self.admit_each(wanted),
            asked: Some(self.clock.monotonic_nanos()),
            ..LinedUp::default()
        };
        let mut places = lined.admitted;
        for ((journey, to), lane) in departing.iter().zip(lanes) {
            let queue = self.queue(to);
            let journey = journey.journey_id();
            lined.queued.push((journey, queue));
            if let Some(lane) = lane.filter(|lane| places.of(*lane) > 0) {
                places.take(lane, 1);
                let claim = Claim {
                    journey,
                    holder: self.node.clone(),
                    token: ids.next_u128(),
                    until_unix_nanos: 0,
                    fence: 0,
                };
                lined
                    .claimed
                    .push((journey, (*to).clone(), queue, claim, lane));
            }
        }
        self.publishing(&lined);
        lined
    }

    /// What `lined` claimed in its Publication, handed to the Send pool:
    /// each of `journeys` it claimed, with `message` and the
    /// identity it arrived with, `facts`, each in the place admitted for
    /// it, and let out to its far end once `durable` says the Publication
    /// is; the Message's time goes with each, the account the calling
    /// thread works for (`xcore::spent::current`), each owned with the place
    /// a read met it at before it was handed, where one did. A queue holding
    /// a Message this node sends and did not claim is read at once, or once
    /// a place frees.
    pub fn handed(
        &self,
        lined: LinedUp,
        journeys: &[XmipJourneyStanding],
        message: &XmipMessage,
        facts: &IdentityFacts,
        durable: &Durable,
    ) {
        let asked = lined.asked.unwrap_or_else(|| self.clock.monotonic_nanos());
        let until = asked.saturating_add(nanos(self.lease));
        // The Message's account, which the carrying thread works for.
        let spent = xcore::spent::current();
        let mut state = self.lock();
        state.admitted.less(lined.admitted);
        for (id, to, queue, claim, lane) in lined.claimed {
            // Where a read met it before it was handed here.
            let met = state.publishing.remove(&id).flatten();
            let Some(journey) = journeys.iter().find(|j| j.journey_id() == id) else {
                continue;
            };
            let mut departure = Departure {
                work: ReceivedWork {
                    journey: journey.clone(),
                    message: message.clone(),
                },
                facts: facts.clone(),
                to,
                lane,
                queue,
                claim,
                progress: Progress::of(journey.attempts()),
                until,
                durable: Some(durable.clone()),
                handed: true,
                spent: spent.clone(),
                measured: None,
                steps: Steps::default(),
            };
            departure.steps.ready();
            let mut owned = Owned::of(&departure);
            owned.at = met;
            state.owned.insert(id, owned);
            state.handed.push_back(departure);
        }
        for &(journey, queue) in &lined.queued {
            let claimed = state.owned.contains_key(&journey);
            if !claimed && !state.asked.contains(&queue) {
                state.asked.push(queue);
            }
        }
        drop(state);
        self.wake.notify_all();
    }

    /// `departure`, claimed by this node under a place the Send pool
    /// admitted for it (`SendStep::admit`), handed to the pool.
    pub fn hand(&self, mut departure: Departure) {
        self.own(departure.work.journey.journey_id(), Owned::of(&departure));
        departure.steps.ready();
        self.lock().handed.push_back(departure);
        self.wake.notify_all();
    }
}
