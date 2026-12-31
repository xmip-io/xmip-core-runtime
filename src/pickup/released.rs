//! What the node picks up of what its Subscriptions hold, oldest first, and
//! what it says of each once it is done with it: moved on to where it is
//! sent, delivered by its holder, passed over, or read again
//! (`runtime-model.md` section 9: *the held ones are picked up oldest
//! first*). A queue that could not be read is read again [`AGAIN`] later on
//! the node's Clock (ADR-0068, amendment 2026-11-15).

use journey::{XmipJourneyStanding, XmipJourneyState};
use persist::storage::{HandOn, Held};
use route::Subscriber;
use xcore::clock::{between, nanos};
use xcore::{Clock as _, IdGenerator};

use super::{AGAIN, Pickup};
use crate::pickup::state::Entry;

/// A held Message let go of to the node to pick up.
#[derive(Clone, Debug)]
pub struct Released {
    /// The Subscription that held it.
    pub subscription: String,
    /// Where it leads.
    pub destination: Subscriber,
    /// Its place, its Message's Journey and what the holder kept beside it.
    pub held: Held,
}

impl Pickup {
    /// [`Pickup::released`], once there is something to pick up: waited for
    /// until a resume or a hold lets go of it, a queue that could not be read
    /// is to be read again, or the node's stop closes the pickup
    /// ([`Pickup::close`]), which answers nothing.
    pub fn awaited(&self, max: usize) -> Vec<Released> {
        let mut state = self.lock();
        loop {
            let now = self.clock.monotonic_nanos();
            if state.closed {
                return Vec::new();
            }
            if state.ready(now) {
                break;
            }
            state = match state.again_at() {
                Some(at) => {
                    let left = between(now, at);
                    self.wake.wait_timeout(&self.state, state, left).0
                }
                None => self.wake.wait(&self.state, state),
            };
        }
        drop(state);
        self.released(max)
    }

    /// The node stops: a wait for something to pick up ends now, and each
    /// after it before it begins.
    pub fn close(&self) {
        self.lock().closed = true;
        self.wake.notify_all();
    }

    /// Up to `max` held Messages the node is to pick up now, oldest first
    /// in each queue. Each is the node's until it says it is [`Pickup::moved`], [`Pickup::passed`]
    /// or to be read [`Pickup::again`]. A queue that could not be read is
    /// audited and read again, from where it was, after a while.
    pub fn released(&self, max: usize) -> Vec<Released> {
        let state = self.lock();
        let now = self.clock.monotonic_nanos();
        let asks: Vec<(usize, u128, u64)> = state
            .entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.ready(now))
            .map(|(index, entry)| (index, entry.queue, entry.cursor))
            .collect();
        drop(state);
        let most = u32::try_from(max.max(1)).unwrap_or(u32::MAX);
        let mut taken = Vec::new();
        for (index, queue, from) in asks {
            let read = self.storage.read_held(queue, from, most);
            let mut state = self.lock();
            let entry = &mut state.entries[index];
            if entry.standing.paused || entry.cursor != from {
                continue;
            }
            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    let failed = self.clock.monotonic_nanos();
                    entry.not_before = Some(failed.saturating_add(nanos(AGAIN)));
                    drop(state);
                    self.failed("subscription.pickup", &error.to_string());
                    continue;
                }
            };
            entry.not_before = None;
            let ended = read.held.len() < most as usize;
            for held in read.held {
                entry.cursor = held.sequence + 1;
                if entry.taken.insert(held.sequence) {
                    taken.push(Released {
                        subscription: entry.configured.name().to_string(),
                        destination: entry.configured.subscription.destination.clone(),
                        held,
                    });
                }
            }
            if ended {
                entry.pending = false;
            }
        }
        taken
    }

    /// `released` moved on, in one hand-on, out of its Subscription's queue
    /// and to the end of the queue of where it leads (`crate::held_work`).
    pub fn moved(&self, released: &Released, payload_bytes: Option<u64>) {
        self.settle(released, |entry| {
            entry.held = entry.held.saturating_sub(1);
            entry.picked_up += 1;
            entry.payload_bytes = entry
                .payload_bytes
                .zip(payload_bytes)
                .map(|(before, bytes)| before.saturating_add(bytes));
        });
    }

    /// `released` let go of for good, its `journey` written Completed, out of
    /// its queue in one hand-on under a claim: a held Message its holder
    /// carried on by a way of its own.
    ///
    /// # Errors
    /// In words, where Xmip Storage did not take it or another holds its
    /// claim: it is still held, and the holder reads it again
    /// ([`Pickup::again`]).
    pub fn delivered(
        &self,
        released: &Released,
        journey: &XmipJourneyStanding,
    ) -> Result<(), String> {
        let left = vec![released.held.hold.queue];
        self.written(released, (journey, XmipJourneyState::Completed), left)?;
        self.moved(released, None);
        Ok(())
    }

    /// The next entry of `journey`, saying it stands in `state`, written in
    /// one hand-on under a claim that leaves the queues `leaves`.
    fn written(
        &self,
        released: &Released,
        (journey, state): (&XmipJourneyStanding, XmipJourneyState),
        leaves: Vec<u128>,
    ) -> Result<(), String> {
        let id = released.held.hold.journey;
        let token = xcore::UuidV7Generator.next_u128();
        let lease = crate::send_step::SEND_LEASE;
        let claim = self
            .storage
            .claim(id, &self.node, token, lease)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("the Message of the Journey {id} is claimed by another"))?;
        let execution = xcore::ExecutionId::new(xcore::UuidV7Generator.next_u128());
        let now = xcore::SystemClock.unix_timestamp_nanos();
        let mut step = journey.step(execution, "carry_on", now);
        step.state = state;
        let let_go = HandOn {
            claim,
            result: crate::ledger::entered(journey, step).1,
            messages: Vec::new(),
            next: Vec::new(),
            leaves,
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        match self.storage.hand_on(let_go) {
            Ok((true, _)) => Ok(()),
            Ok((false, _)) => Err(format!(
                "the claim on the Message of the Journey {id} lapsed"
            )),
            Err(error) => Err(error.to_string()),
        }
    }

    /// `released` could not be carried on by its holder: its `journey`
    /// written Failed, and still held, its Message with it,
    /// until a resume reads its queue again.
    ///
    /// # Errors
    /// In words, where Xmip Storage did not take it: the holder reads it
    /// again ([`Pickup::again`]).
    pub fn kept(&self, released: &Released, journey: &XmipJourneyStanding) -> Result<(), String> {
        let failed = (journey, XmipJourneyState::Failed);
        self.written(released, failed, Vec::new())?;
        self.passed(released);
        Ok(())
    }

    /// `released` is passed over as it is: still held, not tried now.
    pub fn passed(&self, released: &Released) {
        self.settle(released, |_| {});
    }

    /// `released` cannot be picked up for what the Ledger holds of it, said
    /// in `why`: audited, and passed over, still held, for an operator.
    pub fn unreadable(&self, released: &Released, why: &str) {
        self.failed(
            "subscription.pickup",
            &format!(
                "the Message of the Journey {} held by '{}' is not picked up: {why}",
                released.held.hold.journey, released.subscription
            ),
        );
        self.passed(released);
    }

    /// `released` could not be picked up for a fault that passes — Xmip
    /// Storage did not answer — so it and everything after it in its queue
    /// is read again, after a while, from its place.
    pub fn again(&self, released: &Released) {
        let not_before = self.clock.monotonic_nanos().saturating_add(nanos(AGAIN));
        let mut state = self.lock();
        let Some(index) = state.index(&released.subscription) else {
            return;
        };
        let entry = &mut state.entries[index];
        let sequence = released.held.sequence;
        entry.taken.remove(&sequence);
        if sequence < entry.cursor {
            entry.cursor = sequence;
        }
        entry.pending = true;
        entry.not_before = Some(not_before);
        drop(state);
    }

    fn settle(&self, released: &Released, done: impl FnOnce(&mut Entry)) {
        let mut state = self.lock();
        let Some(index) = state.index(&released.subscription) else {
            return;
        };
        let entry = &mut state.entries[index];
        entry.taken.remove(&released.held.sequence);
        done(entry);
        drop(state);
    }
}
