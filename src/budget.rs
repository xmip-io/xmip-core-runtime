//! What a node holds at once across its pools, beside each pool's own bound
//! (`runtime-model.md` section 3, *Threads, pools and chunks*; open problem
//! 38): the arrivals its Receive Locations carry, the bytes of Streams
//! those carries hold, and the bytes of Messages its sends hold; and the
//! most of one Message it holds whole ([`Ceiling`]).
//!
//! **A pool bounds threads; a budget bounds what they hold.** Each Receive
//! Location keeps a pool of its own, its isolation, so a node of many
//! Locations had no ceiling of its own; the Send pool admitted a count of
//! Messages, whatever their size. A [`Budget`] is that bound: a carry or a
//! send holds its charge from it while it runs, and one with no room waits
//! for a holder to let go — nothing is dropped or taken from a far end that
//! has no room.
//!
//! **Nothing above the ceiling is held whole** (open problems 38 and 50;
//! the owner, 2026-12-02: *Yes, go ahead*). A step that must hold a Message
//! whole — a bound schema, a path into its content, a transport that
//! gathers its body — takes it only up to the node's [`Ceiling`],
//! `[tuning] whole_chunks`, by default its byte budget, and refuses one
//! above it in words ([`Over`]). A budget answers to a ceiling too: a
//! charge above it is refused, never held, and one up to it that is above
//! the whole budget waits until it is alone. Until 2026-12-02 a charge
//! above the whole budget went alone held as the whole budget, so a Message
//! larger than the budget was held whole and counted as less.
//!
//! **Large Messages take a lane of their own** (open problem 256; the
//! owner, 2026-12-02: *What if we would have a switch, like Allow Large
//! Message. Such a switch would allow large messages*). A Message over the
//! ceiling is large; only a Receive Location and a Send Port with
//! `allow_large_message` take one, and every Message of theirs, small ones
//! too, takes the node's large [`Lane`]: carries, bytes and send places of
//! its own, `[tuning] large_threads` and `large_chunks_per_thread`, so a
//! large Message never waits ahead of the small ones, nor they ahead of it.
//!
//! Every budget is the node's `[tuning]`, a default only (`crate::tuning`):
//! per hardware thread, as the pools are, and in chunks, as the Ledger
//! writes and reads a Stream.

use std::sync::{Mutex, MutexGuard};
use xcore::lock::Locked;

use xcore::wake::Wake;

use crate::pressure::{Gauge, Pools};
use crate::tuning::Tuning;

mod ceiling;
mod held;

pub use ceiling::{Ceiling, Over};
pub use held::Held;
use held::Holding;

/// The arrivals the node carries at once across all its Receive Locations
/// for each of the machine's hardware threads, where the node's `[tuning]
/// node_receive_threads_per_hardware_thread` does not say: four, twice one
/// Location's pool, so two Locations at their most still carry together —
/// the assistant's drafting, 2026-10-19, for the owner to overrule.
pub const NODE_RECEIVE_THREADS_PER_HARDWARE_THREAD: usize = 4;

/// The chunks of Streams the node's carries hold, for each arrival it
/// carries at once, where `[tuning] receive_chunks_per_thread` does not say:
/// what one carry holds ([`CARRY_CHUNKS`]), so by default the carries bound
/// the bytes, and a node set lower holds fewer bytes than carries.
#[expect(
    clippy::cast_possible_truncation,
    reason = "CARRY_CHUNKS is eight, which every usize holds"
)]
pub const RECEIVE_CHUNKS_PER_THREAD: usize = CARRY_CHUNKS as usize;

/// The chunks of Messages the node's sends hold, for each thread of the
/// Send pool, where `[tuning] send_chunks_per_thread` does not say: sixteen,
/// about a mebibyte each, so a send that streams ([`STREAM_CHUNKS`]) never
/// waits for bytes before the pool is full, and Messages a transport gathers
/// whole wait for room once they hold that much — the assistant's
/// drafting, 2026-10-19, for the owner to overrule.
pub const SEND_CHUNKS_PER_THREAD: usize = 16;

/// The chunks one carry holds at most: the chunk it writes to the Ledger
/// and the one it reads ahead, and what Xmip Storage encodes and seals of
/// the chunk written — measured 2026-10-19 at seven chunks at most for a
/// Stream of 64 MiB (`tests/ledger/bounded.rs`), counted as eight.
pub const CARRY_CHUNKS: u64 = 8;

/// The chunks one send that streams holds at most, of a Message a chunk or
/// more long: what Xmip Storage reads, opens and decodes of a chunk, the
/// chunk lent to the transport, and the piece it writes on — measured
/// 2026-10-19 at a little over five chunks for a Message of 64 MiB
/// (`tests/ledger/send_streamed.rs`), counted as six.
pub const STREAM_CHUNKS: u64 = 6;

/// The threads of the node's large lane, where `[tuning] large_threads`
/// does not say: four — the large Messages it carries in at once, and the
/// most it sends at once, beside its Receive Locations' pools and its Send
/// pool, whatever the machine; a large Message waits on its far end and on
/// the Ledger, not on a processor — the assistant's drafting, 2026-12-03,
/// for the owner to overrule.
pub const LARGE_THREADS: usize = 4;

/// The chunks of large Messages the large lane holds at once, for each of
/// its threads, where `[tuning] large_chunks_per_thread` does not say:
/// sixteen, as a send thread's ([`SEND_CHUNKS_PER_THREAD`]), room for what
/// a carry ([`CARRY_CHUNKS`]) or a send that streams ([`STREAM_CHUNKS`])
/// holds of any Message — the assistant's drafting, 2026-12-03, for the
/// owner to overrule.
pub const LARGE_CHUNKS_PER_THREAD: usize = 16;

/// The lane a Message takes on a node: its small lane, at a Receive
/// Location or Send Port that takes no large Messages, or its large lane,
/// at one that does (`allow_large_message`) — every Message of it, small
/// ones too, so the lane is the Location's or Port's, decided as the node
/// starts, never by a Message's size (open problem 256).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    Small,
    Large,
}

impl Lane {
    /// The lane of a Location or Port that takes large Messages where
    /// `large` says so.
    #[must_use]
    pub const fn of(large: bool) -> Self {
        if large { Self::Large } else { Self::Small }
    }

    /// Whether it is the large lane.
    #[must_use]
    pub const fn large(self) -> bool {
        matches!(self, Self::Large)
    }
}

/// A quantity held at once — arrivals carried, bytes in memory — at most
/// `most` of it, and no one charge above its ceiling; its pressure kept in
/// a gauge as it changes (`crate::pressure`).
#[derive(Debug)]
pub struct Budget {
    most: u64,
    ceiling: Ceiling,
    state: Mutex<Holding>,
    wake: Wake,
    gauge: Gauge,
}

impl Budget {
    /// At most `most`, one at least, held at once, and no charge above it.
    #[must_use]
    pub fn new(most: u64) -> Self {
        let most = most.max(1);
        Self {
            most,
            ceiling: Ceiling::of(most),
            state: Mutex::new(Holding::default()),
            wake: Wake::new(),
            gauge: Gauge::of(most),
        }
    }

    /// What it holds against its most, and the work waiting for room in it
    /// since when, read without its lock.
    #[must_use]
    pub const fn gauge(&self) -> &Gauge {
        &self.gauge
    }

    /// The same budget answering to `ceiling`: a charge above it refused, one
    /// up to it held, alone where it is above [`Budget::most`].
    #[must_use]
    pub fn answering_to(self, ceiling: Ceiling) -> Self {
        Self { ceiling, ..self }
    }

    /// The most it lets be held at once.
    #[must_use]
    pub const fn most(&self) -> u64 {
        self.most
    }

    /// The most one charge may be.
    #[must_use]
    pub const fn ceiling(&self) -> Ceiling {
        self.ceiling
    }

    /// What is held now.
    #[must_use]
    pub fn held(&self) -> u64 {
        self.lock().held
    }

    /// `charge` held, once there is room for it: at once where there is,
    /// otherwise after holders let go. A charge above [`Budget::most`] waits
    /// until nothing else is held, and holds all it charges.
    ///
    /// # Errors
    /// `charge` is above the ceiling: refused at once, nothing held.
    pub fn hold(&self, charge: u64) -> Result<Held<'_>, Over> {
        self.ceiling.admits(charge)?;
        let mut state = self.room(|held| held > 0 && held + charge > self.most);
        state.held += charge;
        self.gauge.holds(state.held);
        drop(state);
        Ok(Held {
            budget: self,
            charge,
        })
    }

    /// As much as there is room for now, up to `wanted`, waiting for room
    /// for one where there is none: what a receive asks before it takes at
    /// most that many arrivals.
    #[must_use]
    pub fn hold_up_to(&self, wanted: u64) -> Held<'_> {
        let wanted = wanted.clamp(1, self.most);
        let mut state = self.room(|held| held >= self.most);
        let charge = wanted.min(self.most - state.held);
        state.held += charge;
        self.gauge.holds(state.held);
        drop(state);
        Held {
            budget: self,
            charge,
        }
    }

    /// Its state, once `full` no longer says of what it holds that there is
    /// no room: at once where there is, otherwise after holders let go, the
    /// wait counted among those waiting for room in it from its start.
    fn room(&self, full: impl Fn(u64) -> bool) -> MutexGuard<'_, Holding> {
        let mut state = self.lock();
        if full(state.held) {
            let ticket = state.waiters.arrive(&self.gauge);
            while full(state.held) {
                state = self.wake.wait(&self.state, state);
            }
            state.waiters.leave(ticket, &self.gauge);
        }
        state
    }

    fn lock(&self) -> MutexGuard<'_, Holding> {
        self.state.locked()
    }

    pub(crate) fn try_charge(&self, charge: u64) -> Result<(), String> {
        let mut state = self.lock();
        if charge > self.most.saturating_sub(state.held) {
            return Err(format!(
                "Debatch metadata exceeds available node memory ({} bytes held, {} requested, {} allowed)",
                state.held, charge, self.most
            ));
        }
        state.held += charge;
        self.gauge.holds(state.held);
        drop(state);
        Ok(())
    }

    pub(crate) fn release(&self, charge: u64) {
        if charge == 0 {
            return;
        }
        let mut state = self.lock();
        state.held = state.held.saturating_sub(charge);
        self.gauge.holds(state.held);
        drop(state);
        self.wake.notify_all();
    }
}

/// What one [`Lane`] of a node holds at once: the arrivals it carries
/// across the Receive Locations of the lane and the bytes those carries
/// hold, and the bytes its sends hold.
#[derive(Debug)]
pub struct LaneBudget {
    /// Arrivals carried at once across the lane's Receive Locations.
    pub carries: Budget,
    /// Bytes of Streams those carries hold: a carry is never refused, and
    /// one more than the whole budget goes alone.
    pub received: Budget,
    /// Bytes of Messages the lane's sends hold, answering to what a send
    /// whose transport gathers holds of a Message at the ceiling.
    pub sent: Budget,
}

/// What a node holds at once, beside each pool's own bound, in each of its
/// two lanes: the arrivals its Receive Locations carry and the bytes those
/// carries hold, and the bytes its sends hold beside the Send pool's count
/// of Messages; and the most of one Message it holds whole.
#[derive(Debug)]
pub struct NodeBudget {
    /// The small lane's: every Location and Port that takes no large
    /// Messages, by the node's pools.
    pub small: LaneBudget,
    /// The large lane's: every Location and Port that takes them, by
    /// `[tuning] large_threads` and `large_chunks_per_thread`.
    pub large: LaneBudget,
    /// The chunk a Stream is written to and read from the Ledger in: what
    /// a carry and a send that streams hold a few of at most.
    pub chunk: u64,
    /// The most of one Message a step holds whole on the node, and the
    /// least a large Message is.
    pub ceiling: Ceiling,
    /// Each of its pools' threads at work against its most, kept as each
    /// pool is made (ADR-0076 clause 1).
    pub pools: Pools,
    pub(crate) batch_persist: Option<bool>,
    pub(crate) debatch_persist: Option<bool>,
    /// Shared allowance for Debatch metadata and inline data across both lanes.
    pub(crate) batches: std::sync::Arc<Budget>,
}

impl NodeBudget {
    /// The budgets `tuning` says, on this machine.
    #[must_use]
    pub fn of(tuning: &Tuning) -> Self {
        let chunk = tuning.chunk() as u64;
        let carries = tuning.node_receive().most as u64;
        let senders = tuning.send().most as u64;
        let received = carries * tuning.receive_chunks_per_thread as u64 * chunk;
        let sent = senders * tuning.send_chunks_per_thread as u64 * chunk;
        let ceiling = Ceiling::of(
            tuning
                .whole_chunks
                .map_or_else(|| received.min(sent), |chunks| chunks as u64 * chunk),
        );
        let gathered = Ceiling::of(sending(chunk, ceiling.bytes(), true));
        // The large lane streams all it carries and sends: each holds a few
        // chunks, alone where that is more than the lane's bytes.
        let large = tuning.large_threads as u64;
        let held = large * tuning.large_chunks_per_thread as u64 * chunk;
        let alone = |chunks: u64| Ceiling::of(held.max(chunks * chunk));
        Self {
            small: LaneBudget {
                carries: Budget::new(carries),
                received: Budget::new(received)
                    .answering_to(Ceiling::of(received.max(CARRY_CHUNKS * chunk))),
                sent: Budget::new(sent).answering_to(gathered),
            },
            large: LaneBudget {
                carries: Budget::new(large),
                received: Budget::new(held).answering_to(alone(CARRY_CHUNKS)),
                sent: Budget::new(held).answering_to(alone(STREAM_CHUNKS)),
            },
            chunk,
            ceiling,
            pools: Pools::default(),
            batch_persist: tuning.batch_persist,
            debatch_persist: tuning.debatch_persist,
            batches: std::sync::Arc::new(Budget::new(held.max(received))),
        }
    }

    /// The budgets of `lane`.
    #[must_use]
    pub const fn lane(&self, lane: Lane) -> &LaneBudget {
        match lane {
            Lane::Small => &self.small,
            Lane::Large => &self.large,
        }
    }

    /// What one carry holds of a lane's [`LaneBudget::received`]:
    /// [`CARRY_CHUNKS`].
    #[must_use]
    pub const fn carry(&self) -> u64 {
        CARRY_CHUNKS * self.chunk
    }

    /// What a send of `length` bytes holds of a lane's
    /// [`LaneBudget::sent`]: what reading it holds, [`STREAM_CHUNKS`] of the
    /// chunk it reads — of the Message, where it is shorter than a chunk —
    /// and where its transport gathers the body, the whole of it besides.
    #[must_use]
    pub fn send(&self, length: u64, gathered: bool) -> u64 {
        sending(self.chunk, length, gathered)
    }

    /// What a send of `length` bytes in `lane` holds of its
    /// [`LaneBudget::sent`] ([`NodeBudget::send`]), held once there is room
    /// for it.
    ///
    /// # Errors
    /// Its transport gathers a Message above the node's ceiling: refused in
    /// words, nothing held, the send's outcome.
    pub fn hold_send(&self, lane: Lane, length: u64, gathered: bool) -> Result<Held<'_>, Over> {
        if gathered {
            self.ceiling.admits(length)?;
        }
        self.lane(lane).sent.hold(self.send(length, gathered))
    }
}

/// What a send of `length` bytes holds, read in chunks of `chunk`
/// ([`NodeBudget::send`]).
fn sending(chunk: u64, length: u64, gathered: bool) -> u64 {
    let reading = STREAM_CHUNKS * length.min(chunk);
    if gathered {
        length.saturating_add(reading)
    } else {
        reading
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    #[test]
    fn a_hold_waiting_for_room_is_in_its_gauge_until_it_has_room() {
        let budget = Budget::new(2);
        let first = budget.hold(2).expect("room");
        let read = || budget.gauge().read(observe::now_unix_nanos());
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| budget.hold(1).ok().map(|held| held.charge()));
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while read().waiting == 0 && std::time::Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!((read().held, read().most, read().waiting), (2, 2, 1));
            drop(first);
            assert_eq!(waiting.join().expect("joined"), Some(1));
        });
        assert_eq!((read().held, read().waiting), (0, 0), "let go, none waits");
    }

    #[test]
    fn a_hold_waits_for_room_and_never_lets_more_be_held_than_the_most() {
        let budget = Budget::new(10);
        let most = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..50 {
                        let held = budget.hold(4).expect("within its ceiling");
                        most.fetch_max(budget.held(), Ordering::Relaxed);
                        std::thread::yield_now();
                        drop(held);
                    }
                });
            }
        });
        assert!(most.load(Ordering::Relaxed) <= 10, "{most:?}");
        assert_eq!(budget.held(), 0, "every hold let go");
    }

    #[test]
    fn a_charge_above_the_whole_budget_within_its_ceiling_goes_alone_holding_all_of_it() {
        let budget = Budget::new(10).answering_to(Ceiling::of(1_000));
        let small = budget.hold(3).expect("within");
        std::thread::scope(|scope| {
            let large = scope.spawn(|| {
                let held = budget.hold(1_000).expect("at its ceiling");
                (held.charge(), budget.held())
            });
            std::thread::sleep(Duration::from_millis(20));
            assert!(!large.is_finished(), "it waits for the small one");
            drop(small);
            assert_eq!(
                large.join().expect("held"),
                (1_000, 1_000),
                "all it charges, alone, never counted as less"
            );
        });
    }

    #[test]
    fn a_charge_above_the_ceiling_is_refused_in_words_and_nothing_above_it_is_ever_held() {
        let budget = Budget::new(10);
        let refused = budget.hold(11).expect_err("above the whole budget");
        assert!(refused.to_string().starts_with("11 bytes is over the 10 "));
        assert!(refused.to_string().contains("[tuning] whole_chunks"));
        assert_eq!(budget.held(), 0, "nothing held");

        let budget = Budget::new(10).answering_to(Ceiling::of(16));
        let most = AtomicU64::new(0);
        let refusals = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for thread in 0..8u64 {
                let (budget, most, refusals) = (&budget, &most, &refusals);
                scope.spawn(move || {
                    for round in 0..50u64 {
                        let charge = (thread * 7 + round * 3) % 20 + 1;
                        if let Ok(held) = budget.hold(charge) {
                            most.fetch_max(budget.held(), Ordering::Relaxed);
                            std::thread::yield_now();
                            drop(held);
                        } else {
                            assert!(charge > 16, "{charge} refused");
                            refusals.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        let most = most.load(Ordering::Relaxed);
        assert!(most <= 16, "{most} held at once, the ceiling 16");
        assert!(
            refusals.load(Ordering::Relaxed) > 0,
            "some charges were above it"
        );
        assert_eq!(budget.held(), 0, "every hold let go");
    }

    #[test]
    fn as_much_as_there_is_room_for_is_held_and_split_one_by_one() {
        let budget = Budget::new(5);
        let first = budget.hold(3).expect("within");
        let mut given = budget.hold_up_to(8);
        assert_eq!(given.charge(), 2, "the room there was");
        let one = given.split(1);
        assert_eq!((one.charge(), given.charge(), budget.held()), (1, 1, 5));
        drop(given);
        assert_eq!(budget.held(), 4, "what was not used, let go");
        drop((first, one));
        assert_eq!(budget.held(), 0);
    }

    #[test]
    fn a_node_budget_is_its_tuning_and_a_send_holds_as_its_transport_sends() {
        let tuning = Tuning::default();
        let budget = NodeBudget::of(&tuning);
        let chunk = tuning.chunk() as u64;
        assert_eq!(
            budget.small.carries.most(),
            tuning.node_receive().most as u64
        );
        assert_eq!(budget.carry(), CARRY_CHUNKS * chunk);
        assert_eq!(
            budget.small.received.most(),
            budget.small.carries.most() * budget.carry()
        );
        assert_eq!(
            budget.send(10, false),
            STREAM_CHUNKS * 10,
            "a small Message's reading"
        );
        assert_eq!(
            budget.send(1 << 30, false),
            STREAM_CHUNKS * chunk,
            "streamed: a few chunks, whatever its length"
        );
        assert_eq!(
            budget.send(1 << 30, true),
            (1 << 30) + STREAM_CHUNKS * chunk,
            "gathered: all of it besides"
        );
    }

    #[test]
    fn the_ceiling_is_the_tuning_s_or_the_smaller_byte_budget_and_a_gathering_send_meets_it() {
        let budget = NodeBudget::of(&Tuning::default());
        let ceiling = budget.ceiling.bytes();
        let smaller = budget.small.received.most().min(budget.small.sent.most());
        assert_eq!(ceiling, smaller, "where [tuning] says no ceiling");
        assert_eq!(Ceiling::node(&Tuning::default()), budget.ceiling);
        let at = budget
            .hold_send(Lane::Small, ceiling, true)
            .expect("at the ceiling");
        assert_eq!(at.charge(), budget.send(ceiling, true), "all it gathers");
        drop(at);
        let over = budget
            .hold_send(Lane::Small, ceiling + 1, true)
            .expect_err("a byte over");
        let said = over.to_string();
        assert!(said.starts_with(&format!("{} bytes is over the {ceiling} ", ceiling + 1)));
        assert!(said.contains("[tuning] whole_chunks"), "{said}");
        assert_eq!(budget.small.sent.held(), 0, "nothing held for it");
        let streamed = budget
            .hold_send(Lane::Small, u64::MAX / 2, false)
            .expect("streamed");
        assert_eq!(streamed.charge(), STREAM_CHUNKS * budget.chunk);
        drop(streamed);

        let two = Tuning {
            whole_chunks: Some(2),
            ..Tuning::default()
        };
        let budget = NodeBudget::of(&two);
        assert_eq!(budget.ceiling, Ceiling::of(2 * budget.chunk));
        assert_matches!(budget.hold_send(Lane::Small, 2 * budget.chunk, true), Ok(_));
        assert_matches!(
            budget.hold_send(Lane::Small, 2 * budget.chunk + 1, true),
            Err(_)
        );
        assert_matches!(budget.ceiling.admits(2 * budget.chunk), Ok(()));
    }

    #[test]
    fn the_large_lane_is_its_own_and_a_large_message_is_said_over_what_a_taker_takes() {
        let tuning = Tuning {
            large_threads: 2,
            large_chunks_per_thread: 3,
            ..Tuning::default()
        };
        let budget = NodeBudget::of(&tuning);
        let chunk = budget.chunk;
        assert_eq!(budget.large.carries.most(), 2);
        assert_eq!(budget.large.received.most(), 6 * chunk);
        assert_eq!(budget.large.sent.most(), 6 * chunk);
        assert!(std::ptr::eq(
            budget.lane(Lane::Large),
            &raw const budget.large
        ));
        assert!(std::ptr::eq(
            budget.lane(Lane::Small),
            &raw const budget.small
        ));
        assert_eq!(
            (Lane::of(true), Lane::of(false)),
            (Lane::Large, Lane::Small)
        );

        // A carry and a streamed send each hold more than the lane's bytes:
        // alone, never refused.
        let carried = budget.large.received.hold(budget.carry()).expect("alone");
        assert_eq!(carried.charge(), CARRY_CHUNKS * chunk);
        drop(carried);
        let sent = budget
            .hold_send(Lane::Large, u64::MAX / 2, false)
            .expect("streamed, any length");
        assert_eq!(budget.large.sent.held(), STREAM_CHUNKS * chunk);
        assert_eq!(budget.small.sent.held(), 0, "the small lane's untouched");
        drop(sent);

        let ceiling = budget.ceiling.bytes();
        assert_matches!(
            budget.ceiling.taken_by(ceiling, "the Send Port 'Billing'"),
            Ok(())
        );
        let said = budget
            .ceiling
            .taken_by(ceiling + 1, "the Send Port 'Billing'")
            .expect_err("a byte over")
            .to_string();
        assert_eq!(
            said,
            format!(
                "{} bytes is over the {ceiling} bytes the Send Port 'Billing' takes: it takes no \
                 large Messages (allow_large_message; [tuning] whole_chunks)",
                ceiling + 1
            )
        );
        assert_eq!(
            budget
                .ceiling
                .refused_by("the Receive Location 'In'")
                .to_string(),
            format!(
                "a Message over the {ceiling} bytes the Receive Location 'In' takes: it takes no \
                 large Messages (allow_large_message; [tuning] whole_chunks)"
            ),
            "how large, nothing read to know"
        );
    }
}
