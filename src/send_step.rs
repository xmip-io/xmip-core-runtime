//! The send step: every Message bound for a Send Port read from the Ledger
//! and sent on the node's Send pool (`runtime-model.md` section 10, *How a
//! send runs*; ADR-0018, amendments 2026-10-01 and 2026-10-03).
//!
//! ```text
//! Publication     each Message waits in its Send Port's queue in the
//!                 Ledger; one this node sends is claimed in the same write
//! -> claim        through Xmip Storage: the Publication's, or a scan's
//! -> send         the Port's Send Locations in order, retry and failover
//! -> hand on      one write: the outcome on the Journey — Completed and
//!                 out of its queue, or Failed with its reason and kept
//!                 there — its tries, the claim released; or Recovering,
//!                 its tries, its due time kept at its place, the claim
//!                 released
//! ```
//!
//! **One Journey per Send Port.** A Send Port Group's Journeys are created
//! one per Port at the Publication, the Message in each Port's own queue
//! (`runtime-model.md` section 10), so each Port of a Group is sent, retried,
//! failed and acted on alone.
//!
//! **The receive cycle sends nothing.** It ends at the Publication's durable
//! write and the acknowledgement; departure is this step's. A Message whose
//! Send Port this node sends is claimed in the Publication's own write and
//! handed to the Send pool in memory, so the send starts without a sync of
//! its own, where the pool has room for it; any other waits in its queue
//! for a node that sends it, or for room.
//!
//! **The pool's threads bound what the node holds.** Every Message it
//! claims — at a Publication, a resumed Subscription's move, a scan — is
//! admitted to a place in the Send pool first (`admission`); what has
//! none stays durable and unclaimed in its queue, read again the moment a
//! place frees.
//!
//! **Large Messages have places of their own** (open problem 256). A Send
//! Port that takes large Messages sends every Message of its in the node's
//! large lane: `[tuning] large_threads` places beside the pool's own, its
//! bytes held from the lane's budget, so a large Message never takes a
//! place a small one waits for, nor waits behind them
//! (`crate::budget::Lane`).
//!
//! **A retry waiting for its backoff holds nothing** (the owner,
//! 2026-10-16; open problem 43). Its hand-on keeps its due time at its
//! place in its queue, on Xmip Storage's clock, and releases its claim and
//! its place in the Send pool; a scan passes over it until it is due and
//! then takes it up like any other, on whichever node. The node keeps only
//! the earliest due time each queue's last read showed, and each hand-on
//! since that read began noted, and wakes for it at that time, so one far
//! end that fails cannot fill the pool every Port shares.
//!
//! **Another node's Publication wakes it** (open problem 46, built
//! 2026-11-12): the step waits on the queues it sends in Xmip Storage, and
//! reads each one the moment a Publication, a hand-on, a turn or a Replay
//! on any node puts a Message in it, what is due there coming with the
//! wake, so it claims without a read of its own first; and a Message it
//! passed over behind another Stream of its sequence is read again the
//! moment any node moves that sequence's head (`crate::queue_watch`).
//!
//! **A claim taken from a queue is sent under once readable** (ADR-0018,
//! amendment 2026-11-12). Xmip Storage answers it before its sync, with
//! when it is durable (`XmipStorage::claim_ahead`), so the Message's read,
//! its sequences and its send are prepared while the claim syncs; a
//! technology that holds its delivery back lets its far end see it only
//! once the claim is durable and still this node's, and every other sends
//! its first byte only then. A claim whose sync failed, or whose word never
//! came, abandons what was prepared: no far end saw it, no try is counted,
//! and the claim is given back where Xmip Storage still answers.
//!
//! **Each send is timed step by step** ([`Steps`]), and each Send Port's
//! snapshot says the median of each step over its latest sends, handed in
//! memory and taken from its queue apart (2026-11-12).
//!
//! **Recovery is a scan.** As the node starts, and every `[tuning]
//! send_scan` after, each queue this node sends is read oldest first, and
//! every Message in it no live claim holds, and due, is claimed and sent:
//! one a node left when it died, one whose send was cut short, one whose
//! retry is due, one no node sending its Port held. What a scan read may be
//! older than its claim, so every claim it takes reads the Message's place
//! again, its due time with it, and sends only what is still there, due
//! and to be sent (2026-10-17). Claims of work in flight are renewed while
//! it runs.
//!
//! **A claim found lost is not sent on** (`renewal`). A renewal that
//! finds the claim another's stops every further attempt from this node;
//! one Xmip Storage does not answer leaves the claim unconfirmed — its Send
//! Port Done, a flat-out error — and attempts go on only while a lease from the last
//! confirmation lasts, after which the claim is presumed lost, audited, and
//! no Location is tried again from here. A send already under way keeps the
//! Journey's identifier as its deduplication key.
//!
//! **A Send Port naming a Correlation keeps its order** per key, and a
//! Message of a Stream that holds its Receive Location's sequence waits for
//! it: a Message that does not head its sequences is passed, its claim given
//! back, and handed over once what it waits on moves (`crate::sequence::Heads`); one that
//! failed blocks its sequence, or is set aside, as its set's `on_failure`
//! says (`crate::sequence`; `runtime-model.md` section 3, *A claim is not
//! ordering*).
//!
//! **The send side keeps up** (decided 2026-11-15; ADR-0018, amendment
//! 2026-11-15): the next of a sequence behind a send under way on this node
//! waits beside it under its claim, and is passed again on the same thread
//! the moment that send's hand-on is answered (`beside`); and every
//! send's first byte waits until its predecessor's hand-on is durable,
//! wherever that was sent (the owner, 2026-11-15: *Wait for the disk*;
//! `crate::sequence::may_go`).
//!
//! **A Message that failed waits for an operator** in its queue: Resume
//! sends it again, Dismiss ends it Dismissed, each an act asked at a node's
//! door and taken by its act watch, audited ([`SendStep::act`],
//! `crate::act_watch`, `runtime-model.md` section 13). A retry's count is
//! the Journey's `attempts`, kept with its every hand-on, so it survives a
//! restart and another node taking it up. The
//! hand-on that fails it enters it in its queue's index of failed Messages
//! in the Ledger and the act takes it out, so how many wait is Xmip
//! Storage's count, and the node keeps a bounded window of the oldest
//! (`figures`).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;
use xcore::lock::Locked;

use persist::storage::XmipStorage;
use route::Subscriber;
use xaudit::program_audit::ProgramAudit;
use xcore::Clock;
use xcore::wake::Wake;

use crate::crossed::Crossed;
use crate::pool::Limits;
use crate::queue_watch::QueueWatch;
use crate::scope_pause::ScopePause;
use crate::sending::{Destination, Sends, queue};
use crate::sequence::Heads;
use crate::stream_share::XmipStreamShare;
use crate::tuning::Tuning;

mod admission;
mod asking;

mod beside;
mod claimed;
mod departure;
mod dispatch;
mod due;
mod failed;
mod figures;
#[cfg(test)]
mod fixture;
mod found;
mod handing;
mod lining_up;
mod message_act;
mod pass;
mod paused;
mod reading;
mod receipt;
mod registered;
mod renewal;
mod retries;
mod scan;
mod sent;
mod settles;
mod state;
mod steps;
mod stream_counts;
pub(crate) mod under_claim;
mod waiting;
mod woken;

use admission::Owned;
pub use departure::{Departure, Settled};
pub use dispatch::dispatch;
pub use failed::FailedPage;
pub use figures::{FAILED_WINDOW, PortFigures, XmipFailedMessage};
pub use found::{Found, read};
pub use lining_up::LinedUp;
pub use pass::{Ended, send};
use state::State;
pub use steps::{STEPS_KEPT, Step, Steps};

/// The Send pool's threads for each of the machine's hardware threads,
/// where the node's `[tuning] send_threads_per_hardware_thread` does not
/// say: two, since a send waits on its far end and on the Ledger.
pub const SEND_THREADS_PER_HARDWARE_THREAD: usize = 2;

/// How long a send thread with nothing to do waits before it ends, where
/// `[tuning] send_idle` does not say: a minute, as a receive thread's.
pub const SEND_IDLE: Duration = Duration::from_mins(1);

/// How long a claim on a Message holds before it lapses, unless renewed,
/// where `[tuning] send_lease` does not say: thirty seconds — how long a
/// node's death leaves its sends before another node takes them up.
pub const SEND_LEASE: Duration = Duration::from_secs(30);

/// How often the queues this node sends are read for what no live claim
/// holds, where `[tuning] send_scan` does not say: every second.
pub const SEND_SCAN: Duration = Duration::from_secs(1);

/// A node's send step: what it sends, what it holds claimed, when each of
/// its queues next has a retry due, and its figures per Send Port.
pub struct SendStep {
    receipts_at: Option<std::path::PathBuf>,
    pub(crate) preference: Option<Arc<crate::membership::preference::Preference>>,
    cluster: String,
    node: String,
    storage: Arc<dyn XmipStorage>,
    lease: Duration,
    scan: Duration,
    /// The oldest failed Messages of each Send Port it keeps and publishes:
    /// `[tuning] failed_window`.
    window: usize,
    /// The Send pool's bounds: its small lane's places.
    limits: Limits,
    /// Its large lane's places, beside the pool's own: `[tuning]
    /// large_threads`.
    large: usize,
    audit: Option<ProgramAudit>,
    state: Mutex<State>,
    wake: Wake,
    /// The Streams its departures read now, each chunk read once for every
    /// departure of a Stream keeping up.
    share: XmipStreamShare,
    /// Its watch on its queues, and on what a Message it passed over waits
    /// on, stopped as it closes (`crate::queue_watch`).
    watch: QueueWatch,
    /// Its wait for a Storage node to serve, where none answers (`asking`).
    serving: asking::Serving,
    /// By queue it sends from, what it knows of the heads of the sequences
    /// its Messages' Streams hold places in, and of each the Messages kept
    /// behind its head in their order: each head read once, its successor
    /// handed over as it moves, never claimed or read before (ADR-0018,
    /// amendment 2026-12-05; `crate::sequence::Heads`, which the Work
    /// Process step keeps the same way). Locked apart from its state, since
    /// a head is read from Xmip Storage under it.
    heads: Mutex<HashMap<u128, Heads>>,
    /// The node's one Clock, which every decision of the step reads — a
    /// lease, a renewal, a retry due, a scan due, which read came first
    /// (ADR-0068, amendment 2026-11-15); a wait the operating system makes,
    /// and a span only reported, read `Instant`.
    clock: Arc<dyn Clock>,
    /// What the node attempted across the firewall, its sends and its
    /// arrivals alike, carried with the commits it makes (`crate::crossed`).
    crossed: Crossed,
    pub(crate) handovers: crate::handovers::Handovers,
    /// The node's scope pause, which holds a Send Port an operator paused
    /// (`paused.rs`): none, and nothing is held.
    pause: OnceLock<Arc<ScopePause>>,
}

impl fmt::Debug for SendStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendStep")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl SendStep {
    /// The send step of the node at `node` (`xmip:///<cluster>/node/<name>`)
    /// in the cluster at `cluster` (`xmip:///<cluster>`), over `storage`,
    /// run as `tuning` says, its decisions and its Streams' stalls read on
    /// `clock`, the node's. `audit` records every Message that failed.
    #[must_use]
    pub fn new(
        (cluster, node): (&str, &str),
        storage: Arc<dyn XmipStorage>,
        tuning: &Tuning,
        (audit, clock): (Option<ProgramAudit>, Arc<dyn Clock>),
    ) -> Self {
        Self {
            cluster: cluster.to_string(),
            receipts_at: None,
            preference: None,
            node: node.to_string(),
            share: XmipStreamShare::new(
                Arc::clone(&storage),
                tuning.stream_stall,
                Arc::clone(&clock),
            ),
            clock,
            storage,
            lease: tuning.send_lease,
            scan: tuning.send_scan,
            window: tuning.failed_window,
            limits: tuning.send(),
            large: tuning.large_threads,
            audit,
            state: Mutex::new(State::default()),
            wake: Wake::new(),
            // Its own: a Publication this node claims every Message of in
            // the same write does not wake it (`persist::storage::Waiter`).
            watch: QueueWatch::of(node),
            serving: asking::Serving::default(),
            heads: Mutex::default(),
            crossed: Crossed::new(node),
            handovers: crate::handovers::Handovers::new(cluster, node),
            pause: OnceLock::new(),
        }
    }

    /// The queue in the Ledger the Messages bound for `to` wait in.
    #[must_use]
    pub fn queue(&self, to: &Subscriber) -> u128 {
        queue(&self.cluster, to)
    }

    /// How long a claim this node takes holds before it lapses.
    #[must_use]
    pub const fn lease(&self) -> Duration {
        self.lease
    }

    /// Now, on the step's Clock: what a claim taken now is surely held a
    /// lease from ([`Departure::until`]).
    #[must_use]
    pub fn now(&self) -> i128 {
        self.clock.monotonic_nanos()
    }

    /// Read `queue` now, for what waits in it unclaimed.
    pub fn ask(&self, queue: u128) {
        let mut state = self.lock();
        if !state.asked.contains(&queue) {
            state.asked.push(queue);
        }
        drop(state);
        self.wake.notify_all();
    }

    /// Stop taking work: what is handed is sent, once the step's
    /// dispatching ends. What waits for a retry holds no claim to give back
    /// (ADR-0018 clause 12): it waits in its queue, its due time there.
    pub fn close(&self) {
        self.lock().closed = true;
        self.watch.stop();
        self.serving.stop(&self.watch);
        self.wake.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.locked()
    }

    /// The Send Ports it sends, by name.
    #[must_use]
    pub fn ports(&self) -> Vec<String> {
        self.lock().ports.keys().cloned().collect()
    }

    /// The Streams its departures read now, each read once for every
    /// departure of it keeping up (`crate::stream_share`).
    #[must_use]
    pub const fn share(&self) -> &XmipStreamShare {
        &self.share
    }

    /// The node it sends for: `xmip:///<cluster>/node/<name>`.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// What the node attempted across the firewall (`crate::crossed`).
    #[must_use]
    pub const fn crossed(&self) -> &Crossed {
        &self.crossed
    }

    /// What the node attempted, carried with the commit the caller makes
    /// next over `storage`, on the step's Clock ([`Crossed::carried`]).
    pub fn carry_crossed(&self, storage: &dyn XmipStorage) {
        self.crossed.carried(storage, self.clock.monotonic_nanos());
    }
}

/// Whether what is bound for `to` passes its Send Port in a sequence: a
/// Send Port naming a Correlation, or a Group with one among its Ports.
pub(crate) fn sequential(sends: &Sends, to: &Subscriber) -> bool {
    match sends.to(to) {
        Destination::Ports(ports) => ports.iter().any(|port| !port.points.is_empty()),
        Destination::Process | Destination::Nowhere => false,
    }
}
