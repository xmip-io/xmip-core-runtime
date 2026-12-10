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
//! **One Journey per Send Port.** A Send Port Group's Journeys are opened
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
//! admitted to a place in the Send pool first ([`admission`]); what has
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
//! **A claim found lost is not sent on** ([`renewal`]). A renewal that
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
//! back, and taken up once what it waits on moves ([`behind`]); one that
//! failed blocks its sequence, or is set aside, as its set's `on_failure`
//! says (`crate::sequence`; `runtime-model.md` section 3, *A claim is not
//! ordering*).
//!
//! **The send side keeps up** (decided 2026-11-15; ADR-0018, amendment
//! 2026-11-15): the next of a sequence behind a send under way on this node
//! waits beside it under its claim, and is passed again on the same thread
//! the moment that send's hand-on is answered ([`beside`]); and every
//! send's first byte waits until its predecessor's hand-on is durable,
//! wherever that was sent (the owner, 2026-11-15: *Wait for the disk*;
//! `crate::sequence::may_go`).
//!
//! **A Message that failed waits for an operator** in its queue: Resume
//! sends it again, Dismiss ends it Dismissed, each an act asked at a node's
//! door and taken by its act watch, audited ([`SendStep::act`],
//! `crate::act_watch`, `runtime-model.md` section 13). A retry's count is the Journey's `attempts`, kept with its every
//! hand-on, so it survives a restart and another node taking it up. The
//! hand-on that fails it enters it in its queue's index of failed Messages
//! in the Ledger and the act takes it out, so how many wait is Xmip
//! Storage's count, and the node keeps a bounded window of the oldest
//! ([`figures`]).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;
use xcore::clock::nanos;
use xcore::lock::Locked;

use context::IdentityFacts;
use journey::Journey;
use persist::storage::{Claim, Durable, Hold, XmipStorage};
use route::Subscriber;
use xaudit::program_audit::ProgramAudit;
use xcore::spent::Spent;
use xcore::wake::Wake;
use xcore::{Clock, IdGenerator, JourneyId};

use crate::budget::Lane;
use crate::crossed::Crossed;
use crate::departure::Progress;
use crate::generation::ReceivedWork;
use crate::outcome::Measured;
use crate::pool::Limits;
use crate::queue_watch::{QueueWatch, Woken};
use crate::scope_pause::ScopePause;
use crate::sending::{Destination, Sends, queue};
use crate::sequence::{Heads, Queued, TakenUp};
use crate::stream_share::StreamShare;
use crate::tuning::Tuning;

mod admission;
mod behind;
mod beside;
mod claimed;
mod dispatch;
mod due;
mod failed;
mod figures;
#[cfg(test)]
mod fixture;
mod found;
mod handing;
mod message_act;
mod pass;
mod paused;
mod reading;
mod registered;
mod renewal;
mod scan;
mod sent;
mod settles;
mod steps;
mod under_claim;

use admission::{Owned, Places};
pub use dispatch::dispatch;
pub use failed::FailedPage;
pub use figures::{FAILED_WINDOW, FailedMessage, PortFigures};
pub use found::{Found, read};
pub use pass::{Ended, send};
pub use steps::{STEPS_KEPT, Step, Steps};

/// The Send pool's threads for each of the machine's hardware threads,
/// where the node's `[tuning] send_threads_per_hardware_thread` does not
/// say: two, since a send waits on its far end and on the Ledger.
pub const SEND_THREADS_PER_HARDWARE_THREAD: usize = 2;

/// How long a send thread with nothing to do waits before it ends, where
/// `[tuning] send_idle` does not say: a minute, as a receive thread's.
pub const SEND_IDLE: Duration = Duration::from_secs(60);

/// How long a claim on a Message holds before it lapses, unless renewed,
/// where `[tuning] send_lease` does not say: thirty seconds — how long a
/// node's death leaves its sends before another node takes them up.
pub const SEND_LEASE: Duration = Duration::from_secs(30);

/// How often the queues this node sends are read for what no live claim
/// holds, where `[tuning] send_scan` does not say: every second.
pub const SEND_SCAN: Duration = Duration::from_secs(1);

/// What is told how each pass of a send ended, once its hand-on is written:
/// the node's count of what it sent and what failed.
pub type Settled<'a> = &'a (dyn Fn(&Departure, &Ended) + Sync);

/// One Message being sent: its Journey and Message, the identity it arrived
/// with, where it leads, the queue it waits in, the claim it is sent under,
/// and where its send stands.
#[derive(Clone, Debug)]
pub struct Departure {
    pub work: ReceivedWork,
    pub facts: IdentityFacts,
    pub to: Subscriber,
    /// The lane it is sent in, its Send Port's (`crate::sending::Sends::lane`):
    /// the place it holds in the Send pool is that lane's.
    pub lane: Lane,
    pub queue: u128,
    pub claim: Claim,
    pub progress: Progress,
    /// The latest this node is sure its claim holds, a reading of its step's
    /// Clock (`xcore::Clock::monotonic_nanos`): a lease from when the
    /// request that last confirmed the claim was asked, so no two clocks are
    /// ever compared.
    pub until: i128,
    /// When what it is sent under is durable: its Publication, where its
    /// receive cycle handed it on before the Ledger synced it, or its claim,
    /// where a scan took it ahead of its sync (ADR-0018, amendment
    /// 2026-11-12). The far end sees it only then, and nothing of it where it
    /// never is. `None` where nothing it is sent under waits for a sync.
    pub durable: Option<Durable>,
    /// Handed in memory by its node's own Publication, which claimed it in
    /// the same write; else taken from its queue: how its steps are kept.
    pub handed: bool,
    /// Its Message's account, the processor time worked for it since its
    /// transport handed it over, where its receive cycle handed it on
    /// (`xcore::spent`); `None` where it was read from the Ledger.
    pub spent: Option<Spent>,
    /// Xmip's own share of its Message, once sent and handed on: the time
    /// its threads worked for it outside its I/O, from its transport handing
    /// it over to its hand-on's answer, with its shares of the Storage
    /// node's batches of its Publication and its hand-on ([`Spent::own`]);
    /// and the disk's time beside it ([`Spent::disk_sync`]).
    pub measured: Option<Measured>,
    /// What its send took on this node so far, step by step.
    pub steps: Steps,
}

impl Departure {
    /// How long after its document's drop it arrives, now, `wall` on this
    /// node's clock: from when its transport handed it over, on this
    /// node's own clock, where its receive cycle handed it on in memory
    /// (`spent`); else from when its arrival was concluded, as the node
    /// that received it stamped its identity (`IdentityFacts::transport`),
    /// against `wall`. None where neither says, or the two clocks put the
    /// drop after now (ADR-0072, amendment 2026-12-09).
    #[must_use]
    pub fn arrived_after(&self, wall: i128) -> Option<Duration> {
        if let Some(spent) = &self.spent {
            return Some(spent.begun().elapsed());
        }
        let age = self.facts.transport.age_at(wall)?;
        u64::try_from(age).ok().map(Duration::from_nanos)
    }

    /// What it is sent under waited on until durable, or until its sync
    /// failed, before a write that ends its claim: that write says what came
    /// of it, and a claim's word read over the wire frees its connection for
    /// the next request, never left for its drop to close (ADR-0018,
    /// amendment 2026-11-12). At once where it was waited on already.
    pub(crate) fn settled(&self) {
        if let Some(durable) = &self.durable {
            let _ = durable.wait();
        }
    }
}

/// What a Publication writes for the Messages that go on to be sent: each
/// in its destination's queue ([`LinedUp::holds`]), and the claims this
/// node takes on those it sends itself ([`LinedUp::claims`]).
#[derive(Debug, Default)]
pub struct LinedUp {
    /// Each Message lined up, by its Journey, and the queue it waits in.
    pub queued: Vec<(JourneyId, u128)>,
    /// The claimed ones, by Journey: where each leads, its queue, its claim
    /// and the lane it is sent in.
    claimed: Vec<(JourneyId, Subscriber, u128, Claim, Lane)>,
    /// The places in the Send pool admitted for them, in each lane.
    admitted: Places,
    /// When it was lined up, before its Publication was asked, on the
    /// step's Clock: what its claims are surely held a lease from.
    asked: Option<i128>,
}

impl LinedUp {
    /// Each Message as its Publication keeps it, at the end of its queue,
    /// `body` beside each: moved into the last, copied for the rest.
    #[must_use]
    pub fn holds(&self, body: Vec<u8>) -> Vec<Hold> {
        let mut holds: Vec<Hold> = self
            .queued
            .iter()
            .map(|&(journey, queue)| Hold {
                queue,
                journey,
                body: Vec::new(),
            })
            .collect();
        if let Some((last, rest)) = holds.split_last_mut() {
            for hold in rest {
                hold.body.clone_from(&body);
            }
            last.body = body;
        }
        holds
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

/// A node's send step: what it sends, what it holds claimed, when each of
/// its queues next has a retry due, and its figures per Send Port.
pub struct SendStep {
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
    share: StreamShare,
    /// Its watch on its queues, and on what a Message it passed over waits
    /// on, stopped as it closes (`crate::queue_watch`).
    watch: QueueWatch,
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
    /// The node's scope pause, which holds a Send Port an operator paused
    /// (`paused.rs`): none, and nothing is held.
    pause: OnceLock<Arc<ScopePause>>,
}

#[derive(Default)]
struct State {
    /// Claimed and ready to send.
    handed: VecDeque<Departure>,
    /// By queue, when its earliest retry is due and how many wait for one,
    /// as its last read of the Ledger showed: one entry per queue, however
    /// many wait, as `xmip-core-schedule` decides ([`schedule::due::Due`]).
    due: HashMap<u128, schedule::due::Due>,
    owned: HashMap<JourneyId, Owned>,
    /// Places in the Send pool admitted for Messages not yet owned, in
    /// each lane.
    admitted: Places,
    /// Found unclaimed by a scan, each under a place admitted in its lane,
    /// being claimed on a send thread.
    taking: HashMap<JourneyId, Lane>,
    /// Claimed by this node in a Publication not yet handed to it, by
    /// Journey, each with its due time and place where a read met it: its
    /// place is readable once the write is, before [`SendStep::handed`],
    /// and a read passes it as one owned here, its place kept for the pass
    /// it is handed to ([`admission`]).
    publishing: HashMap<JourneyId, Option<(u64, u64)>>,
    /// Queues holding Messages the pool had no room for, read again once a
    /// place frees.
    starved: Vec<u128>,
    /// By queue, the lane of a Message found with no place and since when
    /// it waits (`crate::pressure::since`): kept until a read of the queue
    /// reaches its end, so a place freed and taken again is no new wait.
    waiting: HashMap<u128, (Lane, i64)>,
    /// Read at their place in a queue and found not to be sent —
    /// unreadable, or finished though still in a queue — passed over by
    /// every scan after; one that failed is passed over by its place's mark
    /// in the Ledger instead (`persist::storage::Held::failed`). A Resume
    /// moves a Message to a new place, where it is read again. By queue, so
    /// a whole read of one forgets what has left it.
    passed: HashMap<u128, HashSet<(JourneyId, u64)>>,
    /// Found behind a head its Stream holds no place in — its Send Port's,
    /// its Send Location's or its Group's sequence — its claim given back:
    /// taken up again once what it waits on moves ([`behind`]). One behind
    /// its Stream's own is kept by the step's heads instead
    /// ([`SendStep::heads`]).
    behind: behind::Behind,
    /// By queue, where its reads go on from: the place after the last
    /// Message due since it was held that a read passed
    /// (`persist::storage::DueQueue::after`); from the start where none
    /// (ADR-0018, amendment 2026-12-05).
    fresh: HashMap<u128, u64>,
    /// By queue, the earliest place let go of while a read of it was under
    /// way: where that read's reads go on from at the latest, so what it
    /// passed while held here is read again.
    lowered: HashMap<u128, u64>,
    /// Queues read from their start at their next read: what waits behind a
    /// head their reads passed moved ([`behind`]).
    whole: HashSet<u128>,
    /// Taken up from the step's heads to wait beside the send ahead of it
    /// ([`beside`]), each with its queue: read by its place and claimed.
    beside_next: Vec<(u128, Queued)>,
    /// A head the step keeps Messages behind moved: who heads it now is
    /// handed over.
    hand: bool,
    /// By sequence, the Message heading it whose send is under way here,
    /// and who holds its place there ([`beside`]).
    ahead: HashMap<u128, (JourneyId, u128)>,
    /// By the Message ahead of it in its send here, the next of its
    /// sequence, waiting beside it under its claim ([`beside`]).
    beside: HashMap<JourneyId, Departure>,
    /// The Send Ports this node sends, each with whether a Message of it
    /// that failed blocks its sequence: what an operator's act on one of
    /// its Messages is decided by.
    ports: BTreeMap<String, bool>,
    /// Queues to read now, beside the scan of them all.
    asked: Vec<u128>,
    /// Queues another node's write moved, to read now: what is due in each,
    /// as the wake brought it where it did, never its failed Messages,
    /// which no such write moves (`crate::queue_watch`).
    woken: Vec<(u128, Woken)>,
    /// By Send Port, what its latest sends took, step by step.
    timed: BTreeMap<String, steps::Kept>,
    /// How many scans of every queue it made.
    scans: u64,
    figures: BTreeMap<String, PortFigures>,
    /// By Send Port, how many failed Messages wait in its queue and the
    /// oldest of them, at most its `window`: read from the queue's
    /// index of them in the Ledger, so the evidence outlives a restart,
    /// covers what another node failed, and is bounded however many fail.
    failing: BTreeMap<String, figures::Window>,
    /// What it let go of while its scans read, so none takes what it
    /// settled after its read began (`settles`).
    settles: settles::Settles,
    closed: bool,
}

impl State {
    /// The Message due at `at`, a time and a place in `queue`, let go of:
    /// where it is due since it was held, the reads of `queue` go on from its
    /// place at the latest, a read under way among them; a retry is read by
    /// every read.
    fn lower(&mut self, queue: u128, (due, place): (u64, u64)) {
        if due != 0 {
            return;
        }
        if let Some(fresh) = self.fresh.get_mut(&queue) {
            *fresh = (*fresh).min(place);
        }
        let lowered = self.lowered.entry(queue).or_insert(place);
        *lowered = (*lowered).min(place);
    }

    /// What waits behind the head `watched` moved, here: the first behind
    /// it in each queue it waits in taken up by the next read of that queue,
    /// read from its start, since the reads there passed it.
    fn take_up(&mut self, watched: persist::storage::Watched) {
        for queue in self.behind.take_up(watched) {
            self.whole.insert(queue);
            if !self.asked.contains(&queue) {
                self.asked.push(queue);
            }
        }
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
            node: node.to_string(),
            share: StreamShare::new(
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
            heads: Mutex::default(),
            crossed: Crossed::new(node),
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

    /// The Messages of the Journeys a Publication opens that go on to be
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
        departing: &[(&Journey, &Subscriber)],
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
    /// each of `journeys` it claimed, with `work`'s Message and the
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
        journeys: &[Journey],
        work: &ReceivedWork,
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
                    message: work.message.clone(),
                },
                facts: facts.clone(),
                to,
                lane,
                queue,
                claim,
                progress: Progress::of(journey.attempts),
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
    /// admitted for it ([`SendStep::admit`]), handed to the pool.
    pub fn hand(&self, mut departure: Departure) {
        self.own(departure.work.journey.journey_id(), Owned::of(&departure));
        departure.steps.ready();
        self.lock().handed.push_back(departure);
        self.wake.notify_all();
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

    /// Read what is due in `queue` now, starting from what `woken` brought
    /// of it: a write, on any node, put a Message in it, or moved what a
    /// Message it passed over waits on (`crate::queue_watch`), the first
    /// behind that then taken up ([`behind`]) — but a head this node's own
    /// send heads, whose next is taken up by that send ([`beside`]) — and
    /// named to the watch again where more wait on it. Woken again before it
    /// is read, what the latest wake brought is read, since the earliest
    /// wake.
    pub(crate) fn woken(&self, queue: u128, woken: Woken) {
        // A head it keeps Messages behind moved, on any node: who heads it
        // now handed over, the queue not read for it
        // (`crate::sequence::Heads`).
        let kept = woken.moved.is_some_and(|moved| match moved.watched {
            persist::storage::Watched::Head(sequence) => {
                let mut heads = self.heads.locked();
                heads
                    .get_mut(&queue)
                    .is_some_and(|heads| heads.moved_to(sequence, moved.at))
            }
            _ => false,
        });
        let mut state = self.lock();
        state.hand |= kept;
        // What waits behind it otherwise was passed by the reads since,
        // which go on from where they went: read from the start.
        let behind = woken
            .moved
            .is_some_and(|moved| state.behind.waits_on(queue, moved.watched));
        if kept && !behind && woken.due.is_none() {
            drop(state);
            self.wake.notify_all();
            return;
        }
        let again = woken.moved.filter(|moved| match moved.watched {
            persist::storage::Watched::Head(head) if state.ahead.contains_key(&head) => {
                state.behind.more_than_one(queue, moved.watched)
            }
            watched => state.behind.moved(queue, watched),
        });
        if behind {
            state.whole.insert(queue);
        }
        match state.woken.iter_mut().find(|(kept, _)| *kept == queue) {
            Some((_, kept)) => kept.due = woken.due,
            None => state.woken.push((queue, woken)),
        }
        drop(state);
        if let Some(moved) = again {
            self.watch.wait_on(&[moved], queue);
        }
        self.wake.notify_all();
    }

    /// The Stream holding `places` ended a Journey, here or on another step:
    /// each of those heads may have moved, and who heads it now is handed
    /// over in every queue that keeps Messages behind one, no queue read —
    /// what waits behind one that the step does not keep taken up by a read
    /// of its queue (ADR-0018, amendment 2026-12-05). Until then every queue
    /// was read from its start.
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
        let mut state = self.lock();
        for (sequence, _) in places {
            state.take_up(persist::storage::Watched::Head(*sequence));
        }
        state.hand |= moved;
        drop(state);
        self.wake.notify_all();
    }

    /// A head the step keeps Messages behind moved: who heads it now is
    /// handed over by the dispatching.
    fn heads_moved(&self) {
        self.lock().hand = true;
        self.wake.notify_all();
    }

    /// `queued`, of `queue`, taken up from the step's heads, ended as `how`
    /// says ([`Heads::ended`]): what it held handed over again at the next
    /// hand-over.
    fn ended(&self, queue: u128, queued: &Queued, how: TakenUp) {
        if let Some(heads) = self.heads.locked().get_mut(&queue) {
            heads.ended(queued, how);
        }
    }

    /// `owned`, of `queue`, let go of: where the step's heads took it up,
    /// ended as `how` says, and who heads what it held handed over.
    fn let_go_kept(&self, queue: u128, owned: Option<&Owned>, how: TakenUp) {
        if let Some(kept) = owned.and_then(|owned| owned.kept.as_ref()) {
            self.ended(queue, kept, how);
            self.heads_moved();
        }
    }

    /// Those of `queue` taken up to wait beside the send ahead of them
    /// ([`beside`]), each to be read by its place and claimed.
    fn beside_next(&self, queue: u128) -> Vec<Queued> {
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
    fn hands(&self, queue: u128) -> bool {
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
    /// each head the step keeps Messages behind read again, what waits
    /// behind another forgotten ([`behind`]), and every queue read from its
    /// start.
    fn every(&self) {
        for heads in self.heads.locked().values_mut() {
            heads.moved_every();
        }
        let mut state = self.lock();
        state.behind.forget();
        state.fresh.clear();
    }

    /// Where a read of `queue` begins now: from its start where `whole`
    /// says or none went before, else on from where its reads went
    /// (`persist::storage::DueQueue::after`).
    fn reads_from(&self, queue: u128, whole: bool) -> (u64, u64) {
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
    fn went(&self, queue: u128, fresh: Option<u64>) {
        let mut state = self.lock();
        let lowered = state.lowered.remove(&queue);
        let was = state.fresh.get(&queue).copied().unwrap_or(0);
        let now = fresh.unwrap_or(was).min(lowered.unwrap_or(u64::MAX));
        state.fresh.insert(queue, now);
    }

    /// The Message due at `at` in `queue`, passed by a read, let go of: read
    /// again by the next read of its queue ([`State::lower`]).
    fn lower(&self, queue: u128, at: (u64, u64)) {
        self.lock().lower(queue, at);
    }

    /// Stop taking work: what is handed is sent, once the step's
    /// dispatching ends. What waits for a retry holds no claim to give back
    /// (ADR-0018 clause 12): it waits in its queue, its due time there.
    pub fn close(&self) {
        self.lock().closed = true;
        self.watch.stop();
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
    pub const fn share(&self) -> &StreamShare {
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
