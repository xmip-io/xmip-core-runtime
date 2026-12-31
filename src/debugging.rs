//! The debugger at a running node: a Journey paused at a breakpoint before
//! its Subscription's destination takes it, and moved on once resumed.
//!
//! **What pauses is a record, never a thread.** As a Publication is planned
//! ([`Debugging::reaching`]), and as a held Message is picked up, each
//! Journey is asked against the breakpoints this node holds in memory
//! (`debugger::Watch`). One that reaches a breakpoint is written to Xmip
//! Storage, whose one writer decides whether it pauses; one that does waits
//! in the cluster's one queue of paused Journeys, in the Publication's own
//! write, claimed by nobody, in place of its destination's queue. Its
//! places in its sequences are kept, so those behind it wait, and every
//! other Message passes. While the debugger is not active the whole cost is
//! one look at a value in memory.
//!
//! **Told by an event.** Each node holds a wait on the debugger and on that
//! queue ([`Debugging::run`]): a change of either wakes it, it reads its
//! breakpoints anew and moves on what is resumed (`moving`). Any node moves
//! any Journey, under a claim that one of them gets, so a Journey paused on
//! a node that has gone is resumed on another.
//!
//! **An operator's acts** (`acting`) are taken at any node, since what they
//! change is the cluster's, and audited there with who did them.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use debugger::{Change, Read, Standing, Watch, XmipPausedJourney};
use journey::XmipJourney;
use persist::storage::{Position, Waiter, Watched, XmipStorage, named};
use route::{Gathering, Promoted};
use xaudit::program_audit::ProgramAudit;
use xcore::XmipJourneyId;
use xcore::lock::{Locked, ReadWriteLocked};
use xcore::told::told;

use crate::message_path::Runtime;
use crate::pickup::Pickup;

mod acting;
mod moving;
mod paused;
pub mod surface;

pub(crate) use paused::PausedHere;

/// What a Journey paused at a breakpoint is, in its type's words.
pub(crate) const PAUSED: &str = "Paused";

/// The most a wait no Storage node answered rests before it is asked again.
const RETRY: Duration = Duration::from_secs(1);

/// The debugger as one node keeps to it.
pub struct Debugging {
    node: String,
    cluster: String,
    /// The Subscriptions this node routes by, where it routes.
    subscriptions: Option<Vec<String>>,
    /// The cluster's queue of paused Journeys.
    queue: u128,
    storage: Arc<dyn XmipStorage>,
    audit: Option<ProgramAudit>,
    /// Whether Xmip Storage has not been read yet ([`Debugging::read_back`]).
    unread: Mutex<bool>,
    /// Whether a Journey can pause here: the one look a node makes while
    /// the debugger is not active.
    pausing: AtomicBool,
    watch: RwLock<Arc<Watch>>,
    waiter: Arc<Waiter>,
    /// The waits its surfaces hold on the debugger, ended as it stops.
    asking: Mutex<Vec<Weak<Waiter>>>,
    /// What its node promotes of a Message, for a surface that opens one.
    gathering: OnceLock<Arc<Gathering>>,
}

impl fmt::Debug for Debugging {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Debugging")
            .field("node", &self.node)
            .field("pausing", &self.pausing)
            .finish_non_exhaustive()
    }
}

/// The queue in the Ledger the paused Journeys of `cluster` wait in, named
/// as no queue of a node or a destination is.
#[must_use]
pub fn paused_queue(cluster: &str) -> u128 {
    named(&format!("{cluster}/debugger"))
}

impl Debugging {
    /// The debugger at the node at `node`, which routes by `subscriptions`
    /// where it routes, nothing read of `storage` yet
    /// ([`Debugging::read_back`]).
    pub(crate) fn unread(
        node: &str,
        subscriptions: Option<Vec<String>>,
        storage: &Arc<dyn XmipStorage>,
        audit: Option<ProgramAudit>,
    ) -> Arc<Self> {
        let cluster = node
            .split_once("/node/")
            .map_or(node, |(cluster, _)| cluster);
        Arc::new(Self {
            node: node.to_string(),
            cluster: cluster.to_string(),
            subscriptions,
            queue: paused_queue(cluster),
            storage: Arc::clone(storage),
            audit,
            unread: Mutex::new(true),
            pausing: AtomicBool::new(false),
            watch: RwLock::default(),
            waiter: Arc::new(Waiter::new()),
            asking: Mutex::default(),
            gathering: OnceLock::new(),
        })
    }

    /// The breakpoints read, and what this node left unwritten ended, once,
    /// before the node takes its first Message: a second call waits for the
    /// first and reads nothing.
    ///
    /// # Errors
    ///
    /// In words, where Xmip Storage could not be read: a node that does not
    /// know the breakpoints would pass what they pause.
    pub(crate) fn read_back(&self) -> Result<(), String> {
        let mut unread = self.unread.locked();
        if *unread {
            // Before anything of this node is being written.
            self.own_unwritten()?;
            let standing = self
                .read(Read::default())
                .map_err(|why| format!("the debugger: {why}"))?;
            self.watching(standing);
            *unread = false;
        }
        drop(unread);
        Ok(())
    }

    /// The debugger as Xmip Storage keeps it, with the paused Journeys
    /// `read` asks for.
    ///
    /// # Errors
    ///
    /// FAILED, in words, where Xmip Storage did not answer.
    pub fn read(&self, read: Read) -> Result<Standing, String> {
        self.storage
            .read_debugger(&read)
            .map_err(|why| format!("FAILED: the debugger could not be read: {why}"))
    }

    /// The breakpoints of `standing` watched for from now.
    fn watching(&self, standing: Standing) {
        let watch = Watch::of(&self.node, standing);
        let pausing = !watch.is_empty();
        *self.watch.write_locked() = Arc::new(watch);
        self.pausing.store(pausing, Ordering::Release);
    }

    /// What a Journey may pause at here: none while the debugger is not
    /// active or has no breakpoint, at the cost of one look at a value in
    /// memory.
    pub(crate) fn reaching(self: &Arc<Self>) -> Option<Reaching> {
        self.pausing.load(Ordering::Acquire).then(|| Reaching {
            debugging: Arc::clone(self),
            watch: Arc::clone(&self.watch.read_locked()),
        })
    }

    /// Until stopped: told of each change of the debugger and of each
    /// Journey that comes to wait paused, its breakpoints read anew and
    /// every Journey resumed moved on. A Journey another holds the claim
    /// of is asked for again as the wait, `bound`, ends.
    pub fn run(&self, runtime: &Runtime<'_>, pickup: &Pickup, bound: Duration) {
        let mut seen = [
            Position {
                watched: Watched::Debugger,
                at: 0,
            },
            Position::queue(self.queue, 0),
        ];
        let mut again = false;
        while !self.waiter.is_stopped() {
            self.waiter.asking();
            let asked = self.storage.wait_queues(&seen, (bound, 0), &self.waiter);
            let Ok(moved) = asked else {
                self.waiter.rest(RETRY.min(bound));
                continue;
            };
            if moved.is_empty() && !again {
                continue;
            }
            let looked = self.look(runtime, pickup);
            again = looked != Ok(true);
            if looked.is_ok() {
                for one in moved {
                    let mut kept = seen.iter_mut();
                    if let Some(kept) = kept.find(|kept| kept.watched == one.position.watched) {
                        kept.at = one.position.at;
                    }
                }
            } else {
                told(looked, "the debugger, read as it changed");
                self.waiter.rest(RETRY.min(bound));
            }
        }
    }

    /// One look: the breakpoints read anew, and every Journey resumed moved
    /// on. Whether none is left for another look.
    ///
    /// # Errors
    ///
    /// In words, where Xmip Storage did not answer.
    pub fn look(&self, runtime: &Runtime<'_>, pickup: &Pickup) -> Result<bool, String> {
        self.watching(self.read(Read::default())?);
        self.move_on(runtime, pickup)
    }

    /// Stopped: its wait ends now, and no other is asked.
    pub fn stop(&self) {
        self.waiter.stop();
        let asking = std::mem::take(&mut *self.asking.locked());
        for waiter in asking.iter().filter_map(Weak::upgrade) {
            waiter.stop();
        }
    }

    /// What the node promotes of a Message, told as it starts.
    pub(crate) fn gathers(&self, gathering: Arc<Gathering>) {
        self.gathering.get_or_init(|| gathering);
    }

    /// Whether the Ledger holds the Journey `journey`.
    fn written(&self, journey: u128) -> Result<bool, String> {
        self.storage
            .read_journey(XmipJourneyId::new(journey))
            .map(|found| found.is_some())
            .map_err(|why| why.to_string())
    }
}

/// The breakpoints of an active debugger, held for one Publication.
pub(crate) struct Reaching {
    debugging: Arc<Debugging>,
    watch: Arc<Watch>,
}

impl Reaching {
    /// The queue what pauses waits in.
    pub(crate) fn queue(&self) -> u128 {
        self.debugging.queue
    }

    /// Whether a breakpoint stands on the Subscription `name`.
    pub(crate) fn stands_on(&self, name: &str) -> bool {
        self.watch.stands_on(name)
    }

    /// `journey`, matched to the Subscription `name` over `promoted`, what
    /// its Message promoted, paused where it reaches a breakpoint and Xmip
    /// Storage says that it pauses there, `kept` what its queue keeps beside
    /// it. One Xmip Storage did not answer for passes, and is audited.
    pub(crate) fn paused(
        &self,
        (name, journey): (&str, &XmipJourney),
        promoted: &Promoted,
        kept: &[u8],
    ) -> Option<PausedHere> {
        let id = journey.journey_id().value();
        let at = debugger::Reach {
            subscription: name,
            journey: id,
            from: [
                journey.previous_journey_id().map(XmipJourneyId::value),
                journey.received().map(|received| received.origin),
            ],
        };
        let message = journey.messages().last();
        for breakpoint in self.watch.reached(at, promoted) {
            let paused = XmipPausedJourney {
                journey: id,
                breakpoint,
                message: message.map_or(0, |held| held.message_id.value()),
                node: self.debugging.node.clone(),
                subscription: name.to_string(),
                kept: kept.to_vec(),
                ..XmipPausedJourney::default()
            };
            let asked = Change::Pause(paused);
            match self.debugging.storage.change_debugger(&asked) {
                Ok(true) => {
                    let here = PausedHere::new(&self.debugging, id);
                    self.debugging.audited("pause", (id, name), None);
                    return Some(here);
                }
                Ok(false) => {}
                Err(why) => self.debugging.failed("debugger.pause", &why.to_string()),
            }
        }
        None
    }
}
