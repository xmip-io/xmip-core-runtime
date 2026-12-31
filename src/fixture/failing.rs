//! Xmip Storage that fails on demand, lets another writer in first, or
//! loses a Publication's answer: what the runtime's tests race and break
//! Storage with, by the test's order rather than its luck; and that counts
//! and times what it is asked, what a timing program takes a node's Storage
//! work apart by.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use xcore::lock::Locked;

use persist::PersistError;
use persist::storage::{Durable, XmipStorage};
use xcore::XmipJourneyId;

mod storage;

/// An operation of Xmip Storage a [`Failing`] can be told to fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Operation {
    ReadProcessPopulation,
    Publish,
    /// Whether an input was published (`XmipStorage::has_publication`).
    HasPublication,
    ReadHeld,
    ReadHeads,
    ReadInstanceFor,
    Turn,
    /// A single queue place read apart from its claim or sequence head.
    ReadPlace,
    /// A separate read of a sequence's first two entries, outside its head read.
    ReadSecond,
    ReadFailed,
    ReadDue,
    HandOn,
    Claim,
    /// A claim given back (`XmipStorage::release`).
    Release,
    Renew,
    ReadJourney,
    WriteJourney,
    ReadMessage,
    ReadChunk,
    WriteScopePause,
    WriteSubscriptionState,
    ReadDead,
    Replay,
    WaitQueues,
    /// What a Message is acted on under its claim, as one request
    /// (`XmipStorage::read_claimed`); asked as each read it stands for too.
    ReadClaimed,
    /// A node's membership row written (`crate::membership`).
    WriteMember,
    /// The next routing record to deliver, the last acknowledged.
    TurnSummary,
}

/// What a [`Failing`] runs once, the next time an operation is asked,
/// before it answers: another writer's step, landed between two of the
/// caller's.
pub type Interleaved = Box<dyn FnOnce() + Send>;

enum LostReply {
    Retry(Interleaved),
    Disconnect,
}

/// Xmip Storage that fails on demand, as a Storage node that does not
/// answer: each operation told to fail does so the number of times it was
/// told, as `PersistError::Unreachable`, and every other call passes
/// through to the Storage beneath. An operation can also be told to let
/// another writer in first, once ([`Failing::before`]), or once it was
/// answered and before the caller has the answer ([`Failing::after`]), so a
/// race is a test's order rather than its luck; and a Publication's answer
/// can be lost, once ([`Failing::lose_answer`]).
pub struct Failing {
    beneath: Arc<dyn XmipStorage>,
    /// Each operation told to fail, and how many more times it does.
    to_fail: Mutex<BTreeMap<Operation, u32>>,
    before: Mutex<BTreeMap<Operation, Interleaved>>,
    after: Mutex<BTreeMap<Operation, Interleaved>>,
    lost: Mutex<Option<LostReply>>,
    /// How many more claims are taken beneath and their answers lost.
    lost_claims: AtomicU32,
    /// Whether every wait on queues is answered at once with none moved,
    /// as a Storage node that ends each wait early would.
    at_once: AtomicBool,
    /// How often each operation was asked.
    counted: Mutex<BTreeMap<Operation, u64>>,
    /// How long each operation the Storage beneath answered took, in the
    /// order answered.
    taken: Mutex<BTreeMap<Operation, Vec<Duration>>>,
    /// When each hand-on the Storage beneath took was answered — durable —
    /// by its Journey, in the order answered.
    handed_on: Mutex<Vec<(XmipJourneyId, Instant)>>,
}

impl fmt::Debug for Failing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Failing")
            .field("at_once", &self.at_once)
            .finish_non_exhaustive()
    }
}

impl Failing {
    /// Failing nothing yet, over `beneath`.
    #[must_use]
    pub fn over(beneath: Arc<dyn XmipStorage>) -> Arc<Self> {
        Arc::new(Self {
            beneath,
            to_fail: Mutex::new(BTreeMap::new()),
            before: Mutex::new(BTreeMap::new()),
            after: Mutex::new(BTreeMap::new()),
            lost: Mutex::new(None),
            lost_claims: AtomicU32::new(0),
            at_once: AtomicBool::new(false),
            counted: Mutex::new(BTreeMap::new()),
            taken: Mutex::new(BTreeMap::new()),
            handed_on: Mutex::new(Vec::new()),
        })
    }

    /// When each hand-on taken so far was answered, once durable, by its
    /// Journey, in the order answered: what a timing program measures the
    /// next send of a sequence from.
    #[must_use]
    pub fn handed_on(&self) -> Vec<(XmipJourneyId, Instant)> {
        self.handed_on.locked().clone()
    }

    /// The next Publication written beneath and its answer lost: `meanwhile`
    /// runs — another node's work landing before the answer would have
    /// come — and the Publication is asked again, as a Storage client asks
    /// the next Storage node when one does not answer, and that answer is
    /// the one given.
    pub fn lose_answer(&self, meanwhile: Interleaved) {
        *self.lost.locked() = Some(LostReply::Retry(meanwhile));
    }

    /// The next `times` claims are taken beneath and their answers lost, as
    /// by a primary that dies between the two.
    pub fn lose_claims(&self, times: u32) {
        self.lost_claims.store(times, Ordering::SeqCst);
    }

    /// `taken`, a claim's answer from beneath, or that it was lost.
    fn claim_answered<T>(&self, taken: Result<T, PersistError>) -> Result<T, PersistError> {
        let lost = self
            .lost_claims
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if lost.is_ok() {
            return Err(PersistError::Unreachable {
                reason: "connection lost after the claim".to_string(),
            });
        }
        taken
    }

    /// Lose the connection after a durable Publication with no automatic retry.
    pub fn disconnect_after_publish(&self) {
        *self.lost.locked() = Some(LostReply::Disconnect);
    }

    /// Run `first` once, the next time `operation` is asked, before it is
    /// answered.
    pub fn before(&self, operation: Operation, first: Interleaved) {
        self.before.locked().insert(operation, first);
    }

    /// Run `then` once, the next time `operation` is answered by the Storage
    /// beneath, before the caller has the answer: another writer's step,
    /// landed between the caller's read and what it does with it.
    pub fn after(&self, operation: Operation, then: Interleaved) {
        self.after.locked().insert(operation, then);
    }

    /// Fail `operation` the next `times` it is asked; `u32::MAX` until
    /// [`Failing::heal`].
    pub fn fail(&self, operation: Operation, times: u32) {
        self.lock().insert(operation, times);
    }

    /// How often `operation` was asked so far: what a test counts a read
    /// by, a Stream's chunks read once for several readers among them.
    #[must_use]
    pub fn asked_times(&self, operation: Operation) -> u64 {
        self.counted.locked().get(&operation).copied().unwrap_or(0)
    }

    /// How long each time `operation` was answered so far took, from its
    /// asking to its answer, in the order answered; every one taken out.
    #[must_use]
    pub fn taken(&self, operation: Operation) -> Vec<Duration> {
        self.taken.locked().remove(&operation).unwrap_or_default()
    }

    /// Answer every wait on queues at once with none moved, from now on.
    pub fn answer_waits_at_once(&self) {
        self.at_once.store(true, Ordering::SeqCst);
    }

    /// Fail nothing any more.
    pub fn heal(&self) {
        self.lock().clear();
    }

    /// Whether an operation fails until it is healed.
    fn fails_for_good(&self) -> bool {
        self.lock().values().any(|left| *left == u32::MAX)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<Operation, u32>> {
        self.to_fail.locked()
    }

    /// `operation` asked: counted, what was told to run first run, and
    /// when it was asked, or told to fail.
    fn asked(&self, operation: Operation) -> Result<Instant, PersistError> {
        let asked = Instant::now();
        *self.counted.locked().entry(operation).or_default() += 1;
        let first = self.before.locked().remove(&operation);
        if let Some(first) = first {
            first();
        }
        let mut to_fail = self.lock();
        let fails = match to_fail.get_mut(&operation) {
            Some(left) if *left > 0 => {
                if *left != u32::MAX {
                    *left -= 1;
                }
                true
            }
            _ => false,
        };
        drop(to_fail);
        if fails {
            Err(PersistError::Unreachable {
                reason: format!("{operation:?} told to fail"),
            })
        } else {
            Ok(asked)
        }
    }

    /// `answer`, what the Storage beneath answered `operation` asked at
    /// `asked`, timed, and given once whatever was told to run after it ran.
    fn answered<T>(&self, operation: Operation, asked: Instant, answer: T) -> T {
        let took = asked.elapsed();
        self.taken.locked().entry(operation).or_default().push(took);
        let then = self.after.locked().remove(&operation);
        if let Some(then) = then {
            then();
        }
        answer
    }

    /// `publication` asked of the Storage beneath by `publish`, its answer lost
    /// where it was told to be.
    fn publishing<P: Clone, T>(
        &self,
        publication: P,
        publish: impl Fn(P) -> Result<(T, Durable), PersistError>,
    ) -> Result<(T, Durable), PersistError> {
        let asked = self.asked(Operation::Publish)?;
        let lost = self.lost.locked().take();
        if let Some(reply) = lost {
            publish(publication.clone())?.1.wait()?;
            match reply {
                LostReply::Retry(meanwhile) => meanwhile(),
                LostReply::Disconnect => {
                    return Err(PersistError::Unreachable {
                        reason: "connection lost after Publication".to_string(),
                    });
                }
            }
        }
        let answer = publish(publication);
        self.answered(Operation::Publish, asked, answer)
    }

    // Refusal happens before the operation. Record the answer even on failure.
    fn measured<T>(
        &self,
        operation: Operation,
        run: impl FnOnce() -> Result<T, PersistError>,
    ) -> Result<T, PersistError> {
        let asked = self.asked(operation)?;
        self.answered(operation, asked, run())
    }
}
