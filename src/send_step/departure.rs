//! One Message being sent (`super`): its Journey and Message, where it
//! leads, the claim it is sent under and where its send stands, and what is
//! told once each pass of it ends.

use std::time::Duration;

use context::IdentityFacts;
use persist::storage::{Claim, Durable};
use route::Subscriber;
use xcore::spent::Spent;

use super::{Ended, Steps};
use crate::budget::Lane;
use crate::departure::Progress;
use crate::generation::ReceivedWork;
use crate::outcome::Measured;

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
            #[expect(
                clippy::let_underscore_must_use,
                reason = "only waited for: the write that ends its claim says what came of the sync"
            )]
            let _ = durable.wait();
        }
    }
}
