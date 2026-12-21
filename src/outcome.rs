//! What became of one arrival: refused at a gate, routed, or wanted by nobody;
//! and a running node's count of them ([`Outcomes`]).
//!
//! Separate from [`crate::arrival`], which is the lifecycle that produces one
//! of these. The outcome is read by callers that never run the lifecycle —
//! reporting, the Ledger, anything asking what happened — and they have no
//! business compiling the gates to find out.
//!
//! **A refusal is the whole record.** ADR-0013 puts a Journey's beginning after
//! Validation, so before that there is nothing to suspend, resume or dismiss.
//!
//! This is a definition and not a lifecycle, so ADR-0058's test would send it
//! to Foundation — and it stays here deliberately. `Arrived` quotes three
//! Capabilities' verdicts at once (`authenticate::Refusal`,
//! `authorize::Decision`, `route::Routing`), and a Foundation crate depends
//! only on Foundation. `xmip-core-context` cannot hold it without a cycle,
//! since all three already depend on context; `xmip-core-journey` could, and
//! only by inverting the estate's direction. So it lives in the crate that
//! already composes the three, which is ADR-0044's rule read upward.

use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use xcore::lock::Locked;

use xcore::fastest::FastestOfFive;

use crate::budget::Over;
use crate::generation::ReceivedWork;
use crate::message_path::Carried;
use authenticate::Refusal;
use authorize::Decision;
use context::IdentityFacts;
use identify::Presented;
use route::{Promoted, Routing, SourceError};

mod placed;

use placed::Placed;
pub(crate) use placed::PlacedCounts;

/// Why a Stream never began a Journey.
#[derive(Clone, Debug)]
pub enum Refused {
    /// The arrival carried something this mechanism recognizes and could not
    /// read — a malformed certificate, a truncated envelope.
    ///
    /// Distinct from carrying nothing, which is ordinary and reaches the
    /// circumstance instead.
    Identification(String),
    /// The secret was not accepted, or not accepted here: why, and the
    /// claim the gate was handed, with its layer and how it was established
    /// (ADR-0019 clauses 5 and 8), so the refused attempt is audited as the
    /// transport event ADR-0013 clause 1 makes it. Its proof never leaves
    /// the gate: what is kept of it is its mechanism, value and provenance.
    Authentication(Refusal, Box<Presented>),
    /// Verified, and not permitted to post here.
    Authorization(Decision),
    /// Verified and permitted, and a property a Subscription's filter names
    /// cannot be read: bytes where text is compared, or a prefix no loaded
    /// route technology provides (ADR-0046, amended 2026-09-24).
    Promotion(SourceError),
    /// A named receive Contract refused this Message before publication.
    Contract(String),
    /// Verified and permitted, and above its Receive Location's ceiling: a
    /// large Message at a Location that takes none, read no further than
    /// its ceiling and a byte (open problem 256), or one a step must hold
    /// whole at a Location that takes them (open problems 38 and 50). Never
    /// read whole, its sender refused and so still answering for it (the
    /// owner, 2026-12-02).
    Ceiling(Over),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identification(detail) | Self::Contract(detail) => write!(f, "{detail}"),
            Self::Authentication(refusal, _) => write!(f, "{refusal}"),
            Self::Authorization(decision) => write!(f, "{decision}"),
            Self::Promotion(error) => write!(f, "{error}"),
            Self::Ceiling(over) => write!(f, "{over}"),
        }
    }
}

/// What became of one arrival.
#[derive(Clone, Debug)]
pub enum Arrived {
    /// One inbound Stream and the independently routed children it yielded.
    Debatched {
        received_bytes: u64,
        staged: std::sync::Arc<crate::arrival::Staged>,
        children: Vec<Arrived>,
    },
    /// Refused at a gate.
    ///
    /// **No Journey exists.** A Journey does not start until the Stream has
    /// been identified, authenticated *and* authorized — ADR-0013 puts its
    /// beginning after Validation, so before that there is nothing to suspend,
    /// resume or dismiss. The refusal is the whole record.
    Refused { reason: Refused },

    /// Authenticated, published, and at least one Subscription wanted it.
    /// `promoted` is what routing read, the Message's one promotion: the
    /// keys of its Stream's sequences and the places its Publication takes
    /// read it too (`crate::sequence::received`, `crate::ledger::publish`).
    Routed {
        received_bytes: u64,
        work: ReceivedWork,
        facts: IdentityFacts,
        routing: Routing,
        promoted: Promoted,
    },

    /// Authenticated, published, and nobody wanted it.
    ///
    /// A disposition rather than a failure: the Stream was valid, it passed its
    /// gates, and no Subscription matched. That is a statement about
    /// configuration, and `routing.declines()` says which Subscription passed
    /// and why. Kept in the node's Dead Message Queue with `promoted`, what
    /// routing read, so the question can be answered later and the Message
    /// replayed once a Subscription is added or fixed.
    Unroutable {
        received_bytes: u64,
        work: ReceivedWork,
        facts: IdentityFacts,
        routing: Routing,
        promoted: Promoted,
    },

    /// Permitted, and not kept: Xmip Storage did not take the Stream, the
    /// Message or its Journeys, or the Stream could not be read. The
    /// receive cycle did not finish, so the sender is not acknowledged and
    /// may send again; what was written before the failure is a Stream no
    /// Message refers to (`runtime-model.md` section 5).
    Failed { reason: String },
}

impl Arrived {
    /// Whether Xmip must keep this because nothing took it.
    #[must_use]
    pub fn retains(&self) -> bool {
        match self {
            Self::Debatched {
                children, staged, ..
            } => {
                staged.summary.as_ref().is_some_and(|s| s.routed < s.count)
                    || children.iter().any(Self::retains)
            }
            _ => matches!(self, Self::Unroutable { .. }),
        }
    }

    #[must_use]
    pub const fn routing(&self) -> Option<&Routing> {
        match self {
            Self::Routed { routing, .. } | Self::Unroutable { routing, .. } => Some(routing),
            Self::Debatched { .. } | Self::Refused { .. } | Self::Failed { .. } => None,
        }
    }
}

/// What became of every Stream a running node took, counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Outcomes {
    /// Streams taken off a Receive Location.
    pub received: u64,
    /// Messages created by successful Receive publications, independently of Streams.
    pub received_messages: u64,
    /// Payload bytes in successfully received Streams, counted once even
    /// when several Subscriptions match. Transport framing is excluded.
    pub received_bytes: u64,
    /// Published, and at least one Subscription wanted it.
    pub routed: u64,
    /// Published, and nobody wanted it.
    pub unroutable: u64,
    /// Matches a paused Subscription held rather than picked up.
    pub held: u64,
    /// Refused at a gate before a Journey opened.
    pub refused: u64,
    /// Permitted, and not kept: Xmip Storage did not take it, so it was
    /// not acknowledged.
    pub failed: u64,
    /// Messages the send step sent: written Completed.
    pub sent: u64,
    /// Messages whose every Send Location failed its tries, not permitted
    /// or with nowhere to go: written Failed with why.
    pub not_sent: u64,
    /// Xmip's own share of a sent Message, the fastest of five
    /// (`xcore::fastest`): the processor time the node's threads worked for
    /// it from its transport handing it over to its hand-on written,
    /// outside the payload's I/O — its Stream read from its transport, the
    /// Ledger's appends and syncs, its send — with its shares of the
    /// Storage node's batches of its Publication and its hand-on
    /// (`xcore::spent`; ADR-0018, amendment 2026-11-15). What the
    /// millisecond rule holds; `None` until a Message carried in memory
    /// from its receive is sent.
    pub own_share: Option<Duration>,
    /// The disk's time of a sent Message, the fastest of five, beside its
    /// own share: what its threads waited for a storage device to sync —
    /// its sent file's and that file's directory's — with its shares of the
    /// Storage node's syncs of its Publication and its hand-on
    /// (`xcore::spent::on_sync`). Never Xmip's, and never held to the
    /// millisecond (ADR-0018, amendment 2026-11-09); `None` where
    /// `own_share` is.
    pub disk_sync: Option<Duration>,
    /// Where its stop in order left its membership row saying it runs, why,
    /// in one sentence (`crate::membership::Joined::stop`): what its stop
    /// record says, since the cluster then says it did not answer.
    pub membership: Option<&'static str>,
}

/// What one sent Message took, measured from its transport handing it over
/// to its hand-on written: Xmip's own share ([`xcore::spent::Spent::own`])
/// and the disk's time beside it ([`xcore::spent::Spent::disk_sync`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Measured {
    pub own: Duration,
    pub disk_sync: Duration,
}

/// The counts a running node keeps as each Stream is carried, and why any
/// Receive Location stopped.
#[derive(Default)]
pub(crate) struct Tally {
    received: AtomicU64,
    received_messages: AtomicU64,
    received_bytes: AtomicU64,
    routed: AtomicU64,
    unroutable: AtomicU64,
    held: AtomicU64,
    refused: AtomicU64,
    failed: AtomicU64,
    sent: AtomicU64,
    not_sent: AtomicU64,
    failures: Mutex<Vec<(String, String)>>,
    /// The own share and the disk's time of each Message sent, the last
    /// [`OWN_SHARE_FIVES`] fives of each kept.
    measured: Mutex<Option<[FastestOfFive; 2]>>,
    /// Streams per Receive Location and per (Location, Subscription), each
    /// counter resolved as the node starts (`placed`).
    placed: Placed,
}

/// How many fives of sent Messages' own shares, and of their disk's times,
/// a node keeps for its report: the last thousand, so what it holds stays
/// bounded however long it runs.
pub const OWN_SHARE_FIVES: usize = 1000;

impl Tally {
    /// A tally for a node starting the Receive Locations `receiving` and
    /// routing by the Subscriptions `subscriptions`: what it counts at each,
    /// resolved now (ADR-0018, amendment 2026-11-11).
    pub(crate) fn of<'a>(
        receiving: impl Iterator<Item = &'a str>,
        subscriptions: &[route::Subscription],
    ) -> Self {
        let locations = receiving.map(str::to_string).collect();
        let routed_by = subscriptions.iter().map(|one| one.id.clone()).collect();
        Self {
            placed: Placed::of(locations, routed_by),
            ..Self::default()
        }
    }

    /// The place of the Receive Location `name`, which its serving thread
    /// counts at: resolved once, as it starts.
    pub(crate) fn place(&self, name: &str) -> Option<usize> {
        self.placed.place(name)
    }

    /// Count what became of one Stream, taken off the Receive Location at
    /// `place`: at the node, at that Location, and along each Subscription
    /// it was routed by.
    pub(crate) fn record(&self, place: Option<usize>, carried: &Carried) {
        let count = |counter: &AtomicU64| {
            counter.fetch_add(1, Ordering::Relaxed);
        };
        count(&self.received);
        if let Arrived::Debatched {
            received_bytes,
            children,
            staged,
        } = &carried.arrived
        {
            self.received_messages.fetch_add(
                staged
                    .summary
                    .as_ref()
                    .map_or(children.len() as u64, |s| s.count),
                Ordering::Relaxed,
            );
            self.received_bytes
                .fetch_add(*received_bytes, Ordering::Relaxed);
            if let Some(place) = place {
                self.placed.record_traffic(place, *received_bytes);
                self.placed.record(place, None);
            }
            if let Some(summary) = &staged.summary {
                self.routed.fetch_add(summary.routed, Ordering::Relaxed);
                self.unroutable
                    .fetch_add(summary.count - summary.routed, Ordering::Relaxed);
                self.held.fetch_add(carried.held as u64, Ordering::Relaxed);
                if let Some(place) = place {
                    for (id, n) in &summary.routes {
                        self.placed.route_count(place, id, *n);
                    }
                }
            }
            for child in children {
                if let Arrived::Routed { routing, .. } = child {
                    count(&self.routed);
                    if let Some(place) = place {
                        self.placed.routes_for(place, routing);
                    }
                } else {
                    count(&self.unroutable);
                }
            }
            return;
        }
        let bytes = match &carried.arrived {
            Arrived::Routed { received_bytes, .. } | Arrived::Unroutable { received_bytes, .. } => {
                self.received_messages.fetch_add(1, Ordering::Relaxed);
                self.received_bytes
                    .fetch_add(*received_bytes, Ordering::Relaxed);
                *received_bytes
            }
            _ => 0,
        };
        count(match carried.arrived {
            Arrived::Routed { .. } | Arrived::Debatched { .. } => &self.routed,
            Arrived::Unroutable { .. } => &self.unroutable,
            Arrived::Refused { .. } => &self.refused,
            Arrived::Failed { .. } => &self.failed,
        });
        self.held.fetch_add(carried.held as u64, Ordering::Relaxed);
        if let Some(place) = place {
            self.placed.record_traffic(place, bytes);
            let routed = match &carried.arrived {
                Arrived::Routed { routing, .. } => Some(routing),
                _ => None,
            };
            self.placed.record(place, routed);
        }
    }

    /// The Streams each Receive Location took, and the Streams routed
    /// along each (Location, Subscription) that routed any, by name.
    pub(crate) fn placed_counts(&self) -> PlacedCounts {
        self.placed.counts()
    }

    /// Per-Location Streams and payloads, independent of routing fan-out.
    pub(crate) fn placed_traffic(&self) -> Vec<(String, u64, u64)> {
        self.placed.traffic()
    }

    /// Count a Message the send step wrote Completed, with Xmip's own share
    /// of its time and the disk's beside it, where they were measured.
    pub(crate) fn sent(&self, measured: Option<Measured>) {
        self.sent.fetch_add(1, Ordering::Relaxed);
        if let Some(measured) = measured {
            let mut kept = self.measured.locked();
            let keeping = || FastestOfFive::keeping(OWN_SHARE_FIVES);
            let [own, disk_sync] = kept.get_or_insert_with(|| [keeping(), keeping()]);
            own.push(measured.own);
            disk_sync.push(measured.disk_sync);
            drop(kept);
        }
    }

    /// Count a Message the send step wrote Failed.
    pub(crate) fn not_sent(&self) {
        self.not_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// `location` stopped serving, and why.
    pub(crate) fn fail(&self, location: &str, why: String) {
        self.failures.locked().push((location.to_string(), why));
    }

    /// Every Location that stopped, with its reason.
    pub(crate) fn failures(&self) -> Vec<(String, String)> {
        self.failures.locked().clone()
    }

    pub(crate) fn outcomes(&self) -> Outcomes {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let [own_share, disk_sync] = self
            .measured
            .locked()
            .as_ref()
            .map_or([None, None], |kept| {
                kept.each_ref().map(FastestOfFive::read)
            });
        Outcomes {
            received: read(&self.received),
            received_messages: read(&self.received_messages),
            received_bytes: read(&self.received_bytes),
            routed: read(&self.routed),
            unroutable: read(&self.unroutable),
            held: read(&self.held),
            refused: read(&self.refused),
            failed: read(&self.failed),
            sent: read(&self.sent),
            not_sent: read(&self.not_sent),
            own_share,
            disk_sync,
            membership: None,
        }
    }
}
