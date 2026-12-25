//! A Receive Location as a node runs it: its configuration, the gate it
//! holds and the transport built for it once, and the loop that takes what
//! arrives there and carries it, on the Location's pool of threads, through
//! the whole message path until the node stops.

use std::fmt;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::Scope;
use std::time::{Duration, Instant};

use configure::ConfiguredLocation;
use schedule::pace::{Ended, Pace};
use transport::Transport;
use xaudit::program_audit::ProgramAudit;
use xcore::spent::Spent;
use xcore::told::told;

use crate::message_path::{Carried, Runtime, carry_reserved};

mod carrying;
mod contracts;
mod drain;
mod gate;
mod received;
mod refusal;
mod telling;
mod turn;
mod watched;

pub use contracts::Contracts;
pub use gate::ReceiveGate;

/// How long a Location an operator paused rests before it looks again
/// whether it is still held: its resume ends the rest at once, so this
/// bounds only a resume told to no rest of it (`crate::scope_pause`).
const HELD: Duration = Duration::from_secs(1);

use crate::budget::Held;
use crate::pickup::Pickup;
use crate::pool::{Limits, Pool};
use crate::stopping::Stopping;
use carrying::Carrying;
use drain::Drain;
use telling::Telling;
use turn::{Ticket, Turn};
use watched::Watched;

/// A Receive Location running: its configuration, its gate, and the
/// transport built for it once, which keeps its listener or session between
/// receives (`transport::kept`, `transport::serving`, `transport::pool`).
pub struct Receiving {
    pub configured: ConfiguredLocation,
    pub gate: ReceiveGate,
    pub transport: Box<dyn Transport + Send + Sync>,
    /// Its pool's bounds, from the node's `[tuning]`
    /// (`crate::tuning::Tuning::receive`).
    pub limits: Limits,
    /// How long it rests before it asks a polled transport again, from the
    /// node's `[tuning]` (`crate::tuning::Tuning::pace`).
    pub pace: Pace,
    /// Where it audits what its far end could not be told
    /// ([`Receiving::serve`]).
    pub audit: Option<ProgramAudit>,
}

impl fmt::Debug for Receiving {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiving")
            .field("location", &self.configured.name)
            .finish_non_exhaustive()
    }
}

impl Receiving {
    /// Take what arrives, and carry each Stream through the message path,
    /// until `stopping` is raised. `each` is told what became of every one.
    ///
    /// The loop asks the transport again after a receive that found nothing
    /// or failed in a way saying again may mend (a technology's wait running
    /// out is one), and looks at `stopping` between receives: a node stops
    /// once each Location's current receive returns, which the technology's
    /// own wait bounds. What arrived before that is carried whole. A
    /// Location whose receive waits and whose far end let go of what it
    /// handed over — raw TCP, a datagram — drains first: it goes on
    /// receiving until a receive finds nothing, never past its pace's
    /// `drain` from the stop, so a connection queued in its listener's
    /// backlog before the stop is taken, not closed away (`drain.rs`).
    ///
    /// **What the transport declares decides how soon it is asked again**
    /// (`transport::Waiting`, [`Pace`]). One whose receive waits for what
    /// arrives is asked again at once, so an arrival is taken the moment it
    /// lands. One whose receive looks and returns at once — a directory
    /// listed, a query run — rests its poll interval after a receive that
    /// found nothing, and its backoff after one that failed in a way asking
    /// again may mend, each measured from when that receive began, so an
    /// idle Location never spins. One whose far end tells of a change — a
    /// drop directory the operating system watches (`transport::Notice`) —
    /// rests its sweep instead, ended the moment the word comes, so a file
    /// is listed as it lands (ADR-0024, amendment 2026-10-20). The rest is
    /// waited on `stopping`, which ends it the moment the node stops.
    ///
    /// **Each arrival is carried on a thread of the Location's pool**
    /// (`runtime-model.md` section 3, *Threads, pools and chunks*; section
    /// 5, *How a receive runs*): one thread carries one arrival through the
    /// whole receive cycle and gives its far end the verdict, one to one
    /// with how the cycle ended (`refusal::verdict`) — accepted, refused for good,
    /// or failed so the far end sends it again. The pool is the Location's,
    /// within its [`Receiving::limits`], and its threads are in `scope`.
    ///
    /// **What the transport declares decides the order**
    /// (`transport::Arrivals`). Ordered arrivals — a cursor, a queue
    /// settled in order, a poll that reads again what is not yet told —
    /// are told in the order they came, and `each` hears them in it, every
    /// one before the transport is asked again. Unordered ones — each connection, request or datagram
    /// its own — are not waited on: the transport is asked again at once,
    /// and they are carried side by side up to the pool's most, so two
    /// senders never wait on each other and their Ledger writes share a
    /// disk sync. What is still being carried when the node stops is
    /// carried to its end and told.
    ///
    /// **No more is taken than there is room for** (open problem 38,
    /// 2026-10-19). A receive asks its transport for at most as many
    /// arrivals as the Location's pool has threads free and the node's carry
    /// budget has places (`crate::budget`), waiting for a place where the
    /// node has none; what it does not take stays at its far end — a file
    /// unclaimed in its directory, a message on its broker. Each carry holds
    /// its place until it is told, and the bytes a carry holds from the
    /// node's byte budget while it carries. Until then a receive took every
    /// arrival the transport handed over, and queued what the pool had no
    /// thread for.
    ///
    /// **A telling that failed in a way asking again may mend** — the far
    /// end not told now, what it sent kept for it to send again — does not
    /// stop the Location, and is audited, once for each reason, with the
    /// Location and why, so it is never dropped unseen.
    ///
    /// **A caller turned away is that caller's, never the Location's**
    /// (ADR-0018, amendment 2026-11-13). A transport that keeps its
    /// callers' connections lets one go whose own connection failed — a
    /// head past its bound, bytes that are not its protocol, a read past
    /// the Location's timeout, a request it refused — and goes on for the others
    /// (`transport::serving`). After every receive the Location asks it whom
    /// it turned away (`Transport::turned_away`) and audits each as a
    /// refusal of that caller (`refusal.rs`).
    ///
    /// # Errors
    /// The transport failed in a way asking again will not mend — in a
    /// receive, its own failure and never one caller's, or in telling the
    /// far end a verdict: the Location stops, and says why.
    pub fn serve<'scope, 'env>(
        &'env self,
        scope: &'scope Scope<'scope, 'env>,
        runtime: &'env Runtime<'env>,
        pickup: &'env Pickup,
        stopping: &Stopping,
        mut each: impl FnMut(&Carried),
    ) -> Result<(), String> {
        let checkpoint = self.transport.checkpoint_scope().map(|scope| {
            let mut hash = codec::digest::Sha256::new();
            for name in [runtime.work.cluster(), &self.gate.port, &self.gate.location]
                .into_iter()
                .chain(scope.iter().map(String::as_str))
            {
                hash.update(&(name.len() as u64).to_be_bytes());
                hash.update(name.as_bytes());
            }
            hash.finish()
        });
        if let Some(key) = checkpoint
            && let Some(bytes) = runtime
                .storage
                .read_checkpoint(key)
                .map_err(|e| self.stopped(&e.to_string()))?
        {
            let at = std::str::from_utf8(&bytes)
                .map_err(|e| self.stopped(&format!("invalid Receive checkpoint: {e}")))?;
            self.transport
                .restore_position(at)
                .map_err(|e| self.stopped(&e.to_string()))?;
        }
        let limits = self.limits;
        let resource = format!("receive-pool/{}", self.configured.name);
        let gauge = runtime.budget.pools.gauge(&resource);
        let pool = Pool::new(scope, limits, &gauge);
        // Ordered: nothing may be carrying when the transport is asked
        // again. Unordered: up to one less than the pool's most, so the
        // next receive's arrival has a thread.
        let ordered = self.transport.arrivals().ordered();
        let busy = if ordered { 0 } else { limits.most.max(1) - 1 };
        let polled = self.transport.waiting().polled();
        let mut watched = Watched::new(self.transport.as_ref(), stopping);
        let (tell, told) = mpsc::channel();
        let mut carrying = Carrying::new(runtime.send.node());
        let pause = runtime.send.pause();
        // Where it takes work on its node, by kind and name, as the node
        // started it (`ScopePause::received_at`): what a pause holds.
        let location = pause
            .and_then(|pause| pause.received_at(&self.configured.name))
            .unwrap_or_default()
            .to_string();
        let resumed = stopping.nudge();
        if let Some(pause) = pause {
            pause.resting(resumed.clone());
        }
        let mut ended = Ok(());
        let mut drain = Drain::new(!polled, self.pace.drain);
        while ended.is_ok() && drain.asks(stopping) {
            // What is told already is settled now, so what became of an
            // arrival is counted as it ends, not once the pool is full.
            while ended.is_ok() && carrying.count > 0 {
                match told.try_recv() {
                    Ok(one) => ended = self.settled(&mut each, one, &mut carrying),
                    Err(_) => break,
                }
            }
            // Unordered, waiting for its pool to free a thread is waiting
            // for room (ADR-0076 clause 1), from now until one is free;
            // ordered, it waits for its order, which no room would hasten.
            let full = !ordered && carrying.count > busy;
            gauge.asking(full.then(observe::now_unix_nanos));
            while ended.is_ok() && carrying.count > busy {
                ended = self.settle(&mut each, &told, &mut carrying);
            }
            if full {
                gauge.asking(None);
            }
            if ended.is_err() {
                break;
            }
            if ordered
                && polled
                && let Some(rest) = carrying.retry_after(self.pace.backoff)
                && stopping.rest(rest, None)
            {
                break;
            }
            // Paused by an operator: nothing new is asked of the transport,
            // what arrives staying at its far end; what it carries ends
            // first, and its resume ends the rest (`crate::scope_pause`).
            if pause.is_some_and(|pause| pause.holds(&location)) {
                while ended.is_ok() && carrying.count > 0 {
                    ended = self.settle(&mut each, &told, &mut carrying);
                }
                if ended.is_err() || stopping.rest(HELD, Some(&resumed)) {
                    break;
                }
                continue;
            }
            // No more arrivals are taken than this Location's pool and its
            // lane's carry budget both have room for; the rest stay at the
            // far end. With none in the lane, this waits for a carry to end.
            // Commit in order. A later publication must never jump over a failed record.
            let room = if checkpoint.is_some() {
                1
            } else {
                limits.most.max(1) - carrying.count
            };
            let lane = runtime.budget.lane(self.gate.lane);
            let places = lane.carries.hold_up_to(room as u64);
            let began = Instant::now();
            let most = usize::try_from(places.charge()).unwrap_or(1);
            watched.tell(self.transport.as_ref());
            let mut rejected = transport::Turned::new();
            let received =
                transport::turned::receive(|| self.transport.receive_up_to(most), &mut rejected);
            if !rejected.is_empty() {
                self.audit_turned_away(rejected);
            }
            self.audit_turned_away(self.transport.turned_away());
            let outcome = match received {
                Ok(arrivals) if arrivals.is_empty() => Ended::Nothing,
                Ok(arrivals) => {
                    drain.handed(arrivals.iter().any(|arrived| !arrived.defers()));
                    carrying.count += arrivals.len();
                    let carried = (arrivals, places, ordered, checkpoint);
                    self.carry_all(&pool, runtime, pickup, carried, &tell);
                    Ended::Found
                }
                // One that may mend, as a secret not set yet, is said once
                // and asked again at its next turn.
                Err(failure) if failure.retryable => {
                    let what = "could not receive, and asks again";
                    self.heard_once(&mut carrying, &failure.message, what);
                    Ended::Mendable
                }
                Err(failure) => {
                    ended = Err(self.stopped(&failure.message));
                    break;
                }
            };
            drain.received(outcome);
            let rest = self
                .pace
                .rest(watched.asking(polled), outcome, began.elapsed());
            #[expect(
                clippy::let_underscore_must_use,
                reason = "whether the stop came is asked again at the loop's head, by drain.asks"
            )]
            let _ = stopping.rest(rest, watched.nudge());
        }
        while carrying.count > 0 {
            let settled = self.settle(&mut each, &told, &mut carrying);
            if ended.is_ok() {
                ended = settled;
            }
        }
        ended
    }

    /// Wait for one arrival to be carried and told, hand it to `each`, and
    /// say whether the Location goes on: a telling that failed in a way
    /// saying again will not mend stops it; one that may mend leaves the
    /// far end to deliver it again — at-least-once, never a loss.
    fn settle(
        &self,
        each: &mut impl FnMut(&Carried),
        told: &mpsc::Receiver<(Carried, transport::Result<()>)>,
        carrying: &mut Carrying<'_>,
    ) -> Result<(), String> {
        let Ok(one) = told.recv() else {
            carrying.count = 0;
            return Err(self.stopped("a carrying thread ended without telling"));
        };
        self.settled(each, one, carrying)
    }

    /// One arrival carried and told, `one`, handed to `each`; whether the
    /// Location goes on, as [`Receiving::settle`] says.
    fn settled(
        &self,
        each: &mut impl FnMut(&Carried),
        (carried, telling): (Carried, transport::Result<()>),
        carrying: &mut Carrying<'_>,
    ) -> Result<(), String> {
        carrying.count -= 1;
        carrying.settled(carried.cycle());
        each(&carried);
        match telling {
            Err(failure) if !failure.retryable => Err(self.stopped(&failure.message)),
            Err(failure) => {
                self.not_told(carrying, &failure.message);
                Ok(())
            }
            Ok(()) => Ok(()),
        }
    }

    /// A telling that may mend, audited the first time its reason is heard
    /// on this Location's serve.
    fn not_told(&self, carrying: &mut Carrying<'_>, why: &str) {
        self.heard_once(
            carrying,
            why,
            "could not tell its far end, which sends it again",
        );
    }

    /// `why`, a failure that may mend, audited once for each reason it is
    /// heard for, `what` saying what the Location met and does.
    fn heard_once(&self, carrying: &mut Carrying<'_>, why: &str, what: &str) {
        if !carrying.first_heard(why) {
            return;
        }
        if let Some(audit) = &self.audit {
            told(
                audit.failed(
                    "receive",
                    &format!(
                        "{}: the Receive Location '{}' {what}: {why}",
                        carrying.node, self.configured.name
                    ),
                ),
                "a Receive Location's failure that may mend was not audited",
            );
        }
    }

    /// Every one of `arrivals` carried on `pool` and its far end told —
    /// in the order they came where `in_order` says so — each reported on
    /// `tell` once told. Each holds one of the node's carry places, from
    /// `places`, until it is told, and the bytes a carry holds from the
    /// node's byte budget while it carries — let go of before its turn to
    /// tell, so an arrival waiting to tell never holds back one carrying.
    fn carry_all<'env>(
        &'env self,
        pool: &Pool<'_, 'env>,
        runtime: &'env Runtime<'env>,
        pickup: &'env Pickup,
        (arrivals, mut places, in_order, checkpoint): (
            Vec<transport::Arrived>,
            Held<'env>,
            bool,
            Option<[u8; 32]>,
        ),
        tell: &mpsc::Sender<(Carried, transport::Result<()>)>,
    ) {
        let turn = Arc::new(Turn::default());
        for (place, mut arrived) in arrivals.into_iter().enumerate() {
            let ticket = in_order.then(|| Ticket {
                turn: Arc::clone(&turn),
                place,
                passed: false,
            });
            let tell = tell.clone();
            let held = places.split(1);
            // Charge the carrying thread's work outside I/O to Xmip.
            let spent = Spent::begin();
            pool.run(Box::new(move || {
                let _entered = spent.entered();
                let reserved = arrived.reserved_message;
                let record = arrived.source_record();
                let position = checkpoint.zip(arrived.take_position()).map(Box::new);
                let (received, acknowledgement) = received::received(arrived);
                let telling = Telling {
                    tell: Some(tell),
                    ticket,
                    acknowledgement: Some(acknowledgement),
                };
                // Never refused: the bytes carries hold answer to one carry
                // at least, and it goes alone where it is more than them all.
                let lane = runtime.budget.lane(self.gate.lane);
                let bytes = lane.received.hold(runtime.budget.carry());
                let carried = carry_reserved(
                    runtime, pickup, &self.gate, received, reserved, record, position,
                );
                drop(bytes);
                self.audit_refused(&carried);
                telling.told(carried);
                drop(held);
            }));
        }
    }

    fn stopped(&self, why: &str) -> String {
        format!(
            "the Receive Location '{}' stopped: {why}",
            self.configured.name
        )
    }
}
