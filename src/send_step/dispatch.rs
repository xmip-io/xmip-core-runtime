//! The send step's dispatching: what is handed to it, and what a scan of
//! its queues finds — a queue read again when its earliest retry is due,
//! and the moment another node puts a Message in it, or moves what a
//! Message it passed over waits on — each sent on the Send pool
//! (`super::sent`); each pass settled; and the claims of work in flight
//! renewed.

use std::thread::Scope;

use persist::storage::Watched;
use route::Subscriber;
use xcore::clock::{between, nanos};
use xcore::told::told;

use super::figures::at;
use super::pass::{Ended, blocks};
use super::scan::{Ready, scan};
use super::sent::{run, sent, take};
use super::{Departure, SendStep, Settled};
use crate::message_path::Runtime;
use crate::pool::Pool;
use crate::queue_watch::Woken;
use crate::sequence::TakenUp;

/// The send step of `runtime` dispatching on its Send pool in `scope`,
/// until it is closed and what was handed to it is sent; `settled` is told
/// how each pass ended. Every queue this node sends is read as it starts,
/// for no more than the pool can take; one read when the pool had no room
/// is read again as soon as a place frees, and one whose earliest retry is
/// due as soon as it is. The claims of work in flight are
/// renewed on a thread of their own, so no scan of a backlog, however
/// long, holds a renewal back.
pub fn dispatch<'scope, 'env>(
    scope: &'scope Scope<'scope, 'env>,
    runtime: &'env Runtime<'env>,
    settled: Settled<'env>,
) {
    let step = runtime.send;
    // The claims of what it sends renewed first: a Publication claims as
    // soon as the node receives, whatever this thread does meanwhile.
    scope.spawn(move || step.renewing());
    let gauge = runtime.budget.pools.gauge("send-pool");
    let pool = Pool::new(scope, step.pool(), &gauge);
    let served: Vec<(Subscriber, u128)> = runtime
        .sends
        .served()
        .into_iter()
        .map(|to| {
            let queue = step.queue(&to);
            (to, queue)
        })
        .collect();
    let skipping = served
        .iter()
        .filter_map(|(to, _)| {
            super::message_act::Skipping::of(runtime, to).map(|set| (to.name().to_string(), set))
        })
        .collect();
    step.lock().skipping = skipping;
    step.lock().ports = served
        .iter()
        .map(|(to, _)| (to.name().to_string(), blocks(runtime, to)))
        .collect();
    // Each queue another node puts a Message in, read at once from what is
    // due in it as the wake brought it; the scan of them all stays, at its
    // interval, the bound on one wait.
    let queues: Vec<u128> = served.iter().map(|(_, queue)| *queue).collect();
    scope.spawn(move || {
        let woken = |queue, woken| step.woken(queue, woken);
        step.watch.run(
            step.storage.as_ref(),
            (&queues, step.scan),
            step.clock.as_ref(),
            &woken,
        );
    });
    let mut next_scan = step.clock.monotonic_nanos();
    loop {
        let (closed, handed, (asked, mut woken), hand) = step.next(next_scan);
        for departure in handed {
            run(&pool, runtime, settled, departure);
        }
        if closed {
            return;
        }
        let now = step.clock.monotonic_nanos();
        let all = next_scan <= now;
        if all {
            // The bound on a wake that never came: every head read again,
            // what waits behind one read again with the rest, every queue
            // from its start.
            step.every();
        }
        for (to, queue) in &served {
            let failed = all || asked.contains(queue);
            let wake = woken
                .iter()
                .position(|(kept, _)| kept == queue)
                .map(|at| woken.swap_remove(at).1);
            // Read where asked or woken; handed over from its heads where
            // one moved (`crate::sequence::Heads`).
            let read = failed || wake.is_some();
            if !(read || hand && step.hands(*queue)) {
                continue;
            }
            // Its failed Messages as Xmip Storage counts them, room or none;
            // not where only a write that put a Message in it woke it, which
            // fails none: an operator's Resume on another node, which clears
            // one, is read at the next scan, as before 2026-11-12.
            if failed {
                step.read_failed((to.name(), *queue), false);
            }
            // Paused by an operator: nothing new claimed; read again the
            // moment it is resumed (`crate::scope_pause`).
            if step.held(to) {
                continue;
            }
            // No room: read again the moment a place frees, not at the
            // next scan.
            if step.room(runtime.sends.lane(to)) == 0 {
                step.starve(*queue, None);
                continue;
            }
            // Read wholly, it reads what is due itself, not as a wake left it.
            let wake = wake.filter(|_| !failed).map(|wake| (wake, now));
            scan(
                runtime,
                to,
                *queue,
                wake,
                (read, all),
                &|ready| match ready {
                    Ready::Unclaimed(unclaimed) => take(&pool, runtime, settled, *unclaimed),
                    Ready::Claimed(departure) => {
                        pool.run(Box::new(move || sent(runtime, settled, *departure)));
                    }
                },
            );
        }
        if all {
            next_scan = now.saturating_add(nanos(step.scan));
            step.lock().scans += 1;
        }
    }
}

/// Which queues to read: each wholly, and each another node's write woke,
/// with what the wake brought.
pub(super) type ToRead = (Vec<u128>, Vec<(u128, Woken)>);

impl SendStep {
    /// Wait for something to do — handed, asked, woken, a head it keeps
    /// Messages behind moved, a queue's retry due, closed — or `until`, a
    /// reading of its Clock: whether the step is closed, what was handed,
    /// which queues are to be read ([`ToRead`]), a queue whose retry is due
    /// among those read wholly, and whether a head moved.
    #[expect(
        clippy::iter_over_hash_type,
        reason = "a queue whose retry is due is only asked whether it is among them, never in \
                  what order"
    )]
    pub(super) fn next(&self, until: i128) -> (bool, Vec<Departure>, ToRead, bool) {
        let mut state = self.lock();
        loop {
            let now = self.clock.monotonic_nanos();
            let wakes = state.wakes_at(until);
            let ready = state.closed
                || state.hand
                || !state.handed.is_empty()
                || !state.asked.is_empty()
                || !state.woken.is_empty()
                || wakes <= now;
            if ready {
                break;
            }
            state = self
                .wake
                .wait_timeout(&self.state, state, between(now, wakes))
                .0;
        }
        let now = self.clock.monotonic_nanos();
        let hand = std::mem::take(&mut state.hand);
        let handed = state.handed.drain(..).collect();
        let mut asked = std::mem::take(&mut state.asked);
        for (queue, due) in &mut state.due {
            if due.at.is_some_and(|at| at <= now) {
                due.at = None;
                if !asked.contains(queue) {
                    asked.push(*queue);
                }
            }
        }
        let woken = std::mem::take(&mut state.woken);
        state.took_pages(&woken);
        (state.closed, handed, (asked, woken), hand)
    }

    /// How `departure`'s pass ended, settled: counted, or let go of — a
    /// retry's due time noted for its queue, a failure's Port's window read
    /// again — and only then told, so whoever is told reads figures that
    /// already hold it. Nothing it settles stays owned: a Message waiting
    /// for a retry holds no claim and no place. What waited beside it is
    /// the caller's to pass on now (`super::beside`).
    pub(super) fn settle(
        &self,
        settled: Settled<'_>,
        departure: &Departure,
        ended: &Ended,
    ) -> Option<Departure> {
        let id = departure.work.journey.journey_id();
        // Before its claim is given back: what it is sent under, waited on.
        departure.settled();
        // Its pass ended, its hand-on answered where it wrote one: no longer
        // ahead here.
        let next = if matches!(ended, Ended::Behind) {
            None
        } else {
            self.passed_on(departure)
        };
        let queue = departure.queue;
        // How the step's heads end it, where they took it up: gone, but
        // where it is behind its own Stream's head after all — kept again,
        // waiting on it (`crate::sequence::Heads`).
        let mut how = TakenUp::Gone;
        // Its queue read again from it once it is let go of — `whole`, from
        // the start where no read met it — or, where none did and its own
        // Stream's head is what it waits on, on from where its reads went,
        // which is before it.
        let (mut again, mut whole) = (false, false);
        let mut state = self.lock();
        match ended {
            Ended::Waiting { after, .. } => {
                // Its backoff from now, once Xmip Storage took its hand-on:
                // never before Xmip Storage's own due time, and kept across
                // a read of its queue under way, which may have passed its
                // place before the hand-on landed; and how many wait read
                // after it, so it is counted once.
                let began = self.clock.monotonic_nanos();
                let deadline = began.saturating_add(nanos(*after));
                at(&mut state.retry_waits, departure.to.name(), |waits| {
                    waits.note(began, deadline);
                });
                drop(state);
                self.noted((departure.to.name(), departure.queue), deadline);
                state = self.lock();
            }
            Ended::Behind => {
                drop(state);
                told(
                    self.given_back(departure),
                    "the claim of a Message found behind given back",
                );
                // What it waits behind, its head as read now: where it
                // heads every sequence it holds a place in now — one that
                // only waits for its places among them — its queue is read
                // at once, so the scan takes it in order; else each head is
                // waited on, and its queue read the moment any node moves
                // one (open problem 46, 2026-11-12: until then a head
                // another node moved was found at the next scan).
                let behind =
                    crate::sequence::behind(self.storage.as_ref(), &departure.work.journey);
                // Behind the head of a sequence its own Stream holds a place
                // in: kept by the step's heads, who heads it read and waited
                // on — again where they took it up, else as the read of its
                // queue below meets it (`crate::sequence::Heads`).
                let streamed: Vec<(u128, u128)> =
                    crate::sequence::streamed(departure.work.journey.received()).collect();
                let own = behind.as_ref().is_ok_and(|waits| {
                    waits.iter().any(|wait| match wait.watched {
                        Watched::Head(sequence) => {
                            streamed.iter().any(|(held, _)| *held == sequence)
                        }
                        _ => false,
                    })
                });
                state = self.lock();
                let kept = state
                    .owned
                    .get(&id)
                    .is_some_and(|owned| owned.kept.is_some());
                drop(state);
                // Else known to wait, so no read of its queue claims it again
                // before one of them moves (`super::behind`); owned here
                // until it is let go of below, so no read takes it meanwhile.
                if !own
                    && let Ok(waits) = &behind
                    && !waits.is_empty()
                {
                    let heads = waits.iter().map(|wait| wait.watched).collect();
                    self.lock().behind.waits(id, queue, heads);
                    self.watch.wait_on(waits, queue);
                }
                // Its queue read again from it once it is let go of, below,
                // under the same lock: a read begun while it was still owned
                // here — one a head's move or what it heads now asked for —
                // passed it over, and nothing else would ask (found
                // 2026-11-15, the ledger suite run four copies at once).
                state = self.lock();
                if own && kept {
                    how = TakenUp::Back;
                } else {
                    again = behind.is_ok();
                    whole = !own;
                }
            }
            Ended::Untried => {
                drop(state);
                told(
                    self.given_back(departure),
                    "the claim of a Message not tried given back",
                );
                state = self.lock();
                (again, whole) = (true, true);
            }
            Ended::Completed(_) => {
                let port = departure.to.name();
                at(&mut state.figures, port, |figures| {
                    figures.sent += 1;
                    figures.sent_bytes = figures
                        .sent_bytes
                        .saturating_add(departure.work.payload_bytes());
                });
                let arrived = departure.arrived_after(self.clock.unix_timestamp_nanos());
                at(&mut state.timed, port, |timed| {
                    timed.sent(departure.steps.clone(), departure.handed);
                    if let Some(took) = arrived {
                        timed.arrived(took);
                    }
                });
            }
            Ended::Failed { reason, .. } => {
                at(&mut state.figures, departure.to.name(), |figures| {
                    figures.failed += 1;
                    figures.last_failure = Some((id.to_string(), reason.clone()));
                });
                // Audited with the state let go of: every hand-on, claim
                // and renewal takes it. Still owned here, so none takes the
                // Message up meanwhile.
                drop(state);
                self.failed(&format!(
                    "the Message of the Journey {id} to {}: {reason}",
                    departure.to
                ));
                state = self.lock();
            }
            Ended::Lost(_) => {
                drop(state);
                self.lost(departure, "its claim was another's at its hand-on");
                settled(departure, ended);
                return next;
            }
            Ended::Unwritten(why) => {
                drop(state);
                self.failed(why);
                state = self.lock();
            }
        }
        let owned = state.let_go((id, queue), self.letting_go(), again);
        if again {
            // From its place, where a read met it; where none did — one
            // claimed as its Publication was written — no read passed it.
            match owned.as_ref().and_then(|owned| owned.at) {
                Some(at) => state.lower(queue, at),
                None if whole => {
                    state.whole.insert(queue);
                }
                None => {}
            }
            if !state.asked.contains(&queue) {
                state.asked.push(queue);
            }
        }
        state.freed();
        drop(state);
        self.let_go_kept(queue, owned.as_ref(), how);
        if matches!(ended, Ended::Failed { .. }) {
            self.read_failed((departure.to.name(), departure.queue), false);
        }
        settled(departure, ended);
        self.wake.notify_all();
        next
    }

    /// `departure`'s claim given back, asked while it is surely this node's
    /// (`super::asking`): whether it was still its to give.
    fn given_back(&self, departure: &Departure) -> Result<bool, persist::PersistError> {
        let id = departure.work.journey.journey_id();
        self.answered(|| self.holds(id), || self.storage.release(&departure.claim))
    }

    /// `problem` audited, written before it returns: asked holding no lock.
    pub(super) fn failed(&self, problem: &str) {
        if let Some(audit) = &self.audit {
            told(
                audit.failed("send", &format!("{}: {problem}", self.node)),
                "a send's failure was not audited",
            );
        }
    }
}
