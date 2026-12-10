//! A dynamic, bounded pool of threads (`runtime-model.md` section 3,
//! *Threads, pools and chunks*; ADR-0018, amendment 2026-10-01): never
//! below one thread, growing while work waits up to its most — the
//! bulkhead of ADR-0018 clause 11 — and shrinking back after a thread has
//! waited its idle time with nothing to do. Threads are started ahead of
//! need, never per piece of work: a thread is started only when work waits
//! and none is free.
//!
//! The threads are scoped (`std::thread::Scope`), so work borrows what
//! outlives the scope — the node's Runtime, its Pickup, a Location's gate —
//! and nothing is copied to hand it over. Dropping the pool lets its
//! threads finish the work queued and end; the scope joins them.
//!
//! **Its pressure is kept as it changes** (ADR-0076 clause 1): its threads
//! at work against its most, and the work queued for a thread with when
//! the oldest of it was handed over, in the [`Gauge`] it is made with,
//! under the lock it takes anyway, so its node reads them without one.

use std::collections::VecDeque;
use std::fmt;
use std::mem::DropGuard;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::Scope;
use std::time::Duration;

use xcore::lock::Locked;
use xcore::told::caught;
use xcore::wake::Wake;

use crate::pressure::Gauge;

/// How far a pool may grow, and how long a thread with nothing to do waits
/// before it ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The most threads at once; one at least.
    pub most: usize,
    /// How long a thread waits with nothing to do before it ends, while
    /// more than one is left.
    pub idle: Duration,
}

/// A Receive Location's pool's threads for each of the machine's hardware
/// threads, where the node's `[tuning] receive_threads_per_hardware_thread`
/// does not say: two, since a receive thread waits on the Ledger's sync as
/// well as working, so more threads than the machine runs at once still pay.
pub const RECEIVE_THREADS_PER_HARDWARE_THREAD: usize = 2;

/// How long a receive thread with nothing to do waits before it ends, where
/// the node's `[tuning] receive_idle` does not say: a minute — the
/// assistant's drafting, 2026-10-02, for the owner to overrule.
pub const RECEIVE_IDLE: Duration = Duration::from_mins(1);

impl Limits {
    /// An I/O-bound step's pool — a Receive Location's, the Send pool —
    /// calculated from the machine as the node starts (the owner,
    /// 2026-10-03: *make a calculation according to CPU cores/threads*):
    /// `threads_per_hardware_thread` for each of its [`hardware_threads`],
    /// each idle for `idle` before it ends — what the node's `[tuning]`
    /// says (`crate::tuning`).
    #[must_use]
    pub fn per_hardware_thread(threads_per_hardware_thread: usize, idle: Duration) -> Self {
        Self {
            most: threads_per_hardware_thread.saturating_mul(hardware_threads()),
            idle,
        }
    }
}

/// The threads the machine runs at once for this process — its cores, and
/// each core's simultaneous threads, within what the platform allots the
/// process — and one where the platform does not say.
#[must_use]
pub fn hardware_threads() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// One piece of work: it runs once, on whichever thread takes it.
pub type Work<'env> = Box<dyn FnOnce() + Send + 'env>;

struct State<'env> {
    /// Each piece with when it was handed over, unix nanoseconds.
    queued: VecDeque<(i64, Work<'env>)>,
    threads: usize,
    waiting: usize,
    closed: bool,
}

struct Shared<'env> {
    state: Mutex<State<'env>>,
    ready: Wake,
    idle: Duration,
    gauge: Arc<Gauge>,
}

impl<'env> Shared<'env> {
    fn lock(&self) -> MutexGuard<'_, State<'env>> {
        self.state.locked()
    }

    /// What `state` says of its pressure, told to its gauge.
    fn told(&self, state: &State<'_>) {
        let at_work = state.threads.saturating_sub(state.waiting);
        self.gauge.holds(at_work as u64);
        let oldest = state.queued.front().map(|(since, _)| *since);
        self.gauge.queued(state.queued.len(), oldest);
    }
}

/// A pool of threads in `scope`.
pub struct Pool<'scope, 'env> {
    scope: &'scope Scope<'scope, 'env>,
    shared: Arc<Shared<'env>>,
    most: usize,
}

impl<'scope, 'env> Pool<'scope, 'env> {
    /// A pool in `scope` within `limits`, its first thread started, its
    /// pressure kept in `gauge`.
    #[must_use]
    pub fn new(scope: &'scope Scope<'scope, 'env>, limits: Limits, gauge: &Arc<Gauge>) -> Self {
        gauge.bounds(limits.most.max(1) as u64);
        let pool = Self {
            scope,
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    queued: VecDeque::new(),
                    threads: 1,
                    waiting: 0,
                    closed: false,
                }),
                ready: Wake::new(),
                idle: limits.idle,
                gauge: Arc::clone(gauge),
            }),
            most: limits.most.max(1),
        };
        pool.start();
        pool
    }

    /// Run `work` on a thread of the pool: a free one, or one started for
    /// it while the pool is below its most; otherwise it waits its turn.
    ///
    /// A caller hands it no more than its most, each step admitting what it
    /// hands it — the receive's room in its Location's pool, the send
    /// step's and the Work Process step's admission (ADR-0066, amendment
    /// 2026-11-12) — so what waits here is bounded by the threads, never by
    /// a backlog: the queue itself does not refuse.
    pub fn run(&self, work: Work<'env>) {
        let handed = observe::now_unix_nanos();
        let mut state = self.shared.lock();
        state.queued.push_back((handed, work));
        let start = state.queued.len() > state.waiting && state.threads < self.most;
        if start {
            state.threads += 1;
        }
        self.shared.told(&state);
        drop(state);
        self.shared.ready.notify_one();
        if start {
            self.start();
        }
    }

    /// How many threads it has now.
    #[must_use]
    pub fn threads(&self) -> usize {
        self.shared.lock().threads
    }

    fn start(&self) {
        let shared = Arc::clone(&self.shared);
        self.scope.spawn(move || serve(&shared));
    }
}

impl fmt::Debug for Pool<'_, '_> {
    /// Its most and the threads it has now, without the work queued.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("most", &self.most)
            .field("threads", &self.threads())
            .finish_non_exhaustive()
    }
}

impl Drop for Pool<'_, '_> {
    fn drop(&mut self) {
        self.shared.lock().closed = true;
        self.shared.ready.notify_all();
    }
}

/// A thread of the pool: it takes work until the pool is closed and
/// drained, or until it has waited its idle time while another is left.
///
/// **A piece of work that panics ends that piece, not the thread**: the
/// thread takes the next, so a panic never strands what is queued; what
/// the piece owed is its own to tell on the way out (`receiving`'s
/// telling, the send step's `Sending`, the Work Process step's `Owning`),
/// and what the panic said is told and counted here (`xcore::told`).
///
/// **However the thread ends, it is counted out**, so the pool never
/// believes in a thread it no longer has and starts one when work waits: a
/// thread that returns counts itself out, and one that unwinds is counted
/// out by its guard. Until 2026-10-03 a thread that unwound stayed counted.
#[expect(
    clippy::significant_drop_tightening,
    reason = "the state is held but while a piece runs and while the thread waits, so what \
              it decides it decides under the lock, and a count and its gauge's reading of it \
              change together"
)]
fn serve(shared: &Shared<'_>) {
    let counted = DropGuard::new(shared, |shared| {
        let mut state = shared.lock();
        state.threads -= 1;
        shared.told(&state);
    });
    let mut state = shared.lock();
    loop {
        if let Some((_, work)) = state.queued.pop_front() {
            shared.told(&state);
            drop(state);
            caught(AssertUnwindSafe(work), "a piece of work on a pool's thread");
            state = shared.lock();
            continue;
        }
        if state.closed {
            break;
        }
        state.waiting += 1;
        shared.told(&state);
        let (waited, timed_out) = shared.ready.wait_timeout(&shared.state, state, shared.idle);
        state = waited;
        state.waiting -= 1;
        if timed_out && state.queued.is_empty() && state.threads > 1 {
            break;
        }
    }
    // Counted out under the lock that decided it may end, so two threads
    // idle at once never both see another left and leave none.
    let shared = DropGuard::dismiss(counted);
    state.threads -= 1;
    shared.told(&state);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    #[test]
    fn it_grows_while_work_waits_and_never_past_its_most() {
        let done = AtomicUsize::new(0);
        let together = Barrier::new(4);
        std::thread::scope(|scope| {
            let pool = Pool::new(
                scope,
                Limits {
                    most: 4,
                    idle: Duration::from_mins(1),
                },
                &Arc::default(),
            );
            for _ in 0..4 {
                pool.run(Box::new(|| {
                    // Four at once, or this never returns.
                    together.wait();
                    done.fetch_add(1, Ordering::Relaxed);
                }));
            }
            for _ in 0..8 {
                pool.run(Box::new(|| {
                    done.fetch_add(1, Ordering::Relaxed);
                }));
            }
            assert!(pool.threads() <= 4, "{}", pool.threads());
        });
        assert_eq!(done.load(Ordering::Relaxed), 12, "every piece ran");
    }

    #[test]
    fn its_gauge_says_its_threads_at_work_and_the_work_waiting_for_one() {
        let gauge = Arc::new(Gauge::default());
        let (began, go) = (Barrier::new(3), Barrier::new(3));
        std::thread::scope(|scope| {
            let limits = Limits {
                most: 2,
                idle: Duration::from_mins(1),
            };
            let pool = Pool::new(scope, limits, &gauge);
            for _ in 0..2 {
                pool.run(Box::new(|| {
                    began.wait();
                    go.wait();
                }));
            }
            pool.run(Box::new(|| {}));
            began.wait();
            let read = gauge.read(observe::now_unix_nanos());
            assert_eq!((read.held, read.most, read.waiting), (2, 2, 1));
            go.wait();
        });
        let read = gauge.read(observe::now_unix_nanos());
        assert_eq!((read.held, read.waiting), (0, 0), "every thread ended");
    }

    #[test]
    fn it_shrinks_to_one_after_its_idle_time() {
        let together = Barrier::new(3);
        std::thread::scope(|scope| {
            let pool = Pool::new(
                scope,
                Limits {
                    most: 3,
                    idle: Duration::from_millis(20),
                },
                &Arc::default(),
            );
            for _ in 0..3 {
                pool.run(Box::new(|| {
                    together.wait();
                }));
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while pool.threads() > 1 && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(pool.threads(), 1, "never below one, back to one");
        });
    }

    #[test]
    fn a_piece_that_panics_leaves_its_thread_taking_the_next() {
        let done = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let pool = Pool::new(
                scope,
                Limits {
                    most: 1,
                    idle: Duration::from_mins(1),
                },
                &Arc::default(),
            );
            pool.run(Box::new(|| panic!("a piece that panics")));
            pool.run(Box::new(|| {
                done.fetch_add(1, Ordering::Relaxed);
            }));
            let deadline = Instant::now() + Duration::from_secs(5);
            while done.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(pool.threads(), 1, "the thread is counted, and is there");
        });
        assert_eq!(done.load(Ordering::Relaxed), 1, "queued after it, ran");
    }
}
