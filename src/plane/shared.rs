//! What a surface over a node's operate listener shares between the
//! calls made on it and its follow: how it reaches the node and how long a
//! call waits on it, what the follow has told, whether it is ending, and
//! what ends a read either of its lines waits in.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use net::reads::Cuts;
use xcore::Clock;
use xcore::clock::between;
use xcore::lock::Locked;
use xcore::wake::{Revision, Wake};

use crate::plane::deadline::Deadline;
use crate::plane::line::{Line, Reach};
use crate::plane::local::Cancel;
use crate::plane::remote::{Follows, State};

pub(crate) struct Shared {
    /// What the node is called in what a surface says: its operate
    /// address, or its local endpoint's path.
    pub(crate) address: String,
    pub(crate) reach: Reach,
    /// How long a connect, a handshake or an answer to a call waits.
    pub(crate) patience: Duration,
    /// The deadline of a call on a line that keeps no time itself.
    pub(crate) deadline: Deadline,
    /// The deadline of the follow's try — its connect, its handshake and
    /// the node's first answer — on a line that keeps no time itself: the
    /// same wait every call on the surface has.
    pub(crate) trying: Deadline,
    pub(crate) retry: Vec<Duration>,
    pub(crate) state: Mutex<State>,
    pub(crate) told: Wake,
    /// The waits of their own a follower is told on ([`Remote::waking`]).
    ///
    /// [`Remote::waking`]: crate::plane::Remote::waking
    pub(crate) waking: Mutex<Vec<std::sync::Weak<Revision>>>,
    pub(crate) ending: AtomicBool,
    /// In a connect, which nothing cuts short: set before the end is looked
    /// at, as the end is set before this is.
    pub(crate) connecting: AtomicBool,
    /// What ends both lines' reads as the surface ends.
    pub(crate) cuts: Cuts,
    /// What ends a read the follow's line, or the asking line, waits in
    /// past its deadline, on a pipe, which keeps no time itself.
    pub(crate) following: Mutex<Option<Cancel>>,
    /// Which publication the follow asks the node for, named by the first
    /// wait that names one (`remote::cluster`); the node's own until then.
    pub(crate) follows: std::sync::OnceLock<Follows>,
    pub(crate) asking: Mutex<Option<Cancel>>,
    /// The asking line itself, held between calls: on what is shared, so
    /// a caller a host lets go is told to the node on it (`remote::relayed`)
    /// without the surface.
    pub(crate) line: Mutex<Option<Line>>,
    /// What the surface tells time by, the Clock it was opened with: how
    /// long a try waited ([`Shared::ran_out`]), a line's silence, HTTP/2's
    /// frames in a span and a nonce's freshness are counted on its
    /// monotonic reading (ADR-0068, amendments 2026-11-15 and 2026-11-16).
    pub(crate) clock: Arc<dyn Clock>,
    /// The node's nonces kept to bind a browser's handshake to
    /// (`remote::fresh`).
    #[cfg(feature = "node")]
    pub(crate) fresh: Mutex<crate::plane::remote::fresh::Pool>,
}

impl Shared {
    /// Tell every follower `change`.
    pub(crate) fn tell(&self, change: impl FnOnce(&mut State)) {
        let mut state = self.state.locked();
        change(&mut state);
        state.told += 1;
        drop(state);
        self.woken();
    }

    /// Wake every wait on what the follow tells, so each looks again.
    pub(crate) fn woken(&self) {
        self.told.notify_all();
        self.waking.locked().retain(|waiting| {
            let waiting = waiting.upgrade();
            if let Some(waiting) = &waiting {
                waiting.wake();
            }
            waiting.is_some()
        });
    }

    pub(crate) fn ending(&self) -> bool {
        self.ending.load(Ordering::SeqCst)
    }

    /// Whether a try begun at `began`, a reading of the surface's Clock, ran
    /// out: its deadline `fired`, or the surface's patience passed on that
    /// Clock since — a call, or the follow's connect, handshake and first
    /// answer, said in the one sentence `deadline::not_answered` says.
    pub(crate) fn ran_out(&self, began: i128, fired: bool) -> bool {
        fired || between(began, self.clock.monotonic_nanos()) >= self.patience
    }

    /// Which publication the follow asks for now.
    pub(crate) fn follows(&self) -> Follows {
        self.follows.get().copied().unwrap_or_default()
    }

    /// Cancel a read the asking line waits in.
    pub(crate) fn cancel_asking(&self) {
        if let Some(cancel) = &*self.asking.locked() {
            cancel.cancel();
        }
    }

    /// Cancel a read the follow's line waits in.
    pub(crate) fn cancel_following(&self) {
        if let Some(cancel) = &*self.following.locked() {
            cancel.cancel();
        }
    }
}
