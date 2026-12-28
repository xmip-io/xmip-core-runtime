//! A surface's waits on its node: told when the follow has told more, never
//! asking again and again, and — for a gatherer following the surface beside
//! its other callers (`plane::gather`) — ended by what stops the one
//! waiting, woken without ending the surface.

use std::sync::Arc;
use std::time::Duration;

use xcore::lock::Locked;
use xcore::wake::Revision;

use super::{Remote, State};

impl Remote {
    /// The state once a follower has been told more than `seen` times, or
    /// after `within`: the follow starts with the first wait and runs while
    /// this lives.
    #[must_use]
    pub fn wait(&self, seen: u64, within: Duration) -> State {
        self.wait_unless(seen, within, &|| false)
    }

    /// The same, or as soon as `stopped` says the one waiting stops, woken
    /// by [`Remote::wake`].
    pub(crate) fn wait_unless(
        &self,
        seen: u64,
        within: Duration,
        stopped: &dyn Fn() -> bool,
    ) -> State {
        self.followed();
        let state = self.shared.state.locked();
        self.shared
            .told
            .wait_timeout_while(&self.shared.state, state, within, |state| {
                state.told <= seen && !self.shared.ending() && !stopped()
            })
            .0
            .clone()
    }

    /// Wake `waiting` too each time the follow tells and as the surface
    /// ends, for as long as it lives: a follower that waits on a stop of
    /// its own waits on that one thing, and a raise of it ends the wait at
    /// once.
    pub fn waking(&self, waiting: &Arc<Revision>) {
        self.shared.waking.locked().push(Arc::downgrade(waiting));
    }

    /// Whether the surface was ended ([`Remote::end`]).
    #[must_use]
    pub fn ended(&self) -> bool {
        self.shared.ending()
    }

    /// Wake every wait, so it looks at what stops it, with nothing told and
    /// the surface not ended.
    pub(crate) fn wake(&self) {
        let _state = self.shared.state.locked();
        self.shared.told.notify_all();
    }
}
