//! A Work Process an operator paused, as the Work Process step keeps to it
//! (`crate::scope_pause`; ADR-0014, amendment 2026-12-09): held, it takes
//! no turn, its Messages waiting in its queue in the Ledger; resumed, every
//! queue it runs is read at once.

use std::sync::Arc;

use node::artifact::ArtifactKind;

use super::WorkStep;
use crate::scope_pause::ScopePause;

impl WorkStep {
    /// Whether the Work Process at `at` is held: it, a scope above it on
    /// this node or the process stage whole is paused, its scope
    /// `<node>/WorkProcess/<name>` (ADR-0027, amendment 2026-12-09).
    pub(super) fn paused_at(&self, at: usize) -> bool {
        let process = &self.running[at].name;
        self.pause
            .get()
            .is_some_and(|pause| pause.holds_work(&self.node, ArtifactKind::WorkProcess, process))
    }

    /// The node's scope pause, kept to from now on
    /// ([`ScopePause::links`]).
    pub(crate) fn paused_by(&self, pause: Arc<ScopePause>) {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "the node hands its pause over once, as it starts: a second keeps the first"
        )]
        let _ = self.pause.set(pause);
    }

    /// A scope on its node resumed: every queue it runs read now.
    pub(crate) fn resumed(&self) {
        for running in &self.running {
            self.ask(running.queue);
        }
    }
}
