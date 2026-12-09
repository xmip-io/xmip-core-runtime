//! A Send Port an operator paused, as the send step keeps to it
//! (`crate::scope_pause`; ADR-0014, amendment 2026-12-09): held, it claims
//! nothing new, what is bound for it waiting durable and unclaimed in its
//! queue in the Ledger; resumed, every queue it sends is read at once.

use std::sync::Arc;

use node::Stage;
use route::Subscriber;

use super::SendStep;
use crate::scope_pause::ScopePause;

impl SendStep {
    /// Whether what is bound for `to` is held: its Send Port, or a scope
    /// above it on this node, is paused.
    pub(crate) fn held(&self, to: &Subscriber) -> bool {
        self.pause
            .get()
            .is_some_and(|pause| pause.holds_work(&self.node, Stage::Send, to.name()))
    }

    /// The node's scope pause, once the node handed it over: what its
    /// Receive Locations keep to as well (`crate::receiving`).
    #[must_use]
    pub fn pause(&self) -> Option<&ScopePause> {
        self.pause.get().map(Arc::as_ref)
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

    /// A scope on its node resumed: every queue it sends read now.
    pub(crate) fn resumed(&self) {
        for port in self.ports() {
            self.ask(self.queue(&Subscriber::SendPort(port)));
        }
    }
}
