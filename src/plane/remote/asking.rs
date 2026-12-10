//! One call on a surface's asking line, bounded by the surface's patience:
//! the held connection first, a fresh one where it was lost meanwhile, and
//! a node that took longer said so in one sentence
//! (`deadline::not_answered`). The line is held on what the surface shares
//! (`Shared::line`), so a call made without the surface — a caller let go,
//! told to the node (`remote::relayed`) — is bounded alike. How long a call
//! waited is counted on the surface's Clock (`Shared::ran_out`; ADR-0068,
//! amendment 2026-11-16).
use xcore::lock::Locked;

use crate::plane::call::REFUSED_CALL;
use crate::plane::deadline;
use crate::plane::line::Line;
use crate::plane::shared::Shared;

impl Shared {
    /// The call itself, for the caller the node's handle `caller` names
    /// where this side relays for one, waiting at most the surface's
    /// patience: its answer, or whether the node was lost and why — a node
    /// that took longer said so in one sentence (`deadline::not_answered`).
    pub(crate) fn called(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
    ) -> Result<serde_json::Value, (bool, String)> {
        let began = self.clock.monotonic_nanos();
        let patience = self.patience;
        self.deadline.arm(patience);
        let answered = self.calling(method, message, caller, began);
        let fired = self.deadline.disarm();
        answered.map_err(|(lost, why)| {
            if lost && self.ran_out(began, fired) {
                (true, deadline::not_answered(patience))
            } else {
                (lost, why)
            }
        })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the surface's one asking line, held for the whole call, a fresh one's opening too, so calls on it go one at a time"
    )]
    fn calling(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
        began: i128,
    ) -> Result<serde_json::Value, (bool, String)> {
        let patience = self.patience;
        let mut asking = self.line.locked();
        if let Some(line) = asking.as_mut() {
            match line.call(method, message, caller) {
                Ok(answer) => return Ok(answer),
                Err(why) if why.starts_with(REFUSED_CALL) => return Err((false, why)),
                // Silent for as long as a call waits: not tried again.
                Err(why) if self.ran_out(began, self.deadline.passed()) => {
                    *asking = None;
                    return Err((true, why));
                }
                // Lost since it last answered: a fresh connection is tried.
                Err(_) => *asking = None,
            }
        }
        let opened = Line::open(
            &self.reach,
            patience,
            patience,
            self.ended(),
            &self.asking,
            &self.clock,
        );
        let mut line = opened.map_err(|why| (true, why))?;
        match line.call(method, message, caller) {
            Ok(answer) => {
                *asking = Some(line);
                Ok(answer)
            }
            Err(why) if why.starts_with(REFUSED_CALL) => {
                *asking = Some(line);
                Err((false, why))
            }
            Err(why) => Err((true, why)),
        }
    }
}
