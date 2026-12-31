//! An operator's acts on a Journey that failed: Resume and Dismiss
//! (`runtime-model.md` section 13; ADR-0013, *Replay means*: a Failed
//! Journey is resumed from the last checkpoint before it stopped, which is
//! what Retry did, so the one act is Resume; ADR-0052, amendment
//! 2026-12-09). *Dismiss intentionally ends a Message's travel without
//! deleting its Journey's history* (ADR-0013, amendment 2026-08-26).
//!
//! **Each is one hand-on under a claim**, through Xmip Storage, so it is the
//! one writer of its Message's Journey while it acts and a repeat after a
//! lost answer writes nothing twice:
//!
//! - **Resume** writes the Journey Active again, its tries begun anew, and
//!   moves the Message to the end of its Send Port's queue, from where the Send pool
//!   takes it up as it takes up every Message; where it blocks a Sequential
//!   Send Port (`on_failure = "block"`) it keeps its place, so its sequence
//!   goes on in order from it.
//! - **Dismiss** writes it Dismissed — terminal, its history, its Message
//!   and its Stream kept — and lets go of its place, so on a Sequential
//!   Send Port the next of its order key goes.
//!
//! Either takes it out of its queue's index of failed Messages in the same
//! write (`HandOn::cleared`).
//!
//! An act is taken by a node that sends the Message's Send Port, the one
//! whose figures showed it failed: that node knows whether the Port blocks.
//! Who may act is the surface's to decide by role; the node applies what
//! reaches it and audits it with who acted.

use std::str::FromStr;

use action::{Act, JOURNEY};
use journey::{XmipJourneyStanding, XmipJourneyState};
use persist::storage::{HandOn, Hold};
use route::Subscriber;
use xcore::told::told;
use xcore::{IdGenerator, UuidV7Generator, XmipJourneyId};

use super::SendStep;
use crate::journey_act::{Acting, acted, claimed_by_another, dismissed, failed};
use crate::ledger::entered;

impl SendStep {
    /// Resume or dismiss the Message whose Journey is `journey`, by `who`,
    /// and say what came of it once it is written. Audited.
    ///
    /// # Errors
    /// REFUSED, in words, for an act a failed Message does not take, what
    /// names no Journey, one whose Message has not failed, and one this node does not send;
    /// FAILED where Xmip Storage did not answer or take it, and nothing
    /// changed.
    pub fn act(&self, journey: &str, act: Act, who: &str) -> Result<String, String> {
        let act = JOURNEY.takes(act)?;
        #[expect(
            clippy::map_err_ignore,
            reason = "the refusal says the text names no Journey, all the parse failure knows"
        )]
        let id = XmipJourneyId::from_str(journey)
            .map_err(|_| format!("REFUSED: '{journey}' names no Journey"))?;
        let acting = self.acting();
        let kept = acting.kept(act, id)?;
        if act == Act::Dismiss && kept.state() == XmipJourneyState::Dismissed {
            return Ok(format!(
                "The Message of the Journey {id} was dismissed already"
            ));
        }
        let (port, blocks) = self.taken_by(id, &kept)?;
        // Prepare outside the lease. The comparison under the claim below
        // rejects this work if another operator acted in the meantime.
        let queued = if act == Act::Resume && kept.sequences().iter().any(|s| s.skips) {
            self.rejoin(&port, &kept)
                .map_err(|why| acting.not_done(act, id, &why))?
        } else {
            Vec::new()
        };
        let token = UuidV7Generator.next_u128();
        let claim = match self.storage.claim(id, &self.node, token, self.lease) {
            Ok(Some(claim)) => claim,
            Ok(None) => return Err(claimed_by_another(id)),
            Err(error) => return Err(acting.not_done(act, id, &error.to_string())),
        };
        // What was read before the claim may be another writer's past: read
        // again under it, the one writer now, and act only on what it saw.
        if let Err(refused) = acting.unchanged(act, id, &kept) {
            told(
                self.storage.release(&claim),
                "the claim of an operator's act refused given back",
            );
            return Err(refused);
        }
        let to = Subscriber::SendPort(port);
        let queue = self.queue(&to);
        let port = to.name();
        let said = match act {
            Act::Resume => format!(
                "The Message of the Journey {id} resumed by {who}; sent again from {port}'s queue"
            ),
            _ => dismissed(id, who),
        };
        let resume = act == Act::Resume;
        let (after, result) = entered(&kept, acted(&kept, act, &said));
        let hand_on = HandOn {
            claim: claim.clone(),
            result,
            messages: Vec::new(),
            next: Vec::new(),
            // Dismissed, it lets go of its queue and of its places in its
            // Send Port's sequences, so the rest may pass; resumed, of
            // neither (`crate::sequence::let_go`).
            leaves: (!resume)
                .then_some(queue)
                .into_iter()
                .chain(crate::sequence::let_go(&after))
                .collect(),
            queued,
            requeued: if resume && !blocks {
                vec![queue]
            } else {
                Vec::new()
            },
            failed: None,
            cleared: vec![queue],
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        match self.storage.hand_on(hand_on) {
            Ok((true, _)) => {}
            Ok((false, _)) => {
                return Err(acting.not_done(act, id, "its claim lapsed before it was written"));
            }
            Err(error) => {
                told(
                    self.storage.release(&claim),
                    "the claim of an operator's act not written given back",
                );
                return Err(acting.not_done(act, id, &error.to_string()));
            }
        }
        self.acted_on(id, (port, queue));
        self.ask(queue);
        acting.audited((act, id), (who, ("send_port", port)), &said);
        Ok(said)
    }

    /// This step's [`Acting`].
    fn acting(&self) -> Acting<'_> {
        Acting {
            node: &self.node,
            storage: self.storage.as_ref(),
            audit: self.audit.as_ref(),
        }
    }

    /// The Send Port the Message of `kept` waits in, and whether a Message
    /// of it that failed blocks its sequence: refused, in words, where `kept` has not
    /// failed or this node does not send its Port.
    fn taken_by(
        &self,
        id: XmipJourneyId,
        kept: &XmipJourneyStanding,
    ) -> Result<(String, bool), String> {
        failed(id, kept)?;
        let Some(port) = kept.send_port.clone() else {
            return Err(format!(
                "REFUSED: the Message of the Journey {id} leads to no Send Port"
            ));
        };
        let Some(blocks) = self.lock().ports.get(&port).copied() else {
            return Err(format!(
                "REFUSED: {} sends no Send Port {port}; act on the node that sends it",
                self.node
            ));
        };
        Ok((port, blocks))
    }

    /// An operator's act on `journey`, of `port` and its queue `queue`,
    /// written: it is read again at its place, and the Port's window on its
    /// failed Messages read again, without it.
    fn acted_on(&self, journey: XmipJourneyId, (port, queue): (&str, u128)) {
        if let Some(passed) = self.lock().passed.get_mut(&queue) {
            passed.retain(|(passed, _)| *passed != journey);
        }
        self.read_failed((port, queue), true);
    }
}

/// The original key must still match. Never put a resumed Message in
/// another sequence just because the design has changed.
#[derive(Clone)]
pub(super) struct Skipping {
    points: Vec<crate::sequence::Point>,
    keys: route::Gathering,
}

impl Skipping {
    pub(super) fn of(runtime: &crate::message_path::Runtime<'_>, to: &Subscriber) -> Option<Self> {
        let points: Vec<_> = crate::sequence::points_of(runtime.sends, to)
            .into_iter()
            .filter(|point| point.on_failure == configure::OnFailure::Skip)
            .cloned()
            .collect();
        if points.is_empty() {
            return None;
        }
        let names: Vec<_> = crate::sequence::names(&points).collect();
        let keys = runtime.gathering.selecting(&names);
        Some(Self { points, keys })
    }
}

impl SendStep {
    fn rejoin(&self, port: &str, journey: &XmipJourneyStanding) -> Result<Vec<Hold>, String> {
        let changed = || format!("the skipped sequences of Send Port {port} have changed");
        let set = self
            .lock()
            .skipping
            .get(port)
            .cloned()
            .ok_or_else(changed)?;
        let promoted = if set.keys.properties().next().is_none() {
            route::Promoted::new()
        } else {
            let held = journey.message().message_id;
            let message = crate::ledger::read_message(&self.storage, held)?
                .ok_or("the Message to resume is missing")?;
            set.keys.promote(&message).map_err(|why| why.to_string())?
        };
        let member = journey.journey_id().value();
        let holds = set
            .points
            .iter()
            .map(|point| point.place(&self.cluster, member, (journey.into(), &promoted)))
            .collect::<Result<Vec<_>, _>>()?;
        let skipped = journey.sequences().iter().filter(|s| s.skips);
        if skipped
            .map(|s| s.queue)
            .ne(holds.iter().map(|hold| hold.queue))
        {
            return Err(changed());
        }
        Ok(holds)
    }
}
