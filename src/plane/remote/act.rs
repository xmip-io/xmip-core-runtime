//! An act asked through a node's operate listener, from the surface's side
//! (`plane::served` answers it on the node's): one action on each of the
//! objects of one type a node holds, in one call (ADR-0052, amendment
//! 2026-12-09), and what came of each.

use action::ActionId;
use serde_json::json;

use crate::plane::call::ACT;
use crate::plane::remote::{Remote, Unanswered};

/// What an act came to on the node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// Taken.
    Taken,
    /// Refused by the caller's role (ADR-0009).
    Denied,
    /// Refused by the node: no such node, thing or act now.
    Refused,
    /// No action Xmip declares.
    Invalid,
    /// Xmip Storage did not answer the node; nothing changed.
    Failed,
    /// Written to Xmip Storage, asked of the node that owns what it acts
    /// on, and not taken yet within the door's bound: that node takes it as
    /// soon as it runs (ADR-0014, amendment 2026-11-13).
    Asked,
    /// Sent, and the node lost before it said what came of it: it may have
    /// been done. Whoever asked checks the object before asking again.
    Uncertain,
}

impl Outcome {
    /// The outcome the node's word names: `taken`, `denied`, `invalid`,
    /// `failed`, `asked`, and refused for any other.
    #[must_use]
    pub fn of(word: &str) -> Self {
        match word {
            "taken" => Self::Taken,
            "denied" => Self::Denied,
            "invalid" => Self::Invalid,
            "failed" => Self::Failed,
            "asked" => Self::Asked,
            _ => Self::Refused,
        }
    }
}

impl Remote {
    /// `action` on each of `objects` — each its name and the state its
    /// asker found it in, empty for none — of the node at `node`, in one
    /// call (ADR-0052, amendment 2026-12-09), as the identity this side's
    /// certificate proves — or, for `caller` a handle this process holds a
    /// caller by (`plane::held`), as that caller, the node vouching for it
    /// (`relayed`); 0 for this side itself: what came of each, in their
    /// order, and the node's sentence. A call the node refuses whole, by
    /// role or for no action Xmip declares, says so of every object; so does
    /// a call sent and never answered, each [`Outcome::Uncertain`].
    ///
    /// # Errors
    ///
    /// Why the node was not asked: nothing was done.
    pub fn act(
        &self,
        caller: u64,
        node: &str,
        action: ActionId,
        objects: &[(&str, &str)],
    ) -> Result<Vec<(Outcome, String)>, String> {
        let asked: Vec<serde_json::Value> = objects
            .iter()
            .map(|(target, expected)| json!({ "target": target, "expected": expected }))
            .collect();
        let message = json!({ "node": node, "action": action.wire(), "objects": asked });
        let answer = match self.relayed(caller, ACT, &message) {
            Ok(answer) => answer,
            Err(Unanswered::Uncertain(why)) => {
                return Ok(vec![(Outcome::Uncertain, why); objects.len()]);
            }
            Err(unanswered) => return Err(unanswered.to_string()),
        };
        let one = |answer: &serde_json::Value| {
            (
                Outcome::of(answer["outcome"].as_str().unwrap_or_default()),
                answer["said"].as_str().unwrap_or_default().to_string(),
            )
        };
        Ok(match answer["results"].as_array() {
            Some(results) => results.iter().map(one).collect(),
            None => vec![one(&answer); objects.len()],
        })
    }
}
