//! An operator's act on a node running in this process, applied once: the
//! act its act watch took, asked at any node's door and written to Xmip
//! Storage (`crate::act_watch`; ADR-0014, amendment 2026-11-13).
//!
//! The node is found by its scope among the nodes this process runs —
//! their pickups, send steps and Work Process steps as registered — and
//! the act is that node's: a pause or resume of a Subscription and a
//! Replay from its Dead Message Queue are its pickup's, a Retry or Dismiss
//! of a Message its Work Process step's where the Message failed at a Work
//! Process it runs (ADR-0066, amendment 2026-11-25), else its send step's;
//! a pause or resume of a scope its scope pause's (ADR-0014, amendment
//! 2026-12-09); each records itself in the node's audit with who acted.
//! A node of this process keeps no Event subscription hub, so an act on
//! an Event subscription is refused in words.

use observe::{Act, Noun, Order};

use crate::pickup::Pickup;
use crate::scope_pause::ScopePause;
use crate::send_step::SendStep;
use crate::work_step::WorkStep;

/// What came of an act, with the sentence that says so.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Applied {
    /// Taken.
    Taken(String),
    /// Refused, opening REFUSED: no such node here, nothing of that name,
    /// or an act the thing does not take now.
    Refused(String),
    /// Not tried, opening FAILED: Xmip Storage did not answer and nothing
    /// changed.
    Failed(String),
}

impl Applied {
    /// The sentence, whatever came of it.
    #[must_use]
    pub fn said(&self) -> &str {
        match self {
            Self::Taken(said) | Self::Refused(said) | Self::Failed(said) => said,
        }
    }

    /// What an act's own answer says: FAILED for a failure, a refusal
    /// otherwise.
    fn of(answer: Result<String, String>) -> Self {
        match answer {
            Ok(said) => Self::Taken(said),
            Err(said) if said.starts_with("FAILED") => Self::Failed(said),
            Err(said) => Self::Refused(said),
        }
    }
}

/// Apply `order` to the node of this process it names, by its `who`.
#[must_use]
pub fn apply(order: &Order) -> Applied {
    let node = order.node.as_str();
    let absent = || Applied::Refused(format!("REFUSED: no node at {node} runs in this process"));
    match order.noun {
        Noun::Subscription | Noun::DeadMessage => {
            let Some(pickup) = Pickup::registered()
                .into_iter()
                .find(|pickup| pickup.node() == node)
            else {
                return absent();
            };
            Applied::of(if order.act == Act::Replay {
                pickup.replay(&order.target, &order.who)
            } else {
                pickup.act(&order.target, order.act, &order.who)
            })
        }
        Noun::Message => {
            let working = WorkStep::registered()
                .into_iter()
                .find(|step| step.node() == node && step.holds(&order.target));
            if let Some(step) = working {
                return Applied::of(step.act(&order.target, order.act, &order.who));
            }
            SendStep::registered()
                .into_iter()
                .find(|step| step.node() == node)
                .map_or_else(absent, |step| {
                    Applied::of(step.act(&order.target, order.act, &order.who))
                })
        }
        Noun::Scope => ScopePause::registered()
            .into_iter()
            .find(|pause| pause.node() == node)
            .map_or_else(absent, |pause| {
                Applied::of(pause.act(&order.target, order.act, &order.who))
            }),
        Noun::EventSubscription => Applied::Refused(format!(
            "REFUSED: {node} keeps no Event subscription hub; the Event subscription '{}' is \
             another process's",
            order.target
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(noun: Noun, act: Act) -> Order {
        Order {
            node: crate::fixture::absent_node(),
            noun,
            target: "t".to_string(),
            act,
            who: "CN=tester".to_string(),
        }
    }

    #[test]
    fn a_node_not_in_this_process_is_refused_in_words() {
        for (noun, act) in [
            (Noun::Subscription, Act::Pause),
            (Noun::DeadMessage, Act::Replay),
            (Noun::Message, Act::Retry),
            (Noun::Scope, Act::Pause),
        ] {
            let applied = apply(&order(noun, act));
            let node = crate::fixture::absent_node();
            assert_eq!(
                applied,
                Applied::Refused(format!("REFUSED: no node at {node} runs in this process"))
            );
        }
    }

    #[test]
    fn an_event_subscription_is_another_processes() {
        let applied = apply(&order(Noun::EventSubscription, Act::Pause));
        assert!(applied.said().contains("keeps no Event subscription hub"));
    }
}
