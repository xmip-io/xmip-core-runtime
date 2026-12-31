//! An operator's act on a node running in this process, applied once: the
//! act its act watch took, asked at any node's door and written to Xmip
//! Storage (`crate::act_watch`; ADR-0014, amendment 2026-11-13).
//!
//! The action is its type's (`xmip-core-action`; ADR-0052, amendment
//! 2026-12-09), found by its typed identifier: only an act a node takes
//! ([`ActionKind::Act`]) is applied here, and every other kind is refused
//! in its own words. The object is checked first against what its asker
//! saw it as, and the act refused where it is no longer so, nothing done.
//!
//! The node is found by its scope among the nodes this process runs —
//! their pickups, send steps and Work Process steps as registered — and
//! the act is that node's: a pause or resume of a Subscription and a
//! Replay of a Message from its Dead Message Queue are its pickup's, a
//! Resume or Dismiss of a Journey its Work Process step's where the
//! Journey failed at a Work Process it runs (ADR-0066, amendment
//! 2026-11-25), else its send step's; a pause or resume of what takes work
//! — a node, a stage, a Receive Location, a Work Process or a Send Port,
//! each its own type (`action::HELD`) — its scope pause's, the one that
//! holds them all (ADR-0014, amendment 2026-12-09); each records itself in
//! the node's audit with who acted. A node of this process keeps no Event
//! subscription hub, so an act on an Event subscription is refused in
//! words.

use std::str::FromStr;
use std::sync::Arc;

use action::{Act, ActionKind, ObjectType, Order};
use action::{BREAKPOINT, DEBUGGER, EVENT_SUBSCRIPTION, HELD, JOURNEY, MESSAGE, SUBSCRIPTION};
use journey::XmipJourney;
use xcore::XmipJourneyId;

use crate::debugging::{Debugging, PAUSED, surface};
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
    let Some((of, action)) = order.action.declared() else {
        return Applied::Refused(format!(
            "REFUSED: the action {} is none Xmip declares",
            order.action.wire()
        ));
    };
    let Some(act) = action.act.filter(|_| action.kind == ActionKind::Act) else {
        return Applied::Refused(format!(
            "REFUSED: {} of {} is not taken at a node's door; it is {}: {}",
            action.name,
            of.called,
            action.kind.word(),
            action.says
        ));
    };
    if let Err(moved) = still(order, of) {
        return moved;
    }
    let node = order.node.as_str();
    let absent = || Applied::Refused(format!("REFUSED: no node at {node} runs in this process"));
    let target = order.target.as_str();
    match of.number {
        n if act == Act::Debug || n == DEBUGGER.number || n == BREAKPOINT.number => pickup(node)
            .map_or_else(absent, |pickup| {
                Applied::of(debugged(pickup.debugging(), act, (target, &order.who)))
            }),
        n if n == SUBSCRIPTION.number || n == MESSAGE.number => {
            pickup(node).map_or_else(absent, |pickup| {
                Applied::of(if act == Act::Replay {
                    pickup.replay(target, &order.who)
                } else {
                    pickup.act(target, act, &order.who)
                })
            })
        }
        n if n == JOURNEY.number => {
            // One paused at a breakpoint goes on from there, on any node.
            if act == Act::Resume
                && let Some(pickup) = pickup(node)
                && let Ok(id) = XmipJourneyId::from_str(target)
            {
                match pickup.debugging().holds(id.value()) {
                    Ok(true) => {
                        return Applied::of(pickup.debugging().resume(id.value(), &order.who));
                    }
                    Ok(false) => {}
                    Err(failed) => return Applied::Failed(failed),
                }
            }
            let working = WorkStep::registered()
                .into_iter()
                .find(|step| step.node() == node && step.holds(target));
            if let Some(step) = working {
                return Applied::of(step.act(target, act, &order.who));
            }
            SendStep::registered()
                .into_iter()
                .find(|step| step.node() == node)
                .map_or_else(absent, |step| {
                    Applied::of(step.act(target, act, &order.who))
                })
        }
        n if HELD.iter().any(|held| held.number == n) => ScopePause::registered()
            .into_iter()
            .find(|pause| pause.node() == node)
            .map_or_else(absent, |pause| {
                Applied::of(pause.act(of, target, act, &order.who))
            }),
        n if n == EVENT_SUBSCRIPTION.number => Applied::Refused(format!(
            "REFUSED: {node} keeps no Event subscription hub; the Event subscription '{target}' \
             is another process's"
        )),
        _ => Applied::Refused(format!("REFUSED: {} takes no act at {node}", of.called)),
    }
}

/// `act` on the debugger, on one of its breakpoints or the Debug of a
/// Subscription, by `who`.
fn debugged(
    debugging: &Debugging,
    act: Act,
    (target, who): (&str, &str),
) -> Result<String, String> {
    match act {
        Act::Activate | Act::Deactivate if !debugging.is_of(target) => {
            Err(format!("REFUSED: '{target}' is not this node's cluster"))
        }
        Act::Activate => debugging.activate(true, who),
        Act::Deactivate => debugging.activate(false, who),
        Act::Debug => debugging.debug(target, who),
        _ => debugging.remove(surface::identifier(target, "breakpoint")?, who),
    }
}

/// The pickup of the node at `node` in this process.
fn pickup(node: &str) -> Option<Arc<Pickup>> {
    Pickup::registered()
        .into_iter()
        .find(|pickup| pickup.node() == node)
}

/// Whether the object `order` names is still what its asker saw: refused
/// in words, nothing done, where it moved meanwhile. Nothing expected, or
/// nothing this node can say of it now, lets the act itself decide.
fn still(order: &Order, of: &ObjectType) -> Result<(), Applied> {
    if order.expected.is_empty() {
        return Ok(());
    }
    let now = match now(order, of) {
        Ok(Some(now)) => now,
        Ok(None) => return Ok(()),
        Err(failed) => return Err(Applied::Failed(failed)),
    };
    if now == order.expected {
        return Ok(());
    }
    Err(Applied::Refused(format!(
        "REFUSED: {} '{}' at {} is {now} now, not {} as it was found; nothing was done, look \
         again",
        of.called, order.target, order.node, order.expected
    )))
}

/// What the object `order` names is now, in its type's words, as the node
/// that owns it keeps it.
fn now(order: &Order, of: &ObjectType) -> Result<Option<String>, String> {
    let Some(pickup) = pickup(&order.node) else {
        return Ok(None);
    };
    let target = order.target.as_str();
    if of.number == SUBSCRIPTION.number {
        return Ok(pickup
            .standing_of(target)
            .map(|state| state.word().to_string()));
    }
    if of.number == MESSAGE.number {
        return Ok(pickup.journeys_of(target)?.map(str::to_string));
    }
    if of.number == JOURNEY.number {
        let Ok(id) = XmipJourneyId::from_str(target) else {
            return Ok(None);
        };
        if pickup.debugging().holds(id.value())? {
            return Ok(Some(PAUSED.to_string()));
        }
        return match pickup.storage().read_journey(id) {
            Ok(Some(record)) => Ok(XmipJourney::from_record(&record.body)
                .ok()
                .map(|journey| journey.state.word().to_string())),
            Ok(None) => Ok(None),
            Err(error) => Err(format!("FAILED: Xmip Storage did not answer: {error}")),
        };
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use action::ActionId;

    fn order(action: ActionId) -> Order {
        Order {
            node: crate::fixture::absent_node(),
            action,
            target: "t".to_string(),
            expected: String::new(),
            who: "CN=tester".to_string(),
        }
    }

    #[test]
    fn a_node_not_in_this_process_is_refused_in_words() {
        let held = HELD.iter().map(|of| of.actions[0].id);
        for action in [
            SUBSCRIPTION.actions[0].id,
            MESSAGE.actions[0].id,
            JOURNEY.actions[0].id,
        ]
        .into_iter()
        .chain(held)
        {
            let applied = apply(&order(action));
            let node = crate::fixture::absent_node();
            assert_eq!(
                applied,
                Applied::Refused(format!("REFUSED: no node at {node} runs in this process"))
            );
        }
    }

    #[test]
    fn an_event_subscription_is_another_processes() {
        let applied = apply(&order(EVENT_SUBSCRIPTION.actions[0].id));
        assert!(applied.said().contains("keeps no Event subscription hub"));
    }

    #[test]
    fn only_an_act_is_taken_at_a_door_and_every_other_kind_says_why() {
        for of in action::TYPES {
            for action in of.actions.iter().filter(|a| a.kind != ActionKind::Act) {
                let said = apply(&order(action.id)).said().to_string();
                assert!(said.contains("is not taken at a node's door"), "{said}");
                assert!(said.contains(action.kind.word()), "{said}");
            }
        }
        let none = apply(&order(ActionId::of(action::MODULE_TYPES, 1)));
        assert!(
            none.said().contains("is none Xmip declares"),
            "{}",
            none.said()
        );
    }
}
