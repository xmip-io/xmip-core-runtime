//! What an operator asks through the operate listener once the caller's
//! role has admitted it: an act on one or more objects of one type, a
//! secret set, and the gate's record of each, taken or refused (ADR-0009,
//! amendment 2026-11-07; ADR-0052, amendment 2026-12-09).

use std::collections::BTreeMap;

use action::{ActionId, Order};
use net::http::Response;
use serde_json::{Value, json};
use xcore::told::told;
use xcore::{ExecutionPhase, Severity};

use super::AUDIT_ACTION;
use crate::act_watch::Asker;
use crate::applied::Applied;
use crate::plane::call;
use crate::plane::listener::Serve;
use crate::plane::role::Role;

/// An act on one or more objects of one type, its caller admitted by role
/// already: its action found by its typed identifier (`xmip-core-action`;
/// ADR-0052, amendment 2026-12-09), each object recorded and asked through
/// the node's door of the node it names (`act_watch::Door`) in the one
/// call, and what came of each — `taken`, `refused` by the node or the
/// door, `failed`, or `asked` where its node did not take it within the
/// door's bound; `invalid` for no action Xmip declares.
pub(super) fn acted(serve: &Serve, asker: Asker<'_>, message: &Value) -> Response {
    let node = message["node"].as_str().unwrap_or_default();
    let wire = message["action"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok());
    let Some((action, of, declared)) = wire
        .map(ActionId::from_wire)
        .and_then(|id| id.declared().map(|(of, declared)| (id, of, declared)))
    else {
        return outcome("invalid", "REFUSED: no action Xmip declares");
    };
    let objects = message["objects"].as_array().map_or(&[][..], Vec::as_slice);
    let orders: Vec<Order> = objects
        .iter()
        .map(|object| {
            let text = |key: &str| object[key].as_str().unwrap_or_default().to_string();
            Order {
                node: node.to_string(),
                action,
                target: text("target"),
                expected: text("expected"),
                who: asker.who.to_string(),
            }
        })
        .collect();
    for order in &orders {
        let thing = format!("{} '{}' at {node}", of.called, order.target);
        record(serve, asker, &declared.word(), &thing, None);
    }
    let results: Vec<Value> = serve
        .door()
        .ask(&orders, asker)
        .into_iter()
        .zip(&orders)
        .map(|((decided, said), order)| {
            json!({ "target": order.target, "outcome": decided.word(), "said": said })
        })
        .collect();
    call::answer(&json!({ "results": results }))
}

/// A secret set, its caller admitted by role already as for any act:
/// audited with its name and never its value, and written through the
/// node.
pub(super) fn secret_set(serve: &Serve, asker: Asker<'_>, message: &Value) -> Response {
    let text = |key: &str| message[key].as_str().unwrap_or_default();
    let (node, name) = (text("node"), text("name"));
    let thing = format!("the secret '{name}' at {node}");
    record(serve, asker, "set", &thing, None);
    match crate::secret::set(node, (name, text("kind"), text("value")), asker.who) {
        Applied::Taken(said) => outcome("taken", &said),
        Applied::Refused(said) => outcome("refused", &said),
        Applied::Failed(said) => outcome("failed", &said),
    }
}

/// An act's one answer: the word for what came of it and its sentence.
pub(super) fn outcome(word: &str, said: &str) -> Response {
    call::answer(&json!({ "outcome": word, "said": said }))
}

/// The gate's record, as `GatedOperator` writes it: who, the act, its
/// target and the role granted the caller, `none` where none is, taken or
/// refused — and, for a caller a relay called for, the relay it came
/// through (`through`).
pub(super) fn record(
    serve: &Serve,
    asker: Asker<'_>,
    act: &str,
    target: &str,
    refused: Option<&String>,
) {
    let who = asker.who;
    let sentence = match asker.through {
        Some(through) => format!("{who} asked through {through} to {act} {target}"),
        None => format!("{who} asked to {act} {target}"),
    };
    let (phase, severity, message) = match refused {
        None => (
            ExecutionPhase::Execute,
            Severity::Information,
            sentence.as_str(),
        ),
        Some(refused) => (ExecutionPhase::Failure, Severity::Warning, refused.as_str()),
    };
    let mut properties = BTreeMap::from([
        ("act".to_string(), act.to_string()),
        ("target".to_string(), target.to_string()),
        ("who".to_string(), who.to_string()),
        (
            "role".to_string(),
            asker.role.map_or("none", Role::word).to_string(),
        ),
    ]);
    if let Some(through) = asker.through {
        properties.insert("through".to_string(), through.to_string());
    }
    let recorded = serve
        .audit
        .record(AUDIT_ACTION, phase, severity, Some(message), properties);
    told(recorded, "the gate's audit record of an act");
}
