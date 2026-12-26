//! A refused arrival: what its far end is told, and the transport event its
//! attempt is audited as; and a caller its transport turned away at its own
//! connection, audited the same way.
//!
//! ADR-0013 clause 1: a Stream refused at transport identification,
//! authentication or authorization keeps nothing, and *the attempt is audited
//! as a transport event*. What the record says of the sender is the claim
//! the gate was handed — its mechanism, value, layer and how it was
//! established (ADR-0019 clauses 5 and 8) — and never its proof. A caller
//! turned away before it handed over a Stream — a head past its bound,
//! bytes that are not the protocol, a request its technology refused — is
//! said by the address it called from (ADR-0018, amendment 2026-11-13). A
//! Message above the ceiling a step holds it whole to is audited as a
//! refusal too, with why in words (ADR-0018, amendment 2026-12-02).

use std::collections::BTreeMap;

use identify::Presented;
use transport::turned::{Turned, TurnedAway, Unclaimed};
use transport::{Refusal, Verdict, arrival_identity};
use xcore::told::told;
use xcore::{ExecutionPhase, Layer, Severity};

use super::Receiving;
use crate::message_path::{Carried, ReceiveCycle};
use crate::outcome::{Arrived, Refused};

/// What the far end is told of a receive cycle, one to one: a completed
/// cycle is accepted; a refused one is refused for good, with why — an
/// unknown sender, one not permitted, content refused — for a protocol
/// whose rejection differs by cause; a failed one failed, so the far end
/// sends it again.
pub(super) const fn verdict(carried: &Carried) -> Verdict {
    match carried.cycle() {
        ReceiveCycle::Completed => Verdict::Accepted,
        ReceiveCycle::Refused => Verdict::Refused(refusal(&carried.arrived)),
        ReceiveCycle::Failed => Verdict::Failed,
    }
}

/// Why a refused arrival was refused, as its far end is told.
const fn refusal(arrived: &Arrived) -> Refusal {
    match arrived {
        Arrived::Refused {
            reason: Refused::Identification(_) | Refused::Authentication(..),
        } => Refusal::Unidentified,
        Arrived::Refused {
            reason: Refused::Authorization(_),
        } => Refusal::Forbidden,
        _ => Refusal::Unacceptable,
    }
}

/// The audit's names for a claim on `layer`, the same words the Message
/// Context promotes an identity under (`crate::arrival`): `xmip.transport`
/// or `xmip.message`.
pub(crate) const fn layer_prefix(layer: Layer) -> &'static str {
    match layer {
        Layer::Transport => "xmip.transport",
        Layer::Message => "xmip.message",
    }
}

/// The properties a refused claim is audited with.
fn claimed(presented: &Presented) -> BTreeMap<String, String> {
    let prefix = layer_prefix(presented.layer());
    BTreeMap::from([
        (
            format!("{prefix}.mechanism"),
            presented.mechanism.name().to_string(),
        ),
        (format!("{prefix}.identity"), presented.value.clone()),
        (
            format!("{prefix}.established"),
            presented.established.to_string(),
        ),
    ])
}

impl Receiving {
    /// Record every refusal before replying. Identification and promotion
    /// errors may contain input supplied by the caller. Keep the stage,
    /// never arbitrary payload fragments from their diagnostics.
    pub(super) fn audit_refused(&self, carried: &Carried) {
        let (Some(audit), Arrived::Refused { reason }) = (&self.audit, &carried.arrived) else {
            return;
        };
        let mut properties = BTreeMap::new();
        let at = match reason {
            Refused::Identification(_) => "at identification".to_owned(),
            Refused::Authentication(_, presented) => {
                properties = claimed(presented);
                format!("at authentication: {reason}")
            }
            Refused::Authorization(_) => "at authorization".to_owned(),
            Refused::Promotion(_) => "at promotion".to_owned(),
            Refused::Ceiling(_) => format!("above its ceiling: {reason}"),
            Refused::Format(_) => format!("at format recognition: {reason}"),
            Refused::Contract(_) => format!("at contract validation: {reason}"),
        };
        properties.insert("location".to_string(), self.configured.name.clone());
        told(
            audit.record(
                "receive",
                ExecutionPhase::Finished,
                Severity::Warning,
                Some(&format!(
                    "the Receive Location '{}' refused a Stream {at}",
                    self.configured.name
                )),
                properties,
            ),
            "a refused Stream was not audited",
        );
    }

    /// Audit each caller its transport turned away since the last receive,
    /// as a refusal of that caller: the Location, the address it called
    /// from and why; each artifact it left where it lies because nothing can
    /// claim it there, by its name; and how many more there were past those kept
    /// (`transport::turned`). The Location went on serving the others.
    pub(super) fn audit_turned_away(&self, turned: Turned) {
        let Some(audit) = &self.audit else {
            return;
        };
        let location = &self.configured.name;
        let at = |more: Option<(String, String)>| {
            let mut properties = BTreeMap::from([("location".to_string(), location.clone())]);
            properties.extend(more);
            properties
        };
        let refused = |said: &str, properties| {
            told(
                audit.record(
                    "receive",
                    ExecutionPhase::Finished,
                    Severity::Warning,
                    Some(said),
                    properties,
                ),
                "a caller turned away was not audited",
            );
        };
        for TurnedAway { peer, why } in turned.callers {
            let said = format!(
                "the Receive Location '{location}' turned away the caller at {peer}: {}",
                why.message
            );
            refused(&said, at(Some(arrival_identity::peer(peer))));
        }
        for Unclaimed { name, why } in turned.artifacts {
            let said = format!(
                "the Receive Location '{location}' left '{name}' where it lies: {}",
                why.message
            );
            let named = (context::property::FILE_NAME.to_string(), name);
            refused(&said, at(Some(named)));
        }
        if turned.beyond > 0 {
            let said = format!(
                "the Receive Location '{location}' turned away {} more",
                turned.beyond
            );
            refused(&said, at(None));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xcore::mechanism::stand_in;

    #[test]
    fn a_refused_claim_is_audited_under_its_layer_and_provenance() {
        let transport = claimed(&Presented::passed(stand_in::ip(), "127.0.0.1"));
        assert_eq!(
            transport
                .get("xmip.transport.mechanism")
                .map(String::as_str),
            Some("ip")
        );
        assert_eq!(
            transport
                .get("xmip.transport.established")
                .map(String::as_str),
            Some("passed")
        );
        let message = claimed(
            &Presented::detected(stand_in::edi_x12_interchange(), "ISA06=PARTYX")
                .with_proof("never", "kept"),
        );
        assert_eq!(
            message.get("xmip.message.identity").map(String::as_str),
            Some("ISA06=PARTYX")
        );
        assert!(message.values().all(|value| value != "kept"));
    }
}
