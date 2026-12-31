//! The audit record of a send, written in its hand-on's one write
//! (`runtime-model.md` section 16: *Send Port*, *Send Location*, *Automatic
//! Retry result*, *Success* and *Failure* are audited by default): what
//! became of the pass — sent, tried again or failed — with its Journey, its
//! Message, its Send Port and the Send Location it stands at.
//!
//! It names the Message and its Stream and carries neither: a Message is
//! never changed, and the audit record of its Publication holds both in
//! full under the same identifiers (ADR-0070, amendment 2026-12-27).

use std::fmt::Display;

use journey::{XmipJourneyStanding, XmipJourneyState};
use message::XmipMessage;
use persist::storage::AuditEntry;
use xaudit::audit_record::{AuditRecord, Properties};
use xaudit::execution_scope::{ArtifactRef, ExecutionScope};
use xcore::{AuditId, ExecutionPhase, Severity};

use crate::message_path::Runtime;

/// The audit record of the pass `journey`'s last entry tells of: `message`
/// sent by the Send Port `port`, standing at the Send Location `location`
/// where the node has one. Its execution, its words and its time are the
/// entry's; none for a Journey with no entry, which no pass leaves.
pub(crate) fn delivered(
    runtime: &Runtime<'_>,
    journey: &XmipJourneyStanding,
    (message, port): (&XmipMessage, &str),
    location: Option<&str>,
) -> Option<AuditEntry> {
    let entry = journey.last()?;
    let (phase, severity) = match entry.state {
        XmipJourneyState::Completed => (ExecutionPhase::Finished, Severity::Information),
        XmipJourneyState::Recovering => (ExecutionPhase::Execute, Severity::Warning),
        _ => (ExecutionPhase::Failure, Severity::Error),
    };
    Some(super::audit_entry(AuditRecord {
        audit_id: AuditId::new(runtime.ids.next_u128()),
        origin: runtime.origin.clone(),
        scope: Some(ExecutionScope {
            execution_id: entry.execution_id,
            journey_id: journey.journey_id(),
            message_id: message.message_id(),
            artifact: ArtifactRef {
                artifact_type: "send-port",
                name: port.to_string(),
                version: None,
            },
        }),
        action: entry.action.clone(),
        phase,
        severity,
        timestamp_unix_nanos: entry.timestamp_unix_nanos,
        message: Some(entry.outcome.clone()),
        properties: Said {
            journey,
            message,
            location: location.unwrap_or_default(),
        },
    }))
}

/// What the record says beside its own fields, in their names' order, each
/// written where the record is (`Properties`).
struct Said<'a> {
    journey: &'a XmipJourneyStanding,
    message: &'a XmipMessage,
    location: &'a str,
}

impl Properties for Said<'_> {
    fn each(&self, said: &mut dyn FnMut(&str, &dyn Display)) {
        said("attempts", &self.journey.attempts().tries);
        said("length", &self.message.length());
        said("send_location", &self.location);
        said("state", &self.journey.state().word());
        if let Some(section) = self.message.sections().first() {
            said("stream", &section.stream().id());
        }
    }
}
