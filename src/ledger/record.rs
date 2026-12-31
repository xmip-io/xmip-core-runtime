//! The Ledger's records of a Journey, a Message and an audit record, each
//! with every single value of it laid out beside its sealed body, in the
//! clear (`persist::storage::XmipJourneyFacts` and its siblings; proposed
//! 2026-10-09): made here, once, from the object the body is the
//! serialization of, so every write of one carries the same values. A list
//! — a Journey's entries and Message references, a Message's Sections and
//! context, an audit record's properties — is in the body alone.

use std::borrow::Cow;

use context::property::PARTY;
use journey::{XmipJourney, XmipJourneyEntry, XmipJourneyStanding, XmipJourneyStep};
use message::XmipMessage;
use node::Scope;
use persist::storage::{
    AuditEntry, AuditFacts, Audited, XmipJourneyEntryFacts, XmipJourneyEntryRecord,
    XmipJourneyFacts, XmipJourneyRecord, XmipKeptJourney, XmipMessageFacts, XmipMessageRecord,
};
use xaudit::audit_record::{AuditRecord, Properties};
use xcore::{ScalarValue, XmipJourneyId, XmipMessageId, XmipStreamId};

use crate::sequence::lets_go;

/// A Journey as Xmip Storage keeps it, written once: its form, and the
/// Journey it came from and what caused it, its depth, its Send Port and the
/// Message it was opened over. Its time is Xmip Storage's.
pub(crate) fn journey_record(journey: &XmipJourney) -> XmipJourneyRecord {
    let cause = journey.cause();
    XmipJourneyRecord {
        journey: journey.journey_id(),
        body: journey.record(),
        facts: XmipJourneyFacts {
            previous_journey: journey.previous_journey_id().map(XmipJourneyId::value),
            subscription: Some(cause.subscription_id.clone()),
            cause_work_process: cause.work_process.clone(),
            depth: journey.depth(),
            send_port: journey.send_port.clone(),
            message: Some(journey.opened_over().message_id.value()),
            origin: held(journey).map(|received| received.origin),
            group_delivery: journey.group.as_ref().map(|group| group.delivery),
            ..XmipJourneyFacts::default()
        },
    }
}

/// An entry of `journey` as Xmip Storage keeps it, written once: its form,
/// and where its Journey stands with it — its state, the Work Process it is
/// in, the Send Location it is at and its tries there, and its Message. Its
/// time is Xmip Storage's.
pub(crate) fn entry_record(
    journey: &XmipJourney,
    entry: &XmipJourneyEntry,
) -> XmipJourneyEntryRecord {
    XmipJourneyEntryRecord {
        journey: entry.journey_id(),
        number: entry.number(),
        body: entry.record(),
        facts: XmipJourneyEntryFacts {
            state: entry.state.word().to_string(),
            work_process: entry.work_process.clone(),
            send_location: entry.attempts.location,
            attempts: entry.attempts.tries,
            message: Some(entry.message.message_id.value()),
            // Whether it still keeps its Stream's places end to end, or its
            // delivery's in its Send Port Group's sequence: until it lets
            // them go as every place is let go (`crate::sequence::lets_go`).
            open: held(journey).is_some_and(|received| !lets_go(entry.state, received.skips)),
            group_open: journey
                .group
                .as_ref()
                .is_some_and(|group| !lets_go(entry.state, group.skips)),
            ..XmipJourneyEntryFacts::default()
        },
    }
}

/// The next entry of `journey`, saying `step`: where the Journey stands with
/// it, and the record its hand-on writes.
pub(crate) fn entered(
    journey: &XmipJourneyStanding,
    step: XmipJourneyStep,
) -> (XmipJourneyStanding, XmipJourneyEntryRecord) {
    let entry = journey.next(step);
    let record = entry_record(journey, &entry);
    (journey.at(entry), record)
}

/// Where the Journey Xmip Storage `kept` stands: it and its last entry,
/// read.
///
/// # Errors
///
/// Where either is no record of its form.
pub(crate) fn standing(kept: &XmipKeptJourney) -> codec::Result<XmipJourneyStanding> {
    let last = kept.last.as_ref().map(|last| last.body.as_slice());
    XmipJourneyStanding::from_records(&kept.journey.body, last)
}

/// Where `journey`'s Stream came in, where it holds a place in a sequence.
fn held(journey: &XmipJourney) -> Option<&journey::Received> {
    journey
        .received
        .as_ref()
        .filter(|received| !received.sequences.is_empty())
}

/// A Message as Xmip Storage keeps it: its form, the Message it came from,
/// its generation, how it was made and its treatment, and — read from its
/// Sections and its context — its length, the Party its context says it
/// came from, and its first Section's contract and Stream.
pub(crate) fn message_record(message: &XmipMessage) -> XmipMessageRecord {
    let first = message.sections().first();
    let party = message.context().get(PARTY).and_then(ScalarValue::text);
    let treatment = message.treatment();
    XmipMessageRecord {
        message: message.message_id(),
        body: message.record(),
        facts: XmipMessageFacts {
            previous_message: message.previous_message_id().map(XmipMessageId::value),
            generation: message.generation(),
            created_by: message.created_by().word().to_string(),
            priority: treatment.priority.word().to_string(),
            execution_profile: treatment.execution_profile.word().to_string(),
            durability: treatment.durability.word().to_string(),
            size_bytes: message
                .sections()
                .iter()
                .map(|section| section.stream().length())
                .sum(),
            party: party.map(Cow::into_owned),
            contract: first.and_then(|section| section.contract().map(str::to_owned)),
            stream: first.map(|section| section.stream().id().value()),
            ..XmipMessageFacts::default()
        },
    }
}

/// What an audit record of an act on `message` carries of it (ADR-0070):
/// the Message in full, `body` — its one binary form, as the Ledger keeps
/// it — and every Stream its Sections are over, in their order, each once,
/// whose bytes the audit keeper keeps beside the audit record.
pub(crate) fn audited(message: &XmipMessage, body: &[u8]) -> Audited {
    let sections = message.sections();
    let mut streams: Vec<XmipStreamId> = Vec::with_capacity(sections.len());
    // Avoid a hash table on the common short path, preserve first-use order on both.
    let mut seen = std::collections::HashSet::new();
    for section in sections {
        let stream = section.stream().id();
        let fresh = if sections.len() <= 8 {
            !streams.contains(&stream)
        } else {
            seen.insert(stream)
        };
        if fresh {
            streams.push(stream);
        }
    }
    Audited {
        message: body.to_vec(),
        streams,
    }
}

/// An audit record as Xmip Storage keeps it: its form, and when it
/// happened, what, in which phase and how severe, whether it failed, what
/// it says, its origin — and the cluster and the node by name, as its
/// location says them, by the one rule (`node::Scope`) the audit reader
/// reads them by — and the execution it belongs to: its Journey, its
/// Message and its artifact, spelled out; and whose audit chain it is in,
/// by the one rule (`Origin::writer`; ADR-0070 clause 5). Its properties a
/// map of them, or an act's own, typed (`Properties`). The record is taken:
/// what it says is moved into the entry, never copied.
pub(crate) fn audit_entry<P: Properties>(record: AuditRecord<P>) -> AuditEntry {
    let body = record.toml().into_bytes();
    let failed = record.is_failure();
    let scope = record.scope;
    let execution = scope.as_ref().map(|scope| scope.execution_id.value());
    let journey = scope.as_ref().map(|scope| scope.journey_id.value());
    let message = scope.as_ref().map(|scope| scope.message_id.value());
    let artifact = scope.map(|scope| scope.artifact);
    let artifact_kind = artifact
        .as_ref()
        .map(|artifact| artifact.artifact_type.to_string());
    let (artifact_name, artifact_version) = artifact
        .map(|artifact| (artifact.name, artifact.version))
        .unzip();
    let origin = record.origin;
    let writer = origin.writer();
    let location = origin.location.as_deref().map(Scope::new);
    let node = location.and_then(Scope::node).map(str::to_string);
    let cluster = location.and_then(|scope| scope.segments().next());
    let cluster = cluster.map(str::to_string);
    AuditEntry {
        id: record.audit_id,
        body,
        audited: None,
        facts: AuditFacts {
            occurred_unix_nanos: u64::try_from(record.timestamp_unix_nanos.max(0))
                .unwrap_or(u64::MAX),
            action: record.action,
            phase: record.phase.word().to_string(),
            severity: record.severity.word().to_string(),
            failed,
            text: record.message,
            program: origin.program,
            host: origin.host,
            process: origin.process,
            location: origin.location,
            execution,
            journey,
            message,
            artifact_kind,
            artifact_name,
            artifact_version: artifact_version.flatten(),
            node,
            cluster,
            writer,
            ..AuditFacts::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Context;
    use journey::{
        ChainCause, ChainLimit, XmipJourneyMessageRef, XmipJourneyOpening, XmipJourneyState,
    };
    use message::{XmipMessageSection, XmipMessageTreatment};
    use stream::XmipStream;
    use xaudit::origin::Origin;
    use xcore::{
        AuditId, ExecutionId, ExecutionPhase, ScalarValue, SectionId, Severity, XmipJourneyId,
        XmipMessageId, XmipStreamId,
    };

    #[test]
    fn a_journey_s_facts_are_its_own() {
        let over = XmipJourneyMessageRef {
            message_id: XmipMessageId::new(7),
            stream_id: XmipStreamId::new(9),
        };
        let cause = ChainCause::subscription("billing");
        let first = XmipJourney::open(XmipJourneyOpening::matched(
            XmipJourneyId::new(1),
            cause.clone(),
            over,
        ));
        let mut opening = XmipJourneyOpening::following(
            XmipJourneyId::new(2),
            &first,
            cause,
            ChainLimit::DEFAULT,
            over,
        )
        .expect("within the limit");
        opening.send_port = Some("Billing".to_string());
        let journey = XmipJourneyStanding::from(XmipJourney::open(opening));
        let made = journey_record(&journey);
        assert_eq!(made.facts.depth, 1);
        assert_eq!(made.facts.send_port.as_deref(), Some("Billing"));
        assert_eq!(
            (made.facts.previous_journey, made.facts.message),
            (Some(1), Some(7))
        );
        assert_eq!(made.facts.subscription.as_deref(), Some("billing"));

        let mut step = journey.step(ExecutionId::new(4), "send", 5);
        step.state = XmipJourneyState::Failed;
        step.attempts.tries = 3;
        let (failed, entry) = entered(&journey, step);
        assert_eq!(
            (entry.facts.state.as_str(), entry.facts.attempts),
            ("Failed", 3)
        );
        assert_eq!((entry.number, entry.facts.message), (1, Some(7)));
        assert_eq!(journey_record(&failed), made, "the Journey is not changed");
        let kept = XmipKeptJourney {
            journey: made,
            last: Some(entry),
        };
        assert_eq!(standing(&kept).expect("read"), failed);
    }

    #[test]
    fn a_message_s_facts_are_its_own_and_its_party_its_context_s() {
        let section = XmipMessageSection::new(
            SectionId::new(1),
            None,
            XmipStream::new(XmipStreamId::new(9), b"<Order/>".to_vec(), None),
            Some("Order".to_string()),
        );
        let context = Context::new().with_value(PARTY, ScalarValue::Text("Contoso".into()));
        let message = XmipMessage::received(
            XmipMessageId::new(5),
            vec![section],
            context,
            XmipMessageTreatment::default(),
        );
        let facts = message_record(&message).facts;
        assert_eq!(facts.party.as_deref(), Some("Contoso"));
        assert_eq!(facts.contract.as_deref(), Some("Order"));
        assert_eq!((facts.size_bytes, facts.stream), (8, Some(9)));
        assert_eq!(facts.created_by, "Receive");
    }

    #[test]
    fn an_audit_record_s_values_are_its_own_its_origin_s_among_them() {
        let cluster = configure::fixture::test_cluster();
        let mut origin = Origin::here("xmip-service");
        origin.location = Some(cluster.node_scope(0));
        let record = AuditRecord {
            audit_id: AuditId::new(3),
            origin,
            scope: None,
            action: "publish".to_string(),
            phase: ExecutionPhase::Failure,
            severity: Severity::Error,
            timestamp_unix_nanos: 42,
            message: Some("refused".to_string()),
            properties: std::collections::BTreeMap::new(),
        };
        let facts = audit_entry(record).facts;
        assert!(facts.failed);
        assert_eq!(
            (facts.phase.as_str(), facts.occurred_unix_nanos),
            ("Failure", 42)
        );
        assert_eq!(facts.location, Some(cluster.node_scope(0)));
        assert_eq!(facts.text.as_deref(), Some("refused"));
        assert_eq!(facts.program, "xmip-service");
        let node = &cluster.nodes[0].name;
        assert_eq!(
            facts.node.as_ref(),
            Some(node),
            "by name, from its location"
        );
        assert_eq!(facts.cluster.as_deref(), Some(cluster.name.as_str()));
        assert_eq!(facts.journey, None, "a program's own act");
        assert_eq!(facts.writer, cluster.node_scope(0), "the node's chain");
    }

    #[test]
    fn an_audit_of_a_message_of_two_sections_keeps_both_streams_each_verified() {
        use persist::storage::ChunkReader;
        use std::io::Read;
        let storage = crate::ledger::in_memory();
        let contents = [b"<Order/>".repeat(900), b"<Invoice/>".repeat(700)];
        let mut sections = Vec::new();
        for (at, content) in (0..).zip(&contents) {
            let id = XmipStreamId::new(70 + at);
            let mut bytes = content.as_slice();
            let kept = crate::ledger::write_stream(storage.as_ref(), id, &mut bytes, 1024)
                .expect("written");
            sections.push(XmipMessageSection::new(
                SectionId::new(at + 1),
                None,
                kept.stream(storage, None),
                None,
            ));
        }
        // Also exercise the large-Batch path. Keep each Stream once in first-use order.
        for id in 3..=128 {
            sections.push(XmipMessageSection::new(
                SectionId::new(id),
                None,
                sections[0].stream().clone(),
                None,
            ));
        }
        let message = XmipMessage::received(
            XmipMessageId::new(71),
            sections,
            Context::new(),
            XmipMessageTreatment::default(),
        );
        let record = AuditRecord {
            audit_id: AuditId::new(72),
            origin: Origin::here("xmip-service"),
            scope: None,
            action: "publish".to_string(),
            phase: ExecutionPhase::Finished,
            severity: Severity::Information,
            timestamp_unix_nanos: 42,
            message: None,
            properties: std::collections::BTreeMap::new(),
        };
        let mut entry = audit_entry(record);
        entry.audited = Some(audited(&message, &message.record()));
        storage.write_audit(&entry).expect("written");
        storage.keep_audit(10, crate::ledger::CHUNK).expect("kept");
        let kept = persist::fixture::kept_as_written(storage.as_ref(), entry.id).expect("kept");

        let carried = kept.audited.as_ref().expect("carried");
        assert_eq!(carried.message, message.record(), "the Message in full");
        assert_eq!(
            carried.streams,
            [XmipStreamId::new(70), XmipStreamId::new(71)]
        );
        let carrying = persist::storage::Query {
            ask: persist::storage::Ask::AuditOfStream { stream: 70 },
            most: 10,
            newest_first: false,
        };
        let found = storage.query(&carrying).expect("asked");
        assert_eq!(found, [72], "the shared Stream once, found by its row");
        for (at, content) in (0..).zip(&contents) {
            let mut read = Vec::new();
            ChunkReader::audited(storage.as_ref(), kept.id, XmipStreamId::new(70 + at))
                .expect("read")
                .expect("it carries the Stream")
                .read_to_end(&mut read)
                .expect("verified");
            assert!(read == *content, "Stream {at}");
        }
    }
}
