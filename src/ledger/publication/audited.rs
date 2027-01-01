//! What a Publication's audit record says of it.

use std::fmt::{self, Display};

use message::XmipMessage;
use persist::storage::AuditEntry;
use xaudit::audit_record::{AuditRecord, Properties};
use xaudit::origin::Origin;
use xcore::{AuditId, Clock, ExecutionPhase, IdGenerator, Severity};

use super::Created;
use crate::pickup::Versions;

/// The audit record of a Publication (`runtime-model.md` section 9: *every
/// Publication is audited*), in the audit capability's own form, written
/// to the runtime database where an audit record is first written
/// (ADR-0062, amendment 2026-10-01): its identifier minted by `ids`, its
/// time `clock`'s, from `origin`, saying what the Publication of `message`
/// at `location` that `created` its Journeys was ([`Said`]).
pub(super) fn audited(
    (ids, clock, origin): (&dyn IdGenerator, &dyn Clock, &Origin),
    location: &str,
    message: &XmipMessage,
    created: &[Created],
    versions: &Versions,
) -> AuditEntry {
    let record = AuditRecord {
        audit_id: AuditId::new(ids.next_u128()),
        origin: origin.clone(),
        scope: None,
        action: "publish".to_string(),
        phase: ExecutionPhase::Finished,
        severity: Severity::Information,
        timestamp_unix_nanos: clock.unix_timestamp_nanos(),
        message: None,
        properties: Said {
            location,
            message,
            created,
            versions,
        },
    };
    super::super::audit_entry(record)
}

/// What a Publication's audit record says of it beside its own fields:
/// whether it was routed or kept in the Dead Message Queue, the Journeys
/// it created, its first Stream's length, where it came in, its Message,
/// that Stream, and the Subscriptions its Journeys are for — typed, in
/// their names' order, each written where the record is, never made a
/// string first (`xaudit::audit_record::Properties`; 2026-11-14).
struct Said<'a> {
    location: &'a str,
    message: &'a XmipMessage,
    created: &'a [Created],
    versions: &'a Versions,
}

impl<'a> Properties for Said<'a> {
    fn each(&self, said: &mut dyn FnMut(&str, &dyn Display)) {
        let stream = &self.message.sections()[0].stream();
        let disposition = if self.created.is_empty() {
            "dead-message-queue"
        } else {
            "routed"
        };
        said("disposition", &disposition);
        let journey = |one: &'a Created| Some(one.journey.journey_id());
        said("journeys", &Listed(self.created, journey));
        said("length", &self.message.length());
        said("location", &self.location);
        said("message", &self.message.message_id());
        said("stream", &stream.id());
        let subscription = |one: &'a Created| Some(one.journey.cause().subscription_id.as_str());
        if !self.versions.set.is_empty() {
            said("subscription_set_version", &self.versions.set);
            if !self.created.is_empty() {
                let versions = self.versions;
                let version = |one: &Created| Some(versions.get(&one.subscription).unwrap_or(""));
                said("subscription_versions", &Listed(self.created, version));
            }
        }
        said("subscriptions", &Listed(self.created, subscription));
    }
}

/// What its reading says of each Journey created, where it says anything,
/// one after another, a comma between.
struct Listed<'a, F>(&'a [Created], F);

impl<'a, T: Display, F: Fn(&'a Created) -> Option<T>> Display for Listed<'a, F> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (at, value) in self.0.iter().filter_map(&self.1).enumerate() {
            if at > 0 {
                out.write_str(",")?;
            }
            write!(out, "{value}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Context;
    use journey::{ChainCause, XmipJourney, XmipJourneyCreation, XmipJourneyMessageRef};
    use message::{XmipMessageSection, XmipMessageTreatment};
    use route::Subscriber;
    use stream::XmipStream;
    use xcore::{SectionId, XmipJourneyId, XmipMessageId, XmipStreamId};

    /// The Message each is created over.
    const OVER: XmipJourneyMessageRef = XmipJourneyMessageRef {
        message_id: XmipMessageId::new(5),
        stream_id: XmipStreamId::new(9),
    };

    struct At(i128);

    impl Clock for At {
        fn unix_timestamp_nanos(&self) -> i128 {
            self.0
        }
    }

    struct Minted(u128);

    impl IdGenerator for Minted {
        fn next_u128(&self) -> u128 {
            self.0
        }
    }

    /// A Journey created by `cause`'s Subscription, to the Send Port
    /// `Billing`.
    fn created(id: u128, cause: ChainCause) -> Created {
        Created {
            subscription: cause.subscription_id.clone(),
            journey: XmipJourney::create(XmipJourneyCreation::matched(
                XmipJourneyId::new(id),
                cause,
                OVER,
            ))
            .into(),
            to: Subscriber::SendPort("Billing".to_string()),
        }
    }

    /// The test cluster's first node, where the Publication is made: a name
    /// is configuration (ADR-0056, amendment 2026-10-03).
    fn here() -> String {
        configure::fixture::test_cluster().node_scope(0)
    }

    /// The body of the audit record of a Publication of an eight-byte
    /// Message at `Orders` that created `journeys`, made at [`here`].
    fn body(journeys: &[Created], versions: &Versions) -> String {
        let origin = Origin {
            program: "xmip-service".to_string(),
            host: "edge-01".to_string(),
            process: 42,
            location: Some(here()),
        };
        let section = XmipMessageSection::new(
            SectionId::new(6),
            None,
            XmipStream::new(XmipStreamId::new(9), b"<Order/>".to_vec(), None),
            None,
        );
        let message = XmipMessage::received(
            XmipMessageId::new(5),
            vec![section],
            Context::new(),
            XmipMessageTreatment::default(),
        );
        let said = (
            &Minted(3) as &dyn IdGenerator,
            &At(1_790_000_000_123_456_789) as &dyn Clock,
            &origin,
        );
        let entry = audited(said, "Orders", &message, journeys, versions);
        String::from_utf8(entry.body).expect("TOML")
    }

    /// The bytes a Publication's audit record is written in, held: its
    /// canonical form is what its audit chain digests (ADR-0070 clause 5),
    /// so every chain already written still verifies however the record is
    /// made.
    #[test]
    fn a_publication_s_audit_record_is_written_as_it_always_has_been() {
        let journeys = [
            created(7, ChainCause::subscription("billing")),
            created(8, ChainCause::process("audit", "Approval")),
        ];
        assert_eq!(
            body(&journeys, &Versions::default()),
            ROUTED.replace(HERE, &here())
        );
        assert_eq!(
            body(&[], &Versions::default()),
            UNMATCHED.replace(HERE, &here())
        );
    }

    #[test]
    fn versions_follow_the_journeys_including_group_fanout_and_misses() {
        use crate::configured_subscription::ConfiguredSubscription;
        use crate::fixture::subscription;
        let rules =
            ["billing", "audit"].map(|id| ConfiguredSubscription::unfiled(subscription(id)));
        let versions = Versions::of(&rules);
        let journeys = [
            created(7, ChainCause::subscription("audit")),
            created(8, ChainCause::subscription("billing")),
            created(9, ChainCause::subscription("billing")),
        ];
        let read = |items: &[Created]| {
            xaudit::audit_entry::parse(body(items, &versions).as_bytes())
                .entries
                .remove(0)
                .properties
        };
        let routed = read(&journeys);
        let billing = versions.get("billing").expect("rule");
        let audit = versions.get("audit").expect("rule");
        assert_eq!(
            routed["subscription_versions"],
            format!("{audit},{billing},{billing}")
        );
        let missed = read(&[]);
        assert_eq!(missed["subscription_set_version"], versions.set);
        assert!(!missed.contains_key("subscription_versions"));
    }

    /// Where the held records say [`here`].
    const HERE: &str = "{here}";

    /// Captured from the record as it was built through a map of formatted
    /// properties until 2026-11-14, made at [`HERE`].
    const ROUTED: &str = r#"[[record]]
audit_id = "00000000-0000-0000-0000-000000000003"
at = "2026-09-21T14:13:20.123456789Z"
program = "xmip-service"
host = "edge-01"
process = "42"
location = "{here}"
action = "publish"
phase = "Finished"
severity = "Information"
[record.properties]
"disposition" = "routed"
"journeys" = "00000000-0000-0000-0000-000000000007,00000000-0000-0000-0000-000000000008"
"length" = "8"
"location" = "Orders"
"message" = "00000000-0000-0000-0000-000000000005"
"stream" = "00000000-0000-0000-0000-000000000009"
"subscriptions" = "billing,audit"

"#;

    /// As [`ROUTED`], of a Publication that created none.
    const UNMATCHED: &str = r#"[[record]]
audit_id = "00000000-0000-0000-0000-000000000003"
at = "2026-09-21T14:13:20.123456789Z"
program = "xmip-service"
host = "edge-01"
process = "42"
location = "{here}"
action = "publish"
phase = "Finished"
severity = "Information"
[record.properties]
"disposition" = "dead-message-queue"
"journeys" = ""
"length" = "8"
"location" = "Orders"
"message" = "00000000-0000-0000-0000-000000000005"
"stream" = "00000000-0000-0000-0000-000000000009"
"subscriptions" = ""

"#;
}
