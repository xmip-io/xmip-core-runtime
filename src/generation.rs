//! What a Message generation is.
//!
//! Arrived from the platform repository's `src/vertical_slice.rs` on
//! 2026-08-26. Its own arrival path went on 2026-08-27, superseded by
//! [`crate::arrival`], which consumes the real `ReceivedStream` from
//! `xmip-core-receive` rather than raw bytes.
//!
//! Assignment and Transformation are the two things that end a Message
//! generation. Assignment changes metadata and keeps the Stream; Transformation
//! produces a new Stream. Neither edits anything — ADR-0013.

use journey::{XmipJourney, XmipJourneyMessageRef};
use message::{XmipMessage, XmipMessageCreationSource, XmipMessageSection};
use stream::XmipStream;
use xcore::{IdGenerator, SectionId, Word, XmipMessageId, XmipStreamId};

/// One Message and the Journey opened over it.
#[derive(Clone, Debug, PartialEq)]
pub struct ReceivedWork {
    pub journey: XmipJourney,
    pub message: XmipMessage,
}

impl ReceivedWork {
    /// All ordered Sections, measured from metadata without loading any bytes.
    pub(crate) fn payload_bytes(&self) -> u64 {
        self.message.length()
    }
}

/// Metadata changed. The Stream did not.
pub fn apply_assignment(
    ids: &dyn IdGenerator,
    work: ReceivedWork,
    context: context::Context,
) -> ReceivedWork {
    let assigned = work
        .message
        .assigned(XmipMessageId::new(ids.next_u128()), context);
    let stream_id = assigned.sections()[0].stream.id();

    ReceivedWork {
        journey: work.journey.holding(XmipJourneyMessageRef {
            message_id: assigned.message_id(),
            stream_id,
        }),
        message: assigned,
    }
}

/// Content changed, so there is a new Stream and a new generation.
pub fn apply_transformation(
    ids: &dyn IdGenerator,
    work: ReceivedWork,
    bytes: impl Into<std::sync::Arc<[u8]>>,
    media_type: Option<Word>,
) -> ReceivedWork {
    let stream_id = XmipStreamId::new(ids.next_u128());
    let message_id = XmipMessageId::new(ids.next_u128());

    let section = XmipMessageSection {
        section_id: SectionId::new(ids.next_u128()),
        name: work.message.sections()[0].name.clone(),
        stream: XmipStream::new(stream_id, bytes, media_type),
        contract: None,
    };

    let transformed = work.message.transformed(
        message_id,
        vec![section],
        work.message.shared_context(),
        XmipMessageCreationSource::Transformation,
    );

    ReceivedWork {
        journey: work.journey.holding(XmipJourneyMessageRef {
            message_id,
            stream_id,
        }),
        message: transformed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Context;
    use message::XmipMessageTreatment;
    use std::sync::atomic::{AtomicU64, Ordering};
    use xcore::XmipJourneyId;

    /// Counts from one. Not `UUIDv7`, and deliberately so: a test that asserts on
    /// identifiers needs them to be the same on every run.
    ///
    /// `AtomicU64` rather than `AtomicU128`, which is not stable.
    #[derive(Default)]
    struct Counter(AtomicU64);

    impl IdGenerator for Counter {
        fn next_u128(&self) -> u128 {
            u128::from(self.0.fetch_add(1, Ordering::Relaxed) + 1)
        }
    }

    fn arrived(ids: &dyn IdGenerator, treatment: XmipMessageTreatment) -> ReceivedWork {
        let stream_id = XmipStreamId::new(ids.next_u128());
        let message_id = XmipMessageId::new(ids.next_u128());

        let section = XmipMessageSection {
            section_id: SectionId::new(ids.next_u128()),
            name: None,
            stream: XmipStream::new(
                stream_id,
                b"<order/>".to_vec(),
                Some(codec::mime::XML.into()),
            ),
            contract: None,
        };

        ReceivedWork {
            journey: XmipJourney::new(XmipJourneyId::new(ids.next_u128())).holding(
                XmipJourneyMessageRef {
                    message_id,
                    stream_id,
                },
            ),
            message: XmipMessage::received(message_id, vec![section], Context::new(), treatment),
        }
    }

    #[test]
    fn assignment_keeps_the_stream_and_transformation_replaces_it() {
        let ids = Counter::default();
        let received = arrived(&ids, XmipMessageTreatment::BUSINESS);
        let original = received.message.sections()[0].stream.id();

        let assigned = apply_assignment(&ids, received, Context::new());
        assert_eq!(assigned.message.sections()[0].stream.id(), original);

        let transformed = apply_transformation(&ids, assigned, b"<Order/>".to_vec(), None);
        assert_ne!(transformed.message.sections()[0].stream.id(), original);

        assert_eq!(transformed.message.generation(), 2);
        assert_eq!(transformed.journey.messages().len(), 3);
    }

    #[test]
    fn an_assignment_is_recorded_as_an_assignment() {
        let ids = Counter::default();
        let assigned = apply_assignment(
            &ids,
            arrived(&ids, XmipMessageTreatment::BUSINESS),
            Context::new(),
        );

        assert_eq!(
            assigned.message.created_by(),
            XmipMessageCreationSource::Assignment
        );
    }
}
