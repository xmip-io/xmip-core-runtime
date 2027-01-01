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

use journey::XmipJourneyStanding;
use message::{XmipMessage, XmipMessageCreationSource, XmipMessageSection};
use stream::{BaseStream, XmipStream};
use xcore::{IdGenerator, SectionId, Word, XmipMessageId, XmipStreamId};

/// One Message and where the Journey created over it stands.
#[derive(Clone, Debug, PartialEq)]
pub struct ReceivedWork {
    pub journey: XmipJourneyStanding,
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
    message: &XmipMessage,
    context: context::Context,
) -> XmipMessage {
    message.assigned(XmipMessageId::new(ids.next_u128()), context)
}

/// Content changed, so there is a new Stream and a new generation.
pub fn apply_transformation(
    ids: &dyn IdGenerator,
    message: &XmipMessage,
    bytes: impl Into<std::sync::Arc<[u8]>>,
    media_type: Option<Word>,
) -> XmipMessage {
    let stream_id = XmipStreamId::new(ids.next_u128());
    let message_id = XmipMessageId::new(ids.next_u128());

    let from = &message.sections()[0];
    let base = BaseStream::new(bytes, media_type).with_context_of(from.stream());
    let section = XmipMessageSection::new(
        SectionId::new(ids.next_u128()),
        from.name().map(str::to_owned),
        XmipStream::of(stream_id, Some(from.stream().id()), base),
        None,
    );

    message.transformed(
        message_id,
        vec![section],
        message.shared_context(),
        XmipMessageCreationSource::Transformation,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Context;
    use message::XmipMessageTreatment;
    use std::sync::atomic::{AtomicU64, Ordering};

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

    fn arrived(ids: &dyn IdGenerator, treatment: XmipMessageTreatment) -> XmipMessage {
        let stream_id = XmipStreamId::new(ids.next_u128());
        let message_id = XmipMessageId::new(ids.next_u128());

        let section = XmipMessageSection::new(
            SectionId::new(ids.next_u128()),
            None,
            XmipStream::new(
                stream_id,
                b"<order/>".to_vec(),
                Some(codec::mime::XML.into()),
            ),
            None,
        );

        XmipMessage::received(message_id, vec![section], Context::new(), treatment)
    }

    #[test]
    fn assignment_keeps_the_stream_and_transformation_replaces_it() {
        let ids = Counter::default();
        let received = arrived(&ids, XmipMessageTreatment::BUSINESS);
        let original = received.sections()[0].stream().id();

        let assigned = apply_assignment(&ids, &received, Context::new());
        assert_eq!(assigned.sections()[0].stream().id(), original);

        let transformed = apply_transformation(&ids, &assigned, b"<Order/>".to_vec(), None);
        assert_ne!(transformed.sections()[0].stream().id(), original);

        assert_eq!(transformed.generation(), 2);
        assert_eq!(received.generation(), 0, "the first is what it was");
    }

    #[test]
    fn an_assignment_is_recorded_as_an_assignment() {
        let ids = Counter::default();
        let assigned = apply_assignment(
            &ids,
            &arrived(&ids, XmipMessageTreatment::BUSINESS),
            Context::new(),
        );

        assert_eq!(assigned.created_by(), XmipMessageCreationSource::Assignment);
    }
}
