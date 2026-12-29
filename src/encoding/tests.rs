use context::MessageContext;
use message::MessageTreatment;
use stream::Stream;
use xcore::{MessageId, SectionId, StreamId};

use super::*;

fn named(label: &str) -> Encoding {
    Encoding::named(label).expect("the label should name an encoding")
}

fn head(bytes: &[u8]) -> Head {
    let mut head = Head::new();
    for piece in bytes.chunks(3) {
        head.pass(piece);
    }
    head
}

fn received(media: Option<&'static str>) -> ReceivedStream {
    let mut received = ReceivedStream::new(&b""[..], "https://xmip.example/in");
    if let Some(media) = media {
        received.headers.push((
            context::property::header("http", "Content-Type").into(),
            ScalarValue::Text(media.into()),
        ));
    }
    received
}

const LATIN: &[u8] = b"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><a>caf\xe9</a>";

#[test]
fn the_location_is_believed_then_the_mark_the_declaration_and_the_charset() {
    let marked = b"\xFE\xFF\0a";
    let told = Some("text/xml; charset=windows-1252");
    for (said, bytes, media, found) in [
        (Some("windows-1252"), LATIN, told, Some("windows-1252")),
        (Some("utf-16"), &marked[..], None, Some("utf-16be")),
        (None, marked, told, Some("utf-16be")),
        (None, LATIN, told, Some("iso-8859-1")),
        (None, b"caf\xe9", told, Some("windows-1252")),
        (None, b"caf\xe9", Some("text/plain"), None),
        (None, b"caf\xe9", Some("text/plain; charset=klingon"), None),
        (None, b"", None, None),
    ] {
        assert_eq!(
            arrived(said.map(named), &head(bytes), &received(media)),
            found.map(named),
            "{said:?} {bytes:?} {media:?}"
        );
    }
}

#[test]
fn a_payload_in_an_envelope_is_in_the_charset_of_its_own_type() {
    let mut enveloped = received(Some("multipart/mixed; charset=windows-1252"));
    let own = "text/plain; charset=iso-8859-1".to_string();
    enveloped
        .transport_properties
        .push((PAYLOAD_TYPE.to_string(), own));
    assert_eq!(
        arrived(None, &head(b"a"), &enveloped),
        Some(named("iso-8859-1"))
    );
}

#[test]
fn what_a_step_wrote_is_text_only_where_it_is() {
    assert_eq!(made(LATIN), Some(named("iso-8859-1")));
    assert_eq!(made("caf\u{e9}".as_bytes()), Some(Encoding::UTF_8));
    assert_eq!(made(b"%PDF\xff"), None);
}

/// A Message of Sections, each its bytes and its encoding, carrying
/// `property`.
fn message(sections: &[(&[u8], Option<&str>)], property: Option<&'static str>) -> Message {
    let sections: Vec<MessageSection> = sections
        .iter()
        .zip(1..)
        .map(|((bytes, encoding), id)| MessageSection {
            section_id: SectionId::new(id),
            name: None,
            stream: Stream::new(StreamId::new(id), bytes.to_vec(), None)
                .written_in(encoding.map(named)),
            contract: None,
        })
        .collect();
    let mut context = MessageContext::new();
    if let Some(property) = property {
        context = context.with_value(PAYLOAD_ENCODING, ScalarValue::Text(property.into()));
    }
    Message::received(
        MessageId::new(9),
        sections,
        context,
        MessageTreatment::PASS_THROUGH,
    )
}

fn share() -> StreamShare {
    StreamShare::new(
        std::sync::Arc::clone(crate::ledger::in_memory()),
        crate::stream_share::STREAM_STALL,
        std::sync::Arc::new(xcore::SystemClock),
    )
}

fn left(said: Option<&str>, message: &Message) -> Option<Vec<u8>> {
    let leaving = Leaving::of(said.map(named), message)?;
    let share = share();
    let mut out = Vec::new();
    let mut reader = if leaving.mixes() {
        leaving.reader(&share, message.sections())
    } else {
        leaving.written(message.sections()[0].stream.reader().expect("held"))
    };
    reader
        .read_to_end(&mut out)
        .expect("the text should be written");
    Some(out)
}

#[test]
fn what_is_in_the_encoding_it_leaves_in_is_not_translated() {
    for (bytes, encoding) in [
        (LATIN, Some("ISO-8859-1")),
        (&b"\xFF\xFEa\0"[..], Some("UTF-16LE")),
        (b"a", Some("UTF-8")),
        (b"\x00\x01\xff", None),
    ] {
        let passed = message(&[(bytes, encoding)], encoding);
        assert!(Leaving::of(None, &passed).is_none(), "{encoding:?}");
    }
    let binary = message(&[(b"\xff", None)], Some("ISO-8859-1"));
    assert!(Leaving::of(None, &binary).is_none(), "made by a step");
}

#[test]
fn the_send_location_is_believed_then_what_the_message_carries() {
    let made = message(&[("\u{e9}".as_bytes(), Some("UTF-8"))], Some("ISO-8859-1"));
    assert_eq!(left(None, &made).as_deref(), Some(&b"\xe9"[..]));
    assert_eq!(
        left(Some("utf-16le"), &made).as_deref(),
        Some(&b"\xFF\xFE\xe9\0"[..])
    );
    assert_eq!(left(Some("utf-8"), &made), None);
    let unsaid = message(&[("\u{e9}".as_bytes(), None)], None);
    assert_eq!(
        left(Some("iso-8859-1"), &unsaid).as_deref(),
        Some(&b"\xe9"[..])
    );
}

#[test]
fn sections_in_two_encodings_leave_in_one() {
    let mixed = message(
        &[
            (b"\xe9", Some("ISO-8859-1")),
            (b"\xFE\xFF\0b", Some("UTF-16BE")),
        ],
        None,
    );
    assert_eq!(left(None, &mixed).as_deref(), Some("\u{e9}b".as_bytes()));
}

#[test]
fn a_refusal_says_the_encodings_and_never_the_content() {
    let made = message(&[("\u{20ac}".as_bytes(), Some("UTF-8"))], None);
    let leaving = Leaving::of(Some(named("iso-8859-1")), &made).expect("another encoding");
    let content = made.sections()[0].stream.reader().expect("held");
    let mut out = Vec::new();
    let refused = leaving
        .written(content)
        .read_to_end(&mut out)
        .expect_err("ISO-8859-1 has no euro sign");
    let (retryable, said) = leaving.failed(&refused);
    assert!(!retryable, "{said}");
    assert!(
        said.contains("ISO-8859-1") && !said.contains("20AC"),
        "{said}"
    );
}

#[test]
fn a_read_that_failed_is_told_as_itself_and_never_as_the_encodings() {
    let made = message(&[(b"a", Some("UTF-8"))], None);
    let leaving = Leaving::of(Some(Encoding::UTF_16LE), &made).expect("another encoding");
    // Never written to the Ledger, which is where a share reads.
    let (retryable, said) = leaving
        .length(&share(), made.sections())
        .expect_err("nothing is kept");
    assert!(!retryable && said.contains("in the Ledger"), "{said}");
}
