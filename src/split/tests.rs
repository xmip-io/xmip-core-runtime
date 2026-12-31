use std::assert_matches;

use context::Context;
use message::{XmipMessage, XmipMessageCreationSource, XmipMessageSection, XmipMessageTreatment};
use stream::{BaseStream, XmipStream};
use xcore::{IdGenerator, ScalarValue, SectionId, UuidV7Generator, XmipMessageId, XmipStreamId};

use super::{DEBATCH_COUNT, DEBATCH_MESSAGE, DEBATCH_POSITION, Splitting, whole};
use crate::fixture::Lines;

fn received(ids: UuidV7Generator, bytes: &[u8]) -> XmipMessage {
    let section = XmipMessageSection::new(
        SectionId::new(ids.next_u128()),
        None,
        XmipStream::new(XmipStreamId::new(ids.next_u128()), bytes.to_vec(), None),
        None,
    );
    XmipMessage::received(
        XmipMessageId::new(ids.next_u128()),
        vec![section],
        Context::new().with_value("Client", ScalarValue::Text("C-1".into())),
        XmipMessageTreatment::default(),
    )
}

fn text(stream: &BaseStream) -> String {
    let bytes = stream.load().expect("the Ledger reads it");
    String::from_utf8(bytes.to_vec()).expect("text")
}

#[test]
fn a_message_split_whole_makes_a_part_per_record_in_order_each_kept_together() {
    let ids = UuidV7Generator;
    let storage = crate::ledger::in_memory();
    let from = received(ids, b"one\ntwo\nthree");
    // A chunk of two bytes, so records end across chunks.
    let parts = whole((storage, &ids, 2), &from, (&mut Lines::default(), None))
        .expect("split")
        .expect("every record");

    let texts: Vec<String> = parts
        .iter()
        .map(|p| text(p.sections()[0].stream()))
        .collect();
    assert_eq!(texts, ["one", "two", "three"]);
    for (part, position) in parts.iter().zip(1..) {
        assert_eq!(part.created_by(), XmipMessageCreationSource::Debatch);
        assert_eq!(part.previous_message_id(), Some(from.message_id()));
        assert_eq!(
            part.sections()[0].stream().previous_stream_id(),
            Some(from.sections()[0].stream().id()),
            "its Stream names the one it was split from"
        );
        let context = part.context();
        assert_eq!(
            context.get("Client").and_then(ScalarValue::text).as_deref(),
            Some("C-1"),
            "a part carries its context"
        );
        assert_eq!(
            context.get(DEBATCH_MESSAGE),
            Some(&ScalarValue::Text(from.message_id().to_string().into()))
        );
        assert_eq!(
            context.get(DEBATCH_POSITION),
            Some(&ScalarValue::Integer(position))
        );
        assert_eq!(context.get(DEBATCH_COUNT), Some(&ScalarValue::Integer(3)));
        let stream = part.sections()[0].stream().id();
        assert_matches!(
            storage.read_stream(stream).expect("read"),
            Some(_),
            "a part's Stream is kept in the Ledger"
        );
    }
}

#[test]
fn every_refused_record_is_gathered_and_the_split_fails_once_with_a_summary() {
    let ids = UuidV7Generator;
    let from = received(ids, b"one\nbad!\nthree\nworse!\nfive\n");
    let failures = whole(
        (crate::ledger::in_memory(), &ids, 64),
        &from,
        (
            &mut Lines::default(),
            Some("unit 'Lines' of 'Units'".into()),
        ),
    )
    .expect("split")
    .expect_err("all or nothing");

    assert_eq!(failures.total, 5, "every record is still split");
    let succeeded: Vec<_> = failures.succeeded.iter().map(|s| s.position).collect();
    assert_eq!(succeeded, [1, 3, 5]);
    let positions: Vec<Option<u64>> = failures.failed.iter().map(|f| f.at.position).collect();
    assert_eq!(positions, [Some(2), Some(4)]);
    for failed in &failures.failed {
        assert_eq!(failed.code, super::REFUSED);
        assert_eq!(failed.stage, "debatch");
        assert_eq!(failed.artifact.as_deref(), Some("unit 'Lines' of 'Units'"));
    }
    let said = failures.to_string();
    assert!(
        said.starts_with(
            "error: debatch: 5 records, 3 succeeded, 2 failed\n\
             error[record-refused]: the line 'bad!' is no record\n  \
             --> debatch, unit 'Lines' of 'Units', record 2"
        ),
        "{said}"
    );
    assert!(said.contains("worse!"), "{said}");
}

#[test]
fn fed_a_chunk_at_a_time_each_record_is_written_as_soon_as_it_is_complete() {
    let ids = UuidV7Generator;
    let mut lines = Lines::default();
    let mut splitting = Splitting::new((crate::ledger::in_memory(), &ids, 64), (&mut lines, None));

    splitting.feed(b"one\ntw").expect("fed");
    assert_eq!(splitting.failures.succeeded_count(), 0);
    assert!(splitting.records.capacity() > 0);
    assert_eq!(
        splitting.written(),
        1,
        "a record complete is written at once"
    );
    splitting.feed(b"o").expect("fed");
    assert_eq!(splitting.written(), 1, "an incomplete record waits");
    splitting.feed(b"\nlast").expect("fed");
    assert_eq!(splitting.written(), 2);
    let parts = splitting.end().expect("ended").expect("every record");
    let texts: Vec<String> = parts.iter().map(|(_, base)| text(base)).collect();
    assert_eq!(texts, ["one", "two", "last"]);
}
