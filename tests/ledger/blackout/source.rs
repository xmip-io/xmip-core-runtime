//! Kill a Receive worker between durable Publication and broker acknowledgement.
mod pressure;
use super::super::child_process::{ending_with_its_test, held_until_killed};
use super::super::receive_cycle::on_runtime;
use super::super::sending::{order, waiting};
use super::{Pair, STARTED, addresses, client, directory, identity, say};
pub(crate) use pressure::partial;
use xmip_core_runtime::message_path::{ReceiveCycle, carry, carry_record};

use std::path::Path;
use transport::arrived::Record;
use transport::{Acknowledgement, Transport, Verdict};
use transport_sqlite::SqliteTransport;

fn row(queue: &SqliteTransport) -> (receive::ReceivedStream, Record, Acknowledgement) {
    let mut pending = queue.receive().expect("query");
    assert_eq!(pending.len(), 1);
    let row = pending.remove(0);
    // This test deletes no row, so here a row's name is a durable record, as
    // a broker's own sequence number is; a Location's table promises none.
    let name = row.origin_uri.clone();
    let row = row.with_record(&["queue", &name]);
    let key = row.source_record().expect("a record");
    let (origin, body, ack) = row.into_parts();
    (receive::ReceivedStream::new(body, origin), key, ack)
}

pub(crate) fn record(place: &Path) {
    let storage = client(&addresses(), &identity());
    ending_with_its_test();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let queue = SqliteTransport::new(place.join("inbox.sqlite"));
        let (input, key, _pending) = row(&queue);
        let first = carry_record(runtime, pickup, gate, input, key);
        assert_eq!(
            first.cycle(),
            ReceiveCycle::Completed,
            "{:?}",
            first.arrived
        );
        assert_eq!(first.journeys.len(), 1);
        say(&format!(
            "published {}",
            first.journeys[0].journey_id().value()
        ));
        held_until_killed()
    });
}

#[test]
fn queue_redelivery_survives_receiver_and_storage_process_loss() {
    let place = directory("source-receipt");
    let mut pair = Pair::open(&place);
    pair.settled();
    SqliteTransport::new(place.join("inbox.sqlite"))
        .send("orders", b"order 42")
        .expect("enqueue");
    let receiver = pair.spawn("blackout-record");
    let id = receiver
        .heard("published ", STARTED)
        .parse()
        .expect("Journey ID");
    receiver.killed();
    pair.settled();
    pair.blackout();

    // Both disks brought back, the row delivered again is known.
    let mut again = Pair::open(&place);
    again.settled();
    let storage = again.connect();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let queue = SqliteTransport::new(place.join("inbox.sqlite"));
        let (input, key, pending) = row(&queue);
        let retry = carry_record(runtime, pickup, gate, input, key);
        assert_eq!(retry.cycle(), ReceiveCycle::Completed);
        assert_eq!(retry.journeys.len(), 0);
        pending.acknowledge(Verdict::Failed).expect("lost reply");
        assert_eq!(waiting(runtime), [xcore::XmipJourneyId::new(id)]);
    });
    drop(storage);
    again.blackout();

    let mut reopened = Pair::open(&place);
    reopened.settled();
    let storage = reopened.connect();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let original = [xcore::XmipJourneyId::new(id)];
        assert_eq!(waiting(runtime), original);
        let queue = SqliteTransport::new(place.join("inbox.sqlite"));
        let (input, key, ack) = row(&queue);
        let replay = carry_record(runtime, pickup, gate, input, key);
        assert_eq!(
            replay.cycle(),
            ReceiveCycle::Completed,
            "{:?}",
            replay.arrived
        );
        assert_eq!(replay.journeys.len(), 0, "redelivery created a Journey");
        ack.acknowledge(Verdict::Accepted).expect("acknowledge");
        assert_eq!(queue.receive().expect("query").len(), 0);
        let changed = carry_record(runtime, pickup, gate, order(99), key);
        assert_eq!(changed.cycle(), ReceiveCycle::Failed);
        assert_eq!(waiting(runtime), original);
        queue.send("orders", b"order 42").expect("another row");
        let (input, another, ack) = row(&queue);
        assert_ne!(another, key);
        let next = carry_record(runtime, pickup, gate, input, another);
        ack.acknowledge(Verdict::Accepted).expect("second row");
        assert_eq!(next.journeys.len(), 1);
        let mut elsewhere = gate.clone();
        elsewhere.location.push_str(" elsewhere");
        let other = carry_record(runtime, pickup, &elsewhere, order(42), key);
        assert_eq!(other.journeys.len(), 1);
        for _ in 0..2 {
            assert_eq!(carry(runtime, pickup, gate, order(42)).journeys.len(), 1);
        }
        assert_eq!(waiting(runtime).len(), 5);
    });
    drop(storage);
    reopened.blackout();
}

#[test]
fn ordered_checkpoint_and_journey_survive_both_storage_processes_dying() {
    use persist::storage::{
        Receipt, ReceiveInput, XmipReceiveStreams, XmipStreamChunk, XmipStreamDigest,
        XmipStreamRecord,
    };
    let place = directory("ordered-checkpoint");
    let mut pair = Pair::open(&place);
    pair.settled();
    let storage = pair.connect();
    let stream = xcore::XmipStreamId::new(1);
    let bytes = b"order".to_vec();
    let mut digest = XmipStreamDigest::default();
    digest.update(&bytes);
    let digest = digest.finish();
    let record = XmipStreamRecord {
        stream,
        chunks: 1,
        length: 5,
        digest,
        written_unix_nanos: 0,
    };
    storage
        .receive_input(ReceiveInput::Append(
            XmipStreamChunk {
                stream,
                index: 0,
                bytes: bytes.into(),
            },
            Some(record),
        ))
        .expect("stage");
    let mut publication = persist::fixture::crowd::publication(1..2);
    publication.message.facts.stream = Some(1);
    let scope = [7; 32];
    let input = XmipReceiveStreams {
        original: stream,
        converted: None,
        received: None,
        checkpoint: Some(Box::new((scope, "1000-12".into()))),
    };
    let (claims, _) = storage
        .publish_source(
            Some(Receipt {
                source: [1; 32],
                kept: std::time::Duration::from_hours(24),
            }),
            digest,
            Some(input),
            publication.into(),
        )
        .expect("commit");
    assert!(claims.is_some());
    drop(storage);
    pair.settled();
    pair.blackout();

    let mut recovered = Pair::open(&place);
    recovered.settled();
    let storage = recovered.connect();
    assert_eq!(
        storage.read_checkpoint(scope).expect("position"),
        Some(b"1000-12".to_vec())
    );
    assert_eq!(storage.read_checkpoint([8; 32]).expect("unrelated"), None);
    assert!(
        storage
            .read_journey(xcore::XmipJourneyId::new(1))
            .expect("read")
            .is_some()
    );
    drop(storage);
    recovered.blackout();
}
