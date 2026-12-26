//! Kill a Receive worker between durable Publication and broker acknowledgement.
mod pressure;
use super::super::child_process::{ending_with_its_test, held_until_killed};
use super::super::receive_cycle::on_runtime;
use super::super::sending::{order, waiting};
use super::{Pair, STARTED, addresses, client, directory, identity, say};
pub(crate) use pressure::partial;
use xmip_core_runtime::message_path::{ReceiveCycle, carry, carry_record};

use std::path::Path;
use transport::{Acknowledgement, Transport, Verdict};
use transport_sqlite::SqliteTransport;

fn row(queue: &SqliteTransport) -> (receive::ReceivedStream, [u8; 32], Acknowledgement) {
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

    // Bring both disks back with room only for the existing receipt.
    let mut full = Pair::start_stores(
        &place,
        [0, 1],
        super::Authority::new(),
        None,
        "blackout-limited",
    );
    full.settled();
    let storage = full.connect();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let queue = SqliteTransport::new(place.join("inbox.sqlite"));
        let (input, key, pending) = row(&queue);
        let retry = carry_record(runtime, pickup, gate, input, key);
        assert_eq!(retry.cycle(), ReceiveCycle::Completed);
        assert_eq!(retry.journeys.len(), 0);
        pending.acknowledge(Verdict::Failed).expect("lost reply");
        let blocked = carry_record(runtime, pickup, gate, order(43), [9; 32]);
        assert_eq!(
            blocked.cycle(),
            ReceiveCycle::Failed,
            "{:?}",
            blocked.arrived
        );
        assert_eq!(waiting(runtime), [xcore::JourneyId::new(id)]);
    });
    drop(storage);
    full.blackout();

    let mut reopened = Pair::open(&place);
    reopened.settled();
    let storage = reopened.connect();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let original = [xcore::JourneyId::new(id)];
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
        assert_eq!(replay.journeys.len(), 0, "redelivery opened a Journey");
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
    use persist::storage::{ReceiveInput, ReceiveStreams, StreamChunk, StreamDigest, StreamRecord};
    let place = directory("ordered-checkpoint");
    let mut pair = Pair::open(&place);
    pair.settled();
    let storage = pair.connect();
    let stream = xcore::StreamId::new(1);
    let bytes = b"order".to_vec();
    let mut digest = StreamDigest::default();
    digest.update(&bytes);
    let digest = digest.finish();
    let record = StreamRecord {
        stream,
        chunks: 1,
        length: 5,
        digest,
        written_unix_nanos: 0,
    };
    storage
        .receive_input(ReceiveInput::Append(
            StreamChunk {
                stream,
                index: 0,
                bytes,
            },
            Some(record),
            None,
        ))
        .expect("stage");
    let mut publication = persist::fixture::crowd::publication(1..2);
    publication.message.facts.stream = Some(1);
    let scope = [7; 32];
    let input = ReceiveStreams {
        original: stream,
        converted: None,
        received: None,
        checkpoint: Some(Box::new((scope, "1000-12".into()))),
    };
    let (claims, _) = storage
        .publish_source(Some([1; 32]), digest, Some(input), publication.into())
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
            .read_journey(xcore::JourneyId::new(1))
            .expect("read")
            .is_some()
    );
    drop(storage);
    recovered.blackout();
}
