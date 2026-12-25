//! Fill the receipt index and mix accepted retries with new inputs.
use super::*;
use std::io::{self, Read};
use std::sync::atomic::{AtomicU64, Ordering};
use xcore::StreamId;
use xmip_core_runtime::message_path::Runtime;

struct Sequence(AtomicU64);

impl Sequence {
    fn stream(&self) -> StreamId {
        StreamId::new(u128::from(self.0.load(Ordering::Relaxed)))
    }
}

impl xcore::IdGenerator for Sequence {
    fn next_u128(&self) -> u128 {
        u128::from(self.0.fetch_add(1, Ordering::Relaxed))
    }
}

// One chunk and one lookahead. On the third read the first chunk is durable.
struct Probe {
    remaining: usize,
    interrupt: bool,
}

impl Read for Probe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 && !buf.is_empty() {
            if !self.interrupt {
                return Err(io::Error::other("full Ledger read past the lookahead"));
            }
            say("staged input");
            held_until_killed()
        }
        let count = buf.len().min(self.remaining);
        buf[..count].fill(7);
        self.remaining -= count;
        Ok(count)
    }
}

fn probe(interrupt: bool) -> receive::ReceivedStream {
    receive::ReceivedStream::new(
        Probe {
            remaining: 4,
            interrupt,
        },
        "tcp://127.0.0.1:1",
    )
}

// Simulate a completed conversion awaiting its Message while another
// input is still arriving. Both are private when this worker is killed.
fn converted(storage: &dyn persist::storage::XmipStorage) {
    use persist::storage::{ReceiveInput, StreamChunk, StreamDigest, StreamRecord};
    let stream = StreamId::new(499);
    let bytes = b"converted".to_vec();
    let mut digest = StreamDigest::default();
    digest.update(&bytes);
    let end = StreamRecord {
        stream,
        chunks: 1,
        length: bytes.len() as u64,
        digest: digest.finish(),
        written_unix_nanos: 0,
    };
    let chunk = StreamChunk {
        stream,
        index: 0,
        bytes,
    };
    storage
        .receive_input(ReceiveInput::Append(chunk, Some(end), None))
        .expect("private conversion");
}

pub(crate) fn partial() {
    let storage = client(&addresses(), &identity());
    ending_with_its_test();
    converted(storage.as_ref());
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        let ids = Sequence(AtomicU64::new(500));
        let runtime = Runtime {
            ids: &ids,
            ..*runtime
        };
        let result = carry_record(&runtime, pickup, gate, probe(true), [2; 32]);
        panic!("ended before interruption: {:?}", result.arrived);
    });
}

#[test]
fn backpressure_and_private_cleanup_survive_sustained_redelivery_and_blackout() {
    let place = directory("source-pressure");
    let ids = Sequence(AtomicU64::new(1000));
    let interrupted = StreamId::new(500);
    let original = ids.stream();
    let mut expected = Vec::new();
    // An immediate restart preserves the private copy. A second restart
    // after simulated downtime rebases Storage's monotonic clock at open.
    for pass in 0..3 {
        let mut pair = Pair::start_stores(
            &place,
            [0, 1],
            super::super::Authority::new(),
            None,
            if pass == 2 {
                "blackout-aged"
            } else {
                "blackout-limited"
            },
        );
        pair.settled();
        let storage = pair.connect();
        if pass == 0 {
            let worker = pair.spawn("blackout-partial");
            worker.heard("staged ", STARTED);
            worker.killed();
        }
        on_runtime(&storage, 2, |runtime, pickup, gate| {
            let runtime = Runtime {
                ids: &ids,
                ..*runtime
            };
            if pass == 0 {
                let first = carry_record(&runtime, pickup, gate, order(42), [7; 32]);
                assert_eq!(first.journeys.len(), 1);
                expected.push(first.journeys[0].journey_id());
            }
            for key in 20..52 {
                let fresh = ids.stream();
                let blocked = carry_record(&runtime, pickup, gate, probe(false), [key; 32]);
                assert_eq!(blocked.cycle(), ReceiveCycle::Failed);
                assert!(
                    format!("{:?}", blocked.arrived).contains("receipt limit"),
                    "{:?}",
                    blocked.arrived
                );
                let duplicate = ids.stream();
                let retry = carry_record(&runtime, pickup, gate, order(42), [7; 32]);
                assert_eq!(retry.cycle(), ReceiveCycle::Completed);
                assert_eq!(retry.journeys.len(), 0);
                for stream in [fresh, duplicate] {
                    assert!(storage.read_stream(stream).expect("record").is_none());
                    assert!(storage.read_chunk(stream, 0).expect("chunk").is_none());
                }
            }
            assert_eq!(waiting(&runtime), expected);
        });
        assert!(storage.read_stream(original).expect("published").is_some());
        assert_eq!(
            storage.read_chunk(interrupted, 0).expect("sweep").is_some(),
            pass != 2
        );
        let prepared = StreamId::new(499);
        assert_eq!(
            storage.read_stream(prepared).expect("prepared").is_some(),
            pass != 2
        );
        assert_eq!(
            storage
                .read_chunk(prepared, 0)
                .expect("conversion")
                .is_some(),
            pass != 2
        );
        // A Stream ID alone is insufficient authority for legacy recovery.
        storage
            .receive_input(persist::storage::ReceiveInput::Reindex(
                xcore::MessageId::new(42),
                original,
            ))
            .expect("no private child");
        drop(storage);
        pair.settled();
        pair.blackout();
    }
    let mut reopened = Pair::open(&place);
    reopened.settled();
    let storage = reopened.connect();
    on_runtime(&storage, 2, |runtime, pickup, gate| {
        assert_eq!(waiting(runtime), expected);
        for key in 20..52 {
            let next = carry_record(runtime, pickup, gate, order(u32::from(key)), [key; 32]);
            assert_eq!(next.journeys.len(), 1);
            expected.push(next.journeys[0].journey_id());
        }
        let actual = waiting(runtime);
        assert_eq!(actual.len(), expected.len());
        assert!(expected.iter().all(|id| actual.contains(id)));
    });
    drop(storage);
    reopened.blackout();
}
