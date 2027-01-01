//! The bytes that came in are kept by the Xmip Stream made of them, where
//! they are one chunk: no gate and no send on the node reads them back from
//! Xmip Storage (closed problem 745). A longer one is read back a chunk at a
//! time and is never held whole. What an arrival takes, and what a node holds
//! for a Xmip Message it has carried, is said as it is measured.

use std::io::Cursor;
use std::time::{Duration, Instant};

use message::XmipMessage;
use receive::ReceivedStream;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{Carried, carry};
use xmip_core_runtime::outcome::Arrived;

use super::bounded::alone;
use super::loopback::over_the_wire;
use super::receive_cycle::{node, on_node, on_runtime};
use super::sending::{PATIENCE, dispatching, interleaving, memory, onward, out, sender, taking};
use super::{directory, test_node};

/// How often each length is carried for its time.
const TIMES: usize = 200;
/// How often each length is carried before its time is taken.
const WARM: usize = 50;
/// What a node may hold for a Message beside its bytes: its context, its
/// identity and its routing, and a share of what Xmip Storage buffers.
const BESIDE: usize = 8 * 1024;
/// How many Messages are held at once for what one holds.
const CARRIED: usize = 32;

fn content(length: usize) -> Vec<u8> {
    (0..=250).cycle().take(length).collect()
}

fn received(length: usize) -> ReceivedStream {
    ReceivedStream::new(Cursor::new(content(length)), "tcp://127.0.0.1:1")
}

#[test]
fn a_stream_of_one_chunk_is_read_by_a_gate_and_sent_without_a_read_of_storage() {
    // Two chunks, and that no third follows.
    for (length, reads) in [(0, 0), (2048, 0), (CHUNK, 0), (CHUNK + 1, 3)] {
        let (asked, storage) = interleaving();
        let (far, taken) = FarEnd::answering(taking());
        let sending = sender(node(), far, out(|_| {}));
        on_node(
            &storage,
            (CHUNK, &onward()),
            sending,
            |runtime, pickup, gate| {
                let carried = carry(runtime, pickup, gate, received(length));
                let id = carried.journeys[0].journey_id();
                dispatching(runtime, |told| told.wait_for(id, "completed"));
            },
        );
        assert_eq!(*taken.lock().expect("taken"), [content(length)]);
        let read = asked.asked_times(Operation::ReadChunk);
        assert_eq!(read, reads, "{length} bytes");
    }
}

#[test]
fn what_an_arrival_takes_and_a_node_holds() {
    alone(
        "bytes_kept::what_an_arrival_takes_and_a_node_holds",
        measured,
    );
}

fn measured() {
    let place = directory("bytes-kept");
    // A disk's sync would hide the time; the allocator counts a storage in
    // memory as what the node holds.
    let (local, node) = (memory(), test_node(&place));
    let (_host, wire) = over_the_wire(&memory(), PATIENCE);
    for length in [300, 2048, 16 * 1024, CHUNK, 4 * CHUNK] {
        let [time, wired] = [&local, &wire].map(|storage| {
            on_runtime(storage, CHUNK, |runtime, pickup, gate| {
                let mut times: Vec<Duration> = (0..WARM + TIMES)
                    .map(|_| {
                        let received = received(length);
                        let begun = Instant::now();
                        let message = routed(carry(runtime, pickup, gate, received));
                        // A gate reads it whole: what a contract or a path does.
                        let read = message.sections()[0].stream().load().expect("read").len();
                        let took = begun.elapsed();
                        assert_eq!(read, length);
                        took
                    })
                    .skip(WARM)
                    .collect();
                times.sort_unstable();
                times[TIMES / 2]
            })
        });
        let (held, most) = on_runtime(&node, CHUNK, |runtime, pickup, gate| {
            let one = || routed(carry(runtime, pickup, gate, received(length)));
            drop(one());
            let before = xcore::held::now();
            let (most, kept) =
                xcore::held::above(|| (0..CARRIED).map(|_| one()).collect::<Vec<_>>());
            let held = xcore::held::now().saturating_sub(before) / kept.len();
            (held, most)
        });
        let bytes = if length > CHUNK { 0 } else { length };
        assert!(held <= bytes + BESIDE, "{held} for {length} bytes");
        eprintln!(
            "BYTES KEPT {length}: {time:?} for an arrival read whole, {wired:?} \
             with Xmip Storage over loopback, {held} held for each \
             Message carried, {most} at most for {CARRIED}"
        );
    }
}

fn routed(carried: Carried) -> XmipMessage {
    let Arrived::Routed { message, .. } = carried.arrived else {
        panic!("routed");
    };
    message
}
