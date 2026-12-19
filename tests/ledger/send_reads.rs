//! A sequence hand-over reads its queue entry once, under its claim.
//! Refusing a separate single-place read must not stop or rescan the
//! backlog. Identity, failure and due time come from the claimed read.

use std::time::Duration;

use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::tuning::Tuning;

use super::receive_cycle::{Sender, node, on_node, on_working_node};
use super::sending::{dispatching, interleaving, onward, order, out, sender, taking, took};

#[test]
fn a_sequence_hands_over_without_reading_each_place_before_its_claim() {
    const COUNT: u32 = 32;
    let (reads, storage) = interleaving();
    let receiving = Sender {
        sends: Sends::default(),
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    let ids = on_working_node(
        &storage,
        (CHUNK, &onward()),
        (receiving, Vec::new()),
        |runtime, pickup, gate| {
            assert!(!gate.points.is_empty(), "the Location's sequence");
            (0..COUNT)
                .map(|number| carry(runtime, pickup, gate, order(number)).journeys[0].journey_id())
                .collect::<Vec<_>>()
        },
    );
    reads.fail(Operation::ReadPlace, u32::MAX);
    let (far, taken) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_scan = Duration::from_mins(10);
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |told| {
            for id in &ids {
                told.wait_for(*id, "completed");
            }
        });
    });
    assert_eq!(
        took(&taken),
        (0..COUNT)
            .map(|number| format!("order {number}"))
            .collect::<Vec<_>>(),
        "every Message, in sequence"
    );
    assert_eq!(
        reads.asked_times(Operation::ReadPlace),
        0,
        "no redundant fetch"
    );
    assert_eq!(reads.asked_times(Operation::ReadClaimed), u64::from(COUNT));
    assert_eq!(reads.asked_times(Operation::Claim), u64::from(COUNT));
    assert_eq!(
        reads.asked_times(Operation::ReadSecond),
        0,
        "the head read already identified its immediate successor"
    );
}
