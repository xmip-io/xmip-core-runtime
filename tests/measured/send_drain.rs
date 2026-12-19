//! A backlog sent behind one Receive Location's sequence, measured (open
//! problem 328; ADR-0018, amendment 2026-12-05): 2,000 Streams of one
//! Location queued for the Send Port `Out` over Xmip Storage served on
//! loopback, then sent, each behind the one ahead of it in the Location's
//! sequence, and in the same rounds side by side, as a Location whose
//! Correlation gives every Stream a key of its own sends them. A
//! sequence's next is at the far end within a millisecond of the one ahead
//! of it, the fastest of five drains; and the processor time the whole
//! program runs a Message kept in its sequence is under one and a half times what it runs
//! one side by side. Until 2026-12-05 each next read its queue whole, and
//! each Message waiting its turn was claimed and given back at every pass:
//! through a node on a laptop's Linux, 5.6 to 6.6 ms of processor time a
//! file in order against 0.8 side by side. On the same laptop this program
//! sends a next in 290 µs, and runs 781 µs a Message in order against 466
//! side by side: each in order asks Xmip Storage about five reads and two
//! waits more, each over the wire here (open problem 332).

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use xcore::latency::spread;
use xcore::processor_time::ProcessorTime;
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

use super::loopback::over_the_wire;
use super::receive_cycle::{node, on_working_node};
use super::sending::{PATIENCE, dispatching, memory, onward, order, out, sender};

/// The Messages of a backlog.
const COUNT: u32 = 2_000;

/// The drains each figure is the fastest of.
const DRAINS: usize = 5;

/// How a backlog's Streams are carried.
#[derive(Clone, Copy, PartialEq)]
enum Carried {
    /// Kept in their Location's sequence: one sent at a time.
    InOrder,
    /// Each a sequence of its own.
    SideBySide,
}

/// What a drain took: from the send step's start to the far end's answer
/// to its last Message, and the processor time the program ran meanwhile.
struct Drained {
    took: Duration,
    ran: Duration,
}

/// [`COUNT`] Streams of one Receive Location carried into `Out`'s queue
/// over Xmip Storage on loopback as `carried` says, and then sent, each
/// next found as the one ahead of it ends, never by a scan.
fn drained(carried: Carried) -> Drained {
    let beneath = memory();
    let (_served, storage) = over_the_wire(&beneath, PATIENCE);
    let (last, answered_last) = mpsc::channel();
    let answered = AtomicU32::new(0);
    let (far, _taken) = FarEnd::answering(Box::new(move |_| {
        if answered.fetch_add(1, Ordering::Relaxed) + 1 == COUNT {
            last.send(()).expect("the drain waits for its last");
        }
        Ok(())
    }));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_scan = Duration::from_mins(10);
    let subscriptions = onward();
    let runs = (sending, Vec::new());
    on_working_node(
        &storage,
        (CHUNK, &subscriptions),
        runs,
        |runtime, pickup, gate| {
            let mut gate = gate.clone();
            if carried == Carried::SideBySide {
                gate.points.clear();
            }
            assert_eq!(
                gate.points.is_empty(),
                carried == Carried::SideBySide,
                "the Location's own sequence where in order"
            );
            for number in 0..COUNT {
                let cycle = carry(runtime, pickup, &gate, order(number)).cycle();
                assert_eq!(cycle, ReceiveCycle::Completed, "order {number}");
            }
            let (ran, began) = (ProcessorTime::process(), Instant::now());
            let (drained, _closed) = dispatching(runtime, |_| {
                answered_last
                    .recv_timeout(PATIENCE)
                    .expect("the backlog was sent");
                Drained {
                    took: began.elapsed(),
                    ran: ran.elapsed(),
                }
            });
            drained
        },
    )
}

#[test]
fn two_thousand_behind_one_sequence_are_sent_each_next_under_a_millisecond() {
    let next: Vec<Duration> = (0..DRAINS)
        .map(|_| drained(Carried::InOrder).took / COUNT)
        .collect();
    let held = spread("a sequence's next of 2,000 sent", next).fastest_of_five;
    assert!(
        held < Duration::from_millis(1),
        "{held:?} a sequence's next"
    );
}

#[test]
fn a_message_kept_in_its_sequence_costs_under_one_and_a_half_times_one_side_by_side() {
    ProcessorTime::calibrate();
    let (mut kept, mut beside) = (Vec::new(), Vec::new());
    for _ in 0..DRAINS {
        kept.push(drained(Carried::InOrder).ran / COUNT);
        beside.push(drained(Carried::SideBySide).ran / COUNT);
    }
    let kept = spread("processor time a Message of 2,000 in order", kept).fastest_of_five;
    let beside = spread("processor time a Message of 2,000 side by side", beside).fastest_of_five;
    assert!(
        kept * 2 < beside * 3,
        "{kept:?} a Message in order against {beside:?} side by side"
    );
}
