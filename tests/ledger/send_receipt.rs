//! Recovery between a destination answer and the Ledger hand-on.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use journey::JourneyState;
use transport::TransportError;
use xcore::JourneyId;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::receive_cycle::{node, on_node};
use super::sending::{
    dispatching, interleaving, journey, onward, order, out, sender, taking, took, waiting,
};

/// Acknowledged by the destination before Storage fails twice. Reclaim
/// the Journey and retry its completion without another Stream.
#[test]
fn retry_only_completion_after_the_destination_confirms() {
    let (failing, storage) = interleaving();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            failing.fail(Operation::HandOn, 2);
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "unwritten");
                told.wait_for(id, "completed");
                let sent = journey(storage.as_ref(), id);
                assert_eq!(sent.state, JourneyState::Completed);
                let sends = sent.entries().iter().filter(|e| e.action == "send");
                assert_eq!(sends.count(), 1, "the pass written, alone");
                assert_eq!(took(&taken), ["order 1"]);
                assert_eq!(sent.attempts.tries, 1);
                assert_eq!(failing.asked_times(Operation::HandOn), 3);
                let figures = &runtime.send.figures()["Out"];
                assert_eq!((figures.sent, figures.sent_streams), (1, 1));
                assert_eq!(waiting(runtime), [] as [JourneyId; 0]);
            });
        },
    );
}

#[test]
fn an_unwritten_refusal_is_no_receipt() {
    let (failing, storage) = interleaving();
    let calls = Arc::new(AtomicU32::new(0));
    let attempts = Arc::clone(&calls);
    let (far, taken) = FarEnd::answering(Box::new(move |_| {
        if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(TransportError {
                message: "refused".into(),
                retryable: false,
            });
        }
        Ok(())
    }));
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            failing.fail(Operation::HandOn, 1);
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "unwritten");
                told.wait_for(id, "completed");
                assert_eq!(calls.load(Ordering::Relaxed), 2);
                assert_eq!(took(&taken), ["order 1"]);
            });
        },
    );
}
