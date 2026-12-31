//! Recovery between a destination answer and the Ledger hand-on.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use journey::XmipJourneyState;
use transport::TransportError;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::receive_cycle::{node, on_node, on_runtime};
use super::sending::{
    dispatching, entries, interleaving, journey, onward, order, out, sender, taking, took, waiting,
};

/// Sent, and Storage answers its hand-on only the third time it is asked,
/// as a primary stopping before its successor serves: asked again under the
/// same claim, it completes the one pass, and nothing is sent again.
#[test]
fn a_hand_on_no_storage_node_answers_is_asked_again_under_its_claim() {
    let (failing, storage) = interleaving();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            failing.fail(Operation::HandOn, 2);
            let (id, _) = dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "completed");
                id
            });
            let sends = entries(storage.as_ref(), id);
            let sends = sends.iter().filter(|e| e.action == "send");
            assert_eq!(sends.count(), 1, "one pass");
            assert_eq!(failing.asked_times(Operation::HandOn), 3);
            assert_eq!(took(&taken), ["order 1"]);
        },
    );
}

/// A claim whose answer was lost is asked again under its token, so the one
/// Storage holds is answered, and nothing waits for it to lapse.
#[test]
fn a_claim_no_storage_node_answers_is_asked_again_and_holds_nothing_up() {
    let (failing, storage) = interleaving();
    let id = on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        carry(runtime, pickup, gate, order(1)).journeys[0].journey_id()
    });
    let (far, taken) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_lease = Duration::from_secs(30);
    let began = Instant::now();
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        failing.lose_claims(2);
        dispatching(runtime, |told| told.wait_for(id, "completed"));
    });
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "no lease waited out"
    );
    assert_eq!(took(&taken), ["order 1"]);
}

/// Acknowledged by the destination, and Storage answers no hand-on for a
/// lease. Reclaim the Journey and retry its completion without another
/// Stream.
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
            failing.fail(Operation::HandOn, u32::MAX);
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "unwritten");
                failing.heal();
                told.wait_for(id, "completed");
                let sent = journey(storage.as_ref(), id);
                assert_eq!(sent.state(), XmipJourneyState::Completed);
                let sends = entries(storage.as_ref(), id);
                let sends = sends.iter().filter(|e| e.action == "send");
                assert_eq!(sends.count(), 1, "the pass written, alone");
                assert_eq!(took(&taken), ["order 1"]);
                assert_eq!(sent.attempts().tries, 1);
                let figures = &runtime.send.figures()["Out"];
                assert_eq!((figures.sent, figures.sent_streams), (1, 1));
                assert_eq!(waiting(runtime), [] as [XmipJourneyId; 0]);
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
            failing.fail(Operation::HandOn, u32::MAX);
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "unwritten");
                failing.heal();
                told.wait_for(id, "completed");
                assert_eq!(calls.load(Ordering::Relaxed), 2);
                assert_eq!(took(&taken), ["order 1"]);
            });
        },
    );
}
