//! Another writer landing between a read of a Message and the claim taken
//! to act on it (`runtime-model.md` section 3, *A claim is not ordering*),
//! placed there by Xmip Storage that lets it in first
//! (`xmip_core_runtime::fixture::Failing::before`), never by timing:
//!
//! - an operator's Resume that read a Message Failed, while another node
//!   retried and sent it before the claim, is refused in words and writes
//!   nothing: the Message stays Completed and is not sent again;
//! - a scan of a Sequential Send Port that read a Message waiting, while
//!   another node sent it and let go of its place before the claim, does
//!   not send it a second time;
//! - a Publication whose answer was lost, asked again after its claim
//!   lapsed and another node sent its Message, writes nothing back and
//!   sends nothing from here: the Message stays Completed, out of its
//!   queue, delivered once.

use action::Act;
use journey::XmipJourneyState;
use route::Subscriber;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::receive_cycle::{node, on_node, on_runtime};
use super::sending::{
    Pinned, dispatching, interleaving, journey, onward, order, out, refusing, sender,
    sent_elsewhere, taking, telling, took, waiting,
};

#[test]
fn a_retry_of_a_message_another_writer_moved_after_it_was_read_is_refused_and_writes_nothing() {
    let (interleaved, storage) = interleaving();
    let (far, taken) = FarEnd::answering(refusing("the far end refused it", false));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            let ((), _) = dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
            });
            let id = waiting(runtime)[0];
            let queue = runtime.send.queue(&Subscriber::SendPort("Out".to_string()));
            let elsewhere = std::sync::Arc::clone(&storage);
            interleaved.before(
                Operation::Claim,
                Box::new(move || sent_elsewhere(elsewhere.as_ref(), queue, id)),
            );

            let acted = runtime.send.act(&id.to_string(), Act::Resume, "alice");

            let said = acted.expect_err("refused");
            assert!(
                said.starts_with("REFUSED") && said.contains("changed"),
                "{said}"
            );
            assert_eq!(
                journey(storage.as_ref(), id).state(),
                XmipJourneyState::Completed,
                "the other writer's state stands"
            );
            assert!(waiting(runtime).is_empty(), "not put back in its queue");
        },
    );
    assert!(took(&taken).is_empty(), "never sent from here");
}

#[test]
fn a_sequential_scan_never_sends_a_message_another_node_sent_between_its_read_and_its_claim() {
    let (interleaved, storage) = interleaving();
    // Published by a node that sends nothing: nothing is claimed at the
    // Publication, so the scan is the first to take each.
    let ids = on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        [1, 2].map(|number| carry(runtime, pickup, gate, order(number)).journeys[0].journey_id())
    });
    let (far, taken) = FarEnd::answering(taking());
    let sequential = out(|port| {
        super::sending::in_order(configure::OnFailure::Block)(port);
    });
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, sequential),
        |runtime, _, _| {
            let queue = runtime.send.queue(&Subscriber::SendPort("Out".to_string()));
            let elsewhere = std::sync::Arc::clone(&storage);
            let first = ids[0];
            interleaved.before(
                Operation::Claim,
                Box::new(move || sent_elsewhere(elsewhere.as_ref(), queue, first)),
            );
            dispatching(runtime, |told| told.wait_for(ids[1], "completed"));
            assert_eq!(
                journey(storage.as_ref(), ids[0]).state(),
                XmipJourneyState::Completed
            );
        },
    );
    assert_eq!(
        took(&taken),
        ["order 2"],
        "the first went once, from elsewhere"
    );
}

#[test]
fn a_publication_asked_again_after_a_lost_answer_never_resends_what_another_node_sent() {
    let clock = std::sync::Arc::new(Pinned::default());
    let failing = xmip_core_runtime::fixture::Failing::over(telling(&clock));
    let storage: std::sync::Arc<dyn persist::storage::XmipStorage> =
        std::sync::Arc::<xmip_core_runtime::fixture::Failing>::clone(&failing);
    let (far, taken) = FarEnd::answering(taking());
    let id = on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            let queue = runtime.send.queue(&Subscriber::SendPort("Out".to_string()));
            // Between the write and its lost answer the Publication's claim
            // lapses, and another node sends its Message.
            let elsewhere = std::sync::Arc::clone(&storage);
            let lapsing = std::sync::Arc::clone(&clock);
            failing.lose_answer(Box::new(move || {
                lapsing.pass(std::time::Duration::from_mins(1));
                let read = elsewhere.read_held(queue, 0, 1).expect("read");
                sent_elsewhere(elsewhere.as_ref(), queue, read.held[0].hold.journey);
            }));
            // The send step dispatches only once the Publication has
            // answered: it scans as it starts, and a scan of this node's
            // between the clock passing and the other node's claim takes
            // the lapsed claim first, as one started beside the
            // Publication did under load.
            let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
            assert!(!runtime.send.holds(id), "not this node's to send");
            // Whatever the Publication handed on is sent now.
            dispatching(runtime, |_| {});
            assert!(waiting(runtime).is_empty(), "not queued again");
            id
        },
    );
    assert_eq!(
        journey(storage.as_ref(), id).state(),
        XmipJourneyState::Completed,
        "the other node's send stands"
    );
    assert!(took(&taken).is_empty(), "never sent from here");
}
