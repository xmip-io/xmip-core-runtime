//! A cached head carries its disk barrier. A failed barrier is never
//! promoted to a durable head, and the next check asks Storage again.

use std::mem::DropGuard;
use std::sync::Arc;
use std::time::Instant;

use persist::storage::XmipStorage;
use route::Subscriber;
use xmip_core_runtime::fixture::{Failing, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::sequence::{self, Stands};
use xmip_core_runtime::tuning::Tuning;

use super::claim_ahead::hooked;
use super::receive_cycle::{Sender, node, on_working_node};
use super::sending::{PATIENCE, onward, order, sent_elsewhere};

fn ordered(storage: &Arc<dyn XmipStorage>) -> ([journey::XmipJourneyStanding; 2], u128) {
    let receiving = Sender {
        sends: Sends::default(),
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    on_working_node(
        storage,
        (CHUNK, &onward()),
        (receiving, Vec::new()),
        |runtime, pickup, gate| {
            let journeys = [0, 1]
                .map(|number| carry(runtime, pickup, gate, order(number)).journeys[0].clone());
            (
                journeys,
                runtime.send.queue(&Subscriber::SendPort("Out".to_string())),
            )
        },
    )
}

fn checked(fail: bool) {
    let (storage, hooks) = hooked();
    let (journeys, send_queue) = ordered(&storage);
    let next = journeys[1].received.as_ref().expect("received");
    let (queue, member) = (next.sequences[0], next.origin);
    let reads = Failing::over(Arc::clone(&storage));
    let holding = Arc::clone(&hooks);
    reads.after(Operation::Claim, Box::new(move || holding.hold_syncs()));
    let releasing = Arc::clone(&hooks);
    let _release = DropGuard::new((), move |()| releasing.release_syncs());
    let sending: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&reads);
    let first = journeys[0].journey_id();
    let sent = std::thread::spawn(move || sent_elsewhere(sending.as_ref(), send_queue, first));
    assert!(hooks.wait_held(PATIENCE), "the predecessor's sync is held");
    let deadline = Instant::now() + PATIENCE;
    let proof = loop {
        match sequence::stands(reads.as_ref(), queue, member).expect("head read") {
            Stands::Heads(Some(proof)) => break proof,
            Stands::Heads(None) => panic!("a head still waiting for its disk"),
            Stands::Behind(_) => {
                assert!(
                    Instant::now() < deadline,
                    "the predecessor's hand-on readable"
                );
                std::thread::yield_now();
            }
        }
    };
    assert_eq!(proof.told(), None);
    let before = reads.asked_times(Operation::ReadHeld);
    assert!(matches!(
        sequence::stands(reads.as_ref(), queue, member),
        Ok(Stands::Heads(Some(_)))
    ));
    assert_eq!(
        reads.asked_times(Operation::ReadHeld),
        before,
        "proof reused"
    );
    hooks.fail_syncs(fail);
    hooks.release_syncs();
    assert_eq!(proof.wait().is_err(), fail);
    let sent = sent.join();
    if fail {
        let next = sequence::stands(reads.as_ref(), queue, member);
        assert_eq!(
            reads.asked_times(Operation::ReadHeld),
            before + 1,
            "failed proof forgotten"
        );
        assert!(
            !matches!(next, Ok(Stands::Heads(None))),
            "failure never becomes durable"
        );
    } else {
        sent.expect("the predecessor's hand-on");
        assert!(matches!(
            sequence::stands(reads.as_ref(), queue, member),
            Ok(Stands::Heads(None))
        ));
        assert_eq!(
            reads.asked_times(Operation::ReadHeld),
            before,
            "promoted without a read"
        );
    }
}

#[test]
fn a_head_proof_is_reused_and_only_promoted_after_its_sync() {
    checked(false);
}

#[test]
fn a_failed_head_proof_is_forgotten_and_never_promoted() {
    checked(true);
}

#[test]
fn an_observed_wait_is_reused_but_never_authorizes_a_send() {
    let (storage, _) = hooked();
    let (journeys, send_queue) = ordered(&storage);
    let next = journeys[1].received.as_ref().expect("received");
    let reads = Failing::over(Arc::clone(&storage));
    let Stands::Behind(position) =
        sequence::stands(reads.as_ref(), next.sequences[0], next.origin).expect("a head read")
    else {
        panic!("the first still holds its sequence")
    };
    let before = reads.asked_times(Operation::ReadHeld);
    sent_elsewhere(storage.as_ref(), send_queue, journeys[0].journey_id());
    let waits = sequence::behind(reads.as_ref(), &journeys[1]).expect("observed wait");
    assert_eq!(waits, [position]);
    assert_eq!(
        reads.asked_times(Operation::ReadHeld),
        before,
        "read reused"
    );
    let moved = storage
        .wait_queues(
            &waits,
            (PATIENCE, 0),
            &Arc::new(persist::storage::Waiter::default()),
        )
        .expect("a stale wait is answered at once");
    assert!(moved.iter().any(|one| one.position.at > position.at));
    assert!(
        sequence::may_go(reads.as_ref(), &journeys[1])
            .expect("checked again")
            .is_some()
    );
    assert!(
        reads.asked_times(Operation::ReadHeld) > before,
        "permission read afresh"
    );
}
