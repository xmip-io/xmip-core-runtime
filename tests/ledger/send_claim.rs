//! A send whose claim stops being surely this node's while it runs
//! (`runtime-model.md` section 10, *Corrected 2026-10-06*): a Send Port of
//! two Send Locations failing over, the first holding its send until the
//! test lets it go and then refusing it, so whether the second is tried
//! says whether the pass went on.
//!
//! - a claim lost while the Message is read for its send starts no send:
//!   the claim is asked again at the edge, after the read, before the
//!   transport;
//! - a renewal that finds the claim another's — it lapsed on the Storage
//!   node's clock and another node took the Message up — stops the pass: the
//!   second Location is never tried, nothing is written, the loss is
//!   counted at the Port;
//! - a renewal Xmip Storage does not answer leaves the claim unconfirmed,
//!   shown at the Port, and attempts stop once a lease has passed since it
//!   was last confirmed; answered again, the Message goes on, sent once,
//!   its hop naming the Send Location its failover took and its Send Port
//!   (open problem 445).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use journey::XmipJourneyState;
use persist::storage::{Ask, Query, Step, XmipStorage};
use transport::TransportError;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::{Answer, Failing, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::sending::Sends;

use super::receive_cycle::{Sender, node, on_node};
use super::sending::{
    Pinned, dispatching, guards, interleaving, journey, onward, order, out, quick, sender, taking,
    telling, took, until,
};

/// A far end that says it was reached, holds its send until `go`, and
/// then refuses it for good.
fn held_up(reached: &Arc<AtomicBool>, go: &Arc<AtomicBool>) -> Answer {
    let (reached, go) = (Arc::clone(reached), Arc::clone(go));
    Box::new(move |_| {
        reached.store(true, Ordering::SeqCst);
        until(|| go.load(Ordering::SeqCst), "the send let go");
        Err(TransportError {
            message: "refused once let go".to_string(),
            retryable: false,
        })
    })
}

/// The test node sending `Out` to `first`, failing over to `second`.
fn failing_over(first: FarEnd, second: FarEnd) -> Sender {
    let port = out(|port| {
        port.send_locations = vec!["First".to_string(), "Second".to_string()];
        port.failover = Some(configure::Failover::Next);
    });
    let ports = vec![port];
    Sender {
        sends: Sends {
            locations: vec![first.at("First"), second.at("Second")],
            guards: guards(&ports),
            ports,
            groups: Vec::new(),
            points: Vec::new(),
            steps: Vec::new(),
            encodings: std::collections::BTreeMap::new(),
        },
        tuning: quick(),
        node: node(),
        audit: None,
    }
}

/// The Message of the Journey `id` taken up by another node once its claim lapsed on
/// `clock`: moved on past every renewal that lands meanwhile.
fn taken_over(clock: &Pinned, storage: &dyn XmipStorage, id: XmipJourneyId) {
    let other = configure::fixture::test_cluster().node_scope(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        clock.pass(Duration::from_secs(1));
        let lease = Duration::from_mins(1);
        if storage
            .claim(id, &other, 0x07e5, lease)
            .expect("asked")
            .is_some()
        {
            return;
        }
        assert!(Instant::now() < deadline, "never taken over");
    }
}

/// The Send Port and the Send Location the Message of the Journey `id` was
/// sent through, as its hops keep them.
pub(super) fn sent_through(storage: &dyn XmipStorage, id: XmipJourneyId) -> Vec<(String, String)> {
    let message = journey(storage, id).message().message_id.value();
    let query = Query {
        ask: Ask::HopsOf { message },
        most: 8,
        newest_first: false,
    };
    storage
        .query(&query)
        .expect("asked")
        .into_iter()
        .filter_map(|hop| storage.read_hop(hop).expect("read"))
        .filter(|hop| hop.step == Step::Sent)
        .map(|hop| (hop.port, hop.definition))
        .collect()
}

#[test]
fn a_batch_restarts_at_the_first_section_after_a_partial_delivery() {
    use super::work_design::{carried, routing, working};
    use xmip_core_runtime::work_step::{Turned, turn_due};

    use xcore::lock::Locked;
    for partial in [true, false] {
        let storage = super::sending::memory();
        working(&storage, |runtime, pickup, gate| {
            for number in 0..4 {
                carried(runtime, pickup, gate, "A", number);
                assert!(
                    turn_due(runtime, pickup)
                        .iter()
                        .all(|turn| matches!(turn, Turned::Done))
                );
            }
        });
        // A separate node can only recover the Batch from the Ledger.
        let (first, received) = FarEnd::answering(Box::new(move |bytes| {
            if partial {
                assert_eq!(bytes, b"A 1A ");
            }
            Ok(())
        }));
        let (second, backup) = FarEnd::answering(taking());
        let keys = first.keys();
        let other = second.keys();
        let first = if partial {
            first.refusing_after(5)
        } else {
            first
        };
        routing(
            &storage,
            (false, failing_over(first, second)),
            |runtime, _, _| {
                let id = super::sending::waiting(runtime)[0];
                dispatching(runtime, |told| told.wait_for(id, "completed"));
                let location = if partial { "Second" } else { "First" };
                assert_eq!(
                    sent_through(storage.as_ref(), id),
                    [("Out".to_string(), location.to_string())]
                );
            },
        );
        if partial {
            assert_eq!(took(&received), Vec::<String>::new());
            assert_eq!(took(&backup), ["A 1A 2A 3"]);
            let tried = keys.locked().clone();
            assert_eq!(tried.len(), 1);
            assert_eq!(tried, *other.locked());
        } else {
            assert_eq!(took(&received), ["A 1A 2A 3"]);
            assert!(other.locked().is_empty());
        }
    }
}

#[test]
fn a_claim_lost_while_the_message_is_read_starts_no_send() {
    let clock = Arc::new(Pinned::default());
    let failing = Failing::over(telling(&clock));
    let storage: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&failing);
    let (reading, go) = (Arc::<AtomicBool>::default(), Arc::<AtomicBool>::default());
    let (far, taken) = FarEnd::answering(taking());
    // In chunks of four bytes the order is two, so its send reads it back;
    // one of a single chunk is in memory.
    on_node(
        &storage,
        (4, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            let ((), _) = dispatching(runtime, |told| {
                let (read, let_go) = (Arc::clone(&reading), Arc::clone(&go));
                failing.before(
                    Operation::ReadChunk,
                    Box::new(move || {
                        read.store(true, Ordering::SeqCst);
                        until(|| let_go.load(Ordering::SeqCst), "the read let go");
                    }),
                );
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                until(
                    || reading.load(Ordering::SeqCst),
                    "the Message read for its send",
                );
                taken_over(&clock, storage.as_ref(), id);
                until(|| runtime.send.is_lost(id), "the loss found by a renewal");
                go.store(true, Ordering::SeqCst);
                told.wait_for(id, "lost");
            });
        },
    );
    assert!(
        took(&taken).is_empty(),
        "no send started after the claim was lost"
    );
}

#[test]
fn a_send_whose_claim_is_found_another_s_tries_no_further_location_and_writes_nothing() {
    let clock = Arc::new(Pinned::default());
    let storage = telling(&clock);
    let (reached, go) = (Arc::default(), Arc::default());
    let (first, _) = FarEnd::answering(held_up(&reached, &go));
    let (second, taken) = FarEnd::answering(taking());
    on_node(
        &storage,
        (CHUNK, &onward()),
        failing_over(first, second),
        |runtime, pickup, gate| {
            let ((id, before), _) = dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                until(
                    || reached.load(Ordering::SeqCst),
                    "the first Location reached",
                );
                let before = storage.read_journey_standing(id).expect("read");
                taken_over(&clock, storage.as_ref(), id);
                until(|| runtime.send.is_lost(id), "the loss found by a renewal");
                assert!(!runtime.send.holds(id), "no longer this node's to send");
                go.store(true, Ordering::SeqCst);
                told.wait_for(id, "lost");
                (id, before)
            });
            assert_eq!(
                storage.read_journey_standing(id).expect("read"),
                before,
                "nothing written over the other holder's"
            );
            assert_eq!(runtime.send.figures()["Out"].lost, 1, "counted at its Port");
        },
    );
    assert!(took(&taken).is_empty(), "the second Location never tried");
}

#[test]
fn a_renewal_storage_does_not_answer_is_shown_and_stops_attempts_after_a_lease() {
    let (interleaved, storage) = interleaving();
    let (reached, go) = (Arc::default(), Arc::default());
    let (first, _) = FarEnd::answering(held_up(&reached, &go));
    let (second, taken) = FarEnd::answering(taking());
    on_node(
        &storage,
        (CHUNK, &onward()),
        failing_over(first, second),
        |runtime, pickup, gate| {
            let (id, _) = dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                until(
                    || reached.load(Ordering::SeqCst),
                    "the first Location reached",
                );
                interleaved.fail(Operation::Renew, u32::MAX);
                // Nor is a claim taken while Xmip Storage does not answer,
                // so no scan takes the Message up again before it heals.
                interleaved.fail(Operation::Claim, u32::MAX);
                let unconfirmed = || {
                    let out = &runtime.send.figures()["Out"];
                    out.unconfirmed == 1 && out.unanswered_since.is_some()
                };
                until(unconfirmed, "the unconfirmed claim shown at its Port");
                until(
                    || !runtime.send.holds(id),
                    "a lease past its last confirmation",
                );
                go.store(true, Ordering::SeqCst);
                told.wait_for(id, "waiting");
                assert!(took(&taken).is_empty(), "the second Location not tried");
                interleaved.heal();
                told.wait_for(id, "completed");
                id
            });
            assert_eq!(
                journey(storage.as_ref(), id).state(),
                XmipJourneyState::Completed
            );
            assert_eq!(
                sent_through(storage.as_ref(), id),
                [("Out".to_string(), "Second".to_string())],
                "one hop, the Location its failover took, and its Port"
            );
        },
    );
    assert_eq!(took(&taken), ["order 1"], "sent once, once answered again");
}
