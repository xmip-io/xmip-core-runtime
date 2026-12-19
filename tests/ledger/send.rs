//! The send step, reading its Messages from the Ledger (`runtime-model.md`
//! section 10, *How a send runs*):
//!
//! - a failed send keeps its Message and reason for an operator; the
//!   receive cycle acknowledged its sender before the send began;
//! - a send that succeeds is written Completed; one whose hand-on Xmip
//!   Storage did not take settles Unwritten, and is read again and sent;
//! - a retry waiting for its backoff holds no thread, no claim and no
//!   place: its due time is kept at its place in its queue, a stop does not
//!   wait it out, and a short one is tried again and sent; a restart keeps
//!   its due time and its count of tries; a Send Port with retry off tries
//!   once — its `retry` is the retry guard (ADR-0048, amendment 2026-11-14);
//! - a Sequential Send Port keeps its order, and a Message of it that
//!   failed blocks its sequence, or is set aside, as `on_failure` says.

use std::assert_matches;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use configure::{OnFailure, Retry};
use journey::JourneyState;
use route::Subscriber;
use transport::TransportError;
use xcore::JourneyId;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

use super::receive_cycle::{node, on_node};
use super::sending::{
    dispatching, in_order, interleaving, journey, memory, onward, order, out, refusing, sender,
    taking, took, until, waiting,
};

#[test]
fn a_send_that_fails_is_written_failed_with_why_and_its_sender_was_acknowledged() {
    let storage = memory();
    let (far, taken) = FarEnd::answering(refusing("the far end refused it", false));
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                assert_eq!(carried.cycle(), ReceiveCycle::Completed, "acknowledged");
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "failed");

                let failed = journey(storage.as_ref(), id);
                assert_eq!(failed.state, JourneyState::Failed);
                let said = &failed.entries().last().expect("its send").outcome;
                assert!(said.contains("the far end refused it"), "{said}");
                let message = failed.messages()[0].message_id;
                assert_matches!(
                    storage.read_message(message).expect("read"),
                    Some(_),
                    "kept"
                );
                assert_eq!(waiting(runtime), [id], "kept in its queue for an operator");
                assert_eq!(took(&taken), [] as [String; 0]);
                let figures = &runtime.send.figures()["Out"];
                assert_eq!((figures.sent, figures.failed), (0, 1));
                assert_eq!(
                    figures.sent_bytes, 0,
                    "a failed attempt is not a completed payload"
                );
                let (journey, why) = figures.last_failure.clone().expect("visible");
                assert_eq!(journey, id.to_string());
                assert!(why.contains("the far end refused it"), "{why}");
            });
        },
    );
}

#[test]
fn a_send_that_succeeds_is_written_completed_and_leaves_its_queue() {
    let storage = memory();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "completed");
                assert_eq!(journey(storage.as_ref(), id).state, JourneyState::Completed);
                assert_eq!(took(&taken), ["order 1"]);
                assert_eq!(waiting(runtime), [] as [JourneyId; 0]);
                assert_eq!(runtime.send.figures()["Out"].sent, 1);
                assert_eq!(runtime.send.figures()["Out"].sent_bytes, 7, "order 1");
            });
        },
    );
}

/// A hand-on Xmip Storage did not take settles Unwritten: its claim lapses,
/// and its Message is read again from the Ledger and sent again, at least
/// once and never lost; what the pass that went unwritten appended to its
/// Journey was never kept (2026-11-15: the pass moves the Journey out of
/// its departure and back, never copying it).
#[test]
fn a_hand_on_xmip_storage_did_not_take_settles_unwritten_and_its_message_is_sent_again() {
    let (failing, storage) = interleaving();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            failing.fail(Operation::HandOn, 1);
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "unwritten");
                told.wait_for(id, "completed");
                let sent = journey(storage.as_ref(), id);
                assert_eq!(sent.state, JourneyState::Completed);
                let sends = sent.entries().iter().filter(|e| e.action == "send");
                assert_eq!(sends.count(), 1, "the pass written, alone");
                assert_eq!(took(&taken), ["order 1", "order 1"], "sent again");
                assert_eq!(waiting(runtime), [] as [JourneyId; 0]);
            });
        },
    );
}

/// A Send Port with retry off is given no retry guard: a failure its far
/// end says may pass is tried once, and the Message is Failed at once
/// (ADR-0048, amendment 2026-11-14).
#[test]
fn a_send_port_with_retry_off_tries_a_retryable_failure_once_and_fails_it() {
    let storage = memory();
    let tries = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&tries);
    let (far, _) = FarEnd::answering(Box::new(move |_| {
        counted.fetch_add(1, Ordering::Relaxed);
        Err(TransportError {
            message: "the far end is down".to_string(),
            retryable: true,
        })
    }));
    let sending = sender(node(), far, out(|_| {}));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
                let failed = journey(storage.as_ref(), id);
                assert_eq!(failed.state, JourneyState::Failed);
                assert_eq!(failed.attempts.tries, 1, "tried once");
                let recorded = failed.entries().iter().filter(|e| e.action == "send");
                assert_eq!(recorded.count(), 1, "one try recorded, never Recovering");
                assert_eq!(tries.load(Ordering::Relaxed), 1);
                let figures = &runtime.send.figures()["Out"];
                assert_eq!((figures.failed, figures.waiting), (1, 0));
            });
        },
    );
}

#[test]
fn a_retry_waiting_for_its_backoff_holds_no_thread_no_claim_and_no_place() {
    let storage = memory();
    let (far, _) = FarEnd::answering(refusing("the far end is down", true));
    let retrying = out(|port| {
        port.retry = Some(Retry {
            attempts: 3,
            backoff: "1h".to_string(),
        });
    });
    let sending = sender(node(), far, retrying);
    let (mut id, mut queue) = (None, None);
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let ((), closed) = dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let waits = carried.journeys[0].journey_id();
                told.wait_for(waits, "waiting");
                let recovering = journey(storage.as_ref(), waits);
                assert_eq!(recovering.state, JourneyState::Recovering);
                let said = &recovering.entries().last().expect("its try").outcome;
                assert!(said.contains("tried again in"), "{said}");
                assert_eq!(runtime.send.figures()["Out"].waiting, 1);
                assert_eq!(waiting(runtime), [waits], "still in its queue");
                queue = Some(runtime.send.queue(&Subscriber::SendPort("Out".to_string())));
                let other = configure::fixture::test_cluster().node_scope(1);
                let taken = storage.claim(waits, &other, 7, Duration::from_secs(30));
                let taken = taken.expect("asked").expect("its claim released at once");
                assert!(storage.release(&taken).expect("asked"), "given back");
                id = Some(waits);
            });
            assert!(
                closed < Duration::from_secs(1),
                "an hour's backoff held nothing: {closed:?}"
            );
        },
    );
    let id = id.expect("waited");
    let queue = storage
        .read_held(queue.expect("its queue"), 0, 8)
        .expect("read");
    let waits = queue.held.iter().find(|held| held.hold.journey == id);
    let left = queue
        .due_in(waits.expect("in its queue"))
        .expect("its due time kept");
    assert!(
        left > Duration::from_mins(30),
        "an hour from its try: {left:?}"
    );
}

#[test]
fn a_retry_due_is_tried_again_on_the_active_location_and_sent() {
    let storage = memory();
    let tries = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&tries);
    let (far, taken) = FarEnd::answering(Box::new(move |_| {
        if counted.fetch_add(1, Ordering::Relaxed) < 2 {
            return Err(TransportError {
                message: "not yet".to_string(),
                retryable: true,
            });
        }
        Ok(())
    }));
    let retrying = out(|port| {
        port.retry = Some(Retry {
            attempts: 2,
            backoff: "20ms".to_string(),
        });
    });
    let sending = sender(node(), far, retrying);
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let carried = carry(runtime, pickup, gate, order(1));
                let id = carried.journeys[0].journey_id();
                told.wait_for(id, "completed");
                assert_eq!(tries.load(Ordering::Relaxed), 3, "once, and again twice");
                assert_eq!(took(&taken), ["order 1"]);
                let sent = journey(storage.as_ref(), id);
                assert_eq!(sent.state, JourneyState::Completed);
                let acts: Vec<&str> = sent.entries().iter().map(|e| e.action.as_str()).collect();
                assert_eq!(acts, ["send", "send", "send"], "each try recorded");
            });
        },
    );
}

/// `count` orders carried through a Sequential `Out`, the one numbered
/// `refused` refused for good by its far end; what the far end took once
/// every other has ended or a few scans have passed.
fn in_sequence(on_failure: OnFailure, count: u32, refused: u32) -> Vec<String> {
    let storage = memory();
    let refusing = format!("order {refused}");
    let (far, taken) = FarEnd::answering(Box::new(move |bytes| {
        if bytes == refusing.as_bytes() {
            return Err(TransportError {
                message: "refused for good".to_string(),
                retryable: false,
            });
        }
        Ok(())
    }));
    let sequential = out(in_order(on_failure));
    let sending = sender(node(), far, sequential);
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let ids: Vec<JourneyId> = (1..=count)
                    .map(|number| {
                        carry(runtime, pickup, gate, order(number)).journeys[0].journey_id()
                    })
                    .collect();
                let failing = (refused as usize)
                    .checked_sub(1)
                    .filter(|place| *place < ids.len());
                if let Some(blocked) = failing {
                    told.wait_for(ids[blocked], "failed");
                }
                if let (OnFailure::Block, Some(blocked)) = (on_failure, failing) {
                    // Several scans: nothing after the one that failed moves.
                    let scans = Instant::now() + Duration::from_millis(200);
                    until(|| Instant::now() >= scans, "a few scans");
                    assert_eq!(waiting(runtime), ids[blocked..], "blocked behind it");
                    let failed = journey(storage.as_ref(), ids[blocked]);
                    assert_eq!(failed.state, JourneyState::Failed);
                } else {
                    for (place, id) in ids.iter().enumerate() {
                        if Some(place) != failing {
                            told.wait_for(*id, "completed");
                        }
                    }
                }
            });
        },
    );
    took(&taken)
}

#[test]
fn a_sequential_send_port_keeps_its_order() {
    let all: Vec<String> = (1..=20).map(|n| format!("order {n}")).collect();
    let sent = in_sequence(OnFailure::Skip, 20, 21);
    assert_eq!(sent, all);
}

#[test]
fn a_sequential_send_port_blocks_behind_a_failure_or_sets_it_aside_as_it_says() {
    let blocked = in_sequence(OnFailure::Block, 6, 3);
    assert_eq!(blocked, ["order 1", "order 2"]);
    let skipped = in_sequence(OnFailure::Skip, 6, 3);
    assert_eq!(
        skipped,
        ["order 1", "order 2", "order 4", "order 5", "order 6"]
    );
}

/// `Out` tried as often as `attempts` says again after a first try, its
/// backoff `backoff`.
fn retried(attempts: u32, backoff: &str) -> configure::DesignedSendPort {
    out(|port| {
        port.retry = Some(Retry {
            attempts,
            backoff: backoff.to_string(),
        });
    })
}

#[test]
fn a_retry_count_is_kept_in_the_ledger_and_survives_a_restart() {
    let storage = memory();
    let (far, _) = FarEnd::answering(refusing("the far end is down", true));
    let mut id = None;
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, retried(2, "300ms")),
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let waits = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(waits, "waiting");
                id = Some(waits);
            });
        },
    );
    let id = id.expect("tried once");
    assert_eq!(
        journey(storage.as_ref(), id).attempts.tries,
        1,
        "in the Ledger"
    );

    // The node restarted: two tries of three are left, not three again,
    // the first at the due time the Ledger kept, not this node's backoff.
    let tries = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&tries);
    let (far, _) = FarEnd::answering(Box::new(move |_| {
        counted.fetch_add(1, Ordering::Relaxed);
        Err(TransportError {
            message: "still down".to_string(),
            retryable: true,
        })
    }));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, retried(2, "10ms")),
        |runtime, _, _| {
            dispatching(runtime, |told| told.wait_for(id, "failed"));
        },
    );
    assert_eq!(
        tries.load(Ordering::Relaxed),
        2,
        "counted on from the Ledger"
    );
    let failed = journey(storage.as_ref(), id);
    assert_eq!(failed.state, JourneyState::Failed);
    assert_eq!(failed.attempts.tries, 3);
}
