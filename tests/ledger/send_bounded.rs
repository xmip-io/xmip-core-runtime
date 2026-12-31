//! The send step held to what it can carry (`runtime-model.md` section 10,
//! *How a send runs*):
//!
//! - a send whose thread panics is settled all the same: written Failed
//!   with why, its claim ended, counted, never left owned and renewed;
//! - a scan claims no more than the Send pool can take, so a backlog
//!   waits unclaimed in its queue rather than behind the pool;
//! - so does a Publication: what the pool has no place for stays durable
//!   and unclaimed, never in memory, and is sent once a place frees;
//! - Messages another node holds keep no place from those behind them;
//! - claims in flight are renewed while a scan is held up, however long;
//! - a Message that failed before a restart is the Port's evidence again,
//!   as Xmip Storage keeps it, and is let go of when an operator acts on it;
//! - however many fail, the node keeps its window of the oldest and Xmip
//!   Storage's count, the same after a restart, and every one is paged.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use action::Act;
use journey::XmipJourneyState;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::{Answer, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::pool::hardware_threads;

use super::receive_cycle::{node, on_node, on_runtime};
use super::sending::{
    Gate, dispatching, free, interleaving, journey, memory, onward, order, out, refusing, sender,
    taking, until,
};

/// A far end that counts every send it is asked and holds it at `gate`.
fn held_at(gate: &Arc<Gate>, entered: &Arc<AtomicUsize>) -> Answer {
    let (gate, entered) = (Arc::clone(gate), Arc::clone(entered));
    Box::new(move |_| {
        entered.fetch_add(1, Ordering::AcqRel);
        gate.wait();
        Ok(())
    })
}

#[test]
fn a_send_whose_thread_panics_is_written_failed_with_why_and_its_claim_ended() {
    let storage = memory();
    let (far, _) = FarEnd::answering(Box::new(|_| panic!("a transport that panics")));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
                let failed = journey(storage.as_ref(), id);
                assert_eq!(failed.state, XmipJourneyState::Failed);
                let said = &failed.entries().last().expect("its send").outcome;
                assert!(said.contains("panicked"), "{said}");
                assert!(free(storage.as_ref(), id), "its claim ended");
                assert_eq!(runtime.send.figures()["Out"].failed, 1);
            });
        },
    );
}

#[test]
fn a_scan_claims_no_more_than_the_send_pool_can_take() {
    let storage = memory();
    let most = hardware_threads();
    let count = u32::try_from(most + 8).expect("a count");
    let ids: Vec<XmipJourneyId> = on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        (1..=count)
            .map(|n| carry(runtime, pickup, gate, order(n)).journeys[0].journey_id())
            .collect()
    });
    let (gate, entered) = (Arc::new(Gate::default()), Arc::new(AtomicUsize::new(0)));
    let (far, _) = FarEnd::answering(held_at(&gate, &entered));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_threads_per_hardware_thread = 1;
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |told| {
            until(|| entered.load(Ordering::Acquire) == most, "the pool full");
            let held = ids
                .iter()
                .filter(|id| !free(storage.as_ref(), **id))
                .count();
            gate.open();
            for id in &ids {
                told.wait_for(*id, "completed");
            }
            assert_eq!(held, most, "claimed only what the pool could take");
        });
    });
}

#[test]
fn a_publication_claims_no_more_than_the_send_pool_can_take() {
    let storage = memory();
    let most = hardware_threads();
    let count = u32::try_from(most + 8).expect("a count");
    let (gate, entered) = (Arc::new(Gate::default()), Arc::new(AtomicUsize::new(0)));
    let (far, _) = FarEnd::answering(held_at(&gate, &entered));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_threads_per_hardware_thread = 1;
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, carrying| {
            dispatching(runtime, |told| {
                let ids: Vec<XmipJourneyId> = (1..=count)
                    .map(|n| carry(runtime, pickup, carrying, order(n)).journeys[0].journey_id())
                    .collect();
                until(|| entered.load(Ordering::Acquire) == most, "the pool full");
                let held = ids
                    .iter()
                    .filter(|id| !free(storage.as_ref(), **id))
                    .count();
                gate.open();
                for id in &ids {
                    told.wait_for(*id, "completed");
                }
                assert_eq!(held, most, "the rest left durable and unclaimed");
            });
        },
    );
}

#[test]
fn messages_another_node_holds_keep_no_place_from_those_behind_them() {
    let storage = memory();
    let most = hardware_threads();
    let count = u32::try_from(most + 8).expect("a count");
    let ids: Vec<XmipJourneyId> = on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        (1..=count)
            .map(|n| carry(runtime, pickup, gate, order(n)).journeys[0].journey_id())
            .collect()
    });
    // The oldest, as many as the pool has places, held by a live node.
    let other = configure::fixture::test_cluster().node_scope(1);
    let held = |id: XmipJourneyId| {
        let lease = Duration::from_secs(30);
        let claim = storage.claim(id, &other, id.value() ^ 0x07e5, lease);
        claim.expect("asked").is_some()
    };
    for id in &ids[..most] {
        until(|| held(*id), "held by another node");
    }
    let (far, _) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_threads_per_hardware_thread = 1;
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |told| {
            for id in &ids[most..] {
                told.wait_for(*id, "completed");
            }
        });
    });
}

#[test]
fn a_claim_in_flight_is_renewed_while_a_scan_is_held_up() {
    let (interleaved, storage) = interleaving();
    let (gate, entered) = (Arc::new(Gate::default()), Arc::new(AtomicUsize::new(0)));
    let (far, _) = FarEnd::answering(held_at(&gate, &entered));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, carrying| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, carrying, order(1)).journeys[0].journey_id();
                until(|| entered.load(Ordering::Acquire) == 1, "sending");
                let (scanning, stuck) =
                    (Arc::new(Gate::default()), Arc::new(AtomicBool::new(false)));
                let (held, at) = (Arc::clone(&scanning), Arc::clone(&stuck));
                interleaved.before(
                    Operation::ReadDue,
                    Box::new(move || {
                        at.store(true, Ordering::Release);
                        held.wait();
                    }),
                );
                until(|| stuck.load(Ordering::Acquire), "a scan held up");
                // Three leases pass with the dispatching held in its scan.
                let lapsed = Instant::now() + runtime.send.lease() * 3;
                until(|| Instant::now() >= lapsed, "three leases");
                let renewed = !free(storage.as_ref(), id);
                scanning.open();
                gate.open();
                told.wait_for(id, "completed");
                assert!(renewed, "renewed while the scan was held up");
            });
        },
    );
}

#[test]
fn a_message_that_failed_before_a_restart_is_its_ports_evidence_until_acted_on() {
    let storage = memory();
    let (far, _) = FarEnd::answering(refusing("the far end refused it", false));
    let id = on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            let (id, _) = dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
                id
            });
            id
        },
    );
    // The node restarted: nothing of its figures is in memory any more.
    let (far, _) = FarEnd::answering(taking());
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, _, _| {
            dispatching(runtime, |_| {
                let failing = || runtime.send.figures().get("Out").map(|f| f.failing);
                until(|| failing() == Some(1), "found failing again");
                let figures = runtime.send.figures()["Out"].clone();
                assert_eq!(figures.oldest_failing[0].journey, id);
                assert!(
                    figures.oldest_failing[0].reason.contains("refused it"),
                    "{:?}",
                    figures.oldest_failing
                );
                assert_eq!(
                    figures.last_failure, None,
                    "what failed now is not history: none failed since the restart"
                );
                assert!(!figures.blocked, "not a Sequential Port");
                let page = runtime.send.failed_messages("Out", 0, 10).expect("read");
                assert_eq!(page.messages.len(), 1, "read from Xmip Storage too");
                assert_eq!(page.messages[0].journey, id);
                runtime
                    .send
                    .act(&id.to_string(), Act::Dismiss, "alice")
                    .expect("dismissed");
                assert_eq!(failing(), Some(0), "acted on, let go of");
            });
        },
    );
}

/// Every failed Message of `Out`, a page of `most` at a time from the start.
fn paged(runtime: &xmip_core_runtime::message_path::Runtime<'_>, most: u32) -> Vec<XmipJourneyId> {
    let (mut all, mut from) = (Vec::new(), Some(0));
    while let Some(at) = from {
        let page = runtime.send.failed_messages("Out", at, most).expect("read");
        assert!(page.messages.len() <= most as usize, "a page at most");
        all.extend(page.messages.iter().map(|failed| failed.journey));
        from = page.next;
    }
    all
}

#[test]
fn a_backlog_of_failures_keeps_the_node_to_its_window_and_counts_across_a_restart() {
    const FAILING: u32 = 40;
    const WINDOW: usize = 5;
    let storage = memory();
    let (far, _) = FarEnd::answering(refusing("the far end refused it", false));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.failed_window = WINDOW;
    let ids = on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let (ids, _) = dispatching(runtime, |told| {
                let ids: Vec<XmipJourneyId> = (1..=FAILING)
                    .map(|n| carry(runtime, pickup, gate, order(n)).journeys[0].journey_id())
                    .collect();
                for id in &ids {
                    told.wait_for(*id, "failed");
                }
                let figures = runtime.send.figures()["Out"].clone();
                assert_eq!(figures.failing, u64::from(FAILING), "Xmip Storage's count");
                assert_eq!(figures.oldest_failing.len(), WINDOW, "the window, no more");
                let oldest = runtime.send.failed_messages("Out", 0, 5).expect("read");
                let first: Vec<XmipJourneyId> = oldest.messages.iter().map(|f| f.journey).collect();
                let kept: Vec<XmipJourneyId> =
                    figures.oldest_failing.iter().map(|f| f.journey).collect();
                assert_eq!(kept, first, "the oldest that failed");
                ids
            });
            ids
        },
    );
    // The node restarted: nothing of the backlog is in its memory.
    let (far, _) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.failed_window = WINDOW;
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |_| {
            let failing = || runtime.send.figures().get("Out").map(|f| f.failing);
            until(|| failing() == Some(u64::from(FAILING)), "counted again");
            assert_eq!(runtime.send.figures()["Out"].oldest_failing.len(), WINDOW);
            let mut all = paged(runtime, 7);
            assert_eq!(all.len(), ids.len(), "each once: {all:?}");
            all.sort_unstable();
            let mut carried = ids.clone();
            carried.sort_unstable();
            assert_eq!(all, carried, "every one that failed, paged");
        });
    });
}

#[test]
fn a_queue_storage_does_not_read_is_shown_at_its_port_until_it_is_read_again() {
    let (interleaved, storage) = interleaving();
    let (far, _) = FarEnd::answering(taking());
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, _, _| {
            dispatching(runtime, |_| {
                interleaved.fail(Operation::ReadDue, u32::MAX);
                let unread = || {
                    runtime
                        .send
                        .figures()
                        .get("Out")
                        .and_then(|out| out.unread.clone())
                };
                until(|| unread().is_some(), "the unread queue shown at its Port");
                let evidence = runtime.send.figures()["Out"].evidence();
                assert!(evidence.contains("a read of its queue since"), "{evidence}");
                interleaved.heal();
                until(|| unread().is_none(), "read again, shown no more");
            });
        },
    );
}
