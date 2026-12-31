//! Keep expected IDs outside the two Storage processes. A missing row
//! cannot disappear from the denominator when both disks are reopened.
use super::super::dead_message_queue::unmatched;
use super::super::receive_cycle::{node, on_node};
use super::super::send_group::to_both;
use super::super::sending::{dispatching, journey, order, refusing, taking, took, waiting_in};
use super::{Pair, Route, XmipStorage, directory};
use action::Act;
use journey::XmipJourneyState;
use persist::storage::dead_message_queue;
use xcore::lock::Locked;
use xcore::{XmipJourneyId, XmipMessageId};
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

struct Expected {
    deliveries: Vec<(XmipJourneyId, String)>,
    dead: Vec<XmipMessageId>,
}

impl Expected {
    fn outstanding(&self, storage: &dyn XmipStorage) -> Vec<XmipJourneyId> {
        let mut missing = Vec::new();
        for (id, port) in &self.deliveries {
            let item = journey(storage, *id);
            assert_eq!(item.send_port.as_ref(), Some(port));
            if item.state() != XmipJourneyState::Completed {
                missing.push(*id);
            }
        }
        let page = storage
            .read_dead(
                dead_message_queue(&node()),
                0,
                u32::try_from(self.dead.len() + 1).expect("small queue"),
            )
            .expect("read DMQ");
        let listed: Vec<_> = page.dead.iter().map(|one| one.message.message).collect();
        assert_eq!(listed, self.dead, "only unmatched Messages in DMQ");
        for id in &listed {
            assert!(storage.read_message(*id).expect("read Message").is_some());
        }
        missing
    }
}

#[test]
fn every_destination_must_complete_even_after_partial_failure_and_blackouts() {
    let place = directory("reconcile-blackout");
    let mut pair = Pair::open(&place);
    pair.settled();
    let storage = pair.connect();
    let mut expected = Expected {
        deliveries: Vec::new(),
        dead: unmatched(&storage, 3),
    };
    let (out, received) = FarEnd::answering(taking());
    let out_keys = out.keys();
    let (archive, rejected) = FarEnd::answering(refusing("archive offline", false));
    let sending = Route::Group.sending(node(), out, archive);
    let mut failed = Vec::new();
    on_node(
        &storage,
        (CHUNK, &to_both()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                for number in 1..=3 {
                    let carried = carry(runtime, pickup, gate, order(number));
                    assert_eq!(carried.cycle(), ReceiveCycle::Completed);
                    let [first, second] = carried.journeys.as_slice() else {
                        panic!("two destinations")
                    };
                    let (sent, refused) = (first.journey_id(), second.journey_id());
                    assert_ne!(sent, refused);
                    expected.deliveries.push((sent, "Out".into()));
                    expected.deliveries.push((refused, "Archive".into()));
                    failed.push(refused);
                    told.wait_for(sent, "completed");
                    told.wait_for(refused, "failed");
                }
            });
        },
    );
    let orders = ["order 1", "order 2", "order 3"];
    let sent: Vec<_> = expected
        .deliveries
        .iter()
        .filter(|(_, port)| port == "Out")
        .map(|(id, _)| id.to_string())
        .collect();
    assert_eq!(*out_keys.locked(), sent);
    assert_eq!(took(&received), orders);
    assert_eq!(took(&rejected), [] as [String; 0]);
    assert_eq!(expected.outstanding(storage.as_ref()), failed);
    drop(storage);
    pair.settled();
    pair.blackout();

    let mut recovered = Pair::open(&place);
    recovered.settled();
    let storage = recovered.connect();
    assert_eq!(expected.outstanding(storage.as_ref()), failed);
    let (out, duplicate) = FarEnd::answering(taking());
    let (archive, delivered) = FarEnd::answering(taking());
    let keys = archive.keys();
    let sending = Route::Group.sending(node(), out, archive);
    on_node(&storage, (CHUNK, &to_both()), sending, |runtime, _, _| {
        dispatching(runtime, |told| {
            super::super::sending::until(
                || runtime.send.ports().iter().any(|port| port == "Archive"),
                "Archive dispatcher ready",
            );
            for id in &failed {
                assert_eq!(
                    journey(storage.as_ref(), *id).state(),
                    XmipJourneyState::Failed
                );
                runtime
                    .send
                    .act(&id.to_string(), Act::Resume, "operator")
                    .expect("resume");
                told.wait_for(*id, "completed");
            }
        });
        for port in ["Out", "Archive"] {
            assert_eq!(waiting_in(runtime, port), [] as [XmipJourneyId; 0]);
        }
    });
    assert_eq!(took(&duplicate), [] as [String; 0]);
    assert_eq!(took(&delivered), orders);
    assert_eq!(
        *keys.locked(),
        failed.iter().map(ToString::to_string).collect::<Vec<_>>()
    );
    drop(storage);
    recovered.settled();
    recovered.blackout();

    let mut reopened = Pair::open(&place);
    reopened.settled();
    let outstanding = expected.outstanding(reopened.connect().as_ref());
    assert!(
        outstanding.is_empty(),
        "undelivered Journeys {outstanding:?}"
    );
    reopened.blackout();
}

/// Demand progress before stopping the producer. Comparing two moving
/// positions for equality is only meaningful after the final delivery.
#[test]
fn a_restarted_standby_advances_during_delivery_and_keeps_each_journey() {
    let place = directory("reconcile-traffic");
    let mut pair = Pair::open(&place);
    let primary = pair.settled();
    let standby = 1 - primary;
    let storage = pair.connect();
    let mut expected = Expected {
        deliveries: Vec::new(),
        dead: unmatched(&storage, 1),
    };
    let (out, received) = FarEnd::answering(taking());
    let (archive, copied) = FarEnd::answering(taking());
    let keys = [out.keys(), archive.keys()];
    let sending = Route::Group.sending(node(), out, archive);
    let mut orders = Vec::new();
    on_node(
        &storage,
        (CHUNK, &to_both()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let mut first = None;
                let mut advanced = false;
                let deadline = std::time::Instant::now() + super::STARTED;
                for number in 1.. {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "standby stalled at {first:?}"
                    );
                    let carried = carry(runtime, pickup, gate, order(number));
                    assert_eq!(carried.cycle(), ReceiveCycle::Completed);
                    assert_eq!(carried.journeys.len(), 2);
                    for (destination, port) in carried.journeys.iter().zip(["Out", "Archive"]) {
                        let id = destination.journey_id();
                        expected.deliveries.push((id, port.into()));
                        told.wait_for(id, "completed");
                    }
                    orders.push(format!("order {number}"));
                    if number == 1 {
                        pair.restart(standby);
                    }
                    if advanced && number >= 32 {
                        break;
                    }
                    let child = &mut pair.stores[standby];
                    child.send("status");
                    let state = child.heard("state ", super::STARTED);
                    if let Some(position) = state.strip_prefix("following ") {
                        let start = first.get_or_insert_with(|| position.to_owned());
                        advanced |= start != position;
                    }
                }
            });
        },
    );
    for (index, payloads) in [received, copied].iter().enumerate() {
        assert_eq!(took(payloads), orders);
        let ids: Vec<_> = expected
            .deliveries
            .iter()
            .skip(index)
            .step_by(2)
            .map(|(id, _)| id.to_string())
            .collect();
        assert_eq!(*keys[index].locked(), ids);
    }
    drop(storage);
    assert_eq!(pair.settled(), primary);
    // A vanished writer cannot safely be replaced without a witness.
    // Hand over explicitly and read only through the former standby.
    pair.stores[primary].send("handover");
    pair.stores[primary].heard("stopped ", super::STARTED);
    let storage = super::client(
        std::slice::from_ref(&pair.listed[standby]),
        &pair.authority.identity("node"),
    );
    let outstanding = expected.outstanding(storage.as_ref());
    assert!(
        outstanding.is_empty(),
        "undelivered Journeys {outstanding:?}"
    );
    pair.stores[standby].send("status");
    let state = pair.stores[standby].heard("state ", super::STARTED);
    assert!(state.starts_with("primary "), "former standby: {state}");
    drop(storage);
    pair.blackout();

    // Reopen both disks and check the same acknowledged IDs again.
    let mut recovered = Pair::open(&place);
    recovered.settled();
    let outstanding = expected.outstanding(recovered.connect().as_ref());
    assert!(
        outstanding.is_empty(),
        "undelivered after blackout {outstanding:?}"
    );
    recovered.blackout();
}
