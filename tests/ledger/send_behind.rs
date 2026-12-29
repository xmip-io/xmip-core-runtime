//! What waits behind the head of a Send Port's own sequence is kept by the
//! step's heads (`crate::sequence::Heads`; ADR-0018, amendment 2026-12-05):
//! while its head stands, no scan claims it, and once the head moves each
//! next is claimed once, past a page of them too. Every claim is counted by
//! Xmip Storage (`fixture::Failing`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use action::Act;
use configure::OnFailure;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::tuning::Tuning;

use super::message_act::broken_for;
use super::receive_cycle::{Sender, node, on_node};
use super::sending::{
    dispatching, in_order, interleaving, onward, order, out, points, sender, took, until,
};

/// More than a sequence keeps behind its head: a page and some.
const COUNT: u32 = 300;

#[test]
fn a_backlog_behind_a_send_ports_own_sequence_is_never_claimed_while_its_head_stands() {
    let (counted, storage) = interleaving();
    let port = out(in_order(OnFailure::Block));
    // Received by a node that does not send the Port, its sequence known.
    let receiving = Sender {
        sends: Sends {
            points: points(std::slice::from_ref(&port)),
            ports: vec![port.clone()],
            ..Sends::default()
        },
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    let ids = on_node(
        &storage,
        (CHUNK, &onward()),
        receiving,
        |runtime, pickup, gate| {
            (0..COUNT)
                .map(|number| carry(runtime, pickup, gate, order(number)).journeys[0].journey_id())
                .collect::<Vec<_>>()
        },
    );
    let fixed = Arc::new(AtomicBool::new(false));
    let (far, taken) = FarEnd::answering(broken_for(0, &fixed));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, port),
        |runtime, _, _| {
            dispatching(runtime, |told| {
                told.wait_for(ids[0], "failed");
                let scans = runtime.send.scans() + 5;
                until(|| runtime.send.scans() >= scans, "five scans");
                // The one that failed, and its next, taken up once to wait
                // beside its send.
                let claims = counted.asked_times(Operation::Claim);
                assert!(claims <= 2, "none behind the head claimed: {claims}");
                fixed.store(true, Ordering::Release);
                let resumed = runtime.send.act(&ids[0].to_string(), Act::Resume, "alice");
                resumed.expect("resumed");
                for id in &ids {
                    told.wait_for(*id, "completed");
                }
            });
        },
    );
    let every: Vec<String> = (0..COUNT).map(|number| format!("order {number}")).collect();
    assert_eq!(took(&taken), every, "in their sequence's order");
    let claims = counted.asked_times(Operation::Claim);
    let once_each = u64::from(COUNT) + 4;
    assert!(claims <= once_each, "claimed once each: {claims}");
}
