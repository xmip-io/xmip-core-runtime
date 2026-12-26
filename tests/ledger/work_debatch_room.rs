//! A Work Process's Debatch beside other work that holds the node's batch
//! allowance (`xmip_core_runtime::budget::NodeBudget::batches`): it waits
//! for the room its split needs, and fails only where the node has less.

use std::assert_matches;
use std::sync::Arc;
use std::time::{Duration, Instant};

use persist::storage::XmipStorage;
use xmip_core_runtime::budget::{Budget, Held, NodeBudget};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, Runtime, carry};
use xmip_core_runtime::pickup::Pickup;
use xmip_core_runtime::tuning::Tuning;
use xmip_core_runtime::work_step::{Turned, turn_due};

use super::receive_cycle::on_working_node;
use super::sending::memory;
use super::work_debatch::{routes, splits};
use super::work_design::{from_client, published_to};
use super::work_turning::{counted_node, turning};
/// The Message waits for the room other work holds, its claim given back,
/// and goes through once that work lets go. Until 2026-12-25 its Journey was
/// written Failed, though nothing was wrong with it.
#[test]
fn a_split_other_work_leaves_no_room_for_is_taken_again_once_it_lets_go() {
    let storage = memory();
    working_with_no_room(&storage, |runtime, pickup, other| {
        let turned = turn_due(runtime, pickup);
        assert_matches!(
            turned.as_slice(),
            [Turned::NoRoom { why, needs }]
                if why.contains("Debatch metadata") && *needs <= runtime.budget.batches.most()
        );
        assert_eq!(published_to(&storage, "Lines"), Vec::<Vec<String>>::new());
        // Its claim was given back: it is taken again, and as before.
        assert_matches!(
            turn_due(runtime, pickup).as_slice(),
            [Turned::NoRoom { .. }]
        );
        drop(other);
        assert_matches!(turn_due(runtime, pickup).as_slice(), [Turned::Done]);
    });
    assert_eq!(
        published_to(&storage, "Lines"),
        vec![vec!["one"], vec!["two"]]
    );
}

/// The step's own dispatching waits for the room, no scan and no other
/// event bringing the Message back: its scan is an hour.
#[test]
fn the_dispatching_waits_for_room_and_takes_the_split_the_moment_there_is() {
    let storage = memory();
    working_with_no_room(&storage, |runtime, pickup, other| {
        let batches = &runtime.budget.batches;
        let room = batches.most() - batches.held();
        turning(runtime, pickup, || {
            let until = Instant::now() + Duration::from_secs(30);
            let waits = || batches.gauge().read(0).waiting > 0;
            while !waits() && Instant::now() < until {
                std::thread::yield_now();
            }
            assert!(waits(), "the turn waits for room");
            assert_eq!(batches.most() - batches.held(), room, "holding none itself");
            drop(other);
            while published_to(&storage, "Lines").len() < 2 && Instant::now() < until {
                std::thread::yield_now();
            }
        });
    });
    assert_eq!(
        published_to(&storage, "Lines"),
        vec![vec!["one"], vec!["two"]]
    );
}

/// A split that needs more than the node has at all fails, for an operator:
/// waiting would not mend it.
#[test]
fn a_split_larger_than_all_the_node_has_fails() {
    let storage = memory();
    let mut sender = counted_node();
    sender.tuning.debatch_persist = Some(true);
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sender, vec![splits(false)]),
        |runtime, pickup, gate| {
            let mut tight = NodeBudget::of(&Tuning::default());
            tight.batches = Arc::new(Budget::new(1));
            let runtime = &Runtime {
                budget: &tight,
                ..*runtime
            };
            let carried = carry(runtime, pickup, gate, from_client("A", "one\ntwo\n"));
            assert_eq!(carried.cycle(), ReceiveCycle::Completed);
            assert_matches!(
                turn_due(runtime, pickup).as_slice(),
                [Turned::Failed(why)] if why.contains("Debatch metadata")
            );
        },
    );
}

/// Two lines carried in to the Work Process that splits them, on a node
/// whose batch allowance other work holds all but a byte of.
fn working_with_no_room(
    storage: &Arc<dyn XmipStorage>,
    run: impl FnOnce(&Runtime<'_>, &Pickup, Held<'_>),
) {
    on_working_node(
        storage,
        (CHUNK, &routes()),
        (counted_node(), vec![splits(false)]),
        |runtime, pickup, gate| {
            let carried = carry(runtime, pickup, gate, from_client("A", "one\ntwo\n"));
            assert_eq!(carried.cycle(), ReceiveCycle::Completed);
            let batches = &runtime.budget.batches;
            let other = batches.hold(batches.most() - 1).expect("other work");
            run(runtime, pickup, other);
        },
    );
}
