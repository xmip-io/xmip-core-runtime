//! A Journey paused at a breakpoint before its Subscription's destination
//! takes it, over one Xmip Storage: its place kept, those behind it
//! waiting, every other passing, and resumed on whichever node runs then.
//!
//! The scan of every queue and the bound of every wait are ten minutes off
//! throughout, so what goes on does so by an event and never by a look.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use action::Act;
use configure::OnFailure;
use debugger::{Breakpoint, Read, Which, XmipPausedJourney, of_subscription};
use persist::storage::XmipStorage;
use serde_json::json;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::held_work::pick_up;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, Runtime, carry};
use xmip_core_runtime::pickup::Pickup;
use xmip_core_runtime::receiving::ReceiveGate;
use xmip_core_runtime::work_step::turn_due;

use super::receive_cycle::{Sender, node, on_working_node};
use super::sending::{
    dispatching, in_order, interleaving, memory, out, sender, taking, took, until,
};
use super::stream_order::{enrich, routes, stream};

const WHO: &str = "CN=alice";
const FAR_OFF: Duration = Duration::from_mins(10);

type Taken = Arc<Mutex<Vec<Vec<u8>>>>;

fn sending(at: String) -> (Sender, Taken) {
    let (far, taken) = FarEnd::answering(taking());
    let mut sending = sender(at, far, out(in_order(OnFailure::Block)));
    sending.tuning.send_scan = FAR_OFF;
    (sending, taken)
}

fn on(subscription: &str) -> Breakpoint {
    let cluster = configure::fixture::test_cluster().scope();
    Breakpoint {
        scope: of_subscription(&cluster, subscription),
        ..Breakpoint::default()
    }
}

/// The debugger active, `breakpoint` set and watched for here.
fn debugging(runtime: &Runtime<'_>, pickup: &Pickup, breakpoint: Breakpoint) {
    pickup.debugging().activate(true, WHO).expect("activated");
    pickup.debugging().set(breakpoint, WHO).expect("set");
    assert_eq!(pickup.debugging().look(runtime, pickup), Ok(true));
}

fn paused(storage: &dyn XmipStorage) -> Vec<XmipPausedJourney> {
    let read = Read {
        which: Which::Paused,
        after: 0,
        most: 10,
    };
    storage.read_debugger(&read).expect("read").paused
}

fn received(runtime: &Runtime<'_>, pickup: &Pickup, gate: &ReceiveGate, text: &str, route: &str) {
    let carried = carry(runtime, pickup, gate, stream(text, route));
    assert_eq!(carried.cycle(), ReceiveCycle::Completed, "{text}");
}

/// `run` while this node watches the debugger, as a running node does.
fn watching(runtime: &Runtime<'_>, pickup: &Pickup, run: impl FnOnce()) {
    std::thread::scope(|scope| {
        scope.spawn(|| pickup.debugging().run(runtime, pickup, FAR_OFF));
        run();
        pickup.debugging().stop();
    });
}

#[test]
fn a_paused_journey_keeps_its_place_and_is_resumed_once_on_another_node_after_its_own_is_gone() {
    let storage = memory();
    let (first, taken_there) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (first, Vec::new()),
        |runtime, pickup, gate| {
            assert!(!gate.points.is_empty(), "the Location's own sequence");
            debugging(runtime, pickup, on("direct"));
            let mut beside = gate.clone();
            beside.points.clear();
            dispatching(runtime, |_| {
                received(runtime, pickup, gate, "paused", "direct");
                received(runtime, pickup, gate, "behind it", "direct");
                received(runtime, pickup, &beside, "beside it", "direct");
                until(|| took(&taken_there).len() == 1, "the one beside it sent");
            });
        },
    );
    assert_eq!(took(&taken_there), ["beside it"]);
    let one = paused(storage.as_ref());
    assert_eq!(one.len(), 1, "one Journey at a time: {one:?}");
    assert_eq!(
        (one[0].node.clone(), one[0].subscription.as_str()),
        (node(), "direct")
    );

    // Its node is gone. Another reads the breakpoints before its first
    // Message, and is woken by the operator's Resume.
    let cluster = configure::fixture::test_cluster();
    let other = (0..2)
        .map(|at| cluster.node_scope(at))
        .find(|at| *at != node())
        .expect("another node");
    let (second, taken) = sending(other);
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (second, Vec::new()),
        |runtime, pickup, _| {
            dispatching(runtime, |_| {
                watching(runtime, pickup, || {
                    let debugging = pickup.debugging();
                    debugging.resume(one[0].journey, WHO).expect("resumed");
                    until(|| took(&taken).len() == 2, "it and the one behind it sent");
                    let again = debugging.resume(one[0].journey, WHO);
                    let why = again.expect_err("not paused any more");
                    assert!(why.starts_with("REFUSED"), "{why}");
                });
            });
        },
    );
    assert_eq!(took(&taken), ["paused", "behind it"], "each once, in order");
    assert_eq!(took(&taken_there), ["beside it"]);
    assert_eq!(paused(storage.as_ref()), []);
}

#[test]
fn every_way_to_a_subscription_pauses_and_deactivating_lets_them_all_go_on() {
    let storage = memory();
    let (sending, taken) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, vec![enrich()]),
        |runtime, pickup, gate| {
            let mut gate = gate.clone();
            gate.points.clear();
            let all = |name: &str| Breakpoint {
                all: true,
                ..on(name)
            };
            debugging(runtime, pickup, all("direct"));
            debugging(runtime, pickup, all("enriched"));
            dispatching(runtime, |_| {
                watching(runtime, pickup, || {
                    received(runtime, pickup, &gate, "published", "direct");
                    // Published by a Work Process's turn.
                    received(runtime, pickup, &gate, "by a turn", "process");
                    let turned = || {
                        turn_due(runtime, pickup);
                        paused(storage.as_ref()).len() == 2
                    };
                    until(turned, "the turn's Message paused");
                    // Held by its paused Subscription, and resumed there.
                    pickup.act("direct", Act::Pause, WHO).expect("paused");
                    received(runtime, pickup, &gate, "held", "direct");
                    assert_eq!(paused(storage.as_ref()).len(), 2, "held before it");
                    pickup.act("direct", Act::Resume, WHO).expect("resumed");
                    for released in pickup.released(8) {
                        pick_up(runtime, pickup, &released).expect("picked up");
                    }
                    assert_eq!(paused(storage.as_ref()).len(), 3);
                    assert_eq!(took(&taken), [""; 0]);
                    pickup.debugging().activate(false, WHO).expect("ended");
                    until(|| took(&taken).len() == 3, "every one gone on");
                });
            });
        },
    );
    let mut sent = took(&taken);
    sent.sort();
    assert_eq!(sent, ["by a turn", "held", "published"], "each once");
}

#[test]
fn a_publication_not_written_leaves_no_journey_paused_and_none_held_back() {
    let (failing, storage) = interleaving();
    let (sending, _taken) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |runtime, pickup, gate| {
            debugging(runtime, pickup, on("direct"));
            failing.fail(Operation::Publish, 1);
            let refused = carry(runtime, pickup, gate, stream("not taken", "direct"));
            assert_eq!(refused.cycle(), ReceiveCycle::Failed);
            assert_eq!(paused(storage.as_ref()), []);
            received(runtime, pickup, gate, "taken", "direct");
            assert_eq!(paused(storage.as_ref()).len(), 1);
        },
    );
}

#[test]
fn an_act_on_what_is_not_there_is_refused_in_words() {
    let storage = memory();
    let (sending, _taken) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |_, pickup, _| {
            let debugging = pickup.debugging();
            let other = configure::fixture::test_cluster().other();
            let elsewhere = Breakpoint {
                scope: format!("xmip:///{other}/subscription/direct"),
                ..Breakpoint::default()
            };
            let refusals = [
                debugging.debug("direct", WHO).expect_err("not active"),
                debugging.resume(7, WHO).expect_err("not paused"),
                debugging.remove(7, WHO).expect_err("none set"),
                debugging.set(on("nowhere"), WHO).expect_err("no such one"),
                debugging.set(elsewhere, WHO).expect_err("another cluster"),
            ];
            for why in refusals {
                assert!(why.starts_with("REFUSED: "), "{why}");
            }
            debugging.activate(true, WHO).expect("activated");
            let said = debugging.activate(true, "CN=bo").expect("asked again");
            assert!(said.contains("active already"), "{said}");
            debugging.debug("direct", WHO).expect("a breakpoint set");
        },
    );
}

#[test]
fn a_surface_waits_for_the_next_pause_and_reads_its_journey_by_the_page() {
    let storage = memory();
    let (sending, _taken) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |runtime, pickup, gate| {
            let debugging = pickup.debugging();
            debugging.activate(true, WHO).expect("activated");
            let cluster = configure::fixture::test_cluster().scope();
            let scope = of_subscription(&cluster, "direct");
            let asked = json!({ "scope": scope, "all": true, "from_hit": 1 });
            let set = debugging.set_as(&asked, WHO).expect("set");
            assert_eq!(debugging.look(runtime, pickup), Ok(true));
            let state = debugging.state(&json!({})).expect("the state");
            assert_eq!(state["active"], true);
            assert_eq!(state["by"], WHO);
            assert_eq!(state["node"], node());
            assert_eq!(state["breakpoints"][0]["id"], set["id"]);
            assert_eq!(state["paused"], json!([]));

            let next = json!({ "after": state["revision"], "within_ms": 600_000 });
            let state = std::thread::scope(|scope| {
                let waiting = scope.spawn(|| debugging.state(&next));
                received(runtime, pickup, gate, "looked at", "direct");
                waiting.join().expect("waited").expect("the state")
            });
            let paused = &state["paused"][0];
            assert_eq!(paused["state"], "Paused");
            assert_eq!(paused["breakpoint"], set["id"]);

            let mut asked = json!({ "journey": paused["journey"] });
            let one = debugging.journey(&asked, WHO).expect("read");
            assert_eq!(one["paused"], *paused);
            let content = json!({
                "section": 0,
                "page": 0,
                "pages": 1,
                "base64": codec::base64::encode(b"looked at"),
            });
            assert_eq!(one["content"], content);
            assert_eq!(one["sections"][0]["length"], 9);
            let known = one["context"].as_array().expect("the Context");
            assert_ne!(known.len(), 0);
            for (key, beyond) in [("page", 1_u64), ("section", 9), ("page", u64::MAX)] {
                asked[key] = json!(beyond);
                let why = debugging.journey(&asked, WHO).expect_err("beyond its end");
                assert!(why.starts_with("REFUSED: "), "{why}");
                asked[key] = json!(0);
            }
        },
    );
}

#[test]
fn what_a_surface_asks_that_does_not_read_is_refused_and_sets_nothing() {
    let storage = memory();
    let (sending, _taken) = sending(node());
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |_, pickup, _| {
            let debugging = pickup.debugging();
            let cluster = configure::fixture::test_cluster().scope();
            let scope = of_subscription(&cluster, "direct");
            for asked in [
                json!([]),
                json!({}),
                json!({ "scope": 7 }),
                json!({ "scope": scope, "expresion": "a" }),
                json!({ "scope": scope, "expression": "((((" }),
                json!({ "scope": scope, "expression": "a".repeat(5000) }),
                json!({ "scope": scope, "from_hit": -1 }),
                json!({ "scope": scope, "journey": "no journey" }),
                json!({ "scope": scope, "id": "f".repeat(33) }),
            ] {
                let why = debugging.set_as(&asked, WHO).expect_err("refused");
                assert!(why.starts_with("REFUSED: "), "{asked}: {why}");
            }
            for asked in [json!({ "after": "x" }), json!({ "most": -1 }), json!(null)] {
                let why = debugging.state(&asked).expect_err("refused");
                assert!(why.starts_with("REFUSED: "), "{asked}: {why}");
            }
            for asked in [
                json!({}),
                json!({ "journey": "" }),
                json!({ "journey": "7" }),
            ] {
                let why = debugging.journey(&asked, WHO).expect_err("refused");
                assert!(why.starts_with("REFUSED: "), "{asked}: {why}");
            }
            assert_eq!(
                storage
                    .read_debugger(&Read::default())
                    .expect("read")
                    .breakpoints,
                []
            );
        },
    );
}
