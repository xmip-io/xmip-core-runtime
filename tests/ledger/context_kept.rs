//! What is known of an incoming stream is never dropped on the way, from
//! arrival to send (the owner, 2026-12-29: *any type of incoming stream
//! becomes a Xmip Stream, the context properties of the incoming Stream get
//! propagated to the Xmip Stream*), and a Xmip Journey is created with the
//! context properties of the Subscription that matched, which the next Xmip
//! Journey keeps (`route::JourneyProperties`):
//!
//! - through a Work Process, to a Send Port: the Xmip Stream, the Xmip Message
//!   and both Xmip Journeys, read back from the Ledger;
//! - in a Batch: each Section's Xmip Stream has its own.

use std::sync::Arc;

use context::Context;
use context::property::{ARRIVAL_TIME, SOURCE_URI, header};
use message::XmipMessage;
use persist::storage::XmipStorage;
use route::{JourneyProperties, Subscriber};
use xcore::ScalarValue;
use xmip_core_runtime::ledger::{CHUNK, read_message};
use xmip_core_runtime::message_path::{ReceiveCycle, carry};
use xmip_core_runtime::work_step::turn_due;

use super::receive_cycle::on_working_node;
use super::sending::{journey, memory};
use super::stream_order::{enrich, routes, stream};
use super::work_design::{from_client, routing, sending_nothing};

fn text(text: &str) -> ScalarValue {
    ScalarValue::Text(context::property::word(text))
}

/// The Journeys held for the Send Port `Out`, and the Message each is over.
fn bound_out(storage: &Arc<dyn XmipStorage>) -> Vec<(journey::XmipJourneyStanding, XmipMessage)> {
    let cluster = configure::fixture::test_cluster().scope();
    let out = xmip_core_runtime::sending::queue(&cluster, &Subscriber::SendPort("Out".into()));
    let held = storage.read_held(out, 0, 100).expect("read").held;
    held.iter()
        .map(|held| {
            let journey = journey(storage.as_ref(), held.hold.journey);
            let message = read_message(storage, journey.message().message_id)
                .expect("read")
                .expect("its Message");
            (journey, message)
        })
        .collect()
}

#[test]
fn what_arrived_with_a_stream_and_what_each_subscription_declares_is_there_at_the_send() {
    let storage = memory();
    let declared = |name: &'static str, value: ScalarValue| {
        JourneyProperties::new(Context::new().with_value(name, value)).expect("may be declared")
    };
    let mut subscriptions = routes();
    for one in &mut subscriptions {
        one.journey = match one.id.as_str() {
            "work" => declared("Region", text("EU")),
            _ => declared("Rank", ScalarValue::Integer(1)),
        };
    }
    on_working_node(
        &storage,
        (CHUNK, &subscriptions),
        (sending_nothing(), vec![enrich()]),
        |runtime, pickup, gate| {
            let carried = carry(runtime, pickup, gate, stream("an order", "process"));
            assert_eq!(carried.cycle(), ReceiveCycle::Completed);
            let first = &carried.journeys[0];
            assert_eq!(first.context().get("Region"), Some(&text("EU")));
            assert_eq!(first.context().get("Rank"), None, "no other Subscription's");
            assert!(!turn_due(runtime, pickup).is_empty());

            let out = bound_out(&storage);
            let [(journey, message)] = out.as_slice() else {
                panic!("one Journey to Out: {}", out.len());
            };
            assert_eq!(journey.previous_journey_id(), Some(first.journey_id()));
            assert_eq!(journey.context().get("Region"), Some(&text("EU")), "kept");
            assert_eq!(
                journey.context().get("Rank"),
                Some(&ScalarValue::Integer(1))
            );

            let of_stream = message.sections()[0].stream().context();
            let route = header("http", "x-route");
            for context in [of_stream, message.context()] {
                assert_eq!(context.get(&route), Some(&text("process")));
                assert_eq!(context.get(SOURCE_URI), Some(&text("tcp://127.0.0.1:1")));
                assert!(context.contains_key(ARRIVAL_TIME));
            }
            assert_eq!(message.context().get("Status"), Some(&text("enriched")));
            assert_eq!(of_stream.get("Status"), None, "the Message's own");
        },
    );
}

#[test]
fn a_batch_keeps_what_arrived_with_each_of_its_streams() {
    let storage = memory();
    routing(
        &storage,
        (true, sending_nothing()),
        |runtime, pickup, gate| {
            for number in 0..4 {
                let received = from_client("A", &format!("A {number}")).with_header(
                    "http",
                    "x-number",
                    text(&number.to_string()),
                );
                let carried = carry(runtime, pickup, gate, received);
                assert_eq!(carried.cycle(), ReceiveCycle::Completed);
                let _turned = turn_due(runtime, pickup);
            }
        },
    );
    let out = bound_out(&storage);
    let [(_, batch)] = out.as_slice() else {
        panic!("one Batch: {}", out.len());
    };
    let number = header("http", "x-number");
    let of_each: Vec<_> = batch
        .sections()
        .iter()
        .map(|section| section.stream().context().get(&number).cloned())
        .collect();
    assert_eq!(of_each, ["1", "2", "3"].map(|number| Some(text(number))));
    assert_eq!(
        batch.context().get(&number),
        Some(&text("1")),
        "the Message has the first one's"
    );
}
