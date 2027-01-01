//! A large Message, over its node's ceiling, taken at a Receive Location
//! that takes large Messages (`allow_large_message`; open problem 256; the
//! owner, 2026-12-02: *What if we would have a switch, like Allow Large
//! Message. Such a switch would allow large messages*):
//!
//! - it is taken far over the ceiling where no step holds it whole, and
//!   refused where its Location takes no large Messages;
//! - routed through a path into its content, it is never read whole: the
//!   path is left unread, its Subscription declines saying why;
//! - it matches only a destination that takes large Messages too, a Send
//!   Port switched on or a Send Port Group whose every Port is; matched by
//!   nothing else, it is a Dead Message saying why, its sender told it was
//!   taken.

use std::assert_matches;
use std::io::Cursor;

use receive::ReceivedStream;
use xmip_core_runtime::budget::{Ceiling, Lane};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, Runtime, carry};
use xmip_core_runtime::outcome::Arrived;
use xmip_core_runtime::receiving::ReceiveGate;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::tuning::Tuning;

use super::bounded::Made;
use super::held_whole::{CEILING, by_content, order, reading_content, received};
use super::receive_cycle::{Sender, node, on_node, on_runtime, on_runtime_with, subscription};
use super::sending::{memory, port};

/// What a Message of `length` bytes came to at a Location that takes
/// large Messages, on a node whose ceiling is one chunk, routed to the Send
/// Port `Out`, which takes them where `large` says. Its receive cycle
/// completes either way: its sender is told it was taken.
fn routed(large: bool, length: u64) -> Arrived {
    let storage = memory();
    let sender = Sender {
        sends: Sends {
            ports: vec![port("Out", |port| port.allow_large_message = large)],
            ..Sends::default()
        },
        tuning: Tuning {
            whole_chunks: Some(1),
            ..Tuning::default()
        },
        node: node(),
        audit: None,
    };
    let subscriptions = [subscription(
        "onward",
        "stream.transport.mechanism == \"circumstance\"",
    )];
    on_node(
        &storage,
        (CHUNK, &subscriptions),
        sender,
        |runtime, pickup, gate| {
            let gate = ReceiveGate {
                lane: Lane::Large,
                ..gate.clone()
            };
            let received = ReceivedStream::new(Made::of(length), "tcp://127.0.0.1:1");
            let carried = carry(runtime, pickup, &gate, received);
            assert_eq!(
                carried.cycle(),
                ReceiveCycle::Completed,
                "kept, its sender told: {:?}",
                carried.arrived
            );
            carried.arrived
        },
    )
}

#[test]
fn a_large_message_no_destination_takes_is_a_dead_message_saying_why() {
    let chunk = CHUNK as u64;
    let arrived = routed(false, chunk + 1);
    let Arrived::Unroutable { routing, .. } = &arrived else {
        panic!("a Dead Message: {arrived:?}");
    };
    let why = format!(
        "{} bytes is over the {chunk} bytes the Send Port 'Out' takes: it takes no large \
         Messages (allow_large_message; [tuning] whole_chunks)",
        chunk + 1
    );
    assert_eq!(routing.declines(), vec![("onward", why.as_str())]);

    assert_matches!(
        routed(true, chunk + 1),
        Arrived::Routed { .. },
        "a Send Port that takes large Messages takes it"
    );
    assert_matches!(
        routed(false, chunk),
        Arrived::Routed { .. },
        "at the ceiling it is no large Message"
    );
}

#[test]
fn a_message_far_over_the_ceiling_passes_where_its_location_takes_large_messages_and_no_step_holds_it_whole()
 {
    let storage = memory();
    let carried = |lane: Lane| {
        on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
            let small = ReceiveGate {
                ceiling: Ceiling::of(CEILING),
                lane,
                ..gate.clone()
            };
            carry(
                runtime,
                pickup,
                &small,
                received(Cursor::new(order(16 * CEILING))),
            )
        })
    };
    let large = carried(Lane::Large);
    assert_eq!(
        large.cycle(),
        ReceiveCycle::Completed,
        "routed on its context alone, read in chunks: {:?}",
        large.arrived
    );
    let refused = carried(Lane::Small);
    assert_eq!(
        refused.cycle(),
        ReceiveCycle::Refused,
        "a Location taking no large Messages refuses it: {:?}",
        refused.arrived
    );
}

/// A large Message routing would read through a path into its content is
/// never read whole: the path is left unread, the Subscription naming it
/// declines in those words, and the Message, matched by nothing, is a Dead
/// Message saying why, its sender told it was taken (open problem 256).
#[test]
fn a_large_message_routed_on_its_content_is_a_dead_message_saying_why() {
    let storage = memory();
    let subscriptions = by_content();
    let carried = on_runtime_with(&storage, CHUNK, &subscriptions, |runtime, pickup, gate| {
        let gathering = reading_content(&subscriptions);
        let runtime = Runtime {
            gathering: &gathering,
            ..*runtime
        };
        let large = ReceiveGate {
            ceiling: Ceiling::of(CEILING),
            lane: Lane::Large,
            ..gate.clone()
        };
        carry(
            &runtime,
            pickup,
            &large,
            received(Cursor::new(order(CEILING + 1))),
        )
    });
    assert_eq!(
        carried.cycle(),
        ReceiveCycle::Completed,
        "kept, its sender told"
    );
    let Arrived::Unroutable { routing, .. } = &carried.arrived else {
        panic!("a Dead Message: {:?}", carried.arrived);
    };
    let declines = routing.declines();
    assert_eq!(declines.len(), 1);
    assert!(
        declines[0]
            .1
            .starts_with("message.dot(\"order.id\") is not read of a large Message"),
        "{declines:?}"
    );
}
