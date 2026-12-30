//! A Location takes no more Messages and no more bytes a second than its
//! limits say (`runtime-model.md` section 3; open problem 698).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use xcore::lock::Locked;

use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::tuning::Tuning;

use super::receive_cycle::{Sender, node, on_node};
use super::roomed::{Backlog, Counts, location, served};
use super::sending::onward;
use super::{directory, test_node};

/// How long one Location within `limits` took to carry `items` Streams of `length` bytes each.
fn limited(
    test: &str,
    limits: &configure::ReceiveLimits,
    (items, length): (usize, u64),
) -> Duration {
    let at = directory(test);
    let storage = test_node(&at.join("node"));
    let counts = Arc::new(Counts::default());
    let sender = Sender {
        sends: Sends::default(),
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    let mut took = Duration::ZERO;
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender,
        |runtime, pickup, gate| {
            let backlog = Backlog::of(items, length, &counts);
            let backlogged = backlog.left();
            let mut one = location("Limited", backlog, gate, 10);
            one.configured.limits = limits.clone();
            let left = || format!("{} left at the far end", backlogged.locked().len());
            let began = std::time::Instant::now();
            served(runtime, pickup, &[one], &left, || {
                backlogged.locked().is_empty() && counts.untold.load(Ordering::Acquire) == 0
            });
            took = began.elapsed();
        },
    );
    took
}

/// Open problem 698: a limit slows a Location and refuses nothing. One
/// second's worth goes at once, and what is past it takes its time.
#[test]
fn a_location_takes_no_more_messages_a_second_than_its_limit() {
    let limits = configure::ReceiveLimits {
        messages_per_second: Some(100),
        ..Default::default()
    };
    let took = limited("limited-messages", &limits, (250, 16));
    eprintln!("LIMITED 250 Messages at 100 a second: {took:?}");
    assert!(took >= Duration::from_secs(1), "{took:?}");
}

#[test]
fn one_large_stream_is_read_no_faster_than_its_locations_limit() {
    const MB: u64 = 1_000_000;
    let limits = configure::ReceiveLimits {
        bytes_per_second: Some(4 * MB),
        ..Default::default()
    };
    let took = limited("limited-bytes", &limits, (1, 10 * MB));
    eprintln!("LIMITED 10 MB at 4 MB a second: {took:?}");
    assert!(took >= Duration::from_secs(1), "{took:?}");
}
