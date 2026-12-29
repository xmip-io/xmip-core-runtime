//! What the debugger costs a Publication while it is not active: one look
//! at a value in memory, however many breakpoints are set, so a thousand
//! Publications ask it well within a millisecond, and Xmip Storage nothing.

use std::sync::Arc;
use std::time::Duration;

use debugger::{Breakpoint, MOST_BREAKPOINTS, of_subscription};
use route::Promoted;
use xcore::latency::at_once;
use xmip_core_runtime::configured_subscription::ConfiguredSubscription;
use xmip_core_runtime::pickup::Pickup;

use super::receive_cycle::{node, subscription};
use super::sending::memory;

#[test]
fn a_debugger_not_active_costs_a_thousand_publications_under_a_millisecond() {
    let storage = memory();
    let configured = vec![ConfiguredSubscription::unfiled(subscription(
        "onward", "true",
    ))];
    let pickup = Pickup::open(&node(), configured, Arc::clone(&storage), None).expect("opened");
    for _ in 0..MOST_BREAKPOINTS {
        let set = Breakpoint {
            scope: of_subscription(&node(), "onward"),
            ..Breakpoint::default()
        };
        pickup.debugging().set(set, "CN=alice").expect("set");
    }
    let promoted = Promoted::new();
    let ((), fastest, _) = at_once(
        "a thousand Publications beside a debugger not active",
        || {
            for _ in 0..1_000 {
                let holding = pickup.holding(&[], &promoted, Vec::new);
                assert_eq!(holding.holds().len(), 0);
            }
        },
    );
    assert!(
        fastest < Duration::from_millis(1),
        "{fastest:?}, the fastest of five"
    );
}
