//! A page of a Sequential Send Port's queue: claimed in its order, one after
//! another, and the first on its way before the second is claimed.

use std::sync::Arc;

use configure::OnFailure;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::{FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::receive_cycle::{node, on_node, on_runtime};
use super::sending::{
    dispatching, in_order, interleaving, onward, order, out, sender, taking, took, until,
};

/// Each claim beside a witness is a sync here and a receipt from the
/// standby, so a page of them on a busy disk is seconds: until 2026-12-27 the
/// first Message waited for the last claim (open problem 718).
#[test]
fn the_first_of_a_page_arrives_before_the_second_is_claimed() {
    let (failing, storage) = interleaving();
    on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        for number in 1..=3 {
            carry(runtime, pickup, gate, order(number));
        }
    });
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(in_order(OnFailure::Block)));
    let (then, arrived) = (Arc::clone(&failing), Arc::clone(&taken));
    failing.before(
        Operation::Claim,
        Box::new(move || {
            then.before(
                Operation::Claim,
                Box::new(move || {
                    until(
                        || !arrived.locked().is_empty(),
                        "the first arrived while the second waits to be claimed",
                    );
                }),
            );
        }),
    );
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |_| {
            until(|| taken.locked().len() == 3, "the three arrived");
        });
    });
    assert_eq!(took(&taken), ["order 1", "order 2", "order 3"]);
}
