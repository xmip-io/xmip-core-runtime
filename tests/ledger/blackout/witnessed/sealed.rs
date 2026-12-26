//! The writer lost between the seal of a streamed Debatch and the release of
//! its children, its receiver with it. Only a primary's maintenance can release the
//! children, and a witnessed one had none until 2026-12-25.
use super::{Authority, Duration, Loss, Pair, STARTED, Witness, client, directory, failover};
use crate::sealed_debatch::{delivered, seal};

/// The receiver: seals through the pair, and never releases.
pub(in super::super::super) fn receive() {
    let storage = client(&super::super::addresses(), &super::super::identity());
    crate::child_process::ending_with_its_test();
    seal(&storage);
}

#[test]
fn children_sealed_before_the_writer_and_the_receiver_died_are_delivered_once() {
    let place = directory("witnessed-sealed");
    let authority = Authority::new();
    let mut witness = Witness::start(&place, &authority, false);
    let mut pair = Pair::configured(&place, [0, 1], authority, Some(witness.address()));
    pair.settled();
    let receiver = pair.spawn("blackout-sealed");
    receiver.heard("sealed", STARTED);
    let primary = pair.settled();
    receiver.killed();
    let lost = (primary, Loss::Interrupted);
    failover(&mut pair, None, lost, &mut witness, Duration::ZERO);
    delivered(&pair.connect());
    pair.blackout();
    witness.stop();
}
