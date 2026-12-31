//! A Stream across the node's firewall and through arrival, and its original
//! kept where it was refused.

use receive::ReceivedStream;
use xfirewall::Direction;

use super::{Arrived, Pickup, ReceiveGate, Runtime, Source};
use crate::arrival::arriving;
use crate::crossed;

/// `received` through arrival at `gate`, counted as it crossed the node's
/// firewall. `pickup` where a Debatch may publish its children itself, page
/// by page.
pub(super) fn crossing(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    received: ReceivedStream,
    pickup: Option<&Pickup>,
    reserved: Option<xcore::XmipMessageId>,
    source: &mut Option<Source>,
) -> Arrived {
    // What reached the node crossed the firewall: one attempt let through.
    let attempt = crossed::Attempt {
        direction: Direction::Inbound,
        address: &received.source_uri,
        location: &gate.location,
        refused: false,
    };
    let at = runtime.clock.unix_timestamp_nanos();
    runtime.send.crossed().attempted(&attempt, at);
    arriving(runtime, gate, received, pickup, reserved, source)
}

/// `arrived`, its original kept where it was refused — or failed, where that
/// could not be.
pub(super) fn kept_where_refused(arrived: Arrived, source: Option<&Source>) -> Arrived {
    if matches!(arrived, Arrived::Refused { .. })
        && let Some(record) = source
        && let Err(why) = record.retain_refusal()
    {
        return Arrived::Failed {
            reason: why.to_string(),
        };
    }
    arrived
}
