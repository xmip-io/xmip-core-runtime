//! The Stream a Receive Location takes, kept in the Ledger within its
//! ceiling (`runtime-model.md` section 3, *Nothing above the ceiling is
//! held whole*; open problems 38, 50 and 256): written a chunk at a time as
//! the far end streams it, read no further than the ceiling and a byte at a
//! Location that takes no large Messages, and never read whole above it.

use std::io::Read;

use xcore::XmipStreamId;

use crate::encoding::{Head, Heading};
use crate::ledger::write_digested;
use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};
use crate::receiving::ReceiveGate;

/// What was kept, and under which identifier, with how it begins, its length and its digest.
type Kept = ((crate::split::Part, Head), u64, [u8; 32]);

/// `body` written into the Ledger as the Stream `id`, in chunks, as the far
/// end streams it, held whole by a step that must only up to the Location's
/// ceiling. A Location that takes no large Messages reads no more of one
/// than its ceiling and a byte, enough to know it is over, and refuses it in words before its sender is told;
/// the rest is left unread, as every gate before it leaves what it
/// refuses, so no sender holds the node reading what it will never keep.
///
/// # Errors
/// The arrival: failed where the Stream could not be read or kept,
/// refused where it is a large Message at a Location that takes none.
pub(super) fn keep(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    (id, body): (XmipStreamId, &mut dyn Read),
    source: Option<&crate::message_path::Source>,
) -> Result<Kept, Box<Arrived>> {
    let mut body = Heading {
        content: body,
        head: Head::new(),
    };
    let large = gate.lane.large();
    let most = if large {
        u64::MAX
    } else {
        gate.ceiling.bytes().saturating_add(1)
    };
    let (ledgered, digest) = write_digested(
        runtime.storage.as_ref(),
        id,
        &mut (&mut body).take(most),
        runtime.chunk,
        source,
    )
    .map_err(|reason| Box::new(Arrived::Failed { reason }))?;
    let length = ledgered.length;
    if !large && length > gate.ceiling.bytes() {
        let over = gate
            .ceiling
            .refused_by(format_args!("the Receive Location '{}'", gate.location));
        return Err(Box::new(Arrived::Refused {
            reason: Refused::Ceiling(over),
        }));
    }
    let stream = ledgered
        .base(runtime.storage, None)
        .whole_within(gate.ceiling.bytes());
    Ok((((id, stream), body.head), length, digest))
}

/// The cycle failed, not refused, where the last read of the Stream whole
/// failed: a gate that could not read the Ledger did not judge the Message,
/// and the sender sends again (`XmipStream::unread`). Refused in words where a
/// step that must hold it whole met it above the Location's ceiling, before
/// its sender is told: it was never read whole (`crate::budget::Ceiling`;
/// open problems 38 and 50).
pub(super) fn unreadable(gate: &ReceiveGate, kept: &stream::BaseStream) -> Option<Arrived> {
    let why = kept.unread()?;
    Some(match gate.ceiling.admits(kept.length()) {
        Err(over) if why.is_too_large() => Arrived::Refused {
            reason: Refused::Ceiling(over),
        },
        _ => Arrived::Failed {
            reason: why.to_string(),
        },
    })
}
