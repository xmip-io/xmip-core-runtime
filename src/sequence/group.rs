//! A Send Port Group's sequence: one place for each delivery, held until
//! every member Send Port has succeeded or failed (ADR-0024 and ADR-0066,
//! amendments 2026-10-27).
//!
//! The owner, 2026-10-27: *a send port group does not have to send in
//! order, it is a spread solution. Success should be audited as each send
//! port does, failures should be audited as they should*; and *The result
//! is a set of ports that succeeded or failed … one has to accumulate the
//! results. Report the results as a set.* So a Group naming a Correlation
//! holds its key for a delivery — the member Journeys one Publication
//! creates through it — until the set is complete. Its members go side by
//! side; the next delivery of the same key waits until the set before it
//! is complete, and where that set holds a failure, its key follows
//! `on_failure`: blocked until an operator retries or dismisses the
//! failed member, or let go (`skip`). Xmip Storage counts the members
//! still open and lets the place go with the last
//! (`persist::storage`'s origin, `XmipJourneyFacts::group_delivery`).

use journey::{GroupDelivery, XmipJourneyStanding};
use persist::storage::{Hold, XmipStorage};
use route::{Promoted, Subscriber};
use xcore::IdGenerator;

use super::{OnFailure, Point, PointKind, heads};
use crate::ledger::Creation;
use crate::sending::Sends;
use crate::work_step::Keyed;

/// The Send Port Group `name`'s sequence, where it names a Correlation.
fn point<'a>(sends: &'a Sends, name: &str) -> Option<&'a Point> {
    sends
        .points
        .iter()
        .find(|point| point.kind == PointKind::SendPortGroup && point.name == name)
}

/// Each delivery among those of `creation` by a Send Port Group naming a Correlation
/// told to its members: one delivery for the Journeys one Subscription
/// created through the Group, its identifier minted by `ids`, every member
/// knowing every other.
pub fn delivered(sends: &Sends, created: &mut [Creation], ids: &dyn IdGenerator) {
    let mut at = 0;
    while at < created.len() {
        let one = &created[at];
        let end = created[at..]
            .iter()
            .position(|other| other.subscription != one.subscription || other.group != one.group)
            .map_or(created.len(), |length| at + length);
        if let Some(point) = one.group.as_deref().and_then(|name| point(sends, name)) {
            let delivery = GroupDelivery {
                name: point.name.clone(),
                delivery: ids.next_u128(),
                queue: None,
                skips: point.on_failure == OnFailure::Skip,
                members: created[at..end]
                    .iter()
                    .map(|member| member.journey.journey_id().value())
                    .collect(),
            };
            // Every member but the last told a copy; the last takes it.
            if let Some((last, others)) = created[at..end].split_last_mut() {
                for member in others {
                    member.journey.group = Some(delivery.clone());
                }
                last.journey.group = Some(delivery);
            }
        }
        at = end;
    }
}

/// The place the delivery `group` takes in its Group's sequence for its key,
/// read from `read`, a member Journey, and `promoted`: nothing where there is
/// no delivery or it was created with its place.
///
/// # Errors
/// A key part its Message lacks, in words.
pub fn group_placed(
    cluster: &str,
    sends: &Sends,
    group: Option<&GroupDelivery>,
    read: Keyed<'_>,
    promoted: &Promoted,
) -> Result<Option<Hold>, String> {
    let Some(group) = group.filter(|group| group.queue.is_none()) else {
        return Ok(None);
    };
    let Some(point) = point(sends, &group.name) else {
        return Ok(None);
    };
    let place = point.place(cluster, group.delivery, (read, promoted))?;
    Ok(Some(place))
}

/// The queue `journey`'s delivery holds its place in, and the delivery,
/// where it is a member of one that has its place.
pub(super) fn delivery_place(journey: &XmipJourneyStanding) -> Option<(u128, u128)> {
    Some((journey.group_queue()?, journey.group.as_ref()?.delivery))
}

/// Whether `journey`'s delivery heads its Group's sequence, where it is a
/// member of one: the set before it of the same key is complete.
///
/// # Errors
/// Xmip Storage did not answer.
pub fn group_heads(
    storage: &dyn XmipStorage,
    journey: &XmipJourneyStanding,
) -> Result<bool, String> {
    match delivery_place(journey) {
        Some((queue, delivery)) => heads(storage, queue, delivery),
        None => Ok(true),
    }
}

/// Whether a Message bound for `to` may be a member of a delivery by a
/// Send Port Group naming a Correlation: a Send Port of such a Group.
#[must_use]
pub fn grouped(sends: &Sends, to: &Subscriber) -> bool {
    let Subscriber::SendPort(port) = to else {
        return false;
    };
    sends
        .groups
        .iter()
        .any(|group| group.send_ports.contains(port) && point(sends, &group.name).is_some())
}

/// Whether `journey` is a member of a delivery by a Send Port Group naming
/// a Correlation that has not taken its place in the Group's sequence yet.
#[must_use]
pub fn waits_for_group(sends: &Sends, journey: &XmipJourneyStanding) -> bool {
    journey.group_queue().is_none()
        && journey
            .group
            .as_ref()
            .is_some_and(|group| point(sends, &group.name).is_some())
}
