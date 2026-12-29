//! What stands at a Send Port, and what stands in a send's way.

use super::super::Departure;
use crate::message_path::Runtime;
use crate::sending::Destination;
use std::time::Duration;

/// The Send Location `departure` stands at, by its configured name: the one
/// it was sent through, or the last tried; none where its Port has none here.
pub(super) fn standing_at(runtime: &Runtime<'_>, departure: &Departure) -> Option<String> {
    match runtime.sends.to(&departure.to) {
        Destination::Ports(ports) => ports
            .first()?
            .locations
            .get(departure.progress.location)
            .map(|sending| sending.configured.name.clone()),
        Destination::Process | Destination::Nowhere => None,
    }
}

/// A duration in nanoseconds, the most a `u64` holds at most.
pub(super) fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
