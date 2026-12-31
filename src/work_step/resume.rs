//! A failed arrival may have no failed Instance and no configured
//! sequence. Its queue position orders dispatch, but two pool threads
//! can still race. Reserve its keys with Resume and release them in
//! the turn that accepts the arrival, even when it waits on a timer.

use journey::{XmipJourneyStanding, XmipJourneyState};
use persist::storage::Hold;

use super::running::Running;

pub(super) fn queues(
    running: &Running,
    journey: &XmipJourneyStanding,
    keys: &[(u32, String)],
) -> Vec<u128> {
    if !journey.sequences().is_empty() || journey.state() == XmipJourneyState::Waiting {
        return Vec::new();
    }
    keys.iter().map(|key| running.correlation(key)).collect()
}

pub(super) fn places(
    running: &Running,
    journey: &XmipJourneyStanding,
    keys: &[(u32, String)],
) -> Vec<Hold> {
    queues(running, journey, keys)
        .into_iter()
        .map(|queue| Hold {
            queue,
            journey: journey.journey_id(),
            body: Vec::new(),
        })
        .collect()
}
