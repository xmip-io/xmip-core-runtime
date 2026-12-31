//! One Message that failed at a Send Port, as this node keeps it and as its
//! publication says it.

use persist::storage::Failed;
use xcore::XmipJourneyId;

/// A Message that failed, waiting in its Send Port's queue for an
/// operator's Resume or Dismiss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XmipFailedMessage {
    /// Storage time of the failure, preserved across restarts.
    pub since_unix_nanos: i128,
    pub journey: XmipJourneyId,
    /// Its place in its Send Port's queue: oldest lowest.
    pub place: u64,
    /// Why it failed, as its last entry says.
    pub reason: String,
}

/// The Message as its queue's index of failed Messages keeps it.
impl From<Failed> for XmipFailedMessage {
    fn from(failed: Failed) -> Self {
        Self {
            since_unix_nanos: failed.failed_unix_nanos,
            journey: failed.journey,
            place: failed.place,
            reason: failed.reason,
        }
    }
}

/// The Message as a publication, and every list of failed Messages, says
/// it.
impl From<XmipFailedMessage> for observe::XmipFailedMessage {
    fn from(failed: XmipFailedMessage) -> Self {
        Self {
            journey: failed.journey.to_string(),
            sequence: failed.place,
            reason: failed.reason,
        }
    }
}

impl XmipFailedMessage {
    /// The Message as a publication, and every list of failed Messages,
    /// says it, where it is kept on.
    #[must_use]
    pub fn published(&self) -> observe::XmipFailedMessage {
        self.clone().into()
    }
}
