//! Where a Message's send stands at its Send Port across passes: what the
//! send step keeps between them, so a retry tries again where the last pass
//! left off (`super::depart_to`).

use std::time::Duration;

use journey::{Attempts, Prepared};

/// Where a Message's send stands at its Send Port, across passes: what
/// the send step keeps between them, so a retry tries again where the last
/// pass left off. Its active Location and tries are the Journey's
/// `attempts`, written with every hand-on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// Sent: not tried again.
    pub sent: bool,
    /// The active Send Location, by its place in the Port's order.
    pub location: usize,
    /// How often the active Location has been tried.
    pub tries: u32,
    /// Every Location failed its tries: why, in words. Not tried again.
    pub given_up: Option<String>,
    /// Its backoff: how long its Port's guards asked it to wait after a try.
    pub after: Option<Duration>,
    /// What this pass made for each far end it tried: the Xmip Stream taken,
    /// the one made and the Xmip Message that left, for the Journey's entry.
    pub prepared: Vec<Prepared>,
    /// The fence of the claim this pass is made under, handed to the far
    /// end beside the deduplication key; zero where it is made under none.
    pub fence: u64,
}

impl Progress {
    /// Where a Journey's `attempts` in the Ledger left its send.
    #[must_use]
    pub fn of(attempts: Attempts) -> Self {
        Self {
            location: attempts.location as usize,
            tries: attempts.tries,
            ..Self::default()
        }
    }

    /// The Journey's `attempts`, as this leaves them.
    #[must_use]
    pub fn attempts(&self) -> Attempts {
        Attempts {
            location: u32::try_from(self.location).unwrap_or(u32::MAX),
            tries: self.tries,
        }
    }

    /// Still to be tried, after its backoff.
    #[must_use]
    pub const fn waiting(&self) -> bool {
        !self.sent && self.given_up.is_none()
    }
}
