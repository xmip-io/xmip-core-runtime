//! Step only the disposable node's wall clock. Lease budgets, test deadlines
//! and the operating system clocks continue to advance normally.
use xcore::{Clock, SystemClock, clock::Stepped};

#[derive(Default)]
pub(super) struct Offset(Stepped);

impl Offset {
    pub(super) fn set(&self, seconds: i64) {
        self.0
            .set_wall(i128::from(seconds) * xcore::clock::NANOS_A_SECOND);
    }
}

impl Clock for Offset {
    fn unix_timestamp_nanos(&self) -> i128 {
        SystemClock.unix_timestamp_nanos() + self.0.unix_timestamp_nanos()
    }

    fn monotonic_nanos(&self) -> i128 {
        SystemClock.monotonic_nanos()
    }
}
