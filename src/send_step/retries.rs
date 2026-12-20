//! Retry measurements use the existing send and backoff events. No queue scan.

use std::collections::BTreeMap;

use super::{SendStep, figures::at};
use crate::departure::Departed;

impl SendStep {
    /// Count a repeated pass once, including a pass that fails over to another
    /// Location. Losing a claim before trying a Location is not an attempt.
    pub(super) fn retried(&self, port: &str, outcomes: &[Departed]) {
        if outcomes.iter().any(|outcome| {
            matches!(
                outcome,
                Departed::Sent { .. } | Departed::Failed { .. } | Departed::NotPermitted { .. }
            )
        }) {
            at(&mut self.lock().figures, port, |figures| {
                figures.retry_attempts = figures.retry_attempts.saturating_add(1);
                if outcomes.iter().any(Departed::sent) {
                    figures.retry_successes = figures.retry_successes.saturating_add(1);
                }
            });
        }
    }
}

/// Monotonic deadlines and start times. Coincident waits share one entry.
/// Expire on both paths so an unobserved Port retains no history of past waits.
#[derive(Default)]
pub(super) struct Waits {
    deadlines: BTreeMap<(i128, i128), u64>,
    // A later wait can expire first. Keep both orderings so reading a
    // busy Port never walks its entire backlog under the send lock.
    starts: BTreeMap<i128, u64>,
    pending: u64,
}

impl Waits {
    fn expire(&mut self, now: i128) {
        while let Some((&(end, began), &count)) = self.deadlines.first_key_value() {
            if end > now {
                break;
            }
            self.deadlines.pop_first();
            self.pending -= count;
            if let Some(at) = self.starts.get_mut(&began) {
                *at -= count;
                if *at == 0 {
                    self.starts.remove(&began);
                }
            }
        }
    }

    pub(super) fn note(&mut self, began: i128, end: i128) {
        self.expire(began);
        if end > began {
            *self.deadlines.entry((end, began)).or_default() += 1;
            *self.starts.entry(began).or_default() += 1;
            self.pending += 1;
        }
    }

    pub(super) fn oldest(&mut self, now: i128, waiting: u64) -> Option<u64> {
        self.expire(now);
        // A restart, shared queue or stale Storage reading can leave a gap.
        if waiting == 0 || self.pending != waiting {
            return None;
        }
        let (&began, _) = self.starts.first_key_value()?;
        u64::try_from(now.saturating_sub(began) / 1_000_000).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::Waits;

    #[test]
    fn oldest_wait_tracks_current_timers_and_rejects_partial_knowledge() {
        let mut waits = Waits::default();
        assert_eq!(waits.oldest(0, 1), None);
        waits.note(0, 10_000_000);
        waits.note(0, 10_000_000);
        waits.note(2_000_000, 6_000_000);
        assert_eq!(waits.oldest(5_000_000, 3), Some(5));
        assert_eq!(waits.oldest(5_000_000, 4), None);
        assert_eq!(waits.oldest(6_000_000, 2), Some(6));
        assert_eq!(waits.oldest(10_000_000, 0), None);
        assert!(waits.deadlines.is_empty());
        assert!(waits.starts.is_empty());
        waits.note(10_000_000, 15_000_000);
        waits.note(10_000_000, 12_000_000);
        waits.note(11_000_000, 18_000_000);
        assert_eq!(waits.oldest(12_000_000, 2), Some(2));
        assert_eq!(waits.oldest(15_000_000, 1), Some(4));
    }
}
