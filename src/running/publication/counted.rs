//! What a running node counted, recorded on its snapshot, and the Messages
//! that failed at each of its Send Ports.

use std::collections::BTreeMap;

use observe::{Count, Figure, Kind, Snapshot, XmipFailedMessages};

use super::drawn::counts;
use crate::running::Running;
use crate::send_step::PortFigures;

impl Running {
    /// What [`counts`] says the node counted, recorded at `now`: a count
    /// over the window it has counted in, open since the node started its
    /// counters, and a level at the moment it was read.
    pub(super) fn count(&self, snapshot: &mut Snapshot, node: &str, now: i64) {
        let figures = self.send.figures();
        let placed = self.tally.placed_counts();
        let tally = self.tally.outcomes();
        let mut measured = counts(node, tally, figures, &placed, &self.locations);
        measured.push((
            node.to_owned(),
            observe::Counted::PublisherStartedNs,
            self.publisher_started_ns,
        ));
        let opened = i64::try_from(self.publisher_started_ns)
            .unwrap_or(now)
            .min(now);
        for (scope, counted, value) in measured {
            let window_start_unix_nanos = match Figure::of(counted).kind {
                Kind::Window => opened,
                Kind::Gauge => now,
            };
            snapshot.record_count(Count {
                scope,
                counted,
                value,
                window_start_unix_nanos,
                window_end_unix_nanos: now,
                observed_unix_nanos: now,
            });
        }
    }
}

/// The Messages that failed at every Send Port of `figures`, each as
/// [`PortFigures::published`] says it — a Port with none now among them.
pub(super) fn failed_messages(
    node: &str,
    figures: &BTreeMap<String, PortFigures>,
) -> Vec<XmipFailedMessages> {
    let published = figures
        .iter()
        .map(|(port, figures)| figures.published(node, port));
    published.collect()
}
