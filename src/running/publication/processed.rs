//! What a node publishes of each Work Process it runs, at its scope: its
//! mood and what waits in its queue (`crate::work_step::WorkFigures`).

use node::artifact::{self, ArtifactKind};
use observe::{Health, HealthRecord, Snapshot};

use crate::scope_pause::ScopePause;
use crate::work_step::WorkFigures;

/// Each of `figures` recorded at `now`, by a Send Port's own rule: Done once
/// a Message that failed there has waited for an operator since `cutoff`,
/// Fine otherwise, and Paused where `pause` holds it.
pub(super) fn record(
    snapshot: &mut Snapshot,
    node: &str,
    (figures, pause): (Vec<WorkFigures>, &ScopePause),
    (now, cutoff): (i64, i128),
) {
    for process in figures {
        let scope = artifact::beneath(node, ArtifactKind::WorkProcess, &process.name);
        let overdue = process.oldest_failure.is_some_and(|since| since <= cutoff);
        let mood = if overdue { Health::Done } else { Health::Fine };
        let (health, evidence) = pause.over(&scope, (mood, format!("Work Process; {process}")));
        snapshot.record_health(HealthRecord {
            scope,
            health,
            severity: health.severity(),
            evidence,
            observed_unix_nanos: now,
        });
    }
}
