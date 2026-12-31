//! Operator faults are derived on publication from the original Ledger times.
//! Keep one actionable signal per category and node, independent of filters.
use crate::tuning::Tuning;
use observe::{Health, HealthRecord, Snapshot, XmipDeadMessage};
use xcore::clock::nanos;

pub(super) struct Overdue {
    pub(super) suspension: i128,
    dmq: i128,
    unmatched: Option<String>,
    delivery: Option<String>,
    work: Option<String>,
}

impl Overdue {
    pub(super) fn new(now: i64, tuning: &Tuning) -> Self {
        Self {
            suspension: i128::from(now) - nanos(tuning.suspension_grace),
            dmq: i128::from(now) - nanos(tuning.dmq_grace),
            unmatched: None,
            delivery: None,
            work: None,
        }
    }

    pub(super) fn dead(&mut self, entry: &XmipDeadMessage) {
        if i128::from(entry.received_unix_nanos) <= self.dmq && self.unmatched.is_none() {
            self.unmatched = Some(format!(
                "DMQ grace period expired for Message {}. Check Subscriptions before Replay.",
                entry.message
            ));
        }
    }

    pub(super) fn send(&mut self, port: &str, since: i128) {
        if since <= self.suspension && self.delivery.is_none() {
            self.delivery = Some(format!(
                "Suspension grace period expired at Send Port {port}. Verify delivery before Resume."
            ));
        }
    }

    pub(super) fn process(&mut self, name: &str, since: i128) {
        if since <= self.suspension && self.work.is_none() {
            self.work = Some(format!(
                "Suspension grace period expired in Work Process {name}. Inspect Instances before Resume."
            ));
        }
    }

    pub(super) fn publish(self, snapshot: &mut Snapshot, node: &str, now: i64) {
        for (kind, message) in [
            ("DMQ", self.unmatched),
            ("Send", self.delivery),
            ("WorkProcess", self.work),
        ] {
            if let Some(evidence) = message {
                snapshot.record_health(HealthRecord {
                    scope: format!("{node}/OperatorFault/{kind}"),
                    health: Health::Done,
                    severity: Health::Done.severity(),
                    evidence,
                    observed_unix_nanos: now,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn operator_faults_use_distinct_deadlines_and_clear_with_the_queue() {
        let tuning = Tuning {
            dmq_grace: Duration::from_secs(2),
            suspension_grace: Duration::from_secs(3),
            ..Tuning::default()
        };
        let scope = configure::fixture::test_cluster().node_scope(0);
        let check = |now, pending| {
            let mut due = Overdue::new(now, &tuning);
            if pending {
                due.dead(&XmipDeadMessage {
                    received_unix_nanos: 1,
                    ..Default::default()
                });
                due.send("Orders", 1);
                due.process("Approval", 1);
            }
            let mut snapshot = Snapshot::new();
            due.publish(&mut snapshot, &scope, now);
            snapshot.health_records().count()
        };
        assert_eq!(check(2_000_000_000, true), 0);
        assert_eq!(check(2_000_000_001, true), 1);
        assert_eq!(check(3_000_000_001, true), 3);
        assert_eq!(check(3_000_000_002, false), 0);
    }
}
