//! What a node's pickup keeps under its one lock: each Subscription, its
//! standing as the administration database keeps it, how many its queue in
//! the Ledger holds, and how far the node has read that queue (ADR-0013,
//! amendment 2026-09-30; `runtime-model.md` section 9).
//!
//! Nothing here is the only copy of anything: what is held is in the
//! Ledger and what is paused in the administration database, both through
//! Xmip Storage. A restart reads both back; what is in memory is where the
//! node is in reading them.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use observe::{PauseState, Subscription as Published};
use persist::storage::SubscriptionStateRecord;

use crate::configured_subscription::ConfiguredSubscription;

/// A Subscription's standing: operator state, what is paused, by whom and
/// when (`deployment-model.md` section 7), as the administration database
/// keeps it in its row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Standing {
    pub(super) paused: bool,
    /// Who paused it; empty while it is active.
    pub(super) by: String,
    /// When its state began, in unix nanoseconds.
    pub(super) since_unix_nanos: i64,
}

impl Standing {
    /// The row of the Subscription `name` on `node`, whose queue is `queue`.
    pub(super) fn record(&self, queue: u128, node: &str, name: &str) -> SubscriptionStateRecord {
        SubscriptionStateRecord {
            subscription: queue,
            node: node.to_string(),
            name: name.to_string(),
            paused: self.paused,
            paused_by: self.paused.then(|| self.by.clone()),
            since_unix_nanos: u64::try_from(self.since_unix_nanos).unwrap_or_default(),
        }
    }
}

impl From<SubscriptionStateRecord> for Standing {
    fn from(kept: SubscriptionStateRecord) -> Self {
        Self {
            paused: kept.paused,
            by: kept.paused_by.unwrap_or_default(),
            since_unix_nanos: i64::try_from(kept.since_unix_nanos).unwrap_or(i64::MAX),
        }
    }
}

pub(super) struct State {
    pub(super) entries: Vec<Entry>,
    /// Whether what each entry stands at and holds is still to be read back
    /// (`super::read_back`).
    pub(super) unread: bool,
    /// Whether its node stops: nothing more is waited for.
    pub(super) closed: bool,
}

pub(super) struct Entry {
    pub(super) configured: ConfiguredSubscription,
    /// Its queue in the Ledger, and the identifier its standing is kept by.
    pub(super) queue: u128,
    pub(super) standing: Standing,
    /// Held by an act on it while its standing is written.
    pub(super) acting: Arc<Mutex<()>>,
    /// How many its queue holds, kept in step with each write.
    pub(super) held: u64,
    pub(super) picked_up: u64,
    pub(super) payload_bytes: Option<u64>,
    /// The place the next read of its queue starts from.
    pub(super) cursor: u64,
    /// Let go of to the node and not yet done with.
    pub(super) taken: BTreeSet<u64>,
    /// Whether its queue may hold what the node has not read.
    pub(super) pending: bool,
    /// Not read again before this, on the node's clock, after a read that
    /// failed.
    pub(super) not_before: Option<i128>,
}

impl Entry {
    /// Whether the node has its queue to read at `now`.
    pub(super) fn ready(&self, now: i128) -> bool {
        self.pending && !self.standing.paused && self.not_before.is_none_or(|at| at <= now)
    }
}

impl State {
    pub(super) fn index(&self, name: &str) -> Option<usize> {
        self.entries
            .iter()
            .position(|entry| entry.configured.name() == name)
    }

    /// What an act on the Subscription called `name` holds.
    pub(super) fn acting(&self, name: &str) -> Option<Arc<Mutex<()>>> {
        let index = self.index(name)?;
        Some(Arc::clone(&self.entries[index].acting))
    }

    /// When the first queue that could not be read is to be read again,
    /// where one waits to be.
    pub(super) fn again_at(&self) -> Option<i128> {
        let waiting = |entry: &&Entry| entry.pending && !entry.standing.paused;
        let entries = self.entries.iter().filter(waiting);
        entries.filter_map(|entry| entry.not_before).min()
    }

    /// Whether any queue is the node's to read at `now`.
    pub(super) fn ready(&self, now: i128) -> bool {
        self.entries.iter().any(|entry| entry.ready(now))
    }

    /// Every Subscription as the node at `node` publishes it, in the order
    /// routing asks them.
    pub(super) fn standing(&self, node: &str) -> Vec<Published> {
        self.entries
            .iter()
            .map(|entry| Published {
                node: node.to_string(),
                name: entry.configured.name().to_string(),
                application: entry.configured.application.clone(),
                filter: entry.configured.subscription.filter.text().to_string(),
                destination: entry.configured.destination(),
                send_ports: entry.configured.ports.clone(),
                destination_nodes: entry.configured.destination_nodes.clone(),
                file: entry.configured.file.clone(),
                configuration: entry.configured.entry.clone(),
                state: if entry.standing.paused {
                    PauseState::Paused
                } else {
                    PauseState::Active
                },
                by: entry.standing.by.clone(),
                picked_up: entry.picked_up,
                payload_bytes: entry.payload_bytes,
                held: entry.held,
                since_unix_nanos: entry.standing.since_unix_nanos,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_standing_comes_back_from_its_row_as_it_was() {
        let paused = Standing {
            paused: true,
            by: "an operator — åäö".to_string(),
            since_unix_nanos: 3,
        };
        let active = Standing {
            since_unix_nanos: 4,
            ..Standing::default()
        };
        let cluster = configure::fixture::test_cluster();
        let scope = format!("xmip:///{}/node/{}", cluster.name, cluster.node(0).name);
        for standing in [paused, active] {
            let row = standing.record(9, &scope, "Orders");
            assert_eq!((row.subscription, row.name.as_str()), (9, "Orders"));
            assert_eq!(
                row.paused_by.is_some(),
                standing.paused,
                "none while active"
            );
            assert_eq!(Standing::from(row), standing);
        }
    }
}
