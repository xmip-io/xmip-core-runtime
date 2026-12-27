//! The pressure on what a running node bounds, in what it says of itself
//! (ADR-0076 clauses 1 and 2; `crate::pressure`): each resource its four
//! figures and its mood read across the window its publisher keeps, and at
//! `<node>/storage` the Ledger's sync time and the room left where its
//! Xmip Storage keeps its files, and beside them what it keeps there and
//! how fast that grows (ADR-0072, amendment 2026-12-09).
//!
//! A resource is published where the node uses it: each pool once it is
//! made, a lane's carries and their bytes where a Receive Location takes
//! that lane, its send places and their bytes where a Send Location does,
//! the Work pool's turns where the node runs a Work Process. The large lane
//! is published only where a Location takes large Messages.

use node::Stage;
use observe::{Counted, HealthRecord, Snapshot, Sustained, Unit};

use super::super::Running;
use crate::budget::Lane;
use crate::pressure::{self, gauged, record};

impl Running {
    /// The fullest bounded resource since the last topology publication.
    pub(super) fn peak_load(&self) -> f64 {
        let mut peak = self.work.peak_share().max(self.storage.peak_share());
        for (_, gauge) in self.budget.pools.each() {
            peak = peak.max(gauge.peak_share());
        }
        for lane in [Lane::Small, Lane::Large] {
            let budget = self.budget.lane(lane);
            peak = peak.max(self.send.peak_share(lane));
            peak = peak.max(budget.carries.gauge().peak_share());
            peak = peak.max(budget.received.gauge().peak_share());
            peak = peak.max(budget.sent.gauge().peak_share());
        }
        peak.min(1.0)
    }

    /// Each resource the node bounds at `node`, read at `now` across what
    /// `sustained` kept of it, recorded in `snapshot`.
    pub(super) fn pressure(
        &self,
        snapshot: &mut Snapshot,
        node: &str,
        (now, sustained): (i64, &mut Sustained),
    ) {
        for (resource, gauge) in self.budget.pools.each() {
            let read = (Unit::Threads, gauge.read(now));
            record(snapshot, (node, &resource), read, (now, &mut *sustained));
        }
        for flow in self.budget.limited.each() {
            let mood = flow.mood(sustained.limits().window);
            let scope = format!("{node}/{}/{}", pressure::SEGMENT, flow.resource());
            snapshot.record_health(HealthRecord {
                scope,
                health: mood.health,
                severity: mood.severity,
                evidence: mood.evidence,
                observed_unix_nanos: now,
            });
        }
        let takes = |stage: Stage, lane: Lane| {
            let mut started = self.locations.iter();
            started.any(|(at, _, _, of)| *at == stage && *of == lane)
        };
        for lane in [Lane::Small, Lane::Large] {
            let (word, budget) = (pressure::lane(lane), self.budget.lane(lane));
            let mut read = Vec::with_capacity(4);
            if takes(Stage::Receive, lane) {
                read.push(("carries", Unit::Places, budget.carries.gauge().read(now)));
                read.push((
                    "received-bytes",
                    Unit::Bytes,
                    budget.received.gauge().read(now),
                ));
            }
            if takes(Stage::Send, lane) {
                read.push((
                    "send-admission",
                    Unit::Places,
                    self.send.pressure(lane, now),
                ));
                read.push(("sent-bytes", Unit::Bytes, budget.sent.gauge().read(now)));
            }
            for (resource, unit, pressure) in read {
                let resource = format!("{resource}/{word}");
                record(
                    snapshot,
                    (node, &resource),
                    (unit, pressure),
                    (now, &mut *sustained),
                );
            }
        }
        if !self.work.running().is_empty() {
            let read = (Unit::Places, self.work.pressure(now));
            record(snapshot, (node, "work-admission"), read, (now, sustained));
        }
        let storage = format!("{node}/storage");
        if let Some(synced) = self.tally.outcomes().disk_sync {
            let micros = u64::try_from(synced.as_micros()).unwrap_or(u64::MAX);
            snapshot.record_count(gauged(&storage, Counted::Sync, micros, now));
        }
        // Where the node keeps no Storage files, or its system cannot say
        // how much room is left, the figure is absent: never a guess.
        let kept = self.data.join(crate::storage::PLACE);
        if let Some(room) = pressure::room(&kept) {
            snapshot.record_count(gauged(&storage, Counted::Room, room, now));
        }
        // What it keeps there, and how fast that grew since the node first
        // measured it (ADR-0072, amendment 2026-12-09).
        if let Some(stored) = pressure::stored(&kept) {
            snapshot.record_count(gauged(&storage, Counted::Stored, stored, now));
            let since = *self.stored_since.get_or_init(|| (now, stored));
            if let Some(growth) = pressure::growth(since, (now, stored)) {
                snapshot.record_count(gauged(&storage, Counted::Growth, growth, now));
            }
        }
    }
}
