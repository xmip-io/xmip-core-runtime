//! Which Messages of a Publication's Journeys a Subscription holds, decided before
//! the Publication is written and counted once it is durable: what the
//! Publication's one write keeps at the end of each queue
//! (`persist::storage::Hold`), so a refused write holds nothing anywhere.

use std::collections::BTreeMap;

use journey::XmipJourneyStanding;
use persist::storage::Hold;
use route::{Promoted, Subscriber};
use xaudit::program_audit::Prepared;
use xcore::{ExecutionPhase, Severity};

use super::Pickup;
use crate::debugging::{PausedHere, Reaching};
use crate::ledger::Created;

/// Which Messages of a Publication's Journeys a Subscription holds: what the
/// Publication's write keeps, and what the node counts once it is durable.
#[derive(Debug, Default)]
pub struct Holding {
    holds: Vec<Hold>,
    held: Vec<(usize, String)>,
    picked: Vec<usize>,
    payload_bytes: Option<u64>,
    /// Those a breakpoint paused, held in the cluster's queue of paused
    /// Journeys in place of their destination's (`crate::debugging`).
    paused: Vec<PausedHere>,
}

/// Per-subscription totals for a streamed batch, independent of child count,
/// and what paused of it.
#[derive(Default)]
pub(crate) struct Totals {
    rows: BTreeMap<usize, (u64, u64, u64)>,
    paused: Vec<PausedHere>,
}

impl Totals {
    pub(crate) fn add(&mut self, holding: &mut Holding) {
        self.paused.append(&mut holding.paused);
        for &index in &holding.picked {
            let row = self.rows.entry(index).or_default();
            row.0 += 1;
            row.1 = row
                .1
                .saturating_add(holding.payload_bytes.unwrap_or_default());
        }
        for &(index, _) in &holding.held {
            self.rows.entry(index).or_default().2 += 1;
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.paused.extend(other.paused);
        for (index, (picked, bytes, held)) in other.rows {
            let row = self.rows.entry(index).or_default();
            row.0 += picked;
            row.1 = row.1.saturating_add(bytes);
            row.2 += held;
        }
    }

    /// One summary per matched rule, regardless of the number of Messages.
    pub(crate) fn summaries(&self, pickup: &Pickup, instance: u128) -> Vec<Prepared> {
        let Some(audit) = &pickup.audit else {
            return Vec::new();
        };
        self.rows
            .iter()
            .map(|(&index, &(picked, _, held))| {
                let fields = pickup.route_fields(index, instance, picked, held);
                audit.prepare(
                    "subscription.routed",
                    ExecutionPhase::Finished,
                    Severity::Information,
                    None,
                    fields,
                )
            })
            .collect()
    }

    pub(crate) fn publish(self, pickup: &Pickup) {
        self.paused.iter().for_each(PausedHere::written);
        if self.rows.is_empty() {
            return;
        }
        let mut state = pickup.lock();
        let mut wake = false;
        for (index, (picked, bytes, held)) in self.rows {
            let entry = &mut state.entries[index];
            entry.picked_up += picked;
            entry.payload_bytes = entry.payload_bytes.map(|n| n.saturating_add(bytes));
            entry.held += held;
            if held > 0 && !entry.standing.paused {
                entry.pending = true;
                wake = true;
            }
        }
        drop(state);
        if wake {
            pickup.wake.notify_all();
        }
    }
}

impl Holding {
    /// Attribute actual Message payload length without reading or buffering its body.
    #[must_use]
    pub fn measured(mut self, bytes: u64) -> Self {
        self.payload_bytes = Some(bytes);
        self
    }

    /// What the Publication keeps, one per Message held.
    #[must_use]
    pub fn holds(&self) -> &[Hold] {
        &self.holds
    }

    /// What the Publication keeps, moved out while retaining its pickup
    /// bookkeeping for the acknowledgement after the write succeeds.
    #[must_use]
    pub fn take_holds(&mut self) -> Vec<Hold> {
        std::mem::take(&mut self.holds)
    }

    /// Of the Journeys a Publication `created`, those whose Message no
    /// Subscription holds and no breakpoint paused, each with where it leads:
    /// what goes on to be sent now.
    #[must_use]
    pub fn departing<'a>(
        &self,
        created: &'a [Created],
    ) -> Vec<(&'a XmipJourneyStanding, &'a Subscriber)> {
        let held = |name: &str| self.held.iter().any(|(_, held)| held == name);
        let paused = |journey: &XmipJourneyStanding| {
            let id = journey.journey_id().value();
            self.paused.iter().any(|paused| paused.journey() == id)
        };
        created
            .iter()
            .filter(|one| !held(&one.subscription) && !paused(&one.journey))
            .map(|one| (&one.journey, &one.to))
            .collect()
    }
}

impl Pickup {
    /// Which Messages of the Journeys a Publication `created` — one for each
    /// Subscription routing matched and each Send Port it reaches, in
    /// routing's order — a Subscription holds: one that is paused, or whose
    /// queue holds anything still; and which of the rest a breakpoint pauses,
    /// over what `promoted` says their Message promoted (`crate::debugging`).
    /// What the holder keeps beside each is `body`'s, asked once, where one is
    /// held.
    pub fn holding(
        &self,
        created: &[Created],
        promoted: &Promoted,
        body: impl FnOnce() -> Vec<u8>,
    ) -> Holding {
        let reaching = self.debugging.reaching();
        self.held(
            created,
            body,
            (false, reaching.as_ref().map(|at| (at, promoted))),
        )
    }

    /// Which Messages of the Journeys `created` its Subscription holds — as
    /// [`Pickup::holding`] decides, or, where `every` says, all of them: what a Replay from the
    /// Dead Message Queue creates has no receive cycle to depart from, so each
    /// is held and picked up from its queue as a resume picks up.
    pub(super) fn held(
        &self,
        created: &[Created],
        body: impl FnOnce() -> Vec<u8>,
        (every, reaching): (bool, Option<(&Reaching, &Promoted)>),
    ) -> Holding {
        let mut holding = Holding::default();
        let mut queued = Vec::new();
        let mut at = Vec::new();
        let state = self.lock();
        for Created {
            journey,
            subscription,
            ..
        } in created
        {
            let name = subscription.as_str();
            let Some(index) = state.index(name) else {
                continue;
            };
            let entry = &state.entries[index];
            if !every && !entry.standing.paused && entry.held == 0 {
                holding.picked.push(index);
                if let Some((reaching, _)) = reaching
                    && reaching.stands_on(name)
                {
                    at.push((name, journey));
                }
                continue;
            }
            queued.push((entry.queue, journey.journey_id()));
            holding.held.push((index, name.to_string()));
        }
        drop(state);
        if !queued.is_empty() || !at.is_empty() {
            let kept = body();
            if let Some((reaching, promoted)) = reaching {
                for one in at {
                    if let Some(paused) = reaching.paused(one, promoted, &kept) {
                        queued.push((reaching.queue(), one.1.journey_id()));
                        holding.paused.push(paused);
                    }
                }
            }
            holding.holds = queued
                .into_iter()
                .map(|(queue, journey)| Hold {
                    queue,
                    journey,
                    body: kept.clone(),
                })
                .collect();
        }
        holding
    }

    /// The Publication `holding` was decided for is durable: count what
    /// each Subscription picked up and holds, and wake the node for what an
    /// active one holds.
    pub fn published(&self, holding: &Holding) {
        holding.paused.iter().for_each(PausedHere::written);
        let mut state = self.lock();
        for index in &holding.picked {
            let entry = &mut state.entries[*index];
            entry.picked_up += 1;
            entry.payload_bytes = entry
                .payload_bytes
                .zip(holding.payload_bytes)
                .map(|(before, bytes)| before.saturating_add(bytes));
        }
        let mut woken = false;
        for (index, _) in &holding.held {
            let entry = &mut state.entries[*index];
            entry.held += 1;
            if !entry.standing.paused {
                entry.pending = true;
                woken = true;
            }
        }
        drop(state);
        if woken {
            self.wake.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configured_subscription::ConfiguredSubscription;
    use crate::fixture::subscription;
    use audit_file::FileSink;
    use xaudit::program_audit::ProgramAudit;

    #[test]
    fn preparation_groups_one_version_per_matched_rule_and_writes_nothing() {
        let at = file::temporary::Folder::new("runtime-versioned-turn");
        let audit = ProgramAudit::new("versioned turn", Some(FileSink::new(&*at)));
        let rules = vec![ConfiguredSubscription::unfiled(subscription("orders"))];
        let storage = std::sync::Arc::clone(crate::ledger::in_memory());
        let pickup = Pickup::open("turn-test", rules, storage, Some(audit)).expect("opened");
        let mut holding = Holding {
            picked: vec![0, 0],
            ..Holding::default()
        };
        let mut abandoned = Totals::default();
        abandoned.add(&mut holding);
        drop(abandoned.summaries(&pickup, 41));
        let mut committed = Totals::default();
        committed.add(&mut holding);
        committed.add(&mut holding);
        let summaries = committed.summaries(&pickup, 42);
        assert_eq!(summaries.len(), 1);
        let fields = &summaries[0].record().properties;
        assert_eq!(fields["instance"], "42");
        assert_eq!(fields["picked_up"], "4");
        assert_eq!(
            fields["subscription_version"],
            pickup.subscription_version("orders").expect("rule")
        );
        xaudit::keeper::settle();
        let data = std::fs::read(at.join(xaudit::audit_store::FILE_NAME)).expect("audit");
        assert!(
            !xaudit::audit_entry::parse(&data)
                .entries
                .iter()
                .any(|entry| entry.action == "subscription.routed")
        );
    }
}
