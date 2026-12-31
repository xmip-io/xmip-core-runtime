//! A sender can retry a Ledger completion across restarts without repeating
//! an accepted Stream. The receipt is local evidence. A replacement sender still
//! needs the destination to deduplicate by Journey ID (ADR-0018).

mod journal;

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

use journey::XmipJourneyStanding;
use xcore::{ExecutionId, XmipJourneyId, XmipMessageId};

use super::{Departure, SendStep};
use crate::departure::{Departed, Progress};

/// A Resume or a new Message on the same Journey must never inherit a receipt.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Version {
    message: XmipMessageId,
    last: Option<ExecutionId>,
    queue: u128,
}

impl Version {
    pub(super) fn of(departure: &Departure) -> Self {
        Self {
            message: departure.work.message.message_id(),
            last: last(&departure.work.journey),
            queue: departure.queue,
        }
    }
}

fn last(journey: &XmipJourneyStanding) -> Option<ExecutionId> {
    journey.last().map(|entry| entry.execution_id)
}

struct Receipt {
    version: Version,
    progress: Progress,
    departed: Vec<Departed>,
}

#[derive(Default)]
pub(super) struct Receipts {
    pending: BTreeMap<XmipJourneyId, Receipt>,
    checked: Option<XmipJourneyId>,
}

impl Receipts {
    fn next(&mut self) -> Option<(XmipJourneyId, Version)> {
        let start = self.checked.map_or(Unbounded, Excluded);
        let (&id, receipt) = self
            .pending
            .range((start, Unbounded))
            .next()
            .or_else(|| self.pending.first_key_value())?;
        self.checked = Some(id);
        Some((id, receipt.version))
    }
}

impl SendStep {
    pub(super) fn receipt(
        &self,
        id: XmipJourneyId,
        version: Version,
    ) -> Option<(Progress, Vec<Departed>)> {
        self.lock()
            .receipts
            .pending
            .get(&id)
            .filter(|receipt| receipt.version == version)
            .map(|receipt| (receipt.progress.clone(), receipt.departed.clone()))
    }

    pub(super) fn remember(
        &self,
        id: XmipJourneyId,
        version: Version,
        progress: &Progress,
        departed: &[Departed],
    ) {
        if progress.sent {
            let receipt = Receipt {
                version,
                progress: progress.clone(),
                departed: departed.to_vec(),
            };
            if let Some(folder) = &self.receipts_at
                && let Err(why) = journal::keep(folder, id, &receipt)
            {
                self.failed(&format!(
                    "cannot persist pending Send confirmation for {id}: {why}"
                ));
            }
            self.lock().receipts.pending.insert(id, receipt);
        }
    }

    pub(super) fn forget(&self, id: XmipJourneyId, version: Version) {
        let mut state = self.lock();
        let pending = &mut state.receipts.pending;
        if pending
            .get(&id)
            .is_some_and(|receipt| receipt.version == version)
        {
            let removed = pending.remove(&id);
            drop(state);
            if let (Some(folder), Some(receipt)) = (&self.receipts_at, removed)
                && let Err(why) = journal::remove(folder, id, &receipt)
            {
                self.failed(&format!("cannot retire Send confirmation for {id}: {why}"));
            }
        }
    }

    /// A lost reply can hide a committed completion. Another node can also
    /// finish it. Check one outstanding receipt per queue read, outside the
    /// lock, so neither case accumulates receipts for already retired work.
    pub(super) fn reconcile_receipt(&self) {
        let next = self.lock().receipts.next();
        let Some((id, version)) = next else {
            return;
        };
        let Ok(record) = self.storage.read_journey_standing(id) else {
            return;
        };
        if let Some(record) = record {
            let Ok(journey) = crate::ledger::standing(&record) else {
                return;
            };
            if last(&journey) == version.last {
                return;
            }
        }
        self.forget(id, version);
    }
}
