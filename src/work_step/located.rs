//! A Receive Location's and a Send Location's Instances, beside a Work
//! Process's (`runtime-model.md` section 22; ADR-0066, amendment
//! 2026-12-09; open problem 445): each Message a Receive Location received
//! and published, identified by the Message, and each Journey a Send
//! Location sent or tried for its Send Port — the one its failover took —
//! identified by the Journey, as the Retry and Dismiss of a
//! Message that failed there name it. Each says its path, where its Message
//! went (`super::path`). The acts an operator takes on one are its type's,
//! never a list's.
//!
//! **Read from the Journey Hop table** by where (`journey_hop_definition`):
//! the newest received or sent hops of the Definition, then each hop, a
//! Journey sent read for its state. A node publishes the newest
//! [`INSTANCE_WINDOW`] of each Receive Location and Send Location it runs, read
//! again once a scan, an Instance's path read again only where it changed
//! or settles; the rest are read from the Ledger (`xmip_instances_v1`).

use std::collections::BTreeMap;
use std::sync::Mutex;

use configure::ConfiguredLocation;
use journey::JourneyState;
use observe::work_process_instance::InstanceKind;
use observe::{WorkProcessInstance, WorkProcessInstances};
use persist::storage::{Ask, HopRecord, Query, Span, Step};
use xcore::clock::nanos;
use xcore::lock::Locked;
use xcore::{JourneyId, MessageId};

use super::WorkStep;
use super::instances::{INSTANCE_PAGE, INSTANCE_WINDOW};
use super::path::settling;

/// The Receive Locations and Send Locations a node lists Instances of, and
/// what it last published of each.
#[derive(Default)]
pub(super) struct Located {
    /// Each, by kind and configured name.
    definitions: Vec<(InstanceKind, String)>,
    /// What it published of each, by its place in `definitions`, and when
    /// it read it, on the step's clock.
    windows: Mutex<Vec<Option<(i128, WorkProcessInstances)>>>,
}

impl WorkStep {
    /// This step, listing the Instances of the Receive Locations `received`
    /// and the Send Locations `sent` too: the ones its node starts.
    #[must_use]
    pub fn locating(
        mut self,
        received: &[ConfiguredLocation],
        sent: &[ConfiguredLocation],
    ) -> Self {
        let named = |kind: InstanceKind, locations: &[ConfiguredLocation]| {
            let names = locations.iter().map(|location| location.name.clone());
            names.map(move |name| (kind, name)).collect::<Vec<_>>()
        };
        let mut definitions = named(InstanceKind::ReceiveLocation, received);
        definitions.extend(named(InstanceKind::SendLocation, sent));
        let windows = definitions.iter().map(|_| None).collect();
        self.located = Located {
            definitions,
            windows: Mutex::new(windows),
        };
        self
    }

    /// The Receive Locations and Send Locations this node lists Instances of.
    #[must_use]
    pub fn located(&self) -> &[(InstanceKind, String)] {
        &self.located.definitions
    }

    /// The Instances of the Receive Location or Send Location `name`, newest
    /// first, at most `most` (0: [`INSTANCE_PAGE`]), read from the Ledger.
    ///
    /// # Errors
    /// REFUSED where this node runs no such Definition; FAILED where Xmip
    /// Storage did not answer.
    pub fn located_instances(
        &self,
        kind: InstanceKind,
        name: &str,
        most: u32,
    ) -> Result<WorkProcessInstances, String> {
        if !self
            .located
            .definitions
            .iter()
            .any(|(one, named)| *one == kind && named == name)
        {
            return Err(format!(
                "REFUSED: {} runs no {} {name}",
                self.node,
                kind.word()
            ));
        }
        let most = if most == 0 { INSTANCE_PAGE } else { most };
        let instances = self.read_located(kind, name, most, &BTreeMap::new())?;
        Ok(self.listed(kind, name, instances))
    }

    /// What this node publishes of each Receive Location and Send Location it
    /// runs: the newest Instances, read again once a scan; one a read did
    /// not answer for is published as it was.
    pub(super) fn located_published(&self) -> Vec<WorkProcessInstances> {
        let now = self.clock.monotonic_nanos();
        let most = INSTANCE_WINDOW.try_into().unwrap_or(u32::MAX);
        let mut published = Vec::with_capacity(self.located.definitions.len());
        for (at, (kind, name)) in self.located.definitions.iter().enumerate() {
            let kept = self.located.windows.locked()[at].clone();
            let fresh = kept
                .as_ref()
                .is_some_and(|(when, _)| now - when < nanos(self.scan));
            let list = match kept {
                Some((_, list)) if fresh => list,
                kept => {
                    let known: BTreeMap<String, WorkProcessInstance> = kept
                        .map(|(_, list)| list.instances)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|one| (one.instance.clone(), one))
                        .collect();
                    match self.read_located(*kind, name, most, &known) {
                        Ok(instances) => {
                            let list = self.listed(*kind, name, instances);
                            self.located.windows.locked()[at] = Some((now, list.clone()));
                            list
                        }
                        Err(_) => self.listed(*kind, name, known.into_values().collect()),
                    }
                }
            };
            published.push(list);
        }
        published
    }

    fn listed(
        &self,
        kind: InstanceKind,
        name: &str,
        instances: Vec<WorkProcessInstance>,
    ) -> WorkProcessInstances {
        WorkProcessInstances {
            node: self.node.clone(),
            kind,
            work_process: name.to_string(),
            instances,
            ..WorkProcessInstances::default()
        }
    }

    /// The newest `most` Instances of `name`, read from the Ledger; one
    /// `known` already, at the same time, that settled, kept as it was.
    fn read_located(
        &self,
        kind: InstanceKind,
        name: &str,
        most: u32,
        known: &BTreeMap<String, WorkProcessInstance>,
    ) -> Result<Vec<WorkProcessInstance>, String> {
        let step = match kind {
            InstanceKind::ReceiveLocation => Step::Received,
            InstanceKind::SendLocation => Step::Sent,
            InstanceKind::WorkProcess => return Ok(Vec::new()),
        };
        let unanswered = |why: &dyn std::fmt::Display| {
            format!(
                "FAILED: Xmip Storage did not answer for {} {name}'s Instances: {why}",
                kind.word()
            )
        };
        let query = Query {
            ask: Ask::HopsAt {
                step,
                definition: name.to_string(),
                at: Span::ALL,
            },
            most,
            newest_first: true,
        };
        let wall = i64::try_from(self.clock.unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let mut instances = Vec::new();
        for id in self.storage.query(&query).map_err(|why| unanswered(&why))? {
            let Some(record) = self.storage.read_hop(id).map_err(|why| unanswered(&why))? else {
                continue;
            };
            let mut one = self.located_one(kind, &record);
            match known.get(&one.instance) {
                Some(was)
                    if was.updated_unix_nanos == one.updated_unix_nanos && !settling(was, wall) =>
                {
                    one.path.clone_from(&was.path);
                }
                _ => one.path = self.path([record.message])?,
            }
            instances.push(one);
        }
        Ok(instances)
    }

    /// The Instance `record` is, its path not yet read: a Message received,
    /// done once published; or a Journey sent, in the state its Journey
    /// says.
    fn located_one(&self, kind: InstanceKind, record: &HopRecord) -> WorkProcessInstance {
        let at = i64::try_from(record.at_unix_nanos).unwrap_or(i64::MAX);
        let (instance, state, waits_for) = match (kind, record.journey) {
            (InstanceKind::SendLocation, Some(journey)) => {
                let state = self
                    .storage
                    .read_journey(JourneyId::new(journey))
                    .ok()
                    .flatten()
                    .and_then(|read| JourneyState::worded(&read.facts.state));
                let (state, waits) = sent(state);
                (JourneyId::new(journey).to_string(), state, waits)
            }
            _ => (MessageId::new(record.message).to_string(), "completed", ""),
        };
        let stopped = matches!(state, "completed" | "failed" | "dismissed").then_some(at);
        WorkProcessInstance {
            instance,
            state: state.to_string(),
            waits_for: waits_for.to_string(),
            updated_unix_nanos: at,
            started_unix_nanos: at,
            stopped_unix_nanos: stopped,
            ..WorkProcessInstance::default()
        }
    }
}

/// What a Journey a Send Location sent is said to be, by its state, and what it
/// waits for: done, failed or dismissed; waiting for its next try where it
/// recovers; running while it is sent.
const fn sent(state: Option<JourneyState>) -> (&'static str, &'static str) {
    match state {
        Some(JourneyState::Completed) => ("completed", ""),
        Some(JourneyState::Failed) => ("failed", ""),
        Some(JourneyState::Dismissed) => ("dismissed", ""),
        Some(JourneyState::Recovering) => ("waiting", "time"),
        Some(JourneyState::Waiting | JourneyState::Suspended) => ("waiting", ""),
        Some(JourneyState::Active) | None => ("running", ""),
    }
}
