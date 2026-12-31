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
use journey::XmipJourneyState;
use node::Stage;
use observe::work_process_instance::InstanceKind;
use observe::{WorkProcessInstance, WorkProcessInstances};
use persist::storage::{Ask, HopRecord, Query, Span, Step};
use xcore::clock::nanos;
use xcore::lock::Locked;
use xcore::{XmipJourneyId, XmipMessageId};

use super::WorkStep;
use super::instances::{INSTANCE_PAGE, INSTANCE_WINDOW};
use super::path::settling;
use crate::execution_tree::ExecutionTree;

/// The Receive Locations and Send Locations a node lists Instances of, and
/// what it last published of each.
#[derive(Default)]
pub(super) struct Located {
    /// Each, by kind, configured name and the Port it belongs to.
    definitions: Vec<(InstanceKind, String, String)>,
    /// What it published of each, by its place in `definitions`, and when
    /// it read it, on the step's clock.
    windows: Mutex<Vec<Option<(i128, WorkProcessInstances)>>>,
}

impl WorkStep {
    /// This step, listing the Instances of the Receive Locations and the
    /// Send Locations `tree` starts too, each with the Port it belongs to
    /// ([`ExecutionTree::port`]).
    #[must_use]
    pub fn locating(mut self, tree: &ExecutionTree) -> Self {
        let named = |kind: InstanceKind, stage: Stage, locations: &[ConfiguredLocation]| {
            locations
                .iter()
                .map(|location| {
                    let port = tree.port(stage, &location.name).unwrap_or_default();
                    (kind, location.name.clone(), port.to_string())
                })
                .collect::<Vec<_>>()
        };
        let received = &tree.receive_locations_to_start;
        let mut definitions = named(InstanceKind::ReceiveLocation, Stage::Receive, received);
        let sent = &tree.send_locations_to_start;
        definitions.extend(named(InstanceKind::SendLocation, Stage::Send, sent));
        let windows = definitions.iter().map(|_| None).collect();
        self.located = Located {
            definitions,
            windows: Mutex::new(windows),
        };
        self
    }

    /// The Receive Locations and Send Locations this node lists Instances
    /// of, each by kind, configured name and the Port it belongs to.
    #[must_use]
    pub fn located(&self) -> &[(InstanceKind, String, String)] {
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
        let Some(definition) = self
            .located
            .definitions
            .iter()
            .find(|(one, named, _)| *one == kind && named == name)
        else {
            return Err(format!(
                "REFUSED: {} runs no {} {name}",
                self.node,
                kind.word()
            ));
        };
        let most = if most == 0 { INSTANCE_PAGE } else { most };
        let instances = self.read_located(kind, name, most, &BTreeMap::new())?;
        Ok(self.listed(definition, instances))
    }

    /// What this node publishes of each Receive Location and Send Location it
    /// runs: the newest Instances, read again once a scan; one a read did
    /// not answer for is published as it was.
    pub(super) fn located_published(&self) -> Vec<WorkProcessInstances> {
        let now = self.clock.monotonic_nanos();
        let most = INSTANCE_WINDOW.try_into().unwrap_or(u32::MAX);
        let mut published = Vec::with_capacity(self.located.definitions.len());
        for (at, definition) in self.located.definitions.iter().enumerate() {
            let (kind, name, _) = definition;
            let kept = self.located.windows.locked()[at].clone();
            let fresh = kept
                .as_ref()
                .is_some_and(|(when, _)| now - when < nanos(self.scan));
            let list = match kept {
                Some((_, list)) if fresh => list,
                kept => {
                    let known: BTreeMap<String, WorkProcessInstance> = kept
                        .map_or_default(|(_, list)| list.instances)
                        .into_iter()
                        .map(|one| (one.instance.clone(), one))
                        .collect();
                    match self.read_located(*kind, name, most, &known) {
                        Ok(instances) => {
                            let list = self.listed(definition, instances);
                            self.located.windows.locked()[at] = Some((now, list.clone()));
                            list
                        }
                        Err(_) => self.listed(definition, known.into_values().collect()),
                    }
                }
            };
            published.push(list);
        }
        published
    }

    /// The list of `instances` of `definition`: its kind, its name and its
    /// Port.
    fn listed(
        &self,
        (kind, name, port): &(InstanceKind, String, String),
        instances: Vec<WorkProcessInstance>,
    ) -> WorkProcessInstances {
        WorkProcessInstances {
            node: self.node.clone(),
            kind: *kind,
            work_process: name.clone(),
            port: port.clone(),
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
                    .read_journey_standing(XmipJourneyId::new(journey))
                    .ok()
                    .flatten()
                    .and_then(|read| match read.last {
                        Some(last) => XmipJourneyState::worded(&last.facts.state),
                        None => Some(XmipJourneyState::Active),
                    });
                let (state, waits) = sent(state);
                (XmipJourneyId::new(journey).to_string(), state, waits)
            }
            _ => (
                XmipMessageId::new(record.message).to_string(),
                "completed",
                "",
            ),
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
const fn sent(state: Option<XmipJourneyState>) -> (&'static str, &'static str) {
    match state {
        Some(XmipJourneyState::Completed) => ("completed", ""),
        Some(XmipJourneyState::Failed) => ("failed", ""),
        Some(XmipJourneyState::Dismissed) => ("dismissed", ""),
        Some(XmipJourneyState::Recovering) => ("waiting", "time"),
        Some(XmipJourneyState::Waiting | XmipJourneyState::Suspended) => ("waiting", ""),
        Some(XmipJourneyState::Active) | None => ("running", ""),
    }
}
