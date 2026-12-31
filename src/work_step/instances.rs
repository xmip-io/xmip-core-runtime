//! A Work Process's Instances as a surface lists them (`runtime-model.md`
//! section 22; ADR-0066, amendment 2026-11-25; open problem 192;
//! `xmip_operate.h` section 29): which Instances each Work Process has,
//! each running, waiting — for a Message of its key in each Correlation it
//! holds, until its earliest deadline — failed with its code and why, or
//! completed; its own values; its history of Messages; and, beside them,
//! the Messages that failed in its queue, each by the Journey an operator's
//! Resume or Dismiss names.
//!
//! **Read from the Ledger** ([`WorkStep::instances`]): the Process Instance
//! table searched by the Work Process, newest written first — one search
//! and a read of each — and a page of its queue's index of failed Messages.
//!
//! **Published from what the node knows** ([`WorkStep::published`]): the
//! newest [`INSTANCE_WINDOW`] of each Work Process it runs, as its own turns
//! write them and, once a scan, as the Ledger lists them, whichever node
//! turned them — one search, and a read of each that has not ended — so a
//! publication every quarter second costs no read of the Ledger; the
//! failed Messages read again once a scan, or at once after a turn here
//! failed or an operator acted. Each says its path, where the Messages it
//! handled went (`super::path`): read with it from the Ledger, and in a
//! publication once a scan while it settles.

use std::collections::{BTreeMap, BTreeSet};

use observe::work_process_instance::InstanceKind;
use observe::{WorkProcessInstance, WorkProcessInstances};
use persist::storage::{Ask, Query};
use xcore::XmipJourneyId;
use xcore::clock::nanos;
use xcore::lock::Locked;

mod described;
pub use described::of as described;

use super::WorkStep;
use super::path::settling;
use super::running::Running;
use crate::send_step::{FAILED_WINDOW, XmipFailedMessage};

/// How many of a Work Process's newest Instances its node publishes.
pub const INSTANCE_WINDOW: usize = 20;

/// How many Instances a list reads from the Ledger where it asks for none.
pub const INSTANCE_PAGE: u32 = 100;

/// What an Instance is said to be once an operator dismissed the Message
/// that failed it: ended, failed.
pub(super) const DISMISSED: &str = "dismissed";

/// What a node publishes of one Work Process it runs, kept between
/// publications.
#[derive(Default)]
pub(super) struct Window {
    oldest_failure: Option<i128>,
    /// How many Messages its queue holds, as Xmip Storage last counted them.
    queued: Option<u64>,
    pub(super) migration: Option<super::lifecycle_backfill::Migration>,
    lifecycle: Option<observe::process_lifecycle::ProcessLifecycle>,
    /// Its newest Instances, by identifier.
    seen: BTreeMap<String, WorkProcessInstance>,
    /// Those this node turned since the Ledger was last asked for them: a
    /// read under way may be older.
    turned: BTreeSet<String>,
    /// The Messages that failed in its queue, as last read, and when, on
    /// the step's clock; none where they are to be read again.
    failed: Option<(i128, u64, Vec<observe::XmipFailedMessage>)>,
    /// When the paths of its Instances that settle were last read, on the
    /// step's clock; none where they are to be read again.
    paths: Option<i128>,
}

impl Window {
    /// How many Messages its queue holds as last read, how many of them
    /// failed, and since when the oldest of those waits.
    pub(super) fn queue(&self) -> (Option<u64>, u64, Option<i128>) {
        let failed = self.failed.as_ref().map_or(0, |(_, count, _)| *count);
        (self.queued, failed, self.oldest_failure)
    }
    /// The Instances `read` from the Ledger, the newest of its Work Process,
    /// kept in place of those known; one turned here since the read began
    /// kept as that turn left it.
    fn listed(&mut self, read: Vec<WorkProcessInstance>) {
        let turned = std::mem::take(&mut self.turned);
        self.seen.retain(|id, _| turned.contains(id));
        for instance in read {
            self.seen
                .entry(instance.instance.clone())
                .or_insert(instance);
        }
        self.bounded();
    }

    /// No more than [`INSTANCE_WINDOW`] kept, the oldest written let go of.
    fn bounded(&mut self) {
        while self.seen.len() > INSTANCE_WINDOW {
            let oldest = self
                .seen
                .values()
                .min_by_key(|one| one.updated_unix_nanos)
                .map(|one| one.instance.clone());
            let Some(oldest) = oldest else {
                break;
            };
            self.seen.remove(&oldest);
        }
    }
}

impl WorkStep {
    /// The Instances of the Work Process `name`, newest written first, at
    /// most `most` (0: [`INSTANCE_PAGE`]), read from the Ledger, and the
    /// oldest `most` of the Messages that failed in its queue.
    ///
    /// # Errors
    /// REFUSED where this node runs no such Work Process; FAILED where Xmip
    /// Storage did not answer.
    pub fn instances(&self, name: &str, most: u32) -> Result<WorkProcessInstances, String> {
        let running = self
            .running
            .iter()
            .find(|running| running.name == name)
            .ok_or_else(|| format!("REFUSED: {} runs no Work Process {name}", self.node))?;
        let most = if most == 0 { INSTANCE_PAGE } else { most };
        let mut instances = self.read_instances(running, most, &BTreeMap::new())?;
        if self.place_of(running).is_some_and(|at| self.paused_at(at)) {
            for instance in &mut instances {
                instance.expected_completion_unix_nanos = None;
            }
        }
        let (count, failed, _) = self.read_failed(running, most)?;
        Ok(WorkProcessInstances {
            lifecycle: super::lifecycle::population(self, running),
            node: self.node.clone(),
            kind: InstanceKind::WorkProcess,
            work_process: running.name.clone(),
            port: String::new(),
            instances,
            failed_count: count,
            failed,
        })
    }

    /// What this node publishes of every Work Process it runs: the newest
    /// Instances it knows and the Messages that failed in its queue; and of
    /// every Receive Location and Send Location it runs, the newest Instances.
    /// One a read of the Ledger did not answer for is published as it was.
    #[must_use]
    pub fn published(&self) -> Vec<WorkProcessInstances> {
        self.published_with_failures(|_, _| {})
    }

    pub(crate) fn published_with_failures(
        &self,
        mut report: impl FnMut(&str, i128),
    ) -> Vec<WorkProcessInstances> {
        let now = self.clock.monotonic_nanos();
        let mut published = Vec::with_capacity(self.running.len());
        for (at, running) in self.running.iter().enumerate() {
            let (known, stale, moved) = {
                let mut windows = self.windows.locked();
                let window = &mut windows[at];
                let stale = window
                    .failed
                    .as_ref()
                    .is_none_or(|(when, _, _)| now - when >= nanos(self.scan));
                let moved = window
                    .paths
                    .is_none_or(|when| now - when >= nanos(self.scan));
                let known = stale.then(|| {
                    window.turned.clear();
                    window.seen.clone()
                });
                drop(windows);
                (known, stale, moved)
            };
            let window = INSTANCE_WINDOW.try_into().unwrap_or(u32::MAX);
            let instances = known
                .as_ref()
                .and_then(|known| self.read_instances(running, window, known).ok());
            let most = u32::try_from(FAILED_WINDOW).unwrap_or(u32::MAX);
            let failed = stale
                .then(|| self.read_failed(running, most).ok())
                .flatten();
            let lifecycle = stale
                .then(|| super::lifecycle::population(self, running))
                .flatten();
            let queued = stale
                .then(|| self.storage.read_held(running.queue, 0, 0).ok())
                .flatten();
            if stale && lifecycle.as_ref().is_none_or(|life| !life.complete) {
                self.backfill_lifecycle(at, running);
            }
            let mut windows = self.windows.locked();
            let kept = &mut windows[at];
            if stale {
                kept.lifecycle = lifecycle;
            }
            let lifecycle = kept.lifecycle.clone();
            if let Some(instances) = instances {
                kept.listed(instances);
            }
            if let Some(queue) = queued {
                kept.queued = Some(queue.count);
            }
            if let Some((count, failed, oldest)) = failed {
                kept.oldest_failure = oldest;
                kept.failed = Some((now, count, failed));
            }
            let mut instances: Vec<WorkProcessInstance> = kept.seen.values().cloned().collect();
            let (failed_count, failed) = kept
                .failed
                .as_ref()
                .map_or_default(|(_, count, failed)| (*count, failed.clone()));
            let oldest = kept.oldest_failure;
            drop(windows);
            if let Some(since) = oldest {
                report(&running.name, since);
            }
            if moved {
                self.paths_settled(at, &mut instances, now);
            }
            instances.sort_by_key(|one| std::cmp::Reverse(one.updated_unix_nanos));
            if self.paused_at(at) {
                for instance in &mut instances {
                    instance.expected_completion_unix_nanos = None;
                }
            }
            published.push(WorkProcessInstances {
                lifecycle,
                node: self.node.clone(),
                kind: InstanceKind::WorkProcess,
                work_process: running.name.clone(),
                port: String::new(),
                instances,
                failed_count,
                failed,
            });
        }
        // Beside them, its Receive Locations' and Send Locations' (`located`).
        published.extend(self.located_published());
        published
    }

    /// Publish this node's Instance only when Storage accepted its turn.
    pub(super) fn seen(
        &self,
        running: &Running,
        id: u128,
        ended: bool,
        instance: &process::Instance,
    ) {
        let Some(at) = self.place_of(running) else {
            return;
        };
        let mut described = described::from_state(running, instance, id, ended, 0);
        described.updated_unix_nanos =
            i64::try_from(self.clock.unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let mut windows = self.windows.locked();
        let window = &mut windows[at];
        if described.state == "failed" {
            window.failed = None;
        }
        // Keep the last observed path until the next publication.
        if let Some(known) = window.seen.get(&described.instance) {
            described.path.clone_from(&known.path);
        }
        window.paths = None;
        window.turned.insert(described.instance.clone());
        window.seen.insert(described.instance.clone(), described);
        window.bounded();
        drop(windows);
    }

    /// What this node publishes of `running`'s failed Messages read again
    /// at its next publication: an operator acted on one, or a turn failed.
    pub(super) fn window_moved(&self, running: &Running) {
        if let Some(at) = self.place_of(running) {
            self.windows.locked()[at].failed = None;
        }
    }

    fn place_of(&self, running: &Running) -> Option<usize> {
        self.running.iter().position(|one| one.name == running.name)
    }

    /// The paths of `instances`, the window at `at`'s, read again where
    /// they settle, and kept in the window; one Xmip Storage did not answer
    /// for is published as it was, and read again at the next scan.
    fn paths_settled(&self, at: usize, instances: &mut [WorkProcessInstance], now: i128) {
        let wall = i64::try_from(self.clock.unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let mut read = Vec::new();
        for instance in instances.iter_mut().filter(|one| settling(one, wall)) {
            let Ok(path) = self.path_of(instance) else {
                break;
            };
            instance.path = path;
            read.push((instance.instance.clone(), instance.path.clone()));
        }
        let mut windows = self.windows.locked();
        let window = &mut windows[at];
        for (id, path) in read {
            if let Some(kept) = window.seen.get_mut(&id) {
                kept.path = path;
            }
        }
        window.paths = Some(now);
        drop(windows);
    }

    /// The newest `most` Instances of `running`, read from the Ledger: one
    /// among those `known` that has ended is as it was, and the path of one
    /// not written since is.
    fn read_instances(
        &self,
        running: &Running,
        most: u32,
        known: &BTreeMap<String, WorkProcessInstance>,
    ) -> Result<Vec<WorkProcessInstance>, String> {
        let unanswered = |why: &dyn std::fmt::Display| {
            format!(
                "FAILED: Xmip Storage did not answer for {}'s Instances: {why}",
                running.name
            )
        };
        let query = Query {
            ask: Ask::InstancesOf {
                work_process: running.name.clone(),
            },
            most,
            newest_first: true,
        };
        let found = self.storage.query(&query).map_err(|why| unanswered(&why))?;
        let mut instances = Vec::with_capacity(found.len());
        for id in found {
            let was = known.get(&XmipJourneyId::new(id).to_string());
            if let Some(ended) = was.filter(|was| ["completed", DISMISSED].contains(&&*was.state)) {
                instances.push(ended.clone());
                continue;
            }
            let record = self
                .storage
                .read_instance(id)
                .map_err(|why| unanswered(&why))?;
            if let Some(mut described) = record.and_then(|record| described(running, &record)) {
                let same = |was: &&WorkProcessInstance| {
                    was.updated_unix_nanos == described.updated_unix_nanos
                };
                described.path = match was.filter(same) {
                    Some(was) => was.path.clone(),
                    None => self.path_of(&described)?,
                };
                instances.push(described);
            }
        }
        Ok(instances)
    }

    /// How many Messages that failed wait in `running`'s queue, and the
    /// oldest `most` of them.
    fn read_failed(
        &self,
        running: &Running,
        most: u32,
    ) -> Result<(u64, Vec<observe::XmipFailedMessage>, Option<i128>), String> {
        let read = self
            .storage
            .read_failed(running.queue, 0, most.max(1))
            .map_err(|why| {
                format!(
                    "FAILED: Xmip Storage did not answer for {}'s queue: {why}",
                    running.name
                )
            })?;
        let oldest = read.failed.first().map(|one| one.failed_unix_nanos);
        let failed = read
            .failed
            .into_iter()
            .map(|one| observe::XmipFailedMessage::from(XmipFailedMessage::from(one)))
            .collect();
        Ok((read.count, failed, oldest))
    }
}
