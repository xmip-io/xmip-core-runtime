//! Where an Instance's Messages went: its path, every step each Message it
//! handled took — received at a Receive Location, work-processed by a Work
//! Process, sent through a Send Location of a Send Port — on the node that
//! took it, oldest first (`runtime-model.md` section 22; ADR-0066,
//! amendment 2026-12-09; open problem 445). The owner, 2026-12-08, of the
//! count of turns an Instance said before: *jumps between processes or
//! nodes is instructive. The number presented now is uninformative*.
//!
//! **Read from the Journey Hop table** (`persist::storage::hop`): each
//! Message's hops by its index, then each hop. A step taken again — a send
//! retried, a turn after a Retry — is one hop, at its latest time.
//!
//! **Published as it settles.** A node publishes each Instance's path read
//! once a scan while it may still move: while the Instance runs or waits,
//! for a minute after it stopped, since a Send Location on another node may
//! send what it made after its last turn, and while it has none. A path
//! read once settled is kept.

use std::collections::{BTreeMap, BTreeSet};

use observe::WorkProcessInstance;
use observe::work_process_instance::InstanceHop;
use persist::storage::{Ask, HopRecord, Query};
use xcore::clock::nanos;
use xcore::{XmipJourneyId, XmipMessageId};

use super::WorkStep;

/// The most hops read of one Message: a step taken again is one hop, so a
/// Message takes few.
pub const MESSAGE_HOPS: u32 = 64;

/// How long after it stopped an Instance's path is still read: what a Send
/// Port on another node may still send of what it made.
pub const SETTLING: std::time::Duration = std::time::Duration::from_secs(60);

impl WorkStep {
    /// The path of `messages`: every hop each took, oldest first, each once.
    ///
    /// # Errors
    /// FAILED, in words, where Xmip Storage did not answer.
    pub(super) fn path(
        &self,
        messages: impl IntoIterator<Item = u128>,
    ) -> Result<Vec<InstanceHop>, String> {
        let unanswered = |why: &dyn std::fmt::Display| {
            format!("FAILED: Xmip Storage did not answer for a path: {why}")
        };
        let mut hops = BTreeMap::new();
        for message in messages.into_iter().collect::<BTreeSet<u128>>() {
            let query = Query {
                ask: Ask::HopsOf { message },
                most: MESSAGE_HOPS,
                newest_first: false,
            };
            for id in self.storage.query(&query).map_err(|why| unanswered(&why))? {
                if let Some(record) = self.storage.read_hop(id).map_err(|why| unanswered(&why))? {
                    hops.insert(record.hop, record);
                }
            }
        }
        let mut path: Vec<HopRecord> = hops.into_values().collect();
        path.sort_by_key(|hop| (hop.at_unix_nanos, hop.step));
        Ok(path.iter().map(hop).collect())
    }

    /// The path of `instance`: the hops of every Message its history names.
    ///
    /// # Errors
    /// As [`WorkStep::path`].
    pub(super) fn path_of(
        &self,
        instance: &WorkProcessInstance,
    ) -> Result<Vec<InstanceHop>, String> {
        let messages = instance
            .history
            .iter()
            .filter_map(|entry| entry.message.parse::<XmipMessageId>().ok())
            .map(XmipMessageId::value);
        self.path(messages)
    }
}

/// Whether `instance`'s path may still move, at `now` on the wall clock: it
/// runs or waits, it stopped less than [`SETTLING`] ago, or it has none yet.
#[must_use]
pub(crate) fn settling(instance: &WorkProcessInstance, now: i64) -> bool {
    instance.path.is_empty()
        || instance
            .stopped_unix_nanos
            .is_none_or(|stopped| i128::from(now) - i128::from(stopped) < nanos(SETTLING))
}

/// `record` as an Instance's path says it.
#[must_use]
pub fn hop(record: &HopRecord) -> InstanceHop {
    InstanceHop {
        step: record.step.word().to_string(),
        node: record.node.clone(),
        definition: record.definition.clone(),
        port: record.port.clone(),
        message: XmipMessageId::new(record.message).to_string(),
        journey: record
            .journey
            .map_or_default(|journey| XmipJourneyId::new(journey).to_string()),
        at_unix_nanos: i64::try_from(record.at_unix_nanos).unwrap_or(i64::MAX),
    }
}
