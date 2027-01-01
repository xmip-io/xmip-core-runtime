//! The node's Dead Message Queue as an operator sees it, and Replay, the
//! Operator's act on one of its Messages once a Subscription is added or
//! fixed (ADR-0013, amendment 2026-10-01; ADR-0052, amendment 2026-10-01).
//!
//! **A Replay routes the Message again**, its promoted properties as they
//! were kept against the node's Subscriptions of now, and creates a Journey
//! for each that matches, as its Publication would have. Every one is held
//! at the end of its Subscription's queue, since no receive cycle is left
//! to depart from: the node picks each up from there as a resume does, and
//! a paused Subscription keeps it until it is resumed. The Journeys, the
//! holds and the audit record of the write go to Xmip Storage with the
//! entry taken out, as one write (`persist::storage::Replay`); a Replay
//! asked again after a lost answer writes nothing twice. A Message that
//! still matches nothing stays where it is, and the refusal says why. A
//! Message over the node's ceiling matches only a destination that takes
//! large Messages, as at its arrival (open problem 256), so one kept for
//! want of such a destination is replayed once one takes them.

use std::collections::BTreeMap;
use std::str::FromStr;

use action::{Act, MESSAGE};
use journey::{XmipJourneyMessageRef, XmipJourneyStanding};
use persist::storage::{AuditEntry, DeadEntry, Replay, Replayed, dead_message_queue};
use route::Promoted;
use xaudit::audit_record::AuditRecord;
use xcore::told::told;
use xcore::{
    AuditId, Clock, ExecutionPhase, IdGenerator, Severity, SystemClock, UuidV7Generator,
    XmipMessageId,
};

use super::Pickup;
use crate::dead_message;
use crate::ledger::Creation;

/// The most of its Dead Message Queue a node publishes: the oldest.
pub const PUBLISHED: u32 = 100;

/// The refusal of a Replay of what the queue of `node` never kept.
fn never(node: &str, id: XmipMessageId) -> String {
    format!("REFUSED: the Dead Message Queue of {node} never kept a Message {id}")
}

impl Pickup {
    /// How many Messages this node's Dead Message Queue keeps, and up to
    /// `most` of them, oldest first, as the node publishes them.
    ///
    /// # Errors
    /// In words, where Xmip Storage did not answer.
    pub fn dead_messages(&self, most: u32) -> Result<(u64, Vec<observe::XmipDeadMessage>), String> {
        let queue = dead_message_queue(&self.node);
        let read = self
            .storage
            .read_dead(queue, 0, most)
            .map_err(|error| format!("the Dead Message Queue of {}: {error}", self.node))?;
        Ok((
            read.count,
            read.dead.iter().map(dead_message::published).collect(),
        ))
    }

    /// Replay the Message `message` (its identifier) from this node's Dead
    /// Message Queue, by `who`, and say what came of it. Audited.
    ///
    /// # Errors
    /// REFUSED, in words, for what names no Message, a Message the queue
    /// does not keep, and one that still matches no Subscription; FAILED
    /// where Xmip Storage did not answer or take the write, and nothing
    /// changed.
    pub fn replay(&self, message: &str, who: &str) -> Result<String, String> {
        let node = &self.node;
        #[expect(
            clippy::map_err_ignore,
            reason = "the refusal says the text names no Message, all the parse failure knows"
        )]
        let id = XmipMessageId::from_str(message)
            .map_err(|_| format!("REFUSED: '{message}' names no Message"))?;
        let queue = dead_message_queue(node);
        let entry = match self.storage.read_dead_message(queue, id) {
            Ok(DeadEntry::Kept(dead)) => dead.message,
            Ok(DeadEntry::Replayed) => return Ok(format!("Message {id} was replayed already")),
            Ok(DeadEntry::Never) => return Err(never(node, id)),
            Err(error) => return Err(self.not_replayed(id, &error.to_string())),
        };
        let promoted = entry
            .promoted
            .iter()
            .fold(Promoted::new(), |promoted, one| {
                promoted.set(one.name.as_str(), &one.value)
            });
        let (subscriptions, large): (Vec<route::Subscription>, Vec<bool>) = self
            .lock()
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.configured.subscription.clone(),
                    entry.configured.large,
                )
            })
            .unzip();
        let length = match self.storage.read_stream(entry.stream) {
            Ok(kept) => kept.map_or(0, |kept| kept.length),
            Err(error) => return Err(self.not_replayed(id, &error.to_string())),
        };
        let takes = |to: &route::Subscriber| {
            subscriptions
                .iter()
                .zip(&large)
                .any(|(subscription, large)| *large && &subscription.destination == to)
        };
        let routing =
            crate::sending::large_only((&promoted, &subscriptions), length, self.ceiling, takes);
        let ids = UuidV7Generator;
        let held = XmipJourneyMessageRef {
            message_id: id,
            stream_id: entry.stream,
        };
        let creation = crate::ledger::created(&routing, self, held, &ids);
        let created: Vec<_> = creation.into_iter().map(Creation::created).collect();
        let journeys: Vec<XmipJourneyStanding> =
            created.iter().map(|o| o.journey.clone()).collect();
        if journeys.is_empty() {
            let why: Vec<String> = routing
                .declines()
                .iter()
                .map(|(name, why)| format!("'{name}': {why}"))
                .collect();
            return Err(format!(
                "REFUSED: the Message {id} still matches no Subscription on {node}, and stays \
                 in its Dead Message Queue; {}",
                if why.is_empty() {
                    "no Subscription is configured".to_string()
                } else {
                    why.join("; ")
                }
            ));
        }
        // The Message spelled out in the Replay's audit record, as the
        // Ledger keeps it, and its Stream's bytes beside it (ADR-0070).
        let record = match self.storage.read_message(id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                let problem = format!("the Ledger holds no record of the Message {id} to audit");
                self.failed(&MESSAGE.audit(Act::Replay), &problem);
                return Err(format!(
                    "FAILED: the Message {id} is not replayed: {problem}"
                ));
            }
            Err(error) => return Err(self.not_replayed(id, &error.to_string())),
        };
        let mut audit = self.replayed_record(id, &journeys, who, &ids);
        let referred = |stream| crate::ledger::Chunks::referred(&self.storage, stream);
        let message = match message::XmipMessage::from_record(&record.body, referred) {
            Ok(message) => message,
            Err(error) => return Err(self.not_replayed(id, &error.to_string())),
        };
        audit.audited = Some(crate::ledger::audited(&message, &record.body));
        let holding = self.held(&created, || entry.body.clone(), (true, None));
        let replay = Replay {
            queue,
            message: id,
            journeys: journeys
                .iter()
                .map(|one| crate::ledger::journey_record(one))
                .collect(),
            held: holding.holds().to_vec(),
            audit,
        };
        match self.storage.replay(&replay) {
            Ok(Replayed::Now) => {
                self.published(&holding);
                let said = format!(
                    "Message {id} replayed by {who}: {} Journey(s) created, picked up from \
                     their Subscriptions' queues oldest first",
                    journeys.len()
                );
                self.audited_replay(id, who, journeys.len(), &said);
                Ok(said)
            }
            Ok(Replayed::Before) => Ok(format!("Message {id} was replayed already")),
            Ok(Replayed::Absent) => Err(never(node, id)),
            Err(error) => Err(self.not_replayed(id, &error.to_string())),
        }
    }

    /// The audit record the Replay's write keeps (ADR-0062, amendment
    /// 2026-10-01), in the audit capability's own form.
    fn replayed_record(
        &self,
        id: XmipMessageId,
        journeys: &[XmipJourneyStanding],
        who: &str,
        ids: &dyn IdGenerator,
    ) -> AuditEntry {
        let created: Vec<String> = journeys
            .iter()
            .map(|j| j.journey_id().to_string())
            .collect();
        let mut properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("message".to_string(), id.to_string()),
            ("by".to_string(), who.to_string()),
            ("journeys".to_string(), created.join(",")),
        ]);
        self.replay_versions(journeys, &mut properties);
        let record = AuditRecord {
            audit_id: AuditId::new(ids.next_u128()),
            origin: crate::running::origin(self.audit.as_ref(), &self.node),
            scope: None,
            action: MESSAGE.audit(Act::Replay),
            phase: ExecutionPhase::Finished,
            severity: Severity::Information,
            timestamp_unix_nanos: SystemClock.unix_timestamp_nanos(),
            message: None,
            properties,
        };
        crate::ledger::audit_entry(record)
    }

    fn replay_versions(
        &self,
        journeys: &[XmipJourneyStanding],
        properties: &mut BTreeMap<String, String>,
    ) {
        let mut names = String::new();
        let mut versions = String::new();
        for (index, journey) in journeys.iter().enumerate() {
            if index != 0 {
                names.push(',');
                versions.push(',');
            }
            let subscription = &journey.cause().subscription_id;
            names.push_str(subscription);
            if let Some(version) = self.subscription_version(subscription) {
                versions.push_str(version);
            }
        }
        properties.insert("subscriptions".into(), names);
        properties.insert("subscription_versions".into(), versions);
        properties.insert("subscription_set_version".into(), self.versions.set.clone());
    }

    fn audited_replay(&self, id: XmipMessageId, who: &str, created: usize, said: &str) {
        let Some(audit) = &self.audit else {
            return;
        };
        let properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("message".to_string(), id.to_string()),
            ("by".to_string(), who.to_string()),
            ("journeys".to_string(), created.to_string()),
        ]);
        let action = MESSAGE.audit(Act::Replay);
        let phase = ExecutionPhase::Execute;
        told(
            audit.record(
                &action,
                phase,
                Severity::Information,
                Some(said),
                properties,
            ),
            "a Replay was not audited",
        );
    }

    /// Whether the Message `message` has a Journey now, in the words its
    /// type's state is said in (`action::MESSAGE`): `no XmipJourney`
    /// while this node's Dead Message Queue keeps it, `has Journeys` once a
    /// Replay created them; none where the queue never kept it.
    ///
    /// # Errors
    /// FAILED where Xmip Storage did not answer.
    pub fn journeys_of(&self, message: &str) -> Result<Option<&'static str>, String> {
        let Ok(id) = XmipMessageId::from_str(message) else {
            return Ok(None);
        };
        match self
            .storage
            .read_dead_message(dead_message_queue(&self.node), id)
        {
            Ok(DeadEntry::Kept(_)) => Ok(Some("no Journey")),
            Ok(DeadEntry::Replayed) => Ok(Some("has Journeys")),
            Ok(DeadEntry::Never) => Ok(None),
            Err(error) => Err(format!("FAILED: Xmip Storage did not answer: {error}")),
        }
    }

    /// FAILED, said and audited: nothing of the Replay was written.
    fn not_replayed(&self, id: XmipMessageId, problem: &str) -> String {
        self.failed(&MESSAGE.audit(Act::Replay), problem);
        format!("FAILED: the Message {id} is not replayed: Xmip Storage did not answer: {problem}")
    }
}
