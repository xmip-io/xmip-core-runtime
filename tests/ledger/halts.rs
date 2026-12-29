//! Xmip Storage that stops a receive at one place, so a kill lands there:
//! at its Publication, after the Stream's chunks and before anything of the
//! Publication; or at the release of its children, after the seal decided
//! that a streamed Debatch is delivered and before any child is published.

use std::sync::Arc;
use std::time::Duration;

use persist::PersistError;
use persist::storage::{
    ActOutcome, ActRecord, AdministrationStorage, AuditEntry, Claim, DeadEntry, DeadQueue, DuePart,
    DueQueue, Durable, FailedQueue, HandOn, Head, HeldQueue, JourneyRecord, KeptAudit,
    MessageRecord, Moved, Position, Publication, Query, Replay, Replayed, ScopePauseRecord,
    StreamChunk, StreamRecord, SubscriptionStateRecord, Waiter, XmipStorage,
};
use xcore::{AuditId, JourneyId, MessageId, StreamId};

use super::child_process::held_until_killed;
use super::say;

/// Where [`halting`] stops a receive.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum At {
    /// Before anything of its Publication is written.
    Publication,
    /// Once its children are sealed, before the first is released.
    Release,
}

/// Xmip Storage that lets every Stream chunk through and halts the receive
/// at one place, until the process is killed.
struct Halts(Arc<dyn XmipStorage>, At);

/// `storage` halting every receive at `at`.
pub(crate) fn halting(storage: Arc<dyn XmipStorage>, at: At) -> Arc<dyn XmipStorage> {
    Arc::new(Halts(storage, at))
}

impl XmipStorage for Halts {
    fn prepare_chunk(
        &self,
        piece: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), PersistError> {
        self.0.prepare_chunk(piece, end)
    }

    fn prepare_child(
        &self,
        parent: MessageId,
        index: u64,
        child: Publication,
        chunk: StreamChunk,
    ) -> Result<(), PersistError> {
        self.0.prepare_child(parent, index, child, chunk)
    }

    fn renew_records(&self, parent: MessageId) -> Result<(), PersistError> {
        self.0.renew_records(parent)
    }

    fn discard_record(&self, parent: MessageId, stream: StreamId) -> Result<(), PersistError> {
        self.0.discard_record(parent, stream)
    }

    fn has_publication(&self, message: MessageId) -> Result<bool, PersistError> {
        self.0.has_publication(message)
    }

    fn seal_children(&self, parent: MessageId, count: u64) -> Result<(), PersistError> {
        self.0.seal_children(parent, count)
    }

    fn release_through(&self, _parent: MessageId) -> Result<bool, PersistError> {
        say("sealed");
        held_until_killed()
    }

    fn receive_input(&self, input: persist::storage::ReceiveInput) -> Result<bool, PersistError> {
        let at = match &input {
            persist::storage::ReceiveInput::Append(chunk, ..) => Some((chunk.stream, chunk.index)),
            _ => None,
        };
        let more = self.0.receive_input(input)?;
        if let Some((stream, index)) = at {
            say(&format!("chunk {} {index}", stream.value()));
        }
        Ok(more)
    }

    fn publish_source(
        &self,
        source: Option<persist::storage::Receipt>,
        digest: [u8; 32],
        input: Option<persist::storage::ReceiveStreams>,
        publication: persist::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable), PersistError> {
        if self.1 == At::Release {
            return self.0.publish_source(source, digest, input, publication);
        }
        let persist::storage::SourceWrite::One(one) = publication else {
            return Err(PersistError::Failed {
                reason: "expected a single Message".into(),
            });
        };
        self.publish(*one)
            .map(|(claims, durable)| (Some(claims), durable))
    }

    fn write_chunk(&self, chunk: &StreamChunk) -> Result<(), PersistError> {
        self.0.write_chunk(chunk)?;
        say(&format!("chunk {} {}", chunk.stream.value(), chunk.index));
        Ok(())
    }

    fn read_chunk(
        &self,
        stream: StreamId,
        index: u32,
    ) -> Result<Option<StreamChunk>, PersistError> {
        self.0.read_chunk(stream, index)
    }

    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<(), PersistError> {
        self.0.write_stream(last, stream)?;
        say(&format!("chunk {} {}", last.stream.value(), last.index));
        Ok(())
    }

    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>, PersistError> {
        self.0.read_stream(stream)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<(), PersistError> {
        self.0.write_message(message)
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError> {
        if self.1 == At::Release {
            return self.0.publish(publication);
        }
        say(&format!("halting {}", publication.message.message.value()));
        held_until_killed()
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError> {
        self.0.read_held(queue, from, most)
    }

    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
        self.0.read_head(queue, most)
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError> {
        self.0.read_failed(queue, from, most)
    }

    fn read_due(
        &self,
        q: u128,
        p: DuePart,
        f: (u64, u64),
        m: u32,
    ) -> Result<DueQueue, PersistError> {
        self.0.read_due(q, p, f, m)
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        wait: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>, PersistError> {
        self.0.wait_queues(seen, wait, waiter)
    }

    fn serving(&self, within: Duration, waiter: &Arc<Waiter>) -> Result<(), PersistError> {
        self.0.serving(within, waiter)
    }

    fn read_claimed(
        &self,
        queue: u128,
        at: u64,
        journey: JourneyId,
    ) -> Result<persist::storage::Claimed, PersistError> {
        self.0.read_claimed(queue, at, journey)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError> {
        self.0.read_dead(queue, from, most)
    }

    fn read_dead_message(
        &self,
        queue: u128,
        message: MessageId,
    ) -> Result<DeadEntry, PersistError> {
        self.0.read_dead_message(queue, message)
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError> {
        self.0.replay(replay)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>, PersistError> {
        self.0.read_message(message)
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<(), PersistError> {
        self.0.write_journey(journey)
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>, PersistError> {
        self.0.read_journey(journey)
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError> {
        self.0.claim(journey, holder, token, lease)
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError> {
        self.0.renew(claims, lease)
    }

    fn release(&self, claim: &Claim) -> Result<bool, PersistError> {
        self.0.release(claim)
    }

    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError> {
        self.0.hand_on(hand_on)
    }

    fn turn(&self, turn: &persist::storage::Turn) -> Result<bool, PersistError> {
        self.0.turn(turn)
    }

    fn read_instance(
        &self,
        instance: u128,
    ) -> Result<Option<persist::storage::InstanceRecord>, PersistError> {
        self.0.read_instance(instance)
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
        self.0.read_instance_key(correlation)
    }

    fn read_hop(&self, hop: u128) -> Result<Option<persist::storage::HopRecord>, PersistError> {
        self.0.read_hop(hop)
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError> {
        self.0.write_audit(entry)
    }

    fn turn_summary(
        &self,
        location: &str,
        delivered: Option<u128>,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        self.0.turn_summary(location, delivered)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
        self.0.keep_audit(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError> {
        self.0.read_kept_audit(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>, PersistError> {
        self.0.read_kept_audit_stream(id, stream)
    }

    fn archived_audit(
        &self,
        writer: &str,
    ) -> Result<Option<xcore::audit_chain::Head>, PersistError> {
        self.0.archived_audit(writer)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError> {
        self.0.read_kept_audit_chunk(id, stream, index)
    }

    fn write_crossings(
        &self,
        crossings: &[persist::storage::CrossingRecord],
    ) -> Result<(), PersistError> {
        self.0.write_crossings(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<persist::storage::CrossingRecord>, PersistError> {
        self.0.read_crossings()
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError> {
        self.0.query(query)
    }
}

impl AdministrationStorage for Halts {
    fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<(), PersistError> {
        self.0.write_scope_pause(pause)
    }

    fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>, PersistError> {
        self.0.read_scope_pauses(node)
    }

    fn remove_scope_pause(&self, pause: u128) -> Result<(), PersistError> {
        self.0.remove_scope_pause(pause)
    }

    fn write_subscription_state(
        &self,
        state: &SubscriptionStateRecord,
    ) -> Result<(), PersistError> {
        self.0.write_subscription_state(state)
    }

    fn read_subscription_state(
        &self,
        id: u128,
    ) -> Result<Option<SubscriptionStateRecord>, PersistError> {
        self.0.read_subscription_state(id)
    }

    fn write_secret(&self, secret: &persist::storage::SecretRecord) -> Result<(), PersistError> {
        self.0.write_secret(secret)
    }

    fn read_secret(
        &self,
        name: &xcore::SecretName,
    ) -> Result<Option<persist::storage::SecretRecord>, PersistError> {
        self.0.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<persist::storage::SecretEntry>, PersistError> {
        self.0.list_secrets()
    }

    fn write_member(&self, member: &persist::storage::MemberRecord) -> Result<(), PersistError> {
        self.0.write_member(member)
    }

    fn read_members(&self) -> Result<Vec<persist::storage::MemberRecord>, PersistError> {
        self.0.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError> {
        self.0.ask_act(act)
    }

    fn decide_act(
        &self,
        act: u128,
        decided: (ActOutcome, &str),
    ) -> Result<ActRecord, PersistError> {
        self.0.decide_act(act, decided)
    }

    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError> {
        self.0.read_acts(node, page, open)
    }

    fn change_debugger(&self, change: &debugger::Change) -> Result<bool, PersistError> {
        self.0.change_debugger(change)
    }

    fn read_debugger(&self, read: &debugger::Read) -> Result<debugger::Standing, PersistError> {
        self.0.read_debugger(read)
    }
}
