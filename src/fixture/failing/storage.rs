//! Xmip Storage's operations through a [`Failing`]: each it can be told to
//! fail asked, counted and timed (`super`), every other passed through.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use persist::PersistError;
use persist::storage::{
    ActOutcome, ActRecord, AdministrationKind, AdministrationRecord, AdministrationStorage,
    AuditEntry, Claim, Claimed, DeadEntry, DeadQueue, DuePart, DueQueue, Durable, FailedQueue,
    HandOn, Head, HeldQueue, JourneyRecord, KeptAudit, MessageRecord, Moved, Position, Publication,
    Query, Replay, Replayed, StreamChunk, StreamRecord, Waiter, XmipStorage,
};
use xcore::lock::Locked;
use xcore::{AuditId, JourneyId, MessageId, StreamId};

use super::{Failing, Operation};

type Result<T> = std::result::Result<T, PersistError>;

impl XmipStorage for Failing {
    fn read_process_population(
        &self,
        definition: u128,
        day: Option<u64>,
    ) -> Result<Option<persist::storage::ProcessPopulation>> {
        self.measured(Operation::ReadProcessPopulation, || {
            self.beneath.read_process_population(definition, day)
        })
    }

    fn index_process_life(
        &self,
        records: &[persist::storage::LifeIndex],
        finish: Option<u128>,
    ) -> Result<bool> {
        self.beneath.index_process_life(records, finish)
    }
    fn write_chunk(&self, chunk: &StreamChunk) -> Result<()> {
        self.beneath.write_chunk(chunk)
    }

    fn read_chunk(&self, stream: StreamId, index: u32) -> Result<Option<StreamChunk>> {
        self.measured(Operation::ReadChunk, || {
            self.beneath.read_chunk(stream, index)
        })
    }

    fn prepare_chunk(&self, piece: StreamChunk, end: Option<StreamRecord>) -> Result<()> {
        self.beneath.prepare_chunk(piece, end)
    }

    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<()> {
        self.beneath.write_stream(last, stream)
    }

    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>> {
        self.beneath.read_stream(stream)
    }

    fn write_message(&self, message: &MessageRecord) -> Result<()> {
        self.beneath.write_message(message)
    }

    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>> {
        self.measured(Operation::ReadMessage, || {
            self.beneath.read_message(message)
        })
    }

    fn write_journey(&self, journey: &JourneyRecord) -> Result<()> {
        self.measured(Operation::WriteJourney, || {
            self.beneath.write_journey(journey)
        })
    }

    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>> {
        self.measured(Operation::ReadJourney, || {
            self.beneath.read_journey(journey)
        })
    }

    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable)> {
        self.publishing(publication, |p| self.beneath.publish(p))
    }

    fn has_publication(&self, message: MessageId) -> Result<bool> {
        self.measured(Operation::HasPublication, || {
            self.beneath.has_publication(message)
        })
    }

    fn read_checkpoint(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>> {
        self.beneath.read_checkpoint(key)
    }

    fn receive_input(&self, input: persist::storage::ReceiveInput) -> Result<bool> {
        self.beneath.receive_input(input)
    }

    fn publish_source(
        &self,
        source: Option<persist::storage::Receipt>,
        digest: [u8; 32],
        input: Option<persist::storage::ReceiveStreams>,
        publication: persist::storage::SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable)> {
        self.publishing(publication, |p| {
            self.beneath
                .publish_source(source, digest, input.clone(), p)
        })
    }

    fn publish_inputs(
        &self,
        inputs: Vec<persist::storage::BatchInput>,
    ) -> Result<(Vec<Claim>, Durable)> {
        self.publishing(inputs, |inputs| self.beneath.publish_inputs(inputs))
    }

    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue> {
        let second = (from == 0 && most == 2)
            .then(|| self.asked(Operation::ReadSecond))
            .transpose()?;
        let place = if most == 1 {
            Some(self.asked(Operation::ReadPlace)?)
        } else {
            None
        };
        let asked = self.asked(Operation::ReadHeld)?;
        let answer = self.beneath.read_held(queue, from, most);
        let answer = match place {
            Some(asked) => self.answered(Operation::ReadPlace, asked, answer),
            None => answer,
        };
        let answer = match second {
            Some(asked) => self.answered(Operation::ReadSecond, asked, answer),
            None => answer,
        };
        self.answered(Operation::ReadHeld, asked, answer)
    }

    /// Asked, counted and timed as the read of a queue it is, answered with
    /// when what it read is durable as the Storage beneath says.
    fn read_head(&self, queue: u128, most: u32) -> Result<Head> {
        self.measured(Operation::ReadHeld, || self.beneath.read_head(queue, most))
    }

    fn read_heads(&self, queues: &[u128], most: u32) -> Result<Vec<Head>> {
        self.measured(Operation::ReadHeads, || {
            self.beneath.read_heads(queues, most)
        })
    }

    /// Asked as each read it stands for, failing as any of them is told to,
    /// and answered as one, as the Storage beneath answers it.
    fn read_claimed(&self, queue: u128, at: u64, journey: JourneyId) -> Result<Claimed> {
        for read in [
            Operation::ReadHeld,
            Operation::ReadJourney,
            Operation::ReadMessage,
        ] {
            self.asked(read)?;
        }
        self.measured(Operation::ReadClaimed, || {
            self.beneath.read_claimed(queue, at, journey)
        })
    }

    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue> {
        self.measured(Operation::ReadFailed, || {
            self.beneath.read_failed(queue, from, most)
        })
    }

    fn read_due(&self, q: u128, p: DuePart, f: (u64, u64), m: u32) -> Result<DueQueue> {
        self.measured(Operation::ReadDue, || self.beneath.read_due(q, p, f, m))
    }

    fn wait_queues(
        &self,
        seen: &[Position],
        wait: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>> {
        let asked = self.asked(Operation::WaitQueues)?;
        if self.at_once.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        let answer = self.beneath.wait_queues(seen, wait, waiter);
        self.answered(Operation::WaitQueues, asked, answer)
    }

    /// Told to fail an operation for good, it serves nobody: the wait lasts
    /// until its waiter stops.
    fn serving(&self, within: Duration, waiter: &Arc<Waiter>) -> Result<()> {
        if self.fails_for_good() {
            waiter.rest(within);
            return Err(PersistError::Unreachable {
                reason: "no Storage node serves, as told".to_string(),
            });
        }
        self.beneath.serving(within, waiter)
    }

    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue> {
        self.measured(Operation::ReadDead, || {
            self.beneath.read_dead(queue, from, most)
        })
    }

    fn read_dead_message(&self, queue: u128, message: MessageId) -> Result<DeadEntry> {
        self.measured(Operation::ReadDead, || {
            self.beneath.read_dead_message(queue, message)
        })
    }

    fn replay(&self, replay: &Replay) -> Result<Replayed> {
        self.measured(Operation::Replay, || self.beneath.replay(replay))
    }

    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>> {
        self.measured(Operation::Claim, || {
            self.beneath.claim(journey, holder, token, lease)
        })
    }

    /// Asked, counted and timed as a claim: its answer, never its sync.
    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable)> {
        self.measured(Operation::Claim, || {
            self.claim_answered(self.beneath.claim_ahead(journey, holder, token, lease))
        })
    }

    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>> {
        self.measured(Operation::Renew, || self.beneath.renew(claims, lease))
    }

    fn release(&self, claim: &Claim) -> Result<bool> {
        self.measured(Operation::Release, || self.beneath.release(claim))
    }

    fn turn(&self, turn: &persist::storage::Turn) -> Result<bool> {
        self.measured(Operation::Turn, || self.beneath.turn(turn))
    }

    fn read_instance(&self, instance: u128) -> Result<Option<persist::storage::InstanceRecord>> {
        self.beneath.read_instance(instance)
    }

    fn read_instance_for(
        &self,
        correlations: &[u128],
        fallback: u128,
    ) -> Result<(u128, Option<persist::storage::InstanceRecord>)> {
        self.measured(Operation::ReadInstanceFor, || {
            self.beneath.read_instance_for(correlations, fallback)
        })
    }

    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>> {
        self.beneath.read_instance_key(correlation)
    }

    fn read_hop(&self, hop: u128) -> Result<Option<persist::storage::HopRecord>> {
        self.beneath.read_hop(hop)
    }

    /// Asked, counted and timed; and, taken, when it was answered by its
    /// Journey — once durable, as every hand-on answers.
    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable)> {
        let asked = self.asked(Operation::HandOn)?;
        let journey = hand_on.claim.journey;
        let answer = self.beneath.hand_on(hand_on);
        if matches!(answer, Ok((true, _))) {
            let answered = std::time::Instant::now();
            self.handed_on.locked().push((journey, answered));
        }
        self.answered(Operation::HandOn, asked, answer)
    }

    fn write_audit(&self, entry: &AuditEntry) -> Result<()> {
        self.beneath.write_audit(entry)
    }

    fn turn_summary(&self, location: &str, delivered: Option<u128>) -> Result<Option<Vec<u8>>> {
        self.beneath.turn_summary(location, delivered)
    }

    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32> {
        self.beneath.keep_audit(most, chunk)
    }

    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>> {
        self.beneath.read_kept_audit(id)
    }

    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>> {
        self.beneath.read_kept_audit_stream(id, stream)
    }

    fn archived_audit(&self, writer: &str) -> Result<Option<xcore::audit_chain::Head>> {
        self.beneath.archived_audit(writer)
    }

    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>> {
        self.beneath.read_kept_audit_chunk(id, stream, index)
    }

    fn write_crossings(&self, crossings: &[persist::storage::CrossingRecord]) -> Result<()> {
        self.beneath.write_crossings(crossings)
    }

    fn read_crossings(&self) -> Result<Vec<persist::storage::CrossingRecord>> {
        self.beneath.read_crossings()
    }

    fn query(&self, query: &Query) -> Result<Vec<u128>> {
        self.beneath.query(query)
    }
}

impl AdministrationStorage for Failing {
    fn write_administration(&self, record: &AdministrationRecord) -> Result<()> {
        self.measured(Operation::WriteAdministration, || {
            self.beneath.write_administration(record)
        })
    }

    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>> {
        self.beneath.read_administration(kind, id)
    }

    fn remove_administration(&self, kind: AdministrationKind, id: u128) -> Result<()> {
        self.beneath.remove_administration(kind, id)
    }

    fn write_secret(&self, secret: &persist::storage::SecretRecord) -> Result<()> {
        self.beneath.write_secret(secret)
    }

    fn read_secret(
        &self,
        name: &xcore::SecretName,
    ) -> Result<Option<persist::storage::SecretRecord>> {
        self.beneath.read_secret(name)
    }

    fn list_secrets(&self) -> Result<Vec<persist::storage::SecretEntry>> {
        self.beneath.list_secrets()
    }

    fn write_member(&self, member: &persist::storage::MemberRecord) -> Result<()> {
        self.measured(Operation::WriteMember, || self.beneath.write_member(member))
    }

    fn read_members(&self) -> Result<Vec<persist::storage::MemberRecord>> {
        self.beneath.read_members()
    }

    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord> {
        self.beneath.ask_act(act)
    }

    fn decide_act(&self, act: u128, decided: (ActOutcome, &str)) -> Result<ActRecord> {
        self.beneath.decide_act(act, decided)
    }

    fn read_acts(&self, node: &str, page: (u64, u32), open: bool) -> Result<Vec<ActRecord>> {
        self.beneath.read_acts(node, page, open)
    }
}
