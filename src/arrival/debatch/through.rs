//! A counting pass over the already-kept parent supplies debatch.count.
//! The next pass holds one child and one route plan, and writes them together.
//! A failed pass has no completion decision. Its private rows expire.
use super::{
    Arrived, IdentityFacts, Message, MessageSection, ReceiveGate, Record, Records, Refused,
    Runtime, SectionId, Staged, StreamChunk, StreamId, split, visit,
};
use crate::message_path::{plan, publisher};
use crate::pickup::{Pickup, Totals};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct Summary {
    pub(crate) count: u64,
    pub(crate) routed: u64,
    pub(crate) routes: BTreeMap<String, u64>,
    pub(crate) held: usize,
}

pub(crate) fn streamed(runtime: &Runtime<'_>, gate: &ReceiveGate, parent: &Message) -> bool {
    let budget = runtime.budget;
    let available = budget.batches.most().saturating_sub(budget.batches.held());
    budget.debatch_persist.unwrap_or_else(|| {
        parent.length() > budget.chunk.min(gate.ceiling.bytes()).min(available / 2)
    })
}

pub(crate) fn through(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    records: &Records,
    parent: &Message,
    received_bytes: u64,
    facts: &IdentityFacts,
) -> Arrived {
    let rules = records.bounded(gate.ceiling.bytes());
    let mut count = 0_i64;
    let mut failures = xcore::Outcomes::new(split::STAGE, split::ITEM);
    let mut stage = Staged::new(runtime, parent);
    let framed = visit(runtime, parent, &mut rules.splitter(), |part| {
        if part.is_some() {
            count = count.checked_add(1).ok_or("too many children")?;
        }
        Ok(())
    });
    if let Err(reason) = framed {
        return Arrived::Failed { reason };
    }
    let mut summary = Summary::default();
    let mut totals = Totals::default();
    let mut queues = BTreeSet::new();
    let publish = publisher(runtime);
    let mut refused = None;
    let result = visit(runtime, parent, &mut rules.splitter(), |part| {
        let Some(record) = part else { return Ok(()) };
        let at = failures.took();
        let bytes = match record {
            Record::Part(bytes) => bytes,
            Record::Refused(why) => {
                stage.charge(why.len() + size_of::<xcore::Failed>())?;
                failures.fail((split::REFUSED, why), None, at);
                return Ok(());
            }
        };
        let section = MessageSection {
            section_id: SectionId::new(runtime.ids.next_u128()),
            name: None,
            stream: stream::Stream::new(StreamId::new(runtime.ids.next_u128()), bytes, None),
            contract: None,
        };
        let position = i64::try_from(at).map_err(|_size| "too many children")?;
        let child = split::part(parent, section, runtime.ids, position, count);
        let done = match gate.contracts.process(runtime, child, gate.ceiling) {
            Ok(done) => done,
            Err(reason) => {
                match *reason {
                    Arrived::Refused { reason } => {
                        let why = reason.to_string();
                        stage.charge(why.len() + size_of::<xcore::Failed>())?;
                        failures.fail((split::REFUSED, why), None, at);
                        return Ok(());
                    }
                    other => refused = Some(other),
                }
                return Err("child validation failed".into());
            }
        };
        if !failures.is_empty() {
            return Ok(());
        }
        let arrived = super::super::routed(runtime, gate, done, 0, facts.clone());
        let work = match &arrived {
            Arrived::Routed { work, routing, .. } => {
                summary.routed += 1;
                for hit in routing.evaluations.iter().filter(|hit| hit.matched()) {
                    *summary
                        .routes
                        .entry(hit.subscription_id.clone())
                        .or_default() += 1;
                }
                work
            }
            Arrived::Unroutable { work, .. } => work,
            _ => {
                refused = Some(arrived);
                return Err("child routing failed".into());
            }
        };
        let payload = &work.message.sections()[0].stream;
        let chunk = StreamChunk {
            stream: payload.id(),
            index: 0,
            bytes: payload.load().map_err(|why| why.to_string())?.to_vec(),
        };
        let (mut child, prepared) = plan(&publish, pickup, gate, &arrived)?;
        runtime.send.withdrawn(&prepared.lined);
        child.claims.clear();
        runtime
            .storage
            .prepare_child(stage.parent, summary.count, child, chunk)
            .map_err(|why| why.to_string())?;
        summary.held += prepared.holding.holds().len();
        totals.add(&prepared.holding);
        queues.extend(prepared.lined.queued.iter().map(|(_, q)| *q));
        summary.count += 1;
        Ok(())
    });
    if let Err(reason) = result {
        return refused.unwrap_or(Arrived::Failed { reason });
    }
    if !failures.is_empty() {
        let mut why = format!(
            "Debatch: {} records, {} succeeded, {} failed",
            failures.total,
            failures.total - failures.failed.len() as u64,
            failures.failed.len()
        );
        let details = failures.to_string();
        if let Some((_, lines)) = details.split_once('\n') {
            why.push('\n');
            why.push_str(lines);
        }
        return Arrived::Refused {
            reason: Refused::Contract(why),
        };
    }
    if i64::try_from(summary.count) != Ok(count) {
        return Arrived::Failed {
            reason: "parent changed between reads".into(),
        };
    }
    runtime.send.carry_crossed(runtime.storage.as_ref());
    if let Err(why) = runtime.storage.seal_children(stage.parent, summary.count) {
        return Arrived::Failed {
            reason: why.to_string(),
        };
    }
    stage.committed();
    // The durable decision survives a lost connection here. Storage maintenance
    // resumes from its committed cursor even if this caller never returns.
    while let Some(true) = xcore::told::told(
        runtime.storage.release_through(stage.parent),
        "committed children forwarded",
    ) {}
    totals.publish(pickup);
    for queue in queues {
        runtime.send.ask(queue);
        runtime.work.ask(queue);
    }
    stage.summary = Some(summary);
    Arrived::Debatched {
        received_bytes,
        staged: Arc::new(stage),
        children: Vec::new(),
    }
}
