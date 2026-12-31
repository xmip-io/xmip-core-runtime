//! A counting pass over the already-kept parent supplies debatch.count.
//! The next pass holds one child and one route plan, and writes them together.
//! A failed pass has no completion decision. Its private rows expire.
use super::{
    Arrived, IdentityFacts, ReceiveGate, Record, Records, Refused, Runtime, SectionId, Staged,
    XmipMessage, XmipMessageSection, XmipStreamChunk, XmipStreamId, split, visit,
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

pub(crate) fn streamed(runtime: &Runtime<'_>, gate: &ReceiveGate, parent: &XmipMessage) -> bool {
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
    (parent, received_bytes): (&XmipMessage, u64),
    facts: &IdentityFacts,
    source: Option<&crate::message_path::Source>,
) -> Arrived {
    let rules = records.bounded(gate.ceiling.bytes());
    let progress = || {
        if let Some(input) = source {
            input.progress().map_err(|why| why.to_string())?;
        }
        Ok(())
    };
    let mut counter = rules.counter();
    let count =
        match visit(runtime, parent, &mut counter, |_| progress()).and_then(|()| counter.count()) {
            Ok(count) => count,
            Err(reason) => return Arrived::Failed { reason },
        };
    let mut failures = xcore::Outcomes::new(split::STAGE, split::ITEM);
    let mut stage = Staged::new(runtime, parent);
    let mut summary = Summary::default();
    let mut totals = Totals::default();
    let mut queues = BTreeSet::new();
    let publish = publisher(runtime);
    let mut refused = None;
    let result = visit(runtime, parent, &mut rules.splitter(), |part| {
        let Some(record) = part else {
            return progress();
        };
        let at = failures.took();
        let bytes = match record {
            Record::Part(bytes) => bytes,
            Record::Refused(why) => {
                stage.charge(why.len() + size_of::<xcore::Failed>())?;
                failures.fail((split::REFUSED, why), None, at);
                return Ok(());
            }
        };
        let section = XmipMessageSection {
            section_id: SectionId::new(runtime.ids.next_u128()),
            name: None,
            stream: stream::XmipStream::new(
                XmipStreamId::new(runtime.ids.next_u128()),
                bytes,
                None,
            ),
            contract: None,
        };
        let position = i64::try_from(at).map_err(|_size| "too many children")?;
        let child = split::part(parent, section, runtime.ids, position, count);
        let done = match gate.contracts.process(runtime, child, None, gate.ceiling) {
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
                for hit in &routing.matches {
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
        let chunk = XmipStreamChunk {
            stream: payload.id(),
            index: 0,
            bytes: payload.load().map_err(|why| why.to_string())?.to_vec(),
        };
        let (mut child, mut prepared) = plan(&publish, pickup, gate, &arrived)?;
        runtime.send.withdrawn(&prepared.lined);
        child.claims.clear();
        runtime
            .storage
            .prepare_child(stage.parent, summary.count, child, chunk)
            .map_err(|why| why.to_string())?;
        summary.held += prepared.holding.holds().len();
        queues.extend(prepared.lined.queued.iter().map(|(_, q)| *q));
        totals.add(&mut prepared.holding);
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
    let sealed = if let Some(record) = source {
        let decision = persist::storage::SourceWrite::Seal(stage.parent, summary.count);
        record
            .publish(decision)
            .and_then(|(first, durable)| durable.wait().map(|()| first.is_some()))
    } else {
        runtime
            .storage
            .seal_children(stage.parent, summary.count)
            .map(|()| true)
    };
    match sealed {
        Ok(true) => {}
        Ok(false) => {
            // The first parent owns the release cursor. These private children
            // remain unsealed for the same cleanup used on interrupted staging.
            stage.summary = Some(Summary::default());
            return Arrived::Debatched {
                received_bytes,
                staged: Arc::new(stage),
                children: Vec::new(),
            };
        }
        Err(why) => {
            return Arrived::Failed {
                reason: why.to_string(),
            };
        }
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
