//! Read one Stream incrementally. Small children can accompany the final write.
//! Larger inputs use private Ledger Streams between framing and publication.
mod through;
use context::IdentityFacts;
use message::{Message, MessageSection};
use persist::storage::{StreamChunk, XmipStorage};
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
pub(super) use through::{streamed, through};
use xcore::{MessageId, Outcomes, SectionId, StreamId};

use crate::ledger::{Chunks, Kept};
use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};
use crate::receiving::ReceiveGate;
use crate::split::{self, Record, Records, Split};

/// Temporary ownership ends in the same writer stage that publishes the batch.
pub struct Staged {
    pub(crate) parent: MessageId,
    storage: Arc<dyn XmipStorage>,
    pub(crate) summary: Option<through::Summary>,
    streams: Vec<Kept>,
    memory: Option<Vec<stream::Stream>>,
    finished: AtomicBool,
    budget: Arc<crate::budget::Budget>,
    charged: AtomicU64,
    started: Instant,
    renewed: AtomicU64,
}

impl std::fmt::Debug for Staged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Staged")
            .field("parent", &self.parent)
            .field("count", &self.streams.len())
            .finish_non_exhaustive()
    }
}

impl Staged {
    pub(crate) fn charge(&self, bytes: usize) -> Result<(), String> {
        self.budget.try_charge(bytes as u64)?;
        self.charged.fetch_add(bytes as u64, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn keep(&self) -> Result<(), String> {
        let elapsed = self.started.elapsed().as_secs();
        if self.memory.is_none()
            && !self.streams.is_empty()
            && elapsed.saturating_sub(self.renewed.load(Ordering::Relaxed)) >= 60
        {
            self.storage
                .renew_records(self.parent)
                .map_err(|why| why.to_string())?;
            self.renewed
                .store(self.started.elapsed().as_secs(), Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn inline(&self) -> Result<Vec<StreamChunk>, String> {
        self.memory
            .iter()
            .flatten()
            .map(|stream| {
                Ok(StreamChunk {
                    stream: stream.id(),
                    index: 0,
                    bytes: stream.load().map_err(|why| why.to_string())?.to_vec(),
                })
            })
            .collect()
    }

    pub(crate) fn ids(&self) -> Vec<u128> {
        self.streams
            .iter()
            .map(|kept| kept.stream.value())
            .collect()
    }
    pub(crate) fn committed(&self) {
        self.finished.store(true, Ordering::Release);
    }
    fn save(&mut self, stream: StreamId, bytes: Vec<u8>) -> Result<(), String> {
        let length = bytes.len() as u64;
        if self.memory.is_some() {
            self.charge(
                bytes
                    .len()
                    .saturating_mul(2)
                    .saturating_add(size_of::<stream::Stream>()),
            )?;
        }
        self.streams.push(Kept {
            stream,
            length,
            chunks: 1,
        });
        if let Some(memory) = &mut self.memory {
            memory.push(stream::Stream::new(stream, bytes, None));
            return Ok(());
        }
        self.storage
            .stage_record(
                self.parent,
                StreamChunk {
                    stream,
                    index: 0,
                    bytes,
                },
            )
            .map_err(|why| why.to_string())?;
        self.renewed
            .store(self.started.elapsed().as_secs(), Ordering::Relaxed);
        Ok(())
    }

    fn clear(&self) -> Result<(), String> {
        if self.memory.is_some() || self.finished.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut failure = None;
        for kept in &self.streams {
            if let Err(why) = self.storage.discard_record(self.parent, kept.stream) {
                failure = Some(why.to_string());
            }
        }
        if let Some(why) = failure {
            return Err(why);
        }
        self.committed();
        Ok(())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        self.budget.release(self.charged.load(Ordering::Relaxed));
        xcore::told::told(self.clear(), "temporary Debatch Streams discarded");
    }
}

// Valid records already have an ordered descriptor for cleanup. Only
// refusals need extra positions to reconstruct the complete input order.
#[derive(Default)]
struct Framing {
    count: i64,
    errors: std::collections::VecDeque<(i64, String)>,
}

fn read(
    runtime: &Runtime<'_>,
    parent: &Message,
    splitter: &mut dyn Split,
    stage: &mut Staged,
    check_contracts: bool,
) -> Result<Framing, String> {
    let mut framing = Framing::default();
    visit(runtime, parent, splitter, |record| {
        stage.keep()?;
        let Some(record) = record else { return Ok(()) };
        framing.count = framing.count.checked_add(1).ok_or("too many records")?;
        // Reserve space for the result, including positions in a failure report.
        stage.charge(size_of::<Message>() + size_of::<Arrived>() + size_of::<u128>())?;
        match record {
            Record::Part(bytes) => {
                if check_contracts || framing.errors.is_empty() {
                    stage.charge(size_of::<Kept>())?;
                    stage.save(StreamId::new(runtime.ids.next_u128()), bytes)?;
                }
            }
            Record::Refused(why) => {
                stage.charge(why.len().saturating_add(size_of::<(i64, String)>()))?;
                framing.errors.push_back((framing.count, why));
            }
        }
        Ok(())
    })?;
    Ok(framing)
}

fn visit(
    runtime: &Runtime<'_>,
    parent: &Message,
    splitter: &mut dyn Split,
    mut take: impl FnMut(Option<Record>) -> Result<(), String>,
) -> Result<(), String> {
    // Even a chunk containing only delimiters can emit one diagnostic per byte.
    let window = runtime.chunk.max(1).div_ceil(size_of::<Record>());
    let mut buffer = vec![0; window];
    let mut ready = Vec::new();
    for (number, section) in parent.sections().iter().enumerate() {
        let mut input = section.stream.reader().map_err(|why| why.to_string())?;
        loop {
            take(None)?;
            let n = input.read(&mut buffer).map_err(|why| why.to_string())?;
            if n == 0 {
                if number + 1 == parent.sections().len() {
                    splitter.end(&mut ready);
                    for record in ready.drain(..) {
                        take(Some(record))?;
                    }
                }
                break;
            }
            let mut chunk = &buffer[..n];
            while !chunk.is_empty() {
                split::advance(splitter, &mut chunk, &mut ready)?;
                for record in ready.drain(..) {
                    take(Some(record))?;
                }
            }
        }
    }
    Ok(())
}

impl Staged {
    pub(crate) fn new(runtime: &Runtime<'_>, parent: &Message) -> Self {
        Self {
            parent: parent.message_id(),
            storage: Arc::clone(runtime.storage),
            summary: None,
            streams: Vec::new(),
            memory: None,
            finished: AtomicBool::new(false),
            budget: Arc::clone(&runtime.budget.batches),
            charged: AtomicU64::new(0),
            started: Instant::now(),
            renewed: AtomicU64::new(0),
        }
    }
    pub(crate) fn checked(
        &mut self,
        runtime: &Runtime<'_>,
        gate: Option<&ReceiveGate>,
        parent: &Message,
        splitter: &mut dyn Split,
        unit: Option<&str>,
        mut accept: impl FnMut(Message) -> Result<(), String>,
    ) -> Result<Result<(), Outcomes>, String> {
        let available = self.budget.most().saturating_sub(self.budget.held());
        let window = runtime.budget.chunk.min(available / 2);
        let small = parent.length() <= gate.map_or(window, |g| window.min(g.ceiling.bytes()));
        if !runtime.budget.debatch_persist.unwrap_or(!small) {
            self.memory = Some(Vec::new());
        }
        let Framing { count, mut errors } = read(runtime, parent, splitter, self, gate.is_some())?;
        let mut outcomes = Outcomes::new(split::STAGE, split::ITEM);
        // A Work Process may catch a refusal and continue. Never hand it
        // a prefix of a split that will throw. Receive still checks every contract.
        let refused = gate.is_none() && !errors.is_empty();
        let mut index = 0;
        for position in 1..=count {
            self.keep()?;
            let at = outcomes.took();
            if let Some((_, why)) = errors.pop_front_if(|(at, _)| *at == position) {
                outcomes.fail((split::REFUSED, why), unit.map(str::to_owned), at);
                continue;
            }
            if refused {
                continue;
            }
            let kept = self.streams[index];
            let slot = index;
            index += 1;
            if gate.is_some_and(|g| kept.length > g.ceiling.bytes()) {
                outcomes.fail(
                    (split::REFUSED, "record exceeds the Location ceiling"),
                    None,
                    at,
                );
                continue;
            }
            let section = MessageSection {
                section_id: SectionId::new(runtime.ids.next_u128()),
                name: None,
                stream: self.memory.as_ref().map_or_else(
                    || kept.stream(runtime.storage, None),
                    |memory| memory[slot].clone(),
                ),
                contract: None,
            };
            let child = split::part(parent, section, runtime.ids, position, count);
            let Some(gate) = gate else {
                self.charge(child.record().len())?;
                accept(child)?;
                continue;
            };
            let done = match gate.contracts.process(runtime, child, gate.ceiling) {
                Ok(done) => done,
                Err(reason) => match *reason {
                    Arrived::Refused { reason } => {
                        let reason = reason.to_string();
                        self.charge(reason.len())?;
                        outcomes.fail((split::REFUSED, reason), None, at);
                        continue;
                    }
                    Arrived::Failed { reason } => return Err(reason),
                    _ => return Err("unexpected validation outcome".into()),
                },
            };
            if !outcomes.is_empty() {
                continue;
            }
            let payload = &done.sections()[0].stream;

            if payload.id() != kept.stream {
                self.save(
                    payload.id(),
                    payload.load().map_err(|why| why.to_string())?.to_vec(),
                )?;
                if let Some(memory) = &mut self.memory {
                    memory.swap_remove(slot);
                } else {
                    self.storage
                        .discard_record(self.parent, kept.stream)
                        .map_err(|why| why.to_string())?;
                }
                self.streams.swap_remove(slot);
            }
            // Drop the validator's whole-record cache before loading another.
            let restored = fresh(runtime, &done, self)?;
            accept(restored)?;
        }
        if outcomes.is_empty() {
            Ok(Ok(()))
        } else {
            let mut failed = outcomes
                .failed
                .iter()
                .filter_map(|f| f.at.position)
                .peekable();
            for n in 1..=outcomes.total {
                if failed.peek() == Some(&n) {
                    failed.next();
                } else {
                    outcomes.succeeded.push(xcore::Succeeded {
                        position: n,
                        artifact: None,
                    });
                }
            }
            Ok(Err(outcomes))
        }
    }
}

// A validator or routing expression may have materialized the payload.
// Keep only a Ledger reader after each phase.
fn fresh(runtime: &Runtime<'_>, message: &Message, stage: &Staged) -> Result<Message, String> {
    let length = message.length();
    let record = message.record();
    stage.charge(record.len())?;
    if stage.memory.is_some() {
        return Ok(message.clone());
    }
    Message::from_record(&record, |id| {
        Ok((
            length,
            Arc::new(Chunks::of(Arc::clone(runtime.storage), id, length)),
        ))
    })
    .map_err(|why| why.to_string())
}

pub(super) fn receive(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    records: &Records,
    parent: &Message,
    received_bytes: u64,
    facts: &IdentityFacts,
) -> Arrived {
    let mut stage = Staged::new(runtime, parent);
    let mut splitter = records.bounded(gate.ceiling.bytes()).splitter();
    let mut messages = Vec::new();
    let failure = match stage.checked(
        runtime,
        Some(gate),
        parent,
        &mut splitter,
        None,
        |message| {
            messages.push(message);
            Ok(())
        },
    ) {
        Err(reason) => Arrived::Failed { reason },
        Ok(Err(failures)) => Arrived::Refused {
            reason: Refused::Contract(failures.to_string()),
        },
        Ok(Ok(())) => {
            let mut children = Vec::with_capacity(messages.len());
            for message in messages {
                if let Err(reason) = stage.keep() {
                    return Arrived::Failed { reason };
                }
                let mut child = super::routed(runtime, gate, message, 0, facts.clone());
                match &mut child {
                    Arrived::Routed {
                        work,
                        routing,
                        promoted,
                        ..
                    }
                    | Arrived::Unroutable {
                        work,
                        routing,
                        promoted,
                        ..
                    } => {
                        let bytes = size_of_val(routing.evaluations.as_slice());
                        let values = promoted
                            .names()
                            .into_iter()
                            .map(|name| name.len() + promoted.get(name).map_or(0, str::len))
                            .sum::<usize>();
                        if let Err(reason) = stage.charge(bytes.saturating_add(values)) {
                            return Arrived::Failed { reason };
                        }
                        match fresh(runtime, &work.message, &stage) {
                            Ok(light) => work.message = light,
                            Err(reason) => return Arrived::Failed { reason },
                        }
                    }
                    _ => return child,
                }
                children.push(child);
            }
            return Arrived::Debatched {
                staged: Arc::new(stage),
                received_bytes,
                children,
            };
        }
    };
    match stage.clear() {
        Ok(()) => failure,
        Err(reason) => Arrived::Failed { reason },
    }
}
