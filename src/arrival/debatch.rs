//! Read one Stream incrementally. Small children can accompany the final write.
//! Larger inputs use private Ledger Streams between framing and publication.
mod framing;
mod through;
use context::IdentityFacts;
use framing::{Framing, read, visit};
use message::{Message, MessageSection};
use persist::storage::{StreamChunk, XmipStorage};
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
        self.budget.try_charge(bytes as u64).map_err(|held| {
            format!(
                "Debatch metadata exceeds available node memory \
                 ({held} bytes held, {bytes} requested, {} allowed)",
                self.budget.most()
            )
        })?;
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
        self.memory.iter().flatten().map(inline_chunk).collect()
    }

    /// The Work Process has finished using these children. Transfer one
    /// at a time into its final write, keeping the in-memory mode marker
    /// so cleanup never tries to discard them from the Ledger.
    pub(crate) fn drain_inline(&mut self, records: &mut Vec<StreamChunk>) -> Result<(), String> {
        if let Some(memory) = &mut self.memory {
            records.reserve(memory.len());
            for stream in std::mem::take(memory) {
                records.push(inline_chunk(&stream)?);
            }
        }
        Ok(())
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

fn inline_chunk(stream: &stream::Stream) -> Result<StreamChunk, String> {
    Ok(StreamChunk {
        stream: stream.id(),
        index: 0,
        bytes: stream.load().map_err(|why| why.to_string())?.to_vec(),
    })
}

impl Drop for Staged {
    fn drop(&mut self) {
        self.budget.release(self.charged.load(Ordering::Relaxed));
        xcore::told::told(self.clear(), "temporary Debatch Streams discarded");
    }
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
        mut accept: impl FnMut(Message, &Self) -> Result<(), String>,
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
                accept(child, self)?;
                continue;
            };
            let done = match gate.contracts.process(runtime, child, None, gate.ceiling) {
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
            accept(restored, self)?;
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
        |message, _| {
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
