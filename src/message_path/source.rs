//! A transport supplies the record key. Only the authenticated Receive path
//! can scope it to a cluster, Location and accountable Party.
use super::{Carried, Pickup, ReceiveGate, ReceivedStream, Runtime, carry_reserved};
use codec::digest::Sha256;
use persist::storage::{
    BatchInput, Claim, Durable, ReceiveInput, ReceiveStreams, SourceWrite, StreamChunk,
    StreamRecord, XmipStorage,
};
use std::cell::Cell;
use std::sync::Arc;
use xcore::StreamId;

pub(crate) struct Source {
    pub(super) checkpoint: Option<Box<([u8; 32], String)>>,
    /// The Message its transport's claim named, for recovery to ask about.
    pub(super) reserved: Option<xcore::MessageId>,
    key: Option<[u8; 32]>,
    digest: [u8; 32],
    early: Option<[u8; 32]>,
    storage: Arc<dyn XmipStorage>,
    writing: Cell<Option<StreamId>>,
    original: Cell<Option<StreamId>>,
    complete: bool,
    renewed: Cell<Option<std::time::Instant>>,
    payload: Cell<Option<(StreamId, [u8; 32])>>,
}

impl Source {
    pub(super) fn new(key: Option<[u8; 32]>, storage: Arc<dyn XmipStorage>) -> Self {
        Self {
            checkpoint: None,
            reserved: None,
            key,
            digest: [0; 32],
            early: None,
            storage,
            writing: Cell::new(None),
            original: Cell::new(None),
            complete: false,
            renewed: Cell::new(None),
            payload: Cell::new(None),
        }
    }

    fn scoped(
        &self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
    ) -> Option<[u8; 32]> {
        let mut hash = Sha256::new();
        hash.update(&self.key?);
        for name in [cluster, &gate.port, &gate.location] {
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        if let Some(id) = party {
            hash.update(&id.value().to_be_bytes());
        }
        Some(hash.finish())
    }

    pub(crate) fn known_party(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
    ) {
        self.early = self.scoped(cluster, gate, party);
    }

    pub(crate) fn scope(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
    ) {
        self.key = self.early.or_else(|| self.scoped(cluster, gate, party));
    }

    pub(crate) fn received(&mut self, digest: [u8; 32]) {
        self.digest = digest;
        self.complete = true;
        self.renewed.set(Some(std::time::Instant::now()));
    }

    // Driven by progress, with no background timer. Leave ample time for
    // the next Storage request before the shared staging lease expires.
    pub(crate) fn progress(&self) -> Result<(), persist::PersistError> {
        if let Some(at) = self.renewed.get()
            && at.elapsed() >= persist::storage::PRIVATE_IDLE / 5
            && let Some(original) = self.original.get()
        {
            self.storage.receive_input(ReceiveInput::Renew(
                original,
                self.payload.get().map(|(id, _)| id),
            ))?;
            self.renewed.set(Some(std::time::Instant::now()));
        }
        Ok(())
    }

    pub(super) fn retain_refusal(&self) -> Result<(), persist::PersistError> {
        if self.complete
            && let Some(id) = self.original.get()
        {
            self.storage
                .receive_input(ReceiveInput::Retain(id, self.digest))?;
            self.original.set(None);
        }
        Ok(())
    }

    fn discard(&self, id: StreamId) {
        // Only a private marker permits deletion. A lost reply leaves a
        // durable cursor for maintenance, even when interrupted mid-page.
        while let Some(true) = xcore::told::told(
            self.storage.receive_input(ReceiveInput::Discard(id)),
            "discarding an unpublished Receive Stream",
        ) {}
    }

    pub(crate) fn append(
        &self,
        chunk: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), persist::PersistError> {
        self.progress()?;
        let id = chunk.stream;
        let key = if chunk.index == 0 && self.original.get().is_none() {
            self.early
        } else {
            None
        };
        let finished = end.as_ref().map(|record| record.digest);
        self.storage
            .receive_input(ReceiveInput::Append(chunk, end, key))?;
        if let Some(hash) = finished {
            self.writing.set(None);
            if self.original.get().is_none() {
                self.original.set(Some(id));
            } else if let Some((prior, _)) = self.payload.replace(Some((id, hash))) {
                self.discard(prior);
            }
        } else {
            self.writing.set(Some(id));
        }
        Ok(())
    }

    /// The Streams `write` publishes, where the original is whole in the
    /// Ledger.
    fn streams(&self, write: &SourceWrite) -> Option<ReceiveStreams> {
        let single = matches!(write, SourceWrite::One(_));
        self.original.get().map(|original| ReceiveStreams {
            checkpoint: self.checkpoint.clone(),
            original,
            converted: if single { self.payload.get() } else { None },
            received: self.reserved,
        })
    }

    /// Its Streams are the Ledger's: nothing private is left to discard —
    /// but, of a Debatch, what was made of its original.
    fn released(&self, single: bool) {
        self.original.set(None);
        if single {
            self.payload.set(None);
        }
    }

    pub(crate) fn publish(
        &self,
        write: SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable), persist::PersistError> {
        let single = matches!(write, SourceWrite::One(_));
        let streams = self.streams(&write);
        let answer = self
            .storage
            .publish_source(self.key, self.digest, streams, write)?;
        if answer.0.is_some() {
            self.released(single);
        }
        Ok(answer)
    }

    /// `write` as one input of a batch published whole; `None` where its
    /// original is not whole in the Ledger.
    pub(super) fn input(&self, write: SourceWrite) -> Option<BatchInput> {
        Some(BatchInput {
            digest: self.digest,
            streams: self.streams(&write)?,
            write,
        })
    }

    /// The batch it was an input of is published.
    pub(super) fn in_batch(&self, debatched: bool) {
        self.released(!debatched);
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        if let Some(id) = self.original.take() {
            self.discard(id);
        }
        if let Some(id) = self.writing.take() {
            self.discard(id);
        }
        if let Some((id, _)) = self.payload.take() {
            self.discard(id);
        }
    }
}

/// Carry a broker record using the stable identity supplied by its transport.
/// Never use a delivery tag, client header or payload digest as the record key.
#[must_use]
pub fn carry_record(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    received: ReceivedStream,
    record: [u8; 32],
) -> Carried {
    carry_reserved(runtime, pickup, gate, received, None, Some(record), None)
}
