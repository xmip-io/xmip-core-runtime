//! A transport supplies the record key. Only the authenticated Receive path
//! can scope it to a cluster, Location and accountable Party.
use super::{Carried, Pickup, ReceiveGate, ReceivedStream, Runtime, carry_reserved};
use codec::digest::Sha256;
use persist::storage::{
    BatchInput, Claim, Durable, Receipt, ReceiveInput, SourceWrite, XmipReceiveStreams,
    XmipStorage, XmipStreamChunk, XmipStreamRecord,
};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;
use transport::arrived::Record;
use xcore::XmipStreamId;

pub(crate) struct Source {
    pub(super) checkpoint: Option<Box<([u8; 32], String)>>,
    /// The Message its transport's claim named, for recovery to ask about.
    pub(super) reserved: Option<xcore::XmipMessageId>,
    /// The transport's record key, and once its Location and its Party are
    /// known the receipt it is kept by.
    record: Option<Record>,
    receipt: Option<Receipt>,
    digest: [u8; 32],
    storage: Arc<dyn XmipStorage>,
    writing: Cell<Option<XmipStreamId>>,
    original: Cell<Option<XmipStreamId>>,
    complete: bool,
    renewed: Cell<Option<std::time::Instant>>,
    payload: Cell<Option<(XmipStreamId, [u8; 32])>>,
}

impl Source {
    pub(super) fn new(record: Option<Record>, storage: Arc<dyn XmipStorage>) -> Self {
        Self {
            checkpoint: None,
            reserved: None,
            record,
            receipt: None,
            digest: [0; 32],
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
        hash.update(&self.record?.key);
        for name in [cluster, &gate.port, &gate.location] {
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        if let Some(id) = party {
            hash.update(&id.value().to_be_bytes());
        }
        Some(hash.finish())
    }

    pub(crate) fn scope(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
    ) {
        // What lies on at its source is named again for as long as it does.
        let kept = if self.record.is_some_and(|record| record.left) {
            Duration::MAX
        } else {
            gate.receipts_kept
        };
        self.receipt = self
            .scoped(cluster, gate, party)
            .map(|source| Receipt { source, kept });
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

    fn discard(&self, id: XmipStreamId) {
        // Only a private marker permits deletion. A lost reply leaves a
        // durable cursor for maintenance, even when interrupted mid-page.
        while let Some(true) = xcore::told::told(
            self.storage.receive_input(ReceiveInput::Discard(id)),
            "discarding an unpublished Receive Stream",
        ) {}
    }

    pub(crate) fn append(
        &self,
        chunk: XmipStreamChunk,
        end: Option<XmipStreamRecord>,
    ) -> Result<(), persist::PersistError> {
        self.progress()?;
        let id = chunk.stream;
        let finished = end.as_ref().map(|record| record.digest);
        self.storage
            .receive_input(ReceiveInput::Append(chunk, end))?;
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
    fn streams(&self, write: &SourceWrite) -> Option<XmipReceiveStreams> {
        let single = matches!(write, SourceWrite::One(_));
        self.original.get().map(|original| XmipReceiveStreams {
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
            .publish_source(self.receipt, self.digest, streams, write)?;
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
    record: impl Into<Record>,
) -> Carried {
    let record = Some(record.into());
    carry_reserved(runtime, pickup, gate, received, None, record, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A receipt is kept as long as its Location says, and one of what lies
    /// on at its source for as long as it may be named again.
    #[test]
    fn the_receipt_of_what_is_left_in_place_is_kept_without_end() {
        let accept = identity::authenticate::Acceptance::closed();
        let gate = ReceiveGate::new("mail", accept);
        for (left, kept) in [(false, gate.receipts_kept), (true, Duration::MAX)] {
            let record = Record { key: [7; 32], left };
            let storage: Arc<dyn XmipStorage> = Arc::clone(crate::ledger::in_memory());
            let mut source = Source::new(Some(record), storage);
            source.scope("cluster", &gate, None);
            assert_eq!(source.receipt.map(|receipt| receipt.kept), Some(kept));
        }
    }
}
