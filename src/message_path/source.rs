//! A transport supplies the record key. Only the authenticated Receive path
//! can scope it to a cluster, Location and accountable Party.
use super::{Carried, Pickup, ReceiveGate, ReceivedStream, Runtime, carry_reserved};
use codec::digest::Sha256;
use persist::storage::{
    Claim, Durable, ReceiveInput, SourceWrite, StreamChunk, StreamRecord, XmipStorage,
};
use std::cell::Cell;
use std::sync::Arc;
use xcore::StreamId;

pub(crate) struct Source {
    key: [u8; 32],
    digest: [u8; 32],
    early: Option<[u8; 32]>,
    storage: Arc<dyn XmipStorage>,
    private: Cell<Option<StreamId>>,
}

impl Source {
    pub(super) fn new(key: [u8; 32], storage: Arc<dyn XmipStorage>) -> Self {
        Self {
            key,
            digest: [0; 32],
            early: None,
            storage,
            private: Cell::new(None),
        }
    }

    fn scoped(&self, cluster: &str, gate: &ReceiveGate, party: Option<xcore::PartyId>) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(&self.key);
        for name in [cluster, &gate.port, &gate.location] {
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        if let Some(id) = party {
            hash.update(&id.value().to_be_bytes());
        }
        hash.finish()
    }

    pub(crate) fn known_party(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
    ) {
        self.early = Some(self.scoped(cluster, gate, party));
    }

    pub(crate) fn scope(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
        digest: [u8; 32],
    ) {
        self.key = self
            .early
            .unwrap_or_else(|| self.scoped(cluster, gate, party));
        self.digest = digest;
    }

    pub(crate) fn append(
        &self,
        chunk: StreamChunk,
        end: Option<StreamRecord>,
    ) -> Result<(), persist::PersistError> {
        let id = chunk.stream;
        let key = if chunk.index == 0 { self.early } else { None };
        self.storage
            .receive_input(ReceiveInput::Append(chunk, end, key))?;
        self.private.set(Some(id));
        Ok(())
    }

    pub(crate) fn publish(
        &self,
        write: SourceWrite,
    ) -> Result<(Option<Vec<Claim>>, Durable), persist::PersistError> {
        let answer =
            self.storage
                .publish_source(self.key, self.digest, self.private.get(), write)?;
        if answer.0.is_some() {
            self.private.set(None);
        }
        Ok(answer)
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        // Lost replies are safe. Only an unpublished marker permits deletion.
        // If disconnected, Storage maintenance resumes the same cursor.
        if let Some(id) = self.private.get() {
            while let Some(true) = xcore::told::told(
                self.storage.receive_input(ReceiveInput::Discard(id)),
                "discarding an unpublished Receive Stream",
            ) {}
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
    carry_reserved(runtime, pickup, gate, received, None, Some(record))
}
