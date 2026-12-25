//! A transport supplies the record key. Only the authenticated Receive path
//! can scope it to a cluster, Location and accountable Party.
use super::{Carried, Pickup, ReceiveGate, ReceivedStream, Runtime, carry_reserved};
use codec::digest::Sha256;

pub(crate) struct Source {
    pub(crate) key: [u8; 32],
    pub(crate) digest: [u8; 32],
}

impl Source {
    pub(super) fn new(key: [u8; 32]) -> Self {
        Self {
            key,
            digest: [0; 32],
        }
    }

    pub(crate) fn scope(
        &mut self,
        cluster: &str,
        gate: &ReceiveGate,
        party: Option<xcore::PartyId>,
        digest: [u8; 32],
    ) {
        let mut hash = Sha256::new();
        hash.update(&self.key);
        for name in [cluster, &gate.port, &gate.location] {
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        if let Some(id) = party {
            hash.update(&id.value().to_be_bytes());
        }
        self.key = hash.finish();
        self.digest = digest;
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
