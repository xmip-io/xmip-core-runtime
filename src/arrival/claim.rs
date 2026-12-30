//! A claim an arrival presents, as the gates take it and the record keeps it.

use context::UncheckedClaim;
use context::property::PEER_ADDRESS;
use identity::identify::Presented;

/// `presented` with the address its connection's far end is at as evidence,
/// where the transport observed one: what authorization holds a network to,
/// whatever proved the identity. A claim that is the address carries it, and
/// one whose identifier wrote it already keeps that.
pub(super) fn seen_from(presented: Presented, peer: Option<String>) -> Presented {
    match peer {
        Some(peer)
            if !presented.mechanism.names_a_network_address()
                && presented.evidence(PEER_ADDRESS).is_none() =>
        {
            presented.with_evidence(PEER_ADDRESS, peer)
        }
        _ => presented,
    }
}

/// A claim no authenticator checked, as the record keeps it: its proof
/// left behind.
pub(super) fn unchecked_claim(claim: Presented) -> UncheckedClaim {
    UncheckedClaim::new(claim.mechanism, claim.value, claim.established)
}
