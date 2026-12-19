//! Attribute Receive Location counters only to the incoming link that covers them.

use observe::topology::{NodeKind, Topology};

pub(super) fn incoming(topology: &mut Topology, locations: &[(String, u64, u64)]) {
    for link in &mut topology.links {
        let incoming = topology
            .nodes
            .iter()
            .any(|node| node.id == link.from && node.kind == NodeKind::Party);
        if !incoming {
            continue;
        }
        let mut streams = 0_u64;
        let mut measured = false;
        let mut bytes = 0_u64;
        for (name, count, size) in locations {
            if link.over.is_empty() || link.over.contains(name) {
                measured = true;
                streams = streams.saturating_add(*count);
                bytes = bytes.saturating_add(*size);
            }
        }
        if measured {
            link.volume = streams;
            link.traffic.streams = true;
            link.traffic.payload_bytes = Some(bytes);
        }
    }
}
