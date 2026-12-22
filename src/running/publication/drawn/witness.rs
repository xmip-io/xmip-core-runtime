//! The independent listener identifies callers by their authenticated node name.
use super::Peered;
use observe::topology::{Origin, TopologyLink, relate};

pub(super) fn answered<'a>(
    witness: &'a str,
    peers: &'a [Peered],
    members: &'a [String],
) -> impl Iterator<Item = TopologyLink> + 'a {
    peers.iter().filter_map(move |peer| {
        if peer.exchanges == 0 || peer.node == witness || !members.contains(&peer.node) {
            return None;
        }
        let mut link = relate::arbitration(&peer.node, witness);
        link.origin = Origin::Observed;
        link.volume = peer.exchanges;
        link.evidence = format!(
            "{} witness requests answered from {}",
            peer.exchanges, peer.node
        );
        Some(link)
    })
}

#[cfg(test)]
mod tests {
    use super::Peered;
    use observe::topology::draw::node_id;
    use observe::topology::{Relation, window::Window};

    #[test]
    fn only_answered_arbitration_moves_and_it_stops_when_idle() {
        let members = ["store".to_string()];
        let at = |second: i64, exchanges| {
            let peers = [Peered {
                node: "store".into(),
                exchanges,
                ..Peered::default()
            }];
            let seen = super::super::Seen {
                peers: &peers,
                members: &members,
                roles: &[node::NodeRole::Witness],
                ..super::super::Seen::default()
            };
            let mut map =
                super::super::drawn("example", "arbiter", &observe::Snapshot::new(), seen);
            map.observed_unix_nanos = second * 1_000_000_000;
            map
        };
        let mut window = Window::new();
        let mut first = at(1, 3);
        let mut next = at(2, 5);
        let mut quiet = at(3, 5);
        window.state(&mut first, &observe::Snapshot::new());
        window.state(&mut next, &observe::Snapshot::new());
        let mut window = Window::new();
        let mut same = at(2, 5);
        window.state(&mut same, &observe::Snapshot::new());
        window.state(&mut quiet, &observe::Snapshot::new());
        let link = &next.links[0];
        assert_eq!(link.from, node_id("store"));
        assert_eq!(link.to, node_id("arbiter"));
        assert_eq!(link.relation, Relation::Traffic);
        assert!(link.rate > 0.0);
        assert_eq!(quiet.links[0].rate, 0.0);
    }
}
