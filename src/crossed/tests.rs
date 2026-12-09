use std::sync::Arc;

use configure::firewall::Direction;
use persist::storage::XmipStorage;

use super::*;

/// The scope of the test cluster's node at `place`.
fn node(place: usize) -> String {
    configure::fixture::test_cluster().node_scope(place)
}

/// A Storage of its own, in memory.
fn storage() -> Arc<dyn XmipStorage> {
    Arc::clone(crate::ledger::in_memory())
}

fn sent(address: &str, refused: bool) -> Attempt<'_> {
    Attempt {
        direction: Direction::Outbound,
        address,
        location: "Invoices to Party-A",
        refused,
    }
}

#[test]
fn each_crossing_is_counted_by_its_protocol_place_and_peer_and_published_so() {
    let crossed = Crossed::new(&node(0));
    crossed.attempted(&sent("sftp://invoices@far-end-a:7422/in", false), 10);
    crossed.attempted(&sent("sftp://invoices@far-end-a:7422/in", true), 30);
    crossed.attempted(&sent("sftp://invoices@far-end-a:7422/in", false), 20);
    let arrived = Attempt {
        direction: Direction::Inbound,
        address: "drop/orders-from-party-a",
        location: "Orders from Party-A",
        refused: false,
    };
    crossed.attempted(&arrived, 40);

    let published = crossed.published();
    assert_eq!(published.len(), 2, "{published:?}");
    let inbound = &published[0];
    assert_eq!(
        (inbound.direction.as_str(), inbound.protocol.as_str()),
        ("inbound", net::PATH_SCHEME)
    );
    assert_eq!(inbound.place, "orders-from-party-a");
    assert!(inbound.peer.is_empty(), "a path names no peer");
    let outbound = &published[1];
    assert_eq!(outbound.node, node(0));
    assert_eq!(
        (
            outbound.protocol.as_str(),
            outbound.place.as_str(),
            outbound.peer.as_str()
        ),
        ("sftp", "invoices-to-party-a", "far-end-a")
    );
    assert_eq!((outbound.attempts, outbound.refused), (3, 1));
    assert_eq!(
        (outbound.first_unix_nanos, outbound.last_unix_nanos),
        (10, 30)
    );
}

#[test]
fn counts_ride_a_commit_at_most_once_a_second_and_only_what_changed() {
    let storage = storage();
    let crossed = Crossed::new(&node(1));
    let name = name_of(&node(1)).to_string();
    let mine = |storage: &dyn XmipStorage| -> Vec<CrossingRecord> {
        let read = storage.read_crossings().expect("read");
        read.into_iter().filter(|one| one.node == name).collect()
    };

    crossed.attempted(&sent("sftp://invoices@far-end-a:7422/in", true), 5);
    crossed.carried(storage.as_ref(), 1_000);
    let written = mine(storage.as_ref());
    assert_eq!(written.len(), 1);
    assert_eq!((written[0].attempts, written[0].refused), (1, 1));

    crossed.attempted(&sent("sftp://invoices@far-end-a:7422/in", false), 6);
    crossed.carried(storage.as_ref(), 1_000 + i128::from(CARRIED) - 1);
    assert_eq!(mine(storage.as_ref())[0].attempts, 1, "not within a second");
    crossed.carried(storage.as_ref(), 1_000 + i128::from(CARRIED));
    assert_eq!(mine(storage.as_ref())[0].attempts, 2, "a second on");
}

#[test]
fn a_node_started_again_adds_the_counts_it_carried_before() {
    let storage = storage();
    let before = Crossed::new(&node(2));
    before.attempted(&sent("sftp://invoices@far-end-a:7422/in", true), 7);
    before.carried(storage.as_ref(), 0);

    let again = Crossed::new(&node(2));
    again.attempted(&sent("sftp://invoices@far-end-a:7422/in", false), 9);
    again.carried(storage.as_ref(), 0);
    let published = again.published();
    assert_eq!(
        (published[0].attempts, published[0].refused),
        (2, 1),
        "{published:?}"
    );
    assert_eq!(
        (published[0].first_unix_nanos, published[0].last_unix_nanos),
        (7, 9)
    );
}
