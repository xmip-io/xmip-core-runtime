//! The map standing still as a node stops and starts: what a member that says
//! nothing is drawn by.

use configure::fixture::test_cluster;
use node::{Capability, NodeRole};
use observe::topology::relate::Member as Drawn;
use observe::topology::window::Window;
use observe::{Health, Origin, Snapshot, Topology};

use super::super::{Gathered, Heard, Remembered, Said};
use super::{AT, MIDNIGHT, record};

/// A node that stops keeps its stage, its Party and the line between them,
/// so every thing stands where it stood, and no other node's thing is drawn
/// by it; back, it is drawn as it draws itself (problem 715).
#[test]
fn nothing_on_the_map_moves_as_a_node_stops_and_starts() {
    let cluster = test_cluster();
    let root = cluster.scope();
    let names = [&cluster.node(0).name, &cluster.node(1).name];
    let members: Vec<Drawn> = names
        .iter()
        .map(|name| Drawn::new(name, &[NodeRole::Receiving], None))
        .collect();
    // Both face one Party, so it stands between them while both are drawn.
    let publishes = |place: usize| {
        let scope = cluster.node_scope(place);
        let name = &cluster.node(place).name;
        let mut snapshot = Snapshot::new();
        let declares = Capability::of(&[NodeRole::Receiving]).evidence();
        let capability = observe::capability::scope(&scope);
        snapshot.record_health(record(capability, Health::Fine, &declares));
        let location = format!("{scope}/ReceiveLocation/Orders");
        snapshot.record_health(record(location, Health::Fine, "started"));
        let mut drawing = Topology {
            nodes: observe::topology::draw::members(&snapshot, &root, &members[place..=place]),
            ..Topology::default()
        };
        let peer = observe::topology::party::External {
            stage: node::Stage::Receive,
            endpoint: "Orders".to_string(),
            name: "outside".to_string(),
            label: "outside".to_string(),
        };
        observe::topology::party::facing_with(
            &snapshot,
            &root,
            &[name],
            (&[], &[]),
            &[peer],
            &mut drawing,
        );
        Said::Published {
            snapshot: Box::new(snapshot),
            drawing: Some(drawing),
            naming: None,
        }
    };
    let remembered = Remembered::default();
    let mut window = Window::new();
    let mut view = |said: Said| {
        let of = |place: usize, said: Said| {
            let heard = Heard {
                node: cluster.node(place).name.clone(),
                at: AT.to_string(),
                said,
                last: None,
            };
            remembered.heard(&root, heard)
        };
        let heard = vec![of(0, said), of(1, publishes(1))];
        Gathered::assembled((&root, None, &members), heard, 1, (9, &mut window)).topology
    };
    let stands = |drawn: &Topology| observe::topology::layout::layout(drawn, "cluster", &[]);
    let stage = format!("node/{}/receive", names[0]);
    let mood = |drawn: &Topology, id: &str| {
        let one = drawn.nodes.iter().find(|one| one.id == id).expect("drawn");
        (one.state, one.origin)
    };

    let running = view(publishes(0));
    let party = "party/sending/outside";
    assert_eq!(stands(&running).len(), 3, "two nodes and their Party");
    for said in [Said::Nothing("gone".to_string()), Said::Stopped(MIDNIGHT)] {
        let silent = view(said);
        assert_eq!(stands(&silent), stands(&running));
        assert_eq!(mood(&silent, &stage), (Health::Holding, Origin::Configured));
        assert_eq!(mood(&silent, party), mood(&running, party), "the other's");
        let line = silent.links.iter().find(|one| one.to == stage);
        let line = line.expect("its line");
        assert_eq!((line.origin, line.rate), (Origin::Configured, 0.0));
        assert!(line.state > Health::Fine, "{:?}", line.state);
    }
    let again = view(publishes(0));
    assert_eq!(stands(&again), stands(&running));
    assert_eq!(mood(&again, &stage), mood(&running, &stage));

    // A node the cluster no longer has is forgotten.
    remembered.only([names[1].as_str()].into_iter());
    let gone = view(Said::Nothing("gone".to_string()));
    assert!(!gone.nodes.iter().any(|one| one.id == stage));
}
