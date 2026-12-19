use super::*;
use observe::topology::{Relation, StorageStanding};

#[test]
fn live_storage_primary_reprojects_access_and_replication_without_moving_nodes() {
    let text = "[service]\ncluster_name='Example'\n[nodes.first]\nroles='storage'\n\
        [nodes.second]\nroles='storage'\n[nodes.worker]\nroles='receiving'\n\
        [storage]\nnodes=['first:7443','second:7443']\n";
    let file = Path::new("arbitrary.xmip");
    let configured = publication(file, text).expect("configured map");
    let mut observation = configured.clone();
    for node in &mut observation.topology.as_mut().expect("map").nodes {
        node.standing = match node.id.as_str() {
            "node/first" => Some(StorageStanding::Standby),
            "node/second" => Some(StorageStanding::Primary),
            _ => None,
        };
    }
    let projected = projected(file, text, &observation.to_toml().expect("publication"))
        .expect("live projection")
        .topology
        .expect("map");
    assert_eq!(
        configured
            .topology
            .expect("map")
            .nodes
            .iter()
            .map(|node| &node.id)
            .collect::<Vec<_>>(),
        projected
            .nodes
            .iter()
            .map(|node| &node.id)
            .collect::<Vec<_>>()
    );
    let writes = projected
        .links
        .iter()
        .find(|link| link.relation == Relation::WritesInto)
        .expect("configured client access");
    assert_eq!(writes.to, "node/second");
    let replication = projected
        .links
        .iter()
        .find(|link| link.relation == Relation::CopiesTo)
        .expect("configured replication");
    assert_eq!(
        (&*replication.from, &*replication.to),
        ("node/second", "node/first")
    );
    assert!(projected.links.iter().all(|link| link.volume == 0));
}
