use super::*;
use observe::topology::{Relation, StorageStanding};

#[test]
fn live_storage_primary_reprojects_access_and_replication_without_moving_nodes() {
    let cluster = configure::fixture::test_cluster();
    let (a, b, client) = (
        &cluster.node(0).name,
        &cluster.node(1).name,
        &cluster.node(2).name,
    );
    let name = &cluster.name;
    let text = format!(
        "[service]\ncluster_name='{name}'\n[nodes.{a}]\nroles='storage'\n\
         [nodes.{b}]\nroles='storage'\n[nodes.{client}]\nroles='receiving'\n\
         [storage]\nnodes=['{a}:7443','{b}:7443']\n"
    );
    let first = format!("node/{a}");
    let second = format!("node/{b}");
    let file = Path::new("arbitrary.xmip");
    let configured = publication(file, &text).expect("configured map");
    let mut observation = configured.clone();
    for node in &mut observation.topology.as_mut().expect("map").nodes {
        node.standing = match node.id.as_str() {
            id if id == first => Some(StorageStanding::Standby),
            id if id == second => Some(StorageStanding::Primary),
            _ => None,
        };
    }
    let projected = projected(file, &text, &observation.to_toml().expect("publication"))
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
    assert_eq!(writes.to, second);
    let replication = projected
        .links
        .iter()
        .find(|link| link.relation == Relation::CopiesTo)
        .expect("configured replication");
    assert_eq!(
        (&*replication.from, &*replication.to),
        (second.as_str(), first.as_str())
    );
    assert!(projected.links.iter().all(|link| link.volume == 0));
}
