//! The Permission, Firewall & Proxy Report opened over a cluster's file: the firewall
//! the file names read from beside it, every crossing of every node tried
//! against it, and what the nodes attempted set beside them from the
//! publication given.

use file::temporary::Folder;
use observe::{Publication, Snapshot};
use report_firewall::{NAME, crossing};
use serde_json::json;

use super::{folder, opened};
use crate::report::Unanswered;

/// The nodes the cluster is written with, each found in the test cluster
/// by what it declares: one that receives alone, an operator and a Storage
/// node, and a name the test cluster does not hold.
struct Names {
    cluster: String,
    receiving: String,
    operator: String,
    storage: String,
    absent: String,
}

fn names() -> Names {
    let cluster = configure::fixture::test_cluster();
    let receiving = cluster
        .nodes
        .iter()
        .find(|node| node.roles == ["receiving"])
        .expect("a node that receives alone")
        .name
        .clone();
    let named = |role: &str| cluster.with_role(role).name.clone();
    Names {
        cluster: cluster.name.clone(),
        receiving,
        operator: named("operational"),
        storage: named("storage"),
        absent: cluster.absent(),
    }
}

/// A receiving node behind Party-A's opening, an operator and a Storage
/// node, naming its firewall beside it.
fn cluster(names: &Names) -> String {
    let Names {
        cluster,
        receiving,
        operator,
        storage,
        ..
    } = names;
    format!(
        r#"
[service]
name = "xmip"
cluster_name = "{cluster}"

[operate]
listen = "0.0.0.0:7401"
certificate = "tls/node.pem"
key = "tls/node.key"
anchors = "tls/anchors.pem"

[storage]
nodes = ["{storage}:7443"]
listen = "0.0.0.0:7443"
certificate = "tls/node.pem"
key = "tls/node.key"
anchors = "tls/anchors.pem"

[nodes.{receiving}]
roles = "receiving"
capabilities = ["firewall-party-a"]

[nodes.{operator}]
roles = "operational"

[nodes.{storage}]
roles = "storage"

[[xmip_applications]]
name = "Trade"

[[xmip_applications.receive_ports]]
name = "Orders"

[[xmip_applications.receive_locations]]
name = "Orders from Party-A"
receive_port = "Orders"
depth = "light"
requires = ["firewall-party-a"]

[environment]
firewall = "firewall.toml"
"#
    )
}

/// Party-A's sender let into the receiving node; a second sender let into
/// a node elsewhere, so the receiving node's crossing from it is closed.
fn firewall(names: &Names) -> String {
    let Names {
        receiving, absent, ..
    } = names;
    format!(
        r#"
[[openings]]
capability = "firewall-party-a"
direction = "inbound"
from = "EXT1"
to = "{receiving}"
protocol = "file"
path = "orders-from-party-a"

[[openings]]
capability = "firewall-party-b"
direction = "inbound"
from = "EXT2"
to = "{absent}"
protocol = "file"
path = "orders-from-party-b"
"#
    )
}

/// The receiving node's publication: two arrivals let through, and a send
/// to a place no crossing is at, refused once of three.
fn publication(names: &Names) -> String {
    let node = format!("xmip:///{}/node/{}", names.cluster, names.receiving);
    let crossing = |direction: &str, place: &str, (attempts, refused)| observe::Crossing {
        node: node.clone(),
        direction: direction.to_string(),
        protocol: "file".to_string(),
        place: place.to_string(),
        peer: String::new(),
        attempts,
        refused,
        first_unix_nanos: 1,
        last_unix_nanos: 2,
    };
    let mut snapshot = Snapshot::new();
    snapshot.record_crossing(crossing("inbound", "orders-from-party-a", (2, 0)));
    snapshot.record_crossing(crossing("outbound", "invoices-to-party-x", (3, 1)));
    Publication::whole("tests", &node, &snapshot)
        .to_toml()
        .expect("the publication should be written")
}

/// The cluster's file, and its firewall where one is given, written to a
/// folder of `name`: the folder, and the file's path and the folder's.
fn written(name: &str, names: &Names, firewall: Option<&str>) -> (Folder, String, String) {
    let folder = folder(name);
    let cluster = folder.join("cluster.xmip");
    std::fs::write(&cluster, self::cluster(names)).expect("written");
    if let Some(firewall) = firewall {
        std::fs::write(folder.join("firewall.toml"), firewall).expect("written");
    }
    let (path, directory) = (cluster.display().to_string(), folder.display().to_string());
    (folder, path, directory)
}

#[test]
fn the_firewall_beside_the_file_is_read_and_the_publication_s_attempts_set_beside_it() {
    let names = names();
    let (_folder, cluster, directory) = written("firewall", &names, Some(&firewall(&names)));
    let answer = opened(&json!({
        "report": NAME, "configuration": cluster, "node": names.receiving,
        "program": "xmip", "directory": directory, "publication": publication(&names),
    }))
    .expect("opened");
    assert_eq!(
        (&answer["node"], &answer["row"]),
        (&json!(names.receiving), &json!("crossing"))
    );
    let rows: Vec<[String; 3]> = answer["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            ["name", "detail", "state"].map(|key| row[key].as_str().unwrap_or_default().to_string())
        })
        .collect();
    let receiving = names.receiving.as_str();
    let row = |(direction, place, peer): (&str, &str, &str), detail: &str, state: &str| {
        [
            crossing(receiving, direction, "file", place, peer),
            detail.to_string(),
            state.to_string(),
        ]
    };
    assert_eq!(
        rows[..3],
        [
            row(
                ("inbound", "orders-from-party-a", "EXT2"),
                "firewall closed, proxy not declared",
                "blocked by firewall"
            ),
            row(
                ("outbound", "invoices-to-party-x", ""),
                "firewall not declared, proxy not declared",
                "refused"
            ),
            row(
                ("inbound", "orders-from-party-a", "EXT1"),
                "firewall open, proxy not declared",
                "open"
            ),
        ]
    );
    let nodes = [&names.receiving, &names.operator, &names.storage];
    assert!(
        nodes.iter().all(|node| rows
            .iter()
            .any(|row| row[0].starts_with(&format!("{node} ")))),
        "every node's crossings: {rows:?}"
    );
    assert!(
        rows[3..]
            .iter()
            .all(|row| row[1] == "inside the cluster" && row[2] == "open"),
        "{rows:?}"
    );
}

#[test]
fn the_same_node_name_in_another_cluster_cannot_supply_attempts() {
    let names = names();
    let (_folder, cluster, directory) = written("firewall-scope", &names, None);
    let here = format!("xmip:///{}", names.cluster);
    let elsewhere = format!("{here}-other");
    let other = publication(&names).replace(&here, &elsewhere);
    let mut mixed = Publication::read(&other).expect("other publication");
    mixed.node = here;
    for (text, reason) in [
        (other, "expected a publication from"),
        (
            mixed.to_toml().expect("mixed publication"),
            "outside the publication",
        ),
    ] {
        let Err(Unanswered::Refused(refused)) = opened(&json!({
            "report": NAME, "configuration": cluster, "node": names.receiving,
            "program": "xmip", "directory": directory, "publication": text,
        })) else {
            panic!("cross-cluster evidence was accepted");
        };
        assert!(refused.contains(reason), "{refused}");
    }
}

#[test]
fn a_publication_that_does_not_read_refuses_the_open_in_words() {
    let names = names();
    let (_folder, cluster, directory) = written("firewall-unread", &names, Some(&firewall(&names)));
    let Err(Unanswered::Refused(refused)) = opened(&json!({
        "report": NAME, "configuration": cluster, "node": names.receiving,
        "program": "xmip", "directory": directory, "publication": "not = [toml",
    })) else {
        panic!("a publication that does not read is refused");
    };
    assert!(
        refused.contains("the publication given does not read"),
        "{refused}"
    );
}

#[test]
fn a_firewall_named_and_not_there_refuses_the_open_in_words() {
    let names = names();
    let (_folder, cluster, directory) = written("firewall-missing", &names, None);
    let Err(Unanswered::Refused(refused)) = opened(&json!({
        "report": NAME, "configuration": cluster, "node": names.receiving,
        "program": "xmip", "directory": directory,
    })) else {
        panic!("a firewall named and missing is refused");
    };
    assert!(
        refused.starts_with("REFUSED: ") && refused.contains("firewall.toml could not be read"),
        "{refused}"
    );
    // A copy of a cluster's file without its firewall beside it is probed
    // by every other Quest all the same.
    let regulation = opened(&json!({
        "report": "Regulation", "parameter": "GDPR", "node": names.receiving,
        "configuration": cluster, "program": "xmip", "directory": directory,
    }))
    .expect("the Regulation Report opens without the firewall");
    assert_eq!(regulation["report"], json!("Regulation"));
}
