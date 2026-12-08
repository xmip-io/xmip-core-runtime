//! The Firewall Report opened over a cluster's file: the firewall the file
//! names read from beside it, and every crossing of the node tried.

use serde_json::json;

use super::{folder, opened};
use crate::report::Unanswered;

/// A receiving node behind Party-A's opening, an operator and a Storage
/// node, naming its firewall beside it.
const CLUSTER: &str = r#"
[service]
name = "xmip"

[operate]
listen = "0.0.0.0:7401"
certificate = "tls/node.pem"
key = "tls/node.key"
anchors = "tls/anchors.pem"

[storage]
nodes = ["DS1:7443"]
listen = "0.0.0.0:7443"
certificate = "tls/node.pem"
key = "tls/node.key"
anchors = "tls/anchors.pem"

[nodes.RX1]
roles = "receiving"
capabilities = ["firewall-party-a"]

[nodes.OP1]
roles = "operational"

[nodes.DS1]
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
"#;

const FIREWALL: &str = r#"
[[openings]]
capability = "firewall-party-a"
direction = "inbound"
from = "EXT1"
to = "RX1"
protocol = "file"
path = "orders-from-party-a"

[[openings]]
capability = "firewall-party-b"
direction = "inbound"
from = "EXT2"
to = "RX2"
protocol = "file"
path = "orders-from-party-b"
"#;

#[test]
fn the_firewall_beside_the_cluster_s_file_is_read_and_each_crossing_tried() {
    let folder = folder("firewall");
    let cluster = folder.join("cluster.xmip");
    std::fs::write(&cluster, CLUSTER).expect("written");
    std::fs::write(folder.join("firewall.toml"), FIREWALL).expect("written");
    let answer = opened(&json!({
        "report": "Firewall", "configuration": cluster.display().to_string(), "node": "RX1",
        "program": "xmip", "directory": folder.display().to_string(),
    }))
    .expect("opened");
    assert_eq!(
        (&answer["node"], &answer["row"]),
        (&json!("RX1"), &json!("crossing"))
    );
    let tried: Vec<(&str, &str)> = answer["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let word = |key: &str| row[key].as_str().unwrap_or_default();
            (word("peer"), word("state"))
        })
        .collect();
    assert_eq!(
        tried,
        [
            ("OP1", "open"),
            ("EXT1", "open"),
            ("EXT2", "refused"),
            ("DS1", "reachable")
        ]
    );
}

#[test]
fn a_firewall_named_and_not_there_refuses_the_open_in_words() {
    let folder = folder("firewall-missing");
    let cluster = folder.join("cluster.xmip");
    std::fs::write(&cluster, CLUSTER).expect("written");
    let Err(Unanswered::Refused(refused)) = opened(&json!({
        "report": "Firewall", "configuration": cluster.display().to_string(), "node": "RX1",
        "program": "xmip", "directory": folder.display().to_string(),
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
        "report": "Regulation", "parameter": "GDPR", "node": "RX1",
        "configuration": cluster.display().to_string(),
        "program": "xmip", "directory": folder.display().to_string(),
    }))
    .expect("the Regulation Report opens without the firewall");
    assert_eq!(regulation["report"], json!("Regulation"));
}
