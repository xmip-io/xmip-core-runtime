use std::path::Path;
use std::sync::Arc;

use audit_file::FileSink;
use observe::{Count, Counted, Publication};
use report::{AtRest, Installation};
use serde_json::json;
use xaudit::program_audit::ProgramAudit;

use super::{Composed, base_of, configuration};
use crate::plane::local::{Admitting, running_as};
use crate::plane::{Board, Grants, Listener, Published};
use crate::report::Unanswered;
use crate::report::tests::{folder, node_text, opened, written};

#[test]
fn a_clusters_file_is_sliced_for_the_node_named_and_refused_without_one() {
    let cluster = configure::fixture::test_cluster();
    let storing = &cluster.with_role("storage").name;
    let sliced = configuration(&cluster.text, Some(storing)).expect("sliced");
    assert_eq!(&sliced.service.node_name, storing);

    let refused = configuration(&cluster.text, None).expect_err("no node named");
    for node in &cluster.nodes {
        assert!(refused.contains(&node.name), "{refused}");
    }
    let own = configure::parse_toml(&node_text("")).expect("parses");
    let other = &cluster.node(1).name;
    let refused = configuration(&node_text(""), Some(other)).expect_err("another node");
    assert!(
        refused.contains(&own.service.node_name) && refused.contains(other),
        "{refused}"
    );

    let folder = folder("cluster");
    let answer = opened(&json!({
        "report": "Regulation", "parameter": "GDPR", "row": "Encryption at rest",
        "configuration": cluster.path.display().to_string(), "node": storing,
        "program": "xmip", "directory": folder.display().to_string(),
    }))
    .expect("opened");
    assert_eq!(answer["node"], json!(storing));
    assert_eq!(answer["full"]["state"], "evidence", "sealed on its own");
}

#[test]
fn a_supplied_cluster_publication_reads_only_the_requested_nodes_figures() {
    let at = folder("selected-publication");
    let cluster = configure::fixture::test_cluster();
    let counts = [0, 1]
        .into_iter()
        .map(|place| Count {
            scope: format!("{}/ReceiveLocation/in", cluster.node_scope(place)),
            counted: Counted::Streams,
            value: if place == 0 { 4 } else { 99 },
            window_start_unix_nanos: 1,
            window_end_unix_nanos: 1,
            observed_unix_nanos: 1,
        })
        .collect();
    let publication = Publication {
        node: cluster.scope(),
        counts,
        ..Publication::default()
    }
    .to_toml()
    .expect("publication");
    let request = json!({
        "report": "Throughput and latency", "configuration": written(&at, &node_text("")),
        "publication": publication, "program": "xmip", "directory": at.display().to_string(),
    });
    let answer = opened(&request).expect("reads the selected publication without a local node");
    let rows = answer["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "ReceiveLocation/in");
    assert!(rows[0]["detail"].as_str().expect("detail").contains('4'));
    assert!(!rows[0]["detail"].as_str().expect("detail").contains("99"));
}

#[test]
fn each_data_domain_is_kept_as_the_one_storage_decision_says() {
    let server = node_text("[runtime]\nstorage = \"postgresql\"\nconnection = \"host=db-1\"\n");
    let composed = Composed::of(
        configure::parse_toml(&server).expect("parses"),
        Path::new("."),
        None,
    )
    .expect("kept");
    assert_eq!(composed.at_rest("runtime"), AtRest::Server("postgresql"));
    assert_eq!(composed.at_rest("audit"), AtRest::Sealed);

    let listing = node_text("[storage]\nnodes = [\"storage.example:7443\"]\n")
        .replace("roles = \"storage\"", "roles = \"receiving\"");
    let composed = Composed::of(
        configure::parse_toml(&listing).expect("parses"),
        Path::new("."),
        None,
    )
    .expect("kept");
    assert_eq!(composed.at_rest("administration"), AtRest::StorageNodes);

    let neither = node_text("").replace("roles = \"storage\"\n", "");
    let refused = Composed::of(
        configure::parse_toml(&neither).expect("parses"),
        Path::new("."),
        None,
    )
    .err()
    .expect("kept nowhere");
    assert!(refused.contains("[storage] nodes"), "{refused}");
}

/// A Report of what a running node publishes reads it from the node
/// running on this computer, at the local endpoint its configuration
/// names; one not running here is refused in why (ADR-0072, amendment
/// 2026-12-09).
#[test]
fn what_a_running_node_publishes_is_read_at_its_local_endpoint() {
    let folder = folder("published");
    let endpoint = format!("xmip-runtime-report-{}", std::process::id());
    let text = node_text(&format!("[operate]\nlocal = \"{endpoint}\"\n"));
    let opening = json!({
        "report": "Throughput and latency", "configuration": written(&folder, &text),
        "program": "xmip", "directory": folder.display().to_string(),
    });
    match opened(&opening) {
        Err(Unanswered::Refused(said)) => {
            assert!(said.contains("is not running here"), "{said}");
        }
        other => panic!("not refused: {other:?}"),
    }

    let audit = ProgramAudit::new("runtime-report-test", Some(FileSink::new(&*folder)));
    let me = running_as().expect("this process's account");
    let nobody: &[String] = &[];
    let board = Arc::new(Board::default());
    let _listener = Listener::local(
        &endpoint,
        Admitting::default(),
        Arc::clone(&board) as Arc<dyn Published>,
        Grants::listed([std::slice::from_ref(&me), nobody, nobody]),
        &audit,
        Arc::new(xcore::SystemClock),
    )
    .expect("it serves");
    let node = configure::fixture::test_cluster().node_scope(0);
    let taken = Count {
        scope: format!("{node}/ReceiveLocation/in"),
        counted: Counted::Streams,
        value: 4,
        window_start_unix_nanos: 1,
        window_end_unix_nanos: 1,
        observed_unix_nanos: 1,
    };
    board.post(
        Publication {
            node,
            counts: vec![taken],
            ..Publication::default()
        }
        .to_toml()
        .expect("written"),
    );
    let answer = opened(&opening).expect("read");
    assert_eq!(answer["done"], "read");
    assert_eq!(answer["rows"][0]["name"], "ReceiveLocation/in");
    assert_eq!(answer["rows"][0]["detail"], "4 Streams taken");
}

#[test]
fn each_certificate_the_node_presents_is_read_where_its_configuration_names_it() {
    let folder = folder("expiring");
    let node = configure::fixture::test_cluster().node(0).name.clone();
    provision::node::issue_into(
        &folder.join("authority"),
        "test authority",
        &node,
        &[],
        &folder.join("tls"),
        provision::now(),
    )
    .expect("issued");
    let configuration = written(
        &folder,
        &node_text(
            "[operate]\nlisten = \"127.0.0.1:0\"\ncertificate = \"tls/node.pem\"\n\
             key = \"tls/node.key\"\nanchors = \"tls/anchors.pem\"\n",
        ),
    );

    let answer = opened(&json!({
        "report": "Expiring certificates and secrets", "configuration": configuration,
        "row": "operate certificate", "program": "xmip",
        "directory": folder.display().to_string(),
    }))
    .expect("opened");

    let full = &answer["full"];
    assert_eq!(full["state"], "current", "{full}");
    assert_eq!(full["behind"][0]["key"], "operate.certificate");
    assert_eq!(
        full["behind"][0]["value"],
        folder.join("tls/node.pem").display().to_string()
    );
}

#[test]
fn a_clusters_file_reads_its_nodes_paths_in_the_nodes_folder_beside_it() {
    let folder = folder("base");
    let cluster = configure::fixture::test_cluster();
    let node = cluster.node(0).name.clone();
    let text = std::fs::read_to_string(&cluster.path).expect("the test cluster");
    let path = folder.join("cluster.xmip");

    assert_eq!(base_of(&path, &text, &node), folder.to_path_buf());
    std::fs::create_dir_all(folder.join(&node)).expect("made");
    assert_eq!(base_of(&path, &text, &node), folder.join(&node));
    assert_eq!(
        base_of(&folder.join("node.xmip"), &node_text(""), &node),
        folder.to_path_buf(),
        "a node's own file reads its paths beside it"
    );
}
