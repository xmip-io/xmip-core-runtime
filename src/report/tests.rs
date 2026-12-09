use std::path::Path;
use std::sync::Arc;

use audit_file::FileSink;
use file::temporary::Folder;
use observe::{Count, Counted, Publication};
use std::sync::Once;

use abi::operate::audit::AUDIT_READ_ENTRYPOINT;
use report::{AtRest, Data, Installation, Listed, RegulationReport, Report, answer};
use report_expiring::ExpiringReport;
use report_parties::PartiesReport;
use report_throughput::ThroughputReport;
use serde_json::{Value, json};
use xaudit::audit_query::AuditQuery;
use xaudit::audit_store;
use xaudit::program_audit::ProgramAudit;

use super::{Composed, PROBED, READ, Unanswered, act, base_of, carry, configuration};
use crate::plane::local::{Admitting, running_as};
use crate::plane::{Board, Grants, Listener, Published};

/// A folder of the test's own under the system's temporary directory.
fn folder(name: &str) -> Folder {
    Folder::new(&format!("runtime-report-{name}"))
}

/// The test cluster's first node, keeping Xmip Storage itself, with a
/// Receive and a Send Location and `tables` after them.
fn node_text(tables: &str) -> String {
    let cluster = configure::fixture::test_cluster();
    let node = &cluster.node(0).name;
    format!(
        "roles = \"storage\"\n[service]\nname = \"xmip-{node}\"\ncluster_name = \"{}\"\n\
         node_name = \"{node}\"\n\
         [[receive_locations]]\nname = \"in\"\naddress = \"https://h/in\"\n\
         [[send_locations]]\nname = \"out\"\naddress = \"sftp://h/out\"\n{tables}",
        cluster.name
    )
}

fn written(folder: &Path, text: &str) -> String {
    let path = folder.join("node.xmip");
    std::fs::write(&path, text).expect("written");
    path.display().to_string()
}

/// The audit a probe is recorded in, as a program makes it: the file sink.
fn audited(program: &str, directory: Option<&Path>) -> ProgramAudit {
    ProgramAudit::new(program, FileSink::stated(directory))
}

/// What these tests carry before they list or open, once and in this
/// order, as whatever composes Xmip's own carries it
/// (`operate::reports::carried`): one a reader of its own presents, three
/// section 25 reads itself, the Regulation Report a Quest probes, and one
/// not built yet.
const CARRIED: [&str; 6] = [
    "Audit",
    report_throughput::NAME,
    report_expiring::NAME,
    report_parties::NAME,
    "Regulation",
    "Firewall",
];

/// Carry [`CARRIED`], the first time a test asks.
fn carried() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let each: [Box<dyn Report>; 6] = [
            Box::new(Listed {
                name: CARRIED[0],
                covers: "What every Xmip program recorded.",
                data: Data::Existing(Some(AUDIT_READ_ENTRYPOINT)),
            }),
            Box::new(Listed {
                name: report_throughput::NAME,
                covers: report_throughput::COVERS,
                data: Data::Read(&ThroughputReport),
            }),
            Box::new(Listed {
                name: report_expiring::NAME,
                covers: report_expiring::COVERS,
                data: Data::Read(&ExpiringReport),
            }),
            Box::new(Listed {
                name: report_parties::NAME,
                covers: report_parties::COVERS,
                data: Data::Read(&PartiesReport),
            }),
            Box::new(RegulationReport::default()),
            Box::new(Listed {
                name: CARRIED[5],
                covers: "Every port and path a node opens or reaches.",
                data: Data::Quest(None),
            }),
        ];
        for report in each {
            carry(report).expect("each carried once");
        }
    });
}

fn opened(arguments: &Value) -> Result<Value, Unanswered> {
    carried();
    act("open", &arguments.to_string(), usize::MAX, &audited)
        .map(|answer| serde_json::from_str(&answer).expect("JSON"))
}

fn listing(arguments: &Value) -> Result<Value, Unanswered> {
    carried();
    act("list", &arguments.to_string(), usize::MAX, &audited)
        .map(|answer| serde_json::from_str(&answer).expect("JSON"))
}

fn names(list: &Value) -> Vec<&str> {
    list["reports"]
        .as_array()
        .expect("reports")
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect()
}

#[test]
fn a_nodes_own_configuration_is_probed_every_location_undeclared_and_so_a_gap() {
    let folder = folder("node");
    let configuration = written(&folder, &node_text(""));
    let answer = opened(&json!({
        "report": "Regulation", "parameter": "GDPR", "row": "Encryption in transit",
        "configuration": configuration, "program": "xmip",
        "directory": folder.display().to_string(),
    }))
    .expect("opened");
    let cluster = configure::fixture::test_cluster();
    assert_eq!(answer["node"], json!(cluster.node(0).name));
    assert_eq!(answer["done"], "probed");
    let requirement = &answer["full"];
    assert_eq!(requirement["state"], "gap");
    assert_eq!(requirement["behind"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        requirement["actions"]
            .as_array()
            .expect("actions")
            .iter()
            .map(|action| action["kind"].clone())
            .collect::<Vec<_>>(),
        [json!("outside")],
        "no Location is plain, both are undeclared, checked outside Xmip"
    );
}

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
fn each_data_domain_is_kept_as_the_one_storage_decision_says() {
    let server = node_text("[runtime]\nstorage = \"postgresql\"\nconnection = \"host=db-1\"\n");
    let composed = Composed::of(
        configure::parse_toml(&server).expect("parses"),
        Path::new("."),
    )
    .expect("kept");
    assert_eq!(composed.at_rest("runtime"), AtRest::Server("postgresql"));
    assert_eq!(composed.at_rest("audit"), AtRest::Sealed);

    let listing = node_text("[storage]\nnodes = [\"storage.example:7443\"]\n")
        .replace("roles = \"storage\"", "roles = \"receiving\"");
    let composed = Composed::of(
        configure::parse_toml(&listing).expect("parses"),
        Path::new("."),
    )
    .expect("kept");
    assert_eq!(composed.at_rest("administration"), AtRest::StorageNodes);

    let neither = node_text("").replace("roles = \"storage\"\n", "");
    let refused = Composed::of(
        configure::parse_toml(&neither).expect("parses"),
        Path::new("."),
    )
    .err()
    .expect("kept nowhere");
    assert!(refused.contains("[storage] nodes"), "{refused}");
}

#[test]
fn one_probe_is_one_audit_record_and_the_list_expects_what_it_took() {
    let folder = folder("probed");
    let directory = folder.display().to_string();
    let configuration = written(&folder, &node_text(""));
    let answer = opened(&json!({
        "report": "Regulation", "parameter": "GDPR", "configuration": configuration,
        "program": "xmip", "directory": directory,
    }))
    .expect("opened");

    let file = audit_store::stated(Some(&*folder)).expect("a file");
    let query = AuditQuery::from_pairs([("action", PROBED)]).expect("a query");
    let page = audit_store::ask(&file, &query).expect("read");
    assert_eq!(page.matched, 1);
    let record = &page.records[0];
    assert_eq!(record.properties["report"], "Regulation");
    assert_eq!(record.properties["parameter"], "GDPR");
    assert_eq!(record.properties["took_ms"], answer["took_ms"].to_string());
    assert_eq!(
        record.message.as_deref(),
        Some(
            format!(
                "The Regulation Report's Quest probed node {} for GDPR in {} ms and changed \
                 nothing.",
                answer["node"].as_str().expect("a node"),
                answer["took_ms"]
            )
            .as_str()
        ),
        "the Quest probes, the Report presents"
    );

    let list = listing(&json!({ "directory": directory })).expect("listed");
    let regulation = list["reports"]
        .as_array()
        .expect("reports")
        .iter()
        .find(|entry| entry["name"] == "Regulation")
        .expect("listed");
    assert_eq!(regulation["took_ms"], answer["took_ms"]);
    assert_eq!(regulation["probed_at"], json!(record.at));
}

#[test]
fn a_report_section_25_reads_is_audited_as_read_and_carries_no_time_to_expect() {
    let folder = folder("read");
    let directory = folder.display().to_string();
    let configuration = written(&folder, &node_text(""));
    let answer = opened(&json!({
        "report": "Parties", "configuration": configuration, "program": "xmip",
        "directory": directory,
    }))
    .expect("opened");

    assert_eq!(answer["done"], "read");
    assert_eq!(answer["row"], "party");
    assert_eq!(answer["rows"], json!([]));
    let file = audit_store::stated(Some(&*folder)).expect("a file");
    let query = AuditQuery::from_pairs([("action", READ)]).expect("a query");
    let page = audit_store::ask(&file, &query).expect("read");
    assert_eq!(page.matched, 1);
    assert_eq!(
        page.records[0].message.as_deref(),
        Some(
            format!(
                "The Parties Report read node {} in {} ms and changed nothing.",
                answer["node"].as_str().expect("a node"),
                answer["took_ms"]
            )
            .as_str()
        )
    );
    let list = listing(&json!({ "directory": directory })).expect("listed");
    let parties = list["reports"]
        .as_array()
        .expect("reports")
        .iter()
        .find(|entry| entry["name"] == "Parties")
        .expect("listed");
    assert_eq!(parties["available"], true);
    assert_eq!(parties["row"], "party");
    assert!(parties.get("took_ms").is_none(), "{parties}");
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
    let none: &[String] = &[];
    let board = Arc::new(Board::default());
    let _listener = Listener::local(
        &endpoint,
        Admitting::default(),
        Arc::clone(&board) as Arc<dyn Published>,
        Grants::listed([std::slice::from_ref(&me), none, none]),
        &audit,
        Arc::new(xcore::SystemClock),
    )
    .expect("it serves");
    let node = configure::fixture::test_cluster().node_scope(0);
    let taken = Count {
        scope: format!("{node}/receive/in"),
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
        .to_toml(),
    );
    let answer = opened(&opening).expect("read");
    assert_eq!(answer["done"], "read");
    assert_eq!(answer["rows"][0]["name"], "receive/in");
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

#[test]
fn a_report_that_cannot_be_opened_is_refused_before_its_configuration_is_read() {
    let folder = folder("before");
    let directory = folder.display().to_string();
    let missing = folder.join("nowhere.xmip").display().to_string();
    let cluster = configure::fixture::test_cluster()
        .path
        .display()
        .to_string();
    for (report, configuration, said) in [
        ("Audit", &missing, "xmip_audit_read_v1"),
        (
            "Firewall",
            &cluster,
            "the Firewall Report is not yet available",
        ),
        ("Nowhere", &missing, "no Report is named 'Nowhere'"),
    ] {
        let Err(Unanswered::Refused(refused)) = opened(&json!({
            "report": report, "configuration": configuration, "program": "xmip",
            "directory": directory,
        })) else {
            panic!("{report} is refused, never a file failing or a node asked for");
        };
        assert!(
            refused.starts_with("REFUSED: ") && refused.contains(said),
            "{refused}"
        );
    }
}

#[test]
fn a_table_naming_no_technology_is_refused_and_never_probed_as_evidence() {
    let folder = folder("misnamed");
    let configuration = written(
        &folder,
        &node_text("[runtime]\nstorage = \"postgres\"\nconnection = \"host=db-1 dbname=x\"\n"),
    );
    let Err(Unanswered::Refused(refused)) = opened(&json!({
        "report": "Regulation", "parameter": "GDPR", "row": "Encryption at rest",
        "configuration": configuration, "program": "xmip",
        "directory": folder.display().to_string(),
    })) else {
        panic!("a misnamed storage is refused");
    };
    assert!(
        refused.contains("[runtime] storage: 'postgres' is none Xmip Storage keeps"),
        "{refused}"
    );
}

#[test]
fn an_audit_that_cannot_be_read_leaves_every_report_listed_and_says_why() {
    let folder = folder("unreadable");
    let file = audit_store::stated(Some(&*folder)).expect("a file");
    // A folder where the audit file is: there, and not readable as one.
    std::fs::create_dir_all(&file).expect("a folder in its place");
    let list = listing(&json!({ "directory": folder.display().to_string() })).expect("listed");
    drop(folder);
    // Those carried first, in order; a test carrying one of its own may add
    // it after.
    assert_eq!(names(&list)[..CARRIED.len()], CARRIED[..]);
    let unread = list["unread"].as_str().expect("said why");
    assert!(unread.starts_with("FAILED: "), "{unread}");
    let at = CARRIED.iter().position(|name| *name == "Regulation");
    let regulation = &list["reports"][at.expect("listed")];
    assert_eq!(regulation["expect"], answer::UNREAD);
    assert!(regulation.get("took_ms").is_none());
}

#[test]
fn one_report_is_listed_by_name_and_a_name_that_is_none_refused() {
    let folder = folder("one");
    let directory = folder.display().to_string();
    let one = listing(&json!({ "report": "Regulation", "directory": directory })).expect("one");
    assert_eq!(names(&one), ["Regulation"]);
    let Err(Unanswered::Refused(refused)) =
        listing(&json!({ "report": "Nowhere", "directory": directory }))
    else {
        panic!("a name that is none is refused");
    };
    assert!(
        refused.starts_with("REFUSED: no Report is named 'Nowhere'; there are: Audit"),
        "{refused}"
    );
}

#[test]
fn what_cannot_be_opened_is_refused_and_nothing_is_audited() {
    let folder = folder("refused");
    let directory = folder.display().to_string();
    let configuration = written(&folder, &node_text(""));
    for (arguments, said) in [
        (
            json!({ "report": "Audit", "configuration": configuration, "program": "xmip",
                 "directory": directory }),
            "xmip_audit_read_v1",
        ),
        (
            json!({ "report": "Regulation", "parameter": "GDPR", "configuration": configuration,
                 "program": "", "directory": directory }),
            "no program",
        ),
        (
            json!({ "report": "Regulation", "configuration": configuration }),
            "do not read",
        ),
    ] {
        let Err(Unanswered::Refused(refused)) = opened(&arguments) else {
            panic!("{arguments} is refused");
        };
        assert!(
            refused.starts_with("REFUSED: ") && refused.contains(said),
            "{refused}"
        );
    }
    assert!(audit_store::stated(Some(&*folder)).is_none_or(|file| !file.exists()));
}

/// A Report a module carries.
struct Carried;

impl Report for Carried {
    fn name(&self) -> &'static str {
        "Carried by a module"
    }

    fn covers(&self) -> &'static str {
        "What a module reports."
    }

    fn data(&self) -> Data<'_> {
        Data::Quest(None)
    }
}

#[test]
fn a_carried_report_is_listed_after_those_carried_before_and_a_second_of_its_name_refused() {
    carried();
    carry(Box::new(Carried)).expect("carried");
    let folder = folder("carried");
    let list = listing(&json!({ "directory": folder.display().to_string() })).expect("listed");
    drop(folder);
    let names = names(&list);
    assert_eq!(names.last(), Some(&"Carried by a module"), "{names:?}");
    assert_eq!(
        names[..names.len() - 1],
        CARRIED[..],
        "those carried before it first, in order"
    );
    let refused = carry(Box::new(Carried)).expect_err("held already");
    assert!(refused.contains("'Carried by a module'"), "{refused}");
}
