use std::path::Path;
use std::sync::Once;

use audit_file::FileSink;
use file::temporary::Folder;

use abi::operate::audit::AUDIT_READ_ENTRYPOINT;
use report::whole::Whole;
use report::{Data, Finding, Line, Listed, RegulationReport, Report, answer};
use report_expiring::ExpiringReport;
use report_gdpr::Gdpr;
use report_parties::PartiesReport;
use report_throughput::ThroughputReport;
use serde_json::{Value, json};
use xaudit::audit_query::AuditQuery;
use xaudit::audit_store;
use xaudit::program_audit::ProgramAudit;

use super::{PROBED, READ, Unanswered, act, carry, regulate};

mod carried;

/// A folder of the test's own under the system's temporary directory.
pub(super) fn folder(name: &str) -> Folder {
    Folder::new(&format!("runtime-report-{name}"))
}

/// The test cluster's first node, keeping Xmip Storage itself, with a
/// Receive and a Send Location and `tables` after them.
pub(super) fn node_text(tables: &str) -> String {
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

pub(super) fn written(folder: &Path, text: &str) -> String {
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
/// section 25 reads itself, the Regulation Report a Quest probes, one not
/// built yet, and one a Quest probes reading a cluster's file whole.
const CARRIED: [&str; 7] = [
    "Audit",
    report_throughput::NAME,
    report_expiring::NAME,
    report_parties::NAME,
    "Regulation",
    "Firewall",
    WHOLE.name,
];

/// A Report reading a cluster's file whole, as a module carries one: its
/// one row the length of the file it was handed, so a test sees it whole.
const WHOLE: Whole = Whole {
    name: "Whole by a module",
    row: "file",
    detail: "bytes",
    levels: &["the cluster", "its file"],
    titled: |cluster| format!("Cluster {cluster}, read whole"),
    lines: |cluster, _| {
        let read = Finding::evidence("Read whole.", Vec::new());
        Ok(vec![Line::found("file", cluster.len().to_string(), &read)])
    },
};

/// Carry [`CARRIED`], the first time a test asks.
fn carried() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let each: [Box<dyn Report>; 7] = [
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
            Box::new(Listed {
                name: WHOLE.name,
                covers: "What a module reads of a cluster's file whole.",
                data: Data::Quest(Some(&WHOLE)),
            }),
        ];
        for report in each {
            carry(report).expect("each carried once");
        }
        // The runtime names no regulation: GDPR is handed in as whoever
        // composes hands each regulation in (ADR-0072, amendment 2026-12-09).
        regulate(Box::new(Gdpr)).expect("regulated");
    });
}

pub(super) fn opened(arguments: &Value) -> Result<Value, Unanswered> {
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

/// A carried Report reading a cluster's file whole opens on it for any
/// node of it, handed the file itself and probed as a Quest; on a node's
/// own file it is refused, naming the cluster's (ADR-0072, amendment
/// 2026-12-09).
#[test]
fn a_carried_report_reading_a_clusters_file_whole_is_handed_it_and_refuses_a_nodes_own() {
    let cluster = configure::fixture::test_cluster();
    let folder = folder("whole");
    let directory = folder.display().to_string();
    let answer = opened(&json!({
        "report": WHOLE.name, "configuration": cluster.path.display().to_string(),
        "node": cluster.node(1).name, "program": "xmip", "directory": directory,
    }))
    .expect("opened");
    let file = std::fs::read_to_string(&cluster.path).expect("the cluster's file");
    assert_eq!(answer["rows"][0]["detail"], file.len().to_string());
    let title = format!("Cluster {}, read whole", cluster.name);
    assert_eq!(answer["title"], title);
    let own = written(&folder, &node_text(""));
    let Err(Unanswered::Refused(refused)) = opened(&json!({
        "report": WHOLE.name, "configuration": own, "program": "xmip", "directory": directory,
    })) else {
        panic!("a node's own file is refused");
    };
    assert!(refused.contains("cluster.xmip"), "{refused}");
    let audit = audit_store::stated(Some(&*folder)).expect("a file");
    let query = AuditQuery::from_pairs([("action", PROBED)]).expect("a query");
    assert_eq!(audit_store::ask(&audit, &query).expect("read").matched, 1);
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
