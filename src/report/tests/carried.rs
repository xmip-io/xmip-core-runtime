use report::{Data, Report};
use report_gdpr::Gdpr;
use serde_json::json;
use xaudit::audit_query::AuditQuery;
use xaudit::audit_store;

use super::super::{PROBED, Unanswered, carry, regulate};
use super::{CARRIED, WHOLE, carried, folder, listing, names, node_text, opened, written};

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

/// The runtime names no regulation: GDPR, handed in as a module hands it,
/// is the Regulation Report's choice, probed in every test of the Report,
/// and a second of its name is refused.
#[test]
fn a_regulation_handed_in_is_a_choice_and_a_second_of_its_name_refused() {
    carried();
    let folder = folder("regulated");
    let directory = folder.display().to_string();
    let list = listing(&json!({ "report": "Regulation", "directory": directory })).expect("listed");
    let choices = &list["reports"][0]["parameter"]["choices"];
    assert_eq!(choices[0], "GDPR", "{choices}");
    let refused = regulate(Box::new(Gdpr)).expect_err("held already");
    assert!(refused.contains("'GDPR'"), "{refused}");
}
