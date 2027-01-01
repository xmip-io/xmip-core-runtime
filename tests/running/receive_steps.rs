//! A signed Application design on a running TCP node with real standard units.

use file::temporary::Folder;
use net::fixture::unheld;
use tcp::TcpTransport;
use xmip_core_runtime::fixture::started;

use super::node::{deliver, linked, node, path_text, written};

const STEPS: &str = r#"
[[xmip_applications.preparation_steps]]
name = "Decode"
module = "xmip"
unit = "TransferEncoding"

[[xmip_applications.promotions]]
name = "ReadCustomer"
module = "xmip"
unit = "Promote"
settings = { property = "Customer", language = "xpath", expression = "/Order/Customer" }

[[xmip_applications.transformations]]
name = "ToJson"
module = "xmip"
unit = "Convert"
settings = { from = "xml", to = "json" }

[[xmip_applications.demotions]]
name = "WriteCopy"
module = "xmip"
unit = "Demote"
settings = { property = "Customer", language = "json-pointer", expression = "/Order/Copy" }
"#;

fn application(receive: &str, target: &str) -> String {
    let mut design = node(receive, target)
        .replace(
            "depth = \"light\"",
            r#"depth = "context"
prepare = ["Decode"]
contract = "xml-schema"
promote = "ReadCustomer"
transform = "ToJson""#,
        )
        .replace(
            "[[xmip_applications.receive_ports]]",
            r#"[[xmip_applications.receive_ports]]
contract = "json-schema"
demote = "WriteCopy""#,
        )
        .replace(
            "stream.transport.mechanism == \"circumstance\"",
            "message.Customer == \"A\"",
        );
    design.push_str(STEPS);
    design
}

fn batched(receive: &str, target: &str) -> String {
    let mut design =
        application(receive, target).replace(r#"prepare = ["Decode"]"#, r#"debatch = "Orders""#);
    design.push_str(
        r#"
[[xmip_applications.debatches]]
name = "Orders"
module = "xmip"
unit = "Debatch"
settings = { delimiter = "|", max_records = 8, max_record_bytes = 128 }
"#,
    );
    design
}

#[test]
fn debatch_rejects_a_bad_tail_then_routes_each_valid_child_once() {
    debatch_case("");
    debatch_case("\n[tuning]\ndebatch_persist = true\n");
}

fn debatch_case(tuning: &str) {
    let folder = Folder::new("runtime-debatch");
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let design = batched(&receive, &target) + tuning;
    let path = written(&folder, &design);
    let running = started(path_text(&path), || program(&path)).expect("start");
    let sender = TcpTransport::loopback();
    let order = "<Order><Customer>A</Customer><Copy>X</Copy></Order>";
    deliver(&sender, &receive, format!("{order}|<broken").as_bytes());
    let valid = format!("{order}|{order}");
    deliver(&sender, &receive, valid.as_bytes());
    for _ in 0..2 {
        let data = far
            .accept_one(&listener)
            .expect("routed")
            .taken()
            .expect("bytes");
        assert!(
            std::str::from_utf8(&data.bytes)
                .expect("JSON")
                .contains(r#""Copy":"A""#)
        );
    }
    let outcomes = running.stop();
    assert_eq!(outcomes.refused, 1, "{outcomes:?}");
    assert_eq!(outcomes.received_messages, 2, "{outcomes:?}");
    assert_eq!(outcomes.sent, 2, "{outcomes:?}");
    assert_eq!(outcomes.received_bytes, valid.len() as u64);
}

fn program(path: &std::path::Path) -> xmip_core_runtime::linked::Linked {
    let mut built = linked(path);
    built.contracts = standard_units::validate::FACTORIES;
    built.promotion = Some(&standard_units::paths::PROMOTE_UNIT);
    built.demotion = Some(&standard_units::paths::DEMOTE_UNIT);
    built
}

#[test]
fn a_broken_chain_is_refused_before_listening() {
    let design = application(&unheld().to_string(), &unheld().to_string());
    for (from, to, why) in [
        ("depth = \"context\"", "depth = \"light\"", "needs depth"),
        ("depth = \"context\"", "depth = \"transfer\"", "needs depth"),
        (
            "contract = \"json-schema\"",
            "contract = \"xml-schema\"",
            "expects application/xml",
        ),
        (
            "property = \"Customer\"",
            "property = \"xmip.party\"",
            "cannot overwrite",
        ),
    ] {
        let folder = Folder::new("runtime-receive-steps-invalid");
        let path = written(&folder, &design.replacen(from, to, 1));
        let refused = started(path_text(&path), || program(&path)).expect_err("must refuse");
        assert!(
            refused.problems.iter().any(|e| e.contains(why)),
            "{refused:?}"
        );
    }
}

#[test]
fn a_location_decodes_promotes_and_converts_before_the_port_validates_and_demotes() {
    let folder = Folder::new("runtime-receive-steps");
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let design = application(&receive, &target);
    let path = written(&folder, &design);
    let running = started(path_text(&path), || program(&path)).expect("start");
    let sender = TcpTransport::loopback();
    deliver(&sender, &receive, b"not!base64");
    // <Order><Customer>A</Customer><Copy>X</Copy></Order>
    deliver(
        &sender,
        &receive,
        b"PE9yZGVyPjxDdXN0b21lcj5BPC9DdXN0b21lcj48Q29weT5YPC9Db3B5PjwvT3JkZXI+",
    );
    let received = far.accept_one(&listener);
    let outcomes = running.stop();
    assert_eq!(outcomes.refused, 1, "{outcomes:?}");
    assert_eq!(outcomes.received_bytes, 68, "original Base64 payload only");
    assert_eq!(outcomes.sent, 1, "{outcomes:?}");
    let data = received.expect("routed").taken().expect("read");
    let text = std::str::from_utf8(&data.bytes).expect("JSON");
    assert!(text.contains(r#""Copy":"A""#), "{text}");
}
