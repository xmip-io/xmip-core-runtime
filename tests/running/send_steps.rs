//! What a Send Port and a Send Location attach, run before their transport
//! sends, and a step whose unit is a module's library, on a running node.

use std::sync::Arc;

use file::temporary::Folder;
use journey::{Prepared, XmipJourney, XmipJourneyEntry};
use net::fixture::unheld;
use node::Stage;
use persist::storage::{Ask, Query, Span, XmipStorage};
use tcp::TcpTransport;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::started;

use super::node::{deliver, linked, linked_with, node_sending, path_text, test_storage, written};

/// The node's own lists, which a Location's binding attaches of.
const NODES: &str = r#"
[[preparation_steps]]
name = "Coded"
module = "xmip"
unit = "TransferEncoding"
"#;

/// The Application's, which its Ports attach of.
const APPLICATIONS: &str = r#"
[[xmip_applications.transformations]]
name = "ToJson"
module = "xmip"
unit = "Convert"
settings = { from = "xml", to = "json" }
"#;

fn design(receive: &str, far: &str) -> String {
    let bound = |address: &str| format!("address = \"tcp://{address}\"\n");
    let mut design = node_sending(receive, far, "transform = \"ToJson\"")
        .replace("depth = \"light\"", "depth = \"context\"")
        .replace(
            &bound(receive),
            &format!("{}prepare = [\"Coded\"]\n", bound(receive)),
        )
        .replace(
            &bound(far),
            &format!("{}prepare = [\"Coded\"]\n", bound(far)),
        );
    design.push_str(APPLICATIONS);
    design.push_str(NODES);
    design
}

fn coded(stage: Stage, bytes: &[u8]) -> Vec<u8> {
    let unit = prepare::unit("TransferEncoding").expect("Xmip's own");
    let unit = unit.open(stage, &[]).expect("opens");
    let mut out = Vec::new();
    unit.prepare(&mut &*bytes, &mut out).expect("codes");
    out
}

#[test]
fn a_bound_location_decodes_and_a_send_port_transforms_what_its_location_encodes() {
    let folder = Folder::new("runtime-send-steps");
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let path = written(&folder, &design(&receive, &target));
    let running = started(path_text(&path), || linked(&path)).expect("start");
    let sender = TcpTransport::loopback();
    let order = coded(Stage::Send, b"<Order><Customer>A</Customer></Order>");
    deliver(&sender, &receive, &order);
    let data = far.accept_one(&listener).expect("sent").taken();
    // It is decoded at the door, so what no step can read fails on its way
    // out, for good: nothing reaches the far end.
    deliver(&sender, &receive, &coded(Stage::Send, b"<broken"));
    let outcomes = running.stop();
    let sent = coded(Stage::Receive, &data.expect("read").bytes);
    let sent = std::str::from_utf8(&sent).expect("JSON");
    assert!(sent.contains(r#""Customer":"A""#), "{sent}");
    assert_eq!(outcomes.sent, 1, "{outcomes:?}");
    assert_eq!(outcomes.refused, 0, "{outcomes:?}");
}

/// The Xmip Journey of one Message carried by a node of `design`, and the
/// entry of its send, as Xmip Storage keeps them, and the bytes the far end
/// took.
fn evidence(
    name: &str,
    design: impl Fn(&str, &str) -> String,
) -> (XmipJourney, XmipJourneyEntry, Vec<u8>) {
    let folder = Folder::new(name);
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let path = written(&folder, &design(&receive, &target));
    let storage: Arc<dyn XmipStorage> = Arc::new(test_storage(&folder.join("kept")));
    let start = || linked_with(Arc::clone(&storage));
    let running = started(path_text(&path), start).expect("start");
    let order = coded(Stage::Send, b"<Order><Customer>A</Customer></Order>");
    deliver(&TcpTransport::loopback(), &receive, &order);
    let arrived = far.accept_one(&listener).expect("sent").taken();
    let took = arrived.expect("read").bytes;
    assert_eq!(running.stop().sent, 1);
    let sent = Query {
        ask: Ask::MessagesInState {
            state: "Completed".to_string(),
            updated: Span::ALL,
        },
        most: 2,
        newest_first: false,
    };
    let found = storage.query(&sent).expect("asked");
    let [id] = found[..] else {
        panic!("one Xmip Journey, not {found:?}");
    };
    let id = XmipJourneyId::new(id);
    let journey = storage.read_journey(id).expect("read").expect("kept");
    let entries = (1..).map_while(|number| storage.read_journey_entry(id, number).expect("read"));
    let sent = entries.last().expect("an entry of its send");
    (
        XmipJourney::from_record(&journey.body).expect("a Xmip Journey"),
        XmipJourneyEntry::from_record(&sent.body).expect("an entry"),
        took,
    )
}

/// The entry has the length and the digest of what the far end took (the
/// owner, 2026-12-31).
fn proves(left: Prepared, took: &[u8]) {
    assert_eq!(left.length, took.len() as u64);
    assert_eq!(left.digest, codec::digest::sha256(took));
}

/// The owner, 2026-10-09: the Xmip Message is the same before and after a
/// Preparation, and its Xmip Stream is another.
#[test]
fn a_preparation_is_told_as_another_stream_of_the_same_message() {
    let (journey, sent, took) = evidence("runtime-prepared", |receive, far| {
        design(receive, far).replace("transform = \"ToJson\"", "")
    });
    let [left] = sent.prepared[..] else {
        panic!("one far end, not {:?}", sent.prepared);
    };
    assert_eq!(left.message, journey.created_over().message_id);
    assert_eq!(left.taken, journey.created_over().stream_id);
    assert_ne!(left.made, left.taken);
    proves(left, &took);
}

#[test]
fn a_transformation_at_a_send_port_is_told_as_another_message() {
    let (journey, sent, took) = evidence("runtime-transformed", design);
    let [left] = sent.prepared[..] else {
        panic!("one far end, not {:?}", sent.prepared);
    };
    assert_ne!(left.message, journey.created_over().message_id);
    assert_eq!(left.taken, journey.created_over().stream_id);
    assert_eq!(
        sent.message,
        journey.created_over(),
        "it stands where it stood"
    );
    proves(left, &took);
}

#[test]
fn a_send_step_that_does_not_open_is_refused_before_listening() {
    let sound = design(&unheld().to_string(), &unheld().to_string());
    for (from, to, why) in [
        (
            "transform = \"ToJson\"",
            "transform = \"ToJson\"\nallow_large_message = true",
            "Send Port 'Out' needs streaming steps",
        ),
        ("unit = \"Convert\"", "unit = \"Stylesheet\"", "'ToJson'"),
    ] {
        let folder = Folder::new("runtime-send-steps-invalid");
        let path = written(&folder, &sound.replacen(from, to, 1));
        let refused = started(path_text(&path), || linked(&path)).expect_err("must refuse");
        assert!(
            refused.problems.iter().any(|told| told.contains(why)),
            "{refused:?}"
        );
    }
}

/// The library of `examples/order_number.rs`, which cargo test builds,
/// named by its path.
#[cfg(feature = "dynamic-loading")]
#[test]
fn a_promote_unit_a_modules_library_holds_is_called_and_routed_on() {
    let name = abi::boundaries::library_file_name("order_number");
    let library = file::built::found(std::path::Path::new("examples").join(&name))
        .unwrap_or_else(|| panic!("cargo test builds the example {name}"));
    let folder = Folder::new("runtime-loaded-step");
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let design = node_sending(&receive, &target, "")
        .replace(
            "depth = \"light\"",
            "depth = \"context\"\npromote = \"Numbered\"",
        )
        .replace(
            "stream.transport.mechanism == \"circumstance\"",
            "message.OrderNumber == \"4711\"",
        );
    let design = format!(
        r#"{design}
[[xmip_applications.promotions]]
name = "Numbered"
module = "orders"
unit = "OrderNumber"

[[modules]]
name = "orders"
start = true
[modules.manifest]
offline = true
[modules.manifest.identity]
name = "orders"
version = "0.1.0"
[[modules.manifest.capabilities]]
capability = "promote"
execution_host = "c-abi"
trusted_required = false
[modules.manifest.entrypoint]
library_path = '{}'
[[modules.manifest.units]]
name = "OrderNumber"
capability = "promote"
stages = ["receive"]
offline = true
[[modules.manifest.units.settings]]
name = "property"
kind = "text"
presence = "default"
default = "OrderNumber"
meaning = "The property it promotes into."
"#,
        library.display()
    );
    let path = written(&folder, &design);
    let running = started(path_text(&path), || linked(&path)).expect("start");
    let sender = TcpTransport::loopback();
    deliver(&sender, &receive, b"no number");
    deliver(&sender, &receive, b"PO|4711|");
    let data = far.accept_one(&listener).expect("routed on it").taken();
    let outcomes = running.stop();
    assert_eq!(data.expect("read").bytes, b"PO|4711|");
    assert_eq!(outcomes.refused, 1, "{outcomes:?}");
    assert_eq!(outcomes.sent, 1, "{outcomes:?}");
}
