//! What a Send Port and a Send Location attach, run before their transport
//! sends, and a step whose unit is a module's library, on a running node.

use file::temporary::Folder;
use net::fixture::unheld;
use node::Stage;
use tcp::TcpTransport;
use xmip_core_runtime::fixture::started;

use super::node::{deliver, linked, node_sending, path_text, written};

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
            "xmip.transport.mechanism = 'circumstance'",
            "OrderNumber = '4711'",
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
