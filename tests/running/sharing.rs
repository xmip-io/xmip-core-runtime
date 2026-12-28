//! A node hands every Location it builds what its Locations share, one
//! `transport::Sharing` for the node (ADR-0064, amendment 2026-11-15): two
//! Locations naming one serial device go through its one port. The port is
//! a bench's, handed in through the serial line's `Opens` seam, so no device
//! and no sleep; it opens for one handle at a time, as the operating
//! system's does, so a Location with a sharing of its own was refused it.

use std::cell::RefCell;
use std::sync::Arc;

use net::fixture::unheld;
use serial::SerialTransport;
use serial::bench::Bench;
use transport::{Configured, Transport};
use xcore::settings::{Applies, Given};
use xmip_core_runtime::fixture::started;
use xmip_core_runtime::linked::{LinkedTransport, OnNode, Opened, built_on};

use super::node::{first, linked, node, path_text, written};

thread_local! {
    /// The device every serial Location this test's thread builds is on:
    /// startup runs on the thread that calls it.
    static BENCH: Bench = Bench::default();
    /// Each serial Location built, the sharing its node handed it, and the
    /// start of the node it was built on, and the Location it serves.
    static BUILT: RefCell<Vec<(SerialTransport, usize, u128, String)>> =
        const { RefCell::new(Vec::new()) };
}

/// A serial Location built on the bench's port, given the rest by its node
/// as every Location is, and kept with the sharing and the start it was
/// handed.
fn benched(address: &str, side: Applies, given: &[(String, Given)], on: OnNode<'_>) -> Opened {
    let bench = BENCH.with(Bench::clone);
    let line = SerialTransport::open(address, side, given)?.opened_by(Arc::new(bench));
    let (sharing, start) = (Arc::as_ptr(on.3).cast::<()>().addr(), on.0.start());
    let location = on.7.to_string();
    let line = built_on(line, side, on)?;
    BUILT.with_borrow_mut(|built| built.push((line.clone(), sharing, start, location)));
    Ok(Box::new(line))
}

/// The test node's Application with two Send Ports more, `Meter` and
/// `Display`, both on the serial device `COM9`.
fn on_one_device() -> String {
    let (node_name, _) = first();
    let ports = ["Meter", "Display"].map(|name| {
        format!(
            "[[applications.send_ports]]\nname = \"{name}\"\nnode = \"{node_name}\"\n\
             start = true\naddress = \"serial://COM9\"\n\
             [applications.send_ports.settings]\nbaud = 2400\nlength = 3\n\n"
        )
    });
    let declared = "[[xmip_applications.send_ports]]\nname = \"Meter\"\n\n\
                    [[xmip_applications.send_ports]]\nname = \"Display\"\n\n";
    node(&unheld().to_string(), &unheld().to_string())
        .replacen(
            "\n[[xmip_applications]]\n",
            &format!("\n{}[[xmip_applications]]\n", ports.concat()),
            1,
        )
        .replacen(
            "[[xmip_applications.send_ports]]\n",
            &format!("{declared}[[xmip_applications.send_ports]]\n"),
            1,
        )
}

/// Both serial Send Ports are handed the node's one sharing, so both go
/// through the device's one port, opened once: each writes what it is sent,
/// where a second port on the device would have been refused. Both are
/// built on the node's one start too, and the node started again builds
/// them on another (ADR-0024, amendment 2026-11-22).
#[test]
fn two_locations_naming_one_device_on_a_node_share_its_one_port() {
    let folder = file::temporary::Folder::new("runtime-running-one-port");
    let path = written(&folder, &on_one_device());
    let start = || {
        started(path_text(&path), || {
            let mut linked = linked(&path);
            linked
                .transports
                .push(LinkedTransport::opened_by::<SerialTransport>(benched));
            linked
        })
        .expect("the node starts")
    };
    let running = start();
    let built = BUILT.with(RefCell::take);
    assert_eq!(built.len(), 2, "both serial Send Ports");
    assert_eq!(
        built[0].1, built[1].1,
        "the node's one sharing, handed to both"
    );
    assert_eq!(
        built[0].2, built[1].2,
        "the node's one start, handed to both"
    );
    for ((line, ..), payload) in built.iter().zip([b"one", b"two"]) {
        line.send("COM9", payload)
            .expect("written through the one port");
    }
    let bench = BENCH.with(Bench::clone);
    assert_eq!(bench.written(), b"onetwo");
    assert_eq!(bench.opened(), 1, "one port for both");
    running.stop();
    let first = built[0].2;
    let itself: Vec<String> = built.iter().map(|built| built.3.clone()).collect();
    assert_ne!(itself[0], itself[1], "each its own Location");
    for (location, name) in itself.iter().zip(["Meter", "Display"]) {
        assert!(
            location.ends_with(&format!("/SendLocation/{name}")),
            "{location}"
        );
    }
    drop(built);

    let again = start();
    let rebuilt = BUILT.with(RefCell::take);
    assert_eq!(rebuilt.len(), 2, "both serial Send Ports again");
    assert_eq!(rebuilt[0].2, rebuilt[1].2);
    assert_ne!(rebuilt[0].2, first, "another start");
    let locations = |of: &[(SerialTransport, usize, u128, String)]| {
        of.iter().map(|built| built.3.clone()).collect::<Vec<_>>()
    };
    assert_eq!(locations(&rebuilt), itself, "the same at every start");
    again.stop();
}
