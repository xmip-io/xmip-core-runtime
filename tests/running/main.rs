//! A node running (`xmip_core_runtime::running`), started as a program
//! starts it, over the transports and test Storage node its tests link
//! (`node.rs`, the timing program's too): a Location held to its
//! technology's declaration as the node starts, every transport given its
//! node's location, a clean stop that lets its listener go, what it
//! received moving its published drawing (`drawing.rs`), what the program
//! was not built with refused at start, a library module refused or opened
//! once, and a paused Subscription holding and sending in order on its
//! resume. Which slice a node runs, and that a correctly signed one it
//! cannot start leaves the last one that ran running, is `activated.rs`'s
//! (ADR-0031, amendment 2026-11-12). That a Message's hand-on is in its own
//! share is `own_share.rs`'s (ADR-0018, amendment 2026-11-15), and that a
//! node hands its Locations one sharing, so two naming one device share its
//! port, `sharing.rs`'s (ADR-0064, amendment 2026-11-15). That a node
//! listens when it says it started, and a port that is taken refuses its
//! start, is `listening.rs`'s (the owner, 2026-11-16, *Bind at open*). That
//! a scope an operator paused takes no new work until it is resumed is
//! `paused.rs`'s (ADR-0014, amendment 2026-12-09). How long a node takes to
//! carry a Message is the module's timing program's (`tests/measured`).
#![expect(
    clippy::expect_used,
    reason = "a test's helper: a failed expect is the test failing"
)]
#![expect(clippy::panic, reason = "a test's helper: a panic is the test failing")]

mod activated;
mod drawing;
mod listening;
mod node;
mod own_share;
mod paused;
mod ready;
mod receive_steps;
mod sharing;

use std::assert_matches;
use std::time::{Duration, Instant};

use file::temporary::Folder;
use net::fixture::unheld;
use observe::{Health, HealthRecord};
use tcp::TcpTransport;
use xmip_core_runtime::fixture::started;
#[cfg(feature = "dynamic-loading")]
use xmip_core_runtime::host::HostService;
use xmip_core_runtime::service::StartupPhase;

use node::{count_anew, deliver, first, given, linked, node, node_sending, path_text, written};

#[test]
fn a_location_is_held_to_its_technologys_declaration_as_the_node_starts() {
    let unsound = node(&unheld().to_string(), &unheld().to_string())
        .replace("timeout = \"100ms\"", "timeout = 5\ncolor = \"lime\"");
    let (declared, declared_sound) = (
        Folder::new("runtime-running-declared"),
        Folder::new("runtime-running-declared-sound"),
    );
    let path = written(&declared, &unsound);

    let refused = started(path_text(&path), || linked(&path)).expect_err("refused");

    assert_eq!(refused.phase, StartupPhase::ValidateStartup);
    // Both settings, and that nothing else ran: no slice ever activated here.
    assert_eq!(refused.problems.len(), 3, "{:?}", refused.problems);
    assert!(
        refused
            .to_string()
            .ends_with("no active configuration to run")
    );
    for setting in ["\"timeout\"", "\"color\""] {
        assert!(
            refused
                .problems
                .iter()
                .any(|p| p.contains(setting) && p.contains("xmip-core-transport-tcp")),
            "{setting}: {:?}",
            refused.problems
        );
    }

    // Once a node has loaded tcp, a surface validating in this process
    // holds a tcp Location to the same declaration (xmip_validate_v1).
    let sound = written(
        &declared_sound,
        &node(&unheld().to_string(), &unheld().to_string()),
    );
    started(path_text(&sound), || linked(&sound))
        .expect("the node starts")
        .stop();
    let problems = xmip_core_runtime::start::validate(&unsound);
    assert!(
        problems.iter().any(|p| p.contains("\"color\"")),
        "{problems:?}"
    );
}

#[test]
fn a_bound_location_and_port_each_gate_delivery_on_a_running_node() {
    let folder = Folder::new("runtime-running-contracts");
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    let design = node(&receive, &far_address)
        .replace("depth = \"light\"", "depth = \"context\"")
        .replace(
            "[[xmip_applications.receive_locations]]",
            "[[xmip_applications.receive_locations]]\ncontract = 'regex'\n\
             contract_settings = { reference = 'order:[a-z]+' }",
        )
        .replace(
            "[[xmip_applications.receive_ports]]",
            "[[xmip_applications.receive_ports]]\ncontract = 'xmip-core-contract-regex'\n\
             contract_settings = { reference = '[a-z]+:approved' }",
        );
    let path = written(&folder, &design);
    let running = started(path_text(&path), || {
        let mut built = linked(&path);
        built.contracts = &[&contract_regex::RegexContractFactory];
        built
    })
    .expect("both receive levels open");
    let sender = TcpTransport::loopback();
    deliver(&sender, &receive, b"invoice:approved");
    deliver(&sender, &receive, b"order:pending");
    deliver(&sender, &receive, b"order:approved");
    let arrived = far
        .accept_one(&listener)
        .expect("delivery")
        .taken()
        .expect("content");
    assert_eq!(arrived.bytes, b"order:approved");
    let outcomes = running.stop();
    assert_eq!(outcomes.refused, 2, "{outcomes:?}");
    assert_eq!(outcomes.sent, 1, "{outcomes:?}");
}

#[test]
fn every_transport_is_given_its_nodes_location_as_it_is_built() {
    let folder = Folder::new("runtime-running-given");
    let path = written(&folder, &node(&unheld().to_string(), &unheld().to_string()));
    count_anew();
    let running = started(path_text(&path), || linked(&path)).expect("the node starts");
    let given = given();
    assert_eq!(
        given.len(),
        2,
        "the Receive and the Send Location: {given:?}"
    );
    assert!(
        given.iter().all(|node| *node == running.location()),
        "{given:?}"
    );
    assert_eq!(running.location(), first().1);
    running.stop();
}

#[test]
fn a_node_stops_cleanly_and_lets_its_listener_go() {
    let folder = Folder::new("runtime-running-stops");
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    let path = written(&folder, &node(&receive, &far_address));
    let running = started(path_text(&path), || linked(&path)).expect("the node starts");
    deliver(&TcpTransport::loopback(), &receive, b"before the stop");
    far.accept_one(&listener)
        .expect("it reaches the far end")
        .taken()
        .expect("read whole");

    // A node serves before its start is a member: the start's number is kept
    // and its row written after serving begins (ADR-0056, amendment
    // 2026-11-20), so its membership may still be Working here.
    let fine = |health: &[HealthRecord]| {
        !health.is_empty() && health.iter().all(|record| record.health == Health::Fine)
    };
    let waiting = Instant::now();
    let deadline = waiting + Duration::from_secs(5);
    let mut health = running.snapshot().health(&first().1);
    while !fine(&health) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
        health = running.snapshot().health(&first().1);
    }
    assert!(fine(&health), "{health:?}");
    println!("the membership read Fine after {:?}", waiting.elapsed());

    let stopping = Instant::now();
    let outcomes = running.stop();
    let took = stopping.elapsed();

    assert_eq!(outcomes.sent, 1);
    assert_eq!(
        outcomes.received_bytes, 15,
        "the received payload, without TCP framing"
    );
    // Bounded by the Location's own wait, 100 ms, not by a timeout of
    // the runtime's.
    assert!(took < Duration::from_secs(2), "stopping took {took:?}");
    let address: std::net::SocketAddr = receive.parse().expect("an address");
    assert_matches!(
        std::net::TcpStream::connect_timeout(&address, Duration::from_millis(500)),
        Err(_),
        "the listener is let go"
    );

    // Dropped without a stop, a node stops all the same.
    let again = started(path_text(&path), || linked(&path)).expect("starts again");
    deliver(&TcpTransport::loopback(), &receive, b"after");
    far.accept_one(&listener)
        .expect("it reaches the far end")
        .taken()
        .expect("read whole");
    drop(again);
    assert_matches!(
        std::net::TcpStream::connect_timeout(&address, Duration::from_millis(500)),
        Err(_)
    );
}

#[test]
fn what_the_program_was_not_built_with_refuses_the_node_at_start() {
    let base = node(&unheld().to_string(), &unheld().to_string());
    let cases = [
        (
            base.replacen("address = \"tcp://", "address = \"sftp://", 1),
            "and this node carries no transport for sftp://; it carries tcp, http, https",
        ),
        (
            base.replace("[\"circumstance\"]", "[\"mutual-tls\"]"),
            "accepts 'mutual-tls', and no authenticator this node was built with verifies it",
        ),
        (
            base.replace(
                "address = \"tcp://127",
                "contract = \"xmip-core-contract-json\"\naddress = \"tcp://127",
            ),
            "no linked Contract technology",
        ),
        (
            // The tests' program links no retry guard (ADR-0048, amendment
            // 2026-11-14).
            base.replace(
                "[[xmip_applications.send_ports]]\nname = \"Out\"\n",
                "[[xmip_applications.send_ports]]\nname = \"Out\"\n\
                 retry = { attempts = 2, backoff = \"5s\" }\n",
            ),
            "the Send Port 'Out' states a retry, and this node carries no retry guard",
        ),
    ];

    for (configuration, reason) in cases {
        let folder = Folder::new("runtime-running-unlinked");
        let path = written(&folder, &configuration);
        let refused = started(path_text(&path), || linked(&path)).expect_err("refused");
        assert_eq!(refused.phase, StartupPhase::ValidateStartup);
        assert!(
            refused.problems.iter().any(|p| p.contains(reason)),
            "{reason}: {:?}",
            refused.problems
        );
    }

    // ADR-0066 clause 1: a filter naming what no route technology this
    // node was built with reads is refused now, not at the first Message.
    let unread = Folder::new("runtime-running-unread");
    let directory = written(
        &unread,
        &base.replace("xmip.transport.mechanism", "party:sender"),
    );
    let refused = started(path_text(&directory), || linked(&directory)).expect_err("refused");
    assert_eq!(refused.phase, StartupPhase::ValidateStartup);
    assert!(
        refused.problems[0].contains("no route technology"),
        "{refused}"
    );
}

const LIBRARY_MODULE: &str = "\n[[modules]]\nname = \"test-module\"\nstart = true\n\
    [modules.manifest]\noffline = true\n\
    [modules.manifest.identity]\nname = \"xmip-core-test-module\"\nversion = \"0.1.0\"\n\
    [[modules.manifest.capabilities]]\ncapability = \"contract\"\n\
    execution_host = \"c-abi\"\ntrusted_required = false\n\
    [modules.manifest.entrypoint]\n";

#[cfg(not(feature = "dynamic-loading"))]
#[test]
fn a_library_module_is_refused_where_the_runtime_opens_none() {
    let configuration = format!(
        "{}{LIBRARY_MODULE}library_path = \"xmip_core_test_module.dll\"\n",
        node(&unheld().to_string(), &unheld().to_string())
    );
    let folder = Folder::new("runtime-running-library");
    let path = written(&folder, &configuration);

    let refused = started(path_text(&path), || linked(&path)).expect_err("refused");

    assert_eq!(refused.phase, StartupPhase::LoadModules);
    assert!(refused.problems[0].contains("dynamic-loading"), "{refused}");
}

/// ADR-0057: a Module the configuration starts is opened from its
/// library once, through the C ABI, held while the node runs and let go
/// when it stops. `test/core/module` builds it, or
/// `XMIP_MODULE_LIBRARY` names one.
#[cfg(feature = "dynamic-loading")]
#[test]
fn a_library_module_is_opened_once_and_let_go_at_the_stop() {
    use std::path::PathBuf;

    // Where cargo built `test/core/module` in this build directory, found
    // above the test program (`file::built`, the estate's one rule).
    let library = std::env::var("XMIP_MODULE_LIBRARY").map_or_else(
        |_| {
            let name = if cfg!(windows) {
                "xmip_core_test_module.dll"
            } else if cfg!(target_os = "macos") {
                "libxmip_core_test_module.dylib"
            } else {
                "libxmip_core_test_module.so"
            };
            file::built::found(name).unwrap_or_else(|| PathBuf::from(name))
        },
        PathBuf::from,
    );
    assert!(
        library.try_exists().expect("its folder read"),
        "build the module first: {}",
        library.display()
    );
    let configuration = format!(
        "{}{LIBRARY_MODULE}library_path = '{}'\n",
        node(&unheld().to_string(), &unheld().to_string()),
        library.display()
    );
    let folder = Folder::new("runtime-running-opened");
    let path = written(&folder, &configuration);

    let running = started(path_text(&path), || linked(&path)).expect("the node starts");

    let contract = running
        .capabilities()
        .get("contract")
        .expect("registered once");
    assert_eq!(contract.module, "xmip-core-test-module");
    assert_eq!(
        contract.load,
        xmip_core_runtime::capability_registry::Load::Library(library)
    );
    assert!(running.host_services().iter().all(HostService::in_process));
    running.stop();
}

#[test]
fn a_paused_subscription_holds_at_the_node_and_its_resume_sends_what_it_held_in_order() {
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    // In order: a Send Port naming a set keyed by itself keeps it, one
    // Message at a time (`xmip_core_runtime::sequence`).
    let sequential = "correlation = \"InOrder\"";
    let configured = format!(
        "{}\n[[correlations]]\nname = \"InOrder\"\nkeys = [\"send-port\"]\n",
        node_sending(&receive, &far_address, sequential)
    );
    let folder = Folder::new("runtime-running-paused");
    let path = written(&folder, &configured);
    let running = started(path_text(&path), || linked(&path)).expect("the node starts");
    deliver(&TcpTransport::loopback(), &receive, b"before the pause");
    far.accept_one(&listener)
        .expect("it reaches the far end")
        .taken()
        .expect("read whole");

    let pickup = running.pickup();
    assert_eq!(pickup.node(), first().1);
    let standing = &pickup.standing()[0];
    assert_eq!(standing.name, "onward");
    assert_eq!(standing.application, "Loopback");
    assert!(standing.file.ends_with("node.xmip"));
    assert!(
        standing
            .configuration
            .starts_with("[[xmip_applications.subscriptions]]")
    );
    pickup
        .act("onward", action::Act::Pause, "alice")
        .expect("paused");
    // Each held before the next is sent: TCP's connections arrive in no
    // order of their own (`Arrivals::Unordered`), so the order held is
    // the order the receive cycles finished.
    for n in 1..=3 {
        deliver(
            &TcpTransport::loopback(),
            &receive,
            format!("held {n}").as_bytes(),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while pickup.standing()[0].held < n && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(pickup.standing()[0].held, n, "held, not sent");
    }

    pickup
        .act("onward", action::Act::Resume, "alice")
        .expect("resumed");
    for n in 1..=3 {
        let arrived = far
            .accept_one(&listener)
            .expect("it reaches the far end")
            .taken()
            .expect("read whole");
        assert_eq!(
            arrived.bytes,
            format!("held {n}").as_bytes(),
            "oldest first"
        );
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while pickup.standing()[0].held > 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let outcomes = running.stop();
    assert_eq!((outcomes.held, outcomes.sent), (3, 4), "{outcomes:?}");
}
