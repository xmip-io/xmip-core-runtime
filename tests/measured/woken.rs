//! A Message another node published, sent by the node that sends its Send
//! Port, over the wire, against the millisecond rule (open problem 46;
//! ADR-0018 and ADR-0028, amendments 2026-11-12): one Storage node, its
//! encrypted Ledger in memory and again on `RocksDB`, over mutual TLS on
//! loopback, and each node reaching it as a node without the Storage role
//! does (`persist::storage::StorageClient`). From a node's carry of a
//! Message to the far end taking it from the node that sends its Send Port,
//! woken by the wait on its queue — its scan an hour — beside the same
//! carried by the sending node itself, over the same wire, the two in turn;
//! each call either node made of Xmip Storage timed
//! (`fixture::Failing::taken`) and said. Until 2026-11-12 the case ran in
//! process, where the calls a delivery across nodes adds cost next to
//! nothing.
//!
//! In memory, the delivery across nodes must be within a millisecond of the
//! delivery on one node, beside it in the same rounds, the fastest of five
//! of each (`xcore::latency::spread`); until 2026-11-15 the medians, which
//! a busy moment moves. On disk report both times separately (ADR-0018,
//! amendment 2026-12-20). The calls the sending node makes only
//! because another node published it — the claim, and the Message's place,
//! its Journey and its Message read again under the claim, one request —
//! mostly overlap
//! the publishing node's sync, since the wait is answered once the
//! Publication is readable, before it is durable; each is said beside the
//! delivery. What is due in its queue comes with the wait's answer, so the
//! sending node reads none of it after a wake (2026-11-12; until then a
//! round trip of 0.14 ms), which it holds.

use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use persist::storage::{StorageClient, StorageServer, XmipStorage, client};
use xcore::latency::spread;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::{Authority, Failing, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{Runtime, carry};
use xmip_core_runtime::pickup::Pickup;
use xmip_core_runtime::receiving::ReceiveGate;

use super::node::test_storage;
use super::receive_cycle::{Sender, on_node, on_runtime};
use super::sending::{dispatching, onward, order, out, sender, until};
use super::{printed, say};

/// How many Messages each way.
const ROUNDS: usize = 201;

/// An hour: no scan comes while the test runs.
const HOUR: Duration = Duration::from_hours(1);

/// The Storage calls the sending node makes only for what another node
/// published: the claim, and its place, Journey and Message read under it
/// as one request (2026-11-12; until then three, and its Stream's record a
/// fourth).
const ACROSS: [Operation; 2] = [Operation::Claim, Operation::ReadClaimed];

/// The node sending `Out`, its scan an hour, to a far end noting when it
/// took each Message.
fn sending() -> (Sender, Arc<Mutex<Vec<Instant>>>) {
    let took = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&took);
    let (far, _) = FarEnd::answering(Box::new(move |_| {
        noted.locked().push(Instant::now());
        Ok(())
    }));
    let node = configure::fixture::test_cluster().node_scope(1);
    let mut sending = sender(node, far, out(|_| {}));
    sending.tuning.send_scan = HOUR;
    (sending, took)
}

/// One node's receive path: what a Message is carried on.
type Path<'a, 'r> = (&'a Runtime<'r>, &'a Pickup, &'a ReceiveGate);

/// [`ROUNDS`] Messages carried on `own`, the node that sends `Out`, and as
/// many on `other`, one after another in turn, each once the far end took
/// the one before, so whatever the machine does meanwhile falls on both
/// alike: from each carry to the far end taking it, on `own` and on
/// `other`, the fastest of five of each (`xcore::latency::spread`).
fn carried(own: Path<'_, '_>, other: Path<'_, '_>, took: &Mutex<Vec<Instant>>) -> [Duration; 2] {
    let mut taken = [Vec::new(), Vec::new()];
    for number in 0..ROUNDS * 2 {
        let (runtime, pickup, gate) = if number % 2 == 0 { own } else { other };
        let began = Instant::now();
        carry(
            runtime,
            pickup,
            gate,
            order(u32::try_from(number).expect("a number")),
        );
        until(|| took.locked().len() > number, "taken");
        taken[number % 2].push(took.locked()[number] - began);
    }
    let [alone, across] = taken;
    let said = "from a carry to the far end taking it over the wire";
    [
        spread(
            &format!("{said}, published by the node that sends its Send Port"),
            alone,
        ),
        spread(&format!("{said}, published by another node"), across),
    ]
    .map(|taken| taken.fastest_of_five)
}

/// Each `operation` `storage` answered since last asked, printed under
/// `whose`, as `xcore::latency` spreads it: said beside the delivery and
/// held by nothing.
fn said(storage: &Failing, whose: &str, operations: &[Operation]) {
    for &operation in operations {
        let taken = storage.taken(operation);
        if taken.is_empty() {
            say(&format!("{whose} {operation:?}: never asked"));
        } else {
            printed(&format!("{whose} {operation:?}"), taken);
        }
    }
}

/// A node's Xmip Storage: the Storage node served at `at`, reached over
/// the wire with `authority`'s certificate, each call timed.
fn reaching(at: &str, authority: &Authority) -> Arc<Failing> {
    let identity = authority.identity("node");
    let reached = StorageClient::new(
        &[at.to_string()],
        &identity,
        client::TIMEOUT,
        client::PASS_OVER,
    )
    .expect("a client");
    Failing::over(Arc::new(reached))
}

#[test]
fn a_message_another_node_published_is_sent_over_the_wire_within_a_millisecond_of_its_own() {
    let [alone, across] = measure(super::sending::memory());
    let beyond = across.saturating_sub(alone);
    assert!(
        beyond < Duration::from_millis(1),
        "another node's Publication sent {beyond:?} later than its own {alone:?}, the fastest \
         of five each"
    );
}

#[test]
fn a_wake_on_disk_carries_the_due_work_and_reports_both_delivery_times() {
    let place = file::temporary::Folder::new("runtime-measured-woken");
    let [alone, across] = measure(Arc::new(test_storage(&place)));
    say(&format!(
        "on disk, same node {alone:?}, across nodes {across:?}"
    ));
}

/// Time the same two publishers through one Storage server on either backend.
fn measure(behind: Arc<dyn XmipStorage>) -> [Duration; 2] {
    let authority = Authority::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
    let nodes = ["storage".to_string(), "node".to_string()];
    let presented = authority.identity("storage");
    let server = StorageServer::start(behind, listener, &presented, &nodes).expect("served");
    let at = server.address().to_string();
    let (sends, publishes) = (reaching(&at, &authority), reaching(&at, &authority));
    let (sends_storage, publishes_storage): (Arc<dyn XmipStorage>, Arc<dyn XmipStorage>) = (
        Arc::<Failing>::clone(&sends),
        Arc::<Failing>::clone(&publishes),
    );

    let (sending, took) = sending();
    let due = Arc::new(Mutex::new(0));
    let read_due = Arc::clone(&due);
    let sends_counted = Arc::clone(&sends);
    let [alone, across] = on_node(
        &sends_storage,
        (CHUNK, &onward()),
        sending,
        |node, pickup, gate| {
            dispatching(node, |_| {
                until(|| node.send.scans() == 1, "the first scan made");
                let before = sends_counted.asked_times(Operation::ReadDue);
                let carried = on_runtime(&publishes_storage, CHUNK, |publisher, by, at| {
                    carried((node, pickup, gate), (publisher, by, at), &took)
                });
                *read_due.locked() = sends_counted.asked_times(Operation::ReadDue) - before;
                carried
            })
            .0
        },
    );
    assert_eq!(
        *due.locked(),
        0,
        "what is due came with each wake, never read after it"
    );
    let sending_node = "the node that sends its Send Port asked";
    said(
        &sends,
        sending_node,
        &[Operation::Publish, Operation::ReadChunk, Operation::HandOn],
    );
    said(
        &sends,
        &format!("{sending_node}, for another node's"),
        &ACROSS,
    );
    said(&publishes, "the other node asked", &[Operation::Publish]);
    server.stop();
    [alone, across]
}
