//! A streamed Debatch interrupted after its seal and before its children are
//! released: the seal decided that each is delivered, so Storage publishes
//! them as it opens, and a primary as it is promoted, whoever sealed it gone.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use configure::OnFailure;
use persist::storage::XmipStorage;
use receive::ReceivedStream;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::{FarEnd, steps};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::receiving::ReceiveGate;

use super::child_process::ChildProcess;
use super::halts::{At, halting};
use super::receive_cycle::{node, on_node};
use super::sending::{dispatching, in_order, onward, out, sender, taking, took, until, waiting};
use super::{STARTED, directory, test_node};

/// More children than one page releases.
const CHILDREN: usize = 66;

/// A record a comma, at the test Location.
const DESIGN: &str = r#"
name="Orders"
[[receive_ports]]
name="Orders"
debatch="Records"
[[receive_locations]]
name="In"
receive_port="Orders"
[[debatches]]
name="Records"
module="xmip"
unit="Debatch"
settings={delimiter=",",max_records=1000,max_record_bytes=100}
"#;

fn records() -> Vec<String> {
    (0..CHILDREN).map(|n| format!("record {n}")).collect()
}

/// One Stream of [`CHILDREN`] records received into `storage`, halted before
/// any child is released, until the process is killed.
pub(super) fn seal(storage: &Arc<dyn XmipStorage>) {
    let storage = halting(Arc::clone(storage), At::Release);
    let mut receiving = sender(
        node(),
        FarEnd::answering(taking()).0,
        out(in_order(OnFailure::Block)),
    );
    receiving.tuning.debatch_persist = Some(true);
    on_node(
        &storage,
        (CHUNK, &onward()),
        receiving,
        |runtime, pickup, gate| {
            let gate = ReceiveGate {
                contracts: steps(DESIGN),
                ..gate.clone()
            };
            let input = ReceivedStream::new(Cursor::new(records().join(",")), "tcp://127.0.0.1:1");
            let ended = carry(runtime, pickup, &gate, input);
            panic!(
                "ended before its children were released: {:?}",
                ended.arrived
            );
        },
    );
}

/// A node sending from `storage`: every child reaches its far end, once, in
/// the order of its record.
pub(super) fn delivered(storage: &Arc<dyn XmipStorage>) {
    let (far, taken) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(in_order(OnFailure::Block)));
    // No scan falls due: the release itself wakes the queue.
    sending.tuning.send_scan = Duration::from_hours(1);
    on_node(storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        dispatching(runtime, |_| {
            // Each child let out is durable first, one after another, so a
            // busy disk makes them slow: what fails is a next one that never
            // comes, and it says how many did.
            for arrived in 1..=CHILDREN {
                until(
                    || taken.locked().len() >= arrived,
                    &format!("child {arrived} of the {CHILDREN} sealed delivered"),
                );
            }
        });
        assert_eq!(waiting(runtime), [] as [xcore::XmipJourneyId; 0]);
    });
    assert_eq!(took(&taken), records());
}

#[test]
fn children_sealed_before_the_kill_are_delivered_once_after_it() {
    let place = directory("sealed-debatch");
    let child = ChildProcess::start("sealed", &place);
    child.heard("sealed", STARTED);
    child.killed();
    delivered(&test_node(&place));
    // Opened again, nothing is left to publish.
    let storage = test_node(&place);
    let (far, again) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    on_node(&storage, (CHUNK, &onward()), sending, |runtime, _, _| {
        assert_eq!(waiting(runtime), [] as [xcore::XmipJourneyId; 0]);
    });
    assert_eq!(took(&again), [] as [String; 0]);
}
