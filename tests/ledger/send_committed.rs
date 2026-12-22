//! Stop after a real destination commit, before Storage sees the Send hand-on.

use std::path::Path;
use std::sync::Arc;

use journey::JourneyState;
use persist::storage::XmipStorage;
use transport_sqlite::SqliteTransport;
use xmip_core_runtime::fixture::{Failing, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

use super::child_process::{ChildProcess, held_until_killed};
use super::receive_cycle::{Sender, node, on_node};
use super::send_killed::acknowledged;
use super::sending::{dispatching, journey, onward, order, out, sender, taking, waiting};
use super::{STARTED, directory, say, test_node};

fn queue(place: &Path) -> SqliteTransport {
    SqliteTransport::new(place.join("destination.sqlite"))
}

fn sending(place: &Path, name: String) -> Sender {
    let (far, _) = FarEnd::answering(taking());
    let mut sending = sender(name, far, out(|_| {}));
    sending.sends.locations[0].transport = Box::new(queue(place));
    sending
}

pub(super) fn accepted(place: &Path) {
    let failing = Failing::over(test_node(place));
    failing.before(
        Operation::HandOn,
        Box::new(|| {
            say("accepted destination");
            held_until_killed()
        }),
    );
    let storage: Arc<dyn XmipStorage> = failing;
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending(place, node()),
        |runtime, pickup, gate| {
            let carried = carry(runtime, pickup, gate, order(1));
            assert_eq!(carried.cycle(), ReceiveCycle::Completed);
            say(&format!(
                "received 1 {}",
                carried.journeys[0].journey_id().value()
            ));
            dispatching(runtime, |told| {
                told.wait_for(carried.journeys[0].journey_id(), "completed")
            });
        },
    );
}

fn rows(place: &Path) -> Vec<Vec<u8>> {
    let db = queue(place).open().expect("destination");
    db.prepare("SELECT payload FROM xmip_transport ORDER BY id")
        .expect("query")
        .query_map([], |row| row.get(0))
        .expect("rows")
        .collect::<Result<_, _>>()
        .expect("Streams")
}

#[test]
fn sender_killed_after_destination_commit_leaves_one_stream() {
    let place = directory("destination-commit");
    let child = ChildProcess::start("accepted", &place);
    let (_, id) = acknowledged(&child.heard("received ", STARTED));
    child.heard("accepted ", STARTED);
    child.killed();
    assert_eq!(rows(&place), [b"order 1".to_vec()]);
    let storage = test_node(&place);
    assert_ne!(journey(storage.as_ref(), id).state, JourneyState::Completed);
    let other = configure::fixture::test_cluster().node_scope(1);
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending(&place, other),
        |runtime, _, _| {
            dispatching(runtime, |told| told.wait_for(id, "completed"));
            assert!(waiting(runtime).is_empty());
        },
    );
    assert_eq!(journey(storage.as_ref(), id).state, JourneyState::Completed);
    assert_eq!(rows(&place), [b"order 1".to_vec()]);
}
