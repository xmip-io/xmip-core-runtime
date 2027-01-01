//! A dropped file whose Publication's reply was lost: the Ledger is asked
//! before the claim is given back, whatever the Location's steps made of the
//! Message the claim names, and the claim is kept while it does not answer.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use audit_file::FileSink;
use persist::storage::XmipStorage;
use transport::claim::claim_of;
use transport::{Configured, NodeLocation, NodeStart, Shared, Sharing, Transport, TransportError};
use transport_file::FileTransport;
use xaudit::program_audit::ProgramAudit;
use xmip_core_runtime::fixture::{Failing, Operation, steps};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::Runtime;
use xmip_core_runtime::pickup::Pickup;
use xmip_core_runtime::receiving::{ReceiveGate, Receiving};
use xmip_core_runtime::stopping::Stopping;

use super::directory;
use super::drained::location;
use super::receive_cycle::{node, on_runtime};
use super::sending::{interleaving, memory, waiting};
use super::stopped::until_stopped;

/// The drop directory at `place` as the node's start `start` receives from
/// it, its claims decided by the Ledger in `storage`.
pub(super) fn dropped_in(
    place: &Path,
    storage: &Arc<dyn XmipStorage>,
    start: u128,
) -> FileTransport {
    let ledger = Arc::clone(storage);
    let sharing = Shared::checking(move |id| {
        ledger
            .has_publication(id)
            .map_err(|why| TransportError::retryable(why.to_string()))
    });
    FileTransport::new(place)
        .with_publications(sharing.publications())
        .on_node(&NodeStart::new(NodeLocation::new(node()), start))
        .expect("built on its node")
}

/// The names lying in `place`.
pub(super) fn names(place: &Path) -> BTreeSet<String> {
    std::fs::read_dir(place)
        .expect("the drop directory")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.into_string().expect("UTF-8"))
        .collect()
}

/// A step that publishes the Message a claim names under an ID of its own.
const TRANSFORMING: &str = r#"
name="Orders"
[[receive_ports]]
name="Orders"
[[receive_locations]]
name="In"
receive_port="Orders"
transform="ToJson"
[[transformations]]
name="ToJson"
module="xmip"
unit="Convert"
settings={from="xml",to="json"}
"#;

/// One that publishes its records as its children.
const SPLITTING: &str = r#"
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
settings={delimiter=",",max_records=10,max_record_bytes=100}
"#;

/// `test` run for each design a file is received through, its body, and how
/// many Journeys it creates; over a Ledger whose next Publication is kept and
/// its reply lost.
fn through_each(
    name: &str,
    test: impl Fn(&Case<'_>, &Path, &(Arc<Failing>, Arc<dyn XmipStorage>), usize),
) {
    for (design, body, journeys) in [
        (None, "order 42", 1),
        (Some(TRANSFORMING), "<Order><Id>42</Id></Order>", 1),
        (Some(SPLITTING), "one,two,three", 3),
    ] {
        let place = directory(name);
        let ledger = interleaving();
        on_runtime(&ledger.1, CHUNK, |runtime, pickup, gate| {
            let gate = ReceiveGate {
                contracts: design.map_or_else(|| gate.contracts.clone(), steps),
                ..gate.clone()
            };
            std::fs::write(place.join("order.txt"), body).expect("dropped");
            ledger.0.disconnect_after_publish();
            test(&(runtime, pickup, &gate), &place, &ledger, journeys);
        });
    }
}

type Case<'a> = (&'a Runtime<'a>, &'a Pickup, &'a ReceiveGate);

/// The first arrival at `place` carried by the node's start `start`, and its
/// Location stopped.
fn first_carried(
    (runtime, pickup, gate): &Case<'_>,
    place: &Path,
    storage: &Arc<dyn XmipStorage>,
    start: u128,
) -> Receiving {
    let transport = Box::new(dropped_in(place, storage, start));
    let location = location("file:///in", transport, gate);
    let stopping = Stopping::default();
    until_stopped(&location, (*runtime, *pickup), &stopping, |_| {
        stopping.raise();
    })
    .expect("the Location stopped when asked");
    location
}

#[test]
fn a_file_whose_publication_reply_was_lost_is_consumed_and_published_once() {
    through_each("claim-lost-reply", |case, place, (_, storage), journeys| {
        first_carried(case, place, storage, 1);
        assert_eq!(names(place), BTreeSet::new(), "consumed, never given back");
        assert_eq!(waiting(case.0).len(), journeys);
    });
}

#[test]
fn a_claim_is_kept_while_the_ledger_does_not_say_and_settled_once_it_does() {
    through_each(
        "claim-unknown",
        |case, place, (fault, storage), journeys| {
            fault.fail(Operation::HasPublication, u32::MAX);
            let location = first_carried(case, place, storage, 1);
            let kept = names(place);
            assert_eq!(kept.len(), 1);
            assert!(kept.iter().all(|name| claim_of(name).is_some()), "{kept:?}");
            fault.heal();
            assert!(location.transport.receive().expect("listed").is_empty());
            assert_eq!(names(place), BTreeSet::new());
            assert_eq!(waiting(case.0).len(), journeys);
        },
    );
}

#[test]
fn a_node_started_again_consumes_the_file_its_steps_published_under_another_id() {
    through_each(
        "claim-restarted",
        |case, place, (fault, storage), journeys| {
            fault.fail(Operation::HasPublication, u32::MAX);
            first_carried(case, place, storage, 1);
            fault.heal();
            let again = dropped_in(place, storage, 2);
            assert!(again.receive().expect("listed").is_empty());
            assert_eq!(names(place), BTreeSet::new());
            assert_eq!(waiting(case.0).len(), journeys);
        },
    );
}

#[test]
fn a_file_too_long_named_to_claim_is_audited_and_the_rest_is_received() {
    let place = directory("claim-too-long");
    let audited = directory("claim-too-long-audit");
    let storage = memory();
    let long = format!("{}.txt", "a".repeat(200));
    on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        std::fs::write(place.join(&long), "left").expect("dropped");
        std::fs::write(place.join("order.txt"), "order 42").expect("dropped");
        let transport = Box::new(dropped_in(&place, &storage, 1));
        let location = Receiving {
            audit: Some(ProgramAudit::new(
                "xmip-runtime file-claims tests",
                Some(FileSink::new(&audited)),
            )),
            ..location("file:///in", transport, gate)
        };
        let stopping = Stopping::default();
        until_stopped(&location, (runtime, pickup), &stopping, |_| {
            stopping.raise();
        })
        .expect("the Location stopped when asked");
        assert_eq!(names(&place), BTreeSet::from([long.clone()]));
        assert_eq!(waiting(runtime).len(), 1);
    });
    xaudit::keeper::settle();
    let text =
        std::fs::read_to_string(audited.join(xaudit::audit_store::FILE_NAME)).expect("audited");
    let left = format!("the Receive Location 'In' left '{long}' where it lies");
    assert_eq!(text.matches(&left).count(), 1, "{text}");
}

#[test]
fn a_file_the_ledger_did_not_publish_goes_back_and_is_received_again() {
    let place = directory("claim-absent");
    let (fault, storage) = interleaving();
    on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        std::fs::write(place.join("order.txt"), "order 42").expect("dropped");
        fault.fail(Operation::Publish, 1);
        let case = (runtime, pickup, gate);
        first_carried(&case, &place, &storage, 1);
        assert_eq!(names(&place), BTreeSet::from(["order.txt".to_string()]));
        assert_eq!(waiting(runtime).len(), 0);
        first_carried(&case, &place, &storage, 2);
        assert_eq!(names(&place), BTreeSet::new());
        assert_eq!(waiting(runtime).len(), 1);
    });
}
