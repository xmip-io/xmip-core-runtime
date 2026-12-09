//! A node's stop with its Xmip Storage gone, held to the millisecond rule:
//! its membership's stop is decided by what its Storage client already
//! knows (`storage::Reached::answers`), never by a try that would wait out a
//! Storage node's timeout, so it adds no more than a millisecond beyond the
//! stop's own work; its row is left saying it runs, and the stop says why.
//! The fastest of five over its rounds (`xcore::latency::spread`); until
//! 2026-11-14 one stop was timed once.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use persist::storage::{MemberRecord, StorageServer, XmipStorage};
use xcore::latency::spread;
use xmip_core_runtime::fixture::Authority;
use xmip_core_runtime::linked::Linked;
use xmip_core_runtime::membership::{Joined, UNANSWERED};
use xmip_core_runtime::storage::Planned;
use xmip_core_runtime::tuning::Tuning;

/// Far longer than anything here takes.
const LONG: Duration = Duration::from_mins(1);

/// How many stops are timed.
const ROUNDS: usize = 20;

/// The test cluster's first node as it writes its row.
fn row() -> MemberRecord {
    let declared = node::Capability::of(&[node::NodeRole::Receiving]);
    MemberRecord {
        process: 1,
        start: 1,
        node: configure::fixture::test_cluster().node_scope(0),
        roles: declared.words(),
        evidence: declared.evidence(),
        operate: None,
        sync: None,
        storage_place: None,
        save: "sha256:00".to_string(),
        serial: 1,
        started_unix_nanos: 0,
        stopped_unix_nanos: None,
        written: 0,
        latest: false,
    }
}

#[test]
fn a_stop_with_its_storage_gone_adds_no_more_than_a_millisecond() {
    let authority = Authority::new();
    let (behind, _) = persist::fixture::crowd::node();
    let behind: Arc<dyn XmipStorage> = Arc::new(behind);
    let took = (0..ROUNDS)
        .map(|_| stopped_with_storage_gone(&authority, &behind))
        .collect();
    let took = spread("a node's membership stopped with its Storage gone", took);
    assert!(took.fastest_of_five < Duration::from_millis(1), "{took:?}");
}

/// A node's membership joined over a Storage node in front of `behind`,
/// that Storage node stopped and known gone, and the membership stopped:
/// how long the stop took.
fn stopped_with_storage_gone(authority: &Authority, behind: &Arc<dyn XmipStorage>) -> Duration {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
    let nodes = ["storage".to_string(), "node".to_string()];
    let presented = authority.identity("storage");
    let server =
        StorageServer::start(Arc::clone(behind), listener, &presented, &nodes).expect("served");
    let planned = Planned::Reaching {
        listed: vec![server.address().to_string()],
        identity: authority.identity("node"),
    };
    let reached = planned
        .open(&Linked::default(), &Tuning::default())
        .expect("reached");
    let mut joined = Joined::start(
        Arc::clone(reached.storage()),
        (row(), reached.placing(), Box::new(|_| Ok(()))),
        (LONG, Duration::from_millis(1)),
    )
    .expect("started");
    joined.followed().revision().wait(0, LONG);
    assert!(joined.followed().written(), "a member");
    assert_eq!(reached.answers(), Ok(()));

    // Storage gone, and its client knowing it, as a node asking it does.
    server.stop();
    let deadline = Instant::now() + LONG;
    while reached.answers().is_ok() {
        assert!(Instant::now() < deadline, "never known gone");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "asked only so its client learns Storage is gone, which the loop reads"
        )]
        let _ = reached.storage().read_members();
    }

    let asked = Instant::now();
    let left = joined.stop(reached.answers());
    let took = asked.elapsed();
    assert_eq!(left, Some(UNANSWERED), "its stop record says why");
    took
}
