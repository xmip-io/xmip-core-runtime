//! A node's membership: its row written once Storage is reached and again
//! as it stops in order, the members followed as other nodes write theirs,
//! the one seam's members read back from the rows, and a save not its
//! peers' flagged.

use std::assert_matches;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use node::NodeRole;
use observe::Health;
use persist::storage::{MemberRecord, XmipStorage};
use xcluster::Membership;

use super::*;
use crate::fixture::{Failing, Operation};

/// Far longer than any test here takes: a wait that ends sooner was told.
const LONG: Duration = Duration::from_mins(1);

/// How long a try that failed rests: short, so a test heals at once.
const REST: Duration = Duration::from_millis(1);

fn scope(place: usize) -> String {
    configure::fixture::test_cluster().node_scope(place)
}

fn storage() -> Arc<dyn XmipStorage> {
    let (node, _) = persist::fixture::crowd::node();
    Arc::new(node)
}

/// The node at `place`, receiving, its row keyed by `process` and running
/// `save`: a later process a later start.
fn row(process: u128, place: usize, save: &str) -> MemberRecord {
    let declared = node::Capability::of(&[NodeRole::Receiving])
        .with_declared(&[node::ONLINE.to_string()])
        .expect("a Node capability");
    MemberRecord {
        process,
        start: u64::try_from(process).expect("a start"),
        node: scope(place),
        roles: declared.words(),
        evidence: declared.evidence(),
        operate: Some("127.0.0.1:7443".to_string()),
        sync: None,
        storage_place: None,
        save: save.to_string(),
        serial: 4,
        started_unix_nanos: 0,
        stopped_unix_nanos: None,
        written: 0,
        latest: false,
    }
}

fn nowhere() -> Place {
    Box::new(|| None)
}

/// A start file no test reads: a floor taken, kept nowhere.
fn unfloored() -> Floor {
    Box::new(|_| Ok(()))
}

fn processes(rows: &[MemberRecord]) -> Vec<u128> {
    let mut each: Vec<u128> = rows.iter().map(|row| row.process).collect();
    each.sort_unstable();
    each
}

/// What `followed` says at `<node>/membership`.
fn said(followed: &Followed, node: &str) -> (String, Health, String) {
    let said = Mutex::new(Vec::new());
    followed.publish(node, |scope, health, evidence| {
        said.lock().expect("said").push((scope, health, evidence));
    });
    let mut said = said.into_inner().expect("said");
    assert_eq!(said.len(), 1, "one record");
    said.remove(0)
}

fn ranked(place: usize) -> Arc<preference::Preference> {
    use std::fmt::Write as _;

    let cluster = configure::fixture::test_cluster();
    let names = [&cluster.node(0).name, &cluster.node(1).name];
    let mut text = format!(
        "[service]\nname = 'test'\nnode_name = '{}'\ncluster_name = '{}'\n\
        [[applications]]\nname = 'Orders'\n",
        names[place], cluster.name
    );
    for node in names {
        write!(
            text,
            "[[applications.send_ports]]\nname = 'Ship'\nnode = '{node}'\n\
            start = true\naddress = 'file:///delivery'\n\
            [[applications.work_processes]]\nname = 'Prepare'\nnode = '{node}'\n"
        )
        .expect("writing to a String");
    }
    let document = configure::parse_toml(&text).expect("node document");
    let ranks = [(names[0].clone(), 1), (names[1].clone(), 2)].into();
    preference::Preference::for_node(
        &document.service,
        &document.applications,
        &ranks,
        Duration::from_secs(1),
    )
    .expect("competing executors")
}

#[test]
fn preference_tracks_the_selected_cluster_and_fences_old_claims() {
    let policy = ranked(0);
    let (own, higher) = (row(1, 0, "same"), row(2, 1, "same"));
    let (storage, clock) = persist::fixture::crowd::node();
    storage.write_member(&higher).expect("primary");
    storage.write_member(&own).expect("standby");
    let now = Instant::now();
    let refresh = |elapsed| {
        policy.observe(
            &own,
            &storage.read_members().expect("members"),
            now + Duration::from_secs(elapsed),
        );
    };
    refresh(0);
    assert!(!policy.sends("Ship") && !policy.processes("Prepare"));
    let id = xcore::JourneyId::new(1);
    let lease = Duration::from_secs(8);
    let held = storage
        .claim(id, &higher.node, 1, lease)
        .expect("answer")
        .expect("held");
    assert!(policy.sends("Other"));
    storage.write_member(&own).expect("only standby live");
    refresh(4);
    assert!(policy.sends("Ship") && policy.processes("Prepare"));
    clock.pass(Duration::from_secs(4));
    assert!(
        storage
            .claim(id, &own.node, 2, lease)
            .expect("answer")
            .is_none()
    );
    clock.pass(Duration::from_secs(5));
    let takeover = storage
        .claim(id, &own.node, 3, lease)
        .expect("answer")
        .expect("takeover");
    assert!(!storage.release(&held).expect("old token fenced"));
    assert!(storage.release(&takeover).expect("new owner"));
    storage.write_member(&higher).expect("reconnected");
    refresh(5);
    assert!(!policy.sends("Ship") && !policy.processes("Prepare"));
    storage
        .write_member(&MemberRecord {
            stopped_unix_nanos: Some(0),
            ..higher
        })
        .expect("stopped");
    refresh(6);
    assert!(policy.sends("Ship"));
    policy.unavailable();
    assert!(!policy.sends("Ship"));
    storage.write_member(&row(3, 0, "same")).expect("new start");
    refresh(7);
    assert!(!policy.sends("Ship"));
}

#[test]
fn loss_of_the_preferred_workers_storage_connection_allows_takeover_then_recovery() {
    use persist::storage::{StorageClient, StorageServer, client};
    use std::net::TcpListener;

    fn until(reason: &str, ready: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(12);
        while !ready() {
            assert!(Instant::now() < deadline, "{reason}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    let behind = storage();
    let authority = crate::fixture::Authority::new();
    let connect = || {
        let server = StorageServer::start(
            Arc::clone(&behind),
            TcpListener::bind("127.0.0.1:0").expect("listener"),
            &authority.identity("storage"),
            &["storage".to_string(), "node".to_string()],
        )
        .expect("served");
        let client = StorageClient::new(
            &[server.address().to_string()],
            &authority.identity("node"),
            Duration::from_secs(2),
            client::PASS_OVER,
        )
        .expect("client");
        (server, Arc::new(client) as Arc<dyn XmipStorage>)
    };
    let join = |storage, process, place, policy| {
        Joined::with_preference(
            storage,
            (row(process, place, "same"), nowhere(), unfloored()),
            (Duration::from_millis(200), Duration::from_millis(50)),
            Some(policy),
        )
        .expect("joined")
    };
    let high = ranked(1);
    let low = ranked(0);
    let (primary_link, primary) = connect();
    let (standby_link, standby) = connect();
    let mut first = join(primary, 2, 1, Arc::clone(&high));
    until("preferred worker live", || high.sends("Ship"));
    let mut second = join(standby, 1, 0, Arc::clone(&low));
    until("standby sees both workers", || {
        second.followed().members().is_ok_and(|m| m.len() == 2)
    });
    assert!(!low.sends("Ship") && !low.processes("Prepare"));
    primary_link.stop();
    until("standby did not take over", || {
        !high.sends("Ship") && low.sends("Ship") && low.processes("Prepare")
    });
    let _stop = first.stop(Err(UNANSWERED));
    let (restored_link, restored) = connect();
    let mut restarted = join(restored, 3, 1, Arc::clone(&high));
    until("new work did not return to the preferred worker", || {
        high.sends("Ship")
            && high.processes("Prepare")
            && !low.sends("Ship")
            && !low.processes("Prepare")
    });
    assert_eq!(restarted.stop(Ok(())), None);
    assert_eq!(second.stop(Ok(())), None);
    restored_link.stop();
    standby_link.stop();
}

#[test]
fn a_node_s_row_is_written_and_the_members_followed_as_another_writes_its_own() {
    let storage = storage();
    let place: Place = Box::new(|| Some(1));
    let own = (row(1, 0, "sha256:a"), place, unfloored());
    let mut joined = Joined::start(Arc::clone(&storage), own, (LONG, REST)).expect("started");
    let followed = Arc::clone(joined.followed());
    let first = followed.revision().wait(0, LONG);
    assert!(followed.written(), "written once Storage is reached");
    assert_eq!(processes(&followed.rows()), [1]);
    assert_eq!(
        followed.rows()[0].storage_place,
        Some(1),
        "found as written"
    );

    let asked = Instant::now();
    storage
        .write_member(&row(2, 1, "sha256:a"))
        .expect("another node's");
    let second = followed.revision().wait(first, LONG);
    assert!(
        asked.elapsed() < LONG && second > first,
        "told, never asked again"
    );
    assert_eq!(processes(&followed.rows()), [1, 2]);

    let members = followed.members().expect("the members");
    assert_eq!(members.len(), 2);
    let one = members
        .iter()
        .find(|m| m.node == scope(0))
        .expect("this node");
    assert_eq!(one.capability.roles(), [NodeRole::Receiving]);
    assert_eq!(
        one.capability.declared(),
        [node::ONLINE],
        "its Node capabilities read back from its evidence"
    );
    assert_eq!((one.storage_place, one.stopped), (Some(1), None));
    assert_eq!(one.operate.as_deref(), Some("127.0.0.1:7443"));
    assert_eq!(one.address, None, "no sync listener starts yet");

    assert_eq!(joined.stop(Ok(())), None, "stopped in order");
    let kept = storage.read_members().expect("read");
    let stopped = kept.iter().find(|m| m.process == 1).expect("kept");
    assert_matches!(stopped.stopped_unix_nanos, Some(_), "its stop written");
    assert!(kept.iter().any(|m| m.process == 2 && m.runs()));
}

/// A node started again while its earlier start still runs, then the
/// earlier start stopped in order: its stop is written to its own row, and
/// its successor stays the node's member, as its successor follows it.
#[test]
fn an_earlier_process_s_stop_leaves_its_successor_the_member() {
    let storage = storage();
    let start = |process| {
        let own = (row(process, 0, "sha256:a"), nowhere(), unfloored());
        Joined::start(Arc::clone(&storage), own, (LONG, REST)).expect("started")
    };
    let mut earlier = start(1);
    earlier.followed().revision().wait(0, LONG);
    let mut successor = start(2);
    let followed = Arc::clone(successor.followed());
    let first = followed.revision().wait(0, LONG);
    assert_eq!(processes(&followed.rows()), [2], "registered");

    assert_eq!(earlier.stop(Ok(())), None, "stopped in order");
    followed.revision().wait(first, LONG);
    let rows = followed.rows();
    assert_eq!(processes(&rows), [2], "its successor is the member");
    assert!(rows[0].runs());
    let kept = storage.read_members().expect("read");
    assert_eq!(processes(&kept), [2]);
    assert_eq!(successor.stop(Ok(())), None);
}

/// The stop of a node whose Storage its client knows not to answer writes
/// nothing, waits on nothing, and says why its row still says it runs.
#[test]
fn a_stop_with_storage_not_answering_writes_nothing_and_says_why() {
    let storage = storage();
    let mut joined = Joined::start(
        Arc::clone(&storage),
        (row(1, 0, "sha256:a"), nowhere(), unfloored()),
        (LONG, REST),
    )
    .expect("started");
    joined.followed().revision().wait(0, LONG);
    assert_eq!(joined.stop(Err(UNANSWERED)), Some(UNANSWERED));
    assert_eq!(joined.stop(Ok(())), None, "once is enough");
    let kept = storage.read_members().expect("read");
    assert!(
        kept[0].runs(),
        "no stop written: the cluster says it did not answer"
    );
}

#[test]
fn a_node_whose_row_cannot_be_written_is_no_member_yet_and_says_why_and_stops_writing_nothing() {
    let failing = Failing::over(storage());
    failing.fail(Operation::WriteMember, u32::MAX);
    let storage: Arc<dyn XmipStorage> = Arc::clone(&failing) as Arc<dyn XmipStorage>;
    let mut joined = Joined::start(
        Arc::clone(&storage),
        (row(1, 0, "sha256:a"), nowhere(), unfloored()),
        (LONG, REST),
    )
    .expect("started");
    let followed = Arc::clone(joined.followed());
    let deadline = Instant::now() + LONG;
    while followed.problem().is_none() {
        assert!(Instant::now() < deadline, "never tried");
        std::thread::yield_now();
    }
    let (at, health, evidence) = said(&followed, &scope(0));
    assert!(at.ends_with("/membership"), "{at}");
    assert_eq!(health, Health::Working, "{evidence}");
    assert!(evidence.starts_with("not a member yet"), "{evidence}");
    assert_matches!(followed.members(), Err(_), "no members said before its row");
    assert_eq!(joined.stop(Ok(())), None, "nothing to write");
    assert_eq!(storage.read_members().expect("read"), [], "no row, no stop");

    failing.heal();
    let joined = Joined::start(
        Arc::clone(&storage),
        (row(3, 0, "sha256:a"), nowhere(), unfloored()),
        (LONG, REST),
    )
    .expect("started");
    joined.followed().revision().wait(0, LONG);
    let (_, health, evidence) = said(joined.followed(), &scope(0));
    assert_eq!(health, Health::Fine, "{evidence}");
    assert!(
        evidence.contains("1 member(s) run, on this save"),
        "{evidence}"
    );
}

#[test]
fn a_save_not_its_peers_is_flagged_and_where_two_saves_tie_neither_is_theirs() {
    let storage = storage();
    for (process, place, save) in [(2, 1, "sha256:a"), (3, 2, "sha256:a")] {
        storage
            .write_member(&row(process, place, save))
            .expect("a peer");
    }
    let joined = Joined::start(
        Arc::clone(&storage),
        (row(1, 0, "sha256:b"), nowhere(), unfloored()),
        (LONG, REST),
    )
    .expect("started");
    joined.followed().revision().wait(0, LONG);
    let (_, health, evidence) = said(joined.followed(), &scope(0));
    assert_eq!(health, Health::Stressed, "{evidence}");
    assert!(
        evidence.contains("this save is not its peers'"),
        "{evidence}"
    );
    assert!(evidence.contains("sha256:a"), "{evidence}");

    let rows = storage.read_members().expect("read");
    assert_eq!(peers_save(&rows), Some("sha256:a"));
    let tied: Vec<MemberRecord> = rows.iter().filter(|m| m.process != 3).cloned().collect();
    assert_eq!(peers_save(&tied), None, "one each: no save is the peers'");
    let stopped: Vec<MemberRecord> = tied
        .iter()
        .map(|m| MemberRecord {
            stopped_unix_nanos: (m.process == 2).then_some(1),
            ..m.clone()
        })
        .collect();
    assert_eq!(peers_save(&stopped), Some("sha256:b"), "only what runs");
    assert_eq!(peers_save(&[]), None);
}

/// A start whose first write lands only after its successor registered —
/// its tries unanswered meanwhile — is refused as superseded: it floors
/// its node's start file at its successor's number, says so at
/// `<node>/membership`, tries nothing more and follows nothing, and its
/// stop writes nothing, so its successor stays the member, running. Until
/// 2026-11-20 it registered then, and its stop said the node had stopped
/// while its successor ran.
#[test]
fn a_first_write_landing_after_its_successor_s_registration_leaves_its_successor_the_member() {
    let beneath = storage();
    let failing = Failing::over(Arc::clone(&beneath));
    failing.fail(Operation::WriteMember, u32::MAX);
    let floors = Arc::new(Mutex::new(Vec::new()));
    let floor: Floor = {
        let floors = Arc::clone(&floors);
        Box::new(move |latest| {
            floors.lock().expect("floored").push(latest);
            Ok(())
        })
    };
    let late: Arc<dyn XmipStorage> = Arc::clone(&failing) as Arc<dyn XmipStorage>;
    let own = (row(1, 0, "sha256:a"), nowhere(), floor);
    let mut earlier = Joined::start(late, own, (LONG, REST)).expect("started");
    let followed = Arc::clone(earlier.followed());
    let deadline = Instant::now() + LONG;
    while followed.problem().is_none() {
        assert!(Instant::now() < deadline, "never tried");
        std::thread::yield_now();
    }

    let own = (row(2, 0, "sha256:a"), nowhere(), unfloored());
    let mut successor = Joined::start(Arc::clone(&beneath), own, (LONG, REST)).expect("started");
    successor.followed().revision().wait(0, LONG);
    assert_eq!(processes(&successor.followed().rows()), [2], "registered");

    failing.heal();
    followed.revision().wait(0, LONG);
    let (_, health, evidence) = said(&followed, &scope(0));
    assert_eq!(health, Health::Done, "{evidence}");
    assert!(
        evidence.contains("start 1") && evidence.contains("start 2"),
        "{evidence}"
    );
    assert_eq!(
        *floors.lock().expect("floors"),
        [2],
        "floored at its successor"
    );
    assert_matches!(followed.members(), Err(_), "no members followed");
    let asked = failing.asked_times(Operation::WriteMember);

    assert_eq!(earlier.stop(Ok(())), None, "no row: nothing to write");
    assert_eq!(
        failing.asked_times(Operation::WriteMember),
        asked,
        "nothing more tried, its stop included"
    );
    let rows = beneath.read_members().expect("read");
    assert_eq!(processes(&rows), [2], "its successor is the member");
    assert!(rows[0].runs(), "and runs");
    assert_eq!(successor.stop(Ok(())), None);
}

/// A start registered before its successor, still running once its
/// successor registered, says it is not its node's member: the members it
/// follows name a later start of its node.
#[test]
fn an_earlier_start_still_running_says_it_is_not_its_node_s_member() {
    let storage = storage();
    let start = |process| {
        let own = (row(process, 0, "sha256:a"), nowhere(), unfloored());
        Joined::start(Arc::clone(&storage), own, (LONG, REST)).expect("started")
    };
    let mut earlier = start(1);
    let followed = Arc::clone(earlier.followed());
    let first = followed.revision().wait(0, LONG);
    let (_, health, evidence) = said(&followed, &scope(0));
    assert_eq!(health, Health::Fine, "{evidence}");

    let mut successor = start(2);
    successor.followed().revision().wait(0, LONG);
    followed.revision().wait(first, LONG);
    let (_, health, evidence) = said(&followed, &scope(0));
    assert_eq!(health, Health::Done, "{evidence}");
    assert!(
        evidence.contains("start 2") && evidence.contains(&format!("{:032x}", 2)),
        "{evidence}"
    );
    assert_eq!(earlier.stop(Ok(())), None);
    assert_eq!(successor.stop(Ok(())), None);
}

#[test]
fn an_older_membership_view_after_failover_is_repaired_without_superseding_this_start() {
    let storage = storage();
    storage
        .write_member(&row(1, 0, "sha256:a"))
        .expect("older member");
    let followed = Followed::new(
        Arc::clone(&storage),
        (row(2, 0, "sha256:a"), nowhere(), unfloored()),
        (LONG, REST),
    );
    let members = followed
        .current_members()
        .expect("re-register current start");
    assert_eq!(processes(&members), [2]);
    assert_eq!(members[0].start, 2);
    assert!(followed.refused().is_none());

    storage
        .write_member(&row(3, 0, "sha256:a"))
        .expect("genuinely later member");
    let members = followed.current_members().expect("read successor");
    assert_eq!(
        processes(&members),
        [3],
        "never resurrect a superseded start"
    );
}
