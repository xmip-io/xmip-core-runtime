//! Worker preference, fencing and recovery after a Storage interruption.
use super::*;
use persist::storage::AdministrationStorage;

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
    let id = xcore::XmipJourneyId::new(1);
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
            (Some(policy), None),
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
