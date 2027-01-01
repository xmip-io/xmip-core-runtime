//! A dead writer, with an independent witness on the authenticated Storage plane.
mod observer;
mod partition;
pub(super) mod sealed;

use observer::Witness;

use super::super::{dead_message_queue::unmatched, test_node};
use super::{
    Authority, ChildProcess, Pair, Route, STARTED, StorageServer, TcpListener, client, configure,
    direct_recovery, directory,
};
use std::time::{Duration, Instant};

pub(super) fn status(node: &persist::storage::StorageNode) -> String {
    let state = node.standing();
    let role = if state.primary && !node.standby_confirmed(state.epoch) {
        "primary pending"
    } else if state.primary {
        "primary"
    } else if node.is_following() && state.bootstrap.is_ready() {
        "following"
    } else {
        "finding"
    };
    format!("state {role} {} {:?}", state.history, state.next)
}

impl Pair<'_> {
    // The primary flag includes the witness deadline. Ask both before reading
    // either answer. Matching disks alone cannot prove the receipt arrived.
    pub(super) fn observe(&mut self) -> (Option<usize>, bool) {
        for store in &mut self.stores {
            store.send("status");
        }
        let states = self.stores.each_ref().map(|s| s.heard("state ", STARTED));
        let roles = states.each_ref().map(|s| s.starts_with("primary "));
        assert_ne!(roles, [true, true], "two writers: {states:?}");
        let primary = roles.iter().position(|&active| active);
        let synced = primary.is_some_and(|i| {
            let position = states[i].strip_prefix("primary ").expect("primary");
            let other = states[1 - i].strip_prefix("following ");
            if position
                .strip_prefix("pending ")
                .is_some_and(|p| Some(p) == other)
            {
                eprintln!("equal positions, awaiting primary receipt");
            }
            Some(position) == other
        });
        (primary, synced)
    }
}

#[test]
fn the_witness_admits_only_the_survivor_and_writes_need_both_disks() {
    if let Ok(mode) = std::env::var("XMIP_TEST_HOST_LOSS") {
        super::physical::exercise(&mode);
    } else if std::env::var_os("XMIP_TEST_LINUX").is_some() {
        for remote in [1, 0] {
            exercise(Some(remote), Loss::Interrupted);
        }
    } else {
        exercise(None, Loss::Interrupted);
    }
}

#[test]
fn sustained_traffic_survives_writer_loss() {
    sustained(Loss::Process);
}

#[test]
fn sustained_traffic_survives_permanent_writer_disk_loss() {
    sustained(Loss::WriterDisk);
}

#[test]
fn sustained_traffic_survives_permanent_standby_disk_loss() {
    sustained(Loss::StandbyDisk);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loss {
    Interrupted,
    Process,
    WriterDisk,
    StandbyDisk,
}

fn sustained(loss: Loss) {
    if std::env::var_os("XMIP_TEST_LINUX").is_some() {
        for remote in [0, 1] {
            exercise(Some(remote), loss);
        }
    } else {
        exercise(None, loss);
    }
}

fn exercise(remote: Option<usize>, loss: Loss) {
    let place = directory("witnessed");
    let authority = Authority::new();
    let mut witness = Witness::start(&place, &authority, remote.is_some());
    let address = witness.address();
    let mut pair = match remote {
        Some(peer) => super::mixed::connect(&place, authority, &address, peer),
        None => Pair::configured(&place, [0, 1], authority, Some(address.clone())),
    };
    let primary = pair.settled();
    let failed = if loss == Loss::StandbyDisk {
        1 - primary
    } else {
        primary
    };
    let survivor = 1 - failed;
    eprintln!("{loss:?}, primary {primary}, failed {failed}, Linux peer {remote:?}");
    if remote.is_some() {
        assert_eq!(primary, 0, "exercise both initial writer placements");
    }
    if loss == Loss::Interrupted {
        let sender = pair.spawn("blackout-direct");
        let expected = direct_recovery::interrupted_at(sender, Route::Single, false);
        failover(
            &mut pair,
            remote,
            (failed, loss),
            &mut witness,
            Duration::ZERO,
        );
        assert_eq!(pair.settled(), survivor);
        direct_recovery::finish(|| pair.connect(), Route::Single, false, expected);
    } else {
        // A replacement may take longer than a Storage request. Keep the
        // witness renewing while a local commit waits for the second disk.
        let default_outage = if loss == Loss::StandbyDisk {
            super::timings().timeout * 2
        } else {
            Duration::ZERO
        };
        let outage = std::env::var("XMIP_TEST_STORAGE_OUTAGE_SECONDS")
            .map_or(default_outage, |value| {
                Duration::from_secs(value.parse().expect("outage seconds"))
            });
        super::sustained::verify(&pair.connect(), outage, || {
            failover(&mut pair, remote, (failed, loss), &mut witness, outage);
        });
    }
    assert_eq!(pair.settled(), survivor, "the restarted store must follow");
    assert_eq!(unmatched(&pair.connect(), 1).len(), 1);
    pair.blackout();
    witness.stop();
}

fn failover(
    pair: &mut Pair<'_>,
    remote: Option<usize>,
    (failed, loss): (usize, Loss),
    witness: &mut Witness,
    outage: Duration,
) {
    let address = witness.address();
    let survivor = 1 - failed;
    let fresh = matches!(loss, Loss::WriterDisk | Loss::StandbyDisk);
    // Never reopen the lost disk. Keep it inside the disposable test directory.
    if remote == Some(failed) {
        pair.stores[failed].send(if fresh { "lose-disk" } else { "crash" });
        assert_eq!(pair.stores[failed].heard("crashed ", STARTED), "linux");
    } else {
        let disk = if fresh {
            let path = pair.root.join("replacement");
            assert!(!path.try_exists().expect("fresh disk"));
            path
        } else {
            pair.root.join(failed.to_string())
        };
        let replacement = ChildProcess::start("blackout-store", &disk);
        std::mem::replace(&mut pair.stores[failed], replacement).killed();
    }
    let before = witness.exchanges();
    let start = Instant::now();
    loop {
        pair.stores[survivor].send("status");
        let state = pair.stores[survivor].heard("state ", STARTED);
        if state.starts_with("primary pending ") {
            break;
        }
        assert!(start.elapsed() < STARTED, "no takeover: {state}");
        std::thread::sleep(STARTED / 500);
    }
    eprintln!(
        "survivor {survivor}, isolated primary after {:?}, witness exchanges {}",
        start.elapsed(),
        witness.exchanges().saturating_sub(before)
    );
    let promoted = Instant::now();
    let only = client(
        std::slice::from_ref(&pair.listed[survivor]),
        &pair.authority.identity("node"),
    );
    let id = xcore::XmipJourneyId::new(700);
    let refusal = only
        .claim(id, "isolated", 3, Duration::from_secs(60))
        .expect_err("one remaining disk cannot acknowledge a write");
    assert!(
        refusal.to_string().contains("no confirmed standby"),
        "expected refusal before commit, got {refusal}"
    );
    let refused = promoted.elapsed();
    if !outage.is_zero() {
        let checkpoint = witness.exchanges();
        while start.elapsed() < outage {
            std::thread::sleep((outage / 8).min(outage.saturating_sub(start.elapsed())));
            let error = only
                .claim(id, "isolated", 3, STARTED)
                .expect_err("single disk wrote");
            assert!(
                error.to_string().contains("no confirmed standby"),
                "{error}"
            );
        }
        let renewals = witness.exchanges().saturating_sub(checkpoint);
        eprintln!(
            "store offline {:?}, witness exchanges {renewals}",
            start.elapsed()
        );
        if outage > STARTED {
            assert!(renewals > 0, "no witness activity during outage");
        }
    }
    let restarting = promoted.elapsed();
    let child = &mut pair.stores[failed];
    child.send(&pair.listed[failed]);
    assert_eq!(child.heard("bound ", STARTED), pair.listed[failed]);
    let mut endpoints = pair.listed.to_vec();
    endpoints.push(address);
    configure(child, &endpoints, &pair.authority, "storage");
    // Wait for the shared durable position without repeatedly issuing writes.
    assert_eq!(pair.settled(), survivor, "the restarted store must follow");
    let settled = promoted.elapsed();
    assert!(
        only.claim(id, "restored", 4, Duration::from_secs(60))
            .expect("both stores must accept a write after rejoining")
            .is_some()
    );
    let resumed = promoted.elapsed();
    let entries = snapshot(&mut pair.stores[survivor]);
    eprintln!("rejoining store received {entries} snapshot entries");
    if fresh {
        assert!(entries > 0, "replacement never received a snapshot");
    }
    eprintln!(
        "after isolation: refusal {refused:?}, rejoin {:?}, write {:?}, total {resumed:?}",
        settled.saturating_sub(restarting),
        resumed.saturating_sub(settled)
    );
}

/// A primary stopped in order gives its claim back, so its successor is
/// granted at once and never waits the claim out (open problem 705).
#[test]
fn a_planned_stop_hands_over_without_waiting_out_the_witness() {
    let place = directory("planned-stop");
    let authority = Authority::new();
    let identity = authority.identity("storage");
    let witness = StorageServer::start(
        test_node(&place.join("witness")),
        TcpListener::bind("127.0.0.1:0").expect("witness listener"),
        &identity,
        &["storage".into()],
    )
    .expect("witness");
    let address = witness.address().to_string();
    let mut pair = Pair::configured(&place, [0, 1], authority, Some(address));
    let primary = pair.settled();
    let start = Instant::now();
    pair.stores[primary].send("handover");
    let successor = &mut pair.stores[1 - primary];
    loop {
        successor.send("status");
        let state = successor.heard("state ", STARTED);
        if state.starts_with("primary ") {
            break;
        }
        assert!(start.elapsed() < STARTED, "no takeover: {state}");
        std::thread::sleep(Duration::from_millis(5));
    }
    let took = start.elapsed();
    eprintln!("a planned stop handed over within {took:?}");
    assert!(
        took < Duration::from_secs(1),
        "waited the claim out: {took:?}"
    );
    pair.blackout();
    witness.stop();
}

#[test]
fn losing_the_witness_fences_the_writer_until_arbitration_returns() {
    let place = directory("without-witness");
    let authority = Authority::new();
    let identity = authority.identity("storage");
    let serve = |listener| {
        StorageServer::start(
            test_node(&place.join("witness")),
            listener,
            &identity,
            &["storage".into()],
        )
        .expect("witness")
    };
    let witness = serve(TcpListener::bind("127.0.0.1:0").expect("witness listener"));
    let address = witness.address();
    let mut pair = Pair::configured(&place, [0, 1], authority, Some(address.to_string()));
    pair.settled();
    let store = pair.connect();
    let dead = unmatched(&store, 1);
    witness.stop();
    let start = Instant::now();
    loop {
        let states = pair.stores.each_mut().map(|child| {
            child.send("status");
            child.heard("state ", STARTED)
        });
        if states.iter().all(|s| !s.starts_with("primary ")) {
            break;
        }
        assert!(
            start.elapsed() < STARTED,
            "unfenced after losing witness: {states:?}"
        );
        std::thread::sleep(STARTED / 500);
    }
    assert!(
        store
            .claim(xcore::XmipJourneyId::new(701), "no-witness", 1, STARTED)
            .is_err()
    );
    let restarted = serve(TcpListener::bind(address).expect("same witness"));
    pair.settled();
    let reconnected = pair.connect();
    assert!(
        reconnected
            .claim(xcore::XmipJourneyId::new(701), "reconnected", 2, STARTED)
            .expect("recovered grant")
            .is_some()
    );
    assert!(reconnected.read_message(dead[0]).expect("read").is_some());
    pair.blackout();
    restarted.stop();
}

fn snapshot(primary: &mut ChildProcess) -> u64 {
    primary.send("snapshot");
    primary.heard("entries ", STARTED).parse().expect("count")
}

#[test]
fn a_new_history_after_blackout_reuses_matching_records_on_both_disks() {
    use persist::storage::XmipStreamChunk;
    use xcore::XmipStreamId;

    let place = directory("incremental");
    let mut before = Pair::open(&place);
    before.settled();
    let chunk = |index| XmipStreamChunk {
        stream: XmipStreamId::new(900),
        index,
        bytes: vec![u8::try_from(index).expect("byte"); 64 * 1024].into(),
    };
    let store = before.connect();
    for index in 0..64 {
        store.write_chunk(&chunk(index)).expect("write");
    }
    let id = unmatched(&store, 1)[0];
    before.settled();
    drop(store);
    before.blackout();

    let mut after = Pair::open(&place);
    let primary = after.settled();
    let entries = snapshot(&mut after.stores[primary]);
    eprintln!("blackout: {entries} snapshot entries with 64 matching chunks");
    assert!(entries < 64, "matching payload was copied again");
    let storage = after.connect();
    assert!(storage.read_message(id).expect("message").is_some());
    for index in 0..64 {
        let expected = chunk(index);
        let got = storage
            .read_chunk(expected.stream, index)
            .expect("read")
            .expect("chunk");
        assert_eq!(got.bytes, expected.bytes);
    }
    drop(storage);
    after.blackout();
}
