//! Both stores stay alive. Only the encrypted data paths pass through gates.
//! Direct clients and the supervisor remain reachable even during isolation.
mod clocks;
mod link;

use super::super::{mixed, timings};
use super::{
    Authority, ChildProcess, Pair, STARTED, StorageServer, TcpListener, client, configure,
    directory, test_node, unmatched,
};
use link::Link;
use std::path::Path;
use std::thread;
use std::time::Instant;
use xcore::XmipJourneyId;

fn worker(root: &Path, index: usize) -> (String, ChildProcess) {
    let mut store = ChildProcess::start("blackout-store", &root.join(index.to_string()));
    store.send("127.0.0.1:0");
    (store.heard("bound ", STARTED), store)
}

struct Paths {
    peers: [Link; 2],
    witnesses: [Link; 2],
}

fn connect<'a>(
    root: &'a Path,
    authority: Authority,
    witness: &StorageServer,
    remote: Option<usize>,
) -> (Pair<'a>, Paths) {
    let local = remote.map_or(0, |index| 1 - index);
    let (here, first) = worker(root, local);
    let to_local = Link::new(here.clone());
    let local_witness = Link::new(witness.address().to_string());
    let other_witness = Link::new(witness.address().to_string());
    let (there, second, to_other) = if remote.is_some() {
        let tunnel = TcpListener::bind("127.0.0.1:0").expect("test tunnel");
        let target = tunnel.local_addr().expect("address").to_string();
        let link = Link::new(target.clone());
        // Each OS sees identical listed addresses. SSH maps the other host's
        // witness address to an independently gated path to the SAME witness.
        let peer = mixed::tunnel(
            tunnel,
            &link.address,
            [
                (&to_local.address, &to_local.address),
                (&local_witness.address, &other_witness.address),
            ],
        );
        (target, peer, link)
    } else {
        let (target, peer) = worker(root, 1);
        let link = Link::new(target.clone());
        (target, peer, link)
    };
    let mut listed = [here, there];
    let mut stores = [first, second];
    let mut peers = [to_local, to_other];
    let mut endpoints = peers.each_ref().map(|link| link.address.clone()).to_vec();
    let mut witnesses = [local_witness, other_witness];
    endpoints.swap(0, local);
    endpoints.push(witnesses[0].address.clone());
    listed.swap(0, local);
    stores.swap(0, local);
    peers.swap(0, local);
    witnesses.swap(0, local);
    for store in &mut stores {
        configure(store, &endpoints, &authority, "storage");
    }
    (
        Pair {
            root,
            authority,
            listed,
            stores,
        },
        Paths { peers, witnesses },
    )
}

// Use distinct keys and one endpoint per client. Neither duplicate detection
// nor automatic redirection can disguise a second successful writer.
fn writes(pair: &Pair<'_>, round: u128, allowed: Option<usize>) {
    let clients = pair.listed.each_ref().map(|address| {
        client(
            std::slice::from_ref(address),
            &pair.authority.identity("node"),
        )
    });
    let barrier = std::sync::Barrier::new(2);
    let accepted = thread::scope(|scope| {
        let start = &barrier;
        let attempts = [0, 1].map(|index| {
            let store = &clients[index];
            scope.spawn(move || {
                let key = 1000 + round * 2 + index as u128;
                start.wait();
                match store.claim(XmipJourneyId::new(key), "partition", key, STARTED) {
                    Ok(Some(_)) => true,
                    Ok(None) => panic!("unexpected existing claim"),
                    Err(error) => {
                        let reason = error.to_string();
                        assert_ne!(
                            allowed,
                            Some(index),
                            "writer refused round {round}: {reason}"
                        );
                        assert!(
                            reason.contains("standby Storage node")
                                || reason.contains("no confirmed standby")
                                || reason.contains("Storage node finding its primary"),
                            "store {index} did not explicitly refuse: {reason}"
                        );
                        false
                    }
                }
            })
        });
        attempts.map(|job| job.join().expect("write probe"))
    });
    assert_eq!(
        accepted,
        [allowed == Some(0), allowed == Some(1)],
        "round {round}"
    );
}

fn transfer(pair: &mut Pair<'_>, writer: usize, expected: Option<usize>) -> usize {
    let mut samples = 0;
    let start = Instant::now();
    let mut fenced = false;
    loop {
        let current = pair.observe().0;
        samples += 1;
        if current == Some(writer) {
            assert!(!fenced, "old writer returned without a new grant");
        } else {
            if current == Some(1 - writer) {
                assert!(fenced, "no observed fencing before promotion");
            }
            fenced = true;
        }
        if current == expected && start.elapsed() >= timings().silence * 2 {
            break;
        }
        assert!(start.elapsed() < STARTED, "unexpected owner {current:?}");
        thread::sleep(timings().beat);
    }
    samples
}

// Keep replication working and isolate only the current writer's witness path.
// Its successor must resume two-copy writes before the delayed traffic returns.
fn witness_only(pair: &mut Pair<'_>, paths: &Paths, writer: usize, replies: bool) -> usize {
    let link = &paths.witnesses[writer];
    let gate = if replies { &link.reply } else { &link.request };
    gate.block();
    let next = 1 - writer;
    let mut checked = transfer(pair, writer, Some(next));
    assert!(gate.delayed() > 0, "witness-only fault never hit");
    assert_eq!(pair.settled(), next);
    writes(pair, 4, Some(next));
    gate.resume();
    let start = Instant::now();
    while start.elapsed() < timings().silence * 2 {
        assert_eq!(
            pair.observe().0,
            Some(next),
            "late traffic changed ownership"
        );
        checked += 1;
        thread::sleep(timings().beat);
    }
    writes(pair, 5, Some(next));
    assert_eq!(pair.settled(), next);
    checked
}

fn exercise(remote: Option<usize>, replies: bool) {
    let root = directory("partition");
    let authority = Authority::new();
    let witness = StorageServer::start(
        test_node(&root.join("witness")),
        TcpListener::bind("127.0.0.1:0").expect("witness listener"),
        &authority.identity("storage"),
        &["storage".into()],
    )
    .expect("witness");
    let (mut pair, paths) = connect(&root, authority, &witness, remote);
    let writer = pair.settled();
    assert_eq!(writer, 0, "exercise both writer placements");
    let standby = 1 - writer;
    let original = unmatched(&pair.connect(), 1)[0];
    writes(&pair, 0, Some(writer));
    assert_eq!(pair.settled(), writer);
    // Both possible connection initiators, but only one direction of bytes.
    let destination = if replies { standby } else { writer };
    let incoming = &paths.peers[destination].request;
    let outgoing = &paths.peers[1 - destination].reply;
    incoming.block();
    outgoing.block();
    let mut samples = 0;
    let start = Instant::now();
    while start.elapsed() < timings().silence * 3 {
        assert_eq!(
            pair.observe().0,
            Some(writer),
            "incumbent still owns the grant"
        );
        samples += 1;
        thread::sleep(timings().beat);
    }
    assert!(
        incoming.delayed() + outgoing.delayed() > 0,
        "peer fault never hit"
    );
    writes(&pair, 1, None);

    // In a local run both nodes share the one witness path. In the mixed
    // run the standby has its own path and must take over while isolated.
    let link = &paths.witnesses[writer];
    let blocked = if replies { &link.reply } else { &link.request };
    blocked.block();
    let expected = remote.map(|_| standby);
    samples += transfer(&mut pair, writer, expected);
    assert!(blocked.delayed() > 0, "witness fault never hit");
    writes(&pair, 2, None);
    blocked.resume();
    incoming.resume();
    outgoing.resume();
    let recovered = pair.settled();
    if let Some(index) = expected {
        assert_eq!(recovered, index, "old primary must rejoin as standby");
    }
    writes(&pair, 3, Some(recovered));
    assert_eq!(pair.settled(), recovered);
    if remote.is_some() {
        samples += witness_only(&mut pair, &paths, recovered, replies);
    }
    assert!(
        pair.connect()
            .read_message(original)
            .expect("read")
            .is_some()
    );
    let final_owner = pair.settled();
    eprintln!(
        "linux={remote:?} replies={replies} n={samples} owners={writer}/{recovered}/{final_owner}"
    );
    pair.blackout();
    witness.stop();
}

#[test]
fn one_way_loss_never_admits_two_writers() {
    for replies in [false, true] {
        if std::env::var_os("XMIP_TEST_LINUX").is_some() {
            for remote in [0, 1] {
                exercise(Some(remote), replies);
            }
        } else {
            exercise(None, replies);
        }
    }
}
